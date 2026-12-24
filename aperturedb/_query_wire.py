"""Bounded, single-frame readers for native and HTTP queries."""

import json
import math
import struct
from email.message import Message

from aperturedb.types import QueryResults

PROTOCOL_VERSION = 3
PREFIX = struct.Struct("!III")
MAX_HEADER = 65536
MAX_RESPONSE_HEADER = 4096
MAX_BLOBS = (1 << 24) - 1
CHUNK_SIZE = 64 * 1024
WHITESPACE = b" \t\r\n"


class ProtocolError(ConnectionError):
    """An invalid or incomplete response makes the connection unusable."""


def _finite(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("Nonfinite number")
    return value


def _invalid_number(_):
    raise ValueError("Invalid numeric literal")


def _unique_header(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ProtocolError("Duplicate query header field")
    return fields


def _validate_array(result):
    if not isinstance(result, list):
        raise ProtocolError("Expected a response array")
    # Iterate only through containers. Do not allocate a second list of rows.
    stack = [iter(result)]
    while stack:
        try:
            item = next(stack[-1])
        except StopIteration:
            stack.pop()
            continue
        if isinstance(item, (dict, list)):
            if len(stack) == 256:
                raise ProtocolError("Response JSON exceeds its nesting limit")
            stack.append(
                iter(item.values() if isinstance(item, dict) else item))
    return result


def validate_header(header):
    if not isinstance(header, dict) or set(header) - {
            "version", "status", "outcome", "code", "expected_blobs", "received_blobs"}:
        raise ProtocolError("Invalid query response fields")
    version, status = header.get("version"), header.get("status")
    if type(version) is not int or version != PROTOCOL_VERSION:
        raise ProtocolError("Expected ApertureDB protocol version 3")
    outcome = header.get("outcome")
    if type(status) is not int or outcome not in (
            "applied", "rejected", "rolled_back", "unknown"):
        raise ProtocolError("Invalid query status or outcome")
    if status == 200:
        if outcome != "applied" or len(header) != 3:
            raise ProtocolError("Invalid success header")
    else:
        code = header.get("code")
        if not 400 <= status <= 599 or not isinstance(code, str) or not code or any(
                c not in "abcdefghijklmnopqrstuvwxyz0123456789_" for c in code):
            raise ProtocolError("Invalid query error header")
        expected = 6 if code == "blob_count_mismatch" else 4
        if len(header) != expected:
            raise ProtocolError("Incorrect query error metadata")
        for field in ("expected_blobs", "received_blobs"):
            if field in header and (type(header[field]) is not int or
                                    not 0 <= header[field] <= 0xffffffff):
                raise ProtocolError("Invalid blob count in error metadata")
    return header


_HTTP_FIELDS = {
    "aperturedb-" + field.replace("_", "-"): field
    for field in ("version", "outcome", "array_size", "blob_count", "code",
                  "expected_blobs", "received_blobs")
}


def http_metadata(response):
    header = {"status": response.status_code}
    sizes = {}
    raw = getattr(getattr(response, "raw", None), "headers", None)
    for key, value in response.headers.items():
        name = key.lower()
        if not name.startswith("aperturedb-"):
            continue
        field = _HTTP_FIELDS.get(name)
        if field is None:
            raise ProtocolError("Unknown HTTP query metadata")
        if field in header or field in sizes or (
                hasattr(raw, "getlist") and len(raw.getlist(key)) > 1):
            raise ProtocolError("Duplicate HTTP query metadata")
        if field not in ("code", "outcome"):
            if not isinstance(value, str) or len(value) > 10 or not value.isascii() or not value.isdecimal():
                raise ProtocolError("Invalid HTTP query metadata")
            value = int(value)
            if value > 0xffffffff:
                raise ProtocolError("HTTP query metadata exceeds uint32")
        if field in ("array_size", "blob_count"):
            sizes[field] = value
        else:
            header[field] = value
    if len(sizes) != 2:
        raise ProtocolError(
            f"HTTP {response.status_code} without a database response")
    return validate_header(header), sizes["array_size"], sizes["blob_count"]


class BufferedInput:
    def __init__(self, receive):
        self.receive = receive
        self.buffer = b""
        self.position = 0
        self.consumed = 0

    def _fill(self):
        if self.position == len(self.buffer):
            self.buffer = self.receive(CHUNK_SIZE)
            self.position = 0
        return bool(self.buffer)

    def peek(self):
        """Inspect the first available byte without consuming the frame."""
        return self.buffer[self.position] if self._fill() else None

    def byte(self, optional=False):
        if not self._fill():
            if optional:
                return None
            raise ProtocolError("Incomplete query response")
        value = self.buffer[self.position]
        self.position += 1
        self.consumed += 1
        return value

    def _take(self, count):
        end = self.position + count
        if end <= len(self.buffer):
            result = self.buffer[self.position:end]
            self.position = end
            self.consumed += count
            return result
        output = bytearray()
        while count:
            if not self._fill():
                raise ProtocolError("Incomplete query response")
            size = min(count, len(self.buffer) - self.position)
            output.extend(self.buffer[self.position:self.position + size])
            self.position += size
            self.consumed += size
            count -= size
        return output

    def exact(self, count):
        return bytes(self._take(count))

    def _json(self, size, *, header=False):
        try:
            # Release the wire buffer before constructing the result tree.
            text = self._take(size).decode("utf-8")
            return json.loads(text, parse_float=_finite, parse_constant=_invalid_number,
                              object_pairs_hook=_unique_header if header else None)
        except (ValueError, RecursionError, OverflowError):
            raise ProtocolError("Invalid response JSON") from None

    def header(self, size):
        return validate_header(self._json(size, header=True))

    def until(self, delimiter, limit):
        # Most multipart headers fit in the current receive buffer.
        if not self._fill():
            raise ProtocolError("Incomplete query response")
        end = self.buffer.find(delimiter, self.position)
        if end >= 0:
            if end - self.position > limit:
                raise ProtocolError("Response metadata exceeds its size limit")
            result = self.buffer[self.position:end]
            self.consumed += end + len(delimiter) - self.position
            self.position = end + len(delimiter)
            return result

        # The delimiter itself can straddle two receives.
        output = bytearray()
        while True:
            value = self.byte()
            output.append(value)
            if output.endswith(delimiter):
                return bytes(output[:-len(delimiter)])
            if len(output) >= limit + len(delimiter):
                raise ProtocolError("Response metadata exceeds its size limit")

    def array(self, size, limit):
        if not 2 <= size <= min(limit, 0xffffffff):
            raise ProtocolError("Response JSON exceeds its size limit")
        return _validate_array(self._json(size))


class ResponseBlob:
    """One ordered binary response value, read on demand.

    ``read()`` collects the remaining bytes. ``iter_chunks()`` lets application
    processing apply backpressure without materializing the complete blob.
    Consume a blob before requesting the next one.
    """

    def __init__(self, owner, size, read, completed):
        self.size = size
        self.remaining = size
        self._owner = owner
        self._read = read
        self._completed = completed
        if not size:
            self._finish()

    def _finish(self):
        callback, self._completed = self._completed, None
        if callback:
            callback()

    def read(self, size=-1):
        if self._owner.closed and self.remaining:
            raise ProtocolError("The response stream is closed")
        if size is None or size < 0:
            size = self.remaining
        size = min(size, self.remaining)
        try:
            result = self._read(size)
            if len(result) != size:
                raise ProtocolError("Incomplete response blob")
            self.remaining -= size
            if not self.remaining:
                self._finish()
            return result
        except BaseException as error:
            self._owner.abort()
            if isinstance(error, OSError) and not isinstance(error, ConnectionError):
                raise ProtocolError("Interrupted response blob") from error
            raise

    def iter_chunks(self, size=CHUNK_SIZE):
        if size <= 0:
            raise ValueError("Chunk size must be positive")
        while self.remaining:
            yield self.read(min(size, self.remaining))


class QueryResponse:
    """JSON metadata followed by an ordered, lazy iterator of binary blobs."""

    def __init__(self, header, metadata, release):
        self.header = header
        self.json = QueryResults(metadata, header)
        self.complete = False
        self.closed = False
        self._release = release
        self._next_blob = None
        self._active_blob = None

    @property
    def blobs(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __iter__(self):
        return self

    def __next__(self):
        if self.closed and not self.complete:
            raise ProtocolError("The response stream is closed")
        if self._active_blob and self._active_blob.remaining:
            self.abort()
            raise ProtocolError(
                "Consume the current blob before reading the next")
        if self.complete:
            raise StopIteration
        try:
            blob = self._next_blob()
            # An empty final blob can close the stream during construction.
            self._active_blob = blob if blob.remaining else None
            return blob
        except StopIteration:
            self.finish()
            raise
        except BaseException as error:
            self.abort()
            if isinstance(error, OSError) and not isinstance(error, ConnectionError):
                raise ProtocolError("Interrupted response stream") from error
            raise

    def finish(self):
        self.complete = True
        self.close()

    def abort(self):
        if not self.closed:
            self.complete = False
            self.close()

    def close(self):
        if not self.closed:
            self.closed = True
            # These callbacks and the current blob can refer back to the
            # response. Release large results without waiting for cyclic GC.
            self._next_blob = self._active_blob = None
            release, self._release = self._release, None
            try:
                release(self.complete)
            except BaseException:
                self.complete = False
                raise


def native_response(source, limit, release):
    start = source.consumed
    header_size, array_size, count = PREFIX.unpack(source.exact(PREFIX.size))
    if (not 2 <= header_size <= MAX_RESPONSE_HEADER or count > MAX_BLOBS or
            PREFIX.size + header_size + array_size + 8 * count > limit):
        raise ProtocolError("Invalid query response dimensions or size limit")
    header = source.header(header_size)
    metadata = source.array(array_size, limit)
    # The server closes after a framing error because the next boundary
    # cannot be trusted. Return the rejection and discard this socket.
    reusable = header.get("code") not in (
        "invalid_request", "unsupported_version", "unavailable")
    result = QueryResponse(
        header, metadata, lambda complete: release(complete and reusable))
    remaining = count

    def completed():
        nonlocal remaining
        remaining -= 1
        if not remaining:
            result.finish()

    def next_blob():
        size = struct.unpack("!Q", source.exact(8))[0]
        if size + (remaining - 1) * 8 + source.consumed - start > limit:
            raise ProtocolError("Response blob exceeds its size limit")
        return ResponseBlob(result, size, source.exact, completed)

    result._next_blob = next_blob
    if not count:
        result.finish()
    return result


def multipart_response(source, content_type, limit, release, header, array_size, blob_count):
    if blob_count > MAX_BLOBS or array_size + blob_count > limit:
        raise ProtocolError("Response exceeds its size limit")
    message = Message()
    message["content-type"] = content_type
    boundary = message.get_param("boundary")
    if message.get_content_type() != "multipart/mixed" or not boundary:
        raise ProtocolError("Expected a multipart/mixed query response")
    try:
        boundary = boundary.encode("ascii")
    except UnicodeError as error:
        raise ProtocolError("Invalid multipart boundary") from error
    if len(boundary) > 70 or any(value < 33 or value > 126 for value in boundary):
        raise ProtocolError("Invalid multipart boundary")
    marker = b"--" + boundary
    start = source.consumed
    if source.exact(len(marker) + 2) != marker + b"\r\n":
        raise ProtocolError("Invalid initial multipart boundary")

    def headers():
        block = source.until(b"\r\n\r\n", 16 * 1024)
        values = {}
        for line in block.split(b"\r\n"):
            key, separator, value = line.partition(b":")
            if not separator:
                raise ProtocolError("Invalid multipart header")
            try:
                key = key.decode("ascii").strip().lower()
                value = value.decode("ascii").strip()
            except UnicodeError as error:
                raise ProtocolError("Invalid multipart header") from error
            if key in values:
                raise ProtocolError("Duplicate multipart header")
            values[key] = value
        return values

    first = headers()
    if first.get("content-type", "").split(";", 1)[0].lower() != "application/json":
        raise ProtocolError("The first multipart part must contain JSON")
    if "content-length" in first and first["content-length"] != str(array_size):
        raise ProtocolError("Conflicting JSON part length")
    metadata = source.array(array_size, limit - (source.consumed - start))
    result = QueryResponse(header, metadata, release)
    next_headers = None
    count = 0
    need_boundary = True

    def boundary_end():
        nonlocal next_headers
        ending = source.exact(2)
        if ending == b"--":
            if count != blob_count:
                raise ProtocolError("Incomplete multipart response blobs")
            # Require both MIME closure and completion of HTTP transfer framing.
            # requests raises on an incomplete chunked body while reading EOF.
            tail = bytearray()
            while True:
                value = source.byte(optional=True)
                if value is None:
                    break
                tail.append(value)
                if len(tail) > 1024 or value not in WHITESPACE:
                    raise ProtocolError("Unexpected multipart epilogue")
            if source.consumed - start > limit:
                raise ProtocolError(
                    "Multipart response exceeds its size limit")
            result.finish()
        elif ending == b"\r\n":
            if count == blob_count:
                raise ProtocolError("Excess multipart response blobs")
            next_headers = headers()
        else:
            raise ProtocolError("Incomplete multipart closing boundary")

    def completed():
        nonlocal need_boundary
        # Reading this blob must not wait for the next one's header/encoding.
        # The following iterator advance validates its boundary instead.
        need_boundary = True

    def next_blob():
        nonlocal next_headers, count, need_boundary
        if need_boundary:
            if source.exact(len(marker) + 2) != b"\r\n" + marker:
                raise ProtocolError("Invalid multipart blob boundary")
            boundary_end()
            need_boundary = False
            if result.complete:
                raise StopIteration
        values, next_headers = next_headers, None
        if values is None:
            raise ProtocolError("Missing multipart blob headers")
        if values.get("content-type", "").lower() != "application/octet-stream":
            raise ProtocolError("Unexpected multipart blob content type")
        length = values.get("content-length", "")
        if len(length) > 20 or not length.isascii() or not length.isdecimal():
            raise ProtocolError("Missing or invalid multipart blob size")
        size = int(length)
        count += 1
        if count > MAX_BLOBS or size + source.consumed - start > limit:
            raise ProtocolError("Multipart response exceeds its size limit")
        return ResponseBlob(result, size, source.exact, completed)

    result._next_blob = next_blob
    return result

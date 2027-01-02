"""Shared payload framing for native and HTTP queries."""

import json
import math
import struct
import sys
import time
from collections.abc import Sequence
from itertools import chain
from threading import TIMEOUT_MAX

from aperturedb.QueryError import IncompleteBlobError, QueryTimeoutError
from aperturedb.types import BlobError, IncompleteBlob, PartialUpload, QueryResults, UploadError

PROTOCOL_VERSION = 4
PREFIX = struct.Struct("!III")
BLOB_SIZE = struct.Struct("!q")
BLOB_TRAILER = struct.Struct("!Q")
BLOB_OVERHEAD = BLOB_SIZE.size + BLOB_TRAILER.size
MAX_HEADER = 65536
MAX_RESPONSE_HEADER = 4096
MAX_BLOB_ERROR = 4096
MAX_BLOBS = (1 << 24) - 1
CHUNK_SIZE = 64 * 1024


def _upload_record(blob):
    """Return the signed wire length and the bytes actually available."""
    if isinstance(blob, UploadError):
        if len(blob.info) > MAX_BLOB_ERROR:
            raise ValueError("Upload error exceeds the JSON byte limit")
        data = json.dumps({"status": -1, "info": blob.info}, ensure_ascii=False,
                          separators=(",", ":")).encode("utf-8")
        if len(data) > MAX_BLOB_ERROR:
            raise ValueError("Upload error exceeds the JSON byte limit")
        return -len(data), data
    if isinstance(blob, PartialUpload):
        return blob.size, blob.data
    # bytes(integer) allocates that many zero bytes instead of encoding data.
    if not isinstance(blob, (bytes, bytearray, memoryview)):
        raise TypeError(
            "An input blob must be bytes, bytearray, memoryview, UploadError or PartialUpload")
    data = bytes(blob)
    return len(data), data


class Deadline:
    """One time limit for a whole query, including connecting and logging in."""

    @classmethod
    def from_timeout(cls, seconds):
        if seconds is None:
            return None
        if (isinstance(seconds, bool) or not isinstance(seconds, (int, float))
                or not 0 <= seconds <= TIMEOUT_MAX):
            raise ValueError(
                f"The query timeout must be a positive number of seconds up to {TIMEOUT_MAX}, or 0 for no limit")
        return cls(seconds) if seconds else None

    def __init__(self, seconds):
        self.seconds = seconds
        self.expires = time.monotonic() + seconds
        self.sent = False

    def expired(self):
        return time.monotonic() >= self.expires

    def remaining(self, received=0):
        left = self.expires - time.monotonic()
        if left <= 0:
            raise self.error(received)
        return left

    def error(self, received=0):
        if not self.sent:
            return QueryTimeoutError(
                f"Query timed out after {self.seconds:g} s before it was sent")
        return QueryTimeoutError(
            f"No complete response after {self.seconds:g} s "
            f"({received} bytes received). The query was not replayed. "
            "Any changes it makes may have been saved")


class RequestBody:
    """Preflight each record before sending the header or HTTP Content-Length."""

    def __init__(self, query, blobs, limit, deadline=None):
        self.deadline = deadline
        self.array = query.encode("utf-8")
        self.size = len(self.array)
        self.records = []
        limit = min(limit, sys.maxsize)
        if not 2 <= self.size <= min(limit, 0xffffffff):
            raise ValueError(
                "Invalid query size or configured message size limit exceeded")
        if blobs is None:
            return
        if not isinstance(blobs, Sequence) or isinstance(
                blobs, (str, bytes, bytearray, memoryview)):
            raise TypeError("Provide an ordered sequence of input blobs")
        for blob in blobs:
            length, data = _upload_record(blob)
            self.size += BLOB_OVERHEAD + abs(length)
            if len(self.records) >= MAX_BLOBS or self.size > limit:
                raise ValueError(
                    "Blob count or configured message size limit exceeded")
            self.records.append((length, data))

    def __len__(self):
        return self.size

    def __iter__(self):
        pieces = chain((self.array,), self.blob_records())
        if self.deadline is None:
            yield from pieces
            return
        # Small pieces let a slow upload notice the deadline.
        for piece in pieces:
            for start in range(0, len(piece), CHUNK_SIZE):
                self.deadline.remaining()
                self.deadline.sent = True
                yield piece[start:start + CHUNK_SIZE]

    def native_blob_chunks(self):
        """Coalesce small fragments without copying large uploads or padding."""
        pending = bytearray()
        for piece in self.blob_records():
            if pending and len(pending) + len(piece) > CHUNK_SIZE:
                yield pending
                pending = bytearray()
            if len(piece) >= CHUNK_SIZE:
                yield piece
            else:
                pending.extend(piece)
        if pending:
            yield pending

    def blob_records(self):
        for length, data in self.records:
            yield BLOB_SIZE.pack(length)
            if data:
                yield data
            padding = abs(length) - len(data)
            while padding:
                chunk = min(padding, CHUNK_SIZE)
                yield bytes(chunk)
                padding -= chunk
            yield BLOB_TRAILER.pack(len(data))


class ProtocolError(ConnectionError):
    """An invalid or incomplete response makes the connection unusable."""


def _finite(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("Nonfinite number")
    return value


def _invalid_number(_):
    raise ValueError("Invalid numeric literal")


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ProtocolError("Duplicate response field")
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
        raise ProtocolError(
            f"Expected ApertureDB protocol version {PROTOCOL_VERSION}")
    outcome = header.get("outcome")
    if type(status) is not int:
        raise ProtocolError("Invalid query status")
    if status == 200:
        if outcome != "completed" or len(header) != 3:
            raise ProtocolError("Invalid success header")
    else:
        if outcome not in (
                "rejected", "blocked", "failed", "rolled_back", "stalled", "unknown"):
            raise ProtocolError("Invalid query error outcome")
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


def _http_metadata(response):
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
    def __init__(self, receive, *, set_timeout=None, deadline=None, started=None):
        self.receive = receive
        self.set_timeout = set_timeout
        self.buffer = b""
        self.position = 0
        self.consumed = 0
        self.begin(deadline, started)

    def begin(self, deadline=None, started=None):
        """Start timing and counting the response to one request."""
        self.deadline = deadline
        self.started = time.monotonic() if started is None else started
        self.received = 0

    def _receive(self):
        if self.deadline is None:
            return self.receive(CHUNK_SIZE)
        remaining = self.deadline.remaining(self.received)
        if self.set_timeout is not None:
            self.set_timeout(remaining)
        try:
            return self.receive(CHUNK_SIZE)
        except OSError as error:
            if isinstance(error, TimeoutError) or self.deadline.expired():
                raise self.deadline.error(self.received) from error
            raise

    def _fill(self):
        if self.position == len(self.buffer):
            self.buffer = self._receive()
            self.position = 0
            self.received += len(self.buffer)
            if self.deadline is not None:
                self.deadline.remaining(self.received)
        return bool(self.buffer)

    def require_end(self):
        # Finish HTTP transfer framing even if the last record ended exactly
        # on a read boundary. Native reads may already contain the next frame.
        if self._fill():
            raise ProtocolError("Trailing bytes in HTTP response")

    def _take(self, count):
        end = self.position + count
        if end <= len(self.buffer):
            # The caller may have paused between reads of a buffered blob.
            if count and self.deadline is not None:
                self.deadline.remaining(self.received)
            result = self.buffer[self.position:end]
            self.position = end
            self.consumed += count
            return result
        output = bytearray()
        while count:
            if not self._fill():
                raise ProtocolError(
                    "Connection closed before the full response arrived "
                    f"({self.received} bytes received after "
                    f"{time.monotonic() - self.started:.1f} s)")
            size = min(count, len(self.buffer) - self.position)
            output.extend(self.buffer[self.position:self.position + size])
            self.position += size
            self.consumed += size
            count -= size
        return output

    def exact(self, count):
        return bytes(self._take(count))

    def _json(self, size, *, unique=False):
        try:
            # Release the wire buffer before constructing the result tree.
            text = self._take(size).decode("utf-8")
            return json.loads(text, parse_float=_finite, parse_constant=_invalid_number,
                              object_pairs_hook=_unique_fields if unique else None)
        except (ValueError, RecursionError, OverflowError):
            raise ProtocolError("Invalid response JSON") from None

    def header(self, size):
        return validate_header(self._json(size, unique=True))

    def blob_error(self, size) -> BlobError:
        if not 2 <= size <= MAX_BLOB_ERROR:
            raise ProtocolError("Invalid blob error size")
        error = self._json(size, unique=True)
        if (not isinstance(error, dict) or error.keys() != {"status", "info"}
                or type(error["status"]) is not int or error["status"] != -1
                or not isinstance(error["info"], str) or not error["info"]):
            raise ProtocolError("Invalid blob error object")
        return error

    def successful_bytes(self, size):
        count, = BLOB_TRAILER.unpack(self.exact(BLOB_TRAILER.size))
        if count > size:
            raise ProtocolError("Successful byte count exceeds blob size")
        return count

    def array(self, size, limit):
        if not 2 <= size <= min(limit, 0xffffffff):
            raise ProtocolError("Response JSON exceeds its size limit")
        return _validate_array(self._json(size))


class ResponseBlob:
    """One ordered binary response value, read on demand.

    ``read()`` collects the remaining bytes. ``iter_chunks()`` lets application
    processing apply backpressure without materializing the complete blob.
    Consume a blob before requesting the next one. Data is provisional until
    the final read checks the trailer. A partial blob raises
    ``IncompleteBlobError`` and leaves the next output slot readable.
    """

    def __init__(self, owner, size, source, completed):
        self.size = size
        self.remaining = size
        self.successful_bytes: int | None = None
        self.error: IncompleteBlob | None = None
        self._owner = owner
        self._source = source
        self._completed = completed
        if not size:
            self._finish()

    def _finish(self):
        callback, self._completed = self._completed, None
        if callback:
            self.successful_bytes = self._source.successful_bytes(self.size)
            if self.successful_bytes < self.size:
                self.error = {"status": -1, "info": "Incomplete blob",
                              "successful_bytes": self.successful_bytes, "size": self.size}
            callback()

    def read(self, size=-1):
        if self._owner.closed and self.remaining:
            raise ProtocolError("The response stream is closed")
        if size is None or size < 0:
            size = self.remaining
        size = min(size, self.remaining)
        try:
            result = self._source.exact(size)
            self.remaining -= size
            if not self.remaining:
                self._finish()
        except BaseException as error:
            self._owner.abort()
            if isinstance(error, OSError) and not isinstance(error, ConnectionError):
                raise ProtocolError("Interrupted response blob") from error
            raise
        if self.error:
            raise IncompleteBlobError(self.error)
        return result

    def iter_chunks(self, size=CHUNK_SIZE):
        if size <= 0:
            raise ValueError("Chunk size must be positive")
        while self.remaining:
            yield self.read(min(size, self.remaining))


class QueryResponse:
    """JSON metadata followed by ordered binary streams or blob error dicts."""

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

    def __next__(self) -> ResponseBlob | BlobError:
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
            # Empty blobs and error objects are already consumed.
            self._active_blob = blob if isinstance(
                blob, ResponseBlob) and blob.remaining else None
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
    header_size, array_size, count = PREFIX.unpack(source.exact(PREFIX.size))
    if not 2 <= header_size <= min(MAX_RESPONSE_HEADER, limit - PREFIX.size):
        raise ProtocolError("Invalid query response dimensions or size limit")
    header = source.header(header_size)
    # The server closes after a framing error because the next boundary
    # cannot be trusted. Return the rejection and discard this socket.
    reusable = header.get("code") not in (
        "invalid_request", "unsupported_version", "unavailable")
    return _response_body(source, limit - PREFIX.size - header_size,
                          lambda complete: release(complete and reusable),
                          header, array_size, count)


def http_response(response, limit, release, deadline=None, started=None):
    header, array_size, count = _http_metadata(response)
    media_type = response.headers.get("Content-Type", "").partition(";")[0]
    if media_type.strip().lower() != "application/json":
        raise ProtocolError("Expected an application/json query response")
    length = response.headers.get("Content-Length")
    if length is not None:
        if (response.headers.get("Transfer-Encoding") or len(length) > 20 or
                not length.isascii() or not length.isdecimal()):
            raise ProtocolError("Invalid HTTP response length")
        length = int(length)
        if length > limit:
            raise ProtocolError("HTTP response exceeds its size limit")

    chunks = (chunk for chunk in response.iter_content(
        chunk_size=CHUNK_SIZE) if chunk)
    source = BufferedInput(lambda _: next(chunks, b""),
                           deadline=deadline, started=started)

    def check_end():
        source.require_end()
        # iter_content decodes compressed responses. Their Content-Length
        # describes compressed bytes and is checked by the HTTP library.
        if (length is not None and not response.headers.get("Content-Encoding")
                and source.consumed != length):
            raise ProtocolError("HTTP response length mismatch")

    return _response_body(source, limit, release, header, array_size, count,
                          check_end=check_end)


def _response_body(source, limit, release, header, array_size, count, *, check_end=None):
    start = source.consumed
    if count > MAX_BLOBS or array_size + BLOB_OVERHEAD * count > limit:
        raise ProtocolError("Invalid query response dimensions or size limit")
    result = QueryResponse(header, source.array(array_size, limit), release)

    def finish():
        if check_end is not None:
            check_end()
        if source.deadline is not None:
            source.deadline.remaining(source.received)
        result.finish()

    if not count:
        finish()
        return result

    # Decoding and validating metadata can exhaust the deadline before the
    # caller gets a chance to read the first blob.
    if source.deadline is not None:
        source.deadline.remaining(source.received)
    remaining = count

    def completed():
        nonlocal remaining
        remaining -= 1
        if not remaining:
            finish()

    def next_blob():
        size, = BLOB_SIZE.unpack(source.exact(BLOB_SIZE.size))
        overhead = BLOB_TRAILER.size + (remaining - 1) * BLOB_OVERHEAD
        if abs(size) + overhead + source.consumed - start > limit:
            raise ProtocolError("Response blob exceeds its size limit")
        if size < 0:
            error = source.blob_error(-size)
            if source.successful_bytes(-size) != -size:
                raise ProtocolError("Incomplete blob error record")
            completed()
            return error
        return ResponseBlob(result, size, source, completed)

    result._next_blob = next_blob
    return result

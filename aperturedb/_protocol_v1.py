"""ApertureDB 0.20 native protobuf and HTTP JSON envelopes."""

import base64
import io
import json
import struct

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.message import DecodeError

from aperturedb.QueryError import command_result, is_error_status
from aperturedb._query_wire import (
    BufferedInput, CHUNK_SIZE, ProtocolError, QueryResponse, ResponseBlob,
    _finite, _invalid_number, _validate_array, native_response)

VERSION = 1
_LENGTH = struct.Struct("<I")
_HELLO = struct.Struct("<III")


def _message_class():
    """Build the queryMessage.proto descriptor in a private pool."""
    schema = descriptor_pb2.FileDescriptorProto(
        name="queryMessage.proto", package="VDMS.protobufs", syntax="proto3")
    message = schema.message_type.add(name="queryMessage")
    field = descriptor_pb2.FieldDescriptorProto
    message.field.add(name="json", number=1, type=field.TYPE_STRING)
    message.field.add(name="blobs", number=2, type=field.TYPE_BYTES,
                      label=field.LABEL_REPEATED)
    message.field.add(name="token", number=3, type=field.TYPE_STRING)
    descriptor = descriptor_pool.DescriptorPool().Add(schema)
    return message_factory.GetMessageClass(descriptor.message_types_by_name["queryMessage"])


_Message = _message_class()


def negotiate(connection, use_ssl):
    """Only an exact hello reply selects v1, before TLS or authentication."""
    hello = _HELLO.pack(8, VERSION, 2 if use_ssl else 1)
    connection.sendall(hello)
    source = BufferedInput(connection.recv)
    try:
        first = source.peek()
    except ConnectionResetError:
        first = None
    if first is None and use_ssl:
        # Direct TLS listeners close on a non-TLS preface. Start TLS on a
        # fresh socket and require the configured certificate checks.
        return False
    if first == hello[0] and source.exact(len(hello)) == hello:
        return True
    if not use_ssl and first == 0:
        # A v4 plaintext listener rejects the hello as an invalid frame.
        with native_response(source, 4096, lambda _: None) as response:
            if (response.header.get("code") == "invalid_request" and
                    response.header["outcome"] == "rejected" and
                    response.complete and not response.json):
                return False
    raise ProtocolError("Invalid native protocol discovery response")


def _decode(text):
    try:
        return json.loads(text, parse_float=_finite, parse_constant=_invalid_number)
    except (ValueError, RecursionError, OverflowError):
        raise ProtocolError("Invalid response JSON") from None


def query(connection, source, query_str, blobs, token, limit, release):
    request = _Message(json=query_str, blobs=blobs, token=token)
    size = request.ByteSize()
    if size > min(limit, 0xffffffff):
        raise ValueError("Query exceeds the configured message size limit")
    payload = request.SerializeToString()
    connection.sendall(_LENGTH.pack(size))
    connection.sendall(payload)
    size, = _LENGTH.unpack(source.exact(_LENGTH.size))
    if size > limit:
        raise ProtocolError(
            "Response exceeds the configured message size limit")
    try:
        message = _Message.FromString(source.exact(size))
    except DecodeError as error:
        raise ProtocolError("Invalid protobuf response") from error
    return _response(_decode(message.json), message.blobs, release)


def http_files(query_str, blobs, limit):
    array = query_str.encode("utf-8")
    if len(array) + sum(map(len, blobs)) > limit:
        raise ValueError("Query exceeds the configured message size limit")
    files = [('query', (None, array, 'application/json'))]
    files.extend(('blobs', ('blobs', blob, 'application/octet-stream'))
                 for blob in blobs)
    return files


def http_response(response, limit, release):
    if response.status_code != 200:
        raise ProtocolError(
            f"HTTP {response.status_code} without a database response")
    data = bytearray()
    for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
        if len(data) + len(chunk) > limit:
            raise ProtocolError(
                "Response exceeds the configured message size limit")
        data.extend(chunk)
    envelope = _decode(data)
    if (not isinstance(envelope, dict) or "json" not in envelope or
            not isinstance(envelope.get("blobs"), list)):
        raise ProtocolError("Invalid HTTP response envelope")
    try:
        blobs = [base64.b64decode(blob, validate=True)
                 for blob in envelope["blobs"]]
    except (ValueError, TypeError) as error:
        raise ProtocolError("Invalid base64 output blob") from error
    return _response(envelope["json"], blobs, release)


def _failure(detail, *, transaction=False):
    status = detail.get("status")
    info = detail.get("info")
    if type(status) is not int or not is_error_status(status) or not isinstance(info, str):
        raise ProtocolError("Invalid query failure")
    header = dict(version=VERSION, status=400, outcome="unknown",
                  code="query_failed", info=info, command_status=status)
    if transaction and status == -1 and detail.get("code") == "unauthenticated":
        header.update(status=401, outcome="rejected", code="unauthenticated")
    return header


def _results(metadata):
    """Only the transaction-level unauthenticated code guarantees no commands ran."""
    if isinstance(metadata, dict):
        return _failure(metadata, transaction=True), []
    _validate_array(metadata)
    if len(metadata) == 1 and isinstance(metadata[0], dict) and "status" in metadata[0]:
        return _failure(metadata[0]), []

    failure = None
    for index, entry in enumerate(metadata):
        if isinstance(entry, dict) and len(entry) == 1:
            detail = next(iter(entry.values()))
            if isinstance(detail, dict) and is_error_status(detail.get("status")):
                # v1 carries the error code on the command itself.
                code = detail.pop("code", None)
                if failure is None:
                    failure = _failure(detail)
                    if "Authenticate" in entry or "RefreshToken" in entry:
                        failure.update(status=401, outcome="rejected",
                                       code=code or "unauthenticated")
        try:
            _, detail = command_result(entry, index)
        except ValueError as error:
            raise ProtocolError("Invalid command response") from error
        if detail is None:
            raise ProtocolError("Missing command response")
    return failure or {"version": VERSION, "status": 200, "outcome": "applied"}, metadata


class _BufferedBlob(io.BytesIO):
    """A v1 blob is complete once the containing envelope has been decoded."""

    exact = io.BytesIO.read

    def successful_bytes(self, size):
        return self.tell()


def _response(metadata, blobs, release):
    """Represent transaction errors without guessing a command or commit outcome."""
    header, metadata = _results(metadata)
    if not metadata and blobs:
        raise ProtocolError("Unexpected blobs without command responses")
    result = QueryResponse(header, metadata, release)
    remaining = iter(blobs)
    count = len(blobs)

    def completed():
        nonlocal count
        count -= 1
        if not count:
            result.finish()

    def next_blob():
        data = next(remaining)
        return ResponseBlob(result, len(data), _BufferedBlob(data), completed)

    result._next_blob = next_blob
    if not count:
        result.finish()
    return result

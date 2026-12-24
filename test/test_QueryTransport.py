"""Wire and streaming tests that require no database or cloud credentials."""

import io
import json
import locale
import struct
import sys
import time
import unittest
import weakref
from types import SimpleNamespace
from unittest.mock import patch

from aperturedb import _protocol_v1
from aperturedb.Connector import Connector, Session
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb._query_wire import (
    BufferedInput, CHUNK_SIZE, ProtocolError, multipart_response,
    native_response)


OK = {"version": 3, "status": 200, "outcome": "applied"}
INVALID = {"version": 3, "status": 400,
           "outcome": "rejected", "code": "invalid_request"}


def native(metadata, blobs=(), header=OK):
    array = metadata if isinstance(metadata, bytes) else json.dumps(
        metadata, ensure_ascii=False).encode()
    fields = json.dumps(header).encode()
    result = struct.pack("!III", len(fields), len(array),
                         len(blobs)) + fields + array
    for blob in blobs:
        result += struct.pack('!Q', len(blob)) + blob
    return result


def multipart(metadata, blobs=(), boundary=b'example-boundary'):
    result = b'--' + boundary + b'\r\nContent-Type: application/json\r\n\r\n'
    result += json.dumps(metadata).encode()
    for blob in blobs:
        result += b'\r\n--' + boundary + b'\r\nContent-Type: application/octet-stream\r\n'
        result += b'Content-Length: ' + \
            str(len(blob)).encode() + b'\r\n\r\n' + blob
    return result + b'\r\n--' + boundary + b'--\r\n'


class FakeSocket:
    def __init__(self, data=b'', fragment=65536):
        self.data = io.BytesIO(data)
        self.fragment = fragment
        self.sent = []
        self.closed = False
        self.received = 0

    def recv(self, size):
        data = self.data.read(min(size, self.fragment))
        self.received += len(data)
        return data

    def sendall(self, data):
        self.sent.append(bytes(data))

    def close(self):
        self.closed = True

    def setsockopt(self, *_):
        pass

    def settimeout(self, *_):
        pass

    def connect(self, *_):
        pass


class FakeHttpResponse:
    def __init__(self, body, version='3', status=200, fragment=113,
                 content_type='multipart/mixed; boundary="example-boundary"', fail_at_eof=False):
        self.body = body
        self.status_code = status
        self.headers = {'Content-Type': content_type}
        if version is not None:
            self.headers["ApertureDB-Version"] = version
        self.headers["ApertureDB-Outcome"] = "applied"
        self.headers["ApertureDB-Array-Size"] = str(len(
            body.partition(b"\r\n\r\n")[2].partition(b"\r\n--example-boundary")[0]))
        self.headers["ApertureDB-Blob-Count"] = str(
            body.count(b"Content-Type: application/octet-stream"))
        self.fragment = fragment
        self.closed = False
        self.fail_at_eof = fail_at_eof
        self.received = 0

    def iter_content(self, chunk_size):
        for offset in range(0, len(self.body), min(chunk_size, self.fragment)):
            data = self.body[offset:offset + min(chunk_size, self.fragment)]
            self.received += len(data)
            yield data
        if self.fail_at_eof:
            raise ProtocolError('Incomplete HTTP transfer framing')

    def close(self):
        self.closed = True


class FakeHttpSession:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.posts = []

    def post(self, url, **kwargs):
        self.posts.append((url, kwargs))
        return next(self.responses)

    def close(self):
        pass


class QueryTransportTests(unittest.TestCase):
    def setUp(self):
        logger = patch('aperturedb.Connector.logger')
        logger.start()
        self.addCleanup(logger.stop)

    def connector(self, data, fragment=65536):
        db = Connector(port=55556, authenticate=False, use_ssl=False,
                       use_keepalive=False)
        db.conn = FakeSocket(data, fragment)
        db.connected = True
        db._protocol_version = 3
        db._wire_input = BufferedInput(db.conn.recv)
        self.addCleanup(db.close)
        return db

    def test_native_and_rest_clones_preserve_disabled_authentication(self):
        for cls in (Connector, ConnectorRest):
            with self.subTest(connector=cls.__name__):
                source = cls(authenticate=False)
                clone = source.clone()
                try:
                    self.assertFalse(clone.should_authenticate)
                    self.assertIs(clone.shared_data, source.shared_data)
                finally:
                    clone.close()
                    source.close()

    def test_native_fragments_token_and_exact_binary_framing(self):
        output = [b'\x00\r\n\xff', b'']
        db = self.connector(
            native([{'FindBlob': {'status': 0}}], output), fragment=1)
        connection = db.conn
        db.shared_data.session = SimpleNamespace(
            session_token='adbs_session')
        response, blobs = db.query(
            [{'FindBlob': {'blobs': True}}], [b'input\x00', b''])
        self.assertEqual(blobs, output)
        self.assertEqual(response[0]['FindBlob']['status'], 0)
        sent = b''.join(connection.sent)
        header = b'{"version":3,"token":"adbs_session"}'
        array = json.dumps([{'FindBlob': {'blobs': True}}]).encode()
        expected = (struct.pack('!III', len(header), len(array), 2) + header + array +
                    struct.pack('!Q', 6) + b'input\x00' + struct.pack('!Q', 0))
        self.assertEqual(sent, expected)
        self.assertFalse(connection.closed)

    def test_native_retains_following_message_bytes(self):
        db = self.connector(
            native([]) + native([{'GetStatus': {'status': 0}}]))
        self.assertEqual(db.query([]), ([], []))
        self.assertEqual(db.query([{'GetStatus': {}}])[
                         0][0]['GetStatus']['status'], 0)

    def test_json_at_every_buffer_split(self):
        metadata = {'text': ['é😃', '\\', '\\"}]', '"[{}]', '\n', {'a': []}]}
        metadata = [metadata]
        data = b' \t\r\n' + json.dumps(metadata, ensure_ascii=False).encode()
        for split in range(1, len(data) + 1):
            with self.subTest(split=split):
                chunks = iter(
                    [b'prefix' + data[:split], data[split:] + b'\xff'])
                source = BufferedInput(lambda _: next(chunks, b''))
                self.assertEqual(source.exact(6), b'prefix')
                self.assertEqual(source.array(len(data), len(data)), metadata)
                self.assertEqual(source.consumed, 6 + len(data))
                self.assertEqual(source.exact(1), b'\xff')

    def test_large_json_followed_by_binary_and_another_response(self):
        # Split an escaped quote at the end of the first receive buffer.
        metadata = ['x' * (CHUNK_SIZE - 3) + '"}]' + 'y' * CHUNK_SIZE]
        blobs = [b'\x00\xff[{}]"', b'']
        db = self.connector(native(metadata, blobs) + native([]))
        self.assertEqual(db.query([]), (metadata, blobs))
        self.assertEqual(db.query([]), ([], []))
        http = self.rest([FakeHttpResponse(
            multipart(metadata, blobs), fragment=CHUNK_SIZE)])
        self.assertEqual(http.query([]), (metadata, blobs))

    def test_streamed_numbers_and_whitespace_before_binary_data(self):
        raw = (b' \r\n[1.25,\r\n 1e-7,\r-0.0, 9007199254740993, true, null, '
               b'-9223372036854775808, 9223372036854775808, 16000000000000000000, '
               b'18446744073709551615, 5e-324, 1.7976931348623157e308] \t\r\n')
        expected = json.loads(raw)
        blobs = [b'\x00\xff\r\n--example-boundary']
        for fragment in (1, 7, CHUNK_SIZE):
            tcp = self.connector(native(raw, blobs), fragment)
            body = multipart([], blobs).replace(b'[]', raw, 1)
            http = self.rest([FakeHttpResponse(body, fragment=fragment)])
            for client in (tcp, http):
                with self.subTest(client=type(client), fragment=fragment):
                    values, received = client.query([])
                    self.assertEqual(received, blobs)
                    self.assertEqual(values, expected)
                    for value, reference in zip(values, expected):
                        self.assertIs(type(value), type(reference))
                    self.assertEqual(values[2].hex(), (-0.0).hex())

    def test_json_numbers_with_decimal_comma_locale(self):
        original = locale.setlocale(locale.LC_NUMERIC)
        self.addCleanup(locale.setlocale, locale.LC_NUMERIC, original)
        for name in ('de_DE.UTF-8', 'fr_FR.UTF-8', 'es_ES.UTF-8', 'German'):
            try:
                locale.setlocale(locale.LC_NUMERIC, name)
            except locale.Error:
                continue
            if locale.localeconv()['decimal_point'] == ',':
                break
        else:
            self.skipTest('No decimal-comma locale installed')

        raw = b'[{"values": [1.25, -0.75, 2.5e-3, 1e-7]}]'
        source = BufferedInput(FakeSocket(raw, fragment=1).recv)
        values = source.array(len(raw), len(raw))[0]['values']
        self.assertEqual(values, [1.25, -0.75, 0.0025, 1e-7])
        self.assertTrue(all(type(value) is float for value in values))
        self.assertEqual(locale.localeconv()['decimal_point'], ',')

    def test_numeric_overflow_discards_response_without_replaying_write(self):
        payloads = (b'[1e400]', b'[-1e400]', b'[1e999999999999999999999999]')
        write = [{'AddEntity': {'class': 'NoReplay'}}]
        for raw in payloads:
            with self.subTest(payload=raw, transport='native'):
                db = self.connector(native(raw, [b'unread']))
                failed = db.conn
                with self.assertRaisesRegex(ProtocolError, 'Invalid response JSON'):
                    db.query(write)
                self.assertTrue(failed.closed)
                self.assertFalse(db.connected)
                self.assertEqual(b''.join(failed.sent).count(b'AddEntity'), 1)
                fresh = FakeSocket(native([]))
                probe = FakeSocket(native([], header=INVALID))
                with patch('aperturedb.Connector.socket.socket', side_effect=[probe, fresh]):
                    self.assertEqual(db.query([]), ([], []))
                self.assertNotIn(b'AddEntity', b''.join(fresh.sent))

            with self.subTest(payload=raw, transport='http'):
                failed = FakeHttpResponse(
                    multipart([], [b'unread']).replace(b'[]', raw, 1), fragment=1)
                db = self.rest([failed,
                                FakeHttpResponse(multipart([])), FakeHttpResponse(multipart([]))])
                with self.assertRaisesRegex(ProtocolError, 'Invalid response JSON'):
                    with db.query_stream(write):
                        self.fail(
                            'Overflow must fail before yielding a stream')
                self.assertTrue(failed.closed)
                self.assertFalse(db.connected)
                self.assertEqual(len(db.http_session.posts), 1)
                self.assertEqual(db.query([]), ([], []))
                self.assertEqual(len(db.http_session.posts), 3)

    def test_json_limits_and_invalid_input(self):
        data = b' \t' + b'[' * 256 + b']' * 256
        source = BufferedInput(io.BytesIO(data).read)
        self.assertEqual(source.array(len(data), len(data)), json.loads(data))
        for payload, limit, message in (
                (data, len(data) - 1, 'size limit'),
                (b'[' * 257 + b']' * 257, 1024, 'nesting limit'),
                (b' 42', 1024, 'response array'),
                (b'[}', 1024, 'Invalid response JSON'),
                (b'["\xff"]', 1024, 'Invalid response JSON'),
                (b'[1\x00\x00\x00\x00', 1024, 'Invalid response JSON'),
                (b'["unfinished\\', 1024, 'Invalid response JSON')):
            for fragment in (1, CHUNK_SIZE):
                with self.subTest(message=message, fragment=fragment):
                    source = BufferedInput(FakeSocket(payload, fragment).recv)
                    with self.assertRaisesRegex(ProtocolError, message):
                        source.array(len(payload), limit)

    def test_multipart_header_limits_across_receives(self):
        for fragment in (1, 5, CHUNK_SIZE):
            data = b'key: value\r\n\r\nmore'
            for limit in (9, 10):
                with self.subTest(fragment=fragment, limit=limit):
                    source = BufferedInput(
                        FakeSocket(b'!' + data, fragment).recv)
                    self.assertEqual(source.exact(1), b'!')
                    if limit == 9:
                        with self.assertRaisesRegex(ProtocolError, 'size limit'):
                            source.until(b'\r\n\r\n', limit)
                    else:
                        self.assertEqual(source.until(
                            b'\r\n\r\n', limit), b'key: value')
                        self.assertEqual(source.exact(4), b'more')
                        self.assertEqual(source.consumed, len(data) + 1)

    def test_multipart_json_limit_includes_headers(self):
        body = multipart({'text': 'x' * CHUNK_SIZE})
        source = BufferedInput(io.BytesIO(body).read)
        with self.assertRaisesRegex(ProtocolError, 'size limit'):
            multipart_response(source, 'multipart/mixed; boundary=example-boundary',
                               body.index(b'}'), bool, OK, len(body), 0)

    @unittest.skipUnless(sys.implementation.name == 'cpython', 'Requires reference counting')
    def test_completed_responses_do_not_wait_for_cyclic_gc(self):
        for blobs in ([], [b''], [b'data'], [b'data', b'']):
            for http in (False, True):
                with self.subTest(blobs=blobs, http=http):
                    body = (multipart if http else native)([], blobs)
                    source = BufferedInput(io.BytesIO(body).read)
                    if http:
                        response = multipart_response(
                            source, 'multipart/mixed; boundary=example-boundary', len(body), bool, OK, 2, len(blobs))
                    else:
                        response = native_response(source, len(body), bool)
                    self.assertEqual([b.read() for b in response.blobs], blobs)
                    self.assertTrue(response.complete)
                    ref = weakref.ref(response)
                    del response
                    self.assertIsNone(ref())

    def test_stream_reads_only_current_blob_chunks(self):
        payload = b'x' * (200 * 1024)
        db = self.connector(native([], [payload, b'next']))
        connection = db.conn
        with db.query_stream([]) as response:
            self.assertLessEqual(connection.received, 65536)
            blob = next(response.blobs)
            self.assertEqual(blob.size, len(payload))
            self.assertEqual(blob.read(17), payload[:17])
            with self.assertRaises(RuntimeError):
                db.query([])
            self.assertIs(db.response_header, response.header)
            remaining = b''.join(blob.iter_chunks(8192))
            self.assertEqual(remaining, payload[17:])
            self.assertEqual(next(response.blobs).read(), b'next')
            self.assertTrue(response.complete)
        self.assertFalse(connection.closed)

    def test_completed_stream_does_not_replace_a_newer_response(self):
        first = [{"GetStatus": {"status": 0}}]
        second = [{"FindEntity": {"status": 0, "count": 3}}]
        db = self.connector(native(first) + native(second))
        with db.query_stream([{"GetStatus": {}}]) as stream:
            self.assertTrue(stream.complete)
            result, _ = db.query(
                [{"FindEntity": {"results": {"count": True}}}])
        self.assertEqual(db.response, second)
        self.assertIs(db.response_header, result.header)
        self.assertTrue(db.last_query_ok())

    def test_abandoning_stream_closes_connection(self):
        db = self.connector(native([], [b'a', b'b']))
        connection = db.conn
        with db.query_stream([]) as response:
            self.assertEqual(next(response.blobs).read(), b'a')
        self.assertTrue(connection.closed)
        self.assertFalse(db.connected)

    def test_advancing_past_unread_blob_closes_connection(self):
        db = self.connector(native([], [b'unread', b'next']))
        connection = db.conn
        with self.assertRaises(ProtocolError):
            with db.query_stream([]) as response:
                next(response.blobs)
                next(response.blobs)
        self.assertTrue(connection.closed)

    def test_native_truncation_never_replays_write(self):
        for data in (b'[]', b'[]\0\0', b'[]\0\0\0\1\0',
                     native([], [b'abc'])[:-1]):
            with self.subTest(data=data):
                db = self.connector(data)
                connection = db.conn
                with self.assertRaises(ConnectionError):
                    db.query([{'AddEntity': {'class': 'NoReplay'}}])
                self.assertEqual(
                    b''.join(connection.sent).count(b'AddEntity'), 1)
                self.assertTrue(connection.closed)

    def test_session_rejection_with_blobs_cannot_replay_write(self):
        rejection = {"version": 3, "status": 401,
                     "outcome": "rejected", "code": "unauthenticated"}
        db = self.connector(native([], [b''], rejection))
        db.should_authenticate = True
        db.shared_data.session = Session('token', 3600, time.time())
        connection = db.conn
        with self.assertRaises(ProtocolError):
            db.query([{'AddEntity': {'class': 'NoReplay'}}])
        self.assertEqual(
            b''.join(connection.sent).count(b'AddEntity'), 1)
        self.assertTrue(connection.closed)

    def test_streamed_session_rejection_with_empty_blob_cannot_replay(self):
        rejection = {"version": 3, "status": 401,
                     "outcome": "rejected", "code": "unauthenticated"}
        db = self.connector(native([], [b''], rejection))
        db.should_authenticate = True
        db.shared_data.session = Session('token', 3600, time.time())
        connection = db.conn
        with self.assertRaises(ProtocolError):
            with db.query_stream([{'AddEntity': {'class': 'NoReplay'}}]):
                self.fail(
                    'Malformed rejection must not yield a stream')
        self.assertEqual(
            b''.join(connection.sent).count(b'AddEntity'), 1)
        self.assertTrue(connection.closed)

    def test_error_headers_require_paired_blob_diagnostics(self):
        mismatch = {"version": 3, "status": 400, "outcome": "rejected",
                    "code": "blob_count_mismatch"}
        for header in (mismatch, dict(mismatch, received_blobs=0),
                       dict(mismatch, expected_blobs=1),
                       dict(mismatch, received_blobs=-1, expected_blobs=1),
                       dict(OK, received_blobs=1, expected_blobs=1),
                       dict(OK, code="invalid_request"),
                       dict(OK, outcome="unknown")):
            db = self.connector(native([], header=header))
            with self.subTest(header=header), self.assertRaises(ProtocolError):
                db.query([])
            self.assertFalse(db.connected)

    def test_http_validates_wire_counts_before_returning_results(self):
        for key, value in (("Blob-Count", "1"), ("Array-Size", "3"),
                           ("Array-Size", "4294967296"), ("Version", "3, 3"),
                           ("version", "3"), ("Command-Index", "0")):
            response = FakeHttpResponse(multipart([]))
            response.headers["ApertureDB-" + key] = value
            db = self.rest([response])
            with self.subTest(key=key, value=value), self.assertRaises(ProtocolError):
                db.query([])
            self.assertTrue(response.closed)

    def test_http_json_part_length_agrees_with_array_bytes(self):
        body = multipart([]).replace(b'application/json',
                                     b'application/json\r\nContent-Length: 2')
        response = FakeHttpResponse(body)
        response.headers["aperturedb-version"] = response.headers.pop(
            "ApertureDB-Version")
        self.assertEqual(self.rest([response]).query([]), ([], []))
        for length in (b'1', b'3', b'-2'):
            invalid = FakeHttpResponse(body.replace(
                b'Length: 2', b'Length: ' + length))
            with self.subTest(length=length), self.assertRaises(ProtocolError):
                self.rest([invalid]).query([])
            self.assertTrue(invalid.closed)

    def test_native_rejects_count_bomb_and_excessive_lengths(self):
        for data in (struct.pack("!III", 13, 2, 1 << 24),
                     native([], [b""])[:-8] + struct.pack("!Q", 1 << 63),
                     struct.pack("!III", 4097, 2, 0),
                     struct.pack("!III", 20, (1 << 32) - 1, 0)):
            db = self.connector(data)
            with self.assertRaises(ProtocolError):
                db.query([])

    def test_native_discovery_reopens_after_plaintext_v3_rejection(self):
        probe = FakeSocket(native([], header=INVALID), fragment=1)
        server = FakeSocket(native([]))
        db = Connector(port=55556, authenticate=False, use_ssl=False,
                       use_keepalive=False)
        with patch("aperturedb.Connector.socket.socket", side_effect=[probe, server]):
            db.connect()
            self.assertTrue(probe.closed)
            self.assertEqual(probe.sent, [struct.pack("<III", 8, 1, 1)])
            self.assertFalse(server.sent)
            result, blobs = db.query([])
            self.assertEqual(result.header, OK)
            self.assertEqual(db.response_header, OK)
        db.close()

    def test_invalid_hello_cannot_send_credentials(self):
        for data in [struct.pack("<III", 8, 2, 2), struct.pack("<III", 8, 1, 1), b"\x08"]:
            probe = FakeSocket(data, fragment=1)
            db = Connector(user="user", password="password",
                           use_keepalive=False)
            with self.subTest(data=data), patch("aperturedb.Connector.socket.socket", return_value=probe):
                with self.assertRaises(ProtocolError):
                    db.query([{"GetStatus": {}}])
                self.assertEqual(probe.sent, [struct.pack("<III", 8, 1, 2)])
                self.assertTrue(probe.closed)

    def test_protobuf_partial_response_never_replays_write(self):
        hello = struct.pack("<III", 8, 1, 1)
        server = FakeSocket(hello + struct.pack("<I", 32) + b"x", fragment=1)
        db = Connector(port=55556, authenticate=False,
                       use_ssl=False, use_keepalive=False)
        with patch("aperturedb.Connector.socket.socket", return_value=server):
            with self.assertRaises(ProtocolError):
                db.query([{"AddBlob": {}}], [b"binary"])
            self.assertTrue(server.closed)
            self.assertEqual(server.sent[0], hello)
            self.assertEqual(b"".join(server.sent).count(b"AddBlob"), 1)

    def test_http_discovery_is_unauthenticated_and_requires_a_database_envelope(self):
        for body in [b"<html></html>", b"{}", b'{"json":[],"blobs":["!"]}']:
            response = FakeHttpResponse(body, version=None)
            response.headers = {"Content-Type": "application/json"}
            db = self.rest([response])
            db.shared_data.session = Session("private")
            with self.subTest(body=body), self.assertRaises(ProtocolError):
                db.connect()
            request, = db.http_session.posts
            self.assertNotIn("Authorization", request[1]["headers"])
            self.assertEqual(request[1]["files"][0][1][1], b"[]")
            self.assertTrue(response.closed)

    def test_v1_only_explicit_unauthenticated_rejection_can_retry(self):
        for code, rejected in [("unauthenticated", True), ("forbidden", False), (None, False)]:
            failure = {"status": -1, "info": "Not Authenticated!"}
            if code:
                failure["code"] = code
            with self.subTest(code=code):
                result = _protocol_v1._response(failure, [], lambda _: None)
                self.assertEqual(
                    Connector._is_session_rejected(result.json), rejected)
                self.assertEqual(
                    result.header["outcome"], "rejected" if rejected else "unknown")
                self.assertEqual(result.json, [])
                self.assertTrue(result.complete)

    def test_v1_error_arrays_do_not_claim_a_commit_or_allow_replay(self):
        error = {"status": -1, "info": "rejected", "code": "unauthenticated"}
        for entries in [[error], [{"FindImage": dict(error)}],
                        [{"AddBlob": {"status": 0}}, {"FindImage": {"status": 4, "info": "too large"}}]]:
            with self.subTest(entries=entries):
                response = _protocol_v1._response(entries, [], lambda _: None)
                self.assertEqual(response.header["outcome"], "unknown")
                self.assertFalse(Connector._is_session_rejected(response.json))
                self.assertNotEqual(response.header["status"], 200)
                self.assertEqual(len(response.json),
                                 0 if "status" in entries[0] else len(entries))

    def test_native_framing_rejection_retires_the_socket(self):
        for code in ("invalid_request", "unsupported_version"):
            header = {"version": 3, "status": 400,
                      "outcome": "rejected", "code": code}
            db = self.connector(native([], header=header))
            connection = db.conn
            results, blobs = db.query("{}")
            self.assertEqual(results.header, header)
            self.assertEqual((results, blobs), ([], []))
            self.assertTrue(connection.closed)
            self.assertEqual(len(connection.sent), 1)

    def test_unsupported_version_is_never_retried(self):
        db = self.connector(native([], header={**OK, "version": 4}))
        connection = db.conn
        with self.assertRaises(ProtocolError):
            db.query([{"AddEntity": {"class": "X"}}])
        self.assertTrue(connection.closed)
        self.assertEqual(len(connection.sent), 1)

    def test_rollback_preserves_results_across_transports(self):
        array = [{"AddEntity": {"status": 0}}, {"FindEntity": {
            "status": 3, "info": "Expected 1 match but found 0."}}, {"AddImage": None}]
        fields = dict(version=3, status=409,
                      outcome="rolled_back", code="unexpected_count")
        http = FakeHttpResponse(multipart(array), status=409)
        http.headers.update(
            {"ApertureDB-Outcome": "rolled_back", "ApertureDB-Code": "unexpected_count"})
        for db in (self.connector(native(array, header=fields)), self.rest([http])):
            results, blobs = db.query(
                [{"AddEntity": {}}, {"FindEntity": {}}, {"AddImage": {}}])
            self.assertEqual(results, array)
            self.assertEqual(results.header, fields)
            self.assertEqual(db.check_status(results), 3)
            self.assertFalse(db.last_query_ok())

    def test_native_connect_failure_reports_original_cause(self):
        connection = FakeSocket()
        db = Connector(port=55556, authenticate=False, use_ssl=False,
                       use_keepalive=False, retry_max_attempts=1)
        with patch.object(connection, 'connect', side_effect=ConnectionRefusedError('refused')), patch(
                'aperturedb.Connector.socket.socket', return_value=connection):
            with self.assertRaisesRegex(ConnectionError, 'attempts=1: refused') as caught:
                db.connect()
        self.assertTrue(connection.closed)
        # A refused connection says nothing about the server version.
        self.assertNotIn('requires ApertureDB', str(caught.exception))

    def rest(self, responses):
        db = ConnectorRest(use_ssl=False)
        db.should_authenticate = False
        db.http_session.close()
        db.http_session = FakeHttpSession(responses)
        db.connected = True
        db._protocol_version = 3
        self.addCleanup(db.close)
        return db

    def test_http_headers_and_raw_multipart(self):
        blobs = [b'raw\0\xff', b'', b'\r\n--example-boundary\r\ninside blob']
        answer = FakeHttpResponse(multipart([], blobs), fragment=1)
        db = self.rest([answer])
        session = db.http_session
        self.assertEqual(db.query([]), ([], blobs))
        self.assertEqual(len(session.posts), 1)
        self.assertEqual(session.posts[0][1]['files'][0][1][1], b'[]')
        self.assertEqual(session.posts[0][1]
                         ['headers']['ApertureDB-Version'], '3')
        self.assertFalse(session.posts[0][1]['allow_redirects'])
        self.assertEqual(session.posts[0][1]['files'][0][0], 'query')
        self.assertTrue(answer.closed)

    def test_http_blob_upload_uses_the_blobs_filename(self):
        db = self.rest([FakeHttpResponse(multipart([]))])
        session = db.http_session
        db.query([], [b'input'])
        file = session.posts[-1][1]['files'][1]
        self.assertEqual(file[0], 'blobs')
        self.assertEqual(file[1][0], 'blobs')
        self.assertEqual(file[1][1], b'input')

    def test_http_gateway_without_version_3_is_rejected(self):
        envelope = json.dumps({'json': [], 'blobs': []}).encode()
        for version in (None, '2', '4'):
            with self.subTest(version=version):
                probe = FakeHttpResponse(
                    envelope, version=version, content_type='application/json')
                db = self.rest([probe])
                with self.assertRaisesRegex(ProtocolError, "protocol version 3"):
                    db.query([])
                self.assertTrue(probe.closed)
                self.assertFalse(db.connected)

    def test_http_lazy_stream_and_abandonment(self):
        answer = FakeHttpResponse(multipart([], [b'x' * (200 * 1024)]))
        db = self.rest([answer])
        with db.query_stream([]) as response:
            self.assertLess(answer.received, 200 * 1024)
            self.assertEqual(next(response.blobs).read(11), b'x' * 11)
        self.assertTrue(answer.closed)
        self.assertFalse(db.connected)

    def test_http_json_and_current_blob_do_not_read_ahead(self):
        class DelayedResponse(FakeHttpResponse):
            allow_blob = False
            allow_footer = False

            def iter_content(self, chunk_size):
                yield (b'--example-boundary\r\nContent-Type: application/json\r\n\r\n[]')
                if not self.allow_blob:
                    raise AssertionError(
                        'Read a blob header before JSON was consumed')
                yield (b'\r\n--example-boundary\r\nContent-Type: application/octet-stream\r\n'
                       b'Content-Length: 3\r\n\r\nabc')
                if not self.allow_footer:
                    raise AssertionError(
                        'Read the next boundary before advancing the iterator')
                yield b'\r\n--example-boundary--\r\n'

        delayed = DelayedResponse(multipart([], [b"abc"]))
        db = self.rest([delayed])
        with db.query_stream([]) as response:
            self.assertEqual(response.json, [])
            delayed.allow_blob = True
            self.assertEqual(next(response.blobs).read(), b'abc')
            self.assertFalse(response.complete)
            delayed.allow_footer = True
            self.assertEqual(list(response.blobs), [])
            self.assertTrue(response.complete)

    def test_http_truncation_and_transfer_failure_never_replay(self):
        for answer in (FakeHttpResponse(multipart([], [b'blob'])[:-9]),
                       FakeHttpResponse(
                           multipart([], [b'blob']), fail_at_eof=True),
                       FakeHttpResponse(b'redirect', status=307),
                       FakeHttpResponse(b'error', status=500)):
            with self.subTest(answer=answer):
                db = self.rest([answer])
                session = db.http_session
                with self.assertRaises(ConnectionError):
                    db.query([{'AddEntity': {'class': 'NoReplay'}}])
                self.assertEqual(len(session.posts), 1)
                self.assertTrue(answer.closed)

    def test_http_close_failure_releases_active_query_guard(self):
        class FailingClose(FakeHttpResponse):
            def close(self):
                self.closed = True
                raise OSError('Unable to close HTTP response')

        db = self.rest([FailingClose(multipart([], [b'blob'])),
                        FakeHttpResponse(multipart([])),
                        FakeHttpResponse(multipart([]))])
        with self.assertRaises(ConnectionError):
            db.query([])
        self.assertEqual(len(db.http_session.posts), 1)
        self.assertEqual(db.query([]), ([], []))
        self.assertEqual(len(db.http_session.posts), 3)

    def test_http_rejects_invalid_binary_part_size_and_missing_closure(self):
        valid = multipart([], [b'abc'])
        for body in (valid.replace(b'Content-Length: 3', b'Content-Length: -1'),
                     valid.replace(b'Content-Length: 3\r\n', b''),
                     multipart([])[:-8]):
            with self.subTest(body=body):
                source = BufferedInput(io.BytesIO(body).read)
                with self.assertRaises(ProtocolError):
                    with multipart_response(source, 'multipart/mixed; boundary=example-boundary',
                                            1024 * 1024, lambda _: None, OK, 2, 1) as response:
                        list(blob.read() for blob in response.blobs)


if __name__ == '__main__':
    unittest.main()

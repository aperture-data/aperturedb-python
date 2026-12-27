"""Wire and streaming tests that require no database or cloud credentials."""

import io
import json
import locale
import struct
import sys
import time
import unittest
import weakref

import requests
from types import SimpleNamespace
from unittest.mock import patch

from aperturedb import _protocol_v1
from aperturedb.Connector import Connector, Session
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.QueryError import IncompleteBlobError
from aperturedb.types import UploadError, PartialUpload
from aperturedb._query_wire import (
    BufferedInput, CHUNK_SIZE, ProtocolError, http_response,
    native_response)


OK = {"version": 4, "status": 200, "outcome": "completed"}
INVALID = {"version": 4, "status": 400,
           "outcome": "rejected", "code": "invalid_request"}


def encode_array(metadata):
    return metadata if isinstance(metadata, bytes) else json.dumps(
        metadata, ensure_ascii=False).encode()


def record_body(array, blobs, counts=None):
    result = array
    for index, blob in enumerate(blobs):
        if isinstance(blob, dict):
            error = json.dumps(blob, ensure_ascii=False).encode()
            result += struct.pack('!q', -len(error)) + error
            count = len(error)
        else:
            result += struct.pack('!q', len(blob)) + blob
            count = len(blob)
        if counts is not None:
            count = counts[index]
        result += struct.pack('!Q', count)
    return result


def native(metadata, blobs=(), header=OK, *, counts=None):
    array = encode_array(metadata)
    fields = json.dumps(header).encode()
    return (struct.pack("!III", len(fields), len(array), len(blobs))
            + fields + record_body(array, blobs, counts))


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
    def __init__(self, metadata, blobs=(), *, counts=None, version='4',
                 status=200, outcome="completed", fragment=113,
                 content_type='application/json', fail_at_eof=False):
        array = encode_array(metadata)
        self.body = record_body(array, blobs, counts)
        self.status_code = status
        self.headers = {'Content-Type': content_type}
        if version is not None:
            self.headers["ApertureDB-Version"] = version
        self.headers["ApertureDB-Outcome"] = outcome
        self.headers["ApertureDB-Array-Size"] = str(len(array))
        self.headers["ApertureDB-Blob-Count"] = str(len(blobs))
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
        db._protocol_version = 4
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
        header = b'{"version":4,"token":"adbs_session"}'
        array = json.dumps([{'FindBlob': {'blobs': True}}]).encode()
        expected = (struct.pack('!III', len(header), len(array), 2) + header + array +
                    struct.pack('!q6sQ', 6, b'input\x00', 6) + struct.pack('!qQ', 0, 0))
        self.assertEqual(sent, expected)
        self.assertFalse(connection.closed)

    def test_native_batches_small_records_and_passes_large_uploads_through(self):
        large = b'x' * (CHUNK_SIZE + 1)
        blobs = [b'a' * 512] * 256 + [large, b'', b'end']
        db = self.connector(native([]))
        db.query([], blobs)
        chunks = db.conn.sent[1:]
        self.assertEqual(b''.join(chunks), record_body(b'', blobs))
        self.assertIn(large, chunks)
        self.assertTrue(all(0 < len(chunk) <= CHUNK_SIZE
                            for chunk in chunks if chunk != large))
        self.assertLess(len(chunks), 10)

    def test_native_retains_following_message_bytes(self):
        db = self.connector(
            native([]) + native([{'GetStatus': {'status': 0}}]))
        self.assertEqual(db.query([]), ([], []))
        self.assertEqual(db.query([{'GetStatus': {}}])[
                         0][0]['GetStatus']['status'], 0)

    def test_blob_errors_keep_positions_and_allow_the_next_query(self):
        error = {"status": -1, "info": "Échec 😃"}
        binary = json.dumps(error).encode()
        blobs = [binary, error, b'', b'next\xff', error]
        metadata = [{"FindBlob": {"status": 0, "returned": len(blobs),
                                  "blobs_start": 0}}]
        query = [{"FindBlob": {"blobs": True}}]
        for fragment in (1, CHUNK_SIZE):
            frames = native(metadata, blobs) * 2 + native([])
            tcp = self.connector(frames, fragment)
            http = self.rest([FakeHttpResponse(metadata, blobs, fragment=fragment)
                              for _ in range(2)] + [FakeHttpResponse([])])
            for client in (tcp, http):
                with self.subTest(client=type(client), fragment=fragment):
                    results, output = client.query(query)
                    self.assertEqual(results.header, OK)
                    self.assertEqual(results, metadata)
                    self.assertEqual(output, blobs)
                    self.assertTrue(client.last_query_ok())
                    with client.query_stream(query) as stream:
                        self.assertEqual(next(stream).read(), binary)
                        self.assertEqual(next(stream), error)
                        self.assertEqual(next(stream).read(), b'')
                        self.assertEqual(
                            b''.join(next(stream).iter_chunks(2)), b'next\xff')
                        self.assertEqual(next(stream), error)
                        self.assertEqual(list(stream), [])
                        self.assertTrue(stream.complete)
                    self.assertEqual(client.query([]), ([], []))

    def test_blob_error_limits_count_wire_bytes(self):
        error = {"status": -1, "info": "x"}
        error["info"] += "x" * (4096 - len(json.dumps(error)))
        data = native([], [error, b''])
        self.assertEqual(self.connector(data).query([]), ([], [error, b'']))
        for limit in (len(data) - 1, len(data) - 8):
            release = []
            response = native_response(
                BufferedInput(io.BytesIO(data).read), limit, release.append)
            with self.assertRaisesRegex(ProtocolError, 'size limit'):
                next(response)
            self.assertEqual(release, [False])
        error["info"] += "x"
        for db in (self.connector(native([], [error])),
                   self.rest([FakeHttpResponse([], [error])])):
            with self.assertRaisesRegex(ProtocolError, 'blob error size'):
                db.query([])

    def test_partial_blob_reports_the_count_and_preserves_later_slots(self):
        blobs = [b'ab\0\0\0', b'next', b'', b'\0\0']
        counts = [2, 4, 0, 0]
        first = {"status": -1, "info": "Incomplete blob",
                 "size": 5, "successful_bytes": 2}
        last = dict(first, size=2, successful_bytes=0)
        wire = native([], blobs, counts=counts)
        for fragment in (1, CHUNK_SIZE):
            tcp = self.connector(wire * 2 + native([]), fragment)
            http = self.rest([FakeHttpResponse([], blobs, counts=counts, fragment=fragment)
                              for _ in range(2)] + [FakeHttpResponse([])])
            for client in (tcp, http):
                with self.subTest(client=type(client), fragment=fragment):
                    results, output = client.query([])
                    self.assertEqual(results, [])
                    self.assertEqual(output, [first, b'next', b'', last])
                    with client.query_stream([]) as stream:
                        partial = next(stream)
                        self.assertEqual(partial.size, 5)
                        self.assertIsNone(partial.successful_bytes)
                        chunks = partial.iter_chunks(2)
                        self.assertEqual(next(chunks), b'ab')
                        with self.assertRaises(IncompleteBlobError) as failure:
                            list(chunks)
                        self.assertEqual(partial.successful_bytes, 2)
                        self.assertEqual(partial.error, first)
                        self.assertEqual(failure.exception.response, first)
                        full = next(stream)
                        self.assertEqual(full.read(), b'next')
                        self.assertEqual(full.successful_bytes, 4)
                        self.assertIsNone(full.error)
                        self.assertEqual(next(stream).successful_bytes, 0)
                        with self.assertRaises(IncompleteBlobError) as failure:
                            next(stream).read()
                        self.assertEqual(failure.exception.response, last)
                        self.assertEqual(list(stream), [])
                        self.assertTrue(stream.complete)
                    self.assertEqual(client.query([]), ([], []))

    def test_invalid_successful_byte_counts_retire_the_connection(self):
        error = {"status": -1, "info": "missing"}
        size = len(json.dumps(error).encode())
        for blob, count in ((b'', 1), (b'abc', 4), (error, 0),
                            (error, size - 1), (error, size + 1)):
            invalid = native([], [blob], counts=[count])
            for frame in (invalid, invalid[:-1], invalid[:-8]):
                db = self.connector(frame)
                with self.assertRaises(ProtocolError):
                    db.query([])
                self.assertFalse(db.connected)
            for cut in (0, 1, 8):
                answer = FakeHttpResponse([], [blob], counts=[count])
                if cut:
                    answer.body = answer.body[:-cut]
                db = self.rest([answer])
                with self.assertRaises(ProtocolError):
                    db.query([])
                self.assertFalse(db.connected)

    def test_malformed_or_incomplete_blob_errors_abort_the_response(self):
        prefix = native([], [b''])[:-16]
        for raw in (b'\xff\xff', b'[]', b'{}', b'{"status":-1,"info":null}',
                    b'{"status":-1,"info":""}', b'{"status":0,"info":"x"}',
                    b'{"status":-1.0,"info":"x"}', b'{"status":-1,"info":"x","foo":1}',
                    b'{"status":-1,"info":"x","info":"y"}'):
            http = FakeHttpResponse([], [{}])
            record = struct.pack("!q", -len(raw)) + raw + \
                struct.pack("!Q", len(raw))
            http.body = b'[]' + record
            for db in (self.connector(prefix + record), self.rest([http])):
                with self.subTest(raw=raw, client=type(db)), self.assertRaises(ProtocolError):
                    db.query([])
                self.assertFalse(db.connected)
        error = {"status": -1, "info": "missing"}
        truncated = FakeHttpResponse([], [error])
        truncated.body = truncated.body[:-1]
        for db in (self.connector(native([], [error])[:-1]), self.rest([truncated])):
            with self.assertRaises(ProtocolError):
                db.query([])
            self.assertFalse(db.connected)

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
            metadata, blobs, fragment=CHUNK_SIZE)])
        self.assertEqual(http.query([]), (metadata, blobs))

    def test_streamed_numbers_and_whitespace_before_binary_data(self):
        raw = (b' \r\n[1.25,\r\n 1e-7,\r-0.0, 9007199254740993, true, null, '
               b'-9223372036854775808, 9223372036854775808, 16000000000000000000, '
               b'18446744073709551615, 5e-324, 1.7976931348623157e308] \t\r\n')
        expected = json.loads(raw)
        blobs = [b'\x00\xff\r\n--example-boundary']
        for fragment in (1, 7, CHUNK_SIZE):
            tcp = self.connector(native(raw, blobs), fragment)
            http = self.rest([FakeHttpResponse(raw, blobs, fragment=fragment)])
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
                failed = FakeHttpResponse(raw, [b'unread'], fragment=1)
                db = self.rest([failed,
                                FakeHttpResponse([]), FakeHttpResponse([])])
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

    def test_http_message_limits_include_all_record_bytes(self):
        for blobs in ([], [b''], [b'abc', b''], [{"status": -1, "info": "failed"}]):
            with self.subTest(blobs=blobs):
                answer = FakeHttpResponse([], blobs)
                with self.assertRaisesRegex(ProtocolError, 'size limit'):
                    with http_response(answer, len(answer.body) - 1, bool) as response:
                        for blob in response:
                            if not isinstance(blob, dict):
                                blob.read()

    def test_explicit_uploads_use_signed_lengths_and_exact_byte_counts(self):
        uploads = [bytearray(b'a'), UploadError("Échec 😃"),
                   PartialUpload(b'p', 4), PartialUpload(b'', 2), memoryview(b'')]
        error = '{"status":-1,"info":"Échec 😃"}'.encode()
        expected = (b'[]' + struct.pack('!q1sQ', 1, b'a', 1)
                    + struct.pack('!q', -len(error)) + error +
                    struct.pack('!Q', len(error))
                    + struct.pack('!q4sQ', 4, b'p', 1) +
                    struct.pack('!q2sQ', 2, b'', 0)
                    + struct.pack('!qQ', 0, 0))
        header = b'{"version":4}'
        frame = struct.pack('!III', len(header), 2,
                            len(uploads)) + header + expected
        for stream in (True, False):
            native_db = self.connector(native([]))
            rest_db = self.rest([FakeHttpResponse([])])
            for db in (native_db, rest_db):
                if stream:
                    with db.query_stream([], uploads) as reply:
                        self.assertTrue(reply.complete)
                else:
                    self.assertEqual(db.query([], uploads), ([], []))
            self.assertEqual(b''.join(native_db.conn.sent), frame)
            url, options = rest_db.http_session.posts[0]
            request = requests.Request("POST", url, data=options["data"],
                                       headers=options["headers"]).prepare()
            self.assertEqual(
                request.headers["Content-Length"], str(len(expected)))
            self.assertEqual(
                request.headers["ApertureDB-Blob-Count"], str(len(uploads)))
            self.assertEqual(b''.join(request.body), expected)

    def test_partial_upload_padding_is_bounded_and_charged_in_full(self):
        size = 3 * CHUNK_SIZE + 29
        upload = PartialUpload(b'first', size)
        expected_size = 2 + 16 + size
        db = self.rest([FakeHttpResponse([])])
        with patch.object(db, '_message_limit', return_value=expected_size):
            db.query([], [upload])
        body = db.http_session.posts[0][1]["data"]
        self.assertEqual(len(body), expected_size)
        array, length, data, *padding, count = body
        self.assertEqual((array, length, data, count),
                         (b'[]', struct.pack('!q', size), b'first', struct.pack('!Q', 5)))
        self.assertTrue(all(0 < len(piece) <= CHUNK_SIZE for piece in padding))
        self.assertEqual(b''.join(padding), bytes(size - 5))
        for db in (self.rest([]), self.connector(b'')):
            sent = db.http_session.posts if isinstance(
                db, ConnectorRest) else db.conn.sent
            overhead = 0 if isinstance(
                db, ConnectorRest) else 12 + len(b'{"version":4}')
            with patch.object(db, '_message_limit', return_value=expected_size + overhead - 1):
                with self.assertRaisesRegex(ValueError, "size limit"):
                    db.query([], [upload])
            self.assertFalse(sent)

    def test_invalid_uploads_fail_before_writing(self):
        for data, size in ((b'', 0), (b'', -1), (b'abc', 3), (b'abc', 2),
                           (b'', 1 << 63), (b'', True), (b'', 3.5), ({}, 1)):
            with self.subTest(data=data, size=size), self.assertRaises((ValueError, TypeError)):
                PartialUpload(data, size)
        for info in ('', None, b'error'):
            with self.assertRaises(ValueError):
                UploadError(info)
        capacity = 4096 - len(b'{"status":-1,"info":""}')
        exact = 'é' * (capacity // 2) + 'a' * (capacity % 2)
        db = self.rest([FakeHttpResponse([])])
        db.query([], [UploadError(exact)])
        self.assertEqual(
            len(db.http_session.posts[0][1]["data"]), 2 + 16 + 4096)
        invalid = (
            {}, [{}], [{0: 1}], [{"status": -1, "info": "failed"}],
            [b'ok', UploadError(exact + 'x')], [UploadError('\ud800')],
            [UploadError('a' * 4097)], [PartialUpload(b'', (1 << 63) - 1)],
        )
        for uploads in invalid:
            for db in (self.rest([]), self.connector(b'')):
                sent = db.http_session.posts if isinstance(
                    db, ConnectorRest) else db.conn.sent
                with self.assertRaises((ValueError, TypeError)):
                    db.query([], uploads)
                self.assertFalse(sent)

    def test_upload_limit_includes_every_length_and_trailer(self):
        blobs = [b'a' * 64, b'', b'xyz']
        body_size = len(record_body(b'[]', blobs))
        native_size = 12 + len(b'{"version":4}') + body_size
        for http, limit in ((False, native_size), (True, body_size)):
            for available in (limit - 1, limit):
                with self.subTest(http=http, available=available):
                    if http:
                        db = self.rest([FakeHttpResponse([])])
                        sent = db.http_session.posts
                    else:
                        db = self.connector(native([]))
                        sent = db.conn.sent
                    with patch.object(db, '_message_limit', return_value=available):
                        if available < limit:
                            with self.assertRaisesRegex(ValueError, 'size limit'):
                                db.query([], blobs)
                            self.assertFalse(sent)
                        else:
                            self.assertEqual(db.query([], blobs), ([], []))
                            self.assertTrue(sent)

    @unittest.skipUnless(sys.implementation.name == 'cpython', 'Requires reference counting')
    def test_completed_responses_do_not_wait_for_cyclic_gc(self):
        for blobs in ([], [b''], [b'data'], [b'data', b'']):
            for http in (False, True):
                with self.subTest(blobs=blobs, http=http):
                    if http:
                        reply = FakeHttpResponse([], blobs)
                        response = http_response(reply, len(reply.body), bool)
                    else:
                        body = native([], blobs)
                        source = BufferedInput(io.BytesIO(body).read)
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

    def test_lost_backend_response_keeps_connection_without_replaying_write(self):
        header = {"version": 4, "status": 502, "outcome": "unknown",
                  "code": "backend_response_lost"}
        commands = [{"AddBlob": {"class": "NoReplay"}}]
        for stream in (False, True):
            lost = FakeHttpResponse([], status=502, outcome="unknown")
            lost.headers["ApertureDB-Code"] = header["code"]
            http = self.rest([lost, FakeHttpResponse([])])
            tcp = self.connector(native([], header=header) + native([]))
            connection = tcp.conn
            for db in (http, tcp):
                with self.subTest(stream=stream, connector=type(db)):
                    db.should_authenticate = True
                    db.shared_data.session = Session(
                        'token', 3600, time.time())
                    if stream:
                        with db.query_stream(commands, [b'write']) as reply:
                            self.assertEqual(reply.header, header)
                            self.assertEqual(reply.json, [])
                            self.assertTrue(reply.complete)
                    else:
                        results, blobs = db.query(commands, [b'write'])
                        self.assertEqual(results.header, header)
                        self.assertEqual((results, blobs), ([], []))
                        self.assertFalse(db.last_query_ok())
                    self.assertTrue(db.connected)
                    self.assertEqual(db.query([]), ([], []))
            self.assertEqual(len(http.http_session.posts), 2)
            self.assertIs(tcp.conn, connection)
            self.assertEqual(b''.join(connection.sent).count(b'AddBlob'), 1)

    def test_session_rejection_with_blobs_cannot_replay_write(self):
        rejection = {"version": 4, "status": 401,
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
        rejection = {"version": 4, "status": 401,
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

    def test_successful_reads_and_writes_share_one_outcome(self):
        read = {"FindEntity": {"with_class": "Record"}}
        write = {"AddEntity": {"class": "Record"}}
        for commands in ([read], [write], [write, read]):
            results = [{name: {"status": 0}}
                       for command in commands for name in command]
            tcp = self.connector(native(results))
            http = self.rest([FakeHttpResponse(results)])
            for db in (tcp, http):
                with self.subTest(transport=type(db), commands=commands):
                    response, _ = db.query(commands)
                    self.assertEqual(response.header, OK)
                    self.assertEqual(db.response_header, OK)
                    self.assertTrue(db.last_query_ok())

    def test_failed_reads_keep_prior_results_without_replay(self):
        commands = [{"FindBlob": {"blobs": True}}, {"FindEntity": {"unique": True}},
                    {"GetStatus": {}}]
        array = [{"FindBlob": {"status": 0, "returned": 1, "blobs_start": 0}},
                 {"FindEntity": {"status": 3, "info": "No match."}},
                 {"GetStatus": None}]
        for status, code, results, blobs in (
                (409, "unexpected_count", array, [b"diagnostic"]),
                (500, "internal_error", [], [])):
            header = dict(version=4, status=status,
                          outcome="failed", code=code)
            reply = FakeHttpResponse(
                results, blobs, status=status, outcome="failed")
            reply.headers["ApertureDB-Code"] = code
            tcp = self.connector(native(results, blobs, header))
            http = self.rest([reply])
            for db in (tcp, http):
                with self.subTest(transport=type(db), status=status):
                    response, output = db.query(commands)
                    self.assertEqual(response.header, header)
                    self.assertEqual(response, results)
                    self.assertEqual(output, blobs)
                    self.assertFalse(db.last_query_ok())
            self.assertEqual(len(http.http_session.posts), 1)
            self.assertEqual(len(tcp.conn.sent), 1)

    def test_blocked_writes_keep_read_results_and_input_positions(self):
        commands = [{"FindBlob": {"blobs": True}},
                    {"AddBlob": {"class": "Files"}}]
        results = [{"FindBlob": {"status": 0, "returned": 1, "blobs_start": 0}},
                   {"AddBlob": {"status": -1, "info": "Missing upload.", "blob_index": 0}}]
        header = dict(version=4, status=422, outcome="blocked",
                      code="input_unavailable")
        reply = FakeHttpResponse(
            results, [b"first"], status=422, outcome="blocked")
        reply.headers["ApertureDB-Code"] = header["code"]
        tcp = self.connector(native(results, [b"first"], header))
        http = self.rest([reply])
        for db in (tcp, http):
            with self.subTest(transport=type(db)):
                response, output = db.query(
                    commands, [UploadError("unavailable")])
                self.assertEqual(response.header, header)
                self.assertEqual(response, results)
                self.assertEqual(output, [b"first"])
                self.assertFalse(db.last_query_ok())
        self.assertEqual(len(http.http_session.posts), 1)
        self.assertEqual(b"".join(tcp.conn.sent).count(b"AddBlob"), 1)

    def test_stalled_queries_are_not_replayed(self):
        find = {"FindEntity": {"with_class": "Record"}}
        add = {"AddEntity": {"class": "Record"}}
        for command, status, code in (
                (find, 422, "result_too_large"),
                (find, 500, "result_unavailable"),
                (add, 500, "result_unavailable")):
            header = dict(version=4, status=status,
                          outcome="stalled", code=code)
            reply = FakeHttpResponse([], status=status, outcome="stalled")
            reply.headers["ApertureDB-Code"] = code
            tcp = self.connector(native([], header=header))
            http = self.rest([reply])
            for db in (tcp, http):
                with self.subTest(transport=type(db), command=command, status=status):
                    results, _ = db.query([command])
                    self.assertEqual(results.header, header)
                    self.assertFalse(db.last_query_ok())
            self.assertEqual(len(http.http_session.posts), 1)
            self.assertEqual(len(tcp.conn.sent), 1)

    def test_outcome_must_match_query_status_across_transports(self):
        for status, outcome in (
                (200, "rejected"), (200, "rolled_back"), (200, "unknown"),
                (200, "failed"), (200, "blocked"), (200, "stalled"),
                (200, "applied"), (200, "retrieved"), (200, "other"),
                (400, "completed"), (500, "completed"), (500, "applied"),
                (500, "retrieved"), (500, "skipped"), (500, "committed"), (500, "other")):
            header = dict(version=4, status=status, outcome=outcome)
            reply = FakeHttpResponse([], status=status, outcome=outcome)
            if status != 200:
                header["code"] = "invalid_request" if status == 400 else "internal_error"
                reply.headers["ApertureDB-Code"] = header["code"]
            for db in (self.connector(native([], header=header)), self.rest([reply])):
                with self.subTest(transport=type(db), header=header), self.assertRaises(ProtocolError):
                    db.query([])
                self.assertFalse(db.connected)

    def test_error_headers_require_paired_blob_diagnostics(self):
        mismatch = {"version": 4, "status": 400, "outcome": "rejected",
                    "code": "blob_count_mismatch"}
        for header in (mismatch, dict(mismatch, received_blobs=0),
                       dict(mismatch, expected_blobs=1),
                       dict(mismatch, received_blobs=-1, expected_blobs=1),
                       dict(OK, received_blobs=1, expected_blobs=1),
                       dict(OK, code="invalid_request")):
            db = self.connector(native([], header=header))
            with self.subTest(header=header), self.assertRaises(ProtocolError):
                db.query([])
            self.assertFalse(db.connected)

    def test_http_validates_wire_counts_before_returning_results(self):
        for key, value in (("Blob-Count", "1"), ("Array-Size", "3"),
                           ("Array-Size", "4294967296"), ("Version", "4, 4"),
                           ("version", "4"), ("Command-Index", "0")):
            response = FakeHttpResponse([])
            response.headers["ApertureDB-" + key] = value
            db = self.rest([response])
            with self.subTest(key=key, value=value), self.assertRaises(ProtocolError):
                db.query([])
            self.assertTrue(response.closed)

    def test_http_optional_content_length_must_agree_with_body(self):
        for blobs in ([], [b'', b'abc']):
            response = FakeHttpResponse([], blobs)
            response.headers["aperturedb-version"] = response.headers.pop(
                "ApertureDB-Version")
            size = len(response.body)
            response.headers['Content-Length'] = str(size)
            self.assertEqual(self.rest([response]).query([]), ([], blobs))
            for length in (str(size - 1), str(size + 1), '-2', '2, 2', ''):
                invalid = FakeHttpResponse([], blobs)
                invalid.headers['Content-Length'] = length
                with self.subTest(length=length), self.assertRaises(ProtocolError):
                    self.rest([invalid]).query([])
                self.assertTrue(invalid.closed)
        invalid = FakeHttpResponse([])
        invalid.headers.update(
            {'Content-Length': '2', 'Transfer-Encoding': 'chunked'})
        with self.assertRaises(ProtocolError):
            self.rest([invalid]).query([])

    def test_native_rejects_count_bomb_and_excessive_lengths(self):
        for data in (struct.pack("!III", 13, 2, 1 << 24),
                     native([], [b""])[:-16] + struct.pack("!Q", 1 << 63),
                     struct.pack("!III", 4097, 2, 0),
                     struct.pack("!III", 20, (1 << 32) - 1, 0)):
            db = self.connector(data)
            with self.assertRaises(ProtocolError):
                db.query([])

    def test_native_discovery_reopens_after_plaintext_v4_rejection(self):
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
            self.assertEqual(request[1]["data"].array, b"[]")
            self.assertTrue(response.closed)

    def test_v1_rejects_explicit_uploads_before_sending(self):
        for blob in (UploadError("failed"), PartialUpload(b'x', 5)):
            for db in (self.rest([]), self.connector(b'')):
                db._protocol_version = 1
                sent = db.http_session.posts if isinstance(
                    db, ConnectorRest) else db.conn.sent
                with self.assertRaisesRegex(ValueError, "require protocol v4"):
                    db.query([], [b'ok', blob])
                self.assertFalse(sent)

    def test_http_v1_probe_and_upload(self):
        rejected = FakeHttpResponse(b"", status=400)
        rejected.headers = {}

        def legacy(body):
            response = FakeHttpResponse(body)
            response.headers = {"Content-Type": "application/json"}
            return response

        db = self.rest([rejected, legacy(b'{"json":[],"blobs":[]}'),
                        legacy(b'{"json":[{"AddBlob":{"status":0}},{"FindBlob":{"status":0,"returned":2,"blobs_start":0}}],"blobs":["","YQ=="]}')])
        db.shared_data.session = Session("private")
        db.connect()
        self.assertEqual(db.protocol_version, 1)
        result, blobs = db.query([{"AddBlob": {}}, {"FindBlob": {}}], [b"a"])
        self.assertEqual(blobs, [b"", b"a"])
        first, second, query = db.http_session.posts
        self.assertEqual(first[1]["data"].array, b"[]")
        self.assertEqual(second[1]["files"][0][1][1], b"[]")
        for probe in (first, second):
            self.assertNotIn("Authorization", probe[1]["headers"])
        self.assertEqual(query[1]["headers"], {
                         "Authorization": "Bearer private"})
        self.assertEqual(query[1]["files"][1][1][1], b"a")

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
            header = {"version": 4, "status": 400,
                      "outcome": "rejected", "code": code}
            db = self.connector(native([], header=header))
            connection = db.conn
            results, blobs = db.query("{}")
            self.assertEqual(results.header, header)
            self.assertEqual((results, blobs), ([], []))
            self.assertTrue(connection.closed)
            self.assertEqual(len(connection.sent), 1)

    def test_unsupported_version_is_never_retried(self):
        db = self.connector(native([], header={**OK, "version": 3}))
        connection = db.conn
        with self.assertRaises(ProtocolError):
            db.query([{"AddEntity": {"class": "X"}}])
        self.assertTrue(connection.closed)
        self.assertEqual(len(connection.sent), 1)

    def test_rollback_preserves_results_across_transports(self):
        array = [{"AddEntity": {"status": 0}}, {"FindEntity": {
            "status": 3, "info": "Expected 1 match but found 0."}}, {"AddImage": None}]
        fields = dict(version=4, status=409,
                      outcome="rolled_back", code="unexpected_count")
        http = FakeHttpResponse(array, status=409, outcome="rolled_back")
        http.headers["ApertureDB-Code"] = "unexpected_count"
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
        db._protocol_version = 4
        self.addCleanup(db.close)
        return db

    def test_http_request_matches_native_body_with_known_content_length(self):
        blobs = [b'raw\0\xff', b'', b'\r\n--example-boundary\r\ninside blob']
        query = ' \t[{"AddBlob":{"class":"résumé"}}]\n'
        for uploads in ([], blobs):
            answer = FakeHttpResponse([], blobs, fragment=1)
            db = self.rest([answer])
            db.shared_data.session = SimpleNamespace(
                session_token='adbs_session')
            self.assertEqual(db.query(query, uploads), ([], blobs))
            self.assertTrue(answer.closed)
            self.assertEqual(len(db.http_session.posts), 1)
            url, options = db.http_session.posts[0]
            self.assertFalse(options['allow_redirects'])
            # Verify the headers requests will actually transmit, including
            # the framing it chooses for an iterable request body.
            request = requests.Request("POST", url, data=options['data'],
                                       headers=options['headers']).prepare()
            expected = record_body(query.encode(), uploads)
            self.assertEqual(b''.join(request.body), expected)
            self.assertEqual(
                request.headers['Content-Type'], 'application/json')
            self.assertEqual(request.headers['ApertureDB-Version'], '4')
            self.assertEqual(
                request.headers['ApertureDB-Array-Size'], str(len(query.encode())))
            self.assertEqual(
                request.headers['ApertureDB-Blob-Count'], str(len(uploads)))
            self.assertEqual(
                request.headers['Authorization'], 'Bearer adbs_session')
            self.assertEqual(
                request.headers['Content-Length'], str(len(expected)))
            self.assertNotIn('Transfer-Encoding', request.headers)

    def test_http_gateway_without_version_4_is_rejected(self):
        envelope = json.dumps({'json': [], 'blobs': []}).encode()
        for version in (None, '3', '5'):
            with self.subTest(version=version):
                probe = FakeHttpResponse(
                    envelope, version=version, content_type='application/json')
                db = self.rest([probe])
                with self.assertRaisesRegex(ProtocolError, "protocol version 4"):
                    db.query([])
                self.assertTrue(probe.closed)
                self.assertFalse(db.connected)

    def test_http_lazy_stream_and_abandonment(self):
        answer = FakeHttpResponse([], [b'x' * (200 * 1024)])
        db = self.rest([answer])
        with db.query_stream([]) as response:
            self.assertLess(answer.received, 200 * 1024)
            self.assertEqual(next(response.blobs).read(11), b'x' * 11)
        self.assertTrue(answer.closed)
        self.assertFalse(db.connected)

    def test_http_json_and_current_blob_do_not_read_ahead(self):
        class DelayedResponse(FakeHttpResponse):
            allow_blob = False
            allow_next = False

            def iter_content(self, chunk_size):
                yield b'[]'
                if not self.allow_blob:
                    raise AssertionError(
                        'Read a blob header before JSON was consumed')
                yield struct.pack('!q3sQ', 3, b'abc', 3)
                if not self.allow_next:
                    raise AssertionError(
                        'Read the next record before advancing')
                yield struct.pack('!qQ', 0, 0)

        delayed = DelayedResponse([], [b"abc", b''])
        db = self.rest([delayed])
        with db.query_stream([]) as response:
            self.assertEqual(response.json, [])
            delayed.allow_blob = True
            self.assertEqual(next(response.blobs).read(), b'abc')
            self.assertFalse(response.complete)
            delayed.allow_next = True
            self.assertEqual(next(response.blobs).read(), b'')
            self.assertTrue(response.complete)

    def test_http_truncation_and_transfer_failure_never_replay(self):
        truncated = FakeHttpResponse([], [b'blob'])
        truncated.body = truncated.body[:-9]
        for answer in (truncated, FakeHttpResponse([], [b'blob'], fail_at_eof=True),
                       FakeHttpResponse([], fail_at_eof=True),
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

        db = self.rest([FailingClose([], [b'blob']),
                        FakeHttpResponse([]),
                        FakeHttpResponse([])])
        with self.assertRaises(ConnectionError):
            db.query([])
        self.assertEqual(len(db.http_session.posts), 1)
        self.assertEqual(db.query([]), ([], []))
        self.assertEqual(len(db.http_session.posts), 3)

    def test_http_rejects_trailing_bytes_even_across_read_boundaries(self):
        for blobs in ([], [b'abc'], [b''], [{"status": -1, "info": "failed"}]):
            for fragment in (1, CHUNK_SIZE):
                for extra in (b' ', bytes(16)):
                    reply = FakeHttpResponse([], blobs, fragment=fragment)
                    reply.body += extra
                    with self.subTest(blobs=blobs, fragment=fragment), self.assertRaisesRegex(
                            ProtocolError, 'Trailing bytes'):
                        self.rest([reply]).query([])
                    self.assertTrue(reply.closed)

    def test_http_rejects_missing_dimensions_and_wrong_media_type(self):
        for key in ('ApertureDB-Array-Size', 'ApertureDB-Blob-Count', 'Content-Type'):
            answer = FakeHttpResponse([])
            del answer.headers[key]
            with self.subTest(key=key), self.assertRaises(ProtocolError):
                self.rest([answer]).query([])
        answer = FakeHttpResponse([], [b'abc'], content_type='text/plain')
        with self.assertRaises(ProtocolError):
            self.rest([answer]).query([])


if __name__ == '__main__':
    unittest.main()

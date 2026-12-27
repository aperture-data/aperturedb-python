"""Optional live SDK compatibility matrix, with no cloud dependencies.

Set ADB_COMPAT_ENDPOINTS to a JSON array of endpoint objects, for example:
[{"port":55010},
 {"port":55110,"rest":true}].

Endpoints may also specify host, use_ssl, ca_cert, and verify_hostname. The
database username/password default to admin/admin and can be supplied through
ADB_COMPAT_USERNAME and ADB_COMPAT_PASSWORD. Use isolated test databases: each
case inserts uniquely identified blobs and deliberately abandons a read.
"""

import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path

from aperturedb.Connector import Connector
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.Operations import Operations
from aperturedb.types import PartialUpload, UploadError


class ProtocolCompatibilityTests(unittest.TestCase):
    @unittest.skipUnless(os.getenv('ADB_COMPAT_ENDPOINTS'),
                         'Set ADB_COMPAT_ENDPOINTS to test a real 1.0 server')
    def test_native_tls_http_and_streaming_matrix(self):
        endpoints = json.loads(os.environ['ADB_COMPAT_ENDPOINTS'])
        self.assertTrue(endpoints)
        for endpoint in endpoints:
            with self.subTest(port=endpoint['port'], rest=endpoint.get('rest', False)):
                self.exercise_endpoint(endpoint)

    def exercise_endpoint(self, endpoint):
        cls = ConnectorRest if endpoint.get('rest') else Connector
        client = cls(
            host=endpoint.get('host', '127.0.0.1'), port=endpoint['port'],
            user=os.getenv('ADB_COMPAT_USERNAME', 'admin'),
            password=os.getenv('ADB_COMPAT_PASSWORD', 'admin'),
            use_ssl=endpoint.get('use_ssl', False),
            ca_cert=endpoint.get('ca_cert'),
            verify_hostname=endpoint.get('verify_hostname', False))
        try:
            self.exercise_failures(client)
            self.exercise_mixed_upload(client)
            self.exercise_failed_uploads(client)
            self.exercise_partial_video(client)
            for payload in (b'raw\x00\r\n\xff' * (16 * 1024), b''):
                identifier = uuid.uuid4().hex
                add = {'class': 'TransportCompatibility' + identifier,
                       'properties': {'transport_run': identifier}}
                find = {'blobs': True, 'with_class': add['class'],
                        'constraints': ['$transport_run', '==', identifier]}
                response, blobs = client.query(
                    [{'AddBlob': add}, {'FindBlob': find}], [payload])
                self.assert_success(response)
                self.assertEqual(blobs, [payload])
                with client.query_stream([{'FindBlob': find}]) as response:
                    self.assert_success(response.json)
                    self.assertEqual([b''.join(blob.iter_chunks(8192))
                                      for blob in response.blobs], [payload])
                    self.assertTrue(response.complete)
                with client.query_stream([{'FindBlob': find}]) as response:
                    if payload:
                        self.assertEqual(
                            next(response.blobs).read(1), payload[:1])
                    # Leave either unread bytes or an unread blob header.
                self.assertFalse(client.connected)
                response, blobs = client.query([{'GetStatus': {}}])
                self.assert_success(response)
                self.assertFalse(blobs)
                self.assertEqual(client.response_header["version"], 4)
        finally:
            client.close()

    def exercise_mixed_upload(self, client):
        name = 'TransportOrder' + uuid.uuid4().hex
        uploads = [b'first\x00', b'', b'last\xff']
        commands = []
        for slot in range(len(uploads)):
            commands.append(
                {'AddBlob': {'class': name, 'properties': {'slot': slot}}})
            commands.append({'FindBlob': {'with_class': name, 'blobs': True,
                                          'constraints': ['$slot', '==', slot]}})
        try:
            result, blobs = client.query(commands, uploads)
            self.assert_success(result)
            self.assertEqual(blobs, uploads)
        finally:
            result, _ = client.query([{'DeleteBlob': {'with_class': name}}])
            self.assert_success(result)

    def exercise_failed_uploads(self, client):
        name = "UploadStatus" + uuid.uuid4().hex
        commands = [
            {"AddBlob": {"class": name, "properties": {"slot": 0}}},
            {"AddBlob": {"class": name, "if_not_found": ["$slot", "==", 0]}},
            {"AddBlob": {"class": name, "if_not_found": ["$slot", "==", 1]}},
            {"AddBlob": {"class": name}},
            {"AddBlob": {"class": name, "properties": {"slot": 4}}},
        ]
        failure = UploadError("Source unavailable 😃")
        try:
            results, blobs = client.query(commands, [
                b"first", failure, failure, PartialUpload(b"prefix", 200000), b""])
            self.assertEqual(results.header, {
                "version": 4, "status": 200, "outcome": "completed"})
            self.assertEqual(blobs, [])
            self.assertFalse(client.last_query_ok())
            self.assertEqual([row["AddBlob"]["status"]
                              for row in results], [0, 2, -1, -1, 0])
            for index in (2, 3):
                self.assertEqual(
                    results[index]["AddBlob"]["blob_index"], index)
                self.assertTrue(results[index]["AddBlob"]["info"])
            # The missing upload is unnecessary when a conditional add finds a match.
            matched, blobs = client.query([commands[1]], [failure])
            self.assertEqual(matched.header, {
                "version": 4, "status": 200, "outcome": "completed"})
            self.assertEqual(matched[0]["AddBlob"]["status"], 2)
            self.assertFalse(blobs)
            self.assertTrue(client.last_query_ok())

            find = {"FindBlob": {"with_class": name,
                                 "sort": "slot", "blobs": True}}
            blocked = {"version": 4, "status": 422, "outcome": "blocked",
                       "code": "input_unavailable"}
            results, blobs = client.query([commands[3]], [failure])
            self.assertEqual(results.header, blocked)
            self.assertEqual(results[0]["AddBlob"]["blob_index"], 0)
            self.assertEqual(results[0]["AddBlob"]["status"], -1)
            self.assertFalse(client.last_query_ok())
            self.assertFalse(blobs)

            with client.query_stream([find, commands[2], commands[3]],
                                     [failure, PartialUpload(b"prefix", 12)]) as reply:
                self.assertEqual(reply.header, blocked)
                self.assertEqual(reply.json[0]["FindBlob"]["status"], 0)
                for index in (1, 2):
                    detail = reply.json[index]["AddBlob"]
                    self.assertEqual(detail["status"], -1)
                    self.assertEqual(detail["blob_index"], index - 1)
                self.assertEqual([blob.read()
                                 for blob in reply.blobs], [b"first", b""])

            search = {"FindDescriptor": {"with_class": name, "engine": "Flat",
                                         "k_neighbors": 1}}
            results, blobs = client.query([search], [failure])
            self.assertEqual(results.header, blocked)
            self.assertEqual(results[0]["FindDescriptor"]["blob_index"], 0)
            self.assertEqual(results[0]["FindDescriptor"]["status"], -1)
            self.assertFalse(blobs)
            self.assertFalse(client.last_query_ok())

            results, blobs = client.query([find])
            self.assert_success(results)
            self.assertEqual(blobs, [b"first", b""])
        finally:
            results, _ = client.query([{"DeleteBlob": {"with_class": name}}])
            self.assert_success(results)

    def exercise_partial_video(self, client):
        import cv2
        import numpy as np

        # Independent JPEG frames keep the beginning decodable without the tail.
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.avi"
            writer = cv2.VideoWriter(str(path), cv2.VideoWriter_fourcc(*"MJPG"),
                                     12, (64, 48))
            self.assertTrue(writer.isOpened())
            try:
                rng = np.random.default_rng(42)
                for _ in range(32):
                    writer.write(rng.integers(0, 256, (48, 64, 3), np.uint8))
            finally:
                writer.release()
            video = path.read_bytes()
        upload = PartialUpload(video[:len(video) // 2], len(video))
        name = "PartialVideo" + uuid.uuid4().hex
        early = Operations().interval(1, 7, 2).get_operations_arr()
        late = Operations().frames([1, 31]).get_operations_arr()
        commands = [
            {"AddVideo": {"class": name, "operations": late}},
            {"AddVideo": {"class": name}},
            {"AddVideo": {"class": name, "operations": early}},
        ]
        try:
            with client.query_stream(commands, [upload] * 3) as reply:
                self.assertEqual(reply.header, {
                    "version": 4, "status": 200, "outcome": "completed"})
                self.assertEqual([row["AddVideo"]["status"]
                                  for row in reply.json], [-1, -1, 0], reply.json)
                self.assertEqual(list(reply.blobs), [])
            results, _ = client.query([{"FindVideo": {
                "with_class": name, "results": {"list": ["_frame_count"]}}}])
            self.assert_success(results)
            video, = results[0]["FindVideo"]["entities"]
            self.assertEqual(video["_frame_count"], 3)
        finally:
            results, _ = client.query([{"DeleteVideo": {"with_class": name}}])
            self.assert_success(results)

    def exercise_failures(self, client):
        name = "TransportRollback" + uuid.uuid4().hex
        upload = {"AddBlob": {"class": name}}
        result, blobs = client.query([upload])
        self.assertEqual((result, blobs), ([], []))
        self.assertEqual(result.header, {
            "version": 4, "status": 400, "outcome": "rejected",
            "code": "blob_count_mismatch", "expected_blobs": 1, "received_blobs": 0})
        self.assertFalse(client.last_query_ok())

        payload = b"diagnostic data\x00\xff"
        commands = [upload, {"FindBlob": {"with_class": name, "blobs": True}},
                    {"FindEntity": {"with_class": name, "unique": True}}, {"GetStatus": {}}]
        # These whitespace bytes belong to the command array on both transports.
        query = " \n" + json.dumps(commands) + "\t "
        with client.query_stream(query, [payload]) as stream:
            self.assertEqual(stream.header, {
                "version": 4, "status": 409, "outcome": "rolled_back", "code": "unexpected_count"})
            self.assertEqual(stream.json[0]["AddBlob"]["status"], 0)
            self.assertEqual(stream.json[1]["FindBlob"]["blobs_start"], 0)
            self.assertEqual(stream.json[2]["FindEntity"]["status"], 3)
            self.assertEqual(stream.json[3], {"GetStatus": None})
            self.assertEqual([blob.read() for blob in stream.blobs], [payload])
        self.assertFalse(client.last_query_ok())
        current, _ = client.query(
            [{"FindBlob": {"with_class": name, "results": {"count": True}}}])
        self.assert_success(current)
        self.assertEqual(current[0]["FindBlob"]["count"], 0)
        self.assertEqual(result.header["code"], "blob_count_mismatch")

        result, blobs = client.query([
            {"FindBlob": {"with_class": name, "results": {"count": True}}},
            {"FindEntity": {"with_class": name, "unique": True}},
            {"GetStatus": {}}])
        self.assertEqual(result.header, {
            "version": 4, "status": 409, "outcome": "failed", "code": "unexpected_count"})
        self.assertEqual(result[0]["FindBlob"]["count"], 0)
        self.assertEqual(result[1]["FindEntity"]["status"], 3)
        self.assertEqual(result[2], {"GetStatus": None})
        self.assertFalse(blobs)
        self.assertFalse(client.last_query_ok())

    def assert_success(self, response):
        self.assertEqual(response.header, {
                         "version": 4, "status": 200, "outcome": "completed"})

        self.assertIsInstance(response, list, response)
        for command in response:
            self.assertEqual(next(iter(command.values()))
                             ['status'], 0, response)


if __name__ == '__main__':
    unittest.main()

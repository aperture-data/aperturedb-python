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
import unittest
import uuid

from aperturedb.Connector import Connector
from aperturedb.ConnectorRest import ConnectorRest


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
        self.assertEqual(current[0]["FindBlob"]["count"], 0)
        self.assertEqual(result.header["code"], "blob_count_mismatch")

    def assert_success(self, response):
        self.assertEqual(response.header, {
                         "version": 4, "status": 200, "outcome": "applied"})

        self.assertIsInstance(response, list, response)
        for command in response:
            self.assertEqual(next(iter(command.values()))
                             ['status'], 0, response)


if __name__ == '__main__':
    unittest.main()

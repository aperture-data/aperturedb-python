"""Live 0.20.0 tests for the current Python API on native TLS and HTTPS."""
from contextlib import closing
from uuid import uuid4

import pytest

from aperturedb.CommonLibrary import execute_query
from aperturedb.ParallelLoader import ParallelLoader
from aperturedb.QueryError import QueryError
from aperturedb.types import PartialUpload, UploadError
from aperturedb.TensorFlowDataset import ApertureDBTensorFlowDataset
from run_compatibility import read_endpoints, wait_for_endpoint
from test_HelperCompatibility import endpoint_client
from test_QueryErrors import Inputs


ENDPOINTS = read_endpoints()


def setup_module():
    for endpoint in ENDPOINTS:
        wait_for_endpoint(endpoint, protocol_version=1)


@pytest.fixture(params=ENDPOINTS, ids=lambda endpoint: endpoint["host"])
def client(request):
    with closing(endpoint_client(request.param)) as db:
        response, _ = db.query([{"GetStatus": {}}])
        assert db.protocol_version == 1
        assert response[0]["GetStatus"]["version"] == "0.20.0"
        yield db


def test_session_renewal_shared_with_clone(client):
    with closing(client.clone()) as clone:
        first = client.shared_data.session
        first.session_started -= first.session_token_ttl
        response, _ = clone.query([{"GetStatus": {}}])
        assert response[0]["GetStatus"]["status"] == 0
        assert clone.shared_data.session is client.shared_data.session
        assert client.shared_data.session is not first
        assert client.shared_data.session.valid()


def test_request_error_and_next_query(client):
    with pytest.raises(QueryError) as error:
        execute_query(client, [{"AddBlob": {}}], raise_on_error=True)
    assert not client.last_query_ok()
    assert error.value.status == -1
    assert error.value.outcome == "unknown"
    assert error.value.command_index is None
    assert "Expected blobs" in error.value.info
    execute_query(client, [{"GetStatus": {}}], raise_on_error=True)
    assert client.last_query_ok()


def test_unattributed_batch_failure_is_not_retried(client):
    name = "BatchError" + uuid4().hex
    rows = Inputs([([{"AddEntity": {"class": name}}], []),
                   ([{"AddEntity": {"class": 17}}], [])])
    loader = ParallelLoader(client)
    with closing(loader.client), closing(loader.utils.client):
        loader.ingest(rows, numthreads=1, batchsize=2,
                      retry_failed_batches=True)
        failure, = rows.errors
        assert failure.outcome == "unknown"
        assert failure.command_index is None and failure.input_index is None
        assert len(loader.get_times()) == 1 and not rows.results
        count = [{"FindEntity": {"with_class": name, "results": {"count": True}}}]
        assert client.query(count)[0][0]["FindEntity"]["count"] == 0


def test_v4_upload_types_are_rejected_before_sending(client):
    key = uuid4().hex
    command = [{"AddBlob": {"properties": {"sdk_run": key}}}]
    with pytest.raises(ValueError, match="require protocol v4"):
        client.query(command, [UploadError("unavailable")])
    with pytest.raises(ValueError, match="require protocol v4"):
        with client.query_stream(command, [PartialUpload(b"first", 10)]):
            pytest.fail("Partial upload sent over protocol v1")
    results, _ = client.query([{"FindBlob": {
        "constraints": {"sdk_run": ["==", key]}, "results": {"count": True}}}])
    assert results[0]["FindBlob"]["count"] == 0


def test_binary_round_trip_and_paging(client):
    key = uuid4().hex
    constraints = {"sdk_run": ["==", key]}
    payloads = [b"\x00\xff\r\n" * 16384, b"", b"end"]
    commands = [{"AddBlob": {"properties": {"sdk_run": key, "label": i}}}
                for i in range(len(payloads))]
    find = [{"FindBlob": {"constraints": constraints,
                          "sort": "label", "blobs": True}}]
    execute_query(client, commands, payloads, raise_on_error=True)
    try:
        _, _, output = execute_query(client, find, raise_on_error=True)
        assert output == payloads
        with client.query_stream(find) as stream:
            assert [b"".join(blob.iter_chunks(8192))
                    for blob in stream.blobs] == payloads
            assert stream.complete
        with client.query_stream(find) as stream:
            assert next(stream.blobs).read(1) == payloads[0][:1]
        assert not client.connected
        execute_query(client, [{"GetStatus": {}}], raise_on_error=True)
        assert client.protocol_version == 1
        dataset = ApertureDBTensorFlowDataset(
            client, find, label_prop="label", batch_size=2)
        with closing(dataset.client):
            assert dataset.total_elements == len(payloads)
            assert list(dataset.generator()) == list(
                zip(payloads, range(len(payloads))))
    finally:
        execute_query(client, [{"DeleteBlob": {"constraints": constraints}}],
                      raise_on_error=True)

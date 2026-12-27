"""Request errors and per-input diagnostics for buffered and parallel queries."""

from copy import deepcopy
import json
import os
from uuid import uuid4
from unittest.mock import Mock

import pytest

from aperturedb.CommonLibrary import execute_query
from aperturedb.Connector import Connector
from aperturedb.types import QueryResults, UploadError
from aperturedb.ParallelLoader import ParallelLoader
from aperturedb.ParallelQuery import ParallelQuery
from aperturedb.ParallelQuerySet import ParallelQuerySet
from aperturedb.QueryError import QueryError
from aperturedb.Utils import Utils


class Inputs(list):
    def __init__(self, rows):
        super().__init__(rows)
        self.errors = []
        self.results = {}

    def error_handler(self, error):
        self.errors.append(error)

    def response_handler(self, query, blobs, response, output, index):
        self.results[index] = (query, blobs, response, output)


def client(*responses):
    db = Mock()
    db.clone.return_value = db
    db.query.side_effect = [([{"GetStatus": {"status": 0}}], []), *responses]
    return db


def add(index):
    return [{"AddEntity": {"class": "Record", "properties": {"i": index}}}], []


def failure(**changes):
    return {"status": -1, "info": "Check this field.", **changes}


def rejection(names, index, status=-1, code=None, outcome="rejected"):
    header = {"version": 4, "status": 409 if status == 3 else 422, "outcome": outcome,
              "code": code or ("unexpected_count" if status == 3 else "invalid_command")}
    return QueryResults([{name: failure(status=status) if i == index else None}
                         for i, name in enumerate(names)], header)


def test_result_slice_preserves_the_transaction_outcome():
    results = rejection(["AddEntity", "FindEntity"], 1,
                        status=3, outcome="rolled_back")
    results[0] = {"AddEntity": {"status": 0}}
    first = results[:1]
    assert first == [{"AddEntity": {"status": 0}}]
    assert first.header == results.header
    first.header.clear()
    assert results.header["outcome"] == "rolled_back"


def test_utils_raises_structured_error_without_logging_inputs(caplog):
    db = Mock()
    db.clone.return_value = db
    error = rejection(["FindEntity", "AddBlob"], 1, code="forbidden")
    db.query.return_value = error, []
    query = [{"FindEntity": {}}, {"AddBlob": {"class": "PrivateInput"}}]
    with pytest.raises(QueryError) as caught:
        Utils(db).execute(query, [b"private blob"])
    failure = caught.value
    assert failure.response is error[1]["AddBlob"]
    assert failure.info == error[1]["AddBlob"]["info"]
    assert failure.code == "forbidden"
    assert failure.command_index == 1 and failure.command == "AddBlob"
    assert failure.input_index is None
    assert failure.query is query and failure.blobs == [b"private blob"]
    assert "PrivateInput" not in caplog.text
    assert "private blob" not in str(failure)


def test_raw_status_checks_positive_and_negative_failures():
    db = Connector(connect=False)
    for status in (-1, 3, 5):
        db.response = [{"AddEntity": {"status": 0}},
                       {"FindEntity": failure(status=status)}]
        assert db.check_status(db.response) == status
        assert not db.last_query_ok()
    db.response = [{"AddEntity": {"status": 2}}, {"FindEntity": {"status": 1}}]
    db.response_header = {"status": 200, "outcome": "completed", "version": 4}
    assert db.last_query_ok()


@pytest.mark.parametrize("status", [0, 1, 2])
def test_strict_status_policy_preserves_completed_request(status):
    db = Mock()
    db.clone.return_value = db
    detail = {"status": status}
    accepted = [0] if status else [1, 2]
    db.query.return_value = [
        {"AddEntity": {"status": accepted[0]}}, {"AddEntity": detail}], []
    with pytest.raises(QueryError) as caught:
        Utils(db).execute(add(0)[0] + add(1)[0], success_statuses=accepted)
    error = caught.value
    assert error.info
    assert error.status == status
    assert error.command_index == 1
    assert error.response is detail and detail == {"status": status}


def test_rejected_connection_check_is_not_treated_as_success():
    db = Mock()
    db.query.return_value = (rejection(["GetStatus"], 0), [])
    with pytest.raises(QueryError) as caught:
        ParallelQuery(db)
    assert caught.value.command == "GetStatus"
    assert caught.value.command_index == 0
    db.clone.assert_not_called()


def test_retry_removes_entire_input_and_rebuilds_references_and_blob_ranges():
    pair = [{"AddBlob": {"class": "File", "_ref": "source"}},
            {"AddEntity": {"class": "Record", "connect": [{"class": "Link", "ref": "source"}]}}]
    rows = Inputs([add(0), (pair, [b"bad"]), add(2), (pair, [b"good"]),
                   ([{"FindFrame": {"blobs": True}}], [])])
    original = deepcopy(list(rows))
    accepted = [{"AddEntity": {"status": 0}}, {"AddBlob": {"status": 0}},
                {"AddEntity": {"status": 2}},
                {"FindFrame": {"status": 0, "returned": 2, "blobs_start": 0}}]
    db = client((rejection(["AddEntity", "AddBlob", "AddEntity", "AddEntity", "AddBlob", "AddEntity", "FindFrame"], 2), []),
                (rejection(["AddEntity", "AddEntity", "AddBlob", "AddEntity",
                 "FindFrame"], 1, status=3, outcome="rolled_back"), []),
                (accepted, [b"x", b"y"]))
    loader = ParallelLoader(db)
    loader.ingest(rows, numthreads=1, batchsize=5, retry_failed_batches=True)
    assert rows == original
    assert [(e.input_index, e.input_command_index, e.command_index, e.command)
            for e in rows.errors] == [(1, 1, 2, "AddEntity"), (2, 0, 1, "AddEntity")]
    assert rows.errors[0].query == pair and rows.errors[0].blobs == [b"bad"]
    requests = [call.args for call in db.query.call_args_list[1:]]
    assert [len(query) for query, _ in requests] == [7, 5, 4]
    assert [blobs for _, blobs in requests] == [
        [b"bad", b"good"], [b"good"], [b"good"]]
    assert requests[2][0][1]["AddBlob"]["_ref"] == 2
    assert requests[2][0][2]["AddEntity"]["connect"][0]["ref"] == 2
    assert list(rows.results) == [0, 3, 4]
    assert rows.results[3] == (pair, [b"good"], accepted[1:3], [])
    assert rows.results[4][-1] == [b"x", b"y"]
    assert len(loader.get_times()) == 3
    assert loader.get_succeeded_queries() == 3
    assert loader.get_succeeded_commands() == 4
    assert loader.get_objects_existed() == 1
    assert loader.error_counter == 2


def test_default_reports_the_original_input_and_leaves_transaction_intact():
    rows = Inputs([add(i) for i in range(4)])
    accepted = [{"AddEntity": {"status": 0}}] * 2
    db = client((accepted, []), (rejection(["AddEntity"] * 2, 1), []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2)
    assert list(rows.results) == [0, 1]
    failure, = rows.errors
    assert failure.input_index == 3 and failure.command_index == 1
    assert failure.query == rows[3][0]
    assert loader.error_counter == 1
    assert loader.get_succeeded_queries() == 2
    assert db.query.call_count == 3


def test_callbacks_use_local_blob_offsets_and_preserve_the_raw_response():
    rows = Inputs([([{"GetMetrics": {"blobs": True}}], []),
                   ([{"FindFrame": {"blobs": True, "group_by_source": True}},
                     {"FindVideo": {"blobs": True, "as_image_container": "jpg"}},
                     {"FindEntity": {}}], []),
                   ([{"FindClip": {"blobs": True, "as_image_container": "jpg"}}], [])])
    metadata = {"_blob_index": 95, "_blobs_start": 201, "blobs_start": 7}
    response = [
        {"GetMetrics": {"status": 0, "returned": 1, "blobs_start": 0}},
        {"FindFrame": {"status": 0, "returned": 2, "blobs_start": 1,
                       "entities": {"a": [{"_blob_index": 1, "data": metadata}],
                                    "b": [{"_blob_index": 1}, {"_blob_index": 2}]}}},
        {"FindVideo": {"status": 0, "returned": 2, "blobs_start": 3,
                       "entities": [{"_blobs_start": 3, "_blobs_count": 2}]}},
        {"FindEntity": failure()},
        {"FindClip": {"status": 0, "returned": 0,
                      "entities": [{"_blobs_start": 5, "_blobs_count": 0}]}},
    ]
    original = deepcopy(response)
    blobs = [b"metrics", b"one", b"two", b"three", b"four"]
    loader = ParallelQuery(client((response, blobs)))
    loader.query(rows, numthreads=1, batchsize=3)
    assert response == original
    assert rows.results[0][-1] == [b"metrics"]
    _, _, group, output = rows.results[1]
    assert output == blobs[1:]
    frames = group[0]["FindFrame"]
    assert frames["blobs_start"] == 0
    assert frames["entities"]["a"] == [{"_blob_index": 0, "data": metadata}]
    assert frames["entities"]["b"] == [{"_blob_index": 0}, {"_blob_index": 1}]
    video = group[1]["FindVideo"]
    assert video["blobs_start"] == 2
    assert video["entities"] == [{"_blobs_start": 2, "_blobs_count": 2}]
    assert "command_index" not in group[2]["FindEntity"]
    assert rows.results[2][-1] == []
    assert rows.results[2][2][0]["FindClip"]["entities"][0]["_blobs_start"] == 0


@pytest.mark.parametrize("row", [
    {"_blob_index": 0}, {"_blob_index": True}, {"_blob_index": 2},
    {"_blobs_start": 1, "_blobs_count": 2},
    {"_blobs_start": 1, "_blobs_count": -1}, {"_blobs_start": 1},
    {"_blob_index": 1, "_blobs_start": 1, "_blobs_count": 1},
])
def test_invalid_blob_positions_prevent_all_callbacks(row):
    db = Mock()
    db.query.return_value = (
        [{"FindBlob": {"status": 0, "returned": 1, "blobs_start": 0}},
         {"FindVideo": {"status": 0, "returned": 1, "blobs_start": 1,
                        "entities": [row]}}],
        [b"one", b"two"])
    callback = Mock()
    with pytest.raises(QueryError) as failure:
        execute_query(db, [{"FindBlob": {"blobs": True}}, {"FindVideo": {"blobs": True}}],
                      response_handler=callback, raise_on_error=True)
    callback.assert_not_called()
    assert failure.value.status is None
    assert failure.value.command_index is None


@pytest.mark.parametrize("detail", [
    QueryResults([], {"status": 500, "version": 4,
                 "outcome": "stalled", "code": "result_unavailable"}),
    rejection(["AddEntity"] * 2, 1,
              code="write_unconfirmed", outcome="unknown"),
    rejection(["AddEntity"] * 2, 1, code="internal_error"),
    rejection(["AddEntity"] * 2, 1, code="forbidden"),
    rejection(["AddEntity"] * 2, 1, status=4),
    rejection(["AddEntity"], 0),
    rejection(["AddBlob", "AddEntity"], 1),
    QueryResults([], {"status": 500, "version": 4,
                 "outcome": "unknown", "code": "write_unconfirmed"}),
    QueryResults([{"AddEntity": failure()}, {"AddEntity": failure()}],
                 {"status": 422, "version": 4, "outcome": "rejected", "code": "invalid_command"}),
])
def test_replay_requires_confirmed_no_changes_and_an_exact_position(detail):
    rows = Inputs([add(0), add(1)])
    db = client((detail, []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2, retry_failed_batches=True)
    assert db.query.call_count == 2
    assert loader.get_succeeded_queries() == 0
    assert rows.errors
    assert not rows.results


@pytest.mark.parametrize("response", [
    [{"AddEntity": {"status": 0}}],
    [{"AddEntity": {"status": 0}}] * 3,
    [{"AddEntity": {"status": 0}}, {"FindEntity": {"status": 0}}],
    [{"AddEntity": {"status": 0}}, {"AddEntity": {"status": True}}],
    [{"AddEntity": {"status": 0}}, {
        "AddEntity": None}],
    [{"AddEntity": {"status": 0}}, {
        "AddEntity": failure(code="invalid_command")}],
    [{"AddEntity": {"status": 0}}, {
        "AddEntity": failure(outcome="rolled_back")}],
    [{"AddEntity": {"status": 0}}, {"AddEntity": {"status": 3}}],
    [{"AddEntity": {"status": 0}}, {"AddEntity": {
        "status": -1, "info": ""}}],
    [{"AddEntity": {"status": 0}}, {"AddEntity": {
        "status": 0, "blobs_start": 0, "returned": 1}}],
])
def test_malformed_arrays_publish_no_partial_success(response):
    rows = Inputs([add(0), add(1)])
    db = client((response, []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2, retry_failed_batches=True)
    assert db.query.call_count == 2
    assert not rows.results
    error, = rows.errors
    assert error.status is None and error.input_index is None
    assert loader.get_succeeded_commands() == loader.get_succeeded_queries() == 0


@pytest.mark.parametrize("retry", [False, True])
def test_failed_read_retry_requires_opt_in_and_keeps_input_positions(retry):
    read = [{"FindEntity": {"with_class": "Record"}}]
    unique = [{"FindEntity": {"with_class": "Record", "unique": True}}]
    rows = Inputs([(read, []), (unique, []), (read, [])])
    failed = rejection(["FindEntity"] * 3, 1, status=3, outcome="failed")
    success = {"FindEntity": {"status": 0, "count": 0}}
    failed[0] = success
    completed = QueryResults([success, success], {
        "version": 4, "status": 200, "outcome": "completed"})
    db = client((failed, []), (completed, []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=3, retry_failed_batches=retry)
    error, = rows.errors
    assert (error.query_status, error.outcome, error.code) == (
        409, "failed", "unexpected_count")
    assert error.command_index == error.input_index == 1
    assert list(rows.results) == ([0, 2] if retry else [])
    assert db.query.call_count == (3 if retry else 2)
    if retry:
        assert db.query.call_args.args == (read + read, [])
        assert rows.results[0][2].header == completed.header


@pytest.mark.parametrize("status, code", [
    (422, "result_too_large"), (500, "result_unavailable")])
def test_stalled_results_warn_against_repeating_writes(status, code):
    header = {"version": 4, "status": status,
              "outcome": "stalled", "code": code}
    error = QueryError.from_header(header)
    assert "The query executed and any writes committed" in error.info
    assert "Retrieve results separately" in error.info
    assert "Do not repeat the write" in str(error)
    assert "Query failed" not in str(error)


@pytest.mark.parametrize("name", ["AddBlob", "FindDescriptor"])
def test_unavailable_input_preserves_data_and_is_never_retried(name):
    find = {"FindBlob": {"blobs": True}}
    search = {"FindDescriptor": {"with_class": "Vectors", "k_neighbors": 1}}
    unavailable = ({"AddBlob": {"class": "Files"}}
                   if name == "AddBlob" else search)
    missing = UploadError("unavailable")
    rows = Inputs([([search], [bytes(4)]), ([find, unavailable], [missing])])
    detail = failure(blob_index=1)
    header = {"version": 4, "status": 422, "outcome": "blocked",
              "code": "input_unavailable"}
    results = QueryResults([
        {"FindDescriptor": {"status": 0}},
        {"FindBlob": {"status": 0, "returned": 1, "blobs_start": 0}},
        {name: detail}], header)
    output = [b"earlier"]
    db = Mock()
    db.query.return_value = results, output
    errors = []
    code, response, blobs = execute_query(db, [search, find, unavailable],
                                          [bytes(4), missing], error_handler=errors.append)
    assert code == 1 and response is results and blobs == output
    assert response[1]["FindBlob"]["blobs_start"] == 0
    assert errors[0].response is detail and errors[0].blob_index is None

    db = client((results, output))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2, retry_failed_batches=True)
    assert db.query.call_count == 2  # Connection check and the original batch.
    assert not rows.results
    error, = rows.errors
    assert (error.query_status, error.outcome, error.code) == (
        422, "blocked", "input_unavailable")
    assert (error.command_index, error.input_index,
            error.input_command_index) == (2, 1, 1)
    assert error.response["blob_index"] == 1
    assert error.blob_index is None and error.blobs == [missing]


def test_request_error_with_output_cannot_confirm_rollback():
    rows = Inputs([add(0), add(1)])
    db = client((rejection(["AddEntity"] * 2, 1), [b"unexpected"]))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2, retry_failed_batches=True)
    error, = rows.errors
    assert error.status is None
    assert error.input_index is error.command_index is None
    assert db.query.call_count == 2
    assert not rows.results


def test_partial_command_errors_are_reported_without_replay():
    rows = Inputs([add(0), (add(1)[0] + add(2)[0], []), add(3)])
    response = [{"AddEntity": {"status": 0}},
                {"AddEntity": failure(status=3)},
                {"AddEntity": failure()},
                {"AddEntity": {"status": 2}}]
    db = client((response, []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=3, retry_failed_batches=True)
    assert db.query.call_count == 2
    assert [(e.status, e.command_index, e.input_index, e.input_command_index)
            for e in rows.errors] == [(3, 1, 1, 0), (-1, 2, 1, 1)]
    assert list(rows.results) == [0, 1, 2]
    assert loader.get_succeeded_commands() == 2
    assert loader.get_succeeded_queries() == 2
    assert loader.error_counter == 1


def test_failed_output_blobs_keep_their_indices_and_never_replay_a_read():
    rows = Inputs([([{"FindBlob": {"blobs": True}}], []) for _ in range(3)])
    header = {"status": 200, "outcome": "completed", "version": 4}
    results = QueryResults([{"FindBlob": {"status": 0, "blobs_start": start, "returned": count}}
                            for start, count in ((0, 1), (1, 3), (4, 1))], header)
    output = [b'first', failure(), b'next', failure(), b'last']
    db = client((results, output))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=3, retry_failed_batches=True)
    assert db.query.call_count == 2
    assert [(e.input_index, e.command_index, e.blob_index, e.outcome)
            for e in rows.errors] == [(1, 1, 1, "completed"), (1, 1, 3, "completed")]
    for _, _, response, _ in rows.results.values():
        assert response.header == header
        assert response.header is not header
    assert rows.results[0][-1] == [b'first']
    assert rows.results[1][-1] == output[1:4]
    assert rows.results[2][-1] == [b'last']
    assert loader.get_succeeded_queries() == 2
    assert loader.get_succeeded_commands() == 3
    assert loader.error_counter == 1


def test_execute_query_reports_blob_errors_after_delivery():
    db = Mock()
    query = [{"FindBlob": {"blobs": True}}]
    results = [{"FindBlob": {"status": 0, "blobs_start": 0, "returned": 3}}]
    output = [b'first', failure(), b'last']
    db.query.return_value = results, output
    assert execute_query(db, query) == (2, results, output)
    with pytest.raises(QueryError) as caught:
        execute_query(db, query, raise_on_error=True)
    assert caught.value.blob_index == 1
    assert caught.value.response is output[1]


def test_last_rejection_is_not_replayed():
    rows = Inputs([add(0), add(1)])
    db = client((rejection(["AddEntity"] * 2, 0), []),
                (rejection(["AddEntity"], 0), []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2, retry_failed_batches=True)
    assert [e.input_index for e in rows.errors] == [0, 1]
    assert db.query.call_count == 3
    assert loader.get_succeeded_commands() == 0
    assert loader.error_counter == 2


def test_transport_failure_is_not_replayed():
    rows = Inputs([add(0), add(1)])
    db = client(ConnectionError("lost reply"))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2, retry_failed_batches=True)
    assert db.query.call_count == 2
    assert len(loader.get_times()) == loader.error_counter == 1
    error, = rows.errors
    assert error.status is None
    assert error.command_index is error.input_index is None
    assert isinstance(error.__cause__, ConnectionError)


def test_execute_query_preserves_the_transport_cause():
    db = Mock()
    db.query.side_effect = ConnectionError("lost reply")
    with pytest.raises(QueryError) as caught:
        execute_query(db, *add(1), raise_on_error=True)
    assert caught.value.__cause__ is db.query.side_effect
    assert caught.value.status is None


@pytest.mark.parametrize("commands, local", [
    ([], None),
    ([{}], 0),
    ([{"AddEntity": {"_ref": 1}, "AddBlob": {}}], 0),
    ([{"AddEntity": {"_ref": 1}}, {"AddEntity": {"_ref": 1}}], 1),
    ([{"FindImage": {"image_ref": 1}}], 0),
    ([{"FindImage": {"is_connected_to": {"all": [{"ref": "other"}]}}}], 0),
])
def test_invalid_input_is_never_silently_merged(commands, local):
    rows = Inputs([([{"AddEntity": {"_ref": 1}}], []), (commands, [])])
    db = client()
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=2)
    assert db.query.call_count == 1  # Only the initial connection check.
    error, = rows.errors
    assert (error.input_index, error.input_command_index) == (1, local)
    assert error.command_index is None and error.status is None
    assert loader.get_succeeded_queries() == 0


def test_blob_count_is_checked_per_input_before_flattening():
    query = [{"AddBlob": {"class": "File"}}]
    rows = Inputs([(query, []), (query, [b"extra", b"data"]), add(2)])
    db = client(([{"AddEntity": {"status": 0}}], []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1, batchsize=3, retry_failed_batches=True)
    assert [error.input_index for error in rows.errors] == [0, 1]
    assert all(error.command_index is None and error.input_command_index is None
               for error in rows.errors)
    assert db.query.call_count == 2  # Connection check and one valid row.
    assert db.query.call_args.args == add(2)
    assert list(rows.results) == [2]


def test_blob_counts_follow_url_and_descriptor_modes():
    query = [{name: {"url": "https://example.org/file"}}
             for name in ("AddImage", "AddVideo", "AddBlob")]
    query += [{"FindDescriptor": {}}, {"AddDescriptor": {}},
              {"FindDescriptor": {"k_neighbors": 2, "n_descriptors": 3}},
              {"FindDescriptorBatch": {"k_neighbors": 2}},
              {"ClassifyDescriptor": {"set": "Embeddings"}}]
    blobs = [b"stored", b"vectors", b"batch", b"classify"]
    rows = Inputs([(query, blobs)])
    db = client(([{name: {"status": 0}} for cmd in query for name in cmd], []))
    loader = ParallelQuery(db)
    loader.query(rows, numthreads=1)
    assert not rows.errors
    assert db.query.call_args.args == (query, blobs)


def test_failed_set_does_not_drop_later_work_for_unaffected_inputs():
    condition = {"results": {0: {"status": ["==", 2]}}}
    rows = Inputs([([[add(i)[0][0], [condition, add(i)[0]], add(i)[0][0]]], [])
                   for i in range(2)])
    rows.response_handler = None
    db = client(([{"AddEntity": {"status": status}} for status in (2, 0)], []),
                (rejection(["AddEntity"], 0), []), ([{"AddEntity": {"status": 0}}], []))
    loader = ParallelQuerySet(db)
    loader.query(rows, numthreads=1, batchsize=2)
    error, = rows.errors
    assert (error.set_index, error.input_index,
            error.command_index) == (1, 0, 0)
    assert db.query.call_args_list[-1].args == add(1)
    assert loader.get_succeeded_queries() == 1
    assert loader.get_succeeded_commands() == 3


def test_conditional_sets_keep_indices_after_filtering():
    condition = {"results": {0: {"status": ["==", 2]}}}
    rows = Inputs([([[add(i)[0][0], [condition, {"AddBlob": {"class": "File"}}]]],
                    [[[], [bytes([i])]]]) for i in range(3)])
    rows.response_handler = None
    db = client(([{"AddEntity": {"status": status}} for status in (2, 0, 2)], []),
                (rejection(["AddBlob"] * 2, 1), []))
    loader = ParallelQuerySet(db)
    loader.query(rows, numthreads=1, batchsize=3)
    assert len(loader.get_times()) == 2
    assert db.query.call_args.args[1] == [bytes([0]), bytes([2])]
    error, = rows.errors
    assert (error.input_index, error.command_index,
            error.set_index) == (2, 1, 1)
    assert loader.get_succeeded_commands() == 3
    assert loader.get_succeeded_queries() == 1
    assert loader.error_counter == 1
    with pytest.raises(ValueError, match="ParallelQuerySet"):
        loader.query(rows, retry_failed_batches=True)
    rows.use_dask = True
    with pytest.raises(ValueError, match="Dask"):
        ParallelQuery(client()).query(rows, retry_failed_batches=True)


def test_plain_execute_query_distinguishes_request_and_command_errors():
    db = Mock()
    query = [{"FindEntity": {}}]
    failure = {"status": 3, "info": "No matches."}
    errors = []
    for result, response in [(1, rejection(["FindEntity"], 0, 3)), (2, [{"FindEntity": failure}]),
                             (0, [{"FindEntity": {"status": 0}}])]:
        db.query.return_value = response, []
        assert execute_query(db, query, error_handler=errors.append) == (
            result, response, [])
    assert [(error.status, error.command_index)
            for error in errors] == [(3, 0), (3, 0)]


@pytest.mark.skipif(not (os.getenv("ADB_COMPAT_ENDPOINTS") or os.getenv("SDK_LIVE_NATIVE_PORTS")),
                    reason="Configure a disposable ApertureDB instance")
def test_live_attributed_error_and_retry():
    from test.test_HelperCompatibility import endpoint_client

    endpoints = (json.loads(os.environ["ADB_COMPAT_ENDPOINTS"]) if os.getenv("ADB_COMPAT_ENDPOINTS")
                 else [{"port": int(p)} for p in os.environ["SDK_LIVE_NATIVE_PORTS"].split(",")])
    for endpoint in endpoints:
        db = endpoint_client(endpoint)
        name = "BatchError" + uuid4().hex
        insert = {"AddEntity": {"class": name}}
        rows = Inputs(
            [([insert], []), ([insert, {"AddEntity": {"class": 17}}], []), ([insert], [])])
        count = [{"FindEntity": {"with_class": name, "results": {"count": True}}}]
        loader = ParallelLoader(db)
        try:
            loader.ingest(rows, numthreads=1, batchsize=len(rows))
            first, = rows.errors
            assert first.command == "AddEntity" and first.status == -1
            assert (first.command_index, first.input_index,
                    first.input_command_index) == (2, 1, 1)
            assert len(loader.get_times()) == 1 and not rows.results
            loader.ingest(rows, numthreads=1, batchsize=len(
                rows), retry_failed_batches=True)
            assert list(rows.results) == [0, 2]
            assert len(loader.get_times()) == 2
            assert loader.error_counter == 1
            assert loader.get_succeeded_queries() == 2
            assert db.query(count)[0][0]["FindEntity"]["count"] == 2
        finally:
            db.query([{"DeleteEntity": {"with_class": name}}])
            loader.client.close()
            loader.utils.client.close()
            db.close()

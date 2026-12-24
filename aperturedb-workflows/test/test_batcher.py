"""Validate symbolic batch response positions and failure boundaries."""

from unittest.mock import Mock

import pytest

from aperturedb.QueryError import QueryError
from aperturedb.types import QueryResults
from aperturedb_workflows.batcher import SymbolicBatcher


APPLIED = {"version": 3, "status": 200, "outcome": "applied"}


def test_incomplete_input_cannot_use_the_next_inputs_blob():
    execute = Mock()
    batcher = SymbolicBatcher(execute, batch_size=2)
    with pytest.raises(QueryError) as error:
        batcher.add([{"AddBlob": {"class": "Files"}}], [])
    assert error.value.status is None
    assert error.value.command_index is None
    assert batcher.empty()
    execute.assert_not_called()


@pytest.mark.parametrize("response, index, code", [
    (QueryResults([{"FindEntity": None}, {"AddBlob": {"status": -1, "info": "Query failed."}}],
                  {"version": 3, "status": 422, "outcome": "rejected", "code": "invalid_command"}),
     1, "invalid_command"),
    (QueryResults([], {"version": 3, "status": 500, "outcome": "unknown",
                       "code": "write_unconfirmed"}), None, "write_unconfirmed"),
    (QueryResults([{"FindEntity": {"status": 0}},
                   {"AddBlob": {"status": 4, "info": "Result too large."}}],
                  APPLIED), 1, None),
])
def test_rejected_flush_does_not_leave_a_replayable_batch(response, index, code):
    execute = Mock(return_value=(response, []))
    batcher = SymbolicBatcher(execute, 1, prolog=lambda: [
                              {"FindEntity": {"_ref": "scope"}}])
    source = {"AddBlob": {"class": "Files",
                          "connect": {"ref": "scope", "class": "In"}}}
    with pytest.raises(QueryError) as failure:
        batcher.add([source], [b"input"])
    assert failure.value.command_index == index
    assert failure.value.command == ("AddBlob" if index is not None else None)
    assert failure.value.code == code
    assert failure.value.query_status == response.header["status"]
    assert failure.value.outcome == response.header["outcome"]
    assert source["AddBlob"]["connect"]["ref"] == "scope"
    assert batcher.empty()
    batcher.flush()
    execute.assert_called_once()


def test_callback_ranges_skip_prolog_and_other_inputs():
    responses = [{"FindBlob": {"status": 0, "blobs_start": 0, "returned": 1}},
                 {"AddEntity": {"status": 0}},
                 {"FindEntity": {"status": 0}},
                 {"FindVideo": {"status": 0, "blobs_start": 1, "returned": 2,
                                "entities": [{"_blobs_start": 1, "_blobs_count": 2}]}},
                 {"FindEntity": {"status": 0}}]
    execute = Mock(return_value=(QueryResults(responses, APPLIED),
                                 [b"prolog", b"a", b"b"]))
    batcher = SymbolicBatcher(execute, 3, prolog=lambda: [{"FindBlob": {"blobs": True}}],
                              epilog=lambda: [{"FindEntity": {}}])
    batcher.add([{"AddEntity": {"class": "Input"}}])
    callback = Mock(side_effect=RuntimeError("handler failed"))
    with pytest.raises(RuntimeError, match="handler failed"):
        batcher.add(iter([{"FindEntity": {}}, {"FindVideo": {
                    "blobs": True}}]), response_handler=callback)
    callback.assert_called_once_with([
        responses[2],
        {"FindVideo": {"status": 0, "blobs_start": 0, "returned": 2,
                       "entities": [{"_blobs_start": 0, "_blobs_count": 2}]}},
    ], [b"a", b"b"])
    callback_results = callback.call_args.args[0]
    assert callback_results.header == APPLIED
    assert callback_results.header is not APPLIED
    assert responses[3]["FindVideo"]["blobs_start"] == 1
    assert responses[3]["FindVideo"]["entities"][0]["_blobs_start"] == 1
    batcher.flush()
    execute.assert_called_once()

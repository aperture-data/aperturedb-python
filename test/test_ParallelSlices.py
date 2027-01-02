"""Input positions stay tied to the source through slicing and batching."""

import threading
import time
from unittest.mock import Mock, patch

import pytest

from aperturedb import Parallelizer
from aperturedb.ParallelLoader import ParallelLoader
from aperturedb.ParallelQuery import ParallelQuery
from aperturedb.ParallelQuerySet import ParallelQuerySet
from aperturedb.Subscriptable import Subscriptable
from aperturedb.transformers.common_properties import CommonProperties


class Rows(Subscriptable):
    def __init__(self, conditional=False):
        self.conditional = conditional
        self.response_handler = Mock()
        self.error_handler = Mock()

    def __len__(self):
        return 8

    def getitem(self, index):
        command = {"AddEntity": {
            "class": "Item", "properties": {"row": index}}}
        if self.conditional:
            condition = {"results": {0: {"status": ["==", 2]}}}
            return [[command, [condition, {"AddEntity": {"class": "Related"}}]]], []
        return [command], []


def client(*responses):
    db = Mock()
    db.clone.return_value = db
    db.query.side_effect = [([{"GetStatus": {"status": 0}}], []),
                            *((response, []) for response in responses)]
    return db


def results(*statuses):
    return [{"AddEntity": {"status": status}} for status in statuses]


@pytest.mark.parametrize("selection", [
    slice(None, 0), slice(-3, None), slice(None, -1),
    slice(-100, 100, 3), slice(None, None, -1), slice(6, 0, -2),
])
def test_slice_matches_python(selection):
    source = Rows()
    assert list(source[selection]) == list(source)[selection]


def test_zero_step_is_invalid():
    with pytest.raises(ValueError):
        Rows()[::0]


def test_transformer_delegates_source_handlers_and_execution_settings():
    source = Rows()
    source.use_dask = True
    source.sample_count = 3
    transformed = CommonProperties(source)
    assert transformed.use_dask is True
    assert transformed.sample_count == 3
    assert transformed.error_handler is source.error_handler
    assert transformed.response_handler is source.response_handler
    with pytest.raises(AttributeError):
        _ = transformed.conditional


def test_dry_run_does_not_create_indexes_for_a_source_slice():
    source = Rows()
    source.get_indices = Mock()
    db = client()
    loader = ParallelLoader(db, dry_run=True)
    loader.query(source[1::2], batchsize=2, numthreads=1)
    source.get_indices.assert_not_called()
    assert db.query.call_count == 1
    assert loader.get_succeeded_queries() == 4


@pytest.mark.parametrize("loader_type", [ParallelLoader, ParallelQuerySet])
def test_empty_slice_submits_no_commands_or_index_setup(loader_type):
    source = Rows()
    source.get_indices = Mock()
    db = client()
    loader = loader_type(db)
    loader.query(source[:0], numthreads=1)
    source.get_indices.assert_not_called()
    source.response_handler.assert_not_called()
    source.error_handler.assert_not_called()
    assert db.query.call_count == 1  # Connection check.
    assert loader.get_succeeded_queries() == loader.error_counter == 0


@pytest.mark.parametrize("transform", [False, True])
def test_retry_preserves_reversed_source_positions_across_batches(transform):
    source = Rows()
    selected = source[1::2]
    if transform:
        selected = CommonProperties(selected)
    from aperturedb.types import QueryResults
    error = QueryResults([{"AddEntity": None}, {"AddEntity": {"status": -1, "info": "Invalid item"}},
                          {"AddEntity": None}], {"version": 4, "status": 422, "outcome": "rejected",
                                                 "code": "invalid_command"})
    db = client(error, results(0, 0), results(0))
    loader = ParallelQuery(db)
    loader.query(selected[::-1], numthreads=1, batchsize=3,
                 transformers=[CommonProperties] if transform else None,
                 retry_failed_batches=True)
    failure, = source.error_handler.call_args.args
    assert (failure.input_index, failure.command_index) == (5, 1)
    assert failure.query == source[5][0]
    callbacks = source.response_handler.call_args_list
    assert [call.args[-1] for call in callbacks] == [7, 3, 1]
    for call in callbacks:
        assert call.args[0] == source[call.args[-1]][0]
    assert loader.get_succeeded_queries() == 3


def test_conditional_set_keeps_source_positions_after_filtering():
    source = Rows(conditional=True)
    failure = {"status": -1,
               "info": "Unable to return the result"}
    db = client(results(2, 0, 2, 0), [*results(0), {"AddEntity": failure}])
    loader = ParallelQuerySet(db)
    loader.query(source[::2][::-1], numthreads=1, batchsize=4)
    error, = source.error_handler.call_args.args
    assert (error.input_index, error.set_index,
            error.command_index) == (2, 1, 1)
    assert [(call.args[0], call.args[-1]) for call in source.response_handler.call_args_list] == [
        (0, 6), (0, 4), (0, 2), (0, 0), (1, 6), (1, 2)]
    assert loader.get_succeeded_queries() == 3


@pytest.mark.parametrize("materialized", [False, True])
def test_partition_offset_is_applied_once(materialized):
    source = Rows()
    rows = source[2:6] if materialized else source
    db = client(*(results(0, 0) for _ in range(len(rows) // 2)))
    loader = ParallelQuery(db)
    loader.input_offset = 30
    loader.query(rows, numthreads=1, batchsize=2)
    callbacks = source.response_handler.call_args_list
    indices = [call.args[-1] for call in callbacks]
    assert indices == list(range(32, 36) if materialized else range(30, 38))


def test_batched_run_returns_promptly_after_workers_finish():
    completed = []

    def worker(index, generator, start, end, run_event):
        time.sleep(0.01)
        completed.append((index, run_event.is_set(),
                         threading.current_thread()))

    runner = Parallelizer.Parallelizer()
    runner.worker = worker
    start = time.monotonic()
    runner.batched_run(range(2), batchsize=1, numthreads=2, stats=False)
    assert time.monotonic() - start < 0.9
    assert sorted((i, running) for i, running, _ in completed) == [
        (0, True), (1, True)]
    assert all(not thread.is_alive() for _, _, thread in completed)


def test_batched_run_stops_and_joins_workers_on_interrupt():
    started = threading.Event()
    workers = []

    def worker(index, generator, start, end, run_event):
        workers.append(threading.current_thread())
        started.set()
        deadline = time.monotonic() + 5
        while run_event.is_set() and time.monotonic() < deadline:
            time.sleep(0.001)

    def interrupt(**kwargs):
        assert started.wait(2)
        raise KeyboardInterrupt

    runner = Parallelizer.Parallelizer()
    runner.worker = worker
    with patch.object(Parallelizer, "threading", wraps=threading) as module:
        module.Semaphore.return_value.acquire.side_effect = interrupt
        runner.batched_run(range(1), batchsize=1, numthreads=1, stats=False)
    assert len(workers) == 1
    assert not workers[0].is_alive()

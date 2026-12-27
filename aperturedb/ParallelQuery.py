from __future__ import annotations
from functools import partial
from typing import List, Tuple
from aperturedb import Parallelizer
import numpy as np
import logging
import inspect
import threading
import time


from aperturedb.DaskManager import DaskManager
from aperturedb.Connector import Connector
from aperturedb.types import Commands, Blobs
from aperturedb.QueryError import QueryError, QueryInput
from aperturedb.Subscriptable import Wrapper, _for_client
from aperturedb.CommonLibrary import QueryBatch, execute_query, invoke_callback

logger = logging.getLogger(__name__)

_SIMPLE_REFS = {"image_ref", "video_ref", "bounding_box_ref", "polygon_ref",
                "clip_ref", "frame_ref", "roi_1", "roi_2", "src", "dst", "ref"}
_REFERENCE_FIELDS = _SIMPLE_REFS | {
    "_ref", "is_connected_to", "is_endpoint_of", "connect"}


class ParallelQuery(Parallelizer.Parallelizer):
    """
    **Parallel and Batch Querier for ApertureDB**

    This class provides the abstraction for partitioning data into batches,
    so that they may be processed using different threads. It is useful
    when you need to perform many queries or large bulk inserts/updates
    and want to speed up the process by executing them concurrently.

    By using `ParallelQuery`, users can fully utilize their CPU cores and
    network bandwidth to communicate with ApertureDB in parallel.
    For information on JSON queries and batching, see the [ApertureDB JSON API documentation](/query-reference/requests/request-format).

    Args:
        client (Connector): The database connector.
        dry_run (bool, optional): Whether to run in dry run mode. Defaults to False.
    """

    # 0 is success, 2 is object exists
    success_statuses = [0, 2]
    _supports_retries = True

    @classmethod
    def setSuccessStatus(cls, statuses: list[int]):
        cls.success_statuses = statuses

    @classmethod
    def getSuccessStatus(cls):
        return cls.success_statuses

    def __init__(self, client: Connector, dry_run: bool = False):
        super().__init__()
        # Probing connectivity must not require permission to read objects.
        execute_query(client, [{"GetStatus": {}}], raise_on_error=True)
        self.client = client.clone()

        self.dry_run = dry_run

        self.type = "query"

        self.input_offset = 0
        self.retry_failed_batches = False
        self.daskManager = None
        self.batch_command = execute_query
        self.error_counter_lock = threading.Lock()

    @staticmethod
    def generate_batch(batch: QueryBatch) -> Tuple[Commands, Blobs]:
        """Bind references within each input, preserving the source objects."""
        def invalid(info):
            return QueryError({"info": info},
                              item=item, input_command_index=local, set_index=batch.set_index)

        def resolve(ref):
            if type(ref) not in (str, int) or ref not in refs:
                raise invalid(
                    "Use a reference declared earlier in the same input.")
            return refs[ref]

        def remap_condition(condition):
            if isinstance(condition, (list, tuple)):
                return [remap_condition(child) for child in condition]
            if not isinstance(condition, dict):
                return condition
            mapped = condition.copy()
            if "ref" in mapped:
                mapped["ref"] = resolve(mapped["ref"])
            for key in ("any", "all"):
                if key in mapped:
                    mapped[key] = remap_condition(mapped[key])
            return mapped

        commands, blobs = [], []
        for item in batch.inputs:
            item.validate(batch.set_index)
            refs = {}
            for local, command in enumerate(item.query):
                name, body = next(iter(command.items()))
                if not _REFERENCE_FIELDS.intersection(body):
                    commands.append(command)
                    continue
                values = body.copy()
                for key in _SIMPLE_REFS.intersection(body):
                    values[key] = resolve(body[key])
                for key in ("is_connected_to", "is_endpoint_of", "connect"):
                    if key in body:
                        values[key] = remap_condition(body[key])
                if "_ref" in body:
                    ref = body["_ref"]
                    if type(ref) not in (str, int) or ref in refs:
                        raise invalid(
                            "Give each reference a distinct integer or string name.")
                    # Reference IDs must be positive, unlike command positions.
                    values["_ref"] = refs[ref] = len(commands) + 1
                commands.append({name: values})
            blobs.extend(item.blobs)
        return commands, blobs

    def _response_handler(self, set_index):
        handler = getattr(self.generator, "response_handler", None)
        if handler is None:
            return None
        if set_index is not None:
            handler = partial(handler, set_index)
        # Detect a misconfigured callback before submitting any writes.
        inspect.signature(handler).bind(None, None, None, None, None)
        return handler

    def _execute(self, client, batch):
        """Submit one transaction and measure every attempt."""
        error_handler = getattr(self.generator, "error_handler", None)
        strict = getattr(self.generator, "strict_response_validation", False)
        try:
            commands, blobs = self.generate_batch(batch)
        except QueryError as error:
            # No request was sent. There is no server command position or status.
            batch.failed.update(item.index for item in batch.inputs)
            batch.rejected_input = error.input_index
            logger.error("%s", error)
            invoke_callback(strict, error_handler, error)
            with self.error_counter_lock:
                self.error_counter += 1
            return 1, error.response
        if self.dry_run:
            self.times_arr.append(0)
            batch.succeeded_commands = len(commands)
            return 0, []

        handler = self._response_handler(batch.set_index)
        started = time.perf_counter()
        try:
            result, response, _ = self.batch_command(
                client, commands, blobs, success_statuses=self.success_statuses,
                response_handler=handler, batch=batch, error_handler=error_handler,
                strict_response_validation=strict)
        finally:
            self.times_arr.append(time.perf_counter() - started)

        if result:
            with self.error_counter_lock:
                self.error_counter += 1
        return result, response

    def _indexed_inputs(self, batch_start, data):
        """Apply a partition offset once, after resolving any source slice."""
        if isinstance(data, Wrapper):
            for index, item in zip(data._input_indices, data, strict=True):
                yield self.input_offset + index, item
        else:
            yield from enumerate(data, self.input_offset + batch_start)

    def do_batch(self, client: Connector, batch_start: int, data: List[Tuple[Commands, Blobs]]) -> None:
        """Submit independent inputs, preserving generator indices across attempts."""
        items = [QueryInput(index, query, blobs)
                 for index, (query, blobs) in self._indexed_inputs(batch_start, data)]
        while items:
            batch = QueryBatch(items)
            self._execute(client, batch)
            if self.retry_failed_batches and batch.rejected_input is not None and len(items) > 1:
                items = [item for item in items if item.index !=
                         batch.rejected_input]
                continue
            self.actual_stats.append({"succeeded_queries": len(items) - len(batch.failed),
                                      "succeeded_commands": batch.succeeded_commands,
                                      "objects_existed": batch.objects_existed})
            break

    def worker(self, thid: int, generator, start: int, end: int, run_event) -> None:
        # A new connection will be created for each thread
        client = self.client.clone()

        try:
            total_batches = (end - start) // self.batchsize

            if (end - start) % self.batchsize > 0:
                total_batches += 1

            logger.info(
                f"Worker {thid} executing {total_batches} batches, {self.stats=}")
            executed_batches = 0
            for i in range(total_batches):
                if not run_event.is_set():
                    break
                batch_start = start + i * self.batchsize
                batch_end = min(batch_start + self.batchsize, end)

                try:
                    self.do_batch(client, batch_start,
                                  generator[batch_start:batch_end])
                except Exception as e:
                    logger.exception(e)
                    logger.warning(
                        f"Worker {thid} failed to execute batch {i}: [{batch_start},{batch_end}]")
                    with self.error_counter_lock:
                        self.error_counter += 1

                executed_batches += 1
                if self.stats:
                    self.pb.update(batch_end - batch_start)
            logger.info(f"Worker {thid} executed {executed_batches} batches")
        finally:
            # Explicitly close the connection to avoid exhausting server connection limits
            if client is not self.client and hasattr(client, 'close') and callable(client.close):
                client.close()

    def get_objects_existed(self) -> int:
        return sum(stat["objects_existed"]
                   for stat in self.actual_stats)

    def get_succeeded_queries(self) -> int:
        return sum(stat["succeeded_queries"]
                   for stat in self.actual_stats)

    def get_succeeded_commands(self) -> int:
        return sum(stat["succeeded_commands"]
                   for stat in self.actual_stats)

    def query(self, generator, batchsize: int = 1, numthreads: int = 4, stats: bool = False,
              transformers: list = None, retry_failed_batches: bool = False) -> None:
        """
        This function takes as input the data to be executed in specified number of threads.
        The generator yields a tuple : (array of commands, array of blobs)
        Args:
            generator (_type_): The class that generates the queries to be executed.
            batchsize (int, optional): Number of queries per transaction. Defaults to 1.
            numthreads (int, optional): Number of parallel workers. Defaults to 4.
            stats (bool, optional): Show statistics at end of query execution. Defaults to False.
            retry_failed_batches (bool, optional): Retry independent inputs after a rejection,
                read failure or rollback with one identifiable invalid input. Omit that
                input from the retry. Disabled by default. Unsupported with Dask
                and ParallelQuerySet.
            transformers (list, optional): A Transformer class, a callable, or a list of Transformer classes/callables to apply to the data. Defaults to None.
        """

        from aperturedb.transformers.transformer import Transformer

        if transformers is not None:
            if not isinstance(transformers, (list, tuple)):
                transformers = [transformers]
            for t in transformers:
                if not (isinstance(t, type) and issubclass(t, Transformer)) and not callable(t):
                    raise TypeError(
                        "Each transformer must be a subclass of Transformer or a callable.")

        use_dask = hasattr(generator, "use_dask") and generator.use_dask
        if retry_failed_batches and (use_dask or not self._supports_retries):
            raise ValueError(
                "retry_failed_batches requires independent inputs without Dask or ParallelQuerySet")
        self.retry_failed_batches = retry_failed_batches
        if use_dask:
            if transformers or isinstance(generator, Transformer):
                raise ValueError("Transformers cannot be used with Dask mode.")
            self._reset(batchsize=batchsize, numthreads=numthreads)
            self.daskManager = DaskManager(num_workers=numthreads)

        generator = _for_client(generator, self.client)
        if not self.dry_run and hasattr(self, "query_setup"):
            self.query_setup(generator)

        if transformers and len(generator) > 0:
            for transformer in transformers:
                try:
                    sig = inspect.signature(transformer)
                    accepts_client = "client" in sig.parameters or any(
                        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
                except (ValueError, TypeError):
                    accepts_client = False

                if accepts_client:
                    generator = transformer(generator, client=self.client)
                else:
                    generator = transformer(generator)

        if use_dask:
            results, self.total_actions_time = self.daskManager.run(
                self.__class__, self.client, generator, batchsize, stats=stats, dry_run=self.dry_run)
            self.actual_stats = []
            for result in results:
                self.times_arr.extend(result.times_arr)
                with self.error_counter_lock:
                    self.error_counter += result.error_counter
                self.actual_stats.append(
                    {"succeeded_queries": result.succeeded_queries,
                     "succeeded_commands": result.succeeded_commands,
                     "objects_existed": result.objects_existed})
            self.total_actions = sum(
                result.total_actions for result in results)

            if stats:
                self.print_stats()
        else:
            self.batched_run(generator, batchsize, numthreads, stats)

    def print_stats(self) -> None:

        times = np.array(self.times_arr)
        total_queries_exec = len(times)

        print("============ ApertureDB Parallel Query Stats ============")
        print(f"Total time (s): {self.total_actions_time}")
        print(f"Total queries executed: {total_queries_exec}")

        if total_queries_exec == 0:
            print("All queries failed!")

        else:
            mean = np.mean(times)
            std = np.std(times)
            tp = 0 if mean == 0 else 1 / mean * self.numthreads

            print(f"Avg Query time (s): {mean}")
            print(f"Query time std: {std}")
            print(f"Avg Query Throughput (q/s): {tp}")

            i_tp = self.get_succeeded_queries(
            ) / self.total_actions_time if self.total_actions_time > 0 else 0
            print(
                f"Overall insertion throughput ({self.type}/s): {i_tp}")

            if self.error_counter > 0:
                err_perc = 100 * self.error_counter / total_queries_exec
                print(f"Total errors encountered: {self.error_counter}")
                print(f"Errors (%): {err_perc}")

        print("=========================================================")

    def debug_sample(self, **kwargs) -> None:
        """
        Sample the data to be ingested for debugging purposes.
        """
        if "sample_count" in kwargs:
            sample_count = kwargs["sample_count"]
        else:
            sample_count = len(self.generator)

        if sample_count > 0:
            print("Sample of data to be ingested:")
            for i in range(sample_count):
                print(self.generator[i])

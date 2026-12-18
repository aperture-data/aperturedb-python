from __future__ import annotations
from typing import List, Tuple
from aperturedb import Parallelizer
import numpy as np
import logging
import inspect
import threading


from aperturedb.DaskManager import DaskManager
from aperturedb.Connector import Connector
from aperturedb.types import Commands, Blobs, CommandResponses
from aperturedb.CommonLibrary import execute_query

logger = logging.getLogger(__name__)


class ParallelQuery(Parallelizer.Parallelizer):
    """
    **Parallel and Batch Querier for ApertureDB**

    This class provides the abstraction for partitioning data into batches,
    so that they may be processed using different threads. It is useful
    when you need to perform many queries or large bulk inserts/updates
    and want to speed up the process by executing them concurrently.

    By using `ParallelQuery`, users can fully utilize their CPU cores and
    network bandwidth to communicate with ApertureDB in parallel.
    For information on JSON queries and batching, see the [ApertureDB JSON API documentation](/query_language/Overview/API%20Description).

    Args:
        client (Connector): The database connector.
        dry_run (bool, optional): Whether to run in dry run mode. Defaults to False.
    """

    # 0 is success, 2 is object exists
    success_statuses = [0, 2]

    @classmethod
    def setSuccessStatus(cls, statuses: list[int]):
        cls.success_statuses = statuses

    @classmethod
    def getSuccessStatus(cls):
        return cls.success_statuses

    def __init__(self, client: Connector, dry_run: bool = False):
        super().__init__()
        test_string = f"Connection test successful with {client.config}"
        try:
            _, _ = client.query([{"GetSchema": {}}], [])
            logger.info(test_string)
        except Exception as e:
            logger.error(test_string.replace("successful", "failed"))
            raise

        self.client = client.clone()

        self.dry_run = dry_run

        self.type = "query"

        self.responses = []

        self.commands_per_query = 1
        self.blobs_per_query = 0
        self.daskManager = None
        self.batch_command = execute_query
        self.error_counter_lock = threading.Lock()
        self.retry_failed_batches = False

    def generate_batch(self, data: List[Tuple[Commands, Blobs]]) -> Tuple[Commands, Blobs]:
        """
        Here we flatten the individual queries to run them as
        a single query in a batch
        We also update the _ref values and connections refs.

        Args:
            data (list[tuple[Query, Blobs]]): The data to be batched.  Each tuple contains a list of commands and a list of blobs.

        Returns:
            commands (Commands): The batched commands.
            blobs (Blobs): The batched blobs.
        """
        def update_refs(batched_commands):
            updates = {}

            def update_condition(condition):
                if "ref" in condition:
                    condition["ref"] = updates[condition["ref"]]
                for operation in ("any", "all"):
                    for child in condition.get(operation, []):
                        update_condition(child)

            for i, cmd in enumerate(batched_commands):
                if isinstance(cmd, list):
                    # Only parallel queries will work.
                    break
                values = cmd[list(cmd.keys())[0]]
                if "_ref" in values:
                    updates[values["_ref"]] = i + 1
                    values["_ref"] = i + 1
                    assert values["_ref"] < 100000
                for field in ("image_ref", "video_ref", "bounding_box_ref", "polygon_ref",
                              "clip_ref", "frame_ref", "roi_1", "roi_2"):
                    if field in values:
                        values[field] = updates[values[field]]
                for field in ("is_connected_to", "is_endpoint_of"):
                    if field in values:
                        update_condition(values[field])
                if "connect" in values:
                    connections = values["connect"]
                    for connection in connections if isinstance(connections, list) else [connections]:
                        connection["ref"] = updates[connection["ref"]]
                if "src" in values:
                    values["src"] = updates[values["src"]]
                if "dst" in values:
                    values["dst"] = updates[values["dst"]]
                if "ref" in values:
                    values["ref"] = updates[values["ref"]]

            return batched_commands

        q = update_refs([cmd for query in data for cmd in query[0]])
        blobs = [blob for query in data for blob in query[1]]

        return q, blobs

    def call_response_handler(self, q: Commands, blobs: Blobs, r: CommandResponses, b: Blobs):
        try:
            self.generator.response_handler(q, blobs, r, b)
        except BaseException as e:
            logger.exception(e)

    def do_batch(self, client: Connector, batch_start: int,  data: List[Tuple[Commands, Blobs]]) -> None:
        """
        Executes batch of queries and blobs in the database.

        Args:
            client (Connector): The database connector.
            data (list[tuple[Commands, Blobs]]): The data to be batched.  Each tuple contains a list of commands and a list of blobs.

        It also provides a way for invoking a user defined function to handle the
        responses of each of the queries executed. This function can be used to process
        the responses from each of the corresponding queries in [Parallelizer](/python_sdk/parallel_exec/Parallelizer)
        It will be called once per query, and it needs to have 4 parameters:
        - requests
        - input_blobs
        - responses
        - output_blobs
        Example usage:
        ``` python
            class MyQueries(QueryGenerator):
                def process_responses(requests, input_blobs, responses, output_blobs):
                    self.requests.extend(requests)
                    self.responses.extend(responses)
            loader = ParallelLoader(self.client)
            generator = MyQueries()
            loader.ingest(generator)
        ```
        """

        q, blobs = self.generate_batch(data)

        query_time = 0
        worker_stats = {}
        if not self.dry_run:
            response_handler = None
            error_handler = None
            strict_response_validation = False
            if hasattr(self.generator, "response_handler") and callable(self.generator.response_handler):
                response_handler = self.generator.response_handler
            if hasattr(self.generator, "error_handler") and callable(self.generator.error_handler):
                error_handler = self.generator.error_handler
            if hasattr(self.generator, "strict_response_validation") and isinstance(self.generator.strict_response_validation, bool):
                strict_response_validation = self.generator.strict_response_validation

            # if response_handler doesn't support index, just discard the index with a wrapper.
            if response_handler is not None:
                parameter_count = len(inspect.signature(
                    response_handler).parameters)
                if parameter_count < 4 or parameter_count > 5:
                    raise Exception("Bad Signature for response_handler :"
                                    f"expected 6 > args > 3, got {parameter_count}")
                if parameter_count == 4:
                    indexless_handler = response_handler

                    def response_handler(query, qblobs, resp, rblobs, qindex): return indexless_handler(
                        query, qblobs, resp, rblobs)

            # When a batch fails as a whole, it is split in halves and retried,
            # so intermediate failures must not reach the user's error_handler:
            # only the failure of a single query (or of the whole run without
            # retries) is reported.
            will_retry = self.retry_failed_batches and len(data) > 1
            result, r, b = self.batch_command(
                client,
                q,
                blobs,
                ParallelQuery.success_statuses,
                response_handler,
                self.commands_per_query,
                self.blobs_per_query,
                strict_response_validation=strict_response_validation,
                cmd_index=batch_start,
                error_handler=None if will_retry else error_handler)
            if result == 1 and will_retry:
                # The transaction failed and was rolled back as a whole, so
                # nothing from this batch was applied. Retry each half, which
                # isolates the failing queries and lets the others succeed.
                mid = len(data) // 2
                logger.warning(
                    f"Batch of {len(data)} queries at index {batch_start} failed; "
                    f"retrying as {mid} + {len(data) - mid}")
                self.do_batch(client, batch_start, data[:mid])
                self.do_batch(client, batch_start + mid, data[mid:])
                return
            if result == 0:
                query_time = client.get_last_query_time()
                worker_stats["succeeded_commands"] = len(q)
                worker_stats["succeeded_queries"] = len(data)
                worker_stats["objects_existed"] = sum(
                    v['status'] == 2 for i in r for k, v in i.items())
            elif result == 1:
                with self.error_counter_lock:
                    self.error_counter += 1
                worker_stats["succeeded_queries"] = 0
                worker_stats["succeeded_commands"] = 0
                worker_stats["objects_existed"] = 0
            elif result == 2:
                if client.last_query_ok():
                    query_time = client.get_last_query_time()
                # with result 2, some queries might have failed.
                if isinstance(r, list):
                    def filter_per_group(group):
                        return group.items() if isinstance(group, dict) else ()
                    worker_stats["succeeded_commands"] = sum(
                        v['status'] == 0 for i in r for k, v in filter_per_group(i))
                    worker_stats["objects_existed"] = sum(
                        v['status'] == 2 for i in r for k, v in filter_per_group(i))
                    sq = 0
                    for i in range(0, len(r), self.commands_per_query):
                        # Some errors stop the whole query from being executed
                        # https://docs.aperturedata.io/query_language/Overview/Responses#return-status
                        if all(v['status'] == 0 for j in r[i:i + self.commands_per_query] for k, v in filter_per_group(j)):
                            sq += 1
                    worker_stats["succeeded_queries"] = sq
                else:
                    worker_stats["succeeded_commands"] = 0
                    worker_stats["objects_existed"] = 0
                    worker_stats["succeeded_queries"] = 0
        else:
            query_time = 1
            worker_stats["succeeded_commands"] = len(q)
            worker_stats["succeeded_queries"] = len(data)
            worker_stats["objects_existed"] = 0

        # append is thread-safe
        self.times_arr.append(query_time)
        self.actual_stats.append(worker_stats)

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

    def query(self, generator, batchsize: int = 1, numthreads: int = 4, stats: bool = False, transformers: list = None, retry_failed_batches: bool = False) -> None:
        """
        This function takes as input the data to be executed in specified number of threads.
        The generator yields a tuple : (array of commands, array of blobs)
        Args:
            generator (_type_): The class that generates the queries to be executed.
            batchsize (int, optional): Number of queries per transaction. Defaults to 1.
            numthreads (int, optional): Number of parallel workers. Defaults to 4.
            stats (bool, optional): Show statistics at end of query execution. Defaults to False.
            transformers (list, optional): A Transformer class, a callable, or a list of Transformer classes/callables to apply to the data. Defaults to None.
            retry_failed_batches (bool, optional): When a batch fails as a whole transaction, split it in halves and retry each half recursively, so that only the failing queries are lost instead of the whole batch. Not supported with Dask. Defaults to False.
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
        if retry_failed_batches and use_dask:
            raise ValueError("retry_failed_batches cannot be used with Dask mode.")
        self.retry_failed_batches = retry_failed_batches
        if use_dask:
            if transformers or isinstance(generator, Transformer):
                raise ValueError("Transformers cannot be used with Dask mode.")
            self._reset(batchsize=batchsize, numthreads=numthreads)
            self.daskManager = DaskManager(num_workers=numthreads)

        if hasattr(self, "query_setup"):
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
                if result is not None:
                    self.times_arr.extend(result.times_arr)
                    with self.error_counter_lock:
                        self.error_counter += result.error_counter
                    self.actual_stats.append(
                        {"succeeded_queries": result.succeeded_queries,
                         "succeeded_commands": result.succeeded_commands,
                         "objects_existed": result.objects_existed})
            self.total_actions = len(generator.df)

            if stats:
                self.print_stats()
        else:
            # allow subclass to do verification
            if isinstance(self, ParallelQuery) and hasattr(self, 'verify_generator') and callable(self.verify_generator):
                self.verify_generator(generator)
            elif len(generator) > 0:
                if isinstance(generator[0], tuple) and isinstance(generator[0][0], list):
                    # if len(generator[0]) > 0:
                    #
                    #  Not applicable to old style loaders.
                    self.commands_per_query = len(generator[0][0])
                    if len(generator[0][1]):
                        self.blobs_per_query = len(generator[0][1])
                else:
                    logger.error(
                        f"Could not determine query structure from:\n{generator[0]}")
                    logger.error(type(generator[0]))
            logger.info(
                f"Commands per query = {self.commands_per_query}, "
                f"Blobs per query = {self.blobs_per_query}"
            )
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


def execute_batch(q: Commands, blobs: Blobs, db: Connector, *args, **kwargs) -> Tuple[int, CommandResponses, Blobs]:
    from aperturedb.CommonLibrary import execute_query, issue_deprecation_warning
    issue_deprecation_warning(
        "ParallelQuery.execute_batch", "CommonLibrary.execute_query")
    return execute_query(db, q, blobs, *args, **kwargs)

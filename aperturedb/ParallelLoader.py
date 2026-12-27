from aperturedb import ParallelQuery
from aperturedb.Connector import Connector
from aperturedb.Utils import Utils
from aperturedb.Subscriptable import Subscriptable

import numpy as np
import logging

logger = logging.getLogger(__name__)


class ParallelLoader(ParallelQuery.ParallelQuery):
    """
    **Parallel and Batch Loader for ApertureDB**

    This takes a dataset (which is a collection of homogeneous objects)
    or a derived class, and optimally inserts them into database by splitting them
    into batches, and passing the batches to multiple workers.

    **Hierarchy of Data Loaders:**

    It accepts any `Subscriptable` that yields `(commands, blobs)` (e.g., standard data loaders), and the dataset is passed to `ingest()` rather than the constructor. Examples of supported loaders include:

    * `aperturedb.BBoxDataCSV.BBoxDataCSV`
    * `aperturedb.BlobDataCSV.BlobDataCSV`
    * `aperturedb.ConnectionDataCSV.ConnectionDataCSV`
    * `aperturedb.DescriptorDataCSV.DescriptorDataCSV`
    * `aperturedb.DescriptorSetDataCSV.DescriptorSetDataCSV`
    * `aperturedb.EntityDataCSV.EntityDataCSV`
    * `aperturedb.ImageDataCSV.ImageDataCSV`
    * `aperturedb.PolygonDataCSV.PolygonDataCSV`
    * `aperturedb.VideoDataCSV.VideoDataCSV`
    * A class derived from `aperturedb.PyTorchData.PyTorchData`
    * A class derived from `aperturedb.KaggleData.KaggleData`
    """

    def __init__(self, client: Connector, dry_run: bool = False):
        super().__init__(client, dry_run=dry_run)
        self.utils = Utils(self.client)
        self.type = "element"

    def get_existing_indices(self) -> dict:
        """
        Returns the active ordered indexes used for constraint lookups.

        Returns:
            dict: A dictionary of the form ``{"entity": {"class_name": {"property_name"}}}``.
            For 1.0 connection indexes, the keys under ``"connection"`` are tuples
            containing the connection class, source type and class, and destination type
            and class, in that order. On 0.20 the key is the connection class name.
        """

        indexes = {}
        for index in self.utils.get_indexes(kind="ordered"):
            if index.get("disabled"):
                continue
            target = index["target"]
            if isinstance(target, dict):
                classes = index["class"]
                identity = (classes["connection"], target["src"], classes["src"],
                            target["dst"], classes["dst"])
                indexes.setdefault("connection", {}).setdefault(
                    identity, set()).add(index["property"])
            else:
                indexes.setdefault(target, {}).setdefault(
                    index["class"], set()).add(index["property"])

        return indexes

    def query_setup(self, generator: Subscriptable) -> None:
        """
        Runs the setup for the loader, which includes creating indices.
        Currently, it only creates indices for the properties that are used for constraint.

        Will only run when the argument generator has a get_indices method that returns
        a dictionary of the form:

        ``` python
        {
            "entity": {
                "class_name": ["property_name"]
            },
            "commands": [
                {"CreateIndex": {...}}
            ],
        }
        ```

        Generators return connection indexes as ``CreateIndex`` commands.
        On server 1.0 they include both endpoint classes. Ordered indexes specified only by
        target, class, property and kind are automatic constraint indexes.
        Existing definitions stay disabled during ingestion if requested.
        Commands with explicit options are sent unchanged.

        Args:
            generator (Subscriptable): The Subscriptable object that is being ingested
        """
        if hasattr(generator, "get_indices"):
            indices_needed = generator.get_indices()
            if indices_needed.get("connection"):
                raise ValueError(
                    "Return connection indexes as CreateIndex commands under 'commands'")
            commands = []
            for command in indices_needed.get("commands", []):
                index = command.get("CreateIndex")
                if (index and index.get("kind") == "ordered" and
                        index.keys() == {"target", "class", "property", "kind"} and
                        self.utils._has_index(index["target"], index["class"], index["property"],
                                              index["kind"], include_disabled=True)):
                    continue
                commands.append(command)
            if commands:
                self.utils.execute(commands)

            # Create indexes for entities
            for entity_class, properties in indices_needed.get("entity", {}).items():
                for property_name in properties:
                    if not self.utils._create_index("entity", entity_class, property_name,
                                                    preserve_disabled=True):
                        logger.warning(
                            f"Failed to create index for {entity_class}.{property_name}")

    def ingest(self, generator: Subscriptable, batchsize: int = 1, numthreads: int = 4, stats: bool = False,
               transformers: list = None, retry_failed_batches: bool = False) -> None:
        """
        **Method to ingest data into the database**

        Args:
            generator (Subscriptable): The list of data, or a class derived from [Subscriptable](/python_sdk/helpers/Subscriptable) to be ingested.
            batchsize (int, optional): The size of batch to be used. Defaults to 1.
            numthreads (int, optional): Number of workers to create. Defaults to 4.
            stats (bool, optional): If stats need to be presented, realtime. Defaults to False.
            retry_failed_batches (bool, optional): Retry independent inputs after a rejection,
                read failure or rollback with one identifiable invalid input. Omit that
                input from the retry. Disabled by default. Unsupported with Dask.
            transformers (list, optional): A Transformer class, a callable, or a list of Transformer classes/callables to apply to the data. Defaults to None.
        """
        logger.info(
            f"Starting ingestion with batchsize={batchsize}, numthreads={numthreads}")

        self.query(generator, batchsize, numthreads,
                   stats, transformers=transformers, retry_failed_batches=retry_failed_batches)

    def print_stats(self) -> None:

        times = np.array(self.get_times())
        total_queries_exec = len(times)

        print("============ ApertureDB Loader Stats ============")
        print(f"Total time (s): {self.total_actions_time}")
        print(f"Total queries executed: {total_queries_exec}")

        succeeded_queries = sum(stat["succeeded_queries"]
                                for stat in self.actual_stats)
        succeeded_commands = sum(stat["succeeded_commands"]
                                 for stat in self.actual_stats)

        if succeeded_queries == 0:
            print("All queries failed!")

        else:
            mean = np.mean(times)
            std = np.std(times)
            tp = 0 if mean == 0 else 1 / mean * self.numthreads

            print(f"Avg Query time (s): {mean}")
            print(f"Query time std: {std}")
            print(f"Avg Query Throughput (q/s): {tp}")

            i_tp = succeeded_queries / self.total_actions_time if self.total_actions_time > 0 else 0
            print(
                f"Overall insertion throughput ({self.type}/s): {i_tp}")

            if self.error_counter > 0:
                err_perc = 100 * self.error_counter / total_queries_exec
                print(f"Total errors encountered: {self.error_counter}")
                print(f"Errors (%): {err_perc}")

            if self.dry_run:
                print(f"Total validated inputs: {succeeded_queries}")
                print(f"Total validated commands: {succeeded_commands}")
            else:
                print(f"Total successful inputs: {succeeded_queries}")
                print(f"Total successful commands: {succeeded_commands}")
        print("=================================================")

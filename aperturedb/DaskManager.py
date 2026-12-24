"""
**Module providing the DaskManager.**

This module provides the `DaskManager` class responsible for setting up a
local Dask cluster and assigning parts of data to each worker to perform
parallel distributed processing.
"""
from __future__ import annotations
import logging
from itertools import accumulate
import time
import dask
from dask.distributed import Client, LocalCluster, progress
from aperturedb.Connector import Connector

import multiprocessing as mp

from aperturedb.Stats import Stats

dask.config.set({"dataframe.convert-string": False})

logger = logging.getLogger(__name__)


class DaskManager:
    """
    **Class responsible for setting up a local cluster and assigning parts
    of data to each worker**
    """

    def __init__(self, num_workers: int = -1):
        self.__num_workers = num_workers
        # The -1 magic number is to use as many 90% of the cores (1 worker per core).
        # This can be overridden by the user.
        # Create a pool of workers.
        # TODO: see if the same pool can be reused for multiple tasks.
        workers = self.__num_workers if self.__num_workers != \
            -1 else int(0.9 * mp.cpu_count())

        self._cluster = LocalCluster(n_workers=workers)
        self._cluster.shutdown_on_close = False
        self._client = Client(self._cluster)
        dask.config.set(scheduler="distributed")

    def __del__(self):
        logger.info(".......Shutting cluster.........")
        self._client.close()
        self._cluster.close()

    def run(self, QueryClass: type[ParallelQuery], client: Connector, generator, batchsize, stats, dry_run=False):
        start_time = time.time()
        # CSV partitions may all start their pandas index at zero. Count actual
        # rows once so handlers can refer to the original order of the CSV.
        lengths = generator.df.map_partitions(len).compute().tolist()
        offsets = accumulate(lengths, initial=0)

        parser = type(generator)
        filename = generator.filename
        options = dict(generator._csv_options,
                       blobs_relative_to_csv=generator.blobs_relative_to_csv)
        for name in ("class_name", "image_class"):
            if hasattr(generator, name):
                options[name] = getattr(generator, name)
        callbacks = {name: vars(generator)[name] for name in ("response_handler", "error_handler")
                     if name in vars(generator)}

        # These tasks submit writes. Dask must not infer metadata by executing
        # the function on synthetic data or reuse a prior submission.
        @dask.delayed(pure=False)
        def process(df, offset, config, connector_type):
            metrics = Stats()
            metrics.total_actions = len(df)
            worker = connector_type(config=config)
            try:
                loader = QueryClass(worker, dry_run=dry_run)
                for i in range(0, len(df), batchsize):
                    frame = df.iloc[i:i + batchsize]
                    data = parser(filename=filename, df=frame, **options)
                    for name, callback in callbacks.items():
                        setattr(data, name, callback)
                    loader.input_offset = offset + i
                    loader.query(generator=data, batchsize=len(frame),
                                 numthreads=1, stats=False)
                    metrics.times_arr.extend(loader.times_arr)
                    metrics.error_counter += loader.error_counter
                    metrics.succeeded_queries += loader.get_succeeded_queries()
                    metrics.succeeded_commands += loader.get_succeeded_commands()
                    metrics.objects_existed += loader.get_objects_existed()
                return metrics
            finally:
                worker.close()

        tasks = [process(partition, offset, client.config, type(client))
                 for partition, offset in zip(generator.df.to_delayed(), offsets)]
        if stats:
            tasks = dask.persist(*tasks)
            progress(tasks)
        return dask.compute(*tasks), time.time() - start_time

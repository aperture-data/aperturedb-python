import math
import time
import threading

from tqdm import tqdm as tqdm


class Parallelizer:
    """**Generic Parallelizer**

    A parallelizer converts a series of operations to be executed and partitions it into
    batches, to be executed by multiple threads of execution.
    ```mermaid
    gantt
        title Parallel execution
        dateFormat HH:mm:ss
        section Worker1
        Batch1 :w1, 00:00:00, 10s
        Batch3 :w3, after w1, 10s
        Batch5 :after w3, 10s

        section Worker2
        Batch2 :w2, 00:00:00, 10s
        Batch4 :w4, after w2, 10s
        Batch6 :w6, after w4, 10s

    ```
    """

    def __init__(self):
        self._reset()

    def _reset(self, batchsize: int = 1, numthreads: int = 1):

        # Default Values
        self.batchsize = batchsize
        self.numthreads = numthreads

        self.total_actions = 0
        self.times_arr = []
        self.total_actions_time = 0
        self.error_counter = 0
        self.actual_stats = []

    def get_times(self):

        return self.times_arr

    def batched_run(self, generator, batchsize: int, numthreads: int, stats: bool):
        run_event = threading.Event()
        run_event.set()
        self._reset(batchsize, numthreads)
        self.stats = stats
        self.generator = generator
        if hasattr(generator, "sample_count"):
            print("sample_count", generator.sample_count)
            self.total_actions = generator.sample_count
        else:
            self.total_actions = len(generator)
        self.pb = tqdm(total=self.total_actions, desc="Progress",
                       unit="items", unit_scale=True, dynamic_ncols=True)
        start_time = time.time()

        if self.total_actions < batchsize:
            elements_per_thread = self.total_actions
            self.numthreads = 1
        else:
            elements_per_thread = math.ceil(
                self.total_actions / self.numthreads)

        # Wait for worker completion separately from join so an interrupt
        # during the wait can stop the workers before joining each of them.
        finished = threading.Semaphore(0)

        def run_worker(index, start, end):
            try:
                self.worker(index, generator, start, end, run_event)
            finally:
                finished.release()

        threads = []
        try:
            for i in range(self.numthreads):
                start = i * elements_per_thread
                end = min(start + elements_per_thread, self.total_actions)
                thread = threading.Thread(
                    target=run_worker, args=(i, start, end))
                threads.append(thread)
                thread.start()
            pending = len(threads)
            while pending and run_event.is_set():
                if finished.acquire(timeout=1):
                    pending -= 1
        except KeyboardInterrupt:
            print("Interrupted ... Shutting down workers")
        finally:
            run_event.clear()
            for thread in threads:
                if thread.ident is not None:
                    thread.join()

        # Update progress bar to completion
        if self.stats:
            self.pb.close()

        self.total_actions_time = time.time() - start_time

        if self.stats:
            self.print_stats()

    def print_stats(self):
        """
            Must be implemented by child class
        """

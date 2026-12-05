"""Priority-based thread worker pool.

Executes submitted tasks in priority order (higher priority first) with FIFO tie-breaking.
"""

import contextlib
import itertools
import os
import threading
from collections.abc import Callable
from queue import PriorityQueue


class PriorityWorkerPool:
    """Thread pool where tasks are executed in priority order (higher priority first).

    Safe across all Python versions without monkey-patching ThreadPoolExecutor or private _WorkItem.
    """

    def __init__(self, max_workers: int | None = 1):
        if max_workers is None or max_workers <= 0:
            max_workers = min(32, (os.cpu_count() or 1) + 4)
        self.max_workers = max_workers
        self._work_queue: PriorityQueue = PriorityQueue()
        self._counter = itertools.count()
        self._threads: list = []
        self._shutdown = False
        self._lock = threading.Lock()

        for i in range(self.max_workers):
            t = threading.Thread(
                target=self._worker_loop,
                daemon=True,
                name=f"diffdb-worker-{i}",
            )
            t.start()
            self._threads.append(t)

    def submit(self, fn: Callable, *args, priority: int = 0, **kwargs):
        with self._lock:
            if self._shutdown:
                return
            count = next(self._counter)
            # Store (-priority, count, fn, args, kwargs)
            # Negative priority ensures higher numerical priority is dequeued first.
            # Count ensures FIFO order for tasks with identical priority.
            self._work_queue.put((-priority, count, fn, args, kwargs))

    def _worker_loop(self):
        while True:
            try:
                item = self._work_queue.get()
            except Exception:
                break

            if item is None or self._shutdown:
                self._work_queue.task_done()
                break

            _p, _c, fn, args, kwargs = item
            if fn is None or self._shutdown:
                self._work_queue.task_done()
                break

            try:
                with contextlib.suppress(Exception):
                    fn(*args, **kwargs)
            finally:
                self._work_queue.task_done()

    def shutdown(self, wait: bool = True):
        with self._lock:
            if self._shutdown:
                return
            if not wait:
                self._shutdown = True

        # If wait=True, poison pill is lowest priority (runs after pending items).
        # If wait=False, poison pill is highest priority (unblocks workers immediately).
        priority = -float("inf") if not wait else float("inf")
        for _ in self._threads:
            count = next(self._counter)
            self._work_queue.put((priority, count, None, None, None))

        if wait:
            for t in self._threads:
                t.join(timeout=5.0)


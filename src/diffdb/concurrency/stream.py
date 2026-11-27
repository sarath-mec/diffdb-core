"""Stream yielder for gathering background task results into an iterable stream.
"""

import threading
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from queue import Empty, Full, Queue

from .pool import PriorityWorkerPool

_SENTINEL = object()


class ThreadedYielder(Iterable):
    """Yields results from multiple threads into a single iterator, ordered by priority.

    To add a source iterator or task, call ``submit()`` with a function that returns an iterator or list.
    Priority for the iterator can be provided via the keyword argument 'priority' (higher runs first).

    Parameters:
        max_workers: Maximum number of worker threads.
        yield_buffer_size: Maximum items buffered before applying backpressure.
                           0 or negative means unbounded. Default is 1.
    """

    def __init__(self, max_workers: int | None = None, yield_buffer_size: int = 1):
        self._pool = PriorityWorkerPool(max_workers=max_workers)
        maxsize = yield_buffer_size if yield_buffer_size and yield_buffer_size > 0 else 0
        self._result_queue: Queue = Queue(maxsize=maxsize)
        self._tasks_remaining = 0
        self._exception: Exception | None = None
        self._lock = threading.Lock()
        self._closed = False

    def submit(self, fn: Callable, *args, priority: int = 0, **kwargs):
        with self._lock:
            if self._closed or self._exception is not None:
                return
            self._tasks_remaining += 1
            self._pool.submit(self._task_wrapper, fn, args, kwargs, priority=priority)

    def _task_wrapper(self, fn, args, kwargs):
        if self._closed or self._exception is not None:
            self._on_task_finished()
            return

        try:
            res = fn(*args, **kwargs)
            if res is not None and not self._closed:
                # Put result into queue with timeout to allow clean shutdown
                while not self._closed and self._exception is None:
                    try:
                        self._result_queue.put(res, timeout=0.2)
                        break
                    except Full:
                        continue
        except Exception as e:
            with self._lock:
                if self._exception is None:
                    self._exception = e
            self._result_queue.put(_SENTINEL)
        finally:
            self._on_task_finished()

    def _on_task_finished(self):
        with self._lock:
            self._tasks_remaining -= 1
            if self._tasks_remaining == 0 and not self._closed:
                self._result_queue.put(_SENTINEL)

    def shutdown(self, wait: bool = True):
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._result_queue.put(_SENTINEL)
        self._pool.shutdown(wait=wait)

    def close(self):
        self.shutdown(wait=False)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __iter__(self) -> Iterator:
        while True:
            if self._exception is not None:
                raise self._exception

            if self._closed:
                break

            try:
                item = self._result_queue.get(timeout=0.2)
            except Empty:
                continue

            if item is _SENTINEL:
                if self._exception is not None:
                    raise self._exception
                break

            if isinstance(item, (list, tuple, deque)) or (
                hasattr(item, "__iter__") and not isinstance(item, (str, bytes, dict))
            ):
                yield from item
            else:
                yield item

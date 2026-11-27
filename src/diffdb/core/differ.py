"""Diff results: the lazy result stream (DiffResultWrapper) and its statistics."""

import logging
from collections.abc import Iterator
from itertools import chain

from ..concurrency import ThreadedYielder
from ..telemetry import InfoTree, QueryTracker
from ..utils import dataclass, field
from .summary import DiffSummary, summarize_diff

logger = logging.getLogger(__name__)


DiffResult = Iterator[tuple[str, tuple]]


@dataclass
class DiffStats:
    diff_by_sign: dict[str, int]
    table1_count: int
    table2_count: int
    unchanged: int
    diff_percent: float


@dataclass
class DiffResultWrapper:
    """Wrapper for the diff result, with additional stats and info.

    Supports reenterant iteration, context management, and immediate closing of the thread pool.
    Note: Once the threadpool is closed, the iterator will not be able to continue.
    """
    diff: iter  # DiffResult
    info_tree: InfoTree
    stats: dict
    stream_yielder: ThreadedYielder = None
    result_list: list = field(default_factory=list)
    query_tracker: QueryTracker | None = None
    _summarized: bool = False  # set by summarize(), which consumes the stream without storing raw rows

    def __iter__(self):
        """Iterate over the results of the diff.

        It's a "lazy-list": Repeated calls will return the same results, but will not re-run the diff.
        """
        if self._summarized:
            raise RuntimeError("This diff was consumed by summarize(); use the DiffSummary it returned")
        yield from self.result_list
        for i in self.diff:
            self.result_list.append(i)
            yield i

    def close(self):
        "Immediately stop diffing and close the thread pool"
        if self.stream_yielder is not None:
            self.stream_yielder.shutdown(wait=False)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def _get_stats(self) -> DiffStats:
        list(self)  # Consume the iterator into result_list, if we haven't already

        summary = self._summarize(self.result_list, limit=None)
        diff_by_sign = {"-": summary.source_only, "+": summary.target_only, "!": summary.changed}
        table1_count = self.info_tree.info.rowcounts[1]
        table2_count = self.info_tree.info.rowcounts[2]
        unchanged = table1_count - diff_by_sign["-"] - diff_by_sign["!"]
        diff_percent = 1 - unchanged / max(table1_count, table2_count, 1)

        return DiffStats(diff_by_sign, table1_count, table2_count, unchanged, diff_percent)

    def _summarize(self, rows, limit: int | None) -> DiffSummary:
        table1, table2 = self.info_tree.info.tables
        return summarize_diff(rows, table1.key_positions, table1.relevant_columns, table2.relevant_columns, limit)

    def summarize(self, limit: int | None = 1000) -> DiffSummary:
        """Run the diff (if not already run) and summarize it per key. See :class:`DiffSummary`.

        Rows are paired by the segments' `key_columns`: one '-' and one '+' row with the same key become a
        changed row with column-level differences. Only differing rows are kept in memory.

        Parameters:
            limit: stop the diff once this many distinct keys differ (``None`` or negative = no limit).
                The remaining queries are cancelled and `limit_reached` is set; counts are then partial.

        Note:
            Consumes the diff stream without storing every raw row, so the wrapper can't be iterated
            afterwards.
        """
        if self._summarized:
            raise RuntimeError("summarize() was already called on this diff")
        object.__setattr__(self, "_summarized", True)

        summary = self._summarize(chain(self.result_list, self.diff), limit)
        if summary.limit_reached:
            self.close()  # stop scheduling queries
            self.diff.close()  # runs the differ's cleanup, which aggregates the (partial) row counts
        self.result_list.clear()

        rowcounts = self.info_tree.info.rowcounts
        summary.source_scanned = rowcounts.get(1)
        summary.target_scanned = rowcounts.get(2)
        return summary

    def get_stats_dict(self):
        """Return a dictionary of the diff stats"""
        diff_stats = self._get_stats()
        json_output = {
            "rows_A": diff_stats.table1_count,
            "rows_B": diff_stats.table2_count,
            "exclusive_A": diff_stats.diff_by_sign["-"],
            "exclusive_B": diff_stats.diff_by_sign["+"],
            "updated": diff_stats.diff_by_sign["!"],
            "unchanged": diff_stats.unchanged,
            "total": sum(diff_stats.diff_by_sign.values()),
            "stats": self.stats,
        }

        return json_output

    def get_queries(self) -> list[dict]:
        """Return list of query dictionaries executed during this diff run."""
        return self.query_tracker.get_queries() if self.query_tracker is not None else []

    def get_queries_and_checksums(self) -> list[dict]:
        """Return list of queries, checksums, key bounds, and row counts executed during this diff run."""
        return self.query_tracker.get_queries_and_checksums() if self.query_tracker is not None else []

    def get_query_logs(self) -> list[dict]:
        """Alias for get_queries_and_checksums(), compatible with thread log database formats."""
        return self.get_queries_and_checksums()

"""Hash-based recursive bisection diffing algorithm for SQL database tables."""

import logging
import math
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import chain
from numbers import Number
from operator import attrgetter, methodcaller

from ..concurrency import ThreadedYielder
from ..geometry import Vector, create_mesh_from_points
from ..telemetry import InfoTree, QueryTracker, SegmentInfo
from ..types import Decimal, IKey
from ..utils import dataclass, field, strict_zip
from .differ import DiffResult, DiffResultWrapper
from .segment import EmptyTable, TableSegment

DEFAULT_BISECTION_THRESHOLD = 1024 * 16
DEFAULT_BISECTION_FACTOR = 32

logger = logging.getLogger(__name__)


def compare_row_sets(rows_a: list, rows_b: list, skip_sort_results: bool, duplicate_rows_support: bool) -> Iterator:
    """Compare two row sets locally in Python memory.

    Returns tuples of ('+' or '-', row_tuple).
    """
    if duplicate_rows_support:
        counter = Counter(rows_b)
        counter.subtract(rows_a)
        diff = (("+", row) if count > 0 else ("-", row) for row, count in counter.items() for _ in range(abs(count)))
    else:
        set_a = set(rows_a)
        set_b = set(rows_b)
        diff = chain((("-", row) for row in set_a - set_b), (("+", row) for row in set_b - set_a))

    # Convert all elements in the row to str for stable, lexicographical sorting
    return diff if skip_sort_results else sorted(diff, key=lambda item: tuple(map(str, item[1])))


@dataclass(frozen=True)
class HashDiffer:
    """Finds the diff between two SQL tables.

    The algorithm uses hashing to quickly check if the tables are different, and then applies a
    bisection search recursively to find the differences efficiently.

    Works best for comparing tables that are mostly the same, with minor discrepancies.

    Parameters:
        bisection_factor (int): Into how many segments to bisect per iteration.
        bisection_threshold (Number): When should we stop bisecting and compare locally (in row count).
        threaded (bool): Enable/disable threaded diffing. Needed to take advantage of database threads.
        max_threadpool_size (int): Maximum size of each threadpool. ``None`` means auto.
                                   Only relevant when `threaded` is ``True``.
                                   There may be many pools, so number of actual threads can be a lot higher.
        skip_sort_results (bool): Skip sorting the hashdiff output by key for better performance.
                                  Entries with the same key but different column values may not appear adjacent in the output.
        duplicate_rows_support (bool): If ``True``, the algorithm will support duplicate rows in the tables.
        allow_empty_tables (bool): If ``False``, diffing an empty table raises :class:`EmptyTable`.
    """

    bisection_factor: int = DEFAULT_BISECTION_FACTOR
    bisection_threshold: Number = DEFAULT_BISECTION_THRESHOLD  # Accepts inf for tests
    threaded: bool = True
    max_threadpool_size: int | None = 1
    skip_sort_results: bool = False
    duplicate_rows_support: bool = True
    allow_empty_tables: bool = False

    stats: dict = field(default_factory=dict)

    def __post_init__(self):
        # Validate options
        if self.bisection_factor >= self.bisection_threshold:
            raise ValueError("Incorrect param values (bisection factor must be lower than threshold)")
        if self.bisection_factor < 2:
            raise ValueError("Must have at least two segments per iteration (i.e. bisection_factor >= 2)")

    def diff_tables(
        self,
        table1: TableSegment,
        table2: TableSegment,
        *,
        info_tree: InfoTree = None,
        track_queries: bool = True,
    ) -> DiffResultWrapper:
        """Diff the given tables.

        Parameters:
            table1 (TableSegment): The "before" table to compare. Or: source table
            table2 (TableSegment): The "after" table to compare. Or: target table
            track_queries (bool): Whether to record query executions and checksums for this run. Default True.

        Returns:
            An iterator that yields pair-tuples, representing the diff. Items can be either:
            ('-', row) for items in table1 but not in table2.
            ('+', row) for items in table2 but not in table1.
            Where `row` is a tuple of values, corresponding to the diffed columns.
        """
        if table1.key_positions != table2.key_positions:
            raise ValueError(
                "key_columns must sit at the same positions on both sides "
                f"({table1.key_columns} at {table1.key_positions} vs {table2.key_columns} at {table2.key_positions})"
            )

        if info_tree is None:
            info_tree = InfoTree(SegmentInfo([table1, table2]))

        query_tracker = table1.query_tracker or table2.query_tracker
        if query_tracker is None and track_queries:
            query_tracker = QueryTracker()
            table1 = table1.replace(query_tracker=query_tracker)
            table2 = table2.replace(query_tracker=query_tracker)

        # Unbounded result buffer for streaming diff segments
        stream_yielder = ThreadedYielder(self.max_threadpool_size, yield_buffer_size=0)
        return DiffResultWrapper(
            self._diff_tables_wrapper(table1, table2, info_tree, stream_yielder),
            info_tree,
            self.stats,
            stream_yielder=stream_yielder,
            query_tracker=query_tracker,
        )

    def _diff_tables_wrapper(
        self, table1: TableSegment, table2: TableSegment, info_tree: InfoTree, stream_yielder: ThreadedYielder
    ) -> DiffResult:
        try:
            # Column types come from each segment's `columns` (validated when the segment is created)
            table1, table2 = self._validate_and_adjust_columns(table1, table2)

            yield from self._bisect_and_diff_tables(table1, table2, info_tree, stream_yielder)
        finally:
            info_tree.aggregate_info()

    def _bisect_and_diff_tables(
        self, table1: TableSegment, table2: TableSegment, info_tree: InfoTree, stream_yielder: ThreadedYielder
    ):
        if len(table1.bisection_columns) != len(table2.bisection_columns):
            raise ValueError("Tables should have an equivalent number of key columns!")

        key_types1 = table1.key_types
        key_types2 = table2.key_types

        for kt in key_types1 + key_types2:
            if not isinstance(kt, IKey):
                raise NotImplementedError(f"Cannot use a column of type {kt} as a key")

        for kt1, kt2 in strict_zip(key_types1, key_types2):
            if kt1.python_type is not kt2.python_type:
                raise TypeError(f"Incompatible key types: {kt1} and {kt2}")

        # Query min/max values
        key_ranges = self._threaded_call_as_completed("query_key_range", [table1, table2])

        # Start with the first completed value, so we don't waste time waiting
        try:
            min_key1, max_key1 = self._parse_key_range_result(key_types1, next(key_ranges))
        except EmptyTable:
            if not self.allow_empty_tables:
                raise
            try:
                min_key1, max_key1 = self._parse_key_range_result(key_types2, next(key_ranges))
            except EmptyTable:
                # Both tables are empty
                info_tree.info.set_diff([])
                info_tree.info.max_rows = 0
                info_tree.info.rowcounts = {1: 0, 2: 0}
                return []

        bounded_table1, bounded_table2 = [t.new_key_bounds(min_key=min_key1, max_key=max_key1) for t in (table1, table2)]

        logger.info(
            f"Diffing segments at key-range: {min_key1}..{max_key1}. "
            f"size: table1 <= {bounded_table1.approximate_size()}, table2 <= {bounded_table2.approximate_size()}"
        )

        # Bisect (split) the table into segments, and diff them recursively.
        stream_yielder.submit(self._bisect_and_diff_segments, stream_yielder, bounded_table1, bounded_table2, info_tree)

        try:
            min_key2, max_key2 = self._parse_key_range_result(key_types1, next(key_ranges))
        except StopIteration:  # First table is empty
            return stream_yielder
        except EmptyTable:  # Second table is empty
            if not self.allow_empty_tables:
                raise
            return stream_yielder

        points = [sorted(p) for p in strict_zip(min_key1, min_key2, max_key1, max_key2)]
        box_mesh = create_mesh_from_points(*points)

        new_regions = [(p1, p2) for p1, p2 in box_mesh if p1 < p2 and not (p1 >= min_key1 and p2 <= max_key1)]

        for p1, p2 in new_regions:
            extra_tables = [t.new_key_bounds(min_key=p1, max_key=p2) for t in (table1, table2)]
            stream_yielder.submit(self._bisect_and_diff_segments, stream_yielder, *extra_tables, info_tree)

        return stream_yielder

    def _parse_key_range_result(self, key_types, key_range) -> tuple[Vector, Vector]:
        if isinstance(key_range, Exception):
            raise key_range

        min_key_values, max_key_values = key_range

        # We add 1 because our ranges are exclusive of the end (like in Python)
        try:
            min_key = Vector(key_type.make_value(lower_val) for key_type, lower_val in strict_zip(key_types, min_key_values))
            max_key = Vector(key_type.next_value(key_type.make_value(upper_val)) for key_type, upper_val in strict_zip(key_types, max_key_values))
        except (TypeError, ValueError) as e:
            raise type(e)(f"Cannot apply {key_types} to '{min_key_values}', '{max_key_values}'.") from e

        return min_key, max_key

    def _validate_and_adjust_columns(self, table1: TableSegment, table2: TableSegment) -> tuple[TableSegment, TableSegment]:
        """Check that paired columns are comparable and bring both sides to the same precision.

        Returns copies of the segments with adjusted column types; the caller's segments are left unchanged.
        """
        table1 = table1.replace(_schema=dict(table1._schema))
        table2 = table2.replace(_schema=dict(table2._schema))
        for c1, c2 in strict_zip(table1.relevant_columns, table2.relevant_columns):
            # Unscaled numbers (no declared scale, precision=None) are compared as whole numbers
            for segment, col_name in ((table1, c1), (table2, c2)):
                ctype = segment._schema[col_name]
                if isinstance(ctype, Decimal) and ctype.precision is None:
                    logger.warning(
                        f"[{segment.database.name}] Column '{'.'.join(segment.table_path)}.{col_name}' has no declared "
                        "scale; comparing it as a whole number, so fractional differences won't be detected. "
                        "Declare a scale in its datatype on both sides (e.g. NUMBER(12,2) / numeric(12,2)) to compare decimals."
                    )
                    segment._schema[col_name] = ctype.replace(precision=0)

            # Check compatibility and reconcile to a mutually comparable form (e.g. minimal precision).
            # The rules live on the ColType classes (compat_accepts / reconcile in diffdb/types.py).
            col1 = table1._schema[c1]
            col2 = table2._schema[c2]
            if col1.compat_accepts is not None and not isinstance(col2, col1.compat_accepts):
                raise TypeError(f"Incompatible types for column '{c1}':  {col1} <-> {col2}")

            prec1, prec2 = getattr(col1, "precision", None), getattr(col2, "precision", None)
            if prec1 is not None and prec2 is not None and prec1 != prec2:
                lowest = min(col1, col2, key=attrgetter("precision"))
                logger.warning(f"Using reduced precision {lowest} for column '{c1}'. Types={col1}, {col2}")

            table1._schema[c1], table2._schema[c2] = col1.reconcile(col2)

        return table1, table2

    def _diff_segments(
        self,
        stream_yielder: ThreadedYielder,
        table1: TableSegment,
        table2: TableSegment,
        info_tree: InfoTree,
        max_rows: int,
        level=0,
        segment_index=None,
        segment_count=None,
    ):
        logger.info(
            ". " * level + f"Diffing segment {segment_index}/{segment_count}, "
            f"key-range: {table1.min_key}..{table1.max_key}, "
            f"size <= {max_rows}"
        )

        (count1, checksum1), (count2, checksum2) = self._threaded_call("count_and_checksum", [table1, table2])

        assert not info_tree.info.rowcounts
        info_tree.info.rowcounts = {1: count1, 2: count2}

        if count1 == 0 and count2 == 0:
            logger.debug(
                "Uneven distribution of keys detected in segment %s..%s (big gaps in the key column). "
                "For better performance, we recommend to increase the bisection-threshold.",
                table1.min_key,
                table1.max_key,
            )
            assert checksum1 is None and checksum2 is None
            info_tree.info.is_diff = False
            return

        if checksum1 == checksum2 and count1 == count2:
            info_tree.info.is_diff = False
            return

        info_tree.info.is_diff = True
        return self._bisect_and_diff_segments(stream_yielder, table1, table2, info_tree, level=level, max_rows=max(count1, count2))

    def _bisect_and_diff_segments(
        self,
        stream_yielder: ThreadedYielder,
        table1: TableSegment,
        table2: TableSegment,
        info_tree: InfoTree,
        level=0,
        max_rows=None,
    ):
        assert table1.is_bounded and table2.is_bounded

        max_space_size = max(table1.approximate_size(), table2.approximate_size())
        cant_split = max_space_size < self.bisection_factor * 2
        if max_rows is None:
            # Row count unknown: the root key range, or an extra range between the two tables' ranges.
            # Bisection columns need not be unique, so the number of key values says nothing about the
            # number of rows. A range that would be downloaded whole is checksummed and counted first:
            # equal ranges are skipped, the others continue with their real row count.
            if max_space_size < self.bisection_threshold or cant_split:
                info_node = info_tree.add_node(table1, table2, max_rows=max_space_size)
                return self._diff_segments(stream_yielder, table1, table2, info_node, max_rows=math.inf, level=level + 1)
            max_rows = max_space_size
            info_tree.info.max_rows = max_rows

        # If count is below the threshold, just download and compare the columns locally
        # This saves time, as bisection speed is limited by ping and query performance.
        if max_rows < self.bisection_threshold or cant_split:
            if cant_split and max_rows >= self.bisection_threshold:
                logger.warning(
                    f"[{'.'.join(table1.table_path)}] Key range {table1.min_key}..{table1.max_key} holds up to "
                    f"{max_rows} rows but can't be split further; downloading them all. "
                    "Choose more selective bisection_columns to avoid this."
                )
            rows1, rows2 = self._threaded_call("get_values", [table1, table2])
            diff = list(compare_row_sets(rows1, rows2, self.skip_sort_results, self.duplicate_rows_support))

            info_tree.info.set_diff(diff)
            info_tree.info.rowcounts = {1: len(rows1), 2: len(rows2)}

            logger.info(". " * level + f"Diff found {len(diff)} different rows.")
            self.stats["rows_downloaded"] = self.stats.get("rows_downloaded", 0) + max(len(rows1), len(rows2))
            return diff

        return self._split_and_submit(stream_yielder, table1, table2, info_tree, level, max_rows)

    def _split_and_submit(
        self,
        stream_yielder: ThreadedYielder,
        table1: TableSegment,
        table2: TableSegment,
        info_tree: InfoTree,
        level: int,
        max_rows: int,
    ):
        """Split both segments at the same checkpoints and submit each pair to _diff_segments."""
        # Choose evenly spaced checkpoints (according to min_key and max_key)
        biggest_table = max(table1, table2, key=methodcaller("approximate_size"))
        checkpoints = biggest_table.choose_checkpoints(self.bisection_factor - 1)

        # Create new instances of TableSegment between each checkpoint
        segmented1 = table1.segment_by_checkpoints(checkpoints)
        segmented2 = table2.segment_by_checkpoints(checkpoints)

        # Recursively compare each pair of corresponding segments between table1 and table2
        for i, (seg1, seg2) in enumerate(strict_zip(segmented1, segmented2)):
            info_node = info_tree.add_node(seg1, seg2, max_rows=max_rows)
            stream_yielder.submit(
                self._diff_segments, stream_yielder, seg1, seg2, info_node, max_rows, level + 1, i + 1, len(segmented1), priority=level
            )

    # --- Threading helpers (threaded=False runs everything in the calling thread) ---

    def _thread_map(self, func, iterable):
        if not self.threaded:
            return map(func, iterable)

        with ThreadPoolExecutor(max_workers=self.max_threadpool_size) as task_pool:
            return task_pool.map(func, iterable)

    def _threaded_call(self, func, iterable, **kw):
        "Calls a method for each object in iterable."
        return list(self._thread_map(methodcaller(func, **kw), iterable))

    def _thread_as_completed(self, func, iterable):
        if not self.threaded:
            yield from map(func, iterable)
            return

        with ThreadPoolExecutor(max_workers=self.max_threadpool_size) as task_pool:
            futures = [task_pool.submit(func, item) for item in iterable]
            for future in as_completed(futures):
                yield future.result()

    def _threaded_call_as_completed(self, func, iterable):
        "Calls a method for each object in iterable. Returned in order of completion."
        return self._thread_as_completed(methodcaller(func), iterable)

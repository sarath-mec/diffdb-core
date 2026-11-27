from collections.abc import Sequence

from .core import (
    DEFAULT_BISECTION_FACTOR,
    DEFAULT_BISECTION_THRESHOLD,
    ColumnDiff,
    DiffResultWrapper,
    DiffSummary,
    EmptyTable,
    HashDiffer,
    KeyDiff,
    TableSegment,
    compare_row_sets,
)
from .databases import Database, connect
from .geometry import Vector
from .telemetry import QueryTracker
from .types import DbPath

__version__ = "0.1.1"


def connect_to_table(
    db_info: str | dict | Database,
    table_name: DbPath | str,
    bisection_columns: str | Sequence[str],
    columns: dict[str, dict[str, str]],
    thread_count: int | None = 1,
    **kwargs,
) -> TableSegment:
    """Connects to the given database, and creates a TableSegment instance

    Parameters:
        db_info: Either a URI string, dict of connection options or a connected diffdb Database.
        table_name: Name of the table as a string, or a tuple that signifies the path.
        bisection_columns: Names of the columns used to split the table into key ranges (need not be unique)
        columns: Every column to compare, ``{name: {"datatype": ..., "transform_rule": ...}}``.
                 See :class:`TableSegment`. Pass ``key_columns=...`` in kwargs to pair rows by other columns.
        thread_count: Number of threads for this connection (only if using a threadpooled db implementation)

    See Also:
        :meth:`connect`
    """
    if isinstance(bisection_columns, str):
        bisection_columns = (bisection_columns,)
    if isinstance(db_info, Database):
        db = db_info
    else:
        db = connect(db_info, thread_count=thread_count)

    if isinstance(table_name, str):
        table_name = db.parse_table_name(table_name)

    return TableSegment(db, tuple(table_name), tuple(bisection_columns), columns, **kwargs)


def diff_tables(
    table1: TableSegment,
    table2: TableSegment,
    *,
    # Columns used to split the tables into key ranges (need not be unique)
    bisection_columns: Sequence[str] | None = None,
    # Columns identifying a logical row when summarizing (default: bisection_columns)
    key_columns: Sequence[str] | None = None,
    # Start/end bisection key values, used to restrict the segment
    min_key: Vector | None = None,
    max_key: Vector | None = None,
    # Enable/disable threaded diffing. Needed to take advantage of database threads.
    threaded: bool = True,
    # Maximum size of each threadpool. None = auto. Only relevant when threaded is True.
    # There may be many pools, so number of actual threads can be a lot higher.
    max_threadpool_size: int | None = 1,
    # An additional 'where' expression to restrict the search space.
    where: str | None = None,
    # Into how many segments to bisect per iteration
    bisection_factor: int = DEFAULT_BISECTION_FACTOR,
    # When should we stop bisecting and compare locally (in row count)
    bisection_threshold: int = DEFAULT_BISECTION_THRESHOLD,
    # Count identical duplicate rows when comparing downloaded rows (needed when keys aren't unique)
    duplicate_rows_support: bool = True,
    # If false, diffing on empty tables raises an EmptyTable(ValueError) exception.
    allow_empty_tables: bool = False,
    # Skip sorting the output for better performance.
    skip_sort_results: bool = False,
    # Enable/disable tracking queries and checksums for this run
    track_queries: bool = True,
    # If true, return (DiffResultWrapper, QueryTracker)
    return_queries: bool = False,
) -> DiffResultWrapper | tuple[DiffResultWrapper, QueryTracker]:
    """Finds the diff between table1 and table2.

    Parameters:
        bisection_columns (Tuple[str, ...]): Columns used to split the tables into key ranges. Need not be unique.
        key_columns (Tuple[str, ...]): Columns identifying a logical row in :meth:`DiffResultWrapper.summarize`.
        min_key (:data:`Vector`, optional): Lowest key value, used to restrict the segment
        max_key (:data:`Vector`, optional): Highest key value, used to restrict the segment
        threaded (bool): Enable/disable threaded diffing. Needed to take advantage of database threads.
        max_threadpool_size (int): Maximum size of each threadpool. ``None`` means auto.
                                   Only relevant when `threaded` is ``True``.
                                   There may be many pools, so number of actual threads can be a lot higher.
                                   (Note: For best performance, we recommend setting this to at least twice the
                                   `thread_count` argument provided to the driver through `connect()`/`connect_to_table()`.
        where (str, optional): An additional 'where' expression to restrict the search space.
        bisection_factor (int): Into how many segments to bisect per iteration.
        bisection_threshold (Number): Minimal row count of segment to bisect, otherwise download
                                      and compare locally.
        duplicate_rows_support (bool): Count identical duplicate rows when comparing downloaded rows, so a
                                       row present twice on one side and once on the other is reported.
                                       Needed when the bisection columns aren't unique. (default: True)
        allow_empty_tables (bool): If false, diffing on empty tables raises an EmptyTable(ValueError) exception.
        skip_sort_results (bool): Skip sorting the output for better performance. (default: False)
        track_queries (bool): Enable/disable tracking queries and checksums for this run. (default: True)
        return_queries (bool): If true, return (DiffResultWrapper, QueryTracker). (default: False)

    Note:
        `bisection_columns`, `key_columns`, `min_key`, `max_key` and `where` override the corresponding attributes of both
        :class:`TableSegment` instances. Column definitions (`columns`) differ per side, so they are set
        only when creating each :class:`TableSegment`.

    Note:
        It is recommended to call .close() on the returned object when done, to release thread-pool. Alternatively, you may use it as a context manager.

    See Also:
        :class:`TableSegment`
        :class:`HashDiffer`

    """
    if isinstance(bisection_columns, str):
        bisection_columns = (bisection_columns,)
    if isinstance(key_columns, str):
        key_columns = (key_columns,)

    tables = [table1, table2]
    override_attrs = {
        k: v
        for k, v in {
            "bisection_columns": bisection_columns,
            "key_columns": key_columns,
            "min_key": min_key,
            "max_key": max_key,
            "where": where,
        }.items()
        if v is not None
    }

    segments = [t.new(**override_attrs) for t in tables] if override_attrs else tables

    differ = HashDiffer(
        bisection_factor=bisection_factor,
        bisection_threshold=bisection_threshold,
        threaded=threaded,
        max_threadpool_size=max_threadpool_size,
        allow_empty_tables=allow_empty_tables,
        skip_sort_results=skip_sort_results,
        duplicate_rows_support=duplicate_rows_support,
    )

    diff_res = differ.diff_tables(*segments, track_queries=track_queries)
    if return_queries:
        return diff_res, diff_res.query_tracker
    return diff_res


__all__ = [
    "ColumnDiff",
    "DiffResultWrapper",
    "DiffSummary",
    "EmptyTable",
    "HashDiffer",
    "KeyDiff",
    "QueryTracker",
    "TableSegment",
    "Vector",
    "compare_row_sets",
    "connect",
    "connect_to_table",
    "diff_tables",
]


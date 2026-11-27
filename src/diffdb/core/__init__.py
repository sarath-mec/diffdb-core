"""Core diffing algorithms, table segments, and result structures for diffdb.
"""

from .differ import (
    DiffResult,
    DiffResultWrapper,
    DiffStats,
)
from .hash_differ import (
    DEFAULT_BISECTION_FACTOR,
    DEFAULT_BISECTION_THRESHOLD,
    HashDiffer,
    compare_row_sets,
)
from .segment import (
    RECOMMENDED_CHECKSUM_DURATION,
    EmptyTable,
    TableSegment,
)
from .summary import ColumnDiff, DiffSummary, KeyDiff, summarize_diff

__all__ = [
    "DEFAULT_BISECTION_FACTOR",
    "DEFAULT_BISECTION_THRESHOLD",
    "RECOMMENDED_CHECKSUM_DURATION",
    "ColumnDiff",
    "DiffResult",
    "DiffResultWrapper",
    "DiffStats",
    "DiffSummary",
    "EmptyTable",
    "HashDiffer",
    "KeyDiff",
    "TableSegment",
    "compare_row_sets",
    "summarize_diff",
]


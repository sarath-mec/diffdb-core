"""Summarize a diff stream per key.

The differ yields ('-', row) for rows only in table 1 (source) and ('+', row) for rows only in table 2
(target). This module pairs them by the key columns: a key with one '-' and one '+' row is one changed
row with column-level differences; keys seen on one side only are source/target-only rows; keys with
several rows on a side form a duplicate-key group.

Pairing is done over the whole stream (a key's two versions can come from different segments when the
key doesn't include every bisection column), in one pass, keeping only differing rows in memory.
"""

from collections import Counter
from collections.abc import Iterable, Sequence
from typing import Any

from ..utils import dataclass, field

CHANGED = "changed"
SOURCE_ONLY = "source_only"
TARGET_ONLY = "target_only"
DUPLICATE_KEY = "duplicate_key"


@dataclass
class ColumnDiff:
    """One differing column of a changed row."""

    source_column: str
    target_column: str
    source_value: Any
    target_value: Any


@dataclass
class KeyDiff:
    """All differences found for one key value."""

    key: tuple  # key values, in key_columns order
    kind: str  # CHANGED | SOURCE_ONLY | TARGET_ONLY | DUPLICATE_KEY
    column_diffs: list[ColumnDiff] = field(default_factory=list)  # CHANGED only
    source_rows: list[tuple] = field(default_factory=list)  # unmatched source rows (not for CHANGED)
    target_rows: list[tuple] = field(default_factory=list)  # unmatched target rows (not for CHANGED)


@dataclass
class DiffSummary:
    """Per-key result of a diff, with row counts.

    `changed` counts changed rows; `source_only` / `target_only` count unmatched rows (one-sided keys and
    the leftovers of duplicate-key groups). `source_scanned` / `target_scanned` are the rows the diff
    covered on each side. When `limit_reached` is true the diff was stopped early, so every count is
    partial, and a key whose other version hadn't arrived yet may be reported as one-sided (this can't
    happen when the key columns include every bisection column).
    """

    source_key_columns: tuple[str, ...]
    target_key_columns: tuple[str, ...]
    key_diffs: list[KeyDiff] = field(default_factory=list)
    changed: int = 0
    source_only: int = 0
    target_only: int = 0
    raw_rows: int = 0  # '-'/'+' rows read from the diff stream
    duplicate_keys: bool = False  # some key had several unmatched rows on one side
    limit_reached: bool = False
    source_scanned: int | None = None
    target_scanned: int | None = None

    @property
    def total_diff(self) -> int:
        return self.changed + self.source_only + self.target_only

    @property
    def unchanged(self) -> int | None:
        if self.source_scanned is None:
            return None
        return self.source_scanned - self.source_only - self.changed

    def as_dict(self) -> dict:
        """JSON-ready dict (values are as downloaded, i.e. the normalized strings)."""
        return {
            "source_key_columns": list(self.source_key_columns),
            "target_key_columns": list(self.target_key_columns),
            "counts": {
                "changed": self.changed,
                "source_only": self.source_only,
                "target_only": self.target_only,
                "total_diff": self.total_diff,
                "unchanged": self.unchanged,
                "source_scanned": self.source_scanned,
                "target_scanned": self.target_scanned,
                "raw_rows": self.raw_rows,
            },
            "duplicate_keys": self.duplicate_keys,
            "limit_reached": self.limit_reached,
            "key_diffs": [
                {
                    "key": list(kd.key),
                    "kind": kd.kind,
                    "column_diffs": [cd.asdict() for cd in kd.column_diffs],
                    "source_rows": [list(r) for r in kd.source_rows],
                    "target_rows": [list(r) for r in kd.target_rows],
                }
                for kd in self.key_diffs
            ],
        }


def _sort_key(values: Sequence) -> tuple:
    return tuple(map(str, values))


def summarize_diff(
    diff: Iterable[tuple[str, tuple]],
    key_positions: Sequence[int],
    source_columns: Sequence[str],
    target_columns: Sequence[str],
    limit: int | None = None,
) -> DiffSummary:
    """Pair '-'/'+' rows by key and summarize them.

    Parameters:
        diff: ('-' | '+', row) tuples, rows laid out as `source_columns` / `target_columns` (paired by position).
        key_positions: indexes of the key columns within a row (same on both sides).
        limit: stop reading once this many distinct keys differ (None or negative = no limit). Rows for
            keys already collected are still accepted; the first row of a new key beyond the limit stops
            the read and sets `limit_reached`.
    """
    summary = DiffSummary(
        source_key_columns=tuple(source_columns[i] for i in key_positions),
        target_key_columns=tuple(target_columns[i] for i in key_positions),
    )
    use_limit = limit is not None and limit >= 0
    pending: dict[tuple, tuple[Counter, Counter]] = {}

    for sign, row in diff:
        key = tuple(row[i] for i in key_positions)
        sides = pending.get(key)
        if sides is None:
            if use_limit and len(pending) >= limit:
                summary.limit_reached = True
                break
            sides = pending[key] = (Counter(), Counter())
        sides[0 if sign == "-" else 1][row] += 1
        summary.raw_rows += 1

    for key, (src, tgt) in pending.items():
        # Rows present on both sides (e.g. duplicates that were split across segments) cancel out
        common = src & tgt
        if common:
            src -= common
            tgt -= common
        src_rows = sorted(src.elements(), key=_sort_key)
        tgt_rows = sorted(tgt.elements(), key=_sort_key)
        if not src_rows and not tgt_rows:
            continue

        if len(src_rows) == 1 and len(tgt_rows) == 1:
            s, t = src_rows[0], tgt_rows[0]
            column_diffs = [
                ColumnDiff(source_columns[i], target_columns[i], sv, tv)
                for i, (sv, tv) in enumerate(zip(s, t))
                if sv != tv
            ]
            summary.key_diffs.append(KeyDiff(key, CHANGED, column_diffs=column_diffs))
            summary.changed += 1
            continue

        if src_rows and tgt_rows:
            kind = DUPLICATE_KEY
        else:
            kind = SOURCE_ONLY if src_rows else TARGET_ONLY
        if len(src_rows) > 1 or len(tgt_rows) > 1:
            summary.duplicate_keys = True
        summary.key_diffs.append(KeyDiff(key, kind, source_rows=src_rows, target_rows=tgt_rows))
        summary.source_only += len(src_rows)
        summary.target_only += len(tgt_rows)

    summary.key_diffs.sort(key=lambda kd: _sort_key(kd.key))
    return summary

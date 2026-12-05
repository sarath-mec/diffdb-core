"""Thread-safe collector for capturing SQL queries, checksums, row counts, and durations.
"""

import threading
from collections.abc import Iterator
from typing import Any


class QueryTracker:
    """Thread-safe collector for capturing SQL queries, checksums, row counts, and durations.

    Used during diffing without relying on global state.
    """

    def __init__(self):
        self._entries: list[dict[str, Any]] = []
        self._lock = threading.Lock()

    def record(self, entry: dict[str, Any]) -> None:
        """Record a query execution entry."""
        with self._lock:
            self._entries.append(entry)

    def get_queries(self) -> list[dict[str, Any]]:
        """Return a copy of all recorded query logs."""
        with self._lock:
            return list(self._entries)

    def get_queries_and_checksums(self) -> list[dict[str, Any]]:
        """Return all executed queries along with their checksums, key bounds, and row counts."""
        with self._lock:
            return list(self._entries)

    def get_query_logs(self) -> list[dict[str, Any]]:
        """Alias for get_queries_and_checksums() compatible with thread logger formats."""
        return self.get_queries_and_checksums()

    def clear(self) -> None:
        """Clear recorded entries."""
        with self._lock:
            self._entries.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        with self._lock:
            return iter(list(self._entries))

    def __repr__(self) -> str:
        with self._lock:
            return f"<QueryTracker entries={len(self._entries)}>"

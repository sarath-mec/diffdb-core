"""Hierarchical tree data structure tracking segment diff results and row counts.
"""

from typing import Any

from ..utils import dataclass, field


@dataclass(frozen=False)
class SegmentInfo:
    tables: list[Any]

    diff: list | None = None
    is_diff: bool | None = None
    diff_count: int | None = None

    rowcounts: dict[int, int] = field(default_factory=dict)
    max_rows: int | None = None

    def set_diff(self, diff: list):
        self.diff = diff
        self.diff_count = len(diff)
        self.is_diff = self.diff_count > 0

    def update_from_children(self, child_infos):
        child_infos = list(child_infos)
        assert child_infos

        self.diff_count = sum(c.diff_count for c in child_infos if c.diff_count is not None)
        self.is_diff = any(c.is_diff for c in child_infos)

        self.rowcounts = {
            1: sum(c.rowcounts[1] for c in child_infos if c.rowcounts),
            2: sum(c.rowcounts[2] for c in child_infos if c.rowcounts),
        }


@dataclass
class InfoTree:
    info: SegmentInfo
    children: list["InfoTree"] = field(default_factory=list)

    def add_node(self, table1: Any, table2: Any, max_rows: int | None = None):
        node = InfoTree(SegmentInfo([table1, table2], max_rows=max_rows))
        self.children.append(node)
        return node

    def aggregate_info(self):
        if self.children:
            for c in self.children:
                c.aggregate_info()
            self.info.update_from_children(c.info for c in self.children)

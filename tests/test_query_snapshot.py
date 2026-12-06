"""Snapshot of the complete SQL the diff sends, for every dialect.

The diff only ever issues four queries per segment: count, count + checksum, key range (min/max) and the
row download, plus the zero-row describe probe for columns declared without a datatype. This test runs those TableSegment methods against a recording stand-in database (no real
connection) and compares the exact SQL text and bound parameters with tests/golden/query_sql.json.

It pins the SQL for all 12 dialects (built by diffdb/core/sql.py), so any change to how SQL is built
must be byte-for-byte identical or show up here. Regenerate deliberately with:
    DIFFDB_UPDATE_GOLDEN=1 uv run python -m unittest tests.test_query_snapshot
"""

import json
import os
import unittest
from datetime import datetime
from pathlib import Path

from diffdb import TableSegment
from diffdb.core import sql
from diffdb.databases.yaml_dialect import DIALECTS_DIR, YamlDialect
from diffdb.geometry import ArithAlphanumeric, ArithUUID, Vector
from diffdb.types import (
    Boolean,
    Date,
    Decimal,
    Float,
    Integer,
    Native_UUID,
    String_VaryingAlphanum,
    Timestamp,
    TimestampTZ,
)

GOLDEN_PATH = Path(__file__).parent / "golden" / "query_sql.json"
UPDATE_GOLDEN = os.environ.get("DIFFDB_UPDATE_GOLDEN") == "1"
DIALECT_NAMES = sorted(p.stem for p in DIALECTS_DIR.glob("*.yaml") if not p.stem.startswith("_"))


class RecordingDatabase:
    """Stands in for a Database: records the SQL the segment sends and returns canned results."""

    def __init__(self, dialect):
        self.dialect = dialect
        self.name = dialect.name
        self.sent = []

    def query(self, sql, res_type=None):
        # "args" stays in the snapshot format: the diff sends no bound parameters (always [])
        self.sent.append({"sql": sql, "args": []})
        if res_type is int:
            return 1
        if res_type is tuple:  # count_and_checksum -> (count, checksum); key range -> 2 values per key
            return (1, 2) if "count(" in sql else tuple("1" for _ in range(2 * self._n_keys))
        return []

    _n_keys = 1


def _columns(names):
    # Datatype strings are not parsed here (the schema is given directly), so every dialect gets the
    # same column types regardless of how it spells them.
    return {name: {"datatype": "-"} for name in names}


def _segments(db):
    rounds = db.dialect.ROUNDS_ON_PREC_LOSS
    full_schema = {
        "ID": Integer(),
        "CODE": String_VaryingAlphanum(),
        "AMT": Decimal(precision=2),
        "QTY": Decimal(precision=0),
        "RATIO": Float(precision=15),
        "UPD_TS": Timestamp(precision=3, rounds=rounds),
        "TZ_TS": TimestampTZ(precision=6, rounds=rounds),
        "DT": Date(precision=0, rounds=rounds),
        "FLAG": Boolean(),
        "NOTE": Integer(),  # LENGTH() of a text column
    }
    columns = _columns(full_schema)
    columns["NOTE"]["transform_rule"] = 'length("NOTE")'
    columns["CODE"]["transform_rule"] = 'upper("CODE")'

    yield "compound_int_string_key", TableSegment(
        database=db, table_path=("SCH", "T1"), bisection_columns=("ID", "CODE"), columns=columns,
        where="status = 'A' OR status = 'B'", _schema=full_schema,
    ).new_key_bounds(
        Vector((1405, ArithAlphanumeric("active_ind"))), Vector((2662, ArithAlphanumeric("dffkhzQ2yoa4QcQl")))
    )

    ts_schema = {"EVENT_TS": Timestamp(precision=6, rounds=rounds), "VAL": Decimal(precision=2)}
    yield "timestamp_key", TableSegment(
        database=db, table_path=("T2",), bisection_columns=("EVENT_TS",), columns=_columns(ts_schema), _schema=ts_schema,
    ).new_key_bounds(  # naive datetimes, as key bounds read from the database are
        Vector((datetime(2024, 1, 2, 3, 4, 5, 123456),)), Vector((datetime(2024, 2, 1),))
    )

    uuid_schema = {"ROW_ID": Native_UUID(), "VAL": Integer()}
    yield "uuid_key", TableSegment(
        database=db, table_path=("SCH", "T3"), bisection_columns=("ROW_ID",), columns=_columns(uuid_schema), _schema=uuid_schema,
    ).new_key_bounds(
        Vector((ArithUUID("00000000-0000-0000-0000-000000000001"),)),
        Vector((ArithUUID("ffffffff-0000-0000-0000-000000000000"),)),
    )

    unbounded = {"ID": Integer(), "VAL": Integer()}
    yield "unbounded_no_where", TableSegment(
        database=db, table_path=("SCH", "T4"), bisection_columns=("ID",), columns=_columns(unbounded), _schema=unbounded,
    )


def _capture(dialect) -> dict:
    out = {}
    db = RecordingDatabase(dialect)
    for case, seg in _segments(db):
        db._n_keys = len(seg.bisection_columns)
        for method in ("count", "count_and_checksum", "query_key_range", "get_values"):
            db.sent.clear()
            getattr(seg, method)()
            (sent,) = db.sent
            out[f"{case}.{method}"] = sent
        # The zero-row probe that reads the types of columns declared without a datatype
        probe = sql.describe(dialect, seg.table_path, [seg._column_sql(c) for c in seg.relevant_columns])
        out[f"{case}.describe"] = {"sql": probe, "args": []}
    return out


def _all_queries() -> dict:
    result = {name: _capture(YamlDialect.load(name)) for name in DIALECT_NAMES}
    oracle_utf8 = YamlDialect.load("oracle")
    oracle_utf8.hash_charset = "AL32UTF8"  # an Oracle database that doesn't store AL32UTF8
    result["oracle+hash_charset"] = _capture(oracle_utf8)
    return result


class TestQuerySnapshot(unittest.TestCase):
    def test_queries_match_snapshot(self):
        actual = _all_queries()
        if UPDATE_GOLDEN or not GOLDEN_PATH.exists():
            GOLDEN_PATH.parent.mkdir(parents=True, exist_ok=True)
            GOLDEN_PATH.write_text(json.dumps(actual, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            if UPDATE_GOLDEN:
                self.skipTest(f"Query snapshot regenerated at {GOLDEN_PATH}")
        expected = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
        self.assertEqual(sorted(expected), sorted(actual), "dialect set changed")
        for dialect in sorted(actual):
            for case in sorted(set(expected[dialect]) | set(actual[dialect])):
                with self.subTest(dialect=dialect, case=case):
                    self.assertEqual(expected[dialect].get(case), actual[dialect].get(case))

    def test_snapshot_covers_every_dialect_and_query(self):
        actual = _all_queries()
        self.assertEqual(len(actual), len(DIALECT_NAMES) + 1)
        for dialect, cases in actual.items():
            with self.subTest(dialect=dialect):
                self.assertEqual(len(cases), 4 * 5)  # 4 segment variants x (4 queries + describe probe)
                self.assertTrue(all(c["sql"].startswith("SELECT ") for c in cases.values()))


if __name__ == "__main__":
    unittest.main()

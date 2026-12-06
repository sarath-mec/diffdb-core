"""End-to-end diff against a real database engine (DuckDB, in-process).

One DuckDB file holds `src_table` and `tgt_table`, built once for the whole class. The target is a copy
of the source with known differences planted in it, and every test runs the real pipeline
(key range -> checksum bisection -> row download -> per-key summary) with a tiny bisection threshold so
that several bisection levels are exercised.

Both tables use the same dialect, so this checks the algorithm, not cross-engine formatting
(Oracle vs PostgreSQL rendering still needs runs against the real databases).
"""

import os
import tempfile
import unittest

try:
    import duckdb  # noqa: F401

    HAS_DUCKDB = True
except ImportError:
    HAS_DUCKDB = False

ROWS = 5000
COLUMNS = {
    "id": {"datatype": "INTEGER"},
    "grp": {"datatype": "VARCHAR"},
    "amt": {"datatype": "DECIMAL(12,2)"},
    "upd_ts": {"datatype": "TIMESTAMP"},
    "flag": {"datatype": "BOOLEAN"},
    "note": {"datatype": "VARCHAR"},
}

# Differences planted in tgt_table (see setUpClass), by key
CHANGED = {"10", "2500", "4999", "777", "1234"}
SOURCE_ONLY = {"42", "3000"}
TARGET_ONLY = {"10001", "10002", "5", "6"}
DUPLICATE_KEY = {"8"}

SETUP_SQL = f"""
CREATE TABLE src_table AS
SELECT i::INTEGER AS id,
       'G' || (i % 7) AS grp,
       CAST(i * 1.25 AS DECIMAL(12,2)) AS amt,
       TIMESTAMP '2024-01-01 00:00:00' + to_minutes(i) AS upd_ts,
       (i % 2 = 0) AS flag,
       'note ' || i AS note
FROM range(1, {ROWS + 1}) t(i);

-- key 8 gets a second, different row in the source
INSERT INTO src_table SELECT id, grp, amt, upd_ts, flag, 'second row' FROM src_table WHERE id = 8;

CREATE TABLE tgt_table AS SELECT * FROM src_table WHERE NOT (id = 8 AND note = 'second row');

-- changed values
UPDATE tgt_table SET amt = amt + 1 WHERE id IN (10, 2500, 4999);
UPDATE tgt_table SET note = 'changed' WHERE id = 777;
UPDATE tgt_table SET upd_ts = upd_ts + to_seconds(1) WHERE id = 1234;
UPDATE tgt_table SET note = 'target version' WHERE id = 8;
-- source only
DELETE FROM tgt_table WHERE id IN (42, 3000);
-- target only: new keys beyond the source key range, an exact duplicate row, a second version of a key
INSERT INTO tgt_table SELECT id + 10000, 'G' || ((id + 10000) % 7), amt, upd_ts, flag, note FROM src_table WHERE id IN (1, 2);
INSERT INTO tgt_table SELECT * FROM src_table WHERE id = 5;
INSERT INTO tgt_table SELECT id, grp, amt + 100, upd_ts, flag, note FROM src_table WHERE id = 6;
"""


@unittest.skipUnless(HAS_DUCKDB, "duckdb not installed (uv sync --extra dev)")
class TestDuckDBEndToEnd(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import diffdb

        cls.tmpdir = tempfile.TemporaryDirectory()
        cls.db_path = os.path.join(cls.tmpdir.name, "e2e.duckdb")
        cls.db = diffdb.connect({"driver": "duckdb", "dbpath": cls.db_path})
        for statement in SETUP_SQL.split(";"):
            if statement.strip():
                cls.db.query(statement)

    @classmethod
    def tearDownClass(cls):
        cls.db.close()
        cls.tmpdir.cleanup()

    def segments(self, bisection=("id",), key=("id",), columns=COLUMNS, where=None, src="src_table", tgt="tgt_table"):
        from diffdb import TableSegment

        def seg(table):
            return TableSegment(
                database=self.db, table_path=(table,), bisection_columns=bisection, key_columns=key, columns=columns, where=where
            )

        return seg(src), seg(tgt)

    def run_diff(self, *segments, limit=None, **kw):
        import diffdb

        options = {"bisection_factor": 4, "bisection_threshold": 64, "threaded": False, "allow_empty_tables": True} | kw
        diff = diffdb.diff_tables(*segments, **options)
        try:
            return diff.summarize(limit=limit), diff
        finally:
            diff.close()

    @staticmethod
    def keys_by_kind(summary):
        kinds = {}
        for kd in summary.key_diffs:
            kinds.setdefault(kd.kind, set()).add(kd.key[0])
        return kinds

    def assert_planted_differences(self, summary):
        self.assertEqual(
            self.keys_by_kind(summary),
            {"changed": CHANGED, "source_only": SOURCE_ONLY, "target_only": TARGET_ONLY, "duplicate_key": DUPLICATE_KEY},
        )
        # Rows: 5 changed; source-only 2 + key 8's two source rows; target-only 4 + key 8's target row
        self.assertEqual((summary.changed, summary.source_only, summary.target_only), (5, 4, 5))
        self.assertTrue(summary.duplicate_keys)
        self.assertFalse(summary.limit_reached)

    def test_identical_tables(self):
        summary, _ = self.run_diff(*self.segments(tgt="src_table"))
        self.assertEqual(summary.key_diffs, [])
        self.assertEqual((summary.total_diff, summary.source_scanned, summary.target_scanned), (0, ROWS + 1, ROWS + 1))

    def test_planted_differences_unique_bisection_key(self):
        summary, diff = self.run_diff(*self.segments())
        self.assert_planted_differences(summary)
        # Target: 5000 copied - 2 deleted + 4 inserted (incl. keys beyond the source's key range)
        self.assertEqual((summary.source_scanned, summary.target_scanned), (ROWS + 1, ROWS + 2))
        # Bisection really happened: many checksum queries, only a few rows downloaded
        methods = [q["method"] for q in diff.get_queries_and_checksums()]
        self.assertGreater(methods.count("count_and_checksum"), 10)
        self.assertLess(diff.stats.get("rows_downloaded", 0), ROWS)

    def test_datatypes_reported_by_duckdb(self):
        # No 'datatype' anywhere: every type comes from DuckDB's result metadata for a zero-row query
        inferred = {name: {} for name in COLUMNS} | {"note": {"transform_rule": "length(note)"}}
        src, tgt = self.segments(columns=inferred)
        self.assertEqual(src.datatypes, {"id": "INTEGER", "grp": "VARCHAR", "amt": "DECIMAL(12,2)",
                                         "upd_ts": "TIMESTAMP", "flag": "BOOLEAN", "note": "BIGINT"})
        summary, diff = self.run_diff(src, tgt, bisection_columns=("id",))
        # 777's note change also changes its length, so the planted differences are found as before
        self.assert_planted_differences(summary)
        # The probe ran once per table, when the segments were built; diff_tables' override (new() with
        # bisection_columns) reused the reported types instead of probing again
        self.assertNotIn("describe", [q["method"] for q in diff.get_queries_and_checksums()])

    def test_reported_types_match_declared_ones(self):
        src, _ = self.segments(columns={name: {} for name in COLUMNS})
        declared, _ = self.segments()
        self.assertEqual(src._schema, declared._schema)

    def test_column_level_differences(self):
        summary, _ = self.run_diff(*self.segments())
        changed = {kd.key[0]: {cd.target_column: (cd.source_value, cd.target_value) for cd in kd.column_diffs}
                   for kd in summary.key_diffs if kd.kind == "changed"}
        self.assertEqual(list(changed["10"]), ["amt"])
        self.assertEqual(changed["777"]["note"], ("note 777", "changed"))
        self.assertEqual(list(changed["1234"]), ["upd_ts"])

    def test_non_unique_bisection_column(self):
        # 7 distinct grp values for ~5000 rows: ranges can't be split below the threshold, so each is
        # checksummed first and only differing ranges are downloaded (with a warning)
        with self.assertLogs("diffdb.core.hash_differ", level="WARNING"):
            summary, _ = self.run_diff(*self.segments(bisection=("grp",), key=("id",)))
        self.assert_planted_differences(summary)

    def test_limit_stops_the_diff(self):
        summary, _ = self.run_diff(*self.segments(), limit=2)
        self.assertTrue(summary.limit_reached)
        self.assertLessEqual(len(summary.key_diffs), 2)

    def test_transform_rule(self):
        columns = dict(COLUMNS, note={"datatype": "INTEGER", "transform_rule": 'length("note")'})
        summary, _ = self.run_diff(*self.segments(columns=columns))
        changed = {kd.key[0]: kd for kd in summary.key_diffs if kd.kind == "changed"}
        (cd,) = changed["777"].column_diffs
        self.assertEqual((cd.target_column, cd.source_value, cd.target_value), ("note", "8", "7"))

    def test_where_filter(self):
        summary, _ = self.run_diff(*self.segments(where='"id" < 100'))
        kinds = self.keys_by_kind(summary)
        self.assertEqual(kinds, {"changed": {"10"}, "source_only": {"42"}, "target_only": {"5", "6"}, "duplicate_key": {"8"}})

    def test_empty_ranges(self):
        summary, _ = self.run_diff(*self.segments(where="1 = 0"))
        self.assertEqual((summary.total_diff, summary.source_scanned, summary.target_scanned), (0, 0, 0))

        import diffdb

        with self.assertRaises(diffdb.EmptyTable):
            self.run_diff(*self.segments(where="1 = 0"), allow_empty_tables=False)


if __name__ == "__main__":
    unittest.main()

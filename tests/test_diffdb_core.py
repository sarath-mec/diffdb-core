"""Comprehensive test suite for diffdb subpackages and backward compatibility facades.
"""

import unittest
from decimal import Decimal

from diffdb.concurrency import PriorityWorkerPool, ThreadedYielder
from diffdb.core import (
    DiffStats,
    EmptyTable,
    HashDiffer,
    TableSegment,
    compare_row_sets,
)
from diffdb.geometry import (
    Vector,
    create_mesh_from_points,
    split_key_space,
)
from diffdb.telemetry import QueryTracker
from diffdb.types import Decimal as ColDecimal


class TestConcurrency(unittest.TestCase):
    def test_priority_pool(self):
        pool = PriorityWorkerPool(max_workers=1)
        executed = []

        pool.submit(executed.append, "low", priority=0)
        pool.submit(executed.append, "high", priority=10)
        pool.submit(executed.append, "highest", priority=100)
        pool.shutdown(wait=True)

        self.assertIn("highest", executed)
        self.assertIn("high", executed)
        self.assertIn("low", executed)

    def test_threaded_yielder_streaming(self):
        yielder = ThreadedYielder(max_workers=2)

        def worker():
            return [1, 2, 3]

        yielder.submit(worker)
        results = list(yielder)
        self.assertEqual(sorted(results), [1, 2, 3])


class TestGeometry(unittest.TestCase):
    def test_vector(self):
        v1 = Vector((1, 10))
        v2 = Vector((2, 20))
        self.assertTrue(v1 < v2)
        self.assertFalse(v2 < v1)
        self.assertEqual(v2 - v1, Vector((1, 10)))

    def test_split_key_space_integers(self):
        splits = split_key_space(0, 100, 3)
        self.assertEqual(splits, [0, 25, 50, 75, 100])

    def test_split_key_space_decimals(self):
        splits = split_key_space(Decimal("0.0"), Decimal("1.0"), 3)
        self.assertEqual(len(splits), 5)
        self.assertEqual(splits[0], Decimal("0.0"))
        self.assertEqual(splits[-1], Decimal("1.0"))

    def test_mesh_generation(self):
        mesh = create_mesh_from_points([0, 10], [100, 200])
        self.assertEqual(len(mesh), 1)
        self.assertEqual(mesh[0], (Vector((0, 100)), Vector((10, 200))))


class TestTelemetry(unittest.TestCase):
    def test_query_tracker(self):
        tracker = QueryTracker()
        tracker.record({"query": "SELECT 1", "duration": 0.01})
        self.assertEqual(len(tracker), 1)
        self.assertEqual(tracker.get_queries()[0]["query"], "SELECT 1")
        tracker.clear()
        self.assertEqual(len(tracker), 0)


class TestCoreDiffing(unittest.TestCase):
    def test_compare_row_sets(self):
        rows_a = [(1, "Alice"), (2, "Bob")]
        rows_b = [(1, "Alice"), (2, "Robert"), (3, "Charlie")]
        diff = list(compare_row_sets(rows_a, rows_b, skip_sort_results=False, duplicate_rows_support=True))
        self.assertIn(("-", (2, "Bob")), diff)
        self.assertIn(("+", (2, "Robert")), diff)
        self.assertIn(("+", (3, "Charlie")), diff)

    def test_diff_stats(self):
        stats = DiffStats(
            diff_by_sign={"+": 1, "-": 1, "!": 0},
            table1_count=10,
            table2_count=10,
            unchanged=9,
            diff_percent=0.1,
        )
        self.assertEqual(stats.unchanged, 9)
        self.assertAlmostEqual(stats.diff_percent, 0.1)

    def test_table_segment_new_and_replace(self):
        seg = TableSegment(
            database=_pg_db(),
            table_path=("test_schema", "test_table"),
            bisection_columns=("id",),
            columns={"id": {"datatype": "integer"}},
        )
        self.assertTrue(hasattr(seg, "new"))
        self.assertTrue(hasattr(seg, "replace"))

        # new(columns=...) rebuilds the schema from the new columns
        seg2 = seg.new(columns={"id": {"datatype": "integer"}, "col_a": {"datatype": "numeric(12,2)"}})
        self.assertEqual(seg2.relevant_columns, ["id", "col_a"])
        self.assertEqual(seg2._schema["col_a"], ColDecimal(precision=2))
        self.assertEqual(seg2.table_path, ("test_schema", "test_table"))


    def test_table_segment_count_and_telemetry(self):
        from unittest.mock import MagicMock

        from diffdb.databases.postgresql import PostgreSQL
        from diffdb.telemetry import QueryTracker

        mock_db = MagicMock()
        mock_db.name = "postgresql"
        mock_db.dialect = PostgreSQL.dialect
        mock_db.compile.return_value = "SELECT 1"

        def mock_query(q, res_type):
            if res_type is int:
                return 42
            elif res_type is tuple:
                return (42, 123456)
            return []

        mock_db.query.side_effect = mock_query

        tracker = QueryTracker()
        seg = TableSegment(
            database=mock_db,
            table_path=("hr_admin", "award"),
            bisection_columns=("award_id",),
            columns={"award_id": {"datatype": "integer"}},
            query_tracker=tracker,
        )

        cnt = seg.count()
        self.assertEqual(cnt, 42)
        first_call = mock_db.query.call_args_list[0]
        self.assertIs(first_call.args[1], int)

        c, cs = seg.count_and_checksum()
        self.assertEqual(c, 42)
        self.assertEqual(cs, 123456)
        second_call = mock_db.query.call_args_list[1]
        self.assertIs(second_call.args[1], tuple)

        queries = tracker.get_queries_and_checksums()
        self.assertEqual(len(queries), 2)
        self.assertEqual(queries[0]["method"], "count")
        self.assertEqual(queries[0]["database"], "POSTGRESQL")
        self.assertEqual(queries[0]["table_name"], "hr_admin.award")
        self.assertEqual(queries[0]["row_count"], 42)
        self.assertEqual(queries[1]["method"], "count_and_checksum")
        self.assertEqual(queries[1]["row_count"], 42)
        self.assertEqual(queries[1]["checksum"], "123456")

    def test_table_segment_get_values_list_tuple(self):
        from unittest.mock import MagicMock

        from diffdb.databases.base import QueryResult
        from diffdb.databases.postgresql import PostgreSQL
        from diffdb.telemetry import QueryTracker

        mock_db = MagicMock()
        mock_db.name = "postgresql"
        mock_db.dialect = PostgreSQL.dialect
        mock_db.compile.return_value = "SELECT 1"

        raw_rows = [(1, "cat_1"), (2, "cat_2"), (3, "cat_3")]
        # Using real Database.query parsing logic
        from diffdb.databases.base import Database
        real_query = Database.query

        def mock_query(self_db, q, res_type=None):
            return real_query(self_db, q, res_type)

        mock_db.query = lambda q, res_type=None: mock_query(mock_db, q, res_type)
        mock_db._query = MagicMock(return_value=QueryResult(raw_rows, ["id", "val"]))
        mock_db.select = MagicMock()
        mock_db._interactive = False

        tracker = QueryTracker()
        seg = TableSegment(
            database=mock_db,
            table_path=("hr_admin", "award_category"),
            bisection_columns=("id",),
            columns={"id": {"datatype": "integer"}, "val": {"datatype": "varchar(50)"}},
            query_tracker=tracker,
        )

        rows = seg.get_values()
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0], (1, "cat_1"))
        self.assertEqual(rows[2], (3, "cat_3"))

        queries = tracker.get_queries_and_checksums()
        self.assertEqual(len(queries), 1)
        self.assertEqual(queries[0]["method"], "get_values")
        self.assertEqual(queries[0]["row_count"], 3)


def _pg_db():
    """Stand-in database: the TableSegment contract only needs the dialect (no connection)."""
    from types import SimpleNamespace

    from diffdb.databases.postgresql import PostgreSQL

    return SimpleNamespace(name="PostgreSQL", dialect=PostgreSQL.dialect)


class TestTableSegmentContract(unittest.TestCase):
    """TableSegment takes every column definition from the caller; no catalog access."""

    def _seg(self, columns, bisection=("id",), **kw):
        return TableSegment(database=_pg_db(), table_path=("hr", "pay"), bisection_columns=bisection, columns=columns, **kw)

    def assertInvalid(self, fragment, columns, bisection=("id",)):
        with self.assertRaises(ValueError) as cm:
            self._seg(columns, bisection)
        self.assertIn(fragment, str(cm.exception))

    def test_schema_built_from_datatypes(self):
        seg = self._seg({
            "amt": {"datatype": "numeric(12,2)"},
            "id": {"datatype": "bigint"},
            "upd_ts": {"datatype": "timestamp(3)"},
        })
        self.assertEqual(seg.relevant_columns, ["id", "amt", "upd_ts"])  # bisection columns first
        self.assertEqual(seg._schema["amt"], ColDecimal(precision=2))
        self.assertEqual(seg._schema["upd_ts"].precision, 3)
        self.assertEqual(seg.key_types, [seg._schema["id"]])

    def test_transform_rule_is_parenthesized(self):
        seg = self._seg({"id": {"datatype": "integer"}, "note": {"datatype": "integer", "transform_rule": 'length("note")'}})
        self.assertEqual(seg._column_sql("note"), '(length("note"))')
        self.assertEqual(seg._column_sql("id"), '"id"')

    def test_telemetry_records_the_sql_actually_run(self):
        # get_values used to record a checksum query instead of the row download it ran
        from diffdb.telemetry import QueryTracker

        sent = []

        class Db:
            name = "PostgreSQL"
            from diffdb.databases.postgresql import PostgreSQL as _pg
            dialect = _pg.dialect

            def query(self, q, res_type=None):
                sent.append(q)
                return 1 if res_type is int else ((1, 2) if res_type is tuple else [])

        tracker = QueryTracker()
        seg = TableSegment(database=Db(), table_path=("s", "t"), bisection_columns=("id",),
                           columns={"id": {"datatype": "integer"}, "v": {"datatype": "text"}}, query_tracker=tracker)
        seg.get_values()
        seg.count_and_checksum()
        recorded = [q["query"] for q in tracker.get_queries_and_checksums()]
        self.assertEqual(recorded, sent)
        self.assertNotIn("count(", recorded[0])  # the row download, not a checksum

    def test_validation_errors(self):
        self.assertInvalid("non-empty dict", {})
        self.assertInvalid("are not in `columns`", {"amt": {"datatype": "integer"}})
        self.assertInvalid("`bisection_columns` is empty", {"id": {"datatype": "integer"}}, bisection=())
        self.assertInvalid("'datatype' must be a non-empty string", {"id": {"datatype": ""}})
        self.assertInvalid("must be a dict", {"id": "integer"})
        self.assertInvalid("unknown key(s) ['type']", {"id": {"datatype": "integer", "type": "x"}})
        self.assertInvalid("'transform_rule' must be", {"id": {"datatype": "integer", "transform_rule": ""}})
        self.assertInvalid("unsupported datatype 'bytea'", {"id": {"datatype": "integer"}, "doc": {"datatype": "bytea"}})

    def test_all_errors_reported_together(self):
        with self.assertRaises(ValueError) as cm:
            self._seg({"amt": {"datatype": "bytea"}, "x": {"datatype": ""}})
        msg = str(cm.exception)
        self.assertIn("are not in `columns`", msg)
        self.assertIn("unsupported datatype", msg)
        self.assertIn("'datatype' must be a non-empty string", msg)


class DescribingDb:
    """Stand-in database that reports canned native types for the zero-row describe probe."""

    def __init__(self, types, dialect="oracle", name="Oracle"):
        from diffdb.databases.yaml_dialect import YamlDialect

        self.types, self.name, self.dialect = types, name, YamlDialect.load(dialect)
        self.probes = []

    def describe(self, q):
        self.probes.append(q)
        if isinstance(self.types, Exception):
            raise self.types
        return list(self.types)


INFERENCE_COLUMNS = {
    "ID": {"datatype": "NUMBER(10,0)"},
    "NAME": {},
    "NOTE_LEN": {"transform_rule": 'LENGTH("NOTE")'},
    "AMT": {"transform_rule": 'CAST(ROUND("SAL", 2) AS NUMBER(12,2))'},
    "HIRED": {},
}


class TestDatatypeInference(unittest.TestCase):
    """A column without 'datatype' takes the type the database reports for it (a zero-row query, no catalog)."""

    def _seg(self, db, columns=None):
        return TableSegment(database=db, table_path=("HR", "EMP"), bisection_columns=("ID",), columns=columns or INFERENCE_COLUMNS)

    def _error(self, db, columns=None):
        with self.assertRaises(ValueError) as cm:
            self._seg(db, columns)
        return str(cm.exception)

    def test_undeclared_columns_take_the_reported_types(self):
        db = DescribingDb(["VARCHAR2", "NUMBER(10,0)", "NUMBER(12,2)", "TIMESTAMP(6)"])
        seg = self._seg(db)
        self.assertEqual(
            db.probes,
            ['SELECT "NAME", (LENGTH("NOTE")), (CAST(ROUND("SAL", 2) AS NUMBER(12,2))), "HIRED" FROM "HR"."EMP" WHERE 1=0'],
        )
        self.assertEqual(seg.datatypes, {"ID": "NUMBER(10,0)", "NAME": "VARCHAR2", "NOTE_LEN": "NUMBER(10,0)",
                                         "AMT": "NUMBER(12,2)", "HIRED": "TIMESTAMP(6)"})
        self.assertEqual(seg._schema["AMT"], ColDecimal(precision=2))
        self.assertEqual(seg._schema["HIRED"].precision, 6)

    def test_no_probe_when_every_datatype_is_declared(self):
        db = DescribingDb([])
        self._seg(db, {"ID": {"datatype": "NUMBER(10,0)"}, "V": {"datatype": "VARCHAR2(10)"}})
        self.assertEqual(db.probes, [])

    def test_reported_number_without_scale_is_rejected(self):
        # What Oracle reports for most computed numbers: LENGTH(), ROUND(), arithmetic
        msg = self._error(DescribingDb(["VARCHAR2", "NUMBER", "NUMBER(12,2)", "TIMESTAMP(6)"]))
        self.assertIn("NOTE_LEN: Oracle reports 'NUMBER' (no scale) for (LENGTH(\"NOTE\"))", msg)
        self.assertIn('CAST(LENGTH("NOTE") AS NUMBER(12,2))', msg)

    def test_reported_unsupported_and_unknown_types_are_listed_together(self):
        msg = self._error(DescribingDb(["CLOB", "NUMBER(10,0)", "NUMBER(12,2)", None]))
        self.assertIn("NAME: unsupported type 'CLOB' reported by Oracle", msg)
        self.assertIn("HIRED: Oracle doesn't report enough to name the exact type", msg)

    def test_driver_without_type_reporting(self):
        msg = self._error(DescribingDb(NotImplementedError("no")))
        self.assertIn("no 'datatype' given, and Oracle can't report column types yet", msg)

    def test_probe_failure_is_reported_with_the_query(self):
        msg = self._error(DescribingDb(RuntimeError("ORA-00904: invalid identifier")))
        self.assertIn("ORA-00904", msg)
        self.assertIn("WHERE 1=0", msg)

    def test_reported_types_are_reused_until_columns_change(self):
        db = DescribingDb(["VARCHAR2", "NUMBER(10,0)", "NUMBER(12,2)", "TIMESTAMP(6)"])
        seg = self._seg(db)
        seg.new_key_bounds(min_key=Vector((1,)), max_key=Vector((10,)))  # bisection children
        seg.new(bisection_columns=("ID", "NAME"))  # diff_tables overrides: schema rebuilt, types reused
        self.assertEqual(len(db.probes), 1)
        db.types = ["VARCHAR2"]
        child = seg.new(columns={"ID": {"datatype": "NUMBER(10,0)"}, "NAME": {}})
        self.assertEqual(len(db.probes), 2)
        self.assertEqual(child.datatypes, {"ID": "NUMBER(10,0)", "NAME": "VARCHAR2"})


class TestOracleNativeType(unittest.TestCase):
    """oracledb cursor.description entries -> Oracle type names (no driver needed)."""

    @staticmethod
    def native(dbtype, precision=None, scale=None):
        from types import SimpleNamespace

        from diffdb.databases.oracle import oracle_native_type

        return oracle_native_type(("C", SimpleNamespace(name=f"DB_TYPE_{dbtype}"), None, None, precision, scale, True))

    def test_numbers(self):
        self.assertEqual(self.native("NUMBER", 12, 2), "NUMBER(12,2)")
        self.assertEqual(self.native("NUMBER", 38, 0), "NUMBER(38,0)")
        # Measured on Oracle 23ai / oracledb thin: LENGTH(), ROUND(), arithmetic -> (None, None); a plain
        # NUMBER column or a CASE expression -> (0, -127). Both are unscaled.
        self.assertEqual(self.native("NUMBER"), "NUMBER")
        self.assertEqual(self.native("NUMBER", 0, -127), "NUMBER")
        self.assertEqual(self.native("NUMBER", 126, -127), "FLOAT(126)")
        self.assertEqual(self.native("NUMBER", 0, 0), "NUMBER")  # ambiguous: treated as unscaled

    def test_timestamps(self):
        self.assertEqual(self.native("TIMESTAMP", 0, 6), "TIMESTAMP(6)")
        self.assertEqual(self.native("TIMESTAMP_TZ", 0, 3), "TIMESTAMP(3) WITH TIME ZONE")
        self.assertEqual(self.native("TIMESTAMP_LTZ", 0, 9), "TIMESTAMP(9) WITH LOCAL TIME ZONE")

    def test_timestamp_0(self):
        # Measured on Oracle 23ai / oracledb thin: TIMESTAMP(0) columns and CAST(... AS TIMESTAMP(0)) report
        # (None, None), because oracledb's FetchInfo.scale is None when precision and scale are both 0.
        self.assertEqual(self.native("TIMESTAMP"), "TIMESTAMP(0)")
        self.assertEqual(self.native("TIMESTAMP_TZ"), "TIMESTAMP(0) WITH TIME ZONE")
        self.assertEqual(self.native("TIMESTAMP_LTZ"), "TIMESTAMP(0) WITH LOCAL TIME ZONE")
        self.assertEqual(self.native("TIMESTAMP", 0, 0), "TIMESTAMP(0)")
        self.assertEqual(self.native("TIMESTAMP", 0, 3), "TIMESTAMP(3)")

    def test_other_types(self):
        self.assertEqual(self.native("VARCHAR"), "VARCHAR2")
        self.assertEqual(self.native("NVARCHAR"), "NVARCHAR2")
        self.assertEqual(self.native("CHAR"), "CHAR")
        self.assertEqual(self.native("DATE"), "DATE")
        self.assertEqual(self.native("CLOB"), "CLOB")  # rejected later as unsupported

    def test_names_parse_to_the_expected_types(self):
        from diffdb.databases.oracle import Oracle

        parse = Oracle.dialect.parse_type
        self.assertEqual(parse(self.native("NUMBER", 12, 2)), ColDecimal(precision=2))
        self.assertEqual(parse(self.native("NUMBER", 0, -127)), ColDecimal(precision=None))
        self.assertEqual(parse(self.native("TIMESTAMP_TZ", 0, 3)).precision, 3)
        self.assertEqual(parse(self.native("TIMESTAMP")).precision, 0)
        self.assertEqual(parse(self.native("TIMESTAMP_LTZ")).precision, 0)


class TestPostgresNativeType(unittest.TestCase):
    """psycopg2 cursor.description entries (type OID, precision, scale) -> PostgreSQL type names."""

    @staticmethod
    def native(oid, precision=None, scale=None):
        from diffdb.databases.postgresql import postgresql_native_type

        return postgresql_native_type(("c", oid, None, None, precision, scale, None))

    def test_numbers(self):
        # Measured on PostgreSQL 18 / psycopg2
        self.assertEqual(self.native(1700, 12, 2), "numeric(12,2)")
        self.assertEqual(self.native(1700, 10, 0), "numeric(10,0)")
        self.assertEqual(self.native(1700, 65535, 65535), "numeric")  # round(), arithmetic, plain numeric
        self.assertEqual(self.native(23), "integer")  # length(), CASE ... THEN 1
        self.assertEqual(self.native(701), "double precision")

    def test_other_types(self):
        self.assertEqual(self.native(1114), "timestamp")  # no precision reported: default 6, PG's maximum
        self.assertEqual(self.native(1184), "timestamp with time zone")
        self.assertEqual(self.native(1043), "character varying")
        self.assertEqual(self.native(17), "bytea")  # rejected later as unsupported
        self.assertEqual(self.native(99999), "oid 99999")

    def test_names_parse_to_the_expected_types(self):
        from diffdb.databases.postgresql import PostgreSQL
        from diffdb.databases.redshift import Redshift
        from diffdb.types import Timestamp

        parse = PostgreSQL.dialect.parse_type
        self.assertEqual(parse(self.native(1700, 12, 2)), ColDecimal(precision=2))
        self.assertEqual(parse(self.native(1700, 65535, 65535)), ColDecimal(precision=None))
        self.assertEqual(parse(self.native(1114)), Timestamp(precision=6, rounds=True))
        with self.assertRaises(NotImplementedError):  # untested on Redshift: not enabled there
            Redshift.describe(object.__new__(Redshift), "SELECT 1")


class TestExecuteWithoutParameters(unittest.TestCase):
    """SQL is sent without a parameter argument, so '%' (modulo, LIKE 'A%') reaches pyformat drivers intact."""

    def test_query_and_describe_send_no_parameters(self):
        from diffdb.databases.postgresql import PostgreSQL

        calls = []

        class Cursor:
            description = (("c", 23, None, 4, None, None, None),)

            def execute(self, *args):
                calls.append(args)

            def fetchall(self):
                return []

        db = object.__new__(PostgreSQL)
        db._query_cursor(Cursor(), 'SELECT count(*) FROM t WHERE "id" % 7 = 0')
        self.assertEqual(db._describe_cursor(Cursor(), "SELECT x FROM t WHERE 1=0"), ["integer"])
        self.assertEqual(calls, [('SELECT count(*) FROM t WHERE "id" % 7 = 0',), ("SELECT x FROM t WHERE 1=0",)])


class TestPostgresAutocommit(unittest.TestCase):
    def test_connections_use_autocommit(self):
        # Otherwise every connection sits "idle in transaction", holding locks on the tables it read
        from types import SimpleNamespace
        from unittest import mock

        from diffdb.databases import postgresql

        fake = SimpleNamespace(connect=lambda **kw: SimpleNamespace(autocommit=False), OperationalError=Exception)
        db = object.__new__(postgresql.PostgreSQL)
        db._args = {"host": "h"}
        with mock.patch.object(postgresql, "import_postgresql", return_value=fake):
            self.assertTrue(db.create_connection().autocommit)


class TestKeyColumns(unittest.TestCase):
    def _seg(self, **kw):
        cols = {"id": {"datatype": "integer"}, "dt": {"datatype": "date"}, "code": {"datatype": "varchar(10)"},
                "amt": {"datatype": "numeric(12,2)"}}
        return TableSegment(database=_pg_db(), table_path=("hr", "pay"), columns=cols, **kw)

    def test_defaults_to_bisection_columns(self):
        seg = self._seg(bisection_columns=("id",))
        self.assertEqual(seg.key_columns, ("id",))
        self.assertEqual(seg.key_positions, [0])

    def test_key_positions_follow_row_layout(self):
        # Rows are laid out as bisection columns first, then the remaining columns in dict order
        seg = self._seg(bisection_columns=("dt",), key_columns=("id", "code"))
        self.assertEqual(seg.relevant_columns, ["dt", "id", "code", "amt"])
        self.assertEqual(seg.key_positions, [1, 2])

    def test_unknown_key_column_rejected(self):
        with self.assertRaises(ValueError) as cm:
            self._seg(bisection_columns=("id",), key_columns=("nope",))
        self.assertIn("key column(s) ['nope'] are not in `columns`", str(cm.exception))

    def test_new_bisection_columns_moves_a_defaulted_key(self):
        seg = self._seg(bisection_columns=("id",))
        self.assertEqual(seg.new(bisection_columns=("dt",)).key_columns, ("dt",))
        explicit = self._seg(bisection_columns=("id",), key_columns=("code",))
        self.assertEqual(explicit.new(bisection_columns=("dt",)).key_columns, ("code",))

    def test_string_bisection_column_is_a_key_type(self):
        from diffdb.types import IKey

        seg = self._seg(bisection_columns=("code",))
        self.assertIsInstance(seg.key_types[0], IKey)


class TestSummarizeDiff(unittest.TestCase):
    SRC = ("ID", "NAME", "AMT")
    TGT = ("id", "name", "amt")

    def summarize(self, diff, limit=None, key_positions=(0,)):
        from diffdb.core import summarize_diff

        return summarize_diff(diff, key_positions, self.SRC, self.TGT, limit)

    def test_changed_row_counts_once_with_column_diffs(self):
        s = self.summarize([("-", ("1", "a", "10")), ("+", ("1", "a", "11"))])
        self.assertEqual((s.changed, s.source_only, s.target_only, s.total_diff), (1, 0, 0, 1))
        (kd,) = s.key_diffs
        self.assertEqual(kd.kind, "changed")
        self.assertEqual(kd.key, ("1",))
        (cd,) = kd.column_diffs
        self.assertEqual((cd.source_column, cd.target_column, cd.source_value, cd.target_value), ("AMT", "amt", "10", "11"))

    def test_one_sided_keys(self):
        s = self.summarize([("-", ("1", "a", "10")), ("+", ("2", "b", "20")), ("+", ("2", "c", "20"))])
        kinds = {kd.key: kd.kind for kd in s.key_diffs}
        self.assertEqual(kinds, {("1",): "source_only", ("2",): "target_only"})
        self.assertEqual((s.source_only, s.target_only), (1, 2))
        self.assertTrue(s.duplicate_keys)  # key 2 has two target rows

    def test_duplicate_key_group_cancels_equal_rows(self):
        # The old wrapper missed a match at index 0 and removed the wrong rows; equal rows must cancel
        s = self.summarize([
            ("-", ("1", "a", "10")), ("-", ("1", "b", "10")), ("-", ("1", "c", "10")),
            ("+", ("1", "a", "10")), ("+", ("1", "x", "10")),
        ])
        (kd,) = s.key_diffs
        self.assertEqual(kd.kind, "duplicate_key")
        self.assertEqual(kd.source_rows, [("1", "b", "10"), ("1", "c", "10")])
        self.assertEqual(kd.target_rows, [("1", "x", "10")])
        self.assertEqual((s.source_only, s.target_only, s.changed), (2, 1, 0))
        self.assertTrue(s.duplicate_keys)

    def test_pairs_arriving_from_different_segments(self):
        # Both versions of key 1 arrive far apart (e.g. the bisection value changed)
        s = self.summarize([("-", ("1", "a", "10")), ("-", ("2", "b", "20")), ("+", ("3", "c", "30")), ("+", ("1", "a", "15"))])
        self.assertEqual({kd.key: kd.kind for kd in s.key_diffs}, {("1",): "changed", ("2",): "source_only", ("3",): "target_only"})

    def test_limit_stops_at_new_key_but_keeps_counterparts(self):
        rows = [("-", ("1", "a", "10")), ("-", ("2", "b", "20")), ("+", ("1", "a", "11")), ("-", ("3", "c", "30")), ("-", ("4", "d", "40"))]
        s = self.summarize(iter(rows), limit=2)
        self.assertTrue(s.limit_reached)
        self.assertEqual(s.raw_rows, 3)  # key 1's '+' row was still accepted; key 3 stopped the read
        self.assertEqual({kd.key: kd.kind for kd in s.key_diffs}, {("1",): "changed", ("2",): "source_only"})

    def test_compound_keys_and_as_dict(self):
        s = self.summarize([("-", ("1", "a", "10")), ("+", ("1", "a", "12"))], key_positions=(0, 1))
        d = s.as_dict()
        self.assertEqual((d["source_key_columns"], d["target_key_columns"]), (["ID", "NAME"], ["id", "name"]))
        self.assertEqual(d["counts"]["changed"], 1)
        self.assertEqual(d["key_diffs"][0]["key"], ["1", "a"])
        self.assertEqual(d["key_diffs"][0]["column_diffs"][0]["target_column"], "amt")


class TestDiffResultWrapperSummary(unittest.TestCase):
    def _wrapper(self, rows, rowcounts=None):
        from types import SimpleNamespace

        from diffdb.core import DiffResultWrapper
        from diffdb.telemetry import InfoTree, SegmentInfo

        seg1 = TableSegment(database=_pg_db(), table_path=("s", "t"), bisection_columns=("id",),
                            columns={"id": {"datatype": "integer"}, "v": {"datatype": "text"}})
        seg2 = seg1.new()
        info_tree = InfoTree(SegmentInfo([seg1, seg2]))
        info_tree.info.rowcounts = rowcounts or {1: 10, 2: 10}

        closed = []

        def stream():
            try:
                yield from rows
            finally:
                closed.append(True)

        yielder = SimpleNamespace(shutdown=lambda wait=True: closed.append("yielder"))
        return DiffResultWrapper(stream(), info_tree, {}, stream_yielder=yielder), closed

    def test_summarize_full_run(self):
        w, _ = self._wrapper([("-", ("1", "a")), ("+", ("1", "b")), ("+", ("2", "c"))])
        s = w.summarize(limit=None)
        self.assertEqual((s.changed, s.target_only, s.source_scanned, s.unchanged), (1, 1, 10, 9))
        with self.assertRaises(RuntimeError):
            list(w)  # consumed by summarize()

    def test_summarize_limit_closes_the_diff(self):
        w, closed = self._wrapper([("-", ("1", "a")), ("-", ("2", "b")), ("-", ("3", "c"))])
        s = w.summarize(limit=1)
        self.assertTrue(s.limit_reached)
        self.assertIn("yielder", closed)  # queries stopped
        self.assertIn(True, closed)  # diff generator closed, so its cleanup ran

    def test_stats_with_duplicate_keys_no_longer_crash(self):
        w, _ = self._wrapper([("-", ("1", "a")), ("-", ("1", "b")), ("+", ("1", "c"))])
        stats = w.get_stats_dict()
        self.assertEqual((stats["exclusive_A"], stats["exclusive_B"], stats["updated"]), (2, 1, 0))


class TestNonUniqueBisection(unittest.TestCase):
    """Bisection columns may repeat values: never assume rows <= distinct key values."""

    class _Seg:
        def __init__(self, size):
            self.size = size
            self.table_path = ("hr", "pay")
            self.min_key = self.max_key = None

        is_bounded = True

        def approximate_size(self):
            return self.size

    def setUp(self):
        from diffdb.telemetry import InfoTree, SegmentInfo

        self.differ = HashDiffer(bisection_factor=4, bisection_threshold=100, threaded=False)
        self.info_tree = InfoTree(SegmentInfo([None, None]))

    def test_small_key_range_is_checksummed_before_download(self):
        import math
        from unittest.mock import patch

        seg = self._Seg(size=10)  # 10 distinct key values; the real row count is unknown
        with patch.object(HashDiffer, "_diff_segments", return_value=None) as diff_segments, \
             patch.object(HashDiffer, "_threaded_call") as threaded_call:
            self.differ._bisect_and_diff_segments(None, seg, seg, self.info_tree)
        threaded_call.assert_not_called()  # nothing downloaded up front
        self.assertEqual(diff_segments.call_args.kwargs["max_rows"], math.inf)
        self.assertEqual(len(self.info_tree.children), 1)  # own node, so several ranges can share the root

    def test_unsplittable_range_with_many_rows_warns_before_download(self):
        from unittest.mock import patch

        seg = self._Seg(size=5)  # can't be split: fewer than 2 * bisection_factor key values
        with patch.object(HashDiffer, "_threaded_call", return_value=([(1,)], [(1,)])), \
             self.assertLogs("diffdb.core.hash_differ", level="WARNING") as logs:
            self.differ._bisect_and_diff_segments(None, seg, seg, self.info_tree, max_rows=5000)
        self.assertIn("can't be split further", "\n".join(logs.output))


class TestPublicAPI(unittest.TestCase):
    def test_root_api_exports(self):
        import diffdb

        self.assertIs(diffdb.TableSegment, TableSegment)
        self.assertIs(diffdb.EmptyTable, EmptyTable)
        self.assertIs(diffdb.HashDiffer, HashDiffer)
        self.assertIs(diffdb.QueryTracker, QueryTracker)
        self.assertIs(diffdb.Vector, Vector)
        self.assertIs(diffdb.compare_row_sets, compare_row_sets)
        for name in ("connect", "connect_to_table", "diff_tables"):
            self.assertTrue(callable(getattr(diffdb, name)))
        for name in ("DiffResultWrapper", "DiffSummary", "KeyDiff", "ColumnDiff"):
            self.assertTrue(hasattr(diffdb, name))
        # Removed leftovers stay removed
        for name in ("Algorithm", "EmptyTableSegment", "diff_sets", "TableDiffer"):
            self.assertFalse(hasattr(diffdb, name), name)

        differ = HashDiffer(
            bisection_factor=32,
            bisection_threshold=20000,
            threaded=False,
            allow_empty_tables=True,
            skip_sort_results=False,
            duplicate_rows_support=False,
        )
        self.assertEqual(differ.bisection_factor, 32)
        self.assertEqual(differ.bisection_threshold, 20000)
        self.assertFalse(differ.threaded)

    def test_loggers_live_under_diffdb(self):
        import logging

        from diffdb.core import hash_differ, segment
        from diffdb.databases import base, oracle

        for module in (hash_differ, segment, base, oracle):
            self.assertEqual(module.logger.name, module.__name__)
            self.assertTrue(module.logger.name.startswith("diffdb."))
        self.assertIsInstance(logging.getLogger("diffdb"), logging.Logger)


class TestOracleCharsetAndDialect(unittest.TestCase):
    def test_explicit_hash_charset_needs_no_query(self):
        from diffdb.databases.oracle import Oracle
        from diffdb.databases.yaml_dialect import YamlDialect

        self.assertIsInstance(Oracle.dialect, YamlDialect)
        db1 = Oracle(host="dummy", database="dummy", hash_charset="AL32UTF8")
        self.assertEqual(db1.dialect.hash_charset, "AL32UTF8")
        self.assertIsNone(Oracle.dialect.hash_charset)  # the shared class dialect is untouched

        # No charset given and not connected: plain shared dialect, no query on attribute access
        db2 = Oracle(host="dummy", database="dummy")
        self.assertIs(db2.dialect, Oracle.dialect)

    def test_setup_dialect_detects_charset_per_connection(self):
        from unittest.mock import patch

        from diffdb.databases.oracle import Oracle

        cases = {"WE8MSWIN1252": "AL32UTF8", "AL32UTF8": None}
        dbs = {}
        for db_charset, expected in cases.items():
            db = Oracle(host="dummy", database="dummy")
            with patch.object(Oracle, "get_database_characterset", return_value=db_charset):
                db.setup_dialect()
            self.assertEqual(db.dialect.hash_charset, expected, db_charset)
            dbs[db_charset] = db
        # Each connection keeps its own setting; the class dialect is shared and unchanged
        self.assertIn("CONVERT(", dbs["WE8MSWIN1252"].dialect.md5_as_int("X"))
        self.assertNotIn("CONVERT(", dbs["AL32UTF8"].dialect.md5_as_int("X"))
        self.assertIsNone(Oracle.dialect.hash_charset)

        db = Oracle(host="dummy", database="dummy")
        with patch.object(Oracle, "get_database_characterset", side_effect=RuntimeError("no connection")):
            db.setup_dialect()
        self.assertEqual(db.dialect.hash_charset, "AL32UTF8")  # safe default when detection fails

    def test_connect_calls_setup_dialect(self):
        from diffdb.databases._connect import Connect

        calls = []

        class FakeDb:
            def setup_dialect(self):
                calls.append("setup")

        Connect({})._connection_created(FakeDb())
        self.assertEqual(calls, ["setup"])

    def test_configure_dialect_default_keeps_shared_dialect(self):
        from diffdb.databases.postgresql import PostgreSQL

        db = PostgreSQL.__new__(PostgreSQL)
        db.setup_dialect()
        self.assertIs(db.dialect, PostgreSQL.dialect)

    def test_oracle_coalesce_and_convert(self):
        from diffdb.databases.oracle import Oracle

        db = Oracle(host="dummy", database="dummy", hash_charset="AL32UTF8")
        self.assertEqual(db.dialect.coalesce("MY_COL", "'<null>'"), "NVL(MY_COL, '<null>')")

        md5_sql = db.dialect.md5_as_int("MY_COL")
        self.assertIn("CONVERT(MY_COL, 'AL32UTF8')", md5_sql)
        self.assertIn("standard_hash", md5_sql)

    def test_string_type_preservation(self):
        from diffdb.databases.oracle import Oracle
        from diffdb.types import Integer, String_VaryingAlphanum, Text

        db = Oracle(host="dummy", database="dummy")

        # String types are preserved natively without cast(... as varchar(4000))
        self.assertEqual(db.dialect.normalize_value_by_type("MY_COL", Text()), "MY_COL")
        self.assertEqual(db.dialect.normalize_value_by_type("MY_COL", String_VaryingAlphanum()), "MY_COL")

        # Non-string types use to_char
        self.assertEqual(db.dialect.normalize_value_by_type("MY_COL", Integer()), "to_char(MY_COL)")


if __name__ == "__main__":
    unittest.main()

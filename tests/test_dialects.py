"""Safety-net tests for the YAML dialect layer.

* Structural checks: every dialect YAML loads, references only known type classes,
  defines the required normalization templates, and uses only known placeholders.
* Golden SQL: the SQL each dialect emits for normalization/hashing is snapshotted in
  tests/golden/dialect_sql.json so dialect/type refactors can be proven to be no-ops.
  Regenerate deliberately with:  DIFFDB_UPDATE_GOLDEN=1 uv run python -m unittest tests.test_dialects
* Pinned behaviour: current type-parsing quirks (incl. known gaps) so that fixing them is a
  deliberate, visible change.
"""

import copy
import json
import os
import string
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

from diffdb.databases.yaml_dialect import (
    DIALECTS_DIR,
    NORMALIZATION_PLACEHOLDERS,
    REQUIRED_NORMALIZATION,
    SYNTAX_PLACEHOLDERS,
    TIMESTAMP_TEMPLATES,
    TYPE_NAME_TO_CLASS,
    DialectConfigError,
    YamlDialect,
    _parse_class_spec,
)
from diffdb.types import (
    TYPE_REGISTRY,
    Boolean,
    ColType,
    Date,
    Decimal,
    Float,
    Integer,
    Native_UUID,
    String_UUID,
    String_VaryingAlphanum,
    StringType,
    Text,
    Timestamp,
    TimestampTZ,
    UnknownColType,
    register_type,
)

GOLDEN_PATH = Path(__file__).parent / "golden" / "dialect_sql.json"
UPDATE_GOLDEN = os.environ.get("DIFFDB_UPDATE_GOLDEN") == "1"

DIALECT_NAMES = sorted(p.stem for p in DIALECTS_DIR.glob("*.yaml") if not p.stem.startswith("_"))

COL = '"col"'

# (case name, ColType instance) used for golden normalization SQL
NORMALIZE_CASES = [
    ("integer", Integer()),
    ("decimal_p0", Decimal(precision=0)),
    ("decimal_unscaled", Decimal(precision=None)),
    ("decimal_p2", Decimal(precision=2)),
    ("float_p15", Float(precision=15)),
    ("boolean", Boolean()),
    ("text", Text()),
    ("string_alphanum", String_VaryingAlphanum()),
    ("string_uuid", String_UUID()),
    ("native_uuid", Native_UUID()),
    ("timestamp_p6_rounds", Timestamp(precision=6, rounds=True)),
    ("timestamp_p6_trunc", Timestamp(precision=6, rounds=False)),
    ("timestamp_p3_trunc", Timestamp(precision=3, rounds=False)),
    ("timestamp_p0_trunc", Timestamp(precision=0, rounds=False)),
    ("timestamptz_p6_trunc", TimestampTZ(precision=6, rounds=False)),
    ("date_p0_trunc", Date(precision=0, rounds=False)),
]


def _placeholders(template: str) -> set[str]:
    return {field for _, field, _, _ in string.Formatter().parse(template) if field}


def _raw_merged_config(name: str) -> dict:
    return YamlDialect.load(name).raw_config


def _sql_or_error(fn, *args) -> str:
    """Record raised errors in the snapshot too, so 'now fails loudly' is a visible golden change."""
    try:
        return fn(*args)
    except Exception as e:
        return f"<{type(e).__name__}>"


def _dialect_sql(name: str) -> dict[str, str]:
    d = YamlDialect.load(name)
    out = {f"normalize.{case}": d.normalize_value_by_type(COL, ct) for case, ct in NORMALIZE_CASES}
    out["md5_as_int"] = d.md5_as_int(COL)
    charset_d = copy.deepcopy(d)
    charset_d.hash_charset = "AL32UTF8"
    out["md5_as_int.hash_charset"] = _sql_or_error(charset_d.md5_as_int, COL)
    out["quote"] = d.quote("col")
    out["to_string"] = d.to_string(COL)
    out["coalesce"] = d.coalesce(COL)
    out["concat"] = d.concat(['"a"', '"b"'])
    out["timestamp_value"] = d.timestamp_value(datetime(2024, 1, 2, 3, 4, 5, 123456))
    return out


class TestDialectYamlStructure(unittest.TestCase):
    def test_all_dialects_load(self):
        self.assertTrue(DIALECT_NAMES)
        for name in DIALECT_NAMES:
            with self.subTest(dialect=name):
                YamlDialect.load(name)

    def test_type_classes_resolve(self):
        for name in DIALECT_NAMES:
            cfg = _raw_merged_config(name)
            for type_name, cls_spec in (cfg.get("type_classes") or {}).items():
                with self.subTest(dialect=name, type=type_name):
                    self.assertIsNotNone(_parse_class_spec(cls_spec)[0], cls_spec)
            for pattern, regex_cfg in (cfg.get("type_regexps") or {}).items():
                with self.subTest(dialect=name, regex=pattern):
                    self.assertIn(regex_cfg.get("type"), TYPE_NAME_TO_CLASS)

    def test_required_templates_present(self):
        for name in DIALECT_NAMES:
            templates = YamlDialect.load(name).norm_templates
            with self.subTest(dialect=name):
                for key in REQUIRED_NORMALIZATION:
                    self.assertIn(key, templates)
                self.assertTrue(any(k in templates for k in TIMESTAMP_TEMPLATES))

    def test_templates_use_known_placeholders(self):
        for name in DIALECT_NAMES:
            cfg = _raw_merged_config(name)
            for key, tmpl in (cfg.get("normalization") or {}).items():
                with self.subTest(dialect=name, template=key):
                    self.assertIn(key, NORMALIZATION_PLACEHOLDERS, "unknown normalization template key")
                    self.assertLessEqual(_placeholders(tmpl), NORMALIZATION_PLACEHOLDERS[key])
            for key, allowed in SYNTAX_PLACEHOLDERS.items():
                tmpl = (cfg.get("syntax") or {}).get(key)
                if tmpl and allowed is not None:
                    with self.subTest(dialect=name, syntax=key):
                        self.assertLessEqual(_placeholders(tmpl), allowed)


class TestDialectGoldenSql(unittest.TestCase):
    def test_golden_sql(self):
        actual = {name: _dialect_sql(name) for name in DIALECT_NAMES}
        if UPDATE_GOLDEN or not GOLDEN_PATH.exists():
            GOLDEN_PATH.parent.mkdir(parents=True, exist_ok=True)
            GOLDEN_PATH.write_text(json.dumps(actual, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            if UPDATE_GOLDEN:
                self.skipTest(f"Golden SQL regenerated at {GOLDEN_PATH}")
        expected = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
        self.assertEqual(sorted(expected), sorted(actual), "dialect set changed")
        for name in DIALECT_NAMES:
            for key in sorted(set(expected[name]) | set(actual[name])):
                with self.subTest(dialect=name, case=key):
                    self.assertEqual(expected[name].get(key), actual[name].get(key))


class TestCoreHashing(unittest.TestCase):
    """SQL-shape checks for the basic types in the Oracle -> PostgreSQL path (no DB needed)."""

    def _pg_checksum(self, cols):
        from diffdb.core import sql

        pg = YamlDialect.load("postgresql")
        return sql.checksum(pg, [sql.normalized(pg, f'"{name}"', coltype) for name, coltype in cols])

    def test_postgres_boolean_hashes_as_integer_with_null_marker(self):
        pg = YamlDialect.load("postgresql")
        self.assertEqual(pg.normalize_value_by_type(COL, Boolean()), '"col"::int::varchar')
        sql = self._pg_checksum([("ID", Integer()), ("FLAG", Boolean())])
        self.assertIn('coalesce("FLAG"::int::varchar, ' + "'<null>')", sql)

    def test_unscaled_number_normalizes_as_whole_number(self):
        for name in ("oracle", "postgresql", "mysql"):
            d = YamlDialect.load(name)
            with self.subTest(dialect=name):
                self.assertEqual(
                    d.normalize_value_by_type(COL, Decimal(precision=None)),
                    d.normalize_value_by_type(COL, Decimal(precision=0)),
                )

    def _segments(self, src_datatype, tgt_datatype):
        from diffdb import TableSegment

        def seg(dialect, path, col, datatype):
            db = SimpleNamespace(dialect=YamlDialect.load(dialect), name=dialect)
            return TableSegment(database=db, table_path=path, bisection_columns=(col,), columns={col: {"datatype": datatype}})

        return seg("oracle", ("HR", "PAY"), "AMT", src_datatype), seg("postgresql", ("hr", "pay"), "amt", tgt_datatype)

    def test_hash_differ_warns_and_rounds_unscaled_columns(self):
        from diffdb.core.hash_differ import HashDiffer

        src, tgt = self._segments("NUMBER", "numeric")
        with self.assertLogs("diffdb.core.hash_differ", level="WARNING") as logs:
            src2, tgt2 = HashDiffer()._validate_and_adjust_columns(src, tgt)
        self.assertEqual(src2._schema["AMT"], Decimal(precision=0))
        self.assertEqual(tgt2._schema["amt"], Decimal(precision=0))
        text = "\n".join(logs.output)
        self.assertIn("HR.PAY.AMT' has no declared scale", text)
        self.assertIn("hr.pay.amt' has no declared scale", text)

    def test_declared_scale_is_used_without_warning(self):
        from diffdb.core.hash_differ import HashDiffer

        src, tgt = self._segments("NUMBER(12,2)", "numeric(12,2)")
        with self.assertNoLogs("diffdb.core.hash_differ", level="WARNING"):
            src2, tgt2 = HashDiffer()._validate_and_adjust_columns(src, tgt)
        self.assertEqual(src2._schema["AMT"], Decimal(precision=2))
        self.assertEqual(tgt2._schema["amt"], Decimal(precision=2))

    def test_adjusting_columns_leaves_the_callers_segments_unchanged(self):
        # Reconciling lowers precision; that must not leak into segments the caller reuses later
        from diffdb.core.hash_differ import HashDiffer

        src, tgt = self._segments("NUMBER(12,4)", "numeric(12,2)")
        with self.assertLogs("diffdb.core.hash_differ", level="WARNING"):
            src2, _ = HashDiffer()._validate_and_adjust_columns(src, tgt)
        self.assertEqual(src2._schema["AMT"], Decimal(precision=2))
        self.assertEqual(src._schema["AMT"], Decimal(precision=4))
        unscaled, _ = self._segments("NUMBER", "numeric")
        with self.assertLogs("diffdb.core.hash_differ", level="WARNING"):
            HashDiffer()._validate_and_adjust_columns(unscaled, tgt)
        self.assertEqual(unscaled._schema["AMT"], Decimal(precision=None))


class TestDialectValidation(unittest.TestCase):
    def _config(self, **overrides):
        cfg = copy.deepcopy(YamlDialect.load("postgresql").raw_config)
        for path, value in overrides.items():
            section, _, key = path.partition("__")
            if key:
                cfg.setdefault(section, {})[key] = value
            else:
                cfg[section] = value
        return cfg

    def assertConfigError(self, cfg, fragment):
        with self.assertRaises(DialectConfigError) as cm:
            YamlDialect(cfg)
        self.assertIn(fragment, str(cm.exception))

    def test_valid_config_loads(self):
        YamlDialect(self._config())

    def test_unknown_type_class_rejected(self):
        self.assertConfigError(self._config(type_classes__jsonb="Json"), "unknown type class `Json`")

    def test_unknown_keys_rejected(self):
        self.assertConfigError(self._config(driver="psycopg2"), "unknown top-level key `driver`")
        self.assertConfigError(self._config(syntax__supports_indexes=True), "unknown key `syntax.supports_indexes`")
        self.assertConfigError(self._config(normalization__numbr="{value}"), "unknown key `normalization.numbr`")

    def test_bad_placeholder_rejected(self):
        self.assertConfigError(self._config(normalization__number="cast({val} as varchar)"), "unknown placeholder(s) ['val']")

    def test_missing_required_template_rejected(self):
        cfg = self._config()
        del cfg["normalization"]["md5_as_int"]
        self.assertConfigError(cfg, "missing required template `normalization.md5_as_int`")

    def test_abstract_base_needs_no_templates(self):
        base = YamlDialect.load("_base")
        self.assertTrue(base.abstract)
        self.assertNotIn("md5_as_int", base.norm_templates)

    def test_hash_charset_requires_wrap_template(self):
        pg = YamlDialect.load("postgresql")
        pg.hash_charset = "AL32UTF8"
        with self.assertRaises(NotImplementedError):
            pg.md5_as_int(COL)


class TestTypeRegistry(unittest.TestCase):
    def test_registered_names(self):
        self.assertEqual(
            set(TYPE_NAME_TO_CLASS),
            {"Integer", "Decimal", "Float", "Text", "Timestamp", "TimestampTZ", "Datetime", "Date",
             "Boolean", "Native_UUID", "String_UUID", "ColType_UUID"},
        )

    def test_compat_rules_match_previous_isinstance_chain(self):
        # side-1 type decides the rule; the check is intentionally asymmetric
        self.assertIsInstance(String_UUID(), Text().compat_accepts)
        self.assertNotIsInstance(Text(), String_UUID().compat_accepts)
        self.assertIsInstance(Boolean(), Integer().compat_accepts)
        self.assertIsInstance(Integer(), Boolean().compat_accepts)
        self.assertNotIsInstance(Text(), Timestamp(precision=6).compat_accepts)
        self.assertIsNone(UnknownColType("x").compat_accepts)

    def test_reconcile(self):
        a, b = Timestamp(precision=6, rounds=True).reconcile(Timestamp(precision=3, rounds=False))
        self.assertEqual((a, b), (Timestamp(precision=3, rounds=False), Timestamp(precision=3, rounds=False)))
        a, b = Decimal(precision=2).reconcile(Integer())
        self.assertEqual((a, b), (Decimal(precision=0), Integer()))
        t1, t2 = Text(), String_UUID()
        self.assertEqual(t1.reconcile(t2), (t1, t2))

    def test_unscaled_decimal_key_type(self):
        # Still matches integer keys on the other side
        self.assertIs(Decimal(precision=None).python_type, int)

    def test_norm_keys(self):
        expected = [
            (Integer(), None), (Decimal(precision=1), "number"), (Float(precision=3), "number"),
            (Boolean(), "boolean"), (Text(), "string"), (String_VaryingAlphanum(), "string"),
            (String_UUID(), "uuid"), (Native_UUID(), "uuid"), (Timestamp(precision=6), "timestamp"),
            (UnknownColType("x"), None),
        ]
        for coltype, key in expected:
            with self.subTest(coltype=coltype):
                self.assertEqual(coltype.norm_key, key)

    def test_new_type_normalized_from_yaml_template(self):
        @register_type("_TestJson")
        class _TestJson(StringType):
            norm_key = "test_json"

            @classmethod
            def from_type_args(cls, dialect, args=()):
                return cls()

        self.addCleanup(TYPE_REGISTRY.pop, "_TestJson")
        cfg = copy.deepcopy(YamlDialect.load("postgresql").raw_config)
        cfg["type_classes"]["jsonb"] = "_TestJson"
        cfg["normalization"]["test_json"] = "{value}::jsonb::text"
        d = YamlDialect(cfg)
        coltype = d.parse_type("jsonb")
        self.assertIsInstance(coltype, _TestJson)
        self.assertEqual(d.normalize_value_by_type(COL, coltype), '"col"::jsonb::text')
        with self.assertRaises(NotImplementedError):
            YamlDialect.load("oracle").normalize_value_by_type(COL, coltype)

    def test_reserved_norm_key_rejected(self):
        with self.assertRaises(ValueError):
            @register_type("_Bad")
            class _Bad(ColType):
                norm_key = "value_by_type"


class TestParseTypeBehaviour(unittest.TestCase):
    """Native type names (TableSegment `columns` datatypes) -> diffdb types."""

    def setUp(self):
        self.oracle = YamlDialect.load("oracle")
        self.pg = YamlDialect.load("postgresql")

    def test_oracle_types(self):
        o = self.oracle.parse_type
        self.assertEqual(o("NUMBER(12,2)"), Decimal(precision=2))
        self.assertEqual(o("NUMBER(10)"), Decimal(precision=0))
        self.assertEqual(o("NUMBER(*,0)"), Decimal(precision=0))
        self.assertEqual(o("number(12, 2)"), Decimal(precision=2))  # case and spacing don't matter
        self.assertIsInstance(o("VARCHAR2(100 BYTE)"), Text)
        self.assertIsInstance(o("NVARCHAR2(50)"), Text)
        self.assertEqual(o("DATE"), Timestamp(precision=6, rounds=True))
        self.assertEqual(o("TIMESTAMP"), Timestamp(precision=6, rounds=True))
        self.assertEqual(o("TIMESTAMP(3)"), Timestamp(precision=3, rounds=True))
        self.assertEqual(o("TIMESTAMP(6) WITH TIME ZONE"), TimestampTZ(precision=6, rounds=True))
        self.assertEqual(o("TIMESTAMP(6) WITH LOCAL TIME ZONE"), Timestamp(precision=6, rounds=True))
        self.assertEqual(o("FLOAT"), Float(precision=37))  # Oracle FLOAT defaults to 126 binary digits

    def test_postgres_types(self):
        p = self.pg.parse_type
        self.assertEqual(p("integer"), Integer())
        self.assertEqual(p("bigint"), Integer())
        self.assertEqual(p("numeric(12,2)"), Decimal(precision=2))
        self.assertIsInstance(p("character varying(100)"), Text)
        self.assertIsInstance(p("text"), Text)
        self.assertEqual(p("double precision"), Float(precision=15))
        self.assertEqual(p("real"), Float(precision=7))
        self.assertEqual(p("timestamp"), Timestamp(precision=6, rounds=True))
        self.assertEqual(p("timestamp(3) without time zone"), Timestamp(precision=3, rounds=True))
        self.assertEqual(p("timestamptz"), TimestampTZ(precision=6, rounds=True))
        self.assertEqual(p("timestamp with time zone"), TimestampTZ(precision=6, rounds=True))
        self.assertEqual(p("date"), Date(precision=0, rounds=True))
        self.assertIsInstance(p("uuid"), Native_UUID)
        self.assertIsInstance(p("boolean"), Boolean)

    def test_unscaled_number_is_marked(self):
        # NUMBER / numeric without a declared scale is marked with precision=None;
        # HashDiffer warns and compares it as a whole number.
        self.assertEqual(self.oracle.parse_type("NUMBER"), Decimal(precision=None))
        self.assertEqual(self.pg.parse_type("numeric"), Decimal(precision=None))

    def test_lob_and_binary_types_are_rejected(self):
        for d, type_str in [
            (self.oracle, "CLOB"),
            (self.oracle, "NCLOB"),
            (self.oracle, "BLOB"),
            (self.oracle, "RAW(16)"),
            (self.oracle, "LONG RAW"),
            (self.pg, "bytea"),
        ]:
            with self.subTest(type=type_str):
                self.assertIsInstance(d.parse_type(type_str), UnknownColType)

    def test_unmapped_types_are_unknown(self):
        for d, type_str in [
            (self.oracle, "BINARY_DOUBLE"),
            (self.pg, "time without time zone"),
            (self.pg, "interval"),
            (self.pg, "jsonb"),
            (self.pg, "not a type ("),
        ]:
            with self.subTest(type=type_str):
                self.assertIsInstance(d.parse_type(type_str), UnknownColType)

    def test_child_type_class_replaces_parent_entry_in_any_case(self):
        # oracle.yaml maps DATE -> Timestamp over _base's date -> Date; a dialect extending oracle that maps
        # `date` again must win, whatever case either file uses
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            child = Path(tmp) / "child.yaml"
            child.write_text('name: "Child"\nextends: "oracle.yaml"\ntype_classes:\n  date: "Date"\n  Timestamp: "TimestampTZ"\n')
            d = YamlDialect.load(child)
        self.assertEqual(d.parse_type("DATE"), Date(precision=0, rounds=True))
        self.assertIsInstance(d.parse_type("TIMESTAMP(3)"), TimestampTZ)
        self.assertEqual(self.oracle.parse_type("DATE"), Timestamp(precision=6, rounds=True))

    def test_class_spec_with_default_args_is_validated(self):
        cfg = copy.deepcopy(self.pg.raw_config)
        cfg["type_classes"]["float8"] = "Float(53)"
        self.assertEqual(YamlDialect(cfg).parse_type("float8"), Float(precision=15))
        cfg["type_classes"]["weird"] = "NoSuchClass(1)"
        with self.assertRaises(DialectConfigError):
            YamlDialect(cfg)


if __name__ == "__main__":
    unittest.main()

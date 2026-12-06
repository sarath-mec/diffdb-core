"""Table segment definitions and boundary management for database tables."""

import logging
import time
from datetime import timedelta

from ..databases import Database, DbKey, DbPath
from ..geometry import (
    Vector,
    create_mesh_from_points,
    int_product,
    split_compound_key_space,
)
from ..telemetry import QueryTracker
from ..types import (
    ColType,
    Decimal,
    String_UUID,
    String_VaryingAlphanum,
    Text,
    UnknownColType,
)
from ..utils import dataclass, field, strict_zip
from . import sql

logger = logging.getLogger(__name__)

RECOMMENDED_CHECKSUM_DURATION = 20


class EmptyTable(ValueError):
    pass


# Keys allowed in each `columns` entry
_COLUMN_KEYS = frozenset({"datatype", "transform_rule"})


@dataclass
class TableSegment:
    """Signifies a segment of rows (and selected columns) within a table.

    The caller decides everything about the table: which columns to compare, how to read each one
    and its type. The core never reads the database catalog.

    Parameters:
        database (Database): Database instance. See :meth:`connect`
        table_path (:data:`DbPath`): Path to table in form of a tuple. e.g. `('my_dataset', 'table_name')`
        bisection_columns (Tuple[str]): Columns used to split the table into key ranges. They need not
            be unique, but should be selective: a single key value holding more rows than the bisection
            threshold can't be split further and is downloaded as a whole. Each must be a key of `columns`.
        columns (dict): Every column to compare, in order, including the bisection columns:
            ``{name: {"datatype": "NUMBER(12,2)", "transform_rule": "<sql>"}}``

            * ``datatype`` (optional): native type of the value that is hashed, e.g. ``NUMBER(10,0)``,
              ``VARCHAR2(100)``, ``TIMESTAMP(3)``, ``numeric(12,2)``. When a transform_rule changes the
              type, give the result's type (``LENGTH("NOTE")`` -> ``NUMBER(10,0)``). Left out, the type the
              database reports for the column or transform_rule is used: one query returning no rows
              (``SELECT ... WHERE 1=0``), read from the driver's result metadata, never the catalog. Either way
              it must be a basic type mapped in the dialect's ``type_classes`` (LOB/binary types are rejected),
              and decimals need a scale: plain ``NUMBER`` / ``numeric`` is rejected (use ``NUMBER(*,0)`` for
              whole numbers). Oracle reports most computed numbers without a scale, so declare those, or
              CAST them in the transform_rule. See :attr:`datatypes` for the types used.
            * ``transform_rule`` (optional): SQL expression used instead of the column, e.g.
              ``TRUNC("HIRE_DT")``. It is wrapped in parentheses.

            Source and target are paired by position: build both dicts in the same order.
        key_columns (Tuple[str], optional): Columns that identify a logical row when summarizing results:
            a '-' and a '+' row with the same key values are reported as one changed row with column-level
            differences (see :meth:`DiffResultWrapper.summarize`). Defaults to `bisection_columns`. Need not
            be unique (repeated keys are reported as a duplicate-key group). Each must be a key of `columns`.
            Including every bisection column keeps the pairing exact when the summary stops at a limit.
        min_key (:data:`Vector`, optional): Lowest key value, used to restrict the segment
        max_key (:data:`Vector`, optional): Highest key value, used to restrict the segment
        where (str, optional): An additional 'where' expression to restrict the search space,
            e.g. a CDC time window on an update column.
    """

    # Location of table
    database: Database
    table_path: DbPath

    # Columns
    bisection_columns: tuple[str, ...]
    columns: dict[str, dict[str, str]] = field(default_factory=dict)
    key_columns: tuple[str, ...] = ()

    # Restrict the segment
    min_key: Vector = None
    max_key: Vector = None
    where: str = None

    query_tracker: QueryTracker | None = None
    # Internal: column name -> ColType, built from `columns` by __post_init__. Not for callers.
    _schema: dict[str, ColType] | None = None
    # Internal: column name -> native type name used for it (declared, or reported by the database)
    _datatypes: dict[str, str] | None = None

    def __post_init__(self):
        if self.min_key is not None and self.max_key is not None and self.min_key >= self.max_key:
            raise ValueError(f"Error: min_key expected to be smaller than max_key! ({self.min_key} >= {self.max_key})")

        self.bisection_columns = tuple(self.bisection_columns)
        self.key_columns = tuple(self.key_columns) or self.bisection_columns
        if self._schema is None:
            self._schema, self._datatypes = self._build_schema()

    @property
    def datatypes(self) -> dict[str, str]:
        """Native type name of each column, as declared in `columns` or, without one, as reported by the database."""
        return dict(self._datatypes or {})

    def _build_schema(self) -> tuple[dict[str, ColType], dict[str, str]]:
        """Validate `columns` / `bisection_columns` and turn each column's datatype into a ColType.

        A column without a 'datatype' takes the type the database reports for it (`_report_datatypes`).
        Returns the schema and the native type name used for each column.
        """
        table_name = ".".join(self.table_path)
        if not isinstance(self.columns, dict) or not self.columns:
            raise ValueError(
                f"Invalid TableSegment for {table_name}: `columns` must be a non-empty dict like "
                "{'ID': {'datatype': 'NUMBER(10,0)'}} or {'ID': {}}"
            )

        errors = []
        if not self.bisection_columns:
            errors.append("`bisection_columns` is empty")
        missing = [c for c in self.bisection_columns if c not in self.columns]
        if missing:
            errors.append(f"bisection column(s) {missing} are not in `columns`")
        missing_keys = [c for c in self.key_columns if c not in self.columns]
        if missing_keys:
            errors.append(f"key column(s) {missing_keys} are not in `columns`")

        declared, undeclared = {}, []
        for name, spec in self.columns.items():
            if not isinstance(spec, dict):
                errors.append(f"{name}: must be a dict, e.g. {{'datatype': 'NUMBER(10,0)'}} or {{}}")
                continue
            unknown = set(spec) - _COLUMN_KEYS
            if unknown:
                errors.append(f"{name}: unknown key(s) {sorted(unknown)}; allowed: {sorted(_COLUMN_KEYS)}")
            rule = spec.get("transform_rule")
            if rule is not None and not (isinstance(rule, str) and rule.strip()):
                errors.append(f"{name}: 'transform_rule' must be a non-empty SQL string")
            datatype = spec.get("datatype")
            if datatype is None:
                undeclared.append(name)
            elif isinstance(datatype, str) and datatype.strip():
                declared[name] = datatype
            else:
                errors.append(f"{name}: 'datatype' must be a non-empty string such as 'NUMBER(10,0)', or left out")

        reported = {}
        if undeclared and not errors:
            reported = self._report_datatypes(undeclared, errors)

        dialect = self.database.dialect
        schema, datatypes = {}, {}
        for name in self.columns:
            if name in declared:
                datatype = declared[name]
                unsupported = (
                    f"unsupported datatype {datatype!r} for {dialect.name}; reduce it to a basic type with a "
                    "'transform_rule' and declare the result's datatype (e.g. LENGTH(...) as NUMBER(10,0))"
                )
                unscaled = f"datatype {datatype!r} has no scale"
                fix_scale = "; declare one (NUMBER(12,2) / numeric(12,2), or NUMBER(*,0) / numeric(38,0) for whole numbers)"
            elif name in reported:
                datatype = reported[name]
                expr = self._column_sql(name)
                if datatype is None:
                    errors.append(
                        f"{name}: {self.database.name} doesn't report enough to name the exact type of {expr} "
                        "(e.g. a timestamp's fractional precision); declare 'datatype'"
                    )
                    continue
                unsupported = (
                    f"unsupported type {datatype!r} reported by {self.database.name} for {expr}; reduce it to a "
                    "basic type with a 'transform_rule' (e.g. a length)"
                )
                unscaled = f"{self.database.name} reports {datatype!r} (no scale) for {expr}"
                cast_of = self.columns[name].get("transform_rule") or expr
                fix_scale = f"; declare 'datatype' with a scale, or CAST it in the 'transform_rule': CAST({cast_of} AS NUMBER(12,2))"
            else:
                continue  # not reported: an error is already listed
            coltype = dialect.parse_type(datatype)
            if isinstance(coltype, Text):
                # Strings are a basic type: hashed as-is (same normalization) and usable as bisection keys
                coltype = String_VaryingAlphanum()
            if isinstance(coltype, UnknownColType):
                errors.append(f"{name}: {unsupported}")
            elif isinstance(coltype, Decimal) and coltype.precision is None:
                errors.append(f"{name}: {unscaled}, so its fractional digits are unknown{fix_scale}")
            schema[name] = coltype
            datatypes[name] = datatype

        if errors:
            raise ValueError(f"Invalid TableSegment for {table_name}:\n  - " + "\n  - ".join(errors))
        return schema, datatypes

    def _report_datatypes(self, names: list[str], errors: list[str]) -> dict[str, str | None]:
        """Native types of `names` as reported by the database for a query returning no rows (no catalog read).

        Types already reported for this table (kept by `new()` while `columns` and `database` don't change)
        are reused. Problems are appended to `errors`.
        """
        known = self._datatypes or {}
        reported = {n: known[n] for n in names if n in known}
        names = [n for n in names if n not in known]
        if not names:
            return reported

        q = sql.describe(self.database.dialect, self.table_path, [self._column_sql(n) for n in names])
        start = time.monotonic()
        try:
            types = self.database.describe(q)
        except NotImplementedError:
            errors.append(f"{names}: no 'datatype' given, and {self.database.name} can't report column types yet")
            return reported
        except Exception as e:
            errors.append(f"could not get the types of {names} from the database ({type(e).__name__}: {e}); query: {q}")
            return reported
        self._record_query("describe", q, 0, None, time.monotonic() - start)

        table_name = ".".join(self.table_path)
        for name, datatype in strict_zip(names, types):
            logger.info(f"[{self.database.name}] {table_name}.{name}: type reported by the database: {datatype}")
            reported[name] = datatype
        return reported

    def _cast_col_value(self, col, value):
        """Cast the value to the right type, based on the type of the column.

        Currently only used to support native vs string UUID values.
        """
        assert self._schema
        t = self._schema[col]
        if isinstance(t, String_UUID):
            return str(value)
        return value

    def _column_sql(self, col_name: str) -> str:
        """SQL for a column: its transform_rule (parenthesized) if it has one, else the quoted column."""
        rule = self.columns[col_name].get("transform_rule")
        return f"({rule})" if rule else self.database.dialect.quote(col_name)

    def _filters(self) -> list[str]:
        """WHERE conditions: the key range (lower bounds, then upper bounds), then the caller's `where`."""
        dialect = self.database.dialect
        filters = []
        if self.min_key is not None:
            for mn, k in strict_zip(self.min_key, self.bisection_columns):
                filters.append(f"({self._column_sql(k)} >= {sql.literal(dialect, self._cast_col_value(k, mn))})")
        if self.max_key is not None:
            for k, mx in strict_zip(self.bisection_columns, self.max_key):
                filters.append(f"({self._column_sql(k)} < {sql.literal(dialect, self._cast_col_value(k, mx))})")
        if self.where:
            filters.append(f"({self.where})")
        return filters

    def _select(self, columns: list[str]) -> str:
        return sql.select(self.database.dialect, self.table_path, columns, self._filters())

    def _record_query(self, method: str, query: str, row_count, checksum, duration: float, unbounded=None):
        """Record an executed query in the segment's QueryTracker (if any). `unbounded`: key value logged when
        the segment has no key bound."""
        if self.query_tracker is None:
            return
        self.query_tracker.record(
            {
                "method": method,
                "database": self.database.name.upper(),
                "table_name": ".".join(self.table_path),
                "min_key": list(self.min_key) if self.min_key is not None else unbounded,
                "max_key": list(self.max_key) if self.max_key is not None else unbounded,
                "query": query,
                "row_count": int(row_count) if row_count else 0,
                "checksum": str(checksum) if checksum else None,
                "duration": duration,
            }
        )

    def get_values(self) -> list:
        "Download all the relevant values of the segment from the database"
        q = self._select(self.build_column_expressions)
        start = time.monotonic()
        rows = self.database.query(q, list[tuple])
        self._record_query("get_values", q, len(rows), None, time.monotonic() - start, unbounded=["<below-threshold>"])
        return rows

    def count(self) -> int:
        """Count how many rows are in the segment, in one pass."""
        q = self._select(["count(*)"])
        start = time.monotonic()
        res = self.database.query(q, int)
        self._record_query("count", q, res, None, time.monotonic() - start)
        return res

    def count_and_checksum(self) -> tuple[int, int]:
        """Count and checksum the rows in the segment, in one pass."""
        q = self._select(["count(*)", sql.checksum(self.database.dialect, self.build_column_expressions)])
        start = time.monotonic()
        count, checksum = self.database.query(q, tuple)
        duration = time.monotonic() - start
        self._record_query("count_and_checksum", q, count, checksum, duration)

        if duration > RECOMMENDED_CHECKSUM_DURATION:
            logger.warning(
                "Checksum is taking longer than expected (%.2f). "
                "We recommend increasing bisection_factor or reducing the number of threads.",
                duration,
            )

        if count:
            assert checksum, (count, checksum)
        return count or 0, int(checksum) if count else None

    def query_key_range(self) -> tuple[tuple, tuple]:
        """Query database for minimum and maximum key. This is used for setting the initial bounds."""
        # Normalizes the result (needed for UUIDs) after the min/max computation
        dialect = self.database.dialect
        q = self._select([
            sql.key_bound(dialect, func, self._column_sql(k), self._schema[k])
            for k in self.bisection_columns
            for func in ("min", "max")
        ])
        result = tuple(self.database.query(q, tuple))

        if any(i is None for i in result):
            # We return EmptyTable instead of raising it, so that we can consume
            # the key_ranges as an iterator.
            # _parse_key_range_result() will raise the error we return.
            return EmptyTable(f"Table {self.table_path} appears to be empty.", self)

        # Min/max keys are interleaved
        min_key, max_key = result[::2], result[1::2]
        assert len(min_key) == len(max_key)

        return min_key, max_key

    @property
    def relevant_columns(self) -> list[str]:
        """Bisection columns first, then the other `columns` in dict order."""
        return list(self.bisection_columns) + [c for c in self.columns if c not in self.bisection_columns]

    @property
    def build_column_expressions(self) -> list[str]:
        """Normalized SQL expressions for all relevant columns (what is compared and hashed)."""
        dialect = self.database.dialect
        return [sql.normalized(dialect, self._column_sql(c), self._schema[c]) for c in self.relevant_columns]

    def choose_checkpoints(self, count: int) -> list[list[DbKey]]:
        "Suggests a bunch of evenly-spaced checkpoints to split by, including start, end."

        assert self.is_bounded

        # Take Nth root of count, to approximate the appropriate box size
        count = int(count ** (1 / len(self.bisection_columns))) or 1

        return split_compound_key_space(self.min_key, self.max_key, count)

    def segment_by_checkpoints(self, checkpoints: list[list[DbKey]]) -> list["TableSegment"]:
        "Split the current TableSegment to a bunch of smaller ones, separated by the given checkpoints"

        return [self.new_key_bounds(min_key=s, max_key=e) for s, e in create_mesh_from_points(*checkpoints)]

    def new(self, **kwargs) -> "TableSegment":
        """Creates a copy of the instance using 'replace()'"""
        if "bisection_columns" in kwargs and "key_columns" not in kwargs and self.key_columns == self.bisection_columns:
            kwargs["key_columns"] = ()  # the key defaulted to the bisection columns: follow the new ones
        if {"columns", "bisection_columns", "key_columns", "database"} & kwargs.keys() and "_schema" not in kwargs:
            kwargs["_schema"] = None  # rebuild (and re-validate) the schema from the new definitions
            if {"columns", "database"} & kwargs.keys():
                kwargs["_datatypes"] = None  # types reported by the database no longer apply
        return self.replace(**kwargs)

    def new_key_bounds(self, min_key: Vector, max_key: Vector) -> "TableSegment":
        if self.min_key is not None:
            assert self.min_key <= min_key, (self.min_key, min_key)
            assert self.min_key < max_key

        if self.max_key is not None:
            assert min_key < self.max_key
            assert max_key <= self.max_key

        return self.replace(min_key=min_key, max_key=max_key)

    @property
    def is_bounded(self):
        return self.min_key is not None and self.max_key is not None

    def approximate_size(self):
        if not self.is_bounded:
            raise RuntimeError("Cannot approximate the size of an unbounded segment. Must have min_key and max_key.")
        diff = self.max_key - self.min_key

        numeric_diff = [d.total_seconds() if isinstance(d, timedelta) else d for d in diff]
        assert all(d > 0 for d in numeric_diff)
        return int(int_product(numeric_diff))

    @property
    def key_positions(self) -> list[int]:
        """Indexes of the key columns within a row returned by get_values() (i.e. `relevant_columns`)."""
        relevant = self.relevant_columns
        return [relevant.index(c) for c in self.key_columns]

    @property
    def key_types(self):
        return [self._schema[i] for i in self.bisection_columns]

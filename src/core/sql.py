"""All SQL the diff sends, built as plain strings from the dialect.

There are only four queries per segment (see TableSegment):

    count               SELECT count(*) FROM t WHERE <filters>
    count_and_checksum  SELECT count(*), sum(<hash of the row string>) FROM t WHERE <filters>
    query_key_range     SELECT min(k1), max(k1), ... FROM t WHERE <filters>
    get_values          SELECT <normalized columns> FROM t WHERE <filters>

plus, once per table and only when some columns have no declared datatype, a probe that returns no rows:

    describe            SELECT <column or (transform_rule)>, ... FROM t WHERE 1=0

Everything database-specific (quoting, NULL handling, concatenation, hashing, value formatting) comes from the
YAML dialect. The output is pinned byte-for-byte for every dialect by tests/golden/query_sql.json.
"""

from datetime import date, datetime
from decimal import Decimal
from uuid import UUID

from ..databases.yaml_dialect import YamlDialect
from ..types import ColType, Native_UUID
from ..utils import ArithString

NULL_MARKER = "'<null>'"
ROW_SEPARATOR = "'|'"


def table_sql(dialect: YamlDialect, path: tuple[str, ...]) -> str:
    return ".".join(map(dialect.quote, path))


def literal(dialect: YamlDialect, value) -> str:
    """A key-bound value as a SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, UUID):  # incl. ArithUUID
        return dialect.uuid_value(value)
    if isinstance(value, ArithString):
        return f"'{value}'"
    if isinstance(value, str):
        escaped = value.replace("'", "''")
        return f"'{escaped}'"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if isinstance(value, datetime):
        return dialect.timestamp_value(value)
    if isinstance(value, date):
        return literal(dialect, str(value))
    raise TypeError(f"Cannot render a SQL literal for {type(value).__name__}: {value!r}")


def normalized(dialect: YamlDialect, column_sql: str, coltype: ColType) -> str:
    """The column rendered as its canonical string (what gets compared and hashed)."""
    return dialect.normalize_value_by_type(column_sql, coltype)


def key_bound(dialect: YamlDialect, func: str, column_sql: str, coltype: ColType) -> str:
    """min()/max() of a key column, normalized. UUIDs are normalized first (min/max on native UUIDs fails in PostgreSQL)."""
    if isinstance(coltype, Native_UUID):
        return f"{func}({normalized(dialect, column_sql, coltype)})"
    return normalized(dialect, f"{func}({column_sql})", coltype)


def checksum(dialect: YamlDialect, normalized_columns: list[str]) -> str:
    """sum() of the hash of each row: the normalized columns, NULLs as '<null>', joined with '|'."""
    if len(normalized_columns) > 1:
        items = []
        for i, expr in enumerate(normalized_columns):
            if i:
                items.append(ROW_SEPARATOR)
            # On some databases (e.g. MySQL) concat('a', NULL) is NULL
            items.append(expr if expr.lower().startswith(("coalesce(", "nvl(")) else dialect.coalesce(expr, NULL_MARKER))
        row = dialect.concat(items)
    else:
        (row,) = normalized_columns  # a single (key) column: never NULL
    return f"sum({dialect.md5_as_int(row)})"


def describe(dialect: YamlDialect, path: tuple[str, ...], columns: list[str]) -> str:
    """A query returning no rows, whose result metadata gives each column's native type (Database.describe).

    `WHERE 1=0` is portable and lets the planner skip reading the table. The caller's `where` and key range
    are left out: they don't change the result types.
    """
    return select(dialect, path, columns, ["1=0"])


def select(dialect: YamlDialect, path: tuple[str, ...], columns: list[str], filters: list[str]) -> str:
    sql = f"SELECT {', '.join(columns)} FROM {table_sql(dialect, path)}"
    if filters:
        sql += " WHERE " + " AND ".join(filters)
    return sql

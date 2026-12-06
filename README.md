# diffdb-core

Compare tables across different databases without moving the data. `diffdb` pushes a
`count(*)` + checksum query for each key range down to both databases, and recursively splits only the ranges
whose checksums differ. Rows are downloaded only for the small segments that actually contain differences,
then paired by key into a per-row, per-column summary.

Built for validating database migrations (e.g. Oracle → PostgreSQL), where the two sides run on different
engines and a `FULL OUTER JOIN` isn't possible.

- **12 databases** through declarative YAML dialects: PostgreSQL, Oracle, MySQL, Snowflake, BigQuery, Redshift,
  Databricks, DuckDB, Trino, Presto, ClickHouse, Vertica.
- **Any pair**: the source and target can be different engines; each side renders values to the same text before hashing.
- **No metadata reads**: you pass the columns, their native types and optional SQL transform rules, so the
  engine sends only four read-only query shapes and never touches the catalog. (The one exception: an Oracle
  connection reads `NLS_CHARACTERSET` once when it opens, unless `hash_charset` is given.)
- **Non-unique keys** work: bisection columns need only be selective, and duplicate rows are counted.
- **Per-key summary**: changed rows with their differing columns, source-only and target-only rows, duplicate keys.
- **Telemetry**: every query, row count, checksum and duration can be captured for auditing.

diffdb-core is the third iteration of this tooling, after `simple-dv-tool` and `ibis-dv-tool`, and is built on
reladiff's algorithm. See [Background](#background-from-aggregate-fingerprints-to-checksum-bisection) for how it got
here and [How diffdb-core differs from reladiff](#how-diffdb-core-differs-from-reladiff) for what changed.

## Install

```bash
pip install "diffdb-core[postgresql,oracle]"   # pick the extras for your databases
```

Extras: `oracle`, `postgresql`, `redshift`, `mysql`, `snowflake`, `bigquery`, `databricks`, `duckdb`, `trino`,
`presto`, `clickhouse`, `vertica`. The package is imported as `diffdb`. Python ≥ 3.12.

## Quick start

```python
from diffdb import connect_to_table, diff_tables

# Every compared column with its native datatype. Source and target are paired by position,
# so both dicts list the columns in the same order (bisection columns first).
src = connect_to_table(
    "oracle://app_user:pwd@oracle-host:1521/ORCL",
    "SALES.CUSTOMER",
    bisection_columns=("CUSTOMER_ID",),
    columns={
        "CUSTOMER_ID": {"datatype": "NUMBER(10,0)"},
        "EMAIL": {"datatype": "VARCHAR2(200)"},
        "BALANCE": {"datatype": "NUMBER(12,2)"},
        "NOTES": {"datatype": "NUMBER(10,0)", "transform_rule": 'DBMS_LOB.GETLENGTH("NOTES")'},  # CLOB -> length
    },
)
tgt = connect_to_table(
    "postgresql://app_user:pwd@pg-host:5432/sales",
    "sales.customer",
    bisection_columns=("customer_id",),
    columns={
        "customer_id": {"datatype": "bigint"},
        "email": {"datatype": "varchar(200)"},
        "balance": {"datatype": "numeric(12,2)"},
        "notes": {"datatype": "integer", "transform_rule": 'LENGTH("notes")'},
    },
)

diff = diff_tables(src, tgt)
try:
    summary = diff.summarize(limit=1000)  # stop after 1000 differing keys
finally:
    diff.close()

print(summary.changed, summary.source_only, summary.target_only, summary.limit_reached)
for kd in summary.key_diffs:  # kind: changed | source_only | target_only | duplicate_key
    if kd.kind == "changed":
        for cd in kd.column_diffs:
            print(kd.key, cd.target_column, cd.source_value, "->", cd.target_value)
    else:  # source_only | target_only | duplicate_key: the unpaired rows
        print(kd.key, kd.kind, kd.source_rows, kd.target_rows)
```

Rows are paired into `changed` results by `key_columns`, which default to the bisection columns; see
[Keys and the per-key summary](#keys-and-the-per-key-summary).

You can also iterate the raw stream (`for sign, row in diff_tables(...)`, with `-` = source only and `+` = target
only), get counts with `get_stats_dict()`, and capture every query with `track_queries=True, return_queries=True`.
See [ARCHITECTURE.md](https://github.com/sarath-mec/diffdb-core/blob/main/ARCHITECTURE.md#6-python-api-reference--practical-recipes) for these recipes.

### Connections

`connect()` / `connect_to_table()` take a URI (`postgresql://user:pwd@host:5432/db`) or a dict whose `driver` is
one of the schemes above and whose other keys go to that database's Python driver:

```python
import diffdb

pg = diffdb.connect({"driver": "postgresql", "host": "pg-host", "port": 5432, "database": "sales",
                     "user": "app_user", "password": "..."})
ora = diffdb.connect({"driver": "oracle", "user": "app_user", "password": "...",
                      "dsn": "oracle-host:1521/ORCLPDB1"}, thread_count=4)
```

An existing `Database` can be passed to `connect_to_table()` instead of a URI, so one connection pool serves many tables.

## How it works

1. **Divide**: the key space of `bisection_columns` (from `min`/`max`) is split into `bisection_factor` ranges (default 32).
2. **Checksum**: for each range, both databases compute `count(*)` and the sum of a 60-bit integer taken from the MD5
   of each row, where the row is its normalized columns joined with `'|'`.
3. **Recurse**: ranges with equal counts and checksums are done. The others are split again until they hold fewer
   rows than `bisection_threshold` (default 16,384).
4. **Download & compare**: only those small ranges are downloaded and compared in memory.
5. **Summarize**: `summarize()` pairs the differing rows by `key_columns` (default: the bisection columns).

For a table bisected on `(ORDER_ID, LINE_CODE)`, with columns `ORDER_ID NUMBER(12,0)` / `bigint`,
`LINE_CODE VARCHAR2(20)` / `varchar(20)`, `UPDATED_AT TIMESTAMP(6)` / `timestamp(6)` and
`UPDATED_BY VARCHAR2(30)` / `varchar(30)`, the checksum queries look like this. Oracle (database character set
isn't AL32UTF8, so the row is converted first, to hash the same bytes as PostgreSQL; detected from
`NLS_CHARACTERSET` or forced with a `hash_charset` connection setting):

```sql
SELECT
  count(*),
  sum(to_number(substr(standard_hash(CONVERT((
        NVL(to_char("ORDER_ID", 'FM99999999999999999999999999999999999999'), '<null>')
    ||  '|'  ||  NVL("LINE_CODE", '<null>')
    ||  '|'  ||  NVL(to_char(cast("UPDATED_AT" as timestamp(6)), 'YYYY-MM-DD HH24:MI:SS.FF6'), '<null>')
    ||  '|'  ||  NVL("UPDATED_BY", '<null>')
  ), 'AL32UTF8'), 'MD5'), 18), 'xxxxxxxxxxxxxxx'))
FROM "SALES"."ORDER_LINE"
WHERE ("ORDER_ID" >= 1405) AND ("LINE_CODE" >= 'A-001')
  AND ("ORDER_ID" < 2662) AND ("LINE_CODE" < 'K-250')
```

PostgreSQL (with a `COLLATE "C"` transform rule on the string bisection column, see Limitations):

```sql
SELECT
  count(*),
  sum(('x' || substring(md5((
        coalesce("order_id"::varchar, '<null>')
    ||  '|'  ||  coalesce(("line_code" COLLATE "C"), '<null>')
    ||  '|'  ||  coalesce(to_char("updated_at"::timestamp(6), 'YYYY-mm-dd HH24:MI:SS.US'), '<null>')
    ||  '|'  ||  coalesce("updated_by", '<null>')
  )), 18))::bit(60)::bigint)
FROM "sales"."order_line"
WHERE ("order_id" >= 1405) AND (("line_code" COLLATE "C") >= 'A-001')
  AND ("order_id" < 2662) AND (("line_code" COLLATE "C") < 'K-250')
```

## Defining columns

`TableSegment` (or `connect_to_table`) takes:

| Argument | Meaning |
| :--- | :--- |
| `bisection_columns` | Columns that split the table into key ranges. Need not be unique, but should be selective and indexed: one value holding more rows than `bisection_threshold` can't be split and is downloaded whole (with a warning). Integers, decimals, timestamps, UUIDs and alphanumeric strings are supported. |
| `columns` | `{name: {"datatype": "<native type>", "transform_rule": "<sql>"}}` for every compared column, bisection columns included. `transform_rule` replaces the column (wrapped in parentheses); `datatype` is then the type of the expression's result. Both keys are optional: without `datatype`, the type the database reports is used (see below). |
| `key_columns` | Columns identifying a logical row in the summary (default: `bisection_columns`). Used only to report differences; see [Keys and the per-key summary](#keys-and-the-per-key-summary). |
| `where` | Optional SQL filter added to every query, e.g. a time window. |

All problems with `columns` (unknown or unsupported type, decimal without a scale, bisection column not listed)
are reported together in one `ValueError`.

**Types reported by the database.** A column without `datatype` takes the type the database reports for the
column or its `transform_rule`. When the segment is created, one query that returns no rows is sent per table,
`SELECT "EMAIL", (DBMS_LOB.GETLENGTH("NOTES")) FROM "SALES"."CUSTOMER" WHERE 1=0`, and the native type of each
result column is read from the driver's result metadata (`cursor.description`). The catalog is never read. The
reported type goes through the same checks as a declared one, and `segment.datatypes` shows the type used for
every column. A declared `datatype` always wins and is not probed.

```python
columns={
    "CUSTOMER_ID": {},                                                     # NUMBER(10,0), as reported
    "EMAIL": {},                                                           # VARCHAR2
    "NOTES": {"transform_rule": 'CAST(DBMS_LOB.GETLENGTH("NOTES") AS NUMBER(10,0))'},
}
```

An engine can't always name the exact type of an expression, and then the column is rejected instead of being
compared at a guessed precision. Oracle reports most computed numbers (`LENGTH`, `ROUND`, arithmetic) as a plain
`NUMBER` with no scale, so `DBMS_LOB.GETLENGTH("NOTES")` alone fails: CAST it in the rule, as above, or declare
`datatype`. A timestamp whose fractional precision isn't reported is rejected the same way. Reporting is available
for **DuckDB, Oracle and PostgreSQL**; on other databases every column still needs a `datatype`. PostgreSQL
reports unscaled `numeric` for `round()` and arithmetic in the same way, but `length()` comes back as `integer`, so it
needs no CAST. psycopg2 doesn't report a timestamp's precision, so PostgreSQL timestamps take 6, its maximum: that
never understates the precision, and the other side's lower precision still wins.

**Types.** The engine compares numbers, strings, timestamps/dates and booleans (hashed as `1`/`0`); `NULL` is
`'<null>'` on every side. LOB and binary types (`CLOB`, `BLOB`, `RAW`, `bytea`, …) are rejected on purpose: reduce
them with a `transform_rule` (e.g. a length). When the two sides declare different precisions, both are compared
at the lower one. A decimal must declare its scale: a plain Oracle `NUMBER` / `NUMBER(*)` or PostgreSQL `numeric`
(or any dialect's decimal type without arguments) is rejected, because the number of fractional digits to compare
is unknown. Declare it on both sides, e.g. `NUMBER(12,2)` / `numeric(12,2)`, or `NUMBER(*,0)` / `numeric(38,0)` for
whole numbers.

## Keys and the per-key summary

The diff itself works on whole rows: a range whose checksums differ is downloaded, and every row that isn't
present on the other side, value for value, comes out as `('-', row)` (source only) or `('+', row)` (target only).
`key_columns` decide how `summarize()` and `get_stats_dict()` turn those rows into results. They are never sent to
the database and don't change which rows are compared.

- **Bisection columns vs key columns**: `bisection_columns` split the table into ranges (they should be indexed);
  `key_columns` say which rows are "the same row" (usually the primary key). The default is the bisection columns.
- **Positions, not names**: the two sides are paired by column position, so the key columns must sit at the same
  positions in both `columns` dicts; `diff_tables` checks this before running any query.
- **Not unique**: keys may repeat. Nothing in the database is checked.
- **Include every bisection column** in the key when you can. Both versions of a key then land in the same range, so
  pairing stays exact even when `summarize(limit=N)` stops the run early.

### How rows become `key_diffs`

All differing rows are grouped by key. Rows that appear identically on both sides cancel out first, so only the
leftover rows of a key decide its `kind`:

| Leftover rows for a key | `kind` | What the `KeyDiff` holds | Counted in |
| :--- | :--- | :--- | :--- |
| 1 source, 1 target | `changed` | `column_diffs`: the differing columns, with both sides' names and values | `changed` (1) |
| source only (1 or more) | `source_only` | `source_rows` | `source_only` (one per row) |
| target only (1 or more) | `target_only` | `target_rows` | `target_only` (one per row) |
| both sides, not exactly 1 and 1 (e.g. 2 source, 1 target) | `duplicate_key` | `source_rows` and `target_rows`, unpaired, no `column_diffs` | `source_only` and `target_only` (one per row) |

`summary.duplicate_keys` is `True` when any key had more than one leftover row on a side. Rows hold the values as
downloaded (normalized strings), in `columns` order with the bisection columns first.

For example, with `key_columns=("ORDER_ID", "LINE_NO")` these differing rows:

```text
-  (1, 1, QTY 5)    +  (1, 1, QTY 6)                       one row each side
-  (2, 1, QTY 3)                                           source only
                    +  (3, 1, QTY 9)                       target only
-  (4, 1, QTY 2)    +  (4, 1, QTY 8)                       key 4 is duplicated in the source:
-  (4, 1, QTY 7)                                           2 source rows, 1 target row
```

summarize to (`summary.as_dict()["key_diffs"]`, abridged):

```text
key ["1","1"]  changed        column_diffs [QTY/qty: "5" -> "6"]
key ["2","1"]  source_only    source_rows [["2","1","3"]]
key ["3","1"]  target_only    target_rows [["3","1","9"]]
key ["4","1"]  duplicate_key  source_rows [["4","1","2"], ["4","1","7"]]   target_rows [["4","1","8"]]

counts: changed 1, source_only 3, target_only 2; duplicate_keys: true
```

Duplicates often look like ordinary differences, because matching copies cancel:

| Source rows for a key | Target rows | Reported as |
| :--- | :--- | :--- |
| `A`, `A` | `A`, `A` | nothing (identical) |
| `A`, `A` | `A` | `source_only` with one row `A` (the extra copy); `duplicate_keys` stays `False` |
| `A`, `B` | `A`, `C` | `changed`, `B` → `C` (the `A` copies cancel) |
| `B`, `C` | `D` | `duplicate_key`: no way to tell which source row became `D` |

Use a key that is unique in your data when you need every difference to be a `changed` row. Use `duplicate_key`
entries and `duplicate_keys` as the signal to look at the rows yourself.

## Known limitations

- **String collation**: Oracle sorts strings by bytes, PostgreSQL by its collation by default, so the same key
  range selects different rows. Add `COLLATE "C"` as the PostgreSQL `transform_rule` of string bisection columns.
  That bypasses the default index (create one with `COLLATE "C"`), so prefer numeric bisection columns.
- **Alphanumeric keys**: string bisection keys may only contain `space - . 0-9 A-Z _ a-z`
  (`diffdb/geometry/arithmetic.py`). Bisect on another column when keys contain other characters.
- **Oracle 4000-byte limit**: the row string must fit in a `VARCHAR2` (`ORA-01489` otherwise). Compare very wide
  text columns through a transform rule such as `LENGTH(col)`.
- **Live data**: rows changing during a run show up as differences. Restrict `where` to a stable window.
- **Character sets**: values both drivers decode to the same Unicode text compare equal at row level, but a
  checksum mismatch still costs a download of that segment.

## Background: from aggregate fingerprints to checksum bisection

diffdb-core is the third iteration of my migration data-validation tooling. The first two are archived and kept
for reference.

### 1. simple-dv-tool: hand-written aggregate SQL

[simple-dv-tool](https://github.com/sarath-mec/simple-dv-tool) validated Hive / MySQL → BigQuery migrations from a
notebook. It split the source into N batches by ranking on a split key, sent each batch's source key range to
BigQuery as a temp table, and compared **aggregate fingerprints** per batch: `COUNT(1)`, and per column
`COUNT(DISTINCT c)`, null count, `MIN(c)` and `MAX(c)`. The results were compared in DuckDB, and a BigQuery UDF
decided what counted as a match (rounding, timezone shifts, NULL-like strings).

- Every query was an f-string, with engine-specific code (Hive `DESCRIBE` parsing, MySQL collation, BigQuery scripting).
- The target could only be BigQuery, and each table was configured by hand.

### 2. ibis-dv-tool: the same idea on Ibis, database-wide

[ibis-dv-tool](https://github.com/sarath-mec/ibis-dv-tool) kept the fingerprint idea but wrote every query as an
[Ibis](https://ibis-project.org/) expression, compiled to each backend's SQL, so any Ibis-supported pair worked. It
added a database-wide mapping phase (a metadata view in each database, fuzzy table/column matching, a reviewable
YAML config per table) and a **detailed** mode that pulled small tables into pandas and diffed them cell by cell on
the primary key.

Both tools hit the same limits:

- **Fingerprints miss changes.** `COUNT(DISTINCT)`, `MIN` and `MAX` stay the same when a value changes in the
  middle of a range, or when two rows swap values. They show *which batch and column* look wrong, never *which rows*.
- **Row-level comparison doesn't scale.** Detailed mode had to pull the whole table (or batch) into pandas.
- **Batches are fixed up front.** Narrowing a mismatch inside a large batch was manual drill-down SQL.
- **Matching rules ran after the fact.** Values were compared in whatever text each engine returned, then a UDF or
  pandas dtype alignment tried to make them agree.

### 3. reladiff: what checksum bisection fixed

[reladiff](https://github.com/erezsh/reladiff) (a maintained fork of data-diff) solves those problems with
**recursive checksum bisection**, which is the algorithm diffdb-core uses:

| | simple-dv-tool / ibis-dv-tool | reladiff (and diffdb-core) |
| :--- | :--- | :--- |
| What is compared | `COUNT`, `COUNT(DISTINCT)`, `MIN`, `MAX` per column | `count(*)` + sum of an MD5 of **every value of every row** |
| Detects | changes that move a count, min or max | any changed, missing or extra row |
| Result | batch + column that differ, plus drill-down SQL | the exact differing rows |
| Narrowing down | fixed batches; manual drill-down | ranges that differ are split again, automatically, until small |
| Rows moved | none (summary) or the whole table (detailed) | only the rows of small, mismatching ranges |
| Cross-engine values | compared as returned, then matched by tolerance rules | normalized to the same text **in SQL** before hashing, with precision lowered to the common minimum |

What reladiff doesn't do, and the earlier tools did: database-wide table and column mapping, fuzzy name matching
and tolerance rules. diffdb-core doesn't do those either; it expects the caller to supply the pairing (see below).

## How diffdb-core differs from reladiff

diffdb-core adapts reladiff's bisection engine (`HashDiffer`, segments, key-space geometry, threaded yielder; see
[License](#license)) and changes how tables are described, how dialects are defined and how results are reported.

| | reladiff | diffdb-core |
| :--- | :--- | :--- |
| Column definitions | column **names** (`key_columns`, `extra_columns`); types read from the database | `columns={name: {"datatype", "transform_rule"}}` per side; a type left out is taken from the result metadata of a zero-row query, never the catalog |
| Metadata queries | reads `information_schema` and samples rows to refine types | none (except Oracle `NLS_CHARACTERSET`, once per connection, and one `WHERE 1=0` probe per table for columns without a `datatype`) |
| Compare an SQL expression | not supported (create a view) | `transform_rule` on any column, bisection columns included |
| LOB / binary / unknown types | compared anyway, with a "may result in false positives" warning | rejected up front; reduce them with a `transform_rule` |
| Dialects | Python classes and mixins from [sqeleton](https://github.com/erezsh/sqeleton), SQL built by its query builder | one validated YAML file per database; SQL built as plain strings in `core/sql.py` |
| Result | `+`/`-` row stream; `get_stats_dict()` counts | the same stream, plus `summarize()`: per-key, per-column results |
| Duplicate keys in stats | a key with two differing rows on the same side fails an `assert` | reported as `duplicate_key`, with `duplicate_keys=True` |
| Limit | `--limit` on rows (CLI; can't be combined with `--stats`) | `summarize(limit=N)` on distinct differing keys, cancels outstanding queries |
| Algorithms | `hashdiff` (cross-database) and `joindiff` (same database) | `hashdiff` only |
| Interface | CLI, TOML run config, Python API | Python API only |
| Incremental runs | `update_column` with `min_update` / `max_update` | a `where` filter |

### `transform_rule`: comparing expressions, not just columns

In reladiff a compared column is a name that must exist in the table's schema. To compare `TRIM(name)`, a CLOB's
length, or a string key under binary collation, you have to create a view on each side first.

In diffdb-core each column entry can carry a `transform_rule`, an SQL expression used instead of the column, and a
`datatype` that describes the expression's result:

```python
"NOTES": {"datatype": "NUMBER(10,0)", "transform_rule": 'DBMS_LOB.GETLENGTH("NOTES")'},   # Oracle CLOB
"notes": {"datatype": "integer",      "transform_rule": 'LENGTH("notes")'},              # PostgreSQL text
"line_code": {"datatype": "varchar(20)", "transform_rule": '"line_code" COLLATE "C"'},  # byte-order bisection
```

- The rule is wrapped in parentheses and used **everywhere** the column appears: in the checksum, the key-range
  `MIN`/`MAX`, the downloaded rows, and the key-range `WHERE` clauses when it's a bisection column (see the
  PostgreSQL query in [How it works](#how-it-works)).
- Each side has its own rule, so the two sides can use different SQL to reach the same value.
- The `datatype` (declared, or reported by the database for the rule) drives normalization and precision
  reconciliation, so the result is hashed as the expression's type, not the column's original type.
- This is how unsupported types are handled: LOB and binary columns are rejected unless a rule reduces them to a
  number, string or timestamp. reladiff instead hashes them with a warning, which can report false differences.

This is the same idea as ibis-dv-tool's editable `src_matched_cols` (where a source "column" could be a cast), now
applied inside the hash, on both sides, with a declared type.

### YAML dialect declarations

reladiff gets its dialects from sqeleton: each database is a Python class composed from mixins
(`oracle.Dialect, oracle.Mixin_MD5, oracle.Mixin_NormalizeValue, …`), with type parsing and value normalization
spread across Python methods. Checking that two engines render a timestamp identically means reading code in
several classes.

diffdb-core declares each dialect in one YAML file (`src/databases/dialects/<db>.yaml`):

- `extends:` another dialect (usually `_base.yaml`, which holds portable ANSI defaults and documents every key).
- `syntax:` fragments (quoting, concatenation, `md5_as_int`, …), `type_classes` / `type_regexps` (native type name
  → diffdb type, e.g. `NUMBER` → `Decimal`), and `normalization:` templates (how each type becomes text before
  hashing).
- **Validated when it loads**: unknown keys, unknown type classes and unknown template placeholders raise
  `DialectConfigError`, rather than producing wrong SQL at run time.
- Engine-specific behaviour lives in YAML, not in `if name == ...` branches. The only Python per database is a small
  driver class (import and connection).
- Every dialect's generated SQL is pinned by golden snapshots (`tests/golden/`), so a YAML change that alters a
  query shows up as a test diff.

Columns are also declared, not discovered: you pass the native `datatype` of each column (or leave it out and the
database reports the type of the column or expression, see [Defining columns](#defining-columns)), and the
dialect's `type_classes` turn it into a diffdb type. That replaces reladiff's `information_schema` query and row
sampling.

(This YAML is a dialect definition. It is different from reladiff's TOML file, which describes runs, and from
ibis-dv-tool's YAML, which described the table mapping. diffdb-core has no run-config file.)

### Summarization

reladiff's result is a stream of `('-', row)` and `('+', row)`. `get_stats_dict()` groups that stream by key and
returns counts: `rows_A`, `rows_B`, `exclusive_A`, `exclusive_B`, `updated`, `unchanged`, `total`. It doesn't say
*which* columns of an updated row changed, and it assumes each key has at most one differing row per side.

diffdb-core keeps that stream and `get_stats_dict()`, and adds `summarize(limit=N)`, which returns a `DiffSummary`:

| | reladiff `get_stats_dict()` | diffdb-core `summarize()` |
| :--- | :--- | :--- |
| Granularity | counts only | one `KeyDiff` per differing key |
| Changed rows | counted as `updated` | `changed`, with a `ColumnDiff` per differing column: source and target column names and values |
| Missing / extra rows | `exclusive_A` / `exclusive_B` counts | `source_only` / `target_only`, with the rows |
| Pairing key | the table's key columns | `key_columns`, separate from the bisection columns, need not be unique |
| Duplicate keys | `AssertionError` when one side has two differing rows for a key | `duplicate_key` entries with all unpaired rows, and `duplicate_keys=True` |
| Early stop | none for stats | `limit` = number of distinct differing keys; queries are cancelled and `limit_reached=True` |
| Rows covered | `rows_A` / `rows_B` | `source_scanned` / `target_scanned`, plus `raw_rows` read from the stream |
| Export | dict | `as_dict()`, JSON-ready |

See [Keys and the per-key summary](#keys-and-the-per-key-summary) for how rows are paired. This brings back the
cell-level report of ibis-dv-tool's detailed mode (key, column, source value, target value) without pulling whole
tables into memory: only the rows of mismatching segments are ever downloaded.

## Adding a database

1. A YAML dialect in `src/databases/dialects/<db>.yaml` that `extends: _base.yaml` and declares its SQL
   fragments, type mapping and normalization templates. `_base.yaml` documents every key; unknown keys, type
   classes and template placeholders are rejected when the dialect loads.
2. A small driver class in `src/databases/<db>.py` (driver import and connection creation), registered in
   `DATABASE_BY_SCHEME` (`src/databases/_connect.py`). Optionally a `_native_type()` hook that names the type of
   a `cursor.description` entry, so `datatype` can be left out on that database.

The new dialect must render every value byte-identically to its counterpart. See
[ARCHITECTURE.md](https://github.com/sarath-mec/diffdb-core/blob/main/ARCHITECTURE.md#4-declarative-yaml-dialect-framework).

## Development

```bash
uv sync                      # installs the package with pytest, ruff and duckdb
uv run pytest                # no external database needed
uv run ruff check .
```

The tests include unit tests, a DuckDB end-to-end diff with planted differences, and golden snapshots of the SQL
every dialect generates (`tests/golden/`). After an intended dialect or SQL change, regenerate and review them:

```bash
DIFFDB_UPDATE_GOLDEN=1 uv run python -m unittest tests.test_dialects tests.test_query_snapshot
```

## License

MIT. `diffdb` adapts code from [reladiff](https://github.com/erezsh/reladiff) and
[sqeleton](https://github.com/erezsh/sqeleton) (both MIT, by Erez Shinan); see [LICENSE.md](https://github.com/sarath-mec/diffdb-core/blob/main/LICENSE.md).

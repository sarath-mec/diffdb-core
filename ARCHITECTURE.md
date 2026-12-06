# DiffDB Technical Architecture, Code Flow & User Guide

`diffdb` is a lean, cross-database table comparison engine. It combines:
1. **Distributed Hash Bisection**: recursive, divide-and-conquer hash-based verification across heterogeneous databases.
2. **Plain-string SQL generation** (`diffdb/core/sql.py`): the four read-only queries the diff needs (count, checksum, key range, row download), rendered per database by **declarative YAML dialects**.

The core takes the table definition from its caller (which columns, their native datatypes and transform rules) and reads no catalog metadata. A datatype the caller leaves out is taken from the driver's result metadata for a query returning no rows. It adds thread-pooled query pushdown, query/checksum telemetry and a per-key summary of the differences (`DiffResultWrapper.summarize()`).

---

## Table of Contents

- [1. Architectural Overview](#1-architectural-overview)
- [2. End-to-End FLOW Documentation](#2-end-to-end-flow-documentation)
  - [2.1 Architectural Flow Diagram](#21-architectural-flow-diagram)
  - [2.2 Detailed Execution Sequence](#22-detailed-execution-sequence)
  - [2.3 Recursive Bisection & Checksum Decision Tree](#23-recursive-bisection--checksum-decision-tree)
  - [2.4 Step-by-Step Code Flow Walkthrough](#24-step-by-step-code-flow-walkthrough)
- [3. Core Diffing Principles & Algorithm Deep-Dive](#3-core-diffing-principles--algorithm-deep-dive)
  - [3.1 The Divide-and-Conquer HashDiff Strategy](#31-the-divide-and-conquer-hashdiff-strategy)
  - [3.2 Checksum Construction & SQL Pushdown](#32-checksum-construction--sql-pushdown)
  - [3.3 Mutual Precision Harmonization](#33-mutual-precision-harmonization)
  - [3.4 In-Memory Discrepancy Isolation](#34-in-memory-discrepancy-isolation)
- [4. Declarative YAML Dialect Framework](#4-declarative-yaml-dialect-framework)
  - [4.1 Why Declarative YAML Dialects?](#41-why-declarative-yaml-dialects)
  - [4.2 Dialect Structure & Hierarchy](#42-dialect-structure--hierarchy)
  - [4.3 Concrete Examples (Oracle & PostgreSQL)](#43-concrete-examples-oracle--postgresql)
- [5. SQL Generation & Database Interface](#5-sql-generation--database-interface)
  - [5.1 Database Connections (`diffdb.connect`)](#51-database-connections-diffdbconnect)
  - [5.2 The Four Queries (`diffdb/core/sql.py`)](#52-the-four-queries-diffdbcoresqlpy)
- [6. Python API Reference & Practical Recipes](#6-python-api-reference--practical-recipes)
  - [6.1 Basic Two-Table Diff with Streaming Output](#61-basic-two-table-diff-with-streaming-output)
  - [6.2 Capturing Execution Statistics](#62-capturing-execution-statistics)
  - [6.3 Auditing Queries and Checksums with QueryTracker](#63-auditing-queries-and-checksums-with-querytracker)
  - [6.4 Column Definitions & Transform Rules](#64-column-definitions--transform-rules)
  - [6.5 Per-Key Summary (`key_columns`, `summarize()`)](#65-per-key-summary-key_columns-summarize)
- [7. Production Performance Tuning & Best Practices](#7-production-performance-tuning--best-practices)

---

## 1. Architectural Overview

Traditional data validation attempts to compare tables either by exporting both datasets to CSV/dumps and running file diffs, or by executing heavy `FULL OUTER JOIN` operations. These approaches degrade rapidly when tables reach tens of millions or billions of rows:
- **Network Saturation**: Transferring terabytes of data over WAN/VPN links saturates bandwidth and incurs significant egress fees.
- **Cross-Engine Impossibility**: Native database joins cannot directly bridge separate database engines (e.g., an on-premise Oracle database and a managed cloud PostgreSQL instance).
- **Driver Overhead**: Python/JDBC row serialization bottlenecks CPU when parsing millions of scalar objects.

`diffdb` solves this by treating the databases themselves as distributed compute nodes. It calculates cryptographic summary fingerprints (**checksums**) of segmented row spaces directly in the source and target databases. Only mismatched row slices are recursively bisected, and actual rows are transferred only when a discrepancy is pinpointed to a small bucket.

```text
┌────────────────────────────────────────────────────────────────────────┐
│                               diffdb Python API                        │
│      (the caller passes bisection_columns, columns, key_columns)       │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                     ┌───────────────▼───────────────┐
                     │           HashDiffer          │
                     │  (diffdb/core/hash_differ.py) │
                     └───────────────┬───────────────┘
                                     │
          ┌──────────────────────────┴──────────────────────────┐
          │                                                     │
┌─────────▼───────────────┐                           ┌─────────▼───────────────┐
│   Source TableSegment   │                           │   Target TableSegment   │
│ (Oracle / MySQL / etc.) │                           │ (PostgreSQL / Snowflake)│
└─────────┬───────────────┘                           └─────────┬───────────────┘
          │                                                     │
          │  Declarative YAML Dialect                           │  Declarative YAML Dialect
          │  SQL Pushdown (core/sql.py)                         │  SQL Pushdown (core/sql.py)
          ▼                                                     ▼
┌─────────────────────────┐                           ┌─────────────────────────┐
│ Source DB Engine (Node) │                           │ Target DB Engine (Node) │
│ - count(*)              │                           │ - count(*)              │
│ - sum(hash_int(cols))   │                           │ - sum(hash_int(cols))   │
└─────────────────────────┘                           └─────────────────────────┘
```

---

## 2. End-to-End FLOW Documentation

This section provides the complete architectural and operational flow of `diffdb`, detailing how data structures move from initial invocation to final result streaming.

### 2.1 Architectural Flow Diagram

The following diagram illustrates the relationship between `diffdb` subsystems during a diff run:

```mermaid
flowchart TD
    subgraph ClientLayer["1. Client & Entrypoint Layer"]
        PYAPI["Python API (connect_to_table / diff_tables)"]
    end

    subgraph CoreDiff["2. Diff Orchestration Core"]
        Init["connect_to_table() & diff_tables()"]
        HD["HashDiffer (diffdb/core/hash_differ.py)"]
        Tree["InfoTree (diffdb/telemetry/info_tree.py)"]
        Tracker["QueryTracker (diffdb/telemetry/query_tracker.py)"]
    end

    subgraph DataAbstraction["3. Data & Spatial Abstraction"]
        TS1["TableSegment 1 (Source)"]
        TS2["TableSegment 2 (Target)"]
        Vec["Vector Boundary (diffdb/geometry/vector.py)"]
        BisectMesh["Mesh & Checkpoints (diffdb/geometry/bisection.py)"]
    end

    subgraph DialectEngine["4. Query Engine & YAML Dialects"]
        SQL["SQL generation (diffdb/core/sql.py)"]
        YD["YamlDialect (diffdb/databases/yaml_dialect.py)"]
        YAML1["oracle.yaml / mysql.yaml"]
        YAML2["postgresql.yaml / snowflake.yaml"]
    end

    subgraph ConcurrencySubsystem["5. Concurrency & Execution Engine"]
        Yielder["ThreadedYielder (diffdb/concurrency/stream.py)"]
        Pool["PriorityWorkerPool (diffdb/concurrency/pool.py)"]
        DB1["Database 1 (Connection Pool)"]
        DB2["Database 2 (Connection Pool)"]
    end

    subgraph MemoryVerification["6. In-Memory Discrepancy Verification"]
        Fetch["get_values() (Targeted Segment Download)"]
        Compare["compare_row_sets() (Counter / Set Diff)"]
        DiffWrap["DiffResultWrapper (diffdb/core/differ.py): lazy stream & stats"]
        Summary["summarize() -> DiffSummary (diffdb/core/summary.py)"]
    end

    PYAPI --> Init
    Init --> HD
    HD --> Tree
    HD --> Tracker
    HD --> TS1
    HD --> TS2
    TS1 --> Vec
    TS2 --> Vec
    HD --> BisectMesh
    TS1 --> SQL
    TS2 --> SQL
    SQL --> YD
    YD --> YAML1
    YD --> YAML2
    HD --> Yielder
    Yielder --> Pool
    Pool --> DB1
    Pool --> DB2
    Pool --> Fetch
    Fetch --> Compare
    Compare --> DiffWrap
    DiffWrap --> Summary
```

---

### 2.2 Detailed Execution Sequence

Below is the sequence diagram illustrating every query and processing stage during a cross-database comparison:

```mermaid
sequenceDiagram
    autonumber
    actor User as Caller
    participant Core as HashDiffer
    participant Stream as ThreadedYielder
    participant Seg1 as TableSegment (Source)
    participant Seg2 as TableSegment (Target)
    participant DB1 as DB 1 (e.g., Oracle)
    participant DB2 as DB 2 (e.g., PostgreSQL)

    User->>Core: diff_tables(table1, table2, bisection_factor=32, threshold=16384)
    activate Core

    Core->>Core: Initialize InfoTree, QueryTracker, and ThreadedYielder

    Note over Seg1,Seg2: Column types come from each TableSegment's `columns` (no catalog queries)

    Core->>Core: _validate_and_adjust_columns() (harmonize timestamps, numbers)

    par Discover Global Key Bounds
        Core->>Seg1: query_key_range()
        Seg1->>DB1: SELECT min(key), max(key) FROM table1
        DB1-->>Seg1: min_key1, max_key1
    and
        Core->>Seg2: query_key_range()
        Seg2->>DB2: SELECT min(key), max(key) FROM table2
        DB2-->>Seg2: min_key2, max_key2
    end

    Core->>Core: Parse keys into Vectors & construct initial bounded segments
    Core->>Stream: submit(_bisect_and_diff_segments, root_seg1, root_seg2)

    loop Recursive Bisection Task
        Stream->>Core: _diff_segments(seg1, seg2)
        par Compute Checksum & Row Count
            Core->>Seg1: count_and_checksum()
            Seg1->>DB1: SELECT COUNT(*), SUM(hash_int(cols)) WHERE key >= a AND key < b
            DB1-->>Seg1: (count1, checksum1)
        and
            Core->>Seg2: count_and_checksum()
            Seg2->>DB2: SELECT COUNT(*), SUM(hash_int(cols)) WHERE key >= a AND key < b
            DB2-->>Seg2: (count2, checksum2)
        end

        Core->>Core: Compare (count1, checksum1) vs (count2, checksum2)

        alt Checksums and counts match
            Core-->>Stream: Segment identical! Discard segment (no rows downloaded)
        else Mismatch detected AND max_rows >= threshold
            Core->>Core: choose_checkpoints(bisection_factor - 1)
            Core->>Core: Partition into 32 sub-segment pairs
            Core->>Stream: submit(_diff_segments) for each sub-segment (higher priority)
        else Mismatch detected AND max_rows < threshold
            par Download Small Segment Rows
                Core->>Seg1: get_values()
                Seg1->>DB1: SELECT cols FROM table1 WHERE key >= a AND key < b
                DB1-->>Seg1: rows1
            and
                Core->>Seg2: get_values()
                Seg2->>DB2: SELECT cols FROM table2 WHERE key >= a AND key < b
                DB2-->>Seg2: rows2
            end
            Core->>Core: compare_row_sets(rows1, rows2)
            Core-->>Stream: Yield ('+', row) and ('-', row)
        end
    end

    Stream-->>User: Stream diff tuples lazily via DiffResultWrapper
    User->>Core: summarize(limit) pairs '-'/'+' rows by key_columns into a DiffSummary
    deactivate Core
```

---

### 2.3 Recursive Bisection & Checksum Decision Tree

This state diagram models the decision logic executed for each segment pair in the bisection hierarchy:

```mermaid
flowchart TD
    Start(["Segment Pair: (table1, table2)"]) --> RunPushdown["Execute count_and_checksum() in parallel<br/>on DB1 and DB2"]

    RunPushdown --> EvaluateEmptyCounts{"count1 == 0 AND<br/>count2 == 0?"}

    EvaluateEmptyCounts -- Yes --> GapPrune["Key Gap Detected!<br/>Segment empty on both sides.<br/>Mark is_diff = False & STOP"]

    EvaluateEmptyCounts -- No --> EvaluateMatch{"count1 == count2<br/>AND<br/>checksum1 == checksum2?"}

    EvaluateMatch -- Yes --> CleanPrune["Identical Segment!<br/>All rows match perfectly.<br/>Mark is_diff = False & STOP"]

    EvaluateMatch -- No --> MismatchDetected["Discrepancy Confirmed!<br/>Mark is_diff = True"]

    MismatchDetected --> CheckThreshold{"max_rows < bisection_threshold<br/>OR<br/>key_space < bisection_factor * 2?"}

    CheckThreshold -- "No (Large Segment)" --> BisectBranch["Compute checkpoints via choose_checkpoints()<br/>Split into bisection_factor sub-segments<br/>Submit sub-segments to PriorityWorkerPool"]
    BisectBranch --> RecurseNode(["Recursive call for each child pair"])

    CheckThreshold -- "Yes (Threshold Reached)" --> LocalFetch["Fallback to Local Comparison<br/>Execute get_values() on DB1 and DB2<br/>(warns if an unsplittable range holds more rows than the threshold)"]
    LocalFetch --> MemoryDiff["Run compare_row_sets()<br/>using collections.Counter / set arithmetic"]
    MemoryDiff --> StreamOut["Yield ('-', row) [Exclusive A] and<br/>('+', row) [Exclusive B] into ThreadedYielder queue"]
```

The root key range (and any extra range between the two tables' key ranges) has no known row count, and
because bisection columns need not be unique, the number of key values says nothing about it. When such a
range is small enough to be downloaded or can't be split, it goes through `count_and_checksum()` first, so an
equal range is never downloaded.

---

### 2.4 Step-by-Step Code Flow Walkthrough

#### Step 1: Initialization & Connection Setup
- The process begins via `diffdb.connect_to_table()` or `diffdb.diff_tables()`.
- `diffdb.databases.connect()` parses the database connection URI or dictionary, determines the database dialect, and instantiates the appropriate [`Database`](src/databases/base.py) subclass.
- The dialect loads its YAML configuration from `diffdb/databases/dialects/<name>.yaml`, inheriting syntax and type rules from `_base.yaml`.
- A [`TableSegment`](src/core/segment.py) instance is created from the database connection, table path tuple, `bisection_columns` (need not be unique) and the caller's `columns` dict (`{name: {"datatype": ..., "transform_rule": ...}}`). It validates the definitions and turns each native datatype (e.g. `NUMBER(12,2)`) into a diffdb type via the dialect's `type_classes`. The core never reads the database catalog.
- Columns without a `datatype` are resolved here too: one `SELECT <column or (rule)>, … FROM t WHERE 1=0` per table (`sql.describe`), whose result metadata `Database.describe()` maps to native type names through the driver's `_native_type()` hook (DuckDB, Oracle and PostgreSQL so far; PostgreSQL works from psycopg2's built-in type OIDs and names timestamps without a precision, i.e. 6, its maximum, because psycopg2 doesn't report it). Each reported name then takes the same path as a declared one (`parse_type`, unsupported-type and missing-scale checks), so an engine that can't name the exact type (Oracle's plain `NUMBER` for computed numbers, a timestamp without its precision) makes the segment fail rather than compare at a guessed precision. `TableSegment.datatypes` holds the name used for every column; bisection children and `new()` calls that keep `columns` and `database` reuse it without probing again.

#### Step 2: Pre-flight Column Checks
- [`HashDiffer._validate_and_adjust_columns()`](src/core/hash_differ.py) pairs source and target columns by position (both `columns` dicts must be in the same order) and checks their types are compatible.
- It normalizes column types to their mutual lowest common precision. For example, if Oracle specifies `TIMESTAMP(9)` and PostgreSQL specifies `TIMESTAMP(6)`, both schemas are adjusted to precision 6 so that checksum hashes do not diverge due to nanosecond truncation.
- A number without a declared scale (Oracle `NUMBER`, PostgreSQL `numeric`) never gets here: `TableSegment` rejects it when it is built, so the scale is always declared (`NUMBER(12,2)` / `numeric(12,2)`, or `NUMBER(*,0)` for whole numbers).
- The adjustments are made on copies of the two segments, so segments the caller reuses for another diff are unaffected.

#### Step 3: Key Bounding & Spatial Division
- [`HashDiffer._bisect_and_diff_tables()`](src/core/hash_differ.py) validates that bisection columns can serve as keys (`IKey`: integers, decimals, timestamps, UUIDs and strings; string keys are split alphanumerically, see the README's known limitations).
- It concurrently dispatches `TableSegment.query_key_range()`, generating SQL:
  ```sql
  SELECT min(id), max(id) FROM table_name WHERE ...
  ```
- The results are converted into multi-dimensional [`Vector`](src/geometry/vector.py) instances (`min_key` and `max_key`). The upper bound is exclusive, so 1 is added to the maximum; timestamp keys are widened to whole days.
- If source and target key boundaries differ (e.g. Source has keys 1..1,000,000 while Target has keys 1..1,200,000), `create_mesh_from_points()` creates a spatial box mesh to handle non-overlapping asymmetric key spaces.

#### Step 4: Recursive Bisection & Checksum Query Pushdown
- The table segment is submitted to [`ThreadedYielder`](src/concurrency/stream.py), which coordinates background task submission via a [`PriorityWorkerPool`](src/concurrency/pool.py).
- For each segment, [`TableSegment.count_and_checksum()`](src/core/segment.py) builds (via [`core/sql.py`](src/core/sql.py)) a `SELECT` with:
  - `Count()`: counts matching rows.
  - `Checksum(...)`: concatenates normalized column values, passes them through a cryptographic hash function, truncates the hash to an integer, and calculates `sum(...)`.
- The SQL is built from the YAML dialect rules as a plain string and executed on both database engines.
- Telemetry details (SQL text, row counts, checksum values, execution durations) are safely captured by [`QueryTracker`](src/telemetry/query_tracker.py).

#### Step 5: Discrepancy Isolation & Bisection Threshold Cutoff
- [`HashDiffer._diff_segments()`](src/core/hash_differ.py) compares the results:
  - If `checksum1 == checksum2` and `count1 == count2`, the entire segment is certified identical. The bisection branch terminates immediately, transferring **zero rows**.
  - If `count1 == 0` and `count2 == 0`, a key gap is noted and the branch terminates.
  - If a mismatch is detected, the segment must be investigated:
    - If `max_rows >= bisection_threshold` (default: 16,384 rows), the segment is divided into `bisection_factor` (default: 32) sub-segments via `TableSegment.choose_checkpoints()`. Each sub-segment is enqueued back into `ThreadedYielder` with higher task priority.
    - If `max_rows < bisection_threshold`, or the key range can't be split any further (fewer than `2 * bisection_factor` key values, e.g. a non-unique bisection column), the recursion terminates and triggers **Step 6**. An unsplittable range holding more rows than the threshold is still downloaded whole, with a warning.

#### Step 6: Targeted Row Download & In-Memory Verification
- Once the segment size falls below the threshold, `TableSegment.get_values()` downloads the raw rows bounded by `min_key <= key < max_key`.
- In memory, [`compare_row_sets()`](src/core/hash_differ.py) identifies the exact row-level differences:
  - With `duplicate_rows_support=True` (the default, needed because keys may repeat), it uses `collections.Counter` subtraction, so a row present twice on one side and once on the other is reported.
  - With `duplicate_rows_support=False`, it uses faster Python `set` differences (`set_a - set_b`, `set_b - set_a`), which hide identical duplicate rows.
  - Differences are formatted as `('-', row_tuple)` for source-exclusive rows and `('+', row_tuple)` for target-exclusive rows.
- Unless `skip_sort_results=True`, differences are lexicographically sorted by key.

#### Step 7: Telemetry & Result Streaming
- Results are yielded into a thread-safe queue in `ThreadedYielder` and exposed to the user through [`DiffResultWrapper`](src/core/differ.py).
- `DiffResultWrapper` allows lazy iteration, context management (`with diff_tables(...) as diff:`), per-key results via `summarize()` and metrics via `get_stats_dict()`.
- `summarize(limit)` pairs the streamed rows by `key_columns` into changed / source-only / target-only / duplicate-key results (see [6.5](#65-per-key-summary-key_columns-summarize)). With a limit, it stops the diff after that many differing keys.
- Thread pools are safely cleaned up upon exit or explicit call to `close()`.

---

## 3. Core Diffing Principles & Algorithm Deep-Dive

### 3.1 The Divide-and-Conquer HashDiff Strategy

To compare a table of $N$ rows where only a few rows differ:
- **Full Row Download**: Time complexity $O(N)$ with network transfer of $O(N \times \text{row size})$.
- **diffdb Hash Bisection**:
  - If zero differences: one key-range (`min`/`max`) query plus `bisection_factor` checksum queries per database (the root range is split before it is checksummed; a key space smaller than `bisection_threshold` gets a single checksum instead). Network transfer is $O(B)$ small result rows, and no table rows are downloaded.
  - If $D$ differences exist: The algorithm descends $\log_{B}(N)$ levels, where $B$ is the `bisection_factor`. Only the branches containing differences are expanded. Total network transfer is restricted to $O(D \times \text{threshold})$.

```text
Table (1,000,000 rows)
│
├── Seg 01 (keys 000k..031k): Checksums MATCH   ──> [PRUNED - 0 rows transferred]
├── Seg 02 (keys 031k..062k): Checksums MATCH   ──> [PRUNED - 0 rows transferred]
├── Seg 03 (keys 062k..093k): Checksums MISMATCH ──> [BISECTED into 32 sub-segments]
│   ├── Sub 03.01 (keys 062.0k..063.0k): Checksums MATCH ──> [PRUNED]
│   └── Sub 03.02 (keys 063.0k..064.0k): Checksums MISMATCH (rows < 16,384)
│       └── [DOWNLOAD 1,000 rows & DIFF LOCALLY] ──> Output: ('-', (63401, ...))
└── Seg 04..32: Checksums MATCH                 ──> [PRUNED - 0 rows transferred]
```

### 3.2 Checksum Construction & SQL Pushdown

The checksum query generated by `diffdb` calculates both `COUNT(*)` and an aggregated integer hash in a single pass over the table partition.

#### Oracle Checksum Pushdown Query
For `ID NUMBER(10,0)`, `UPDATED_AT TIMESTAMP(6)`, `AMOUNT NUMBER(12,2)` on an AL32UTF8 database (other character sets wrap the row in `CONVERT(..., 'AL32UTF8')` before hashing):
```sql
SELECT
  count(*),
  sum(to_number(substr(standard_hash((
        NVL(to_char("ID", 'FM99999999999999999999999999999999999999'), '<null>')
    ||  '|'  ||  NVL(to_char(cast("UPDATED_AT" as timestamp(6)), 'YYYY-MM-DD HH24:MI:SS.FF6'), '<null>')
    ||  '|'  ||  NVL(to_char("AMOUNT", 'FM9999999999999999999999999999999999990.90'), '<null>')
  ), 'MD5'), 18), 'xxxxxxxxxxxxxxx'))
FROM "MY_SCHEMA"."ORDERS"
WHERE ("ID" >= 100000) AND ("ID" < 200000)
```

#### PostgreSQL Checksum Pushdown Query
For `id bigint`, `updated_at timestamp(6)`, `amount numeric(12,2)`:
```sql
SELECT
  count(*),
  sum(('x' || substring(md5((
        coalesce("id"::varchar, '<null>')
    ||  '|'  ||  coalesce(to_char("updated_at"::timestamp(6), 'YYYY-mm-dd HH24:MI:SS.US'), '<null>')
    ||  '|'  ||  coalesce("amount"::decimal(38, 2)::varchar, '<null>')
  )), 18))::bit(60)::bigint)
FROM "my_schema"."orders"
WHERE ("id" >= 100000) AND ("id" < 200000)
```

**Key Checksum Guarantees:**
1. **Delimiter Injection Protection**: Values are separated by a delimiter (`'|'`) to prevent collision where `('ab', 'c')` produces the same string as `('a', 'bc')`.
2. **Null Distinction**: Null values are converted to an explicit token (`'<null>'`) distinct from empty strings.
3. **60-Bit Hash Truncation**: Taking the lower 15 hex digits (60 bits) ensures the checksum fits safely into standard signed 64-bit integers across all SQL engines without arithmetic overflow during `SUM()`.

### 3.3 Mutual Precision Harmonization

When comparing databases with disparate native types (e.g. Oracle `NUMBER(12,3)` vs PostgreSQL `numeric(12,2)`, or MySQL `DATETIME(3)` vs Snowflake `TIMESTAMP_NTZ(9)`), `diffdb` applies automatic mutual precision matching:
- **Timestamps**: Identifies the lower precision of the two sides and formats both timestamps using that precision before hashing.
- **Floating Point & Decimals**: Lowers both sides to the smaller declared scale and formats every number with exactly that many decimals, so `12.5` and `12.50` both render as `12.50` at scale 2. An unscaled decimal (plain `NUMBER` / `numeric`) is rejected by `TableSegment`; the scale must be declared.
- **UUIDs**: Compares native UUID types and UUIDs stored as text as trimmed text.

### 3.4 In-Memory Discrepancy Isolation

Once a segment is smaller than `bisection_threshold`, `compare_row_sets()` handles local comparison:
- **Duplicate Row Mode (`duplicate_rows_support=True`)**:
  ```python
  counter = Counter(rows_b)
  counter.subtract(rows_a)
  diff = (('+', row) if count > 0 else ('-', row)
          for row, count in counter.items()
          for _ in range(abs(count)))
  ```
  Accurately tracks duplicate rows without requiring an artificial row index. This is the default, because bisection and key columns need not be unique.
- **Set Mode (`duplicate_rows_support=False`)**:
  Uses Python C-accelerated `set` arithmetic (`set_a - set_b` and `set_b - set_a`); faster, but identical duplicate rows cancel out, so only use it when rows are known to be unique.

The resulting `('-', row)` / `('+', row)` stream is what `DiffResultWrapper.summarize()` pairs by `key_columns` (section 6.5).

---

## 4. Declarative YAML Dialect Framework

### 4.1 Why Declarative YAML Dialects?

Previous generations of SQL diff tools (and traditional query builders like PyPika) required writing verbose Python class hierarchies to support each database. Adding or modifying a database dialect meant implementing dozens of boilerplate methods.

`diffdb` replaces this with **Declarative YAML Dialects** located in [`diffdb/databases/dialects/`](src/databases/dialects/). All dialect behavior—identifier escaping, string concatenation, MD5 extraction, type names, and value formatting—is declared in YAML. Each file is validated when it loads: unknown keys, unknown type classes and unknown template placeholders raise `DialectConfigError`. [`_base.yaml`](src/databases/dialects/_base.yaml) documents every key.

### 4.2 Dialect Structure & Hierarchy

Every dialect inherits from [`_base.yaml`](src/databases/dialects/_base.yaml), an abstract ANSI base. A dialect only lists what differs, but must define its own hashing and formatting templates (`md5_as_int`, `number`, `boolean`, `uuid` and at least one timestamp template), so it can't silently inherit another engine's SQL:

```yaml
name: "MyDialect"
extends: "_base.yaml"

syntax:
  quote_char: '"'
  concat: " || "
  to_string: "cast({value} as varchar)"
  coalesce: "coalesce({value}, {default})"

capabilities:
  rounds_on_prec_loss: true        # the engine rounds (not truncates) when lowering precision

type_classes:                      # native type name -> diffdb type class (args like (12,2) are parsed)
  VARCHAR: "Text"
  INTEGER: "Integer"
  NUMERIC: "Decimal"
  "DOUBLE PRECISION": "Float(53)"  # default args for names without any

normalization:
  md5_as_int: "('x' || substring(md5({s}), 18))::bit(60)::bigint"
  timestamp_rounded: "to_char({value}::timestamp({precision}), 'YYYY-mm-dd HH24:MI:SS.US')"
  number: "cast({value} as decimal(38, {precision}))::varchar"
  boolean: "{value}::int::varchar"
  uuid: "CAST(TRIM({value}) AS VARCHAR(36))"
```

The Python driver class (`diffdb/databases/<db>.py`) holds the connection logic and `dialect = YamlDialect.load("<db>")`. Per-connection settings (such as Oracle's hash charset) go in its `configure_dialect()` hook. Optionally, `_native_type(description_entry)` turns one `cursor.description` entry into a native type name, which lets callers leave `datatype` out (implemented for DuckDB, Oracle and PostgreSQL; Redshift switches it off until it's tested there).

### 4.3 Concrete Examples (Oracle & PostgreSQL)

#### Oracle Configuration ([`oracle.yaml`](src/databases/dialects/oracle.yaml)), excerpt
```yaml
name: "Oracle"
extends: "_base.yaml"

syntax:
  to_string: "to_char({value})"
  coalesce: "NVL({value}, {default})"
  set_timezone_to_utc: "ALTER SESSION SET TIME_ZONE = 'UTC'"
  timestamp_literal: "timestamp '{iso_space}'"

type_classes:
  NUMBER: "Decimal"                # NUMBER(12,2) -> 2 decimals; plain NUMBER -> unscaled (rejected)
  FLOAT: "Float(126)"
  VARCHAR2: "Text"
  DATE: "Timestamp"
  TIMESTAMP WITH TIME ZONE: "TimestampTZ"

normalization:
  md5_as_int: "to_number(substr(standard_hash({s}, 'MD5'), 18), 'xxxxxxxxxxxxxxx')"
  timestamp_rounded: "to_char(cast({value} as timestamp({precision})), 'YYYY-MM-DD HH24:MI:SS.FF6')"
  number: "to_char({value}, '{format_str}')"
  boolean: "to_char(cast({value} as int))"
  hash_charset_wrap: "CONVERT({s}, '{charset}')"
```

#### PostgreSQL Configuration ([`postgresql.yaml`](src/databases/dialects/postgresql.yaml)), excerpt
```yaml
name: "PostgreSQL"
extends: "_base.yaml"

syntax:
  to_string: "{value}::varchar"
  set_timezone_to_utc: "SET TIME ZONE 'UTC'"

type_classes:
  "timestamp with time zone": "TimestampTZ"
  "numeric": "Decimal"
  "double precision": "Float(53)"
  "character varying": "Text"
  "boolean": "Boolean"

normalization:
  md5_as_int: "('x' || substring(md5({s}), 18))::bit(60)::bigint"
  timestamp_rounded: "to_char({value}::timestamp({precision}), 'YYYY-mm-dd HH24:MI:SS.US')"
  number: "{value}::decimal(38, {precision})::varchar"
  boolean: "{value}::int::varchar"
```

---

## 5. SQL Generation & Database Interface

`diffdb` builds all of its SQL as plain strings in [`diffdb/core/sql.py`](src/core/sql.py), from the YAML dialect. There is no query builder or AST: the diff only ever sends four read-only queries per segment, plus one zero-row probe per table when some columns have no declared `datatype`. Anything else (your own queries, e.g. catalog lookups) is plain SQL passed to `db.query(sql, result_type)`.

### 5.1 Database Connections (`diffdb.connect`)

Connect to any database using a URI or dictionary:

```python
import diffdb

# URI connection
db = diffdb.connect("postgresql://user:password@localhost:5432/mydb")

# Dict connection
oracle_db = diffdb.connect({
    "driver": "oracle",
    "user": "system",
    "password": "secret_password",
    "host": "localhost",
    "port": 1521,
    "database": "XE",
})
```

### 5.2 The Four Queries (`diffdb/core/sql.py`)

Every segment sends at most these four queries; `<filters>` is the key range (`col >= low AND col < high` per bisection column, using each column's transform rule) followed by the caller's `where` in parentheses:

| `TableSegment` method | SQL |
| :--- | :--- |
| `count()` | `SELECT count(*) FROM t WHERE <filters>` |
| `count_and_checksum()` | `SELECT count(*), sum(<md5_as_int of the row string>) FROM t WHERE <filters>` |
| `query_key_range()` | `SELECT <min(k1)>, <max(k1)>, … FROM t WHERE <filters>` (normalized) |
| `get_values()` | `SELECT <normalized columns> FROM t WHERE <filters>` |

Only when some columns have no declared `datatype`, `TableSegment` also sends, once per table when it is created:

| Query | SQL |
| :--- | :--- |
| `sql.describe()` | `SELECT <column or (transform_rule)>, … FROM t WHERE 1=0` (no rows; the result metadata gives the types) |

Values in the key range are written as literals by `sql.literal()` (numbers as-is, alphanumeric keys quoted, timestamps via the dialect's `timestamp_literal`, UUIDs via `uuid_value`); no bound parameters are used. The exact SQL for every dialect is pinned by `tests/golden/query_sql.json`, and each query is recorded in telemetry exactly as executed.

```python
from diffdb import connect

db = connect({"driver": "postgresql", "host": "localhost", "database": "mydb", "user": "me"})
row_count = db.query('SELECT count(*) FROM "sales"."orders"', int)
low, high = db.query('SELECT min("order_id"), max("order_id") FROM "sales"."orders"', tuple)
```

The core never creates, writes or drops tables.

---

## 6. Python API Reference & Practical Recipes

### 6.1 Basic Two-Table Diff with Streaming Output

```python
from diffdb import connect_to_table, diff_tables

# Define source and target segments
# Every compared column with its native datatype; both dicts in the same order
src_table = connect_to_table(
    "oracle://app_user:pwd@oracle-host:1521/ORCL",
    "MIGRATION.CUSTOMER_DATA",
    bisection_columns=("CUSTOMER_ID",),
    columns={
        "CUSTOMER_ID": {"datatype": "NUMBER(10,0)"},
        "EMAIL": {"datatype": "VARCHAR2(200)"},
        "STATUS": {"datatype": "VARCHAR2(20)"},
    },
    thread_count=2,
)

tgt_table = connect_to_table(
    "postgresql://postgres:pwd@pg-host:5432/target_db",
    "public.customer_data",
    bisection_columns=("customer_id",),
    columns={
        "customer_id": {"datatype": "bigint"},
        "email": {"datatype": "varchar(200)"},
        "status": {"datatype": "varchar(20)"},
    },
    thread_count=2,
)

# Execute diff
with diff_tables(src_table, tgt_table, bisection_factor=32, bisection_threshold=16384) as diff:
    for sign, row in diff:
        if sign == "-":
            print(f"Missing in target: {row}")
        elif sign == "+":
            print(f"Unexpected in target: {row}")
```

### 6.2 Capturing Execution Statistics

```python
with diff_tables(src_table, tgt_table) as diff:
    # Obtain structured dictionary (ideal for saving to validation tables)
    stats = diff.get_stats_dict()
    print(f"Table A Rows: {stats['rows_A']}")
    print(f"Table B Rows: {stats['rows_B']}")
    print(f"Discrepancies: {stats['total']}")
```

### 6.3 Auditing Queries and Checksums with QueryTracker

`diffdb` provides built-in query tracking to capture the exact SQL, checksums, and execution times pushed down to each database:

```python
diff_res, tracker = diff_tables(src_table, tgt_table, track_queries=True, return_queries=True)

# Consume diff
results = list(diff_res)

# Inspect query logs
for entry in tracker.get_queries_and_checksums():
    print(f"Database: {entry['database']}")
    print(f"Method: {entry['method']}")
    print(f"Key Range: {entry['min_key']} -> {entry['max_key']}")
    print(f"Row Count: {entry['row_count']}")
    print(f"Checksum: {entry['checksum']}")
    print(f"Duration: {entry['duration']:.3f}s")
    print(f"SQL: {entry['query']}\n" + "-" * 40)
```

### 6.4 Column Definitions & Transform Rules

The caller defines every compared column. A `transform_rule` replaces the column with any SQL expression
(wrapped in parentheses); `datatype` is then the type of the expression's result. Leave `datatype` out and the type
the database reports for the column or rule is used (DuckDB, Oracle and PostgreSQL; Oracle reports computed numbers without a
scale, so CAST those, as `NAME_LEN` below). LOB and binary types are rejected, so reduce them to a basic type first:

```python
src_table = connect_to_table(
    "oracle://app_user:pwd@host/ORCL",
    "CUSTOMER",
    bisection_columns=("CUST_ID",),
    columns={
        "CUST_ID": {"datatype": "NUMBER(10,0)"},
        "CUST_NAME": {"datatype": "VARCHAR2(100)", "transform_rule": 'TRIM("CUST_NAME")'},
        "CREATED_DATE": {"datatype": "DATE", "transform_rule": 'TRUNC("CREATED_DATE")'},
        "NOTES": {"datatype": "NUMBER(10,0)", "transform_rule": 'DBMS_LOB.GETLENGTH("NOTES")'},  # CLOB
        "EMAIL": {},                                                              # type reported: VARCHAR2
        "NAME_LEN": {"transform_rule": 'CAST(LENGTH("CUST_NAME") AS NUMBER(10,0))'},  # reported: NUMBER(10,0)
    },
    where='"UPDATED_TS" < TIMESTAMP \'2026-10-01 00:00:00\'',  # e.g. a CDC window
)
```

---

### 6.5 Per-Key Summary (`key_columns`, `summarize()`)

The raw diff is a stream of `('-', row)` (source only) and `('+', row)` (target only) rows. `summarize()` pairs
them by `key_columns` (default: the bisection columns) in one pass, so a row whose values changed is reported once,
with the differing columns, instead of as a `-`/`+` pair:

```python
src_table = connect_to_table(src_db, "HR.PAYROLL", bisection_columns=("PAY_DT",), key_columns=("EMP_ID", "PAY_DT"),
                             columns={"PAY_DT": {"datatype": "DATE"}, "EMP_ID": {"datatype": "NUMBER(10,0)"},
                                      "AMT": {"datatype": "NUMBER(12,2)"}})
tgt_table = connect_to_table(tgt_db, "hr.payroll", bisection_columns=("pay_dt",), key_columns=("emp_id", "pay_dt"),
                             columns={"pay_dt": {"datatype": "date"}, "emp_id": {"datatype": "bigint"},
                                      "amt": {"datatype": "numeric(12,2)"}})

diff = diff_tables(src_table, tgt_table)
try:
    summary = diff.summarize(limit=1000)   # stop after 1000 differing keys
finally:
    diff.close()

print(f"changed: {summary.changed}  source only: {summary.source_only}  target only: {summary.target_only}"
      f"  (partial: {summary.limit_reached})")
for kd in summary.key_diffs:               # kind: changed | source_only | target_only | duplicate_key
    if kd.kind == "changed":
        for cd in kd.column_diffs:
            print(kd.key, cd.target_column, cd.source_value, "->", cd.target_value)
    else:
        print(kd.key, kd.kind, kd.source_rows, kd.target_rows)
```

- Only differing rows are held in memory; matching uses multiset (`Counter`) arithmetic, so repeated keys are handled in linear time.
- `limit` counts distinct differing keys. When it is reached the remaining queries are cancelled, `limit_reached` is set and the counts are partial.
- Pairing is exact when `key_columns` include every bisection column. Otherwise a key whose two versions fall in different segments is still paired, except when the limit cuts the run short.
- `summary.as_dict()` gives a JSON-ready form, e.g. to store results in a log table.

---

## 7. Production Performance Tuning & Best Practices

1. **Index the Bisection Columns**:
   - Ensure the `bisection_columns` are indexed on both databases (they need not be unique, but should be selective: one key value holding more rows than `bisection_threshold` can't be split and is downloaded whole). Bisection queries rely heavily on range conditions (`WHERE id >= min AND id < max`). Missing indexes force full-table scans per bisection iteration, severely impacting performance.
2. **Tuning `bisection_factor`**:
   - **Default (32)**: Ideal for tables between 1M and 50M rows.
   - **Increase to 64 or 128**: Recommended for tables with >100M rows to accelerate key space division and decrease the number of recursive query hops.
   - **Decrease to 8 or 16**: Recommended when database query latency is high or connection limits are constrained.
3. **Tuning `bisection_threshold`**:
   - **Default (16,384)**: Balances network bandwidth against database aggregation time.
   - **Increase (e.g. 50,000 - 100,000)**: When source and target share a high-bandwidth local network (e.g. same cloud region), local downloading is faster than recursive database hashing.
   - **Decrease (e.g. 2,048 - 4,096)**: When bandwidth is constrained or latency is high.
4. **Optimizing Concurrency (`thread_count`, `threaded`, `max_threadpool_size`)**:
   - `thread_count` (per connection, in `connect()` / `connect_to_table()`) sets the worker threads per database; `diff_tables(threaded=True, max_threadpool_size=...)` lets segments run in parallel. Typically 2 to 4 workers per database; avoid more than the database's available CPU cores.
5. **Handling Sparse Keys & Large Key Gaps**:
   - If a table has large key gaps (e.g. IDs jump from 1,000 to 10,000,000), the `count_and_checksum()` query of an empty range returns `count1 == 0 and count2 == 0`, and `diffdb` prunes it without downloading or splitting it further. Each empty range still costs one checksum query per database, so many gaps are a sign to raise `bisection_threshold`.
6. **Graceful Resource Release**:
   - Always wrap `diff_tables()` in a Python context manager (`with diff_tables(...) as diff:`) or explicitly invoke `diff.close()`. This ensures that background threadpools and network sockets close immediately even if iteration is halted early.

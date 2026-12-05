# diffdb/databases/__init__.py
"""diffdb.databases package.

Declarative, YAML-configured database engine and dialect implementations.
"""

from ._connect import DATABASE_BY_SCHEME, Connect, connect
from .base import (
    ConnectError,
    Database,
    DbKey,
    DbPath,
    DbTime,
    QueryError,
    QueryResult,
    ThreadedDatabase,
    parse_table_name,
)
from .bigquery import BigQuery
from .clickhouse import Clickhouse
from .databricks import Databricks
from .duckdb import DuckDB
from .mysql import MySQL
from .oracle import Oracle
from .postgresql import PostgreSQL
from .presto import Presto
from .redshift import Redshift
from .snowflake import Snowflake
from .trino import Trino
from .vertica import Vertica
from .yaml_dialect import YamlDialect

__all__ = [
    "DATABASE_BY_SCHEME",
    "BigQuery",
    "Clickhouse",
    "Connect",
    "ConnectError",
    "Database",
    "Databricks",
    "DbKey",
    "DbPath",
    "DbTime",
    "DuckDB",
    "MySQL",
    "Oracle",
    "PostgreSQL",
    "Presto",
    "QueryError",
    "QueryResult",
    "Redshift",
    "Snowflake",
    "ThreadedDatabase",
    "Trino",
    "Vertica",
    "YamlDialect",
    "connect",
    "parse_table_name",
]

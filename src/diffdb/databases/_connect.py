# diffdb/databases/_connect.py
"""Connection dispatcher and factory for diffdb databases.

Handles URI parsing, connection pooling, and UTC session initialization.
Completely independent database connector framework.
"""

import logging
import urllib.parse
from contextlib import suppress
from itertools import zip_longest

import dsnparse

from ..utils import WeakCache, dataclass
from .base import Database, ThreadedDatabase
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

logger = logging.getLogger(__name__)


@dataclass
class MatchUriPath:
    database_cls: type[Database]

    def match_path(self, dsn):
        help_str = getattr(self.database_cls, "CONNECT_URI_HELP", "")
        params = getattr(self.database_cls, "CONNECT_URI_PARAMS", [])
        kwparams = getattr(self.database_cls, "CONNECT_URI_KWPARAMS", [])

        dsn_dict = dict(urllib.parse.parse_qsl(dsn.query)) if dsn.query else {}
        matches = {}
        for param, arg in zip_longest(params, dsn.paths):
            if param is None:
                raise ValueError(f"Too many parts to path. Expected format: {help_str}")

            optional = param.endswith("?")
            param = param.rstrip("?")

            if arg is None:
                try:
                    arg = dsn_dict.pop(param)
                except KeyError:
                    if not optional:
                        raise ValueError(f"URI must specify '{param}'. Expected format: {help_str}")
                    arg = None

            assert param and param not in matches
            matches[param] = arg

        for param in kwparams:
            try:
                arg = dsn_dict.pop(param)
            except KeyError:
                raise ValueError(f"URI must specify '{param}'. Expected format: {help_str}")

            assert param and arg and param not in matches, (param, arg, matches.keys())
            matches[param] = arg

        for param, value in dsn_dict.items():
            if param in matches:
                raise ValueError(
                    f"Parameter '{param}' already provided as positional argument. Expected format: {help_str}"
                )
            matches[param] = value

        return matches


DATABASE_BY_SCHEME: dict[str, type[Database]] = {
    "postgresql": PostgreSQL,
    "mysql": MySQL,
    "oracle": Oracle,
    "redshift": Redshift,
    "snowflake": Snowflake,
    "presto": Presto,
    "bigquery": BigQuery,
    "databricks": Databricks,
    "duckdb": DuckDB,
    "trino": Trino,
    "clickhouse": Clickhouse,
    "vertica": Vertica,
}


class Connect:
    """Provides methods for connecting to a supported database using a URL or connection dict."""

    def __init__(self, database_by_scheme: dict[str, type[Database]] = DATABASE_BY_SCHEME):
        self.database_by_scheme = database_by_scheme
        self.match_uri_path = {name: MatchUriPath(cls) for name, cls in database_by_scheme.items()}
        self.conn_cache = WeakCache()

    def connect_to_uri(self, db_uri: str, thread_count: int | None = 1) -> Database:
        dsn = dsnparse.parse(db_uri)
        if len(dsn.schemes) > 1:
            raise NotImplementedError("No support for multiple schemes")
        (scheme,) = dsn.schemes

        try:
            matcher = self.match_uri_path[scheme]
        except KeyError:
            raise NotImplementedError(f"Scheme '{scheme}' currently not supported")

        cls = matcher.database_cls

        if scheme == "databricks":
            assert not dsn.user
            kw = {}
            kw["access_token"] = dsn.password
            kw["http_path"] = dsn.path
            kw["server_hostname"] = dsn.host
            kw.update(dsn.query)
        elif scheme == "duckdb":
            kw = {}
            kw["filepath"] = dsn.dbname
            kw["dbname"] = dsn.user
        else:
            kw = matcher.match_path(dsn)

            if scheme == "bigquery":
                kw["project"] = dsn.host
                return cls(**kw)

            if scheme == "snowflake":
                kw["account"] = dsn.host
                assert not dsn.port
                kw["user"] = dsn.user
                kw["password"] = dsn.password
            else:
                kw["host"] = dsn.host
                kw["port"] = dsn.port
                kw["user"] = dsn.user
                if dsn.password:
                    kw["password"] = dsn.password

        kw = {k: v for k, v in kw.items() if v is not None}

        if issubclass(cls, ThreadedDatabase):
            db = cls(thread_count=thread_count, **kw)
        else:
            db = cls(**kw)

        return self._connection_created(db)

    def connect_with_dict(self, d: dict, thread_count: int | None = 1) -> Database:
        d = dict(d)
        driver = d.pop("driver")
        try:
            matcher = self.match_uri_path[driver]
        except KeyError:
            raise NotImplementedError(f"Driver '{driver}' currently not supported")

        cls = matcher.database_cls
        if issubclass(cls, ThreadedDatabase):
            db = cls(thread_count=thread_count, **d)
        else:
            db = cls(**d)

        return self._connection_created(db)

    def _connection_created(self, db: Database) -> Database:
        db.setup_dialect()  # per-connection dialect settings, e.g. Oracle's hash charset
        return db

    def __call__(
        self, db_conf: str | dict, thread_count: int | None = 1, shared: bool = True
    ) -> Database:
        if shared:
            with suppress(KeyError):
                conn = self.conn_cache.get(db_conf)
                if not conn.is_closed:
                    return conn

        if isinstance(db_conf, str):
            conn = self.connect_to_uri(db_conf, thread_count)
        elif isinstance(db_conf, dict):
            conn = self.connect_with_dict(db_conf, thread_count)
        else:
            raise TypeError(f"db configuration must be a URI string or a dictionary. Instead got '{db_conf}'.")

        if shared:
            self.conn_cache.add(db_conf, conn)
        return conn


class UtcEnforcingConnect(Connect):
    def _connection_created(self, db: Database) -> Database:
        db = super()._connection_created(db)
        try:
            db.query(db.dialect.set_timezone_to_utc())
        except (NotImplementedError, Exception):
            logger.debug(
                f"Database '{db}' does not allow setting timezone. We recommend making sure it's set to 'UTC'."
            )
        return db


connect = UtcEnforcingConnect(DATABASE_BY_SCHEME)

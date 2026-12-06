# diffdb/databases/base.py
"""Core database abstractions and threaded execution engine for diffdb.

Completely independent database connector framework, leveraging YamlDialect for all
datatype, normalization, and syntax handling.
"""

import logging
import threading
from abc import ABC, abstractmethod
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from datetime import datetime
from functools import wraps
from typing import (
    Any,
    TypeVar,
    get_args,
    get_origin,
)

from ..types import (
    DbKey,
    DbPath,
    DbTime,
)
from ..utils import dataclass, strict_zip
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)

__all__ = [
    "ConnectError",
    "Database",
    "DbKey",
    "DbPath",
    "DbTime",
    "QueryError",
    "QueryResult",
    "ThreadedDatabase",
    "import_helper",
    "parse_table_name",
]


def parse_table_name(t: str) -> DbPath:
    return tuple(t.split("."))


def import_helper(package: str | None = None, text: str = ""):
    def dec(f):
        @wraps(f)
        def _inner():
            try:
                return f()
            except ModuleNotFoundError as e:
                s = text
                if package:
                    s += f"You can install it using 'pip install diffdb-core[{package}]'."
                raise ModuleNotFoundError(f"{e}\n\n{s}\n")

        return _inner

    return dec


class ConnectError(Exception):
    pass


class QueryError(Exception):
    pass


def _one(seq):
    (x,) = seq
    return x


@dataclass
class QueryResult:
    rows: list
    columns: list = None

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)

    def __getitem__(self, i):
        return self.rows[i]


TRes = TypeVar("TRes")


class Database(ABC):
    """Base class for database connections and queries.

    A driver subclass sets `dialect`, `CONNECT_URI_HELP` (example URI for help and error messages) and
    `CONNECT_URI_PARAMS` (parameters given in the path of the URI), and implements `_query`.

    `dialect` is a class attribute shared by every connection of the class. A connection that needs its own
    settings (e.g. Oracle's hash charset) overrides `configure_dialect`; `setup_dialect` then gives that
    connection its own copy. `connect()` calls `setup_dialect` once, when the connection is created.
    """

    dialect: YamlDialect
    CONNECT_URI_HELP: str
    CONNECT_URI_PARAMS: Sequence[str] = ()
    default_schema: str | None = None
    is_closed: bool = False

    def configure_dialect(self, dialect: YamlDialect) -> YamlDialect:
        """Return the dialect this connection should use. Default: the shared class dialect, unchanged.

        Override to adjust per-connection settings. Never mutate `dialect` (it is shared by every
        connection of the class): return an adjusted copy instead.
        """
        return dialect

    def setup_dialect(self) -> None:
        """Apply `configure_dialect` to this connection (it may run queries, e.g. to read session settings)."""
        dialect = self.configure_dialect(type(self).dialect)
        if dialect is not type(self).dialect:
            self.dialect = dialect

    @property
    def name(self):
        return type(self).__name__

    @property
    def db_conf(self) -> dict:
        return getattr(self, "_args", getattr(self, "kwargs", {}))

    def query(self, sql_code: str, res_type: type[TRes] | None = None) -> Any:
        """Run a SQL statement and convert the result to `res_type` (int, str, tuple, list, list[tuple], ...)."""
        res = self._query(sql_code)

        if res_type is None:
            pass
        elif res is None:
            assert res_type is not None
            raise ValueError(f"Query returned NULL, but query() is expecting type {res_type}")
        elif res_type is list:
            return list(res)
        elif res_type in (int, str):
            if not res:
                raise ValueError("Query returned 0 rows, expected 1")
            row = _one(res)
            if not row:
                raise ValueError("Row is empty, expected 1 column")
            res = _one(row)
            if res is None:
                return None
            return res_type(res)
        elif res_type is datetime:
            res = _one(_one(res))
            if isinstance(res, str):
                res = datetime.fromisoformat(res[:23])
            return res
        elif res_type is tuple:
            assert len(res) == 1, (sql_code, res)
            return tuple(res[0])
        else:
            origin = get_origin(res_type) or res_type
            args = get_args(res_type)
            if origin in (list, Sequence) or (isinstance(origin, type) and origin is not Any and issubclass(origin, (list, Sequence))):
                item_type = args[0] if args else Any
                item_origin = get_origin(item_type) or item_type
                if item_origin is Any:
                    return [tuple(row) for row in res]
                elif isinstance(item_origin, type) and issubclass(item_origin, (int, str, bytes, float)):
                    return [_one(row) for row in res]
                elif item_origin is tuple or (isinstance(item_origin, type) and issubclass(item_origin, tuple)):
                    return [tuple(row) for row in res]
                elif item_origin is dict or (isinstance(item_origin, type) and issubclass(item_origin, dict)):
                    return [dict(strict_zip(res.columns, row)) for row in res]
                elif isinstance(item_origin, type):
                    return [item_origin(**dict(strict_zip(res.columns, row))) for row in res]
                else:
                    return [tuple(row) for row in res]

            if len(res) == 0:
                return None
            assert len(res) == 1, len(res)
            d = dict(strict_zip(res.columns, res[0]))
            return res_type(**d)
        return res

    @abstractmethod
    def _query(self, sql_code: str) -> list:
        "Send a query to the database and return the result"

    def describe(self, sql_code: str) -> list[str | None]:
        """Native type name of each column of a query's result, e.g. ['NUMBER(10,0)', 'VARCHAR2'].

        Read from the driver's result metadata (`cursor.description`) after running the query, which should
        return no rows (see core/sql.py `describe`). The catalog is never read. An entry is None when the
        driver doesn't report enough to name the type exactly (e.g. a timestamp without its precision).
        Raises NotImplementedError when the driver has no `_native_type` mapping.
        """
        if type(self)._native_type is Database._native_type:
            raise NotImplementedError(f"{self.name} can't report column types yet")
        return self._describe(sql_code)

    def _native_type(self, column: Sequence) -> str | None:
        """Native type name for one `cursor.description` entry. Driver-specific: override to support `describe`."""
        raise NotImplementedError

    def _describe(self, sql_code: str) -> list[str | None]:
        """Run `sql_code` and map its result metadata with `_native_type` (drivers override to pick a connection)."""
        raise NotImplementedError(f"{self.name} can't report column types yet")

    def parse_table_name(self, name: str) -> DbPath:
        return parse_table_name(name)

    def _query_cursor(self, c, sql_code: str) -> QueryResult | None:
        logger.debug(f"{self.name} Executing SQL: {sql_code}")
        # No parameter argument: the diff never binds parameters, and drivers with %-style placeholders
        # (psycopg2, MySQL, ...) would read every '%' in the SQL (a modulo, LIKE 'A%') as one, even for ()
        c.execute(sql_code)
        if sql_code.lstrip().lower().startswith(("select", "explain", "show", "with")):
            columns = c.description and [col[0] for col in c.description]
            return QueryResult(c.fetchall(), columns)
        return None

    def _query_conn(self, conn, sql_code: str) -> QueryResult | None:
        c = conn.cursor()
        try:
            return self._query_cursor(c, sql_code)
        finally:
            with suppress(Exception):
                c.close()

    def _describe_cursor(self, c, sql_code: str) -> list[str | None]:
        logger.debug(f"{self.name} Describing SQL: {sql_code}")
        c.execute(sql_code)
        c.fetchall()  # no rows; consumed so the cursor is complete on every driver
        return [self._native_type(col) for col in c.description]

    def _describe_conn(self, conn, sql_code: str) -> list[str | None]:
        c = conn.cursor()
        try:
            return self._describe_cursor(c, sql_code)
        finally:
            with suppress(Exception):
                c.close()

    def close(self):
        self.is_closed = True


class ThreadedDatabase(Database):
    """Access the database through singleton worker threads."""

    def __init__(self, thread_count=1):
        self._init_error = None
        self._active_conns = []
        self._conns_lock = threading.Lock()
        self._queue = ThreadPoolExecutor(thread_count, initializer=self.set_conn)
        self.thread_local = threading.local()
        logger.info(f"[{self.name}] Starting a threadpool, size={thread_count}.")

    def set_conn(self):
        assert not hasattr(self.thread_local, "conn")
        try:
            conn = self.create_connection()
            self.thread_local.conn = conn
            with self._conns_lock:
                self._active_conns.append(conn)
        except Exception as e:
            self._init_error = e

    def _query(self, sql_code: str) -> QueryResult:
        r = self._queue.submit(self._query_in_worker, sql_code)
        return r.result()

    def _query_in_worker(self, sql_code: str):
        if self._init_error:
            raise self._init_error
        return self._query_conn(self.thread_local.conn, sql_code)

    def _describe(self, sql_code: str) -> list[str | None]:
        return self._queue.submit(self._describe_in_worker, sql_code).result()

    def _describe_in_worker(self, sql_code: str):
        if self._init_error:
            raise self._init_error
        return self._describe_conn(self.thread_local.conn, sql_code)

    @abstractmethod
    def create_connection(self):
        """Return a connection instance that supports the .cursor() method."""

    def close(self):
        self.is_closed = True
        super().close()
        try:
            self._queue.shutdown(wait=False, cancel_futures=True)
        except TypeError:
            self._queue.shutdown(wait=False)

        with self._conns_lock:
            for conn in self._active_conns:
                with suppress(Exception):
                    conn.close()
            self._active_conns.clear()

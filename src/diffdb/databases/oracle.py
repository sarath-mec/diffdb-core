# diffdb/databases/oracle.py
import copy
import logging

from .base import ConnectError, QueryError, ThreadedDatabase, import_helper
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


def _with_hash_charset(dialect: YamlDialect, charset: str | None) -> YamlDialect:
    """`dialect` with `hash_charset` set; a copy when it changes (the class dialect is shared)."""
    if dialect.hash_charset == charset:
        return dialect
    configured = copy.deepcopy(dialect)
    configured.hash_charset = charset
    return configured


@import_helper("oracle")
def import_oracle():
    try:
        import oracledb
        return oracledb
    except ImportError:
        import cx_Oracle
        return cx_Oracle


class Oracle(ThreadedDatabase):
    """Oracle connection.

    Hash charset: rows are converted to AL32UTF8 before hashing (`normalization.hash_charset_wrap`) so
    they hash like the UTF-8 target, unless the database already uses AL32UTF8. Pass `hash_charset=` to
    set it explicitly; otherwise `setup_dialect()` (called by `connect()`) detects it from
    NLS_CHARACTERSET. Each connection gets its own dialect copy, so different Oracle databases in one
    process can hash differently.
    """

    dialect = YamlDialect.load("oracle")
    CONNECT_URI_HELP = "oracle://<user>:<password>@<host>[:<port>]/<service name>"
    CONNECT_URI_PARAMS = ("database?",)

    def __init__(self, *, host=None, port=None, database=None, thread_count=1, **kw):
        self.kwargs = dict(kw)
        if "dsn" not in self.kwargs and host:  # Easy Connect: host[:port][/service name]
            address = f"{host}:{port}" if port else host
            self.kwargs["dsn"] = f"{address}/{database}" if database else address

        user = self.kwargs.get("user", "")
        self.default_schema = user.upper() if user else "SYSTEM"
        self.hash_charset: str | None = self.kwargs.pop("hash_charset", None) or self.kwargs.pop("charset", None)
        self._db_characterset: str | None = None
        if self.hash_charset:  # explicit: no need to ask the database
            self.dialect = _with_hash_charset(type(self).dialect, self.hash_charset)
        super().__init__(thread_count=thread_count)

    def get_database_characterset(self) -> str:
        """Dynamically detect and cache Oracle NLS_CHARACTERSET."""
        if self._db_characterset is None:
            try:
                rows = self.query(
                    "SELECT value FROM nls_database_parameters WHERE parameter = 'NLS_CHARACTERSET'",
                    list,
                )
                self._db_characterset = rows[0][0] if rows else "WE8ISO8859P1"
            except Exception as e:
                logger.warning(f"Failed to query NLS_CHARACTERSET: {e}; defaulting to WE8ISO8859P1")
                self._db_characterset = "WE8ISO8859P1"
        return self._db_characterset

    def configure_dialect(self, dialect: YamlDialect) -> YamlDialect:
        charset = self.hash_charset or self._detect_hash_charset()
        return _with_hash_charset(dialect, charset)

    def _detect_hash_charset(self) -> str | None:
        """AL32UTF8 unless the database already stores AL32UTF8 (then no conversion is needed)."""
        try:
            db_charset = self.get_database_characterset()
        except Exception as e:
            logger.debug(f"Could not auto-detect NLS_CHARACTERSET: {e}; defaulting hash_charset to AL32UTF8")
            return "AL32UTF8"
        return None if db_charset == "AL32UTF8" else "AL32UTF8"

    def create_connection(self):
        self._oracle = import_oracle()
        try:
            return self._oracle.connect(**self.kwargs)
        except Exception as e:
            raise ConnectError(*e.args) from e

    def _query_cursor(self, c, sql_code):
        try:
            return super()._query_cursor(c, sql_code)
        except Exception as e:
            oracle_mod = getattr(self, "_oracle", None) or import_oracle()
            if hasattr(oracle_mod, "DatabaseError") and isinstance(e, oracle_mod.DatabaseError):
                raise QueryError(e) from e
            raise

# diffdb/databases/duckdb.py
import logging

from .base import (
    Database,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("duckdb")
def import_duckdb():
    import duckdb
    return duckdb


class DuckDB(Database):
    dialect = YamlDialect.load("duckdb")
    default_schema = "main"
    CONNECT_URI_HELP = "duckdb://<dbname>@<filepath>"
    CONNECT_URI_PARAMS = ("database", "dbpath")

    def __init__(self, **kw):
        self._args = dict(kw)
        self._conn = self.create_connection()


    def create_connection(self):
        duckdb = import_duckdb()
        path = self._args.get("dbpath", self._args.get("filepath", ":memory:"))
        return duckdb.connect(database=path)

    def _query(self, sql_code: str):
        return self._query_conn(self._conn, sql_code)

    def _describe(self, sql_code: str):
        return self._describe_conn(self._conn, sql_code)

    def _native_type(self, column):
        # DuckDB reports the complete type, scale included: 'BIGINT', 'DECIMAL(14,3)', 'TIMESTAMP WITH TIME ZONE'
        return str(column[1])

    def close(self):
        super().close()
        self._conn.close()

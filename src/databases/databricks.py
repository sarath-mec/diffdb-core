# diffdb/databases/databricks.py
import logging

from .base import (
    Database,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("databricks")
def import_databricks():
    from databricks import sql
    return sql


class Databricks(Database):
    dialect = YamlDialect.load("databricks")
    default_schema = "default"
    CONNECT_URI_HELP = "databricks://<token>@<host>/<path>?catalog=<CATALOG>&schema=<SCHEMA>"

    def __init__(self, *, server_hostname: str, http_path: str, access_token: str, schema: str = "default", **kw):
        sql = import_databricks()
        self.default_schema = schema
        self._conn = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=access_token,
            schema=schema,
            **kw,
        )

    def _query(self, sql_code: str):
        return self._query_conn(self._conn, sql_code)

    def close(self):
        super().close()
        self._conn.close()

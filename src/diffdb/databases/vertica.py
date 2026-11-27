# diffdb/databases/vertica.py
import logging

from .base import (
    Database,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("vertica")
def import_vertica():
    import vertica_python
    return vertica_python


class Vertica(Database):
    dialect = YamlDialect.load("vertica")
    default_schema = "public"
    CONNECT_URI_HELP = "vertica://<user>:<password>@<host>:<port>/<database>"
    CONNECT_URI_PARAMS = ("database",)

    def __init__(self, *, host: str, port: int = 5433, user: str = "dbadmin", password: str = "", database: str = "", **kw):
        vertica = import_vertica()
        conn_info = {
            "host": host,
            "port": port,
            "user": user,
            "password": password,
            "database": database,
            **kw,
        }
        self.default_schema = "public"
        self._conn = vertica.connect(**conn_info)

    def _query(self, sql_code: str):
        return self._query_conn(self._conn, sql_code)

    def close(self):
        super().close()
        self._conn.close()

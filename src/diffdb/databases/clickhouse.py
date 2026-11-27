# diffdb/databases/clickhouse.py
import logging

from .base import (
    Database,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("clickhouse")
def import_clickhouse():
    import clickhouse_driver
    return clickhouse_driver


class Clickhouse(Database):
    dialect = YamlDialect.load("clickhouse")
    default_schema = "default"
    CONNECT_URI_HELP = "clickhouse://<user>:<password>@<host>:<port>/<database>"
    CONNECT_URI_PARAMS = ("database?",)

    def __init__(self, *, host: str = "localhost", port: int = 9000, user: str = "default", password: str = "", database: str = "default", **kw):
        ch = import_clickhouse()
        self.default_schema = database
        self._conn = ch.connect(host=host, port=port, user=user, password=password, database=database, **kw)

    def _query(self, sql_code: str):
        return self._query_conn(self._conn, sql_code)

    def close(self):
        super().close()
        self._conn.close()

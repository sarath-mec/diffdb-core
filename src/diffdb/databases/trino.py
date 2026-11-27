# diffdb/databases/trino.py
import logging

from .base import (
    Database,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("trino")
def import_trino():
    import trino
    return trino


class Trino(Database):
    dialect = YamlDialect.load("trino")
    CONNECT_URI_HELP = "trino://<user>@<host>:<port>/<catalog>/<schema>"
    CONNECT_URI_PARAMS = ("catalog", "schema")

    def __init__(self, *, host: str, port: int, user: str, catalog: str, schema: str, **kw):
        tr = import_trino()
        self.default_schema = schema
        self._conn = tr.dbapi.connect(
            host=host,
            port=port,
            user=user,
            catalog=catalog,
            schema=schema,
            **kw,
        )

    def _query(self, sql_code: str):
        return self._query_conn(self._conn, sql_code)

    def close(self):
        super().close()
        self._conn.close()

# diffdb/databases/presto.py
import logging

from .base import (
    Database,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("presto")
def import_presto():
    import prestodb
    return prestodb


class Presto(Database):
    dialect = YamlDialect.load("presto")
    CONNECT_URI_HELP = "presto://<user>@<host>:<port>/<catalog>/<schema>"
    CONNECT_URI_PARAMS = ("catalog", "schema")

    def __init__(self, *, host: str, port: int, user: str, catalog: str, schema: str, **kw):
        presto = import_presto()
        self.default_schema = schema
        self._conn = presto.dbapi.connect(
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

# diffdb/databases/postgresql.py
import logging

from .base import ConnectError, ThreadedDatabase, import_helper
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("postgresql")
def import_postgresql():
    import psycopg2
    import psycopg2.extras
    return psycopg2


class PostgreSQL(ThreadedDatabase):
    dialect = YamlDialect.load("postgresql")
    CONNECT_URI_HELP = "postgresql://<user>:<password>@<host>/<database>"
    CONNECT_URI_PARAMS = ("database?",)
    default_schema = "public"

    def __init__(self, *, thread_count=1, **kw):
        self._args = dict(kw)
        super().__init__(thread_count=thread_count)

    def create_connection(self):
        if not self._args:
            self._args["host"] = None
        pg = import_postgresql()
        try:
            return pg.connect(**self._args)
        except pg.OperationalError as e:
            raise ConnectError(*e.args) from e

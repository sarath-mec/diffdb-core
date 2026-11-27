# diffdb/databases/mysql.py
import logging

from .base import ConnectError, ThreadedDatabase, import_helper
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("mysql")
def import_mysql():
    try:
        import pymysql
        return pymysql
    except ImportError:
        import mysql.connector
        return mysql.connector


class MySQL(ThreadedDatabase):
    dialect = YamlDialect.load("mysql")
    CONNECT_URI_HELP = "mysql://<user>:<password>@<host>/<database>"
    CONNECT_URI_PARAMS = ("database?",)

    def __init__(self, *, thread_count=1, **kw):
        self._args = dict(kw)
        super().__init__(thread_count=thread_count)
        try:
            self.default_schema = kw["database"]
        except KeyError:
            raise ValueError("MySQL URL must specify a database")

    def create_connection(self):
        mysql = import_mysql()
        try:
            return mysql.connect(charset="utf8", use_unicode=True, **self._args)
        except Exception as e:
            raise ConnectError(*e.args) from e

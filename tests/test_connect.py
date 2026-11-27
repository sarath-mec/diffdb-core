"""Connection URIs and dicts -> driver keyword arguments, checked without a database or driver."""

import unittest
from unittest import mock

from diffdb.databases._connect import DATABASE_BY_SCHEME, Connect
from diffdb.databases.base import ThreadedDatabase
from diffdb.databases.oracle import Oracle


def _capturing(cls):
    """Subclass of a driver class that records its constructor arguments instead of connecting."""

    class Capture(cls):
        def __init__(self, **kw):
            self.kw = kw

        def setup_dialect(self):
            pass

    return Capture


class TestConnectUri(unittest.TestCase):
    def setUp(self):
        self.connect = Connect({scheme: _capturing(cls) for scheme, cls in DATABASE_BY_SCHEME.items()})

    def kw(self, uri):
        return self.connect.connect_to_uri(uri).kw

    def test_postgresql(self):
        self.assertEqual(
            self.kw("postgresql://app:pwd@pg-host:5433/sales"),
            {"database": "sales", "host": "pg-host", "port": 5433, "user": "app", "password": "pwd", "thread_count": 1},
        )

    def test_mysql_without_database(self):
        self.assertEqual(self.kw("mysql://app:pwd@my-host"), {"host": "my-host", "user": "app", "password": "pwd", "thread_count": 1})

    def test_oracle(self):
        kw = self.kw("oracle://app:pwd@ora-host:1521/ORCLPDB1")
        self.assertEqual((kw["host"], kw["port"], kw["database"], kw["user"]), ("ora-host", 1521, "ORCLPDB1", "app"))

    def test_bigquery_project_from_host(self):
        self.assertEqual(self.kw("bigquery://my-project/my_dataset"), {"project": "my-project", "dataset": "my_dataset"})

    def test_snowflake_still_requires_warehouse(self):
        with self.assertRaisesRegex(ValueError, "warehouse"):
            self.kw("snowflake://app:pwd@account/DB/SCHEMA")
        kw = self.kw("snowflake://app:pwd@account/DB/SCHEMA?warehouse=WH")
        self.assertEqual((kw["account"], kw["database"], kw["schema"], kw["warehouse"]), ("account", "DB", "SCHEMA", "WH"))


class TestOracleDsn(unittest.TestCase):
    def kwargs(self, **kw):
        with mock.patch.object(ThreadedDatabase, "__init__", lambda self, thread_count=1: None):
            return Oracle(**kw).kwargs

    def test_easy_connect_from_host_port_database(self):
        self.assertEqual(self.kwargs(host="h", port=1522, database="svc", user="u"), {"dsn": "h:1522/svc", "user": "u"})
        self.assertEqual(self.kwargs(host="h", database="svc"), {"dsn": "h/svc"})
        self.assertEqual(self.kwargs(host="h"), {"dsn": "h"})

    def test_explicit_dsn_wins(self):
        self.assertEqual(self.kwargs(dsn="(DESCRIPTION=...)", host="ignored", user="u"), {"dsn": "(DESCRIPTION=...)", "user": "u"})


if __name__ == "__main__":
    unittest.main()

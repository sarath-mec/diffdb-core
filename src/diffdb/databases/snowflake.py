# diffdb/databases/snowflake.py
import logging

from .base import (
    ConnectError,
    Database,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("snowflake")
def import_snowflake():
    import snowflake.connector
    from cryptography.hazmat.backends import default_backend
    from cryptography.hazmat.primitives import serialization
    return snowflake, serialization, default_backend


class Snowflake(Database):
    dialect = YamlDialect.load("snowflake")
    CONNECT_URI_HELP = "snowflake://<user>:<password>@<account>/<database>/<SCHEMA>?warehouse=<WAREHOUSE>"
    CONNECT_URI_PARAMS = ("database", "schema")
    CONNECT_URI_KWPARAMS = ("warehouse",)

    def __init__(self, *, schema: str, **kw):
        snowflake, serialization, default_backend = import_snowflake()
        logging.getLogger("snowflake.connector").setLevel(logging.WARNING)
        logging.getLogger("snowflake.connector.network").disabled = True

        assert '"' not in schema, "Schema name should not contain quotes!"
        if "key" in kw:
            with open(kw.get("key"), "rb") as key:
                if "password" in kw:
                    raise ConnectError("Cannot use password and key at the same time")
                passphrase = kw.get("private_key_passphrase").encode() if kw.get("private_key_passphrase") else None
                p_key = serialization.load_pem_private_key(key.read(), password=passphrase, backend=default_backend())
            kw["private_key"] = p_key.private_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption(),
            )

        self._conn = snowflake.connector.connect(schema=f'"{schema}"', **kw)
        self._conn.telemetry_enabled = False
        self.default_schema = schema

    def close(self):
        super().close()
        self._conn.close()

    def _query(self, sql_code: str):
        return self._query_conn(self._conn, sql_code)

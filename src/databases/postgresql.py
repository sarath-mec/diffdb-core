# diffdb/databases/postgresql.py
import logging

from .base import ConnectError, ThreadedDatabase, import_helper
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)

# Built-in type OIDs (fixed in PostgreSQL's pg_type.dat) -> type names. Unmapped OIDs (extensions, domains,
# user types) are reported as "oid <n>" and rejected as unsupported.
_PG_TYPE_NAMES = {
    16: "boolean", 17: "bytea", 20: "bigint", 21: "smallint", 23: "integer", 25: "text", 114: "json",
    142: "xml", 700: "real", 701: "double precision", 790: "money", 1042: "character", 1043: "character varying",
    1082: "date", 1083: "time", 1114: "timestamp", 1184: "timestamp with time zone", 1186: "interval",
    1266: "time with time zone", 1700: "numeric", 2950: "uuid", 3802: "jsonb",
}
# psycopg2 reports a numeric without type modifier (plain numeric, round(), arithmetic) as 65535 / 65535
_PG_NO_TYPMOD = 65535


def postgresql_native_type(column) -> str:
    """PostgreSQL type name for one psycopg2 `cursor.description` entry (name, type_code, display_size,
    internal_size, precision, scale, null_ok); type_code is the type OID.

    numeric: precision / scale come from the type modifier -> numeric(p,s); without one (plain numeric and
    computed values such as round() or arithmetic) -> numeric, which has no scale. Timestamps: psycopg2 doesn't
    report their precision, so they are named without one and take the default of 6, PostgreSQL's maximum:
    that can only overstate the precision, and reconcile lowers it to the other side's.
    """
    oid, precision, scale = column[1], column[4], column[5]
    name = _PG_TYPE_NAMES.get(oid, f"oid {oid}")
    if name == "numeric" and precision not in (None, _PG_NO_TYPMOD) and scale not in (None, _PG_NO_TYPMOD):
        return f"numeric({precision},{scale})"
    return name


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
            conn = pg.connect(**self._args)
        except pg.OperationalError as e:
            raise ConnectError(*e.args) from e
        # The diff only reads. Without autocommit psycopg2 opens a transaction on the first SELECT and keeps it
        # for the life of the connection ("idle in transaction"): a lock on every table read, which blocks
        # ALTER / TRUNCATE / DROP on them, and an old snapshot that holds back vacuum. Under the default READ
        # COMMITTED each statement sees fresh data either way, so results don't change.
        conn.autocommit = True
        return conn

    def _native_type(self, column):
        return postgresql_native_type(column)

# diffdb/databases/redshift.py
import logging

from .base import Database
from .postgresql import PostgreSQL
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


class Redshift(PostgreSQL):
    dialect = YamlDialect.load("redshift")
    # Type reporting is PostgreSQL's (psycopg2 OIDs) but untested on Redshift: datatype stays required
    _native_type = Database._native_type
    CONNECT_URI_HELP = "redshift://<user>:<password>@<host>/<database>"

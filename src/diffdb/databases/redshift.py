# diffdb/databases/redshift.py
import logging

from .postgresql import PostgreSQL
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


class Redshift(PostgreSQL):
    dialect = YamlDialect.load("redshift")
    CONNECT_URI_HELP = "redshift://<user>:<password>@<host>/<database>"

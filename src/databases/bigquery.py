# diffdb/databases/bigquery.py
import logging

from .base import (
    Database,
    QueryError,
    QueryResult,
    import_helper,
)
from .yaml_dialect import YamlDialect

logger = logging.getLogger(__name__)


@import_helper("bigquery")
def import_bigquery():
    import google.cloud.bigquery
    return google.cloud.bigquery


class BigQuery(Database):
    dialect = YamlDialect.load("bigquery")
    CONNECT_URI_HELP = "bigquery://<project>/<dataset>"
    CONNECT_URI_PARAMS = ("dataset",)

    def __init__(self, *, project: str, dataset: str, **kw):
        self.default_schema = dataset
        self.project = project
        self._kw = kw
        self._client = None

    @property
    def client(self):
        if self._client is None:
            bq = import_bigquery()
            self._client = bq.Client(project=self.project, **self._kw)
        return self._client

    def close(self):
        super().close()
        if self._client:
            self._client.close()

    def _query(self, sql_code: str):
        query_str = sql_code
        logger.debug(f"{self.name} Executing SQL: {query_str}")
        try:
            job = self.client.query(query_str)
            res = list(job.result())
            columns = [field.name for field in job.schema] if job.schema else []
            rows = [tuple(row.values()) for row in res]
            return QueryResult(rows, columns)
        except Exception as e:
            raise QueryError(e) from e

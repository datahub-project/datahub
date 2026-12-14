import logging
from typing import Any, Dict, Iterable, List, Optional

from opensearchpy.helpers import scan

from datahub.ingestion.source.sql_queries.config import (
    ElasticsearchQuerySourceConfig,
)
from datahub.ingestion.source.sql_queries.readers.mapped import (
    MappedQueryLogReader,
    lookup_path,
)
from datahub.ingestion.source.sql_queries.report import SqlQueriesSourceReport

logger = logging.getLogger(__name__)

Hit = Dict[str, Any]

TIMESTAMP_UNMAPPED_TYPE = "date"


class ElasticsearchQueryLogReader(MappedQueryLogReader[Hit]):
    """Reads query records from an Elasticsearch/OpenSearch index.

    Documents with no SQL in the query field are skipped, so an index that mixes
    query records with other audit events can be read directly.
    """

    def __init__(
        self, config: ElasticsearchQuerySourceConfig, report: SqlQueriesSourceReport
    ) -> None:
        super().__init__(config, report)
        self.es_config = config

    def build_query(self) -> Dict[str, Any]:
        mappings = self.es_config.field_mappings
        # No exists filter on the query field: a wrong field_mappings.query
        # would then match nothing and look like an empty index. Reading the
        # documents lets the run fail with "No records had SQL" instead.
        filters: List[Dict[str, Any]] = []
        if self.es_config.query_filter:
            filters.append(self.es_config.query_filter)
        query: Dict[str, Any] = {"query": {"bool": {"filter": filters}}}
        # The aggregator resolves session temp tables from earlier statements, so
        # records must arrive in ascending timestamp order. _doc is a stable
        # tiebreaker so records sharing a timestamp keep a deterministic order.
        # unmapped_type keeps an index that lacks the field (e.g. a new daily
        # index in an "audit-*" pattern) from failing the whole search.
        # A blank mapping counts as unmapped, matching mapped_optional_fields.
        if mappings.timestamp:
            query["sort"] = [
                {
                    mappings.timestamp: {
                        "order": "asc",
                        "unmapped_type": TIMESTAMP_UNMAPPED_TYPE,
                    }
                },
                {"_doc": "asc"},
            ]
        return query

    def _read_records(self) -> Iterable[Hit]:
        config = self.es_config
        # A scroll request resent after a timeout or a gateway error may already
        # have advanced the cursor server-side, so the retry returns the next
        # page and one page is silently skipped. Those fail the read instead.
        # Connection errors are still retried: almost all happen before the
        # request is sent, and a reset after it reached the cluster is rare.
        client = config.connection.get_client(
            self.report,
            timeout=config.request_timeout_seconds,
            retry_on_timeout=False,
            retry_on_status=(),
            max_retries=config.max_retries,
        )
        try:
            # preserve_order keeps the scroll in sort order, at the cost of the
            # parallel-scroll optimisation, so it's only used when there is a sort.
            # The scroll keepalive must outlast downstream processing of one scroll
            # page (batch_size * matching shards); a slower page still fails, and is
            # reported. PIT + search_after would remove that limit.
            yield from scan(
                client,
                index=config.index,
                query=self.build_query(),
                size=config.batch_size,
                preserve_order=bool(config.field_mappings.timestamp),
                scroll=config.scroll_keepalive,
                request_timeout=config.request_timeout_seconds,
            )
        finally:
            client.close()

    def _lookup(self, record: Hit, path: str) -> Any:
        return lookup_path(record.get("_source") or {}, path)

    def _context_of(self, record: Hit) -> Optional[str]:
        # _id alone isn't unique when index is a pattern.
        return f"{record.get('_index')}/{record.get('_id')}"

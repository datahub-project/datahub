from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    platform_name,
    support_status,
)
from datahub.ingestion.source.elastic_search import (
    ElasticsearchSource,
    ElasticsearchSourceConfig,
)


@platform_name("OpenSearch", id="opensearch")
@support_status(SupportStatus.ALPHA)
class OpenSearchSource(ElasticsearchSource):
    """
    This plugin extracts the following from OpenSearch, including Amazon OpenSearch Service:

    - Metadata for indexes
    - Column types associated with each index field

    It is the Elasticsearch source emitting under the `opensearch` platform: the
    client, configuration and extraction are shared with the `elasticsearch` source.
    """

    def __init__(self, config: ElasticsearchSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.platform = "opensearch"

from typing import Any
from unittest.mock import create_autospec, patch

from opensearchpy.client.indices import IndicesClient

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.elastic_search import ElasticsearchSource
from datahub.ingestion.source.opensearch import OpenSearchSource
from datahub.ingestion.source.source_registry import source_registry
from datahub.metadata.schema_classes import SchemaMetadataClass


def test_opensearch_source_is_registered() -> None:
    assert source_registry.get("opensearch") is OpenSearchSource


def test_opensearch_platform_metadata() -> None:
    # get_platform_id / get_platform_name are added by @platform_name at runtime.
    assert OpenSearchSource.get_platform_id() == "opensearch"  # type: ignore[attr-defined]
    assert OpenSearchSource.get_platform_name() == "OpenSearch"  # type: ignore[attr-defined]
    # The parent keeps its own platform.
    assert ElasticsearchSource.get_platform_id() == "elasticsearch"  # type: ignore[attr-defined]


@patch("datahub.ingestion.source.elastic_search.OpenSearch")
def test_opensearch_emits_under_opensearch_platform(mock_opensearch: Any) -> None:
    client = mock_opensearch.return_value
    client.indices = create_autospec(IndicesClient, instance=True)
    client.indices.get_alias.return_value = {"orders_v1": {"aliases": {}}}
    client.indices.get.return_value = {
        "orders_v1": {
            "mappings": {"properties": {"order_id": {"type": "keyword"}}},
            "settings": {"index": {"number_of_shards": "1"}},
        }
    }

    source = OpenSearchSource.create(
        {"host": "localhost:9200", "platform_instance": "my-cluster"},
        PipelineContext(run_id="test"),
    )
    assert isinstance(source, OpenSearchSource)
    workunits = list(source.get_workunits_internal())

    mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
    ]
    dataset_urns = {mcp.entityUrn for mcp in mcps if mcp.entityUrn}
    assert dataset_urns == {
        "urn:li:dataset:(urn:li:dataPlatform:opensearch,my-cluster.orders_v1,PROD)"
    }
    schema = next(
        mcp.aspect for mcp in mcps if isinstance(mcp.aspect, SchemaMetadataClass)
    )
    assert schema.platform == "urn:li:dataPlatform:opensearch"

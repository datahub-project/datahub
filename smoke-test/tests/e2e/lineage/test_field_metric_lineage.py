import logging
from typing import Iterator, Tuple

import pytest

import datahub.metadata.schema_classes as models
from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataset_urn,
    make_schema_field_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from tests.e2e.utils import (
    delete_urns,
    execute_graphql,
    unique_suffix,
    wait_for_writes_to_sync,
    with_test_retry,
)
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.CATALOG)

FIELD = "revenue"

DATASET_FIELD_METRICS_QUERY = """
query($urn: String!) {
  dataset(urn: $urn) {
    upstreamMetrics {
      metrics { destination { urn } }
      fieldMetrics {
        field { urn path }
        metrics { destination { urn } }
      }
    }
  }
}
"""

UPSTREAM_LINEAGE_QUERY = """
query($input: SearchAcrossLineageInput!) {
  searchAcrossLineage(input: $input) {
    searchResults { entity { urn } }
  }
}
"""


@pytest.fixture
def field_metric_lineage(graph_client: DataHubGraph) -> Iterator[Tuple[str, str, str]]:
    suffix = unique_suffix()
    metric_urn = (
        f"urn:li:metric:({make_data_platform_urn('snowflake')},"
        f"my_db.my_schema_{suffix},total_revenue)"
    )
    dataset_urn = make_dataset_urn("snowflake", f"my_db.my_schema.orders_{suffix}")
    field_urn = make_schema_field_urn(dataset_urn, FIELD)
    metric_edge = models.EdgeClass(destinationUrn=metric_urn)
    mcps = [
        MetadataChangeProposalWrapper(
            entityUrn=metric_urn,
            aspect=models.MetricInfoClass(name="Total revenue"),
        ),
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=models.SchemaMetadataClass(
                schemaName="orders",
                platform=make_data_platform_urn("snowflake"),
                version=0,
                hash="",
                platformSchema=models.OtherSchemaClass(rawSchema=""),
                fields=[
                    models.SchemaFieldClass(
                        fieldPath=FIELD,
                        type=models.SchemaFieldDataTypeClass(models.NumberTypeClass()),
                        nativeDataType="NUMBER",
                    )
                ],
            ),
        ),
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=models.UpstreamMetricsClass(
                metrics=[metric_edge],
                fieldMetrics=[
                    models.FieldUpstreamMetricsClass(
                        field=field_urn, metrics=[metric_edge]
                    )
                ],
            ),
        ),
    ]
    try:
        for mcp in mcps:
            graph_client.emit(mcp)
        wait_for_writes_to_sync()
        yield metric_urn, dataset_urn, field_urn
    finally:
        try:
            delete_urns(graph_client, [dataset_urn, metric_urn])
        except Exception:
            logger.exception("Cleanup failed for %s", dataset_urn)


def test_field_metric_lineage_reaches_the_metric(
    auth_session, field_metric_lineage: Tuple[str, str, str]
) -> None:
    metric_urn, dataset_urn, field_urn = field_metric_lineage

    @with_test_retry()
    def assert_field_metrics() -> None:
        data = execute_graphql(
            auth_session, DATASET_FIELD_METRICS_QUERY, {"urn": dataset_urn}
        )
        field_metrics = data["data"]["dataset"]["upstreamMetrics"]["fieldMetrics"]
        assert field_metrics == [
            {
                "field": {"urn": field_urn, "path": FIELD},
                "metrics": [{"destination": {"urn": metric_urn}}],
            }
        ]

    @with_test_retry()
    def assert_column_lineage_reaches_metric() -> None:
        data = execute_graphql(
            auth_session,
            UPSTREAM_LINEAGE_QUERY,
            {
                "input": {
                    "urn": field_urn,
                    "direction": "UPSTREAM",
                    "types": ["METRIC"],
                    "query": "*",
                    "count": 10,
                }
            },
        )
        urns = {
            result["entity"]["urn"]
            for result in data["data"]["searchAcrossLineage"]["searchResults"]
        }
        assert metric_urn in urns

    assert_field_metrics()
    assert_column_lineage_reaches_metric()

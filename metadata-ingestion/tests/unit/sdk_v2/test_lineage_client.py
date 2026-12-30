import json
import pathlib
from typing import Dict, List, Optional, Sequence, Set, cast
from unittest import TestCase
from unittest.mock import Mock, patch

import pytest
import time_machine

import datahub.metadata.schema_classes as models
from datahub.errors import SdkUsageError
from datahub.sdk.main_client import DataHubClient
from datahub.sdk.search_filters import FilterDsl as F
from datahub.sql_parsing.sql_parsing_common import QueryType
from datahub.sql_parsing.sqlglot_lineage import (
    ColumnLineageInfo,
    ColumnRef,
    DownstreamColumnRef,
    SqlParsingResult,
)
from datahub.testing import mce_helpers

_GOLDEN_DIR = pathlib.Path(__file__).parent / "lineage_client_golden"
_GOLDEN_DIR.mkdir(exist_ok=True)


@pytest.fixture
def mock_graph() -> Mock:
    graph = Mock()

    return graph


@pytest.fixture
def client(mock_graph: Mock) -> DataHubClient:
    return DataHubClient(graph=mock_graph)


def assert_client_golden(
    client: DataHubClient, golden_path: pathlib.Path, ignore_paths: Sequence[str] = ()
) -> None:
    graph = client._graph
    mcps = graph.emit_mcps.call_args[0][0]  # type: ignore

    mce_helpers.check_goldens_stream(
        outputs=mcps,
        golden_path=golden_path,
        ignore_order=False,
        ignore_paths=ignore_paths,
    )


@pytest.mark.parametrize(
    "upstream_fields, downstream_fields, expected",
    [
        # Exact matches
        (
            {"id", "name", "email"},
            {"id", "name", "phone"},
            {"id": ["id"], "name": ["name"]},
        ),
        # Case insensitive matches
        (
            {"ID", "Name", "Email"},
            {"id", "name", "phone"},
            {"id": ["ID"], "name": ["Name"]},
        ),
        # Camel case to snake case
        (
            {"id", "user_id", "full_name"},
            {"id", "userId", "fullName"},
            {"id": ["id"], "userId": ["user_id"], "fullName": ["full_name"]},
        ),
        # Snake case to camel case
        (
            {"id", "userId", "fullName"},
            {"id", "user_id", "full_name"},
            {"id": ["id"], "user_id": ["userId"], "full_name": ["fullName"]},
        ),
        # Mixed matches
        (
            {"id", "customer_id", "user_name"},
            {"id", "customerId", "address"},
            {"id": ["id"], "customerId": ["customer_id"]},
        ),
        # Mixed matches with different casing
        (
            {"id", "customer_id", "userName", "address_id"},
            {"id", "customerId", "user_name", "user_address"},
            {"id": ["id"], "customerId": ["customer_id"], "user_name": ["userName"]},
        ),
    ],
)
def test_get_fuzzy_column_lineage(
    client: DataHubClient,
    upstream_fields: Set[str],
    downstream_fields: Set[str],
    expected: Dict[str, List[str]],
) -> None:
    result = client.lineage._get_fuzzy_column_lineage(
        cast(Set[str], upstream_fields),
        cast(Set[str], downstream_fields),
    )
    assert result == expected, f"Test failed: {result} != {expected}"


@pytest.mark.parametrize(
    "upstream_fields, downstream_fields, expected",
    [
        # Exact matches
        (
            {"id", "name", "email"},
            {"id", "name", "phone"},
            {"id": ["id"], "name": ["name"]},
        ),
        # No matches
        ({"col1", "col2", "col3"}, {"col4", "col5", "col6"}, {}),
        # Case mismatch (should match)
        (
            {"ID", "Name", "Email"},
            {"id", "name", "email"},
            {"id": ["ID"], "name": ["Name"], "email": ["Email"]},
        ),
    ],
)
def test_get_strict_column_lineage(
    client: DataHubClient,
    upstream_fields: Set[str],
    downstream_fields: Set[str],
    expected: Dict[str, List[str]],
) -> None:
    result = client.lineage._get_strict_column_lineage(
        cast(Set[str], upstream_fields),
        cast(Set[str], downstream_fields),
    )
    """Test the strict column lineage matching algorithm."""
    assert result == expected, f"Test failed: {result} != {expected}"


def test_infer_lineage_from_sql(client: DataHubClient) -> None:
    """Test adding lineage from SQL parsing with a golden file."""

    mock_result = SqlParsingResult(
        in_tables=["urn:li:dataset:(urn:li:dataPlatform:snowflake,orders,PROD)"],
        out_tables=[
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_summary,PROD)"
        ],
        query_type=QueryType.SELECT,
    )

    query_text = (
        "create table sales_summary as SELECT price, qty, unit_cost FROM orders"
    )

    with patch(
        "datahub.sql_parsing.sqlglot_lineage.create_lineage_sql_parsed_result",
        return_value=mock_result,
    ):
        client.lineage.infer_lineage_from_sql(
            query_text=query_text, platform="snowflake", env="PROD"
        )

    assert_client_golden(client, _GOLDEN_DIR / "test_lineage_from_sql_golden.json")


def test_infer_lineage_from_sql_with_multiple_upstreams(
    client: DataHubClient,
) -> None:
    """Test adding lineage for a dataset with multiple upstreams."""

    mock_result = SqlParsingResult(
        in_tables=[
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,products,PROD)",
        ],
        out_tables=[
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_summary,PROD)"
        ],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(
                    column="product_name",
                ),
                upstreams=[
                    ColumnRef(
                        table="urn:li:dataset:(urn:li:dataPlatform:snowflake,sales,PROD)",
                        column="product_name",
                    )
                ],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(
                    column="total_quantity",
                ),
                upstreams=[
                    ColumnRef(
                        table="urn:li:dataset:(urn:li:dataPlatform:snowflake,sales,PROD)",
                        column="quantity",
                    )
                ],
            ),
        ],
        query_type=QueryType.SELECT,
    )

    query_text = """
    CREATE TABLE sales_summary AS
    SELECT 
        p.product_name,
        SUM(s.quantity) as total_quantity,
    FROM sales s
    JOIN products p ON s.product_id = p.id
    GROUP BY p.product_name
    """

    with patch(
        "datahub.sql_parsing.sqlglot_lineage.create_lineage_sql_parsed_result",
        return_value=mock_result,
    ):
        client.lineage.infer_lineage_from_sql(
            query_text=query_text, platform="snowflake", env="PROD"
        )

    # Validate against golden file
    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_from_sql_multiple_upstreams_golden.json"
    )


def test_add_lineage_dataset_to_dataset_copy_basic(client: DataHubClient) -> None:
    """Test add_lineage method with dataset to dataset and various column lineage strategies."""
    upstream = "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)"
    downstream = "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table,PROD)"

    client.lineage.add_lineage(upstream=upstream, downstream=downstream)
    assert_client_golden(client, _GOLDEN_DIR / "test_lineage_copy_basic_golden.json")


def test_add_lineage_dataset_to_dataset_copy_custom_mapping(
    client: DataHubClient,
) -> None:
    upstream = "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)"
    downstream = "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table,PROD)"

    column_mapping = {"name": ["name", "full_name"]}
    client.lineage.add_lineage(
        upstream=upstream, downstream=downstream, column_lineage=column_mapping
    )
    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_custom_mapping_golden.json"
    )


def test_add_lineage_dataset_to_dataset_transform(client: DataHubClient) -> None:
    upstream = "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)"
    downstream = "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table,PROD)"
    transformation_text = (
        "SELECT user_id as userId, full_name as fullName FROM upstream_table"
    )
    column_mapping = {"userId": ["user_id"], "fullName": ["full_name"]}
    client.lineage.add_lineage(
        upstream=upstream,
        downstream=downstream,
        transformation_text=transformation_text,
        column_lineage=column_mapping,
    )
    assert_client_golden(client, _GOLDEN_DIR / "test_lineage_transform_golden.json")


def test_add_lineage_datajob_as_downstream(client: DataHubClient) -> None:
    """Test add_lineage method with datajob as downstream."""
    upstream_dataset = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"
    )
    upstream_datajob = (
        "urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),process_job)"
    )
    downstream_datajob = (
        "urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),process_job)"
    )

    client.lineage.add_lineage(upstream=upstream_dataset, downstream=downstream_datajob)
    client.lineage.add_lineage(upstream=upstream_datajob, downstream=downstream_datajob)

    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_datajob_as_downstream_golden.json"
    )


def test_add_lineage_dataset_as_downstream(client: DataHubClient) -> None:
    """Test add_lineage method with dataset as downstream."""
    upstream_dataset = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"
    )
    upstream_datajob = (
        "urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),process_job)"
    )
    downstream_dataset = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,target_table,PROD)"
    )

    client.lineage.add_lineage(upstream=upstream_dataset, downstream=downstream_dataset)
    client.lineage.add_lineage(upstream=upstream_datajob, downstream=downstream_dataset)

    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_dataset_as_downstream_golden.json"
    )


def test_add_lineage_dashboard_as_downstream(client: DataHubClient) -> None:
    """Test add_lineage method with dashboard as downstream."""
    upstream_dataset = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"
    )
    upstream_chart = "urn:li:chart:(urn:li:dataPlatform:snowflake,chart_id)"
    upstream_dashboard = "urn:li:dashboard:(urn:li:dataPlatform:snowflake,dashboard_id)"
    downstream_dashboard = (
        "urn:li:dashboard:(urn:li:dataPlatform:snowflake,dashboard_id)"
    )

    client.lineage.add_lineage(
        upstream=upstream_dataset, downstream=downstream_dashboard
    )
    client.lineage.add_lineage(upstream=upstream_chart, downstream=downstream_dashboard)
    client.lineage.add_lineage(
        upstream=upstream_dashboard, downstream=downstream_dashboard
    )

    assert_client_golden(
        client,
        _GOLDEN_DIR / "test_lineage_dashboard_as_downstream_golden.json",
        ["time"],
    )


def test_add_lineage_chart_as_downstream(client: DataHubClient) -> None:
    """Test add_lineage method with chart as downstream."""
    upstream_dataset = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"
    )
    downstream_chart = "urn:li:chart:(urn:li:dataPlatform:snowflake,chart_id)"

    client.lineage.add_lineage(upstream=upstream_dataset, downstream=downstream_chart)

    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_chart_as_downstream_golden.json", ["time"]
    )


def test_add_lineage_invalid_lineage_combination(client: DataHubClient) -> None:
    """Test add_lineage method with invalid upstream URN."""
    upstream_glossary_node = "urn:li:glossaryNode:something"
    downstream_dataset = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,target_table,PROD)"
    )
    upstream_dashboard = "urn:li:dashboard:(urn:li:dataPlatform:snowflake,dashboard_id)"
    downstream_chart = "urn:li:chart:(urn:li:dataPlatform:snowflake,chart_id)"
    downstream_datajob = (
        "urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),process_job)"
    )

    with pytest.raises(
        SdkUsageError,
        match="Unsupported entity type combination: glossaryNode -> dataset",
    ):
        client.lineage.add_lineage(
            upstream=upstream_glossary_node, downstream=downstream_dataset
        )

    with pytest.raises(
        SdkUsageError,
        match="Unsupported entity type combination: dashboard -> chart",
    ):
        client.lineage.add_lineage(
            upstream=upstream_dashboard, downstream=downstream_chart
        )

    with pytest.raises(
        SdkUsageError,
        match="Unsupported entity type combination: dashboard -> dataJob",
    ):
        client.lineage.add_lineage(
            upstream=upstream_dashboard, downstream=downstream_datajob
        )


def test_add_lineage_invalid_parameter_combinations(client: DataHubClient) -> None:
    """Test add_lineage method with invalid parameter combinations."""
    # Dataset to DataJob with column_lineage (not supported)
    with pytest.raises(
        SdkUsageError,
        match="Column lineage and query text are only applicable for dataset-to-dataset lineage",
    ):
        client.lineage.add_lineage(
            upstream="urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)",
            downstream="urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),process_job)",
            column_lineage={"target_col": ["source_col"]},
        )

    # Dataset to DataJob with transformation_text (not supported)
    with pytest.raises(
        SdkUsageError,
        match="Column lineage and query text are only applicable for dataset-to-dataset lineage",
    ):
        client.lineage.add_lineage(
            upstream="urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)",
            downstream="urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),process_job)",
            transformation_text="SELECT * FROM source_table",
        )

    # DataJob to Dataset with column_lineage (not supported)
    with pytest.raises(
        SdkUsageError,
        match="Column lineage and query text are only applicable for dataset-to-dataset lineage",
    ):
        client.lineage.add_lineage(
            upstream="urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),process_job)",
            downstream="urn:li:dataset:(urn:li:dataPlatform:snowflake,target_table,PROD)",
            column_lineage={"target_col": ["source_col"]},
        )


def test_get_lineage_basic(client: DataHubClient) -> None:
    """Test basic lineage retrieval with default parameters."""
    source_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"

    # Mock GraphQL response
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)",
                        "type": "DATASET",
                        "platform": {"name": "snowflake"},
                        "properties": {
                            "name": "upstream_table",
                            "description": "Upstream source table",
                        },
                    },
                    "degree": 1,
                }
            ],
        }
    }

    # Patch the GraphQL execution method
    with patch.object(
        client._graph, "execute_graphql", return_value=mock_response
    ) as execute:
        results = client.lineage.get_lineage(source_urn=source_urn)

    # Stripping lets one query run on servers without the Metric type; the
    # keys the results need must fail loudly instead of being stripped.
    kwargs = execute.call_args.kwargs
    assert kwargs["strip_unsupported_fields"] is True
    assert set(kwargs["required_fields"]) == {
        "scrollAcrossLineage.searchResults.entity.urn",
        "scrollAcrossLineage.searchResults.entity.type",
        "scrollAcrossLineage.searchResults.degree",
    }

    # Validate results
    assert len(results) == 1
    assert (
        results[0].urn
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)"
    )
    assert results[0].type == "DATASET"
    assert results[0].name == "upstream_table"
    assert results[0].platform == "snowflake"
    assert results[0].direction == "upstream"
    assert results[0].hops == 1


def test_get_lineage_with_entity_type_filters(client: DataHubClient) -> None:
    """Test lineage retrieval with entity type and platform filters."""
    source_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"

    # Mock GraphQL response with multiple entity types
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)",
                        "type": "DATASET",
                        "platform": {"name": "snowflake"},
                        "properties": {
                            "name": "upstream_table",
                            "description": "Upstream source table",
                        },
                    },
                    "degree": 1,
                },
            ],
        }
    }

    # Patch the GraphQL execution method to return results for multiple calls
    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(
            source_urn=source_urn,
            filter=F.entity_type("dataset"),
        )

    # Validate results
    assert len(results) == 1
    assert {r.type for r in results} == {"DATASET"}
    assert {r.platform for r in results} == {"snowflake"}


def test_get_lineage_downstream(client: DataHubClient) -> None:
    """Test downstream lineage retrieval."""
    source_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"

    # Mock GraphQL response for downstream lineage
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table,PROD)",
                        "type": "DATASET",
                        "properties": {
                            "name": "downstream_table",
                            "description": "Downstream target table",
                            "platform": {"name": "snowflake"},
                        },
                    },
                    "degree": 1,
                }
            ],
        }
    }

    # Patch the GraphQL execution method
    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(
            source_urn=source_urn,
            direction="downstream",
        )

    # Validate results
    assert len(results) == 1
    assert (
        results[0].urn
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table,PROD)"
    )
    assert results[0].direction == "downstream"


def test_get_lineage_multiple_hops(
    client: DataHubClient, caplog: pytest.LogCaptureFixture
) -> None:
    """Test lineage retrieval with multiple hops."""
    source_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"

    # Mock GraphQL response with multiple hops
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table1,PROD)",
                        "type": "DATASET",
                        "properties": {
                            "name": "upstream_table1",
                            "description": "First upstream table",
                            "platform": {"name": "snowflake"},
                        },
                    },
                    "degree": 1,
                },
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table2,PROD)",
                        "type": "DATASET",
                        "properties": {
                            "name": "upstream_table2",
                            "description": "Second upstream table",
                            "platform": {"name": "snowflake"},
                        },
                    },
                    "degree": 2,
                },
            ],
        }
    }

    # Patch the GraphQL execution method
    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(source_urn=source_urn, max_hops=2)

    # check warning if logged when max_hops > 2
    with (
        patch.object(client._graph, "execute_graphql", return_value=mock_response),
        caplog.at_level("WARNING"),
    ):
        client.lineage.get_lineage(source_urn=source_urn, max_hops=3)
        assert any(
            "the search will try to find the full lineage graph" in msg
            for msg in caplog.messages
        )

    # Validate results
    assert len(results) == 2
    assert results[0].hops == 1
    assert results[0].type == "DATASET"
    assert results[1].hops == 2
    assert results[1].type == "DATASET"


def test_get_lineage_no_results(client: DataHubClient) -> None:
    """Test lineage retrieval with no results."""
    source_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"

    # Mock GraphQL response with no results
    mock_response: Dict[str, Dict[str, Optional[List]]] = {
        "scrollAcrossLineage": {"nextScrollId": None, "searchResults": []}
    }

    # Patch the GraphQL execution method
    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(source_urn=source_urn)

    # Validate results
    assert len(results) == 0


def test_get_lineage_column_lineage_with_source_column(client: DataHubClient) -> None:
    """Test lineage retrieval with column lineage."""
    source_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)"
    source_column = "source_column"

    # Mock GraphQL response with column lineage
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)",
                        "type": "DATASET",
                        "platform": {"name": "snowflake"},
                        "properties": {
                            "name": "upstream_table",
                            "description": "Upstream source table",
                        },
                    },
                    "degree": 1,
                },
            ],
        }
    }

    # Patch the GraphQL execution method
    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(
            source_urn=source_urn,
            source_column=source_column,
        )

    # Validate results
    assert len(results) == 1
    assert (
        results[0].urn
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)"
    )


def test_get_lineage_column_lineage_with_schema_field_urn(
    client: DataHubClient,
) -> None:
    """Test lineage retrieval with column lineage."""
    source_urn = "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD),source_column)"

    # Mock GraphQL response with column lineage
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)",
                        "type": "DATASET",
                        "platform": {"name": "snowflake"},
                        "properties": {
                            "name": "upstream_table",
                            "description": "Upstream source table",
                        },
                    },
                    "degree": 1,
                },
            ],
        }
    }

    # Patch the GraphQL execution method
    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(
            source_urn=source_urn,
        )

    # Validate results
    assert len(results) == 1
    assert (
        results[0].urn
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,upstream_table,PROD)"
    )


def test_get_lineage_no_platform(client: DataHubClient) -> None:
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table1,PROD)",
                        "type": "DATASET",
                        "platform": None,
                        "properties": {
                            "name": "downstream_table",
                            "description": "Downstream target table",
                        },
                    },
                    "degree": 1,
                },
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table2,PROD)",
                        "type": "DATASET",
                        "dataPlatformInstance": None,
                        "properties": {
                            "name": "downstream_table",
                            "description": "Downstream target table",
                        },
                    },
                    "degree": 1,
                },
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table3,PROD)",
                        "type": "DATASET",
                        "platform": {"name": "snowflake"},
                        "properties": {
                            "name": "downstream_table",
                            "description": "Downstream target table",
                        },
                    },
                    "degree": 1,
                },
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table4,PROD)",
                        "type": "DATASET",
                        "dataPlatformInstance": {"platform": None},
                        "properties": {
                            "name": "downstream_table",
                            "description": "Downstream target table",
                        },
                    },
                    "degree": 1,
                },
            ],
        }
    }

    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(
            source_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,source_table,PROD)",
            direction="downstream",
        )
    results_urns = [result.urn for result in results]
    TestCase().assertCountEqual(
        results_urns,
        [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table4,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table3,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table2,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table1,PROD)",
        ],
    )


def test_get_lineage_with_chart_parented_schema_field(client: DataHubClient) -> None:
    """Column lineage reaching a chart-parented schema field must not fail.

    Regression test for https://github.com/datahub-project/datahub/issues/18964
    """
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:chart:(tableau,my_chart)",
                        "type": "CHART",
                        "platform": {"name": "tableau"},
                        "properties": {
                            "name": "my_chart",
                            "description": "Chart downstream of a dataset column",
                        },
                    },
                    "degree": 1,
                    "paths": [
                        {
                            "path": [
                                {
                                    "type": "SCHEMA_FIELD",
                                    "urn": "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,my_table,PROD),my_column)",
                                },
                                {
                                    "type": "SCHEMA_FIELD",
                                    "urn": "urn:li:schemaField:(urn:li:chart:(tableau,my_chart),my_column)",
                                },
                                {
                                    "type": "SCHEMA_FIELD",
                                    "urn": "urn:li:schemaField:(urn:li:dashboard:(looker,my_dashboard),my_column)",
                                },
                                {
                                    "type": "SCHEMA_FIELD",
                                    "urn": "urn:li:schemaField:(urn:li:someNewEntity:abc,my_column)",
                                },
                            ]
                        }
                    ],
                },
            ],
        }
    }

    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(
            source_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,my_table,PROD)",
            source_column="my_column",
            direction="downstream",
        )

    assert len(results) == 1
    paths = results[0].paths
    assert paths is not None
    assert len(paths) == 4
    assert paths[0].entity_name == "my_table"
    assert paths[0].column_name == "my_column"
    assert paths[1].entity_name == "my_chart"
    assert paths[1].column_name == "my_column"
    assert paths[2].entity_name == "my_dashboard"
    assert paths[2].column_name == "my_column"
    assert paths[3].entity_name == "abc"
    assert paths[3].column_name == "my_column"


def test_get_lineage_with_unparseable_schema_field_in_path(
    client: DataHubClient,
) -> None:
    """One unparseable path entry must not discard the whole lineage result."""
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:snowflake,downstream_table,PROD)",
                        "type": "DATASET",
                        "platform": {"name": "snowflake"},
                        "properties": {
                            "name": "downstream_table",
                            "description": "Downstream target table",
                        },
                    },
                    "degree": 1,
                    "paths": [
                        {
                            "path": [
                                {
                                    "type": "SCHEMA_FIELD",
                                    "urn": "urn:li:schemaField:(urn:li:chart:(tableau,),my_column)",
                                },
                                {
                                    "type": "SCHEMA_FIELD",
                                    "urn": "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,my_table,PROD),my_column)",
                                },
                            ]
                        }
                    ],
                },
            ],
        }
    }

    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(
            source_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,my_table,PROD)",
            source_column="my_column",
            direction="downstream",
        )

    assert len(results) == 1
    paths = results[0].paths
    assert paths is not None
    assert len(paths) == 1
    assert paths[0].entity_name == "my_table"
    assert paths[0].column_name == "my_column"


_METRIC = "urn:li:metric:(urn:li:dataPlatform:snowflake,db.sch.model,revenue)"
_PARENT_METRIC = "urn:li:metric:(urn:li:dataPlatform:snowflake,db.sch.model,orders)"
_ORDERS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.sch.orders,PROD)"
_CUSTOMERS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.sch.customers,PROD)"
_AMOUNT = f"urn:li:schemaField:({_ORDERS},amount)"
_CHART = "urn:li:chart:(looker,revenue_chart)"
_DASHBOARD = "urn:li:dashboard:(looker,revenue_dashboard)"
_DATAJOB = "urn:li:dataJob:(urn:li:dataFlow:(airflow,dag,PROD),task)"


_FROZEN_TIME = "2026-01-01 00:00:00"


def _emitted_patches(client: DataHubClient) -> List[Dict]:
    """The patch MCPs of the single emit_mcps call, as aspect name plus payload."""
    mcps = client._graph.emit_mcps.call_args[0][0]  # type: ignore
    return [
        {
            "entityUrn": mcp.entityUrn,
            "changeType": mcp.changeType,
            "aspectName": mcp.aspectName,
            "payload": json.loads(mcp.aspect.value),
        }
        for mcp in mcps
    ]


def _patched_urns(op: Dict) -> List[str]:
    return [p["path"] for p in op["payload"]["patch"]]


def test_add_lineage_dataset_to_metric_patches_one_edge(
    client: DataHubClient,
) -> None:
    client.lineage.add_lineage(upstream=_ORDERS, downstream=_METRIC)

    (op,) = _emitted_patches(client)
    assert op["entityUrn"] == _METRIC
    assert op["changeType"] == models.ChangeTypeClass.PATCH
    assert op["aspectName"] == "metricUpstreams"
    # Keyed by destinationUrn, so other edges stay and re-adding is idempotent.
    assert op["payload"]["arrayPrimaryKeys"] == {"datasetUpstreams": ["destinationUrn"]}
    assert _patched_urns(op) == [f"/datasetUpstreams/{_ORDERS}"]
    client._graph.get_aspect.assert_not_called()  # type: ignore


def test_add_lineage_column_to_metric_adds_parent_dataset_in_same_patch(
    client: DataHubClient,
) -> None:
    client.lineage.add_lineage(upstream=_AMOUNT, downstream=_METRIC)

    # One proposal: the server validates each one on its own and rejects a
    # column whose parent dataset is not upstream.
    (op,) = _emitted_patches(client)
    assert op["aspectName"] == "metricUpstreams"
    assert op["payload"]["arrayPrimaryKeys"] == {
        "datasetUpstreams": ["destinationUrn"],
        "fieldUpstreams": ["destinationUrn"],
    }
    assert _patched_urns(op) == [
        f"/datasetUpstreams/{_ORDERS}",
        f"/fieldUpstreams/{_AMOUNT.replace('/', '~1')}",
    ]


def test_add_lineage_metric_to_metric_patches_derived_from(
    client: DataHubClient,
) -> None:
    client.lineage.add_lineage(upstream=_PARENT_METRIC, downstream=_METRIC)

    (op,) = _emitted_patches(client)
    assert op["entityUrn"] == _METRIC
    assert op["aspectName"] == "metricRelationships"
    assert op["payload"]["arrayPrimaryKeys"] == {"derivedFrom": ["destinationUrn"]}
    assert _patched_urns(op) == [f"/derivedFrom/{_PARENT_METRIC}"]
    value = op["payload"]["patch"][0]["value"]
    assert value["created"] == value["lastModified"]


@pytest.mark.parametrize("consumer", [_CHART, _DASHBOARD, _ORDERS])
def test_add_lineage_metric_to_consumer_patches_upstream_metrics(
    client: DataHubClient, consumer: str
) -> None:
    client.lineage.add_lineage(upstream=_METRIC, downstream=consumer)

    (op,) = _emitted_patches(client)
    assert op["entityUrn"] == consumer
    assert op["aspectName"] == "upstreamMetrics"
    assert op["payload"]["arrayPrimaryKeys"] == {"metrics": ["destinationUrn"]}
    assert _patched_urns(op) == [f"/metrics/{_METRIC}"]


@pytest.mark.parametrize(
    "upstream, downstream",
    [(_ORDERS, _METRIC), (_PARENT_METRIC, _METRIC), (_METRIC, _CHART)],
    ids=["missing-metric", "missing-derived-metric", "missing-consumer"],
)
def test_add_lineage_to_missing_downstream_fails(
    client: DataHubClient, mock_graph: Mock, upstream: str, downstream: str
) -> None:
    mock_graph.exists.return_value = False

    with pytest.raises(SdkUsageError):
        client.lineage.add_lineage(upstream=upstream, downstream=downstream)
    mock_graph.emit_mcps.assert_not_called()


@pytest.mark.parametrize(
    "upstream, downstream",
    [(_METRIC, _DATAJOB), (_CHART, _METRIC), (_METRIC, _AMOUNT)],
)
def test_add_lineage_unsupported_metric_combination_fails(
    client: DataHubClient, mock_graph: Mock, upstream: str, downstream: str
) -> None:
    with pytest.raises(SdkUsageError):
        client.lineage.add_lineage(upstream=upstream, downstream=downstream)
    mock_graph.emit_mcps.assert_not_called()


def test_add_lineage_handler_error_is_not_reported_as_unsupported(
    client: DataHubClient, mock_graph: Mock
) -> None:
    # A KeyError inside a handler must surface, not turn into "unsupported".
    mock_graph.exists.side_effect = KeyError("boom")
    with pytest.raises(KeyError):
        client.lineage.add_lineage(upstream=_ORDERS, downstream=_METRIC)


@pytest.mark.parametrize(
    "upstream, downstream",
    [(_ORDERS, _METRIC), (_AMOUNT, _METRIC), (_METRIC, _ORDERS)],
)
@pytest.mark.parametrize(
    "extra",
    [{"column_lineage": True}, {"transformation_text": "SELECT amount FROM orders"}],
    ids=["column_lineage", "transformation_text"],
)
def test_add_lineage_metric_rejects_dataset_only_options(
    client: DataHubClient,
    mock_graph: Mock,
    upstream: str,
    downstream: str,
    extra: Dict[str, object],
) -> None:
    # Both options only apply to dataset-to-dataset lineage; a metric route
    # rejects them rather than silently dropping them.
    with pytest.raises(SdkUsageError):
        client.lineage.add_lineage(upstream=upstream, downstream=downstream, **extra)  # type: ignore[call-overload]
    mock_graph.emit_mcps.assert_not_called()


def test_get_lineage_metric_result_uses_info(client: DataHubClient) -> None:
    mock_response = {
        "scrollAcrossLineage": {
            "nextScrollId": None,
            "searchResults": [
                {
                    "entity": {
                        "urn": _METRIC,
                        "type": "METRIC",
                        "platform": {"name": "snowflake"},
                        "info": {"name": "Revenue", "description": "Total revenue"},
                    },
                    "degree": 1,
                }
            ],
        }
    }
    with patch.object(client._graph, "execute_graphql", return_value=mock_response):
        results = client.lineage.get_lineage(source_urn=_ORDERS, direction="downstream")

    assert results[0].type == "METRIC"
    assert results[0].name == "Revenue"
    assert results[0].platform == "snowflake"


@time_machine.travel(_FROZEN_TIME, tick=False)
def test_add_lineage_dataset_to_metric_golden(client: DataHubClient) -> None:
    client.lineage.add_lineage(upstream=_ORDERS, downstream=_METRIC)

    # Only the new edge is in the patch; edges already on the server are untouched.
    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_dataset_to_metric_golden.json"
    )


@time_machine.travel(_FROZEN_TIME, tick=False)
def test_add_lineage_column_to_metric_golden(client: DataHubClient) -> None:
    client.lineage.add_lineage(upstream=_AMOUNT, downstream=_METRIC)

    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_column_to_metric_golden.json"
    )


@time_machine.travel(_FROZEN_TIME, tick=False)
def test_add_lineage_metric_to_metric_golden(client: DataHubClient) -> None:
    client.lineage.add_lineage(upstream=_PARENT_METRIC, downstream=_METRIC)

    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_metric_to_metric_golden.json"
    )


@time_machine.travel(_FROZEN_TIME, tick=False)
def test_add_lineage_metric_to_chart_golden(client: DataHubClient) -> None:
    client.lineage.add_lineage(upstream=_METRIC, downstream=_CHART)

    assert_client_golden(
        client, _GOLDEN_DIR / "test_lineage_metric_to_chart_golden.json"
    )

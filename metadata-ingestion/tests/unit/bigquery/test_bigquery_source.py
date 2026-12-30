import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Optional, Tuple, cast
from unittest.mock import MagicMock, Mock, patch

import pytest
import time_machine
from google.api_core.exceptions import (
    BadRequest,
    Forbidden,
    GoogleAPICallError,
    NotFound,
)
from google.cloud.bigquery.table import Row, TableListItem
from google.rpc.error_details_pb2 import ErrorInfo
from pydantic import ValidationError

from datahub.configuration.common import AllowDenyPattern
from datahub.configuration.time_window_config import BucketDuration
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.agent.introspect import declares_qualifier
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.source.bigquery_v2.bigquery import BigqueryV2Source
from datahub.ingestion.source.bigquery_v2.bigquery_audit import (
    _BIGQUERY_DEFAULT_SHARDED_TABLE_REGEX,
    BigQueryShardPatternMatcher,
    BigqueryTableIdentifier,
    BigQueryTableRef,
)
from datahub.ingestion.source.bigquery_v2.bigquery_config import (
    BigQueryUsageConfig,
    BigQueryV2Config,
)
from datahub.ingestion.source.bigquery_v2.bigquery_connection import (
    BigQueryConnectionConfig,
)
from datahub.ingestion.source.bigquery_v2.bigquery_queries import (
    BigQueryQueriesSourceConfig,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import BigQueryV2Report
from datahub.ingestion.source.bigquery_v2.bigquery_schema import (
    _LIST_TABLES_PAGE_SIZE,
    BigqueryColumn,
    BigqueryDataset,
    BigqueryProject,
    BigQuerySchemaApi,
    BigqueryTable,
    BigqueryTableSnapshot,
    BigqueryView,
    ExternalTableOptions,
    ShardedTableStats,
    get_projects,
)
from datahub.ingestion.source.bigquery_v2.bigquery_schema_gen import (
    BigQuerySchemaGenerator,
    calculate_dynamic_batch_size,
    is_shard_newer,
)
from datahub.ingestion.source.bigquery_v2.bigquery_sharing import (
    BigQuerySharingHandler,
)
from datahub.ingestion.source.bigquery_v2.lineage import (
    LineageEdge,
    LineageEdgeColumnMapping,
)
from datahub.ingestion.source.bigquery_v2.queries import (
    BigqueryQuery,
    BigqueryTableType,
)
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stateful_ingestion_base import StateProviderWrapper
from datahub.metadata.com.linkedin.pegasus2avro.dataset import ViewProperties
from datahub.metadata.schema_classes import (
    ContainerClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    GlobalTagsClass,
    MetadataChangeProposalClass,
    SchemaMetadataClass,
    StatusClass,
    SubTypesClass,
    TagAssociationClass,
    TimeStampClass,
    UpstreamLineageClass,
)
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from datahub.utilities.file_backed_collections import FileBackedDict
from tests.unit.bigquery.conftest import PROJECT, as_mock, make_source
from tests.unit.bigquery.query_result_fakes import FakeResultPage

FROZEN_TIME = "2022-02-03 07:00:00"


def test_bigquery_uri():
    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
        }
    )
    assert config.get_sql_alchemy_url() == "bigquery://"


def test_bigquery_uri_on_behalf():
    config = BigQueryV2Config.model_validate(
        {"project_id": "test-project", "project_on_behalf": "test-project-on-behalf"}
    )
    assert config.get_sql_alchemy_url() == "bigquery://test-project-on-behalf"


def test_bigquery_dataset_pattern():
    config = BigQueryV2Config.model_validate(
        {
            "dataset_pattern": {
                "allow": [
                    "test-dataset",
                    "test-project.test-dataset",
                    ".*test-dataset",
                ],
                "deny": [
                    "^test-dataset-2$",
                    "project\\.second_dataset",
                ],
            },
        }
    )
    assert config.dataset_pattern.allow == [
        r".*\.test-dataset",
        r"test-project.test-dataset",
        r".*test-dataset",
    ]
    assert config.dataset_pattern.deny == [
        r"^.*\.test-dataset-2$",
        r"project\.second_dataset",
    ]

    config = BigQueryV2Config.model_validate(
        {
            "dataset_pattern": {
                "allow": [
                    "test-dataset",
                    "test-project.test-dataset",
                    ".*test-dataset",
                ],
                "deny": [
                    "^test-dataset-2$",
                    "project\\.second_dataset",
                ],
            },
            "match_fully_qualified_names": False,
        }
    )
    assert config.dataset_pattern.allow == [
        r"test-dataset",
        r"test-project.test-dataset",
        r".*test-dataset",
    ]
    assert config.dataset_pattern.deny == [
        r"^test-dataset-2$",
        r"project\.second_dataset",
    ]


@patch(
    "datahub.ingestion.source.bigquery_v2.bigquery_connection.service_account.Credentials.from_service_account_info"
)
def test_bigquery_explicit_credentials_built(mock_from_sa_info):
    """Explicit credentials are built from service account info for thread safety."""
    sentinel_creds = MagicMock()
    mock_from_sa_info.return_value = sentinel_creds

    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
            "credential": {
                "project_id": "test-project",
                "private_key_id": "test-private-key",
                "private_key": "random_private_key",
                "client_email": "test@acryl.io",
                "client_id": "test_client-id",
            },
        }
    )

    mock_from_sa_info.assert_called_once()
    assert config._credentials is sentinel_creds


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_with_project_ids(
    get_projects_client,
    get_bq_client_mock,
):
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    config = BigQueryV2Config.model_validate(
        {
            "project_ids": ["test-1", "test-2"],
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test1"))
    assert get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    ) == [
        BigqueryProject("test-1", "test-1"),
        BigqueryProject("test-2", "test-2"),
    ]
    assert client_mock.list_projects.call_count == 0

    config = BigQueryV2Config.model_validate(
        {"project_ids": ["test-1", "test-2"], "project_id": "test-3"}
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test2"))
    assert get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    ) == [
        BigqueryProject("test-1", "test-1"),
        BigqueryProject("test-2", "test-2"),
    ]
    assert client_mock.list_projects.call_count == 0


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_with_project_ids_overrides_project_id_pattern(
    get_projects_client,
    get_bigquery_client,
):
    config = BigQueryV2Config.model_validate(
        {
            "project_ids": ["test-project", "test-project-2"],
            "project_id_pattern": {"deny": ["^test-project$"]},
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    projects = get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    )
    assert projects == [
        BigqueryProject(id="test-project", name="test-project"),
        BigqueryProject(id="test-project-2", name="test-project-2"),
    ]


def test_platform_instance_config_always_none():
    config = BigQueryV2Config.model_validate(
        {"include_data_platform_instance": True, "platform_instance": "something"}
    )
    assert config.platform_instance is None

    config = BigQueryV2Config.model_validate(
        dict(platform_instance="something", project_id="project_id")
    )
    assert config.project_ids == ["project_id"]
    assert config.platform_instance is None


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_dataplatform_instance_aspect_returns_project_id(
    get_projects_client,
    get_bq_client_mock,
):
    project_id = "project_id"
    expected_instance = (
        f"urn:li:dataPlatformInstance:(urn:li:dataPlatform:bigquery,{project_id})"
    )

    config = BigQueryV2Config.model_validate({"include_data_platform_instance": True})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    data_platform_instance = schema_gen.get_dataplatform_instance_aspect(
        "urn:li:test", project_id
    )
    metadata = data_platform_instance.metadata

    assert isinstance(metadata, MetadataChangeProposalWrapper)
    assert isinstance(metadata.aspect, DataPlatformInstanceClass)
    assert metadata.aspect.instance == expected_instance


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_dataplatform_instance_default_no_instance(
    get_projects_client,
    get_bq_client_mock,
):
    config = BigQueryV2Config.model_validate({})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    data_platform_instance = schema_gen.get_dataplatform_instance_aspect(
        "urn:li:test", "project_id"
    )
    metadata = data_platform_instance.metadata

    assert isinstance(metadata, MetadataChangeProposalWrapper)
    assert isinstance(metadata.aspect, DataPlatformInstanceClass)
    assert metadata.aspect.instance is None


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_with_single_project_id(
    get_projects_client,
    get_bq_client_mock,
):
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    config = BigQueryV2Config.model_validate({"project_id": "test-3"})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test1"))
    assert get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    ) == [
        BigqueryProject("test-3", "test-3"),
    ]
    assert client_mock.list_projects.call_count == 0


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_by_list(get_projects_client, get_bigquery_client):
    client_mock = MagicMock()
    get_bigquery_client.return_value = client_mock

    first_page = MagicMock()
    first_page.__iter__.return_value = iter(
        [
            SimpleNamespace(project_id="test-1", friendly_name="one"),
            SimpleNamespace(project_id="test-2", friendly_name="two"),
        ]
    )
    first_page.next_page_token = "token1"

    second_page = MagicMock()
    second_page.__iter__.return_value = iter(
        [
            SimpleNamespace(project_id="test-3", friendly_name="three"),
            SimpleNamespace(project_id="test-4", friendly_name="four"),
        ]
    )
    second_page.next_page_token = None

    client_mock.list_projects.side_effect = [first_page, second_page]

    config = BigQueryV2Config.model_validate({})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test1"))
    assert get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    ) == [
        BigqueryProject("test-1", "one"),
        BigqueryProject("test-2", "two"),
        BigqueryProject("test-3", "three"),
        BigqueryProject("test-4", "four"),
    ]
    assert client_mock.list_projects.call_count == 2


@patch.object(BigQuerySchemaApi, "get_projects")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_filter_by_pattern(
    get_projects_client, get_bq_client_mock, get_projects_mock
):
    get_projects_mock.return_value = [
        BigqueryProject("test-project", "Test Project"),
        BigqueryProject("test-project-2", "Test Project 2"),
    ]

    config = BigQueryV2Config.model_validate(
        {"project_id_pattern": {"deny": ["^test-project$"]}}
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    projects = get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    )
    assert projects == [
        BigqueryProject(id="test-project-2", name="Test Project 2"),
    ]


@patch.object(BigQuerySchemaApi, "get_projects")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_list_empty(
    get_projects_client, get_bq_client_mock, get_projects_mock
):
    get_projects_mock.return_value = []

    config = BigQueryV2Config.model_validate(
        {"project_id_pattern": {"deny": ["^test-project$"]}}
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    projects = get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    )
    assert len(source.report.failures) == 1
    assert projects == []


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_list_failure(
    get_projects_client: MagicMock,
    get_bq_client_mock: MagicMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    error_str = "my error"
    bq_client_mock = MagicMock()
    get_bq_client_mock.return_value = bq_client_mock
    bq_client_mock.list_projects.side_effect = GoogleAPICallError(error_str)

    config = BigQueryV2Config.model_validate(
        {"project_id_pattern": {"deny": ["^test-project$"]}}
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    caplog.clear()
    with caplog.at_level(logging.ERROR):
        projects = get_projects(
            source.bq_schema_extractor.schema_api,
            source.report,
            source.filters,
        )
        assert len(caplog.records) == 2
        assert error_str in caplog.records[0].msg
    assert len(source.report.failures) == 1
    assert projects == []


@patch.object(BigQuerySchemaApi, "get_projects")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_list_fully_filtered(
    get_projects_mock, get_bq_client_mock, get_projects_client
):
    get_projects_mock.return_value = [BigqueryProject("test-project", "Test Project")]

    config = BigQueryV2Config.model_validate(
        {"project_id_pattern": {"deny": ["^test-project$"]}}
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    projects = get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    )
    assert len(source.report.failures) == 0
    assert projects == []


@pytest.fixture
def bigquery_table() -> BigqueryTable:
    now = datetime.now(tz=timezone.utc)
    return BigqueryTable(
        name="table1",
        comment="comment1",
        created=now,
        last_altered=now,
        size_in_bytes=2400,
        rows_count=2,
        expires=now - timedelta(days=10),
        labels={"data_producer_owner_email": "games_team-nytimes_com"},
        num_partitions=1,
        max_partition_id="1",
        max_shard_id="1",
        active_billable_bytes=2400,
        long_term_billable_bytes=2400,
    )


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_gen_table_dataset_workunits(
    get_projects_client, get_bq_client_mock, bigquery_table
):
    project_id = "test-project"
    dataset_name = "test-dataset"
    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
            "capture_table_label_as_tag": True,
        }
    )
    source: BigqueryV2Source = BigqueryV2Source(
        config=config, ctx=PipelineContext(run_id="test")
    )
    schema_gen = source.bq_schema_extractor

    gen = schema_gen.gen_table_dataset_workunits(
        bigquery_table, [], project_id, dataset_name
    )
    mcps = list(gen)

    # Helper function to find MCP by aspect type
    def find_mcp_by_aspect(aspect_type):
        return next(
            mcp  # type: ignore
            for mcp in mcps
            if isinstance(mcp.metadata.aspect, aspect_type)  # type: ignore
        )

    # Assert StatusClass
    status_mcp = find_mcp_by_aspect(StatusClass)
    assert status_mcp.metadata.aspect.removed is False

    # Assert SchemaMetadataClass
    schema_mcp = find_mcp_by_aspect(SchemaMetadataClass)
    assert (
        schema_mcp.metadata.aspect.schemaName
        == f"{project_id}.{dataset_name}.{bigquery_table.name}"
    )
    assert schema_mcp.metadata.aspect.fields == []

    # Assert DatasetPropertiesClass
    dataset_props_mcp = find_mcp_by_aspect(DatasetPropertiesClass)
    assert dataset_props_mcp.metadata.aspect.name == bigquery_table.name
    assert (
        dataset_props_mcp.metadata.aspect.qualifiedName
        == f"{project_id}.{dataset_name}.{bigquery_table.name}"
    )
    assert dataset_props_mcp.metadata.aspect.description == bigquery_table.comment
    assert dataset_props_mcp.metadata.aspect.created == TimeStampClass(
        time=int(bigquery_table.created.timestamp() * 1000)
    )
    assert dataset_props_mcp.metadata.aspect.lastModified == TimeStampClass(
        time=int(bigquery_table.last_altered.timestamp() * 1000)
    )
    assert dataset_props_mcp.metadata.aspect.tags == []

    expected_custom_properties = {
        "expiration_date": str(bigquery_table.expires),
        "size_in_bytes": str(bigquery_table.size_in_bytes),
        "billable_bytes_active": str(bigquery_table.active_billable_bytes),
        "billable_bytes_long_term": str(bigquery_table.long_term_billable_bytes),
        "number_of_partitions": str(bigquery_table.num_partitions),
        "max_partition_id": str(bigquery_table.max_partition_id),
        "is_partitioned": "True",
        "max_shard_id": str(bigquery_table.max_shard_id),
        "is_sharded": "True",
    }
    assert (
        dataset_props_mcp.metadata.aspect.customProperties == expected_custom_properties
    )

    # Assert GlobalTagsClass
    global_tags_mcp = find_mcp_by_aspect(GlobalTagsClass)
    assert global_tags_mcp.metadata.aspect.tags == [
        TagAssociationClass(
            "urn:li:tag:data_producer_owner_email:games_team-nytimes_com"
        )
    ]

    # Assert ContainerClass
    container_mcp = find_mcp_by_aspect(ContainerClass)
    assert container_mcp is not None

    # Assert DataPlatformInstanceClass
    data_platform_instance_mcp = find_mcp_by_aspect(DataPlatformInstanceClass)
    assert data_platform_instance_mcp is not None

    # Assert SubTypesClass
    sub_types_mcp = find_mcp_by_aspect(SubTypesClass)
    assert sub_types_mcp.metadata.aspect.typeNames[1] == DatasetSubTypes.TABLE

    # Ensure all MCPs were checked
    # TODO: Test for PlatformResource MCPs as well
    assert len(mcps) >= 7


def _query_result(items: list[Any]) -> MagicMock:
    rows = MagicMock()
    rows.total_rows = len(items)
    rows.pages = [FakeResultPage(items)]
    return rows


@time_machine.travel(FROZEN_TIME, tick=False)
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_datasets_for_project_id_with_timestamps(
    get_projects_client, get_bq_client_mock
):
    project_id = "test-project"
    frozen_time = datetime.now(tz=timezone.utc)

    # Mock the BigQuery client
    mock_bq_client = MagicMock()
    get_bq_client_mock.return_value = mock_bq_client

    # Mock dataset list items (what list_datasets returns)
    mock_dataset_list_item1 = MagicMock()
    mock_dataset_list_item1.dataset_id = "dataset1"
    mock_dataset_list_item1.labels = {"env": "test"}
    mock_dataset_list_item1._properties = {"location": "US", "type": "LINKED"}

    mock_dataset_list_item2 = MagicMock()
    mock_dataset_list_item2.dataset_id = "dataset2"
    mock_dataset_list_item2.labels = {"env": "prod"}
    mock_dataset_list_item2._properties = {"location": "EU"}

    # Mock INFORMATION_SCHEMA query results (grouped by location)
    mock_row_dataset1 = MagicMock()
    mock_row_dataset1.table_schema = "dataset1"
    mock_row_dataset1.comment = "Test dataset 1"
    mock_row_dataset1.created = frozen_time
    mock_row_dataset1.last_altered = frozen_time + timedelta(hours=1)

    mock_row_dataset2 = MagicMock()
    mock_row_dataset2.table_schema = "dataset2"
    mock_row_dataset2.comment = None  # Test missing description
    mock_row_dataset2.created = None  # Test missing created timestamp
    mock_row_dataset2.last_altered = None  # Test missing modified timestamp

    # Configure mocks
    mock_bq_client.list_datasets.return_value = [
        mock_dataset_list_item1,
        mock_dataset_list_item2,
    ]

    # Mock query to return appropriate results based on location
    def mock_query(query, location=None, job_retry=None):
        mock_job = MagicMock()
        if location == "US":
            mock_job.result.return_value = _query_result([mock_row_dataset1])
        elif location == "EU":
            mock_job.result.return_value = _query_result([mock_row_dataset2])
        else:
            mock_job.result.return_value = _query_result([])
        return mock_job

    mock_bq_client.query.side_effect = mock_query

    # Create BigQuerySchemaApi instance
    config = BigQueryV2Config.model_validate({"project_id": project_id})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_api = source.bq_schema_extractor.schema_api

    # Call the method
    result = schema_api.get_datasets_for_project_id(project_id)

    # Assert correct number of datasets returned
    assert len(result) == 2

    # Assert first dataset
    dataset1 = result[0]
    assert dataset1.name == "dataset1"
    assert dataset1.labels == {"env": "test"}
    assert dataset1.location == "US"
    assert dataset1.comment == "Test dataset 1"
    assert dataset1.created == frozen_time
    assert dataset1.last_altered == frozen_time + timedelta(hours=1)
    # Dataset.type is only reachable through the raw datasets.list payload, because
    # google-cloud-bigquery exposes no property for it on DatasetListItem.
    assert dataset1.type == "LINKED"

    # Assert second dataset (with missing timestamps)
    dataset2 = result[1]
    assert dataset2.name == "dataset2"
    assert dataset2.labels == {"env": "prod"}
    assert dataset2.location == "EU"
    assert dataset2.comment is None
    # This mock omits "type" entirely, standing in for a client version that stops
    # returning the field. It must parse as None rather than raise, because every
    # dataset would otherwise read as non-linked with no signal that anything changed.
    assert dataset2.type is None
    # The counter is that signal, so assert it moved for exactly the one dataset
    # missing the field. Without it the compatibility branch is silent.
    assert schema_api.report.num_datasets_missing_type == 1
    assert dataset2.created is None
    assert dataset2.last_altered is None

    # Verify query was called for each location (US and EU)
    assert mock_bq_client.query.call_count == 2

    # Verify list_datasets was called once
    mock_bq_client.list_datasets.assert_called_once_with(project_id, max_results=None)


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_simple_upstream_table_generation(get_bq_client_mock, get_projects_client):
    a: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="a"
        )
    )
    b: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="b"
        )
    )

    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    lineage_metadata = {
        str(a): {
            LineageEdge(
                table=str(b), auditStamp=datetime.now(), column_mapping=frozenset()
            )
        }
    }
    upstreams = source.lineage_extractor.get_upstream_tables(a, lineage_metadata)

    assert len(upstreams) == 1
    assert list(upstreams)[0].table == str(b)


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_upstream_table_generation_with_temporary_table_without_temp_upstream(
    get_bq_client_mock,
    get_projects_client,
):
    a: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="a"
        )
    )
    b: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="_temp-dataset", table="b"
        )
    )

    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))

    lineage_metadata = {
        str(a): {
            LineageEdge(
                table=str(b), auditStamp=datetime.now(), column_mapping=frozenset()
            )
        }
    }
    upstreams = source.lineage_extractor.get_upstream_tables(a, lineage_metadata)
    assert list(upstreams) == []


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_upstream_table_column_lineage_with_temp_table(
    get_bq_client_mock, get_projects_client
):
    from datahub.ingestion.api.common import PipelineContext

    a: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="a"
        )
    )
    b: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="_temp-dataset", table="b"
        )
    )
    c: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="c"
        )
    )

    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
        }
    )

    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    lineage_metadata = {
        str(a): {
            LineageEdge(
                table=str(b),
                auditStamp=datetime.now(),
                column_mapping=frozenset(
                    [
                        LineageEdgeColumnMapping(
                            "a_col1", in_columns=frozenset(["b_col2", "b_col3"])
                        )
                    ]
                ),
                column_confidence=0.8,
            )
        },
        str(b): {
            LineageEdge(
                table=str(c),
                auditStamp=datetime.now(),
                column_mapping=frozenset(
                    [
                        LineageEdgeColumnMapping(
                            "b_col2", in_columns=frozenset(["c_col1", "c_col2"])
                        ),
                        LineageEdgeColumnMapping(
                            "b_col3", in_columns=frozenset(["c_col2", "c_col3"])
                        ),
                    ]
                ),
                column_confidence=0.7,
            )
        },
    }
    upstreams = source.lineage_extractor.get_upstream_tables(a, lineage_metadata)
    assert len(upstreams) == 1

    upstream = list(upstreams)[0]
    assert upstream.table == str(c)
    assert upstream.column_mapping == frozenset(
        [
            LineageEdgeColumnMapping(
                "a_col1", in_columns=frozenset(["c_col1", "c_col2", "c_col3"])
            )
        ]
    )
    assert upstream.column_confidence == 0.7


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_upstream_table_generation_with_temporary_table_with_multiple_temp_upstream(
    get_bq_client_mock, get_projects_client
):
    a: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="a"
        )
    )
    b: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="_temp-dataset", table="b"
        )
    )
    c: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="c"
        )
    )
    d: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="_test-dataset", table="d"
        )
    )
    e: BigQueryTableRef = BigQueryTableRef(
        BigqueryTableIdentifier(
            project_id="test-project", dataset="test-dataset", table="e"
        )
    )

    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    lineage_metadata = {
        str(a): {
            LineageEdge(
                table=str(b), auditStamp=datetime.now(), column_mapping=frozenset()
            )
        },
        str(b): {
            LineageEdge(
                table=str(c), auditStamp=datetime.now(), column_mapping=frozenset()
            ),
            LineageEdge(
                table=str(d), auditStamp=datetime.now(), column_mapping=frozenset()
            ),
        },
        str(d): {
            LineageEdge(
                table=str(e), auditStamp=datetime.now(), column_mapping=frozenset()
            )
        },
    }
    upstreams = source.lineage_extractor.get_upstream_tables(a, lineage_metadata)
    sorted_list = list(upstreams)
    sorted_list.sort()
    assert sorted_list[0].table == str(c)
    assert sorted_list[1].table == str(e)


@patch.object(BigQuerySchemaApi, "get_tables_for_dataset")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_table_processing_logic(
    get_projects_client, get_bq_client_mock, data_dictionary_mock
):
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
        }
    )

    tableListItems = [
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "test-table",
                }
            }
        ),
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "test-sharded-table_20220102",
                }
            }
        ),
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "test-sharded-table_20210101",
                }
            }
        ),
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "test-sharded-table_20220101",
                }
            }
        ),
    ]

    client_mock.list_tables.return_value = tableListItems
    data_dictionary_mock.get_tables_for_dataset.return_value = None

    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    _ = list(
        schema_gen.get_tables_for_dataset(
            project_id="test-project", dataset=BigqueryDataset("test-dataset")
        )
    )

    assert data_dictionary_mock.call_count == 1

    # args only available from python 3.8 and that's why call_args_list is sooo ugly
    tables: Dict[str, TableListItem] = data_dictionary_mock.call_args_list[0][0][
        2
    ]  # alternatively
    for table in tables:
        assert table in ["test-table", "test-sharded-table_20220102"]


@patch.object(BigQuerySchemaApi, "get_tables_for_dataset")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_table_processing_logic_date_named_tables(
    get_projects_client, get_bq_client_mock, data_dictionary_mock
):
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    # test that tables with date names are processed correctly
    config = BigQueryV2Config.model_validate(
        {
            "project_id": "test-project",
        }
    )

    tableListItems = [
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "test-table",
                }
            }
        ),
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "20220102",
                }
            }
        ),
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "20210101",
                }
            }
        ),
        TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": "20220103",
                }
            }
        ),
    ]

    client_mock.list_tables.return_value = tableListItems
    data_dictionary_mock.get_tables_for_dataset.return_value = None

    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    _ = list(
        schema_gen.get_tables_for_dataset(
            project_id="test-project", dataset=BigqueryDataset("test-dataset")
        )
    )

    assert data_dictionary_mock.call_count == 1

    # args only available from python 3.8 and that's why call_args_list is sooo ugly
    tables: Dict[str, TableListItem] = data_dictionary_mock.call_args_list[0][0][
        2
    ]  # alternatively
    for table in tables:
        assert tables[table].table_id in ["test-table", "20220103"]


@patch.object(BigQuerySchemaApi, "get_tables_for_dataset")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_table_processing_logic_date_suffixed_copies_of_a_real_table(
    get_projects_client, get_bq_client_mock, data_dictionary_mock
):
    """Date-suffixed tables sitting beside an un-suffixed table of the same name are
    one-off copies, not a sharded set. Collapsing them would land several physically
    different tables on a single URN, so the copies are dropped instead."""
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    config = BigQueryV2Config.model_validate({"project_id": "test-project"})

    def _item(table_id: str) -> TableListItem:
        return TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": table_id,
                }
            }
        )

    client_mock.list_tables.return_value = [
        _item("my-table"),
        _item("my-table_20251120"),
        _item("my-table_20251121"),
        # A genuine sharded set in the same dataset must keep collapsing.
        _item("my-sharded-table_20251120"),
        _item("my-sharded-table_20251121"),
    ]
    data_dictionary_mock.get_tables_for_dataset.return_value = None

    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    _ = list(
        schema_gen.get_tables_for_dataset(
            project_id="test-project", dataset=BigqueryDataset("test-dataset")
        )
    )

    tables: Dict[str, TableListItem] = data_dictionary_mock.call_args_list[0][0][2]

    assert sorted(tables) == ["my-sharded-table_20251121", "my-table"]
    assert source.report.num_sharded_tables_scanned == 4
    assert source.report.num_sharded_tables_deduped == 2
    # Counts both skipped copies, not the one family they belong to.
    assert source.report.num_sharded_tables_shadowed_by_base_table == 2


@patch.object(BigQuerySchemaApi, "get_tables_for_dataset")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_date_suffixed_copies_kept_without_legacy_sharded_table_support(
    get_projects_client, get_bq_client_mock, data_dictionary_mock
):
    """With enable_legacy_sharded_table_support disabled a shard keeps a `_yyyymmdd`
    suffix in its URN, so it does not collide with the un-suffixed table and there is
    no reason to drop it."""
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    config = BigQueryV2Config.model_validate(
        {"project_id": "test-project", "enable_legacy_sharded_table_support": False}
    )

    def _item(table_id: str) -> TableListItem:
        return TableListItem(
            {
                "tableReference": {
                    "projectId": "test-project",
                    "datasetId": "test-dataset",
                    "tableId": table_id,
                }
            }
        )

    client_mock.list_tables.return_value = [
        _item("my-table"),
        _item("my-table_20251120"),
        _item("my-table_20251121"),
    ]
    data_dictionary_mock.get_tables_for_dataset.return_value = None

    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    _ = list(
        schema_gen.get_tables_for_dataset(
            project_id="test-project", dataset=BigqueryDataset("test-dataset")
        )
    )

    tables: Dict[str, TableListItem] = data_dictionary_mock.call_args_list[0][0][2]

    assert sorted(tables) == ["my-table", "my-table_20251121"]
    assert source.report.num_sharded_tables_shadowed_by_base_table == 0


def create_row(d: Dict[str, Any]) -> Row:
    values = []
    field_to_index = {}
    for i, (k, v) in enumerate(d.items()):
        field_to_index[k] = i
        values.append(v)
    return Row(tuple(values), field_to_index)


@pytest.fixture
def bigquery_view_1() -> BigqueryView:
    now = datetime.now(tz=timezone.utc)
    return BigqueryView(
        name="table1",
        created=now - timedelta(days=10),
        last_altered=now - timedelta(hours=1),
        comment="comment1",
        view_definition="CREATE VIEW 1",
        materialized=False,
        labels=None,
    )


@pytest.fixture
def bigquery_view_2() -> BigqueryView:
    now = datetime.now(tz=timezone.utc)
    return BigqueryView(
        name="table2",
        created=now,
        last_altered=None,
        comment="comment2",
        view_definition="CREATE VIEW 2",
        materialized=True,
        labels=None,
    )


@patch.object(BigQuerySchemaApi, "get_query_result")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_views_for_dataset(
    get_bq_client_mock: Mock,
    get_projects_client: MagicMock,
    query_mock: Mock,
    bigquery_view_1: BigqueryView,
    bigquery_view_2: BigqueryView,
) -> None:
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    assert bigquery_view_1.last_altered
    row1 = create_row(
        dict(
            table_name=bigquery_view_1.name,
            created=bigquery_view_1.created,
            last_altered=bigquery_view_1.last_altered.timestamp() * 1000,
            comment=bigquery_view_1.comment,
            view_definition=bigquery_view_1.view_definition,
            table_type="VIEW",
        )
    )
    row2 = create_row(  # Materialized view, no last_altered
        dict(
            table_name=bigquery_view_2.name,
            created=bigquery_view_2.created,
            comment=bigquery_view_2.comment,
            view_definition=bigquery_view_2.view_definition,
            table_type="MATERIALIZED VIEW",
        )
    )
    query_mock.return_value = [row1, row2]
    bigquery_data_dictionary = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=client_mock,
        projects_client=MagicMock(),
    )

    views = bigquery_data_dictionary.get_views_for_dataset(
        project_id="test-project",
        dataset_name="test-dataset",
        use_legacy_table_stats=False,
        report=BigQueryV2Report(),
    )
    assert list(views) == [bigquery_view_1, bigquery_view_2]


@patch.object(
    BigQuerySchemaGenerator, "gen_dataset_workunits", lambda *args, **kwargs: []
)
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_gen_view_dataset_workunits(
    get_projects_client, get_bq_client_mock, bigquery_view_1, bigquery_view_2
):
    project_id = "test-project"
    dataset_name = "test-dataset"
    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
        }
    )
    source: BigqueryV2Source = BigqueryV2Source(
        config=config, ctx=PipelineContext(run_id="test")
    )
    schema_gen = source.bq_schema_extractor

    gen = schema_gen.gen_view_dataset_workunits(
        bigquery_view_1, [], project_id, dataset_name
    )
    mcp = cast(MetadataChangeProposalClass, next(iter(gen)).metadata)
    assert mcp.aspect == ViewProperties(
        materialized=bigquery_view_1.materialized,
        viewLanguage="SQL",
        viewLogic=bigquery_view_1.view_definition,
    )

    gen = schema_gen.gen_view_dataset_workunits(
        bigquery_view_2, [], project_id, dataset_name
    )
    mcp = cast(MetadataChangeProposalClass, next(iter(gen)).metadata)
    assert mcp.aspect == ViewProperties(
        materialized=bigquery_view_2.materialized,
        viewLanguage="SQL",
        viewLogic=bigquery_view_2.view_definition,
    )


@pytest.fixture
def bigquery_snapshot() -> BigqueryTableSnapshot:
    now = datetime.now(tz=timezone.utc)
    return BigqueryTableSnapshot(
        name="table-snapshot",
        created=now - timedelta(days=10),
        last_altered=now - timedelta(hours=1),
        comment="comment1",
        ddl="CREATE SNAPSHOT TABLE 1",
        size_in_bytes=None,
        rows_count=None,
        snapshot_time=now - timedelta(days=10),
        base_table_identifier=BigqueryTableIdentifier(
            project_id="test-project",
            dataset="test-dataset",
            table="test-table",
        ),
    )


@patch.object(BigQuerySchemaApi, "get_query_result")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_snapshots_for_dataset(
    get_projects_client: MagicMock,
    get_bq_client_mock: Mock,
    query_mock: Mock,
    bigquery_snapshot: BigqueryTableSnapshot,
) -> None:
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    assert bigquery_snapshot.last_altered
    assert bigquery_snapshot.base_table_identifier
    row1 = create_row(
        dict(
            table_name=bigquery_snapshot.name,
            created=bigquery_snapshot.created,
            last_altered=bigquery_snapshot.last_altered.timestamp() * 1000,
            comment=bigquery_snapshot.comment,
            ddl=bigquery_snapshot.ddl,
            snapshot_time=bigquery_snapshot.snapshot_time,
            table_type="SNAPSHOT",
            base_table_catalog=bigquery_snapshot.base_table_identifier.project_id,
            base_table_schema=bigquery_snapshot.base_table_identifier.dataset,
            base_table_name=bigquery_snapshot.base_table_identifier.table,
        )
    )
    query_mock.return_value = [row1]
    bigquery_data_dictionary = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=client_mock,
        projects_client=MagicMock(),
    )

    snapshots = bigquery_data_dictionary.get_snapshots_for_dataset(
        project_id="test-project",
        dataset_name="test-dataset",
        use_legacy_table_stats=False,
        report=BigQueryV2Report(),
    )
    assert list(snapshots) == [bigquery_snapshot]


@patch.object(BigQuerySchemaApi, "get_query_result")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
@pytest.mark.parametrize(
    "with_partitions,use_legacy_table_stats,expected_marker,forbidden_marker",
    [
        # Default: stats from PARTITIONS, never __TABLES__. `p.total_logical_bytes`
        # (not the legacy `ts.size_bytes`) is what distinguishes the two templates,
        # since the legacy query also joins PARTITIONS for partition counts.
        (True, False, "p.total_logical_bytes as bytes", "__TABLES__"),
        # Legacy opt-in: stats come from the undocumented __TABLES__ join instead.
        (True, True, "__TABLES__ as ts", "p.total_logical_bytes"),
        # No partition data requested: neither stats source is queried.
        (False, False, "INFORMATION_SCHEMA.TABLES", "INFORMATION_SCHEMA.PARTITIONS"),
    ],
)
def test_get_tables_for_dataset_query_selection(
    get_projects_client: MagicMock,
    get_bq_client_mock: Mock,
    query_mock: Mock,
    with_partitions: bool,
    use_legacy_table_stats: bool,
    expected_marker: str,
    forbidden_marker: str,
) -> None:
    query_mock.return_value = []
    schema_api = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=MagicMock(),
        projects_client=MagicMock(),
    )

    list(
        schema_api.get_tables_for_dataset(
            project_id="test-project",
            dataset_name="test-dataset",
            tables={"table1": MagicMock()},
            report=BigQueryV2Report(),
            with_partitions=with_partitions,
            use_legacy_table_stats=use_legacy_table_stats,
        )
    )

    executed_query = query_mock.call_args[0][0]
    assert expected_marker in executed_query
    assert forbidden_marker not in executed_query


@patch.object(BigQuerySchemaApi, "get_query_result")
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
@pytest.mark.parametrize("entity", ["views", "snapshots"])
@pytest.mark.parametrize("use_legacy_table_stats", [False, True])
def test_get_views_and_snapshots_legacy_tables_selection(
    get_projects_client: MagicMock,
    get_bq_client_mock: Mock,
    query_mock: Mock,
    entity: str,
    use_legacy_table_stats: bool,
) -> None:
    # Views/snapshots have no PARTITIONS-based query; the legacy __TABLES__ join is
    # used only when use_legacy_table_stats=True and never otherwise.
    # use_legacy_table_stats is the sole switch here.
    query_mock.return_value = []
    schema_api = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=MagicMock(),
        projects_client=MagicMock(),
    )

    fetch = (
        schema_api.get_views_for_dataset
        if entity == "views"
        else schema_api.get_snapshots_for_dataset
    )
    list(
        fetch(
            project_id="test-project",
            dataset_name="test-dataset",
            use_legacy_table_stats=use_legacy_table_stats,
            report=BigQueryV2Report(),
        )
    )

    executed_query = query_mock.call_args[0][0]
    assert ("__TABLES__" in executed_query) is use_legacy_table_stats


def test_list_tables_uses_large_page_size() -> None:
    # tables.list is paginated; passing an explicit large page size avoids hundreds of
    # round trips on datasets with many (e.g. date-sharded) tables.
    client = MagicMock()
    client.list_tables.return_value = []
    schema_api = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=client,
        projects_client=MagicMock(),
    )

    list(schema_api.list_tables("test-dataset", "test-project"))

    client.list_tables.assert_called_once()
    assert client.list_tables.call_args.kwargs["page_size"] == _LIST_TABLES_PAGE_SIZE


def _column_row(table_name: str, column_name: str, ordinal_position: int) -> Row:
    values = {
        "table_catalog": "p",
        "table_schema": "ds",
        "table_name": table_name,
        "column_name": column_name,
        "ordinal_position": ordinal_position,
        "field_path": column_name,
        "policy_tags": None,
        "is_nullable": "YES",
        "data_type": "STRING",
        "comment": None,
        "is_hidden": "NO",
        "is_partitioning_column": "NO",
        "clustering_ordinal_position": None,
    }
    return Row(tuple(values.values()), {k: i for i, k in enumerate(values)})


def _spy_file_backed_dict() -> Tuple[MagicMock, List[FileBackedDict]]:
    # Wraps FileBackedDict so tests can assert close() ran (and the temp sqlite
    # file was released) without reaching into its internals.
    created: List[FileBackedDict] = []

    def _factory(*args: Any, **kwargs: Any) -> FileBackedDict:
        inst: FileBackedDict = FileBackedDict(*args, **kwargs)
        inst.close = MagicMock(wraps=inst.close)  # type: ignore[method-assign]
        created.append(inst)
        return inst

    return MagicMock(side_effect=_factory), created


def test_get_columns_for_dataset_closes_file_backed_dict_on_query_failure() -> None:
    # If the column query itself fails we return None, and the file-backed dict's
    # temp sqlite file must be closed rather than leaked.
    schema_api = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=MagicMock(),
        projects_client=MagicMock(),
    )
    schema_api.get_query_result = MagicMock(side_effect=Exception("query boom"))  # type: ignore[method-assign]

    spy, created = _spy_file_backed_dict()
    with patch(
        "datahub.ingestion.source.bigquery_v2.bigquery_schema.FileBackedDict", spy
    ):
        result = schema_api.get_columns_for_dataset(
            project_id="p",
            dataset_name="ds",
            column_limit=10,
            report=BigQueryV2Report(),
        )

    assert result is None
    assert len(created) == 1
    created[0].close.assert_called_once()  # type: ignore[attr-defined]


def test_get_columns_for_dataset_closes_file_backed_dict_on_stream_failure() -> None:
    # A failure while streaming rows (after the dict is allocated) must also close
    # the temp sqlite file and propagate, since the caller only closes on success.
    def _raising_rows() -> Iterator[Row]:
        yield _column_row("t1", "a", 1)
        raise RuntimeError("stream boom")

    schema_api = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=MagicMock(),
        projects_client=MagicMock(),
    )
    schema_api.get_query_result = MagicMock(return_value=_raising_rows())  # type: ignore[method-assign]

    spy, created = _spy_file_backed_dict()
    with patch(
        "datahub.ingestion.source.bigquery_v2.bigquery_schema.FileBackedDict", spy
    ):
        with pytest.raises(RuntimeError):
            schema_api.get_columns_for_dataset(
                project_id="p",
                dataset_name="ds",
                column_limit=10,
                report=BigQueryV2Report(),
            )

    assert len(created) == 1
    created[0].close.assert_called_once()  # type: ignore[attr-defined]


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_process_schema_closes_columns_when_processing_raises(
    get_projects_client: MagicMock, get_bq_client_mock: MagicMock
) -> None:
    # _process_schema owns the file-backed column dict and must close it even when a
    # downstream step (here get_tables_for_dataset) raises.
    config = BigQueryV2Config.model_validate(
        {"project_id": "test-project", "include_schema_metadata": True}
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    columns: FileBackedDict[List[BigqueryColumn]] = FileBackedDict(
        tablename="bigquery_columns", cache_max_size=1
    )
    columns.close = MagicMock(wraps=columns.close)  # type: ignore[method-assign]
    schema_gen.schema_api.get_columns_for_dataset = MagicMock(return_value=columns)  # type: ignore[method-assign]
    schema_gen.get_tables_for_dataset = MagicMock(  # type: ignore[method-assign]
        side_effect=RuntimeError("table boom")
    )

    with pytest.raises(RuntimeError):
        list(
            schema_gen._process_schema(
                project_id="test-project",
                bigquery_dataset=BigqueryDataset(name="ds"),
                db_tables={},
                db_views={},
                db_snapshots={},
            )
        )

    columns.close.assert_called_once()  # type: ignore[attr-defined]


def test_tables_for_dataset_with_partition_stats_query_exposes_mapper_aliases() -> None:
    # _make_bigquery_table reads these columns by name; renaming an alias here would
    # silently null out row count / size / last-altered rather than raise.
    query = BigqueryQuery.tables_for_dataset_with_partition_stats
    assert "p.total_rows as row_count" in query
    assert "p.total_logical_bytes as bytes" in query
    assert "p.last_modified_time as last_altered" in query
    # last_modified_time must stay wrapped in UNIX_MILLIS: PARTITIONS returns a
    # TIMESTAMP, but the mapper expects epoch millis. Dropping the wrap would
    # silently feed wrong timestamps rather than raise.
    assert "UNIX_MILLIS(max(last_modified_time)) as last_modified_time" in query


def test_make_bigquery_table_null_partition_stats() -> None:
    # Tables absent from PARTITIONS get null p.* stats via the LEFT JOIN; the mapper must
    # keep them None, not default to 0/epoch (documented "empty tables lose lastModified").
    cols = ["table_name", "table_type", "created", "comment", "ddl"]
    row = Row(
        ("my_table", BigqueryTableType.BASE_TABLE, None, None, None),
        {c: i for i, c in enumerate(cols)},
    )

    table = BigQuerySchemaApi._make_bigquery_table(row, table_basic=None)

    assert table.last_altered is None
    assert table.size_in_bytes is None
    assert table.rows_count is None


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_gen_snapshot_dataset_workunits(
    get_bq_client_mock, get_projects_client, bigquery_snapshot
):
    project_id = "test-project"
    dataset_name = "test-dataset"
    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
        }
    )
    source: BigqueryV2Source = BigqueryV2Source(
        config=config, ctx=PipelineContext(run_id="test")
    )
    schema_gen = source.bq_schema_extractor

    gen = schema_gen.gen_snapshot_dataset_workunits(
        bigquery_snapshot, [], project_id, dataset_name
    )
    mcp = cast(MetadataChangeProposalWrapper, list(gen)[2].metadata)
    dataset_properties = cast(DatasetPropertiesClass, mcp.aspect)
    assert dataset_properties.customProperties["snapshot_ddl"] == bigquery_snapshot.ddl
    assert dataset_properties.customProperties["snapshot_time"] == str(
        bigquery_snapshot.snapshot_time
    )


@pytest.mark.parametrize(
    "table_name, expected_table_prefix, expected_shard",
    [
        # Cases with Fully qualified name as input
        ("project.dataset.table", "project.dataset.table", None),
        ("project.dataset.table_20231215", "project.dataset.table", "20231215"),
        ("project.dataset.table_2023", "project.dataset.table_2023", None),
        # incorrectly handled special case where dataset itself is a sharded table if full name is specified
        ("project.dataset.20231215", "project.dataset.20231215", "20231215"),
        ("project1.dataset2.20231215", "project1.dataset2.20231215", "20231215"),
        # Cases with Just the table name as input
        ("table", "table", None),
        ("table20231215", "table", "20231215"),
        ("table_20231215", "table", "20231215"),
        ("table2_20231215", "table2", "20231215"),
        ("table220231215", "table220231215", None),
        ("table_1624046611000_name", "table_1624046611000_name", None),
        ("table_1624046611000", "table_1624046611000", None),
        # Special case where dataset itself is a sharded table
        ("20231215", None, "20231215"),
    ],
)
def test_get_table_and_shard_default(
    table_name: str, expected_table_prefix: Optional[str], expected_shard: Optional[str]
) -> None:
    shard_matcher = BigQueryShardPatternMatcher(_BIGQUERY_DEFAULT_SHARDED_TABLE_REGEX)
    assert BigqueryTableIdentifier.get_table_and_shard(table_name, shard_matcher) == (
        expected_table_prefix,
        expected_shard,
    )


@pytest.mark.parametrize(
    "table_name, expected_table_prefix, expected_shard",
    [
        # Cases with Fully qualified name as input
        ("project.dataset.table", "project.dataset.table", None),
        ("project.dataset.table_20231215", "project.dataset.table", "20231215"),
        ("project.dataset.table_2023", "project.dataset.table", "2023"),
        # incorrectly handled special case where dataset itself is a sharded table if full name is specified
        ("project.dataset.20231215", "project.dataset.20231215", None),
        ("project.dataset.2023", "project.dataset.2023", None),
        # Cases with Just the table name as input
        ("table", "table", None),
        ("table_20231215", "table", "20231215"),
        ("table_2023", "table", "2023"),
        ("table_1624046611000_name", "table_1624046611000_name", None),
        ("table_1624046611000", "table_1624046611000", None),
        ("table_1624046611", "table", "1624046611"),
        # Special case where dataset itself is a sharded table
        ("20231215", None, "20231215"),
        ("2023", None, "2023"),
    ],
)
def test_get_table_and_shard_custom_shard_pattern(
    table_name: str, expected_table_prefix: Optional[str], expected_shard: Optional[str]
) -> None:
    custom_pattern = "((.+)[_$])?(\\d{4,10})$"
    shard_matcher = BigQueryShardPatternMatcher(custom_pattern)
    assert BigqueryTableIdentifier.get_table_and_shard(table_name, shard_matcher) == (
        expected_table_prefix,
        expected_shard,
    )


@pytest.mark.parametrize(
    "full_table_name, datahub_full_table_name",
    [
        ("project.dataset.table", "project.dataset.table"),
        ("project.dataset.table_20231215", "project.dataset.table"),
        ("project.dataset.table@1624046611000", "project.dataset.table"),
        ("project.dataset.table@-9600", "project.dataset.table"),
        ("project.dataset.table@-3600000", "project.dataset.table"),
        ("project.dataset.table@-3600000--1800000", "project.dataset.table"),
        ("project.dataset.table@1624046611000-1612046611000", "project.dataset.table"),
        ("project.dataset.table@-3600000-", "project.dataset.table"),
        ("project.dataset.table@1624046611000-", "project.dataset.table"),
        (
            "project.dataset.table_1624046611000_name",
            "project.dataset.table_1624046611000_name",
        ),
        ("project.dataset.table_1624046611000", "project.dataset.table_1624046611000"),
        ("project.dataset.table20231215", "project.dataset.table"),
        ("project.dataset.table_*", "project.dataset.table"),
        ("project.dataset.table_2023*", "project.dataset.table"),
        ("project.dataset.table_202301*", "project.dataset.table"),
        # Special case where dataset itself is a sharded table
        ("project.dataset.20230112", "project.dataset.dataset"),
    ],
)
def test_get_table_name(full_table_name: str, datahub_full_table_name: str) -> None:
    with patch(
        "datahub.ingestion.source.bigquery_v2.bigquery_audit.BigqueryTableIdentifier._BQ_SHARDED_TABLE_SUFFIX",
        "",
    ):
        assert (
            BigqueryTableIdentifier.from_string_name(full_table_name).get_table_name()
            == datahub_full_table_name
        )


def test_default_config_for_excluding_projects_and_datasets():
    config = BigQueryV2Config.model_validate({})
    assert config.exclude_empty_projects is False
    config = BigQueryV2Config.model_validate({"exclude_empty_projects": True})
    assert config.exclude_empty_projects


@patch.object(BigQueryConnectionConfig, "get_bigquery_client", new=lambda self: None)
@patch.object(BigQuerySchemaApi, "get_datasets_for_project_id")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_excluding_empty_projects_from_ingestion(
    get_projects_client,
    get_datasets_for_project_id_mock,
):
    project_id_with_datasets = "project-id-with-datasets"
    project_id_without_datasets = "project-id-without-datasets"

    def get_datasets_for_project_id_side_effect(
        project_id: str,
        maxResults: Optional[int] = None,
        dataset_filter: Optional[Any] = None,
    ) -> List[BigqueryDataset]:
        return (
            []
            if project_id == project_id_without_datasets
            else [BigqueryDataset("some-dataset")]
        )

    get_datasets_for_project_id_mock.side_effect = (
        get_datasets_for_project_id_side_effect
    )

    base_config = {
        "project_ids": [project_id_with_datasets, project_id_without_datasets],
        "schema_pattern": AllowDenyPattern(deny=[".*"]),
        "include_usage_statistics": False,
        "include_table_lineage": False,
    }

    config = BigQueryV2Config.model_validate(base_config)
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test-1"))
    assert len({wu.metadata.entityUrn for wu in source.get_workunits()}) == 2  # type: ignore

    config = BigQueryV2Config.model_validate(
        {**base_config, "exclude_empty_projects": True}
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test-2"))
    assert len({wu.metadata.entityUrn for wu in source.get_workunits()}) == 1  # type: ignore


def test_bigquery_config_deprecated_schema_pattern():
    base_config = {
        "include_usage_statistics": False,
        "include_table_lineage": False,
    }

    config = BigQueryV2Config.model_validate(base_config)
    assert config.dataset_pattern == AllowDenyPattern(allow=[".*"])  # default

    config_with_schema_pattern = {
        **base_config,
        "schema_pattern": AllowDenyPattern(deny=[".*"]),
    }
    config = BigQueryV2Config.model_validate(config_with_schema_pattern)
    assert config.dataset_pattern == AllowDenyPattern(deny=[".*"])  # schema_pattern

    config_with_dataset_pattern = {
        **base_config,
        "dataset_pattern": AllowDenyPattern(deny=["temp.*"]),
    }
    config = BigQueryV2Config.model_validate(config_with_dataset_pattern)
    assert config.dataset_pattern == AllowDenyPattern(
        deny=["temp.*"]
    )  # dataset_pattern


@pytest.mark.parametrize(
    "field,usage_value,expected",
    [
        (
            "start_time",
            "2023-01-01T00:00:00Z",
            datetime(2023, 1, 1, tzinfo=timezone.utc),
        ),
        ("end_time", "2023-01-01T00:00:00Z", datetime(2023, 1, 1, tzinfo=timezone.utc)),
        ("bucket_duration", "HOUR", BucketDuration.HOUR),
        ("max_query_duration", "PT30M", timedelta(minutes=30)),
    ],
)
def test_bigquery_config_usage_field_forwarded_to_top_level(
    field: str, usage_value: str, expected: object
) -> None:
    config = BigQueryV2Config.model_validate({"usage": {field: usage_value}})
    assert getattr(config, field) == expected


@pytest.mark.parametrize(
    "field,top_level_value,usage_value",
    [
        ("start_time", "2023-01-01T00:00:00Z", "2023-02-01T00:00:00Z"),
        ("end_time", "2023-01-01T00:00:00Z", "2023-02-01T00:00:00Z"),
        ("bucket_duration", "DAY", "HOUR"),
        ("max_query_duration", "PT30M", "PT45M"),
    ],
)
def test_bigquery_config_usage_and_top_level_field_conflict_raises(
    field: str, top_level_value: str, usage_value: str
) -> None:
    with pytest.raises(ValidationError):
        BigQueryV2Config.model_validate(
            {field: top_level_value, "usage": {field: usage_value}}
        )


def test_bigquery_config_usage_time_window_field_emits_deprecation_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate({"usage": {"end_time": "2023-01-01T00:00:00Z"}})
        assert any("deprecated" in record.msg for record in caplog.records)


def test_bigquery_config_usage_max_query_duration_warns_legacy_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # max_query_duration, unlike start_time/end_time/bucket_duration, is only ever
    # read on the legacy (non-queries-v2) extraction path, so the warning must not
    # claim it affects lineage/usage/operations generally under queries-v2.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate({"usage": {"max_query_duration": "PT30M"}})
        assert any(
            "legacy" in record.msg or "use_queries_v2" in record.msg
            for record in caplog.records
        )


def test_bigquery_config_top_level_max_query_duration_warns_under_queries_v2(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Setting max_query_duration directly at the top level (as the deprecation
    # message for usage.max_query_duration instructs) is a no-op under the default
    # use_queries_v2=True, since queries_extractor.py never reads it - warn about that too.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {"use_queries_v2": True, "max_query_duration": "PT30M"}
        )
        assert any(
            "legacy" in record.msg or "use_queries_v2" in record.msg
            for record in caplog.records
        )


def test_bigquery_config_usage_forwarded_field_cleared_from_nested_usage():
    config = BigQueryV2Config.model_validate({"usage": {"max_query_duration": "PT30M"}})
    assert config.usage.max_query_duration == timedelta(minutes=15)  # default


@pytest.mark.parametrize(
    "field", ["start_time", "end_time", "bucket_duration", "max_query_duration"]
)
def test_bigquery_usage_config_field_description_mentions_deprecation(
    field: str,
) -> None:
    # The generated connector docs page renders these `description=` strings, so the
    # deprecation must be visible there too, not just in the runtime warning.
    description = BigQueryUsageConfig.model_fields[field].description
    assert description is not None
    assert "deprecated" in description.lower()


def test_bigquery_source_builds_queries_extractor_config_from_usage_fields():
    # Guards the bigquery.py seam that maps self.config.usage.* into
    # BigQueryQueriesExtractorConfig(...) - a typo'd kwarg here would otherwise only
    # surface if some other test happened to exercise the full queries-v2 codepath.
    config = BigQueryV2Config.model_validate(
        {
            "usage": {
                "format_sql_queries": True,
                "include_top_n_queries": False,
                "queries_character_limit": 1000,
                "top_n_queries": 5,
                "include_operational_stats": False,
                "user_email_pattern": {"allow": ["^analyst_.*@example\\.com$"]},
            }
        }
    )
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    queries_config = fake_source._build_queries_extractor_config()

    assert queries_config.format_sql_queries is True
    assert queries_config.include_top_n_queries is False
    assert queries_config.queries_character_limit == 1000
    assert queries_config.top_n_queries == 5
    assert queries_config.include_operations is False
    assert queries_config.user_email_pattern == AllowDenyPattern(
        allow=["^analyst_.*@example\\.com$"]
    )


def test_bigquery_source_reports_legacy_only_usage_fields_under_queries_v2():
    # The logger.warning fired at config-validation time is easy to miss; this also
    # surfaces in the structured ingestion report, which is what shows up in the UI.
    config = BigQueryV2Config.model_validate(
        {"use_queries_v2": True, "usage": {"apply_view_usage_to_tables": True}}
    )
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    fake_source.report = BigQueryV2Report()
    fake_source._warn_deprecated_configs()

    assert any(
        "apply_view_usage_to_tables" in w.message for w in fake_source.report.warnings
    )


def test_bigquery_source_no_legacy_only_usage_field_report_warning_under_legacy_path():
    config = BigQueryV2Config.model_validate(
        {"use_queries_v2": False, "usage": {"apply_view_usage_to_tables": True}}
    )
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    fake_source.report = BigQueryV2Report()
    fake_source._warn_deprecated_configs()

    assert not any(
        "apply_view_usage_to_tables" in w.message for w in fake_source.report.warnings
    )


def test_bigquery_source_reports_subscriptions_without_linked_dataset_lineage():
    config = BigQueryV2Config.model_validate(
        {
            "project_id": "p",
            "extract_subscriptions_from_analytics_hub": True,
            "include_linked_dataset_lineage": False,
        }
    )
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    fake_source.report = BigQueryV2Report()
    fake_source._warn_deprecated_configs()

    assert any(
        "extract_subscriptions_from_analytics_hub" in w.message
        for w in fake_source.report.warnings
    )


def test_bigquery_source_reports_linked_dataset_lineage_needs_table_lineage():
    config = BigQueryV2Config.model_validate(
        {
            "project_id": "p",
            "include_linked_dataset_lineage": True,
            "include_table_lineage": False,
        }
    )
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    fake_source.report = BigQueryV2Report()
    fake_source._warn_deprecated_configs()

    messages = [w.message for w in fake_source.report.warnings]
    assert any("`include_table_lineage` is False" in m for m in messages)


def test_bigquery_source_does_not_warn_when_schema_metadata_off_with_table_lineage():
    # Pins the deletion, not just the reword: with table lineage on, nothing should warn
    # about the feature being inert.
    config = BigQueryV2Config.model_validate(
        {
            "project_id": "p",
            "include_linked_dataset_lineage": True,
            "include_table_lineage": True,
            "include_schema_metadata": False,
        }
    )
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    fake_source.report = BigQueryV2Report()
    fake_source._warn_deprecated_configs()

    assert not fake_source.report.warnings


def test_bigquery_source_no_linked_dataset_warnings_when_configured():
    config = BigQueryV2Config.model_validate(
        {
            "project_id": "p",
            "include_linked_dataset_lineage": True,
            "include_table_lineage": True,
            "include_schema_metadata": True,
            "extract_subscriptions_from_analytics_hub": True,
        }
    )
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    fake_source.report = BigQueryV2Report()
    fake_source._warn_deprecated_configs()

    assert not any(
        "include_linked_dataset_lineage" in w.message
        for w in fake_source.report.warnings
    )


@pytest.mark.parametrize(
    "recipe,expect_warning",
    [
        pytest.param({"use_queries_v2": True}, False, id="never-set"),
        pytest.param(
            {"use_queries_v2": True, "extract_column_lineage": False},
            True,
            id="explicitly-false",
        ),
        pytest.param(
            {"use_queries_v2": True, "extract_column_lineage": True},
            True,
            id="explicitly-true",
        ),
        pytest.param(
            {"use_queries_v2": False, "extract_column_lineage": False},
            False,
            id="legacy-path",
        ),
    ],
)
def test_bigquery_source_reports_extract_column_lineage_ignored_under_queries_v2(
    recipe: dict, expect_warning: bool
) -> None:
    config = BigQueryV2Config.model_validate({"project_id": "p", **recipe})
    fake_source = BigqueryV2Source.__new__(BigqueryV2Source)
    fake_source.config = config
    fake_source.report = BigQueryV2Report()
    fake_source._warn_deprecated_configs()

    warned = any(
        "extract_column_lineage" in w.message for w in fake_source.report.warnings
    )
    assert warned is expect_warning


@pytest.mark.parametrize(
    "field", ["apply_view_usage_to_tables", "include_read_operational_stats"]
)
def test_bigquery_config_legacy_only_usage_field_warns_under_queries_v2(
    field: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {"use_queries_v2": True, "usage": {field: True}}
        )
        assert any(
            "use_queries_v2" in record.msg or "legacy" in record.msg
            for record in caplog.records
        )


def test_bigquery_config_legacy_only_usage_fields_no_warning_under_legacy_path(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {
                "use_queries_v2": False,
                "max_query_duration": "PT30M",
                "usage": {
                    "apply_view_usage_to_tables": True,
                    "include_read_operational_stats": True,
                },
            }
        )
        assert not any(
            "use_queries_v2" in record.msg or "legacy" in record.msg
            for record in caplog.records
        )


@pytest.mark.parametrize(
    "recipe,expect_warning",
    [
        pytest.param({"use_queries_v2": True}, False, id="never-set"),
        pytest.param(
            {"use_queries_v2": True, "extract_column_lineage": False},
            True,
            id="explicitly-false",
        ),
        pytest.param(
            {"use_queries_v2": True, "extract_column_lineage": True},
            True,
            id="explicitly-true",
        ),
        pytest.param(
            {"use_queries_v2": False, "extract_column_lineage": True},
            False,
            id="legacy-path",
        ),
    ],
)
def test_bigquery_config_extract_column_lineage_warns_under_queries_v2(
    recipe: dict, expect_warning: bool, caplog: pytest.LogCaptureFixture
) -> None:
    # Config-validation-time counterpart to the report warning in bigquery.py, which
    # fires only from get_workunits_internal.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate({"project_id": "p", **recipe})

    warned = any("extract_column_lineage" in record.msg for record in caplog.records)
    assert warned is expect_warning


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_projects_with_project_labels(
    get_projects_client,
    get_bq_client_mock,
):
    client_mock = MagicMock()

    get_projects_client.return_value = client_mock

    client_mock.search_projects.return_value = [
        SimpleNamespace(project_id="dev", display_name="dev_project"),
        SimpleNamespace(project_id="qa", display_name="qa_project"),
    ]

    config = BigQueryV2Config.model_validate(
        {
            "project_labels": ["environment:dev", "environment:qa"],
        }
    )

    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test1"))

    assert get_projects(
        source.bq_schema_extractor.schema_api,
        source.report,
        source.filters,
    ) == [
        BigqueryProject("dev", "dev_project"),
        BigqueryProject("qa", "qa_project"),
    ]


def test_bigquery_filter_is_dataset_allowed():
    """Test BigQueryFilter.is_dataset_allowed() for early dataset filtering."""
    from datahub.ingestion.source.bigquery_v2.common import BigQueryFilter

    config = BigQueryV2Config.model_validate(
        {
            "dataset_pattern": {
                "allow": ["^prod_.*"],
                "deny": [".*_backup$"],
            },
            "match_fully_qualified_names": False,
        }
    )
    report = BigQueryV2Report()
    filters = BigQueryFilter(config, report)

    assert filters.is_dataset_allowed("prod_data", "my-project") is True
    assert filters.is_dataset_allowed("dev_data", "my-project") is False
    assert filters.is_dataset_allowed("prod_data_backup", "my-project") is False

    config_fqn = BigQueryV2Config.model_validate(
        {
            "dataset_pattern": {"allow": ["my-project\\.prod_.*"]},
            "match_fully_qualified_names": True,
        }
    )
    filters_fqn = BigQueryFilter(config_fqn, BigQueryV2Report())

    # Pattern includes project_id
    assert filters_fqn.is_dataset_allowed("prod_data", "my-project") is True
    assert filters_fqn.is_dataset_allowed("prod_data", "other-project") is False


@pytest.mark.parametrize(
    "shard1,shard2,expected_is_newer,description",
    [
        ("20230102", "20230101", True, "same length YYYYMMDD - numeric comparison"),
        ("20240101", "20231231", True, "year boundary - numeric comparison"),
        (
            "2024",
            "20230101",
            False,
            "mixed length numeric - 2024 < 20230101 numerically",
        ),
        (
            "20230101",
            "2024",
            True,
            "mixed length numeric - 20230101 > 2024 numerically",
        ),
        ("abc_v2", "abc_v1", True, "non-numeric - lexicographic comparison"),
    ],
)
def test_numeric_shard_comparison(
    shard1: str, shard2: str, expected_is_newer: bool, description: str
) -> None:
    is_newer = is_shard_newer(shard1, shard2)
    assert is_newer == expected_is_newer, f"Failed for: {description}"


def test_shard_pattern_matching_with_dependency_injection():
    shard_matcher = BigQueryShardPatternMatcher()

    # Verify the pattern works correctly for sharded tables
    table_names_with_shards = [
        ("events_20240101", "events", "20240101"),
        ("events_20240102", "events", "20240102"),
        ("logs_20231225", "logs", "20231225"),
    ]

    for table_id, expected_base, expected_shard in table_names_with_shards:
        base, shard = BigqueryTableIdentifier.get_table_and_shard(
            table_id, shard_matcher
        )
        assert base == expected_base
        assert shard == expected_shard

    # Non-sharded table
    base, shard = BigqueryTableIdentifier.get_table_and_shard("regular_table")
    assert base == "regular_table"
    assert shard is None


def test_extract_base_table_name():
    shard_matcher = BigQueryShardPatternMatcher()

    # Test case 1: Standard sharded table with underscore separator
    match = shard_matcher.match("events_20240101")
    assert match is not None
    base_name = BigqueryTableIdentifier.extract_base_table_name(
        "events_20240101", "my_dataset", match
    )
    assert base_name == "events"

    # Test case 2: Table with multiple underscores in base name
    match = shard_matcher.match("user_activity_logs_20231225")
    assert match is not None
    base_name = BigqueryTableIdentifier.extract_base_table_name(
        "user_activity_logs_20231225", "my_dataset", match
    )
    assert base_name == "user_activity_logs"

    # Test case 3: Empty base name (just a date) - should fallback to dataset_name
    match = shard_matcher.match("20240101")
    assert match is not None
    base_name = BigqueryTableIdentifier.extract_base_table_name(
        "20240101", "fallback_dataset", match
    )
    assert base_name == "fallback_dataset"

    # Test case 4: Sharded table with $ separator ($ is preserved, only _ is stripped)
    match = shard_matcher.match("table$20231215")
    assert match is not None
    base_name = BigqueryTableIdentifier.extract_base_table_name(
        "table$20231215", "my_dataset", match
    )
    assert base_name == "table$"

    # Test case 5: Leap year date
    match = shard_matcher.match("logs_20200229")
    assert match is not None
    base_name = BigqueryTableIdentifier.extract_base_table_name(
        "logs_20200229", "my_dataset", match
    )
    assert base_name == "logs"


def test_get_table_and_shard_extracts_base_name_correctly():
    # Test sharded tables - should extract base and shard
    test_cases = [
        ("events_20240101", "events", "20240101"),
        ("events_20240102", "events", "20240102"),
        ("users_20231225", "users", "20231225"),
        ("logs_20200229", "logs", "20200229"),  # Leap year
    ]

    for table_id, expected_base, expected_shard in test_cases:
        base, shard = BigqueryTableIdentifier.get_table_and_shard(table_id)
        assert base == expected_base, (
            f"Failed for {table_id}: expected base {expected_base}, got {base}"
        )
        assert shard == expected_shard, (
            f"Failed for {table_id}: expected shard {expected_shard}, got {shard}"
        )

    # Test non-sharded table - should return full name and None
    base, shard = BigqueryTableIdentifier.get_table_and_shard("orders")
    assert base == "orders"
    assert shard is None

    # Test that sharded tables from same base are detected with same base name
    base1, _ = BigqueryTableIdentifier.get_table_and_shard("events_20240101")
    base2, _ = BigqueryTableIdentifier.get_table_and_shard("events_20240102")
    base3, _ = BigqueryTableIdentifier.get_table_and_shard("events_20240103")

    # All three shards should have the same base name
    assert base1 == base2 == base3 == "events"


@pytest.mark.parametrize(
    "base_batch_size,table_count,expected_batch_size,description",
    [
        (100, 50, 100, "small dataset - no scaling"),
        (100, 150, 200, "medium dataset - 2x scaling"),
        (100, 500, 300, "large dataset - 3x scaling"),
        (200, 300, 500, "high base - respects cap"),
    ],
)
def test_calculate_dynamic_batch_size(
    base_batch_size: int,
    table_count: int,
    expected_batch_size: int,
    description: str,
) -> None:
    result = calculate_dynamic_batch_size(base_batch_size, table_count)
    assert result == expected_batch_size, f"Failed for: {description}"


@pytest.mark.parametrize(
    "shard,stored_shard,expected",
    [
        ("20240102", "20240101", True),
        ("20240101", "20240102", False),
        ("20240101", "20240101", False),
        ("20231231", "20240101", False),
        ("abc", "aaa", True),
        ("aaa", "abc", False),
        ("123", "99", True),
        ("99", "123", False),
    ],
)
def test_is_shard_newer(shard: str, stored_shard: str, expected: bool) -> None:
    result = is_shard_newer(shard, stored_shard)
    assert result == expected


@pytest.mark.parametrize(
    "table_id",
    [
        "TABLE_20240101",
        "Table_20240101",
        "table_20240101",
    ],
)
def test_shard_pattern_respects_case_insensitivity(table_id: str) -> None:
    shard_matcher = BigQueryShardPatternMatcher()

    match = shard_matcher.match(table_id)
    assert match is not None


@pytest.mark.parametrize(
    "ddl, expected",
    [
        (
            "CREATE EXTERNAL TABLE `p.d.t` OPTIONS(format = 'PARQUET', uris = [\"gs://bucket/path/*\"])",
            ExternalTableOptions(
                source_format="PARQUET",
                source_uris=["gs://bucket/path/*"],
            ),
        ),
        (
            'CREATE EXTERNAL TABLE `p.d.t` OPTIONS(format = \'CSV\', uris = ["gs://bucket/a.csv","gs://bucket/b.csv"])',
            ExternalTableOptions(
                source_format="CSV",
                source_uris=["gs://bucket/a.csv", "gs://bucket/b.csv"],
            ),
        ),
        (
            'CREATE EXTERNAL TABLE `p.d.t` OPTIONS(uris = ["gs://bucket/path/*"])',
            ExternalTableOptions(source_uris=["gs://bucket/path/*"]),
        ),
        (
            "CREATE EXTERNAL TABLE `p.d.t` OPTIONS(FORMAT = 'orc', uris = [\"gs://bucket/path/*\"])",
            ExternalTableOptions(
                source_format="ORC",
                source_uris=["gs://bucket/path/*"],
            ),
        ),
        (
            "CREATE EXTERNAL TABLE `p.d.t` OPTIONS(format = 'CSV', uris = [\"gs://bucket/a.csv\"], compression = 'GZIP', max_bad_records = 10)",
            ExternalTableOptions(
                source_format="CSV",
                source_uris=["gs://bucket/a.csv"],
                compression="GZIP",
                max_bad_records=10,
            ),
        ),
        (
            "CREATE TABLE `p.d.t` (id INT64)",
            ExternalTableOptions(),
        ),
    ],
)
def test_parse_external_table_options(ddl: str, expected: ExternalTableOptions) -> None:
    assert ExternalTableOptions.from_ddl(ddl) == expected


@patch.object(BigQuerySchemaGenerator, "gen_view_dataset_workunits", lambda *a, **k: [])
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_linked_entities_recorded_only_past_the_pattern_gates(
    get_projects_client_mock, get_bq_client_mock
):
    # Recording happens inside _process_table / _process_view, past the pattern gate
    # each already applies, so an entity the run excludes cannot pick up a COPY edge
    # pointing at an entity that was never ingested. Both gates are covered: an
    # earlier version filtered views separately from tables and let a denied view
    # through.

    project_id = "consumer-project"
    linked_dataset = "linked_ds"

    bq_client = MagicMock()
    bq_client.get_dataset.return_value = MagicMock(
        _properties={
            "type": "LINKED",
            "linkedDatasetSource": {
                "sourceDataset": {
                    "projectId": "123456789012",
                    "datasetId": "source_ds",
                }
            },
            "linkedDatasetMetadata": {"linkState": "LINKED"},
        }
    )
    bq_client.list_projects.return_value = [
        SimpleNamespace(
            project_id="publisher-project",
            numeric_id="123456789012",
            friendly_name="",
        )
    ]

    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
            "view_pattern": {"deny": [".*denied_view.*"]},
            "table_pattern": {"deny": [".*denied_table.*"]},
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    handler = BigQuerySharingHandler(
        config,
        source.report,
        identifiers=source.identifiers,
        client=bq_client,
        projects_client=MagicMock(),
    )
    handler.populate_for_project(
        project_id, [BigqueryDataset(name=linked_dataset, type="LINKED")]
    )
    schema_gen.sharing_handler = handler

    for view_name in ("allowed_view", "denied_view"):
        list(
            schema_gen._process_view(
                BigqueryView(
                    name=view_name,
                    comment=None,
                    created=None,
                    last_altered=None,
                    view_definition=None,
                ),
                [],
                project_id,
                linked_dataset,
            )
        )

    for table_name in ("allowed_table", "denied_table"):
        list(
            schema_gen._process_table(
                BigqueryTable(
                    name=table_name,
                    comment=None,
                    created=None,
                    last_altered=None,
                    size_in_bytes=None,
                    rows_count=None,
                ),
                [],
                project_id,
                linked_dataset,
            )
        )

    # The new path reads table_refs, which _process_view / _process_table populate only
    # past their pattern gate, so a denied entity is absent from table_refs and gets no
    # COPY edge. add_known_lineage_mapping emits the table-level edge even with an empty
    # resolver, which is all this asserts.

    aggregator = SqlParsingAggregator(
        platform="bigquery",
        platform_instance=None,
        env="PROD",
        schema_resolver=SchemaResolver(platform="bigquery", env="PROD"),
        eager_graph_load=False,
        generate_lineage=True,
        generate_queries=True,
        generate_usage_statistics=False,
        generate_query_usage_statistics=False,
        generate_operations=False,
    )
    handler.register_known_lineage(aggregator, schema_gen.table_refs)
    with_lineage = {
        wu.metadata.entityUrn  # type: ignore[union-attr]
        for wu in auto_workunit(aggregator.gen_metadata())
        if isinstance(wu.metadata.aspect, UpstreamLineageClass)  # type: ignore[union-attr]
    }

    def _urn(name: str) -> str:
        return source.identifiers.gen_dataset_urn(project_id, linked_dataset, name)

    assert _urn("denied_view") not in with_lineage
    assert _urn("denied_table") not in with_lineage
    assert _urn("allowed_view") in with_lineage
    assert _urn("allowed_table") in with_lineage


@patch.object(BigQuerySchemaGenerator, "gen_view_dataset_workunits", lambda *a, **k: [])
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_linked_entities_get_no_copy_edge_when_denied_by_type_pattern_schema_off(
    get_projects_client_mock, get_bq_client_mock
):
    # register_known_lineage emits a COPY over each ref in table_refs, so a view or snapshot denied
    # by its own pattern gets none.

    project_id = "consumer-project"
    linked_dataset = "linked_ds"

    bq_client = MagicMock()
    bq_client.get_dataset.return_value = MagicMock(
        _properties={
            "type": "LINKED",
            "linkedDatasetSource": {
                "sourceDataset": {
                    "projectId": "123456789012",
                    "datasetId": "source_ds",
                }
            },
            "linkedDatasetMetadata": {"linkState": "LINKED"},
        }
    )
    bq_client.list_projects.return_value = [
        SimpleNamespace(
            project_id="publisher-project",
            numeric_id="123456789012",
            friendly_name="",
        )
    ]

    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
            "include_schema_metadata": False,
            "include_views": True,
            "include_table_snapshots": True,
            "view_pattern": {"deny": [".*denied_view.*"]},
            "table_snapshot_pattern": {"deny": [".*denied_snapshot.*"]},
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    handler = BigQuerySharingHandler(
        config,
        source.report,
        identifiers=source.identifiers,
        client=bq_client,
        projects_client=MagicMock(),
    )
    handler.populate_for_project(
        project_id, [BigqueryDataset(name=linked_dataset, type="LINKED")]
    )
    schema_gen.sharing_handler = handler

    def _item(table_id: str, table_type: str) -> "TableListItem":
        return TableListItem(
            {
                "tableReference": {
                    "projectId": project_id,
                    "datasetId": linked_dataset,
                    "tableId": table_id,
                },
                "type": table_type,
            }
        )

    for item in (
        _item("allowed_table", "TABLE"),
        _item("denied_view", "VIEW"),
        _item("denied_view_mv", "MATERIALIZED_VIEW"),
        _item("denied_snapshot", "SNAPSHOT"),
    ):
        schema_gen._add_table_to_refs(item, project_id, linked_dataset)

    aggregator = SqlParsingAggregator(
        platform="bigquery",
        platform_instance=None,
        env="PROD",
        schema_resolver=SchemaResolver(platform="bigquery", env="PROD"),
        eager_graph_load=False,
        generate_lineage=True,
        generate_queries=True,
        generate_usage_statistics=False,
        generate_query_usage_statistics=False,
        generate_operations=False,
    )
    handler.register_known_lineage(aggregator, schema_gen.table_refs)
    with_lineage = {
        wu.metadata.entityUrn  # type: ignore[union-attr]
        for wu in auto_workunit(aggregator.gen_metadata())
        if isinstance(wu.metadata.aspect, UpstreamLineageClass)  # type: ignore[union-attr]
    }

    def _urn(name: str) -> str:
        return source.identifiers.gen_dataset_urn(project_id, linked_dataset, name)

    assert _urn("allowed_table") in with_lineage
    assert _urn("denied_view") not in with_lineage
    assert _urn("denied_view_mv") not in with_lineage
    assert _urn("denied_snapshot") not in with_lineage


@patch.object(BigQuerySchemaGenerator, "gen_view_dataset_workunits", lambda *a, **k: [])
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_linked_dataset_view_allowed_by_view_pattern_despite_table_pattern_schema_off(
    get_projects_client_mock, get_bq_client_mock
):
    # A linked view that is denied by table_pattern but allowed by view_pattern still gets a
    # COPY edge because the schema-off path picks the type's own pattern.

    project_id = "consumer-project"
    linked_dataset = "linked_ds"

    bq_client = MagicMock()
    bq_client.get_dataset.return_value = MagicMock(
        _properties={
            "type": "LINKED",
            "linkedDatasetSource": {
                "sourceDataset": {
                    "projectId": "123456789012",
                    "datasetId": "source_ds",
                }
            },
            "linkedDatasetMetadata": {"linkState": "LINKED"},
        }
    )
    bq_client.list_projects.return_value = [
        SimpleNamespace(
            project_id="publisher-project",
            numeric_id="123456789012",
            friendly_name="",
        )
    ]

    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
            "include_schema_metadata": False,
            "table_pattern": {"deny": [".*allowed_view.*"]},
            # Must be explicit: if left unset the SQL config copies table_pattern into view_pattern.
            "view_pattern": {"allow": [".*"]},
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    handler = BigQuerySharingHandler(
        config,
        source.report,
        identifiers=source.identifiers,
        client=bq_client,
        projects_client=MagicMock(),
    )
    handler.populate_for_project(
        project_id, [BigqueryDataset(name=linked_dataset, type="LINKED")]
    )
    schema_gen.sharing_handler = handler

    view = TableListItem(
        {
            "tableReference": {
                "projectId": project_id,
                "datasetId": linked_dataset,
                "tableId": "allowed_view",
            },
            "type": "VIEW",
        }
    )
    schema_gen._add_table_to_refs(view, project_id, linked_dataset)

    aggregator = SqlParsingAggregator(
        platform="bigquery",
        platform_instance=None,
        env="PROD",
        schema_resolver=SchemaResolver(platform="bigquery", env="PROD"),
        eager_graph_load=False,
        generate_lineage=True,
        generate_queries=True,
        generate_usage_statistics=False,
        generate_query_usage_statistics=False,
        generate_operations=False,
    )
    handler.register_known_lineage(aggregator, schema_gen.table_refs)
    with_lineage = {
        wu.metadata.entityUrn  # type: ignore[union-attr]
        for wu in auto_workunit(aggregator.gen_metadata())
        if isinstance(wu.metadata.aspect, UpstreamLineageClass)  # type: ignore[union-attr]
    }

    assert (
        source.identifiers.gen_dataset_urn(project_id, linked_dataset, "allowed_view")
        in with_lineage
    )


@patch.object(BigQuerySchemaGenerator, "gen_view_dataset_workunits", lambda *a, **k: [])
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_linked_dataset_view_and_snapshot_kept_regardless_of_include_flags_schema_off(
    get_projects_client_mock, get_bq_client_mock
):
    # include_views / include_table_snapshots mean "ingest this object's schema", not
    # "include it in lineage" (sql_config.py:87-89), so a linked dataset's view and snapshot
    # stay in table_refs even with both off; only their own pattern can exclude them.

    project_id = "consumer-project"
    linked_dataset = "linked_ds"

    bq_client = MagicMock()
    bq_client.get_dataset.return_value = MagicMock(
        _properties={
            "type": "LINKED",
            "linkedDatasetSource": {
                "sourceDataset": {
                    "projectId": "123456789012",
                    "datasetId": "source_ds",
                }
            },
            "linkedDatasetMetadata": {"linkState": "LINKED"},
        }
    )
    bq_client.list_projects.return_value = [
        SimpleNamespace(
            project_id="publisher-project",
            numeric_id="123456789012",
            friendly_name="",
        )
    ]

    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
            "include_schema_metadata": False,
            "include_views": False,
            "include_table_snapshots": False,
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor
    handler = BigQuerySharingHandler(
        config,
        source.report,
        identifiers=source.identifiers,
        client=bq_client,
        projects_client=MagicMock(),
    )
    handler.populate_for_project(
        project_id, [BigqueryDataset(name=linked_dataset, type="LINKED")]
    )
    schema_gen.sharing_handler = handler

    view = TableListItem(
        {
            "tableReference": {
                "projectId": project_id,
                "datasetId": linked_dataset,
                "tableId": "a_view",
            },
            "type": "VIEW",
        }
    )
    snapshot = TableListItem(
        {
            "tableReference": {
                "projectId": project_id,
                "datasetId": linked_dataset,
                "tableId": "a_snapshot",
            },
            "type": "SNAPSHOT",
        }
    )
    schema_gen._add_table_to_refs(view, project_id, linked_dataset)
    schema_gen._add_table_to_refs(snapshot, project_id, linked_dataset)

    assert any("a_view" in ref for ref in schema_gen.table_refs)
    assert any("a_snapshot" in ref for ref in schema_gen.table_refs)


@patch.object(BigQuerySchemaGenerator, "gen_view_dataset_workunits", lambda *a, **k: [])
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_non_linked_dataset_view_kept_when_include_views_false_schema_off(
    get_projects_client_mock, get_bq_client_mock
):
    # Opt-in invariant: include_views must not gate a dataset that was never registered as
    # linked (get_info returns None here since populate_for_project is not called).

    config = BigQueryV2Config.model_validate(
        {
            "project_id": "consumer-project",
            "include_linked_dataset_lineage": True,
            "include_schema_metadata": False,
            "include_views": False,
            "view_pattern": {"deny": [".*"]},  # would deny a linked view
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor
    assert schema_gen.sharing_handler is not None

    view = TableListItem(
        {
            "tableReference": {
                "projectId": "consumer-project",
                "datasetId": "plain_ds",
                "tableId": "a_view",
            },
            "type": "VIEW",
        }
    )
    schema_gen._add_table_to_refs(view, "consumer-project", "plain_ds")

    assert any("a_view" in ref for ref in schema_gen.table_refs)


@patch.object(BigQuerySchemaGenerator, "gen_view_dataset_workunits", lambda *a, **k: [])
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_flag_off_view_kept_when_include_views_false_schema_off(
    get_projects_client_mock, get_bq_client_mock
):
    # Opt-in invariant: with the feature flag off, include_views=False must still not drop views.

    config = BigQueryV2Config.model_validate(
        {
            "project_id": "consumer-project",
            "include_linked_dataset_lineage": False,
            "include_schema_metadata": False,
            "include_views": False,
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    view = TableListItem(
        {
            "tableReference": {
                "projectId": "consumer-project",
                "datasetId": "plain_ds",
                "tableId": "a_view",
            },
            "type": "VIEW",
        }
    )
    schema_gen._add_table_to_refs(view, "consumer-project", "plain_ds")

    assert any("a_view" in ref for ref in schema_gen.table_refs)


@patch.object(BigQuerySchemaGenerator, "gen_view_dataset_workunits", lambda *a, **k: [])
@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_non_linked_dataset_keeps_table_pattern_only_schema_off(
    get_projects_client_mock, get_bq_client_mock
):
    # A non-linked dataset filters every object type through table_pattern, so table_snapshot_pattern
    # does not apply even while the feature is on.

    project_id = "consumer-project"

    bq_client = MagicMock()
    bq_client.get_dataset.return_value = MagicMock(
        _properties={
            "type": "LINKED",
            "linkedDatasetSource": {
                "sourceDataset": {
                    "projectId": "123456789012",
                    "datasetId": "source_ds",
                }
            },
            "linkedDatasetMetadata": {"linkState": "LINKED"},
        }
    )
    bq_client.list_projects.return_value = [
        SimpleNamespace(
            project_id="publisher-project",
            numeric_id="123456789012",
            friendly_name="",
        )
    ]

    config = BigQueryV2Config.model_validate(
        {
            "project_id": project_id,
            "include_schema_metadata": False,
            "table_snapshot_pattern": {"deny": [".*a_snapshot.*"]},
        }
    )
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor

    handler = BigQuerySharingHandler(
        config,
        source.report,
        identifiers=source.identifiers,
        client=bq_client,
        projects_client=MagicMock(),
    )
    handler.populate_for_project(
        project_id, [BigqueryDataset(name="linked_ds", type="LINKED")]
    )
    schema_gen.sharing_handler = handler

    snapshot = TableListItem(
        {
            "tableReference": {
                "projectId": project_id,
                "datasetId": "plain_ds",
                "tableId": "a_snapshot",
            },
            "type": "SNAPSHOT",
        }
    )
    schema_gen._add_table_to_refs(snapshot, project_id, "plain_ds")

    assert any("a_snapshot" in ref for ref in schema_gen.table_refs)


def test_sharing_properties_without_linked_datasets_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The handler is only built when include_linked_dataset_lineage is on, so this
    # pairing costs a permission grant and an enabled API for no output. Warn rather
    # than raise, matching warn_legacy_only_usage_fields_under_queries_v2.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {
                "project_ids": ["p"],
                "include_linked_dataset_lineage": False,
                "extract_subscriptions_from_analytics_hub": True,
            }
        )
    assert any("has no effect" in r.msg for r in caplog.records)

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {
                "project_ids": ["p"],
                "include_linked_dataset_lineage": True,
                "extract_subscriptions_from_analytics_hub": True,
            }
        )
    assert not any("has no effect" in r.msg for r in caplog.records)


def test_linked_dataset_lineage_flag_renamed() -> None:
    # I11: the flag is include_linked_dataset_lineage. The pre-release name
    # include_linked_datasets is not accepted -- no deprecation shim, since it never
    # shipped -- so a recipe still using it fails loudly rather than silently no-op'ing.
    assert (
        BigQueryV2Config.model_validate(
            {"project_ids": ["p"], "include_linked_dataset_lineage": True}
        ).include_linked_dataset_lineage
        is True
    )
    with pytest.raises(ValidationError):
        BigQueryV2Config.model_validate(
            {"project_ids": ["p"], "include_linked_datasets": True}
        )


def test_queries_config_rejects_linked_dataset_flag() -> None:
    # I12: the bigquery-queries source has no schema pass, so linked-dataset detection
    # cannot run there. Its config must reject the flag (extra="forbid") rather than
    # accept and silently ignore it, so a misplaced flag surfaces at validation.
    with pytest.raises(ValidationError):
        BigQueryQueriesSourceConfig.model_validate(
            {"project_id": "p", "include_linked_dataset_lineage": True}
        )


def test_linked_dataset_lineage_without_table_lineage_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # I13: the feature's whole output is the COPY lineage edge, which is gated on
    # include_table_lineage. On with lineage off produces subtype/properties but no
    # lineage -- warn so the user knows the main output is suppressed.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {
                "project_ids": ["p"],
                "include_linked_dataset_lineage": True,
                "include_table_lineage": False,
            }
        )
    assert any("include_table_lineage" in r.msg for r in caplog.records)

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {
                "project_ids": ["p"],
                "include_linked_dataset_lineage": True,
                "include_table_lineage": True,
            }
        )
    assert not any("include_table_lineage" in r.msg for r in caplog.records)


def test_linked_dataset_lineage_without_schema_metadata_does_not_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # include_schema_metadata off does not make the feature inert, so no warning fires.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        BigQueryV2Config.model_validate(
            {
                "project_ids": ["p"],
                "include_linked_dataset_lineage": True,
                "include_schema_metadata": False,
                "include_table_lineage": True,
            }
        )
    assert not any("include_schema_metadata" in r.msg for r in caplog.records)


def test_probe_qualifies_tables_through_the_project_ids_field():
    # BigqueryV2Source is not a SQLAlchemySource, so the probe's
    # get_identifier shim cannot build `project.dataset.table`; the Qualifier
    # on `project_ids` declares it.
    assert declares_qualifier(BigQueryV2Config.model_construct())


_BIGQUERY_OFF_ERROR = BadRequest(
    "GET https://bigquery.googleapis.com/bigquery/v2/projects/off-proj/datasets"
    "?prettyPrint=false: The project off-proj has not enabled BigQuery."
)
_CLEAN_UP_ON = {"enabled": True, "remove_stale_metadata": True}


@pytest.mark.parametrize(
    "case",
    ["deleted", "partitions-missing", "lookup-denied", "forbidden", "regex"],
)
def test_dataset_scan_errors_and_stale_removal(tmp_path: Path, case: str) -> None:
    source = make_source(
        ctx=PipelineContext(run_id="test", pipeline_name="test-pipeline"),
        include_views=False,
        include_table_snapshots=False,
        include_table_constraints=False,
        include_table_lineage=False,
        include_usage_statistics=False,
        use_tables_list_query_v2=True,
        stateful_ingestion={
            **_CLEAN_UP_ON,
            "fail_safe_threshold": 100,
            "state_provider": {
                "type": "file",
                "config": {"filename": str(tmp_path / "state.json")},
            },
        },
    )
    schema_gen = source.bq_schema_extractor
    api = schema_gen.schema_api
    client = as_mock(api.bq_client)
    affected = "affected"
    qualified_dataset = f"{PROJECT}.{affected}"
    affected_container = schema_gen.gen_dataset_key(PROJECT, affected).as_urn()
    healthy_container = schema_gen.gen_dataset_key(PROJECT, "healthy").as_urn()
    last_urns = [
        affected_container,
        f"urn:li:dataset:(urn:li:dataPlatform:bigquery,{qualified_dataset}.events,PROD)",
    ]

    initial_errors = {
        "deleted": NotFound("Dataset not found"),
        "partitions-missing": NotFound("INFORMATION_SCHEMA.PARTITIONS not found"),
        "lookup-denied": NotFound("INFORMATION_SCHEMA.PARTITIONS not found"),
        "forbidden": Forbidden("Access denied"),
        "regex": re.error("Invalid pattern"),
    }
    error = initial_errors[case]
    if case == "deleted":
        client.get_dataset.side_effect = NotFound("Dataset not found")
    elif case == "lookup-denied":
        client.get_dataset.side_effect = Forbidden("Lookup denied")

    def list_tables(dataset: str, **_kwargs: Any) -> List[TableListItem]:
        if dataset != qualified_dataset:
            return []
        if case in {"deleted", "forbidden"}:
            raise error
        return [
            TableListItem(
                {
                    "tableReference": {
                        "projectId": PROJECT,
                        "datasetId": affected,
                        "tableId": "events",
                    },
                    "type": "TABLE",
                }
            )
        ]

    def query_result(query: str, **_kwargs: Any) -> Iterator[Row]:
        if "INFORMATION_SCHEMA.PARTITIONS" in query:
            assert case in {"partitions-missing", "lookup-denied"}
            raise error
        return iter(())

    def dataset_allowed(_pattern: Any, name: str, *_args: Any) -> bool:
        if case == "regex" and name == affected:
            raise error
        return True

    client.list_tables.side_effect = list_tables
    with (
        patch.object(
            api,
            "get_datasets_for_project_id",
            return_value=[BigqueryDataset(affected), BigqueryDataset("healthy")],
        ),
        patch.object(api, "get_query_result", side_effect=query_result),
        patch(
            "datahub.ingestion.source.bigquery_v2.bigquery_schema_gen.is_schema_allowed",
            side_effect=dataset_allowed,
        ),
        patch.object(
            StateProviderWrapper,
            "_get_last_checkpoint",
            return_value=SimpleNamespace(state=GenericCheckpointState(urns=last_urns)),
        ),
    ):
        workunits = list(source.get_workunits())

    assert healthy_container in {wu.get_urn() for wu in workunits}
    if isinstance(error, NotFound):
        client.get_dataset.assert_called_once_with(qualified_dataset)
    else:
        client.get_dataset.assert_not_called()

    if case == "deleted":
        assert not source.report.failures
        assert source.report.num_deleted_datasets_skipped == 1
        warning = next(
            w
            for w in source.report.warnings
            if w.title == "Deleted BigQuery dataset skipped"
        )
        assert qualified_dataset in str(warning.context)
        assert set(source.report.soft_deleted_stale_entities) == set(last_urns)
    else:
        (failure,) = source.report.failures
        assert failure.title == "Unable to get tables for dataset"
        assert qualified_dataset in str(failure.context)
        assert str(error) in str(failure.context)
        assert ("Does your service account have" in (failure.message or "")) == (
            case == "forbidden"
        )
        assert source.report.num_deleted_datasets_skipped == 0
        assert not source.report.soft_deleted_stale_entities


def _run_off_project(
    tmp_path: Path,
    stateful: Optional[Dict[str, Any]] = None,
    project_ids: Optional[List[str]] = None,
    ingested_before: bool = False,
    last_state_urns: Optional[List[str]] = None,
    error: Exception = _BIGQUERY_OFF_ERROR,
    last_state_error: Optional[Exception] = None,
) -> Tuple[BigqueryV2Source, List[Any]]:
    config: Dict[str, Any] = {
        "include_table_lineage": False,
        "include_usage_statistics": False,
    }
    if project_ids:
        config["project_ids"] = project_ids
    if stateful is not None:
        config["stateful_ingestion"] = {
            **stateful,
            "state_provider": {
                "type": "file",
                "config": {"filename": str(tmp_path / "state.json")},
            },
        }
    with (
        patch.object(
            BigQueryConnectionConfig, "get_bigquery_client", new=lambda self: None
        ),
        patch.object(BigQueryV2Config, "get_projects_client"),
        patch.object(
            BigQuerySchemaApi, "get_datasets_for_project_id", side_effect=error
        ),
    ):
        source = BigqueryV2Source(
            config=BigQueryV2Config.model_validate(config),
            ctx=PipelineContext(run_id="test", pipeline_name="test-pipeline"),
        )
        urns = list(last_state_urns or [])
        if ingested_before:
            urns.append(
                source.bq_schema_extractor.gen_project_id_key("off-proj").as_urn()
            )
        with patch.object(
            StateProviderWrapper,
            "_get_last_checkpoint",
            return_value=SimpleNamespace(state=GenericCheckpointState(urns=urns)),
            side_effect=last_state_error,
        ):
            workunits = list(
                source.bq_schema_extractor.get_project_workunits(
                    BigqueryProject(id="off-proj", name="off-proj")
                )
            )
    return source, workunits


def test_bigquery_off_project_never_ingested_is_skipped_with_warning(
    tmp_path: Path,
) -> None:
    source, workunits = _run_off_project(tmp_path, stateful=_CLEAN_UP_ON)

    assert workunits == []
    assert not source.report.failures
    warnings = [
        w
        for w in source.report.warnings
        if w.title == "BigQuery API not enabled for project"
    ]
    assert len(warnings) == 1
    assert "off-proj" in str(warnings[0].context)


def test_bigquery_off_project_ingested_before_stays_a_failure(tmp_path: Path) -> None:
    # Its entities are in the last checkpoint, so a warning would let stale-entity
    # removal soft-delete them.
    source, _ = _run_off_project(tmp_path, stateful=_CLEAN_UP_ON, ingested_before=True)

    failures = list(source.report.failures)
    assert [f.title for f in failures] == ["Unable to get datasets for project"]
    assert "project_id_pattern" in (failures[0].message or "")


@pytest.mark.parametrize(
    "dataset_name, ingested_before",
    [("off-proj.ds.t1", True), ("OFF-PROJ.ds.t1", True), ("off-proj2.ds.t1", False)],
)
def test_bigquery_off_project_ingested_before_detected_by_dataset_urn(
    tmp_path: Path, dataset_name: str, ingested_before: bool
) -> None:
    urn = f"urn:li:dataset:(urn:li:dataPlatform:bigquery,{dataset_name},PROD)"
    source, _ = _run_off_project(tmp_path, stateful=_CLEAN_UP_ON, last_state_urns=[urn])

    assert bool(source.report.failures) is ingested_before


def test_bigquery_off_named_project_stays_a_failure(tmp_path: Path) -> None:
    source, _ = _run_off_project(tmp_path, project_ids=["off-proj"])

    failures = list(source.report.failures)
    assert [f.title for f in failures] == ["Unable to get datasets for project"]
    assert "mistype" in (failures[0].message or "")


@pytest.mark.parametrize(
    "error",
    [
        Forbidden("Access Denied: Project off-proj: User does not have permission"),
        # Activation is checked on the calling project, so every project hits this.
        Forbidden(
            "BigQuery API has not been used in project 123 before or it is disabled.",
            error_info=ErrorInfo(reason="SERVICE_DISABLED", domain="googleapis.com"),
        ),
    ],
    ids=["permission-denied", "api-off-in-calling-project"],
)
def test_dataset_listing_other_errors_stay_a_failure(
    tmp_path: Path, error: Exception
) -> None:
    source, _ = _run_off_project(tmp_path, stateful=_CLEAN_UP_ON, error=error)

    assert [f.title for f in source.report.failures] == [
        "Unable to get datasets for project"
    ]


def test_bigquery_off_project_stays_a_failure_when_last_state_is_unreadable(
    tmp_path: Path,
) -> None:
    source, _ = _run_off_project(
        tmp_path,
        stateful=_CLEAN_UP_ON,
        last_state_error=ConnectionError("state store unreachable"),
    )

    assert [f.title for f in source.report.failures] == [
        "Unable to get datasets for project"
    ]


def test_project_dataset_listing_regex_error_has_no_permissions_hint(
    tmp_path: Path,
) -> None:
    source, _ = _run_off_project(tmp_path, error=re.error("Invalid pattern"))

    (failure,) = source.report.failures
    assert failure.title == "Unable to get datasets for project"
    assert "Invalid pattern" in str(failure.context)
    assert "Does your service account have" not in (failure.message or "")


@pytest.mark.parametrize(
    "stateful",
    [
        None,
        {"enabled": False, "remove_stale_metadata": True},
        {"enabled": True, "remove_stale_metadata": False},
    ],
)
def test_bigquery_off_project_is_a_warning_when_clean_up_cannot_delete(
    tmp_path: Path, stateful: Optional[Dict[str, Any]]
) -> None:
    source, _ = _run_off_project(tmp_path, stateful=stateful, ingested_before=True)

    assert not source.report.failures


_QUERY_LOG_OFF_ERROR = BadRequest(
    "The project off-proj has not enabled BigQuery.; reason: invalid, "
    "message: The project off-proj has not enabled BigQuery."
)


def _run_whole_source(
    tmp_path: Path,
    project_ids: Optional[List[str]] = None,
    ingested_before: bool = False,
    datasets_off: bool = True,
) -> Tuple[BigqueryV2Source, List[str]]:
    config: Dict[str, Any] = {
        "include_table_lineage": True,
        "include_usage_statistics": False,
        "stateful_ingestion": {
            **_CLEAN_UP_ON,
            "state_provider": {
                "type": "file",
                "config": {"filename": str(tmp_path / "state.json")},
            },
        },
    }
    if project_ids:
        config["project_ids"] = project_ids
    projects = [BigqueryProject(id=p, name=p) for p in ("ok-proj", "off-proj")]
    asked: List[str] = []

    def list_datasets(project_id: str, **kwargs: Any) -> List[BigqueryDataset]:
        if datasets_off and project_id == "off-proj":
            raise _BIGQUERY_OFF_ERROR
        return []

    def query_log(
        extractor: Any, project: BigqueryProject, region: str
    ) -> Iterator[Any]:
        asked.append(project.id)
        if project.id == "off-proj":
            raise _QUERY_LOG_OFF_ERROR
        return iter(())

    with (
        patch.object(
            BigQueryConnectionConfig, "get_bigquery_client", new=lambda self: None
        ),
        patch.object(BigQueryV2Config, "get_projects_client"),
        patch.object(
            BigQuerySchemaApi, "get_datasets_for_project_id", side_effect=list_datasets
        ),
        patch(
            "datahub.ingestion.source.bigquery_v2.bigquery.get_projects",
            return_value=projects,
        ),
        patch(
            "datahub.ingestion.source.bigquery_v2.queries_extractor.get_projects",
            return_value=projects,
        ),
        patch(
            "datahub.ingestion.source.bigquery_v2.queries_extractor."
            "BigQueryQueriesExtractor.fetch_region_query_log",
            side_effect=query_log,
            autospec=True,
        ),
    ):
        source = BigqueryV2Source(
            config=BigQueryV2Config.model_validate(config),
            ctx=PipelineContext(run_id="test", pipeline_name="test-pipeline"),
        )
        urns = (
            [source.bq_schema_extractor.gen_project_id_key("off-proj").as_urn()]
            if ingested_before
            else []
        )
        with patch.object(
            StateProviderWrapper,
            "_get_last_checkpoint",
            return_value=SimpleNamespace(state=GenericCheckpointState(urns=urns)),
        ):
            list(source.get_workunits_internal())
    return source, asked


@pytest.mark.parametrize(
    "project_ids, ingested_before, failure_titles",
    [
        (None, False, []),
        (None, True, ["Unable to get datasets for project"]),
        (["ok-proj", "off-proj"], False, ["Unable to get datasets for project"]),
    ],
)
def test_bigquery_off_project_is_not_asked_for_query_history(
    tmp_path: Path,
    project_ids: Optional[List[str]],
    ingested_before: bool,
    failure_titles: List[str],
) -> None:
    source, asked = _run_whole_source(tmp_path, project_ids, ingested_before)

    assert set(asked) == {"ok-proj"}
    assert [f.title for f in source.report.failures] == failure_titles


def test_bigquery_off_only_in_query_history_is_a_warning(tmp_path: Path) -> None:
    # The API can change state between schema extraction and queries extraction.
    source, asked = _run_whole_source(tmp_path, datasets_off=False)

    assert asked.count("off-proj") == 1
    assert not source.report.failures
    assert "BigQuery API not enabled for project" in [
        w.title for w in source.report.warnings
    ]


def _list_item(table_id: str, table_type: str = "TABLE") -> TableListItem:
    return TableListItem(
        {
            "tableReference": {
                "projectId": "test-project",
                "datasetId": "test-dataset",
                "tableId": table_id,
            },
            "type": table_type,
        }
    )


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_core_table_details_records_shard_families(
    get_projects_client: MagicMock, get_bq_client_mock: MagicMock
) -> None:
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    client_mock.list_tables.return_value = [
        _list_item("events_20250101"),
        _list_item("events_20250102"),
        _list_item("events20250103"),
        _list_item("single_20250101"),
        # Copies of a real table are skipped, so they form no family.
        _list_item("orders"),
        _list_item("orders_20250101"),
        _list_item("orders_20250102"),
        _list_item("customers"),
    ]
    config = BigQueryV2Config.model_validate({"project_id": "test-project"})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))

    shard_families: Dict[str, List[str]] = {}
    tables = source.bq_schema_extractor.get_core_table_details(
        "test-dataset", "test-project", "_", shard_families=shard_families
    )

    assert sorted(tables) == [
        "customers",
        "events20250103",
        "orders",
        "single_20250101",
    ]
    assert shard_families == {
        "events20250103": ["events_20250101", "events_20250102", "events20250103"]
    }


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_get_core_table_details_skips_sharded_view_families(
    get_projects_client: MagicMock, get_bq_client_mock: MagicMock
) -> None:
    # PARTITIONS has no rows for views, so recording the family would only cost a
    # query; the latest view shard is still kept as a table.
    client_mock = MagicMock()
    get_bq_client_mock.return_value = client_mock
    client_mock.list_tables.return_value = [
        _list_item("daily_20250101", "VIEW"),
        _list_item("daily_20250102", "VIEW"),
    ]
    config = BigQueryV2Config.model_validate({"project_id": "test-project"})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))

    shard_families: Dict[str, List[str]] = {}
    tables = source.bq_schema_extractor.get_core_table_details(
        "test-dataset", "test-project", "_", shard_families=shard_families
    )

    assert sorted(tables) == ["daily_20250102"]
    assert shard_families == {}


def _partition_row(
    table_name: str, rows: int, logical: int, active: int, long_term: int
) -> SimpleNamespace:
    return SimpleNamespace(
        table_name=table_name,
        total_rows=rows,
        total_logical_bytes=logical,
        active_billable_bytes=active,
        long_term_billable_bytes=long_term,
    )


def test_get_sharded_table_stats_sums_each_family_in_bounded_queries() -> None:
    # PARTITIONS rejects a query that reads more than 1000 tables, so a long shard
    # history must be summed over several filtered queries.
    events = [f"events_{20200101 + i}" for i in range(1001)]
    families = {events[-1]: events, "logs_20250102": ["logs_20250101", "logs_20250102"]}
    queries: List[str] = []

    def run(query: str) -> List[SimpleNamespace]:
        queries.append(query)
        return [
            _partition_row(name, 10, 100, 60, 40)
            for name in sorted(n for shards in families.values() for n in shards)
            if f"'{name}'" in query
        ]

    schema_api = BigQuerySchemaApi(
        report=BigQueryV2Report().schema_api_perf,
        client=MagicMock(),
        projects_client=MagicMock(),
    )
    with patch.object(schema_api, "get_query_result", side_effect=run):
        totals = schema_api.get_sharded_table_stats(
            "test-project", "test-dataset", families
        )

    assert len(queries) == 2
    assert all(len(re.findall(r"'(?:events|logs)_\d+'", q)) <= 1000 for q in queries)
    assert totals == {
        events[-1]: ShardedTableStats(10010, 100100, 60060, 40040),
        "logs_20250102": ShardedTableStats(20, 200, 120, 80),
    }


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
@pytest.mark.parametrize("fails", [False, True])
def test_table_batch_attaches_shard_totals_or_warns(
    get_projects_client: MagicMock, get_bq_client_mock: MagicMock, fails: bool
) -> None:
    config = BigQueryV2Config.model_validate({"project_id": "test-project"})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    schema_gen = source.bq_schema_extractor
    latest = BigqueryTable(
        name="events_20250102",
        comment=None,
        created=None,
        last_altered=None,
        size_in_bytes=None,
        rows_count=None,
    )
    plain = BigqueryTable(
        name="customers",
        comment=None,
        created=None,
        last_altered=None,
        size_in_bytes=None,
        rows_count=None,
    )
    totals = ShardedTableStats(rows_count=30, size_in_bytes=300)

    with (
        patch.object(
            schema_gen.schema_api,
            "get_tables_for_dataset",
            return_value=iter([latest, plain]),
        ),
        patch.object(
            schema_gen.schema_api,
            "get_sharded_table_stats",
            side_effect=RuntimeError("boom") if fails else None,
            return_value={"events_20250102": totals},
        ) as stats_mock,
    ):
        tables = list(
            schema_gen._get_table_batch(
                "test-project",
                "test-dataset",
                {"events_20250102": MagicMock(), "customers": MagicMock()},
                True,
                {
                    "events_20250102": ["events_20250101", "events_20250102"],
                    "other_20250102": ["other_20250101", "other_20250102"],
                },
            )
        )

    # Only families in this batch are queried.
    assert stats_mock.call_args.args[2] == {
        "events_20250102": ["events_20250101", "events_20250102"]
    }
    assert latest.sharded_table_stats == (None if fails else totals)
    assert plain.sharded_table_stats is None
    assert len(tables) == 2
    assert bool(source.report.warnings) is fails


@patch.object(BigQueryV2Config, "get_bigquery_client")
@patch.object(BigQueryV2Config, "get_projects_client")
def test_gen_table_dataset_workunits_reports_shard_totals(
    get_projects_client: MagicMock, get_bq_client_mock: MagicMock
) -> None:
    config = BigQueryV2Config.model_validate({"project_id": "test-project"})
    source = BigqueryV2Source(config=config, ctx=PipelineContext(run_id="test"))
    table = BigqueryTable(
        name="events_20250102",
        comment=None,
        created=None,
        last_altered=None,
        rows_count=10,
        size_in_bytes=100,
        active_billable_bytes=60,
        long_term_billable_bytes=40,
        sharded_table_stats=ShardedTableStats(
            rows_count=30,
            size_in_bytes=300,
            active_billable_bytes=180,
            long_term_billable_bytes=120,
        ),
    )

    mcps = list(
        source.bq_schema_extractor.gen_table_dataset_workunits(
            table, [], "test-project", "test-dataset"
        )
    )

    properties = next(
        mcp.metadata.aspect  # type: ignore
        for mcp in mcps
        if isinstance(mcp.metadata.aspect, DatasetPropertiesClass)  # type: ignore
    )
    assert properties.customProperties["size_in_bytes"] == "300"
    assert properties.customProperties["billable_bytes_active"] == "180"
    assert properties.customProperties["billable_bytes_long_term"] == "120"

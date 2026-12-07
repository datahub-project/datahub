"""Unit tests for Fabric Data Factory lineage extractors.

Tests CopyActivityLineageExtractor and InvokePipelineLineageExtractor,
covering connection resolution, platform mapping, OneLake URN generation,
table name extraction, and cross-pipeline lineage.
"""

from typing import Any, Dict, List, Optional

from datahub.ingestion.source.fabric.common.models import FabricConnection
from datahub.ingestion.source.fabric.data_factory.lineage import (
    CopyActivityLineageExtractor,
    InvokePipelineLineageExtractor,
)
from datahub.ingestion.source.fabric.data_factory.models import (
    ActivityDependency,
    PipelineActivity,
)
from datahub.ingestion.source.fabric.data_factory.report import (
    FabricDataFactorySourceReport,
)

WS_ID = "ws-11111111-1111-1111-1111-111111111111"
ARTIFACT_ID = "lh-00000000-0000-0000-0000-000000000001"
CHILD_PIPELINE_ID = "pl-child-1111-1111-1111-111111111111"


def _make_activity(
    name: str = "TestActivity",
    activity_type: str = "Copy",
    type_properties: Optional[Dict[str, Any]] = None,
) -> PipelineActivity:
    return PipelineActivity(
        name=name,
        type=activity_type,
        type_properties=type_properties or {},
    )


def _make_connection(
    conn_id: str,
    display_name: str,
    connection_type: str,
) -> FabricConnection:
    return FabricConnection(
        id=conn_id,
        display_name=display_name,
        connection_type=connection_type,
    )


class TestResolvePlatform:
    """Tests for _resolve_platform method."""

    def setup_method(self) -> None:
        self.extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )

    def test_fabric_connection_type(self) -> None:
        assert self.extractor._resolve_platform("Snowflake") == "snowflake"

    def test_fabric_onelake_type(self) -> None:
        assert self.extractor._resolve_platform("Lakehouse") == "fabric-onelake"

    def test_adf_linked_service_fallback(self) -> None:
        # AzureBlobStorage is in ADF_LINKED_SERVICE_PLATFORM_MAP, not FABRIC_CONNECTION_PLATFORM_MAP
        result = self.extractor._resolve_platform("AzureBlobStorage")
        assert result == "abs"

    def test_unmapped_returns_connection_type(self) -> None:
        assert self.extractor._resolve_platform("UnknownDB") == "UnknownDB"


class TestResolvePlatformInstance:
    def setup_method(self) -> None:
        self.extractor = CopyActivityLineageExtractor(
            connections_cache={},
            report=FabricDataFactorySourceReport(),
            env="PROD",
            platform_instance="global-instance",
            platform_instance_map={"My Snowflake": "snowflake-prod"},
        )

    def test_connection_in_map(self) -> None:
        assert (
            self.extractor._resolve_platform_instance("My Snowflake")
            == "snowflake-prod"
        )

    def test_connection_not_in_map_falls_back_to_global(self) -> None:
        assert (
            self.extractor._resolve_platform_instance("Unknown Conn")
            == "global-instance"
        )

    def test_none_connection_falls_back_to_global(self) -> None:
        assert self.extractor._resolve_platform_instance(None) == "global-instance"

    def test_no_map_no_global(self) -> None:
        extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )
        assert extractor._resolve_platform_instance("anything") is None


class TestResolveConnectionAndType:
    """Tests for _resolve_connection_and_type - the multi-fallback resolution chain."""

    def test_external_references_cache_hit(self) -> None:
        """Path 1: externalReferences.connection → cache lookup."""
        conn = _make_connection("conn-1", "My Snowflake", "Snowflake")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-1": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
        )
        name, ctype = extractor._resolve_connection_and_type(
            {"externalReferences": {"connection": "conn-1"}}
        )
        assert name == "My Snowflake"
        assert ctype == "Snowflake"

    def test_connection_settings_external_references_cache_hit(self) -> None:
        """Path 2a: connectionSettings.properties.externalReferences → cache."""
        conn = _make_connection("conn-2", "My Postgres", "PostgreSQL")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-2": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
        )
        name, ctype = extractor._resolve_connection_and_type(
            {
                "connectionSettings": {
                    "properties": {"externalReferences": {"connection": "conn-2"}}
                }
            }
        )
        assert name == "My Postgres"
        assert ctype == "PostgreSQL"

    def test_connection_settings_inline_type(self) -> None:
        """Path 2b: connectionSettings inline type."""
        extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )
        name, ctype = extractor._resolve_connection_and_type(
            {
                "connectionSettings": {
                    "name": "LH Connection",
                    "properties": {"type": "Lakehouse"},
                }
            }
        )
        assert name == "LH Connection"
        assert ctype == "Lakehouse"

    def test_linked_service_inline_type(self) -> None:
        """Path 3: linkedService."""
        extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )
        name, ctype = extractor._resolve_connection_and_type(
            {
                "linkedService": {
                    "name": "AzureBlob_LS",
                    "properties": {"type": "AzureBlobStorage"},
                }
            }
        )
        assert name == "AzureBlob_LS"
        assert ctype == "AzureBlobStorage"

    def test_no_connection_returns_none(self) -> None:
        extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )
        name, ctype = extractor._resolve_connection_and_type({})
        assert name is None
        assert ctype is None

    def test_cache_miss_falls_through(self) -> None:
        """externalReferences with unknown ID falls through to next resolution path."""
        extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )
        name, ctype = extractor._resolve_connection_and_type(
            {
                "externalReferences": {"connection": "unknown-id"},
                "connectionSettings": {
                    "name": "Fallback",
                    "properties": {"type": "SQL"},
                },
            }
        )
        assert name == "Fallback"
        assert ctype == "SQL"


class TestExtractTableName:
    def test_schema_and_table(self) -> None:
        result = CopyActivityLineageExtractor._extract_table_name(
            {"schema": "public", "table": "customers"}
        )
        assert result == "public.customers"

    def test_table_only(self) -> None:
        result = CopyActivityLineageExtractor._extract_table_name(
            {"table": "customers"}
        )
        assert result == "customers"

    def test_file_path_from_location(self) -> None:
        result = CopyActivityLineageExtractor._extract_table_name(
            {
                "location": {
                    "container": "raw",
                    "folderPath": "data/",
                    "fileName": "out.csv",
                }
            }
        )
        assert result == "raw/data/out.csv"

    def test_empty_returns_none(self) -> None:
        assert CopyActivityLineageExtractor._extract_table_name({}) is None


class TestExtractFilePath:
    def test_container_folder_file(self) -> None:
        result = CopyActivityLineageExtractor._extract_file_path(
            {"container": "raw", "folderPath": "data/2024/", "fileName": "output.csv"}
        )
        assert result == "raw/data/2024/output.csv"

    def test_filesystem_only(self) -> None:
        result = CopyActivityLineageExtractor._extract_file_path(
            {"fileSystem": "adls-fs"}
        )
        assert result == "adls-fs"

    def test_bucket_name(self) -> None:
        result = CopyActivityLineageExtractor._extract_file_path(
            {"bucketName": "my-bucket", "folderPath": "/prefix/"}
        )
        assert result == "my-bucket/prefix"

    def test_folder_strips_slashes(self) -> None:
        result = CopyActivityLineageExtractor._extract_file_path(
            {"container": "c", "folderPath": "/path/to/data/"}
        )
        assert result == "c/path/to/data"

    def test_empty_location_returns_none(self) -> None:
        assert CopyActivityLineageExtractor._extract_file_path({}) is None


class TestResolveOnelakeUrn:
    def setup_method(self) -> None:
        self.extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )

    def test_structured_with_schema_and_table(self) -> None:
        ds = {
            "connectionSettings": {
                "properties": {
                    "typeProperties": {"artifactId": ARTIFACT_ID, "workspaceId": WS_ID},
                }
            },
            "typeProperties": {"table": "customers", "schema": "dbo"},
        }
        activity = _make_activity()
        result = self.extractor._resolve_onelake_urn(ds, activity, WS_ID)
        assert result is not None
        assert "fabric-onelake" in result
        assert f"{WS_ID}.{ARTIFACT_ID}.dbo.customers" in result

    def test_no_artifact_id_returns_none(self) -> None:
        ds: Dict[str, Any] = {
            "connectionSettings": {"properties": {}},
            "typeProperties": {},
        }
        result = self.extractor._resolve_onelake_urn(ds, _make_activity(), WS_ID)
        assert result is None

    def test_no_table_returns_none(self) -> None:
        """File-based datasets (no table) currently return None."""
        ds = {
            "connectionSettings": {
                "properties": {
                    "typeProperties": {"artifactId": ARTIFACT_ID},
                }
            },
            "typeProperties": {"location": {"container": "Files"}},
        }
        result = self.extractor._resolve_onelake_urn(ds, _make_activity(), WS_ID)
        assert result is None

    def test_workspace_id_fallback_to_pipeline_workspace(self) -> None:
        """When workspaceId is absent, falls back to pipeline's workspace."""
        pipeline_ws = "ws-pipeline-workspace"
        ds = {
            "connectionSettings": {
                "properties": {
                    "typeProperties": {"artifactId": ARTIFACT_ID},
                }
            },
            "typeProperties": {"table": "t1", "schema": "s1"},
        }
        result = self.extractor._resolve_onelake_urn(ds, _make_activity(), pipeline_ws)
        assert result is not None
        assert pipeline_ws in result

    def test_linked_service_type_properties(self) -> None:
        """linkedService.properties.typeProperties provides artifactId and workspaceId."""
        ds = {
            "linkedService": {
                "name": "ConnectorTestLakehouse",
                "properties": {
                    "type": "Lakehouse",
                    "typeProperties": {
                        "workspaceId": WS_ID,
                        "artifactId": ARTIFACT_ID,
                        "rootFolder": "Tables",
                    },
                },
            },
            "typeProperties": {"schema": "dbo", "table": "Employee"},
        }
        result = self.extractor._resolve_onelake_urn(
            ds, _make_activity(), "fallback-ws"
        )
        assert result is not None
        assert "fabric-onelake" in result
        assert f"{WS_ID}.{ARTIFACT_ID}.dbo.Employee" in result


class TestCopyExtractLineage:
    """End-to-end tests for CopyActivityLineageExtractor.extract_lineage."""

    def test_external_source_and_onelake_sink(self) -> None:
        conn = _make_connection("conn-sf", "My Snowflake", "Snowflake")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-sf": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
        )
        activity = _make_activity(
            type_properties={
                "source": {
                    "datasetSettings": {
                        "externalReferences": {"connection": "conn-sf"},
                        "typeProperties": {"schema": "public", "table": "customers"},
                    }
                },
                "sink": {
                    "datasetSettings": {
                        "connectionSettings": {
                            "properties": {
                                "type": "Lakehouse",
                                "typeProperties": {
                                    "artifactId": ARTIFACT_ID,
                                    "workspaceId": WS_ID,
                                },
                            },
                        },
                        "typeProperties": {
                            "artifactId": ARTIFACT_ID,
                            "workspaceId": WS_ID,
                            "table": "customers",
                            "schema": "dbo",
                        },
                    }
                },
            }
        )
        inputs, outputs = extractor.extract_lineage(activity, WS_ID)
        assert len(inputs) == 1
        assert len(outputs) == 1
        assert "snowflake" in inputs[0]
        assert "public.customers" in inputs[0]
        assert "fabric-onelake" in outputs[0]

    def test_empty_source_and_sink(self) -> None:
        extractor = CopyActivityLineageExtractor(
            connections_cache={}, report=FabricDataFactorySourceReport(), env="PROD"
        )
        activity = _make_activity(type_properties={})
        inputs, outputs = extractor.extract_lineage(activity, WS_ID)
        assert inputs == []
        assert outputs == []

    def test_destination_key_alias_for_sink(self) -> None:
        """The 'destination' key is used as fallback when 'sink' is absent."""
        conn = _make_connection("conn-1", "Dest Conn", "SQL")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-1": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
        )
        activity = _make_activity(
            type_properties={
                "source": {
                    "datasetSettings": {
                        "externalReferences": {"connection": "conn-1"},
                        "typeProperties": {"table": "src_table"},
                    }
                },
                "destination": {
                    "datasetSettings": {
                        "externalReferences": {"connection": "conn-1"},
                        "typeProperties": {"table": "dest_table"},
                    }
                },
            }
        )
        inputs, outputs = extractor.extract_lineage(activity, WS_ID)
        assert len(inputs) == 1
        assert len(outputs) == 1


class TestFindRootActivity:
    def test_single_root(self) -> None:
        activities = [
            PipelineActivity(
                name="Root", type="Lookup", type_properties={}, depends_on=[]
            ),
            PipelineActivity(
                name="Step2",
                type="Copy",
                type_properties={},
                depends_on=[
                    ActivityDependency(
                        activity="Root", dependency_conditions=["Succeeded"]
                    )
                ],
            ),
        ]
        result = InvokePipelineLineageExtractor._find_root_activity(activities)
        assert result == "Root"

    def test_empty_list_returns_none(self) -> None:
        assert InvokePipelineLineageExtractor._find_root_activity([]) is None


class TestInvokePipelineExtractLineage:
    def _make_extractor(
        self,
        cache: Optional[Dict] = None,
    ) -> InvokePipelineLineageExtractor:
        return InvokePipelineLineageExtractor(
            pipeline_activities_cache=cache or {},
            report=FabricDataFactorySourceReport(),
            platform="fabric-data-factory",
            env="PROD",
        )

    def test_unsupported_operation_type_returns_none(self) -> None:
        extractor = self._make_extractor()
        activity = _make_activity(
            activity_type="InvokePipeline",
            type_properties={"operationType": "InvokeADFPipeline"},
        )
        assert extractor.extract_lineage(activity, WS_ID) is None

    def test_no_operation_type_returns_none(self) -> None:
        extractor = self._make_extractor()
        activity = _make_activity(
            activity_type="InvokePipeline",
            type_properties={},
        )
        assert extractor.extract_lineage(activity, WS_ID) is None

    def test_no_pipeline_id_returns_none(self) -> None:
        extractor = self._make_extractor()
        activity = _make_activity(
            activity_type="InvokePipeline",
            type_properties={"operationType": "InvokeFabricPipeline"},
        )
        assert extractor.extract_lineage(activity, WS_ID) is None

    def test_child_pipeline_not_in_cache(self) -> None:
        extractor = self._make_extractor()
        activity = _make_activity(
            activity_type="InvokePipeline",
            type_properties={
                "operationType": "InvokeFabricPipeline",
                "pipelineId": CHILD_PIPELINE_ID,
            },
        )
        result = extractor.extract_lineage(activity, WS_ID)
        assert result is not None
        # child_datajob_urn is None because the child pipeline isn't cached
        assert result.child_datajob_urn is None
        assert result.custom_properties["calls_pipeline_id"] == CHILD_PIPELINE_ID

    def test_child_pipeline_resolved(self) -> None:
        child_activities: List[PipelineActivity] = [
            PipelineActivity(
                name="ChildRoot", type="Lookup", type_properties={}, depends_on=[]
            ),
            PipelineActivity(name="ChildStep2", type="Copy", type_properties={}),
        ]
        cache: dict = {(WS_ID, CHILD_PIPELINE_ID): child_activities}
        extractor = self._make_extractor(cache=cache)

        activity = _make_activity(
            name="CallChild",
            activity_type="InvokePipeline",
            type_properties={
                "operationType": "InvokeFabricPipeline",
                "pipelineId": CHILD_PIPELINE_ID,
            },
        )
        result = extractor.extract_lineage(activity, WS_ID)
        assert result is not None
        assert result.child_datajob_urn is not None
        assert "ChildRoot" in result.child_datajob_urn
        assert result.custom_properties["child_root_activity"] == "ChildRoot"
        assert result.custom_properties["operation_type"] == "InvokeFabricPipeline"

    def test_cross_workspace_child(self) -> None:
        """When workspaceId is specified, uses that instead of parent workspace."""
        other_ws = "ws-other-workspace"
        child_activities: List[PipelineActivity] = [
            PipelineActivity(
                name="Step1", type="Copy", type_properties={}, depends_on=[]
            ),
        ]
        cache: dict = {(other_ws, CHILD_PIPELINE_ID): child_activities}
        extractor = self._make_extractor(cache=cache)

        activity = _make_activity(
            activity_type="InvokePipeline",
            type_properties={
                "operationType": "InvokeFabricPipeline",
                "pipelineId": CHILD_PIPELINE_ID,
                "workspaceId": other_ws,
            },
        )
        result = extractor.extract_lineage(activity, WS_ID)
        assert result is not None
        assert result.child_datajob_urn is not None
        assert result.custom_properties["calls_workspace_id"] == other_ws


def _dataset_settings(
    dataset_type: str,
    type_properties: Dict[str, Any],
    connection_id: str = "conn-not-in-cache",
) -> Dict[str, Any]:
    """datasetSettings as pipeline-content.json stores them: the connection is
    only an ID, so a cache miss leaves just the dataset type."""
    return {
        "type": dataset_type,
        "typeProperties": type_properties,
        "externalReferences": {"connection": connection_id},
    }


def _copy_activity(
    source_ds: Dict[str, Any], sink_ds: Dict[str, Any]
) -> PipelineActivity:
    return _make_activity(
        name="CopyEntity",
        type_properties={
            "source": {"datasetSettings": source_ds},
            "sink": {"datasetSettings": sink_ds},
        },
    )


def _extractor(
    report: Optional[FabricDataFactorySourceReport] = None,
) -> CopyActivityLineageExtractor:
    return CopyActivityLineageExtractor(
        connections_cache={},
        report=report or FabricDataFactorySourceReport(),
        env="PROD",
    )


DATAVERSE_SOURCE = _dataset_settings(
    "CommonDataServiceForAppsEntity", {"entityName": "my_entity"}
)
SNOWFLAKE_SINK = _dataset_settings(
    "SnowflakeTable",
    {"database": "MY_DB", "schema": "STAGE", "table": "MY_ENTITY"},
)


class TestDatasetTypeFallback:
    """A connection the service principal cannot read is missing from the
    cache; the dataset type still identifies the platform."""

    def test_dataset_type_resolves_platform(self) -> None:
        extractor = _extractor()
        assert extractor._resolve_platform(None, "SnowflakeTable") == "snowflake"
        assert (
            extractor._resolve_platform(None, "CommonDataServiceForAppsEntity")
            == "dataverse"
        )

    def test_connection_type_wins_over_dataset_type(self) -> None:
        assert _extractor()._resolve_platform("SQL", "SnowflakeTable") == "mssql"

    def test_nothing_known_returns_none(self) -> None:
        assert _extractor()._resolve_platform(None, "UnknownTable") is None


class TestDataverseToSnowflakeCopy:
    def test_entity_source_and_three_part_sink(self) -> None:
        inputs, outputs = _extractor().extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, SNOWFLAKE_SINK), WS_ID
        )
        assert inputs == [
            "urn:li:dataset:(urn:li:dataPlatform:dataverse,my_entity,PROD)"
        ]
        # Snowflake names are lowercased by default, as the Snowflake connector does.
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.stage.my_entity,PROD)"
        ]

    def test_lowercase_default_follows_each_platform(self) -> None:
        sink = _dataset_settings(
            "SqlServerTable",
            {"database": "MY_DB", "schema": "dbo", "table": "MY_TABLE"},
        )
        _, outputs = _extractor().extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:mssql,MY_DB.dbo.MY_TABLE,PROD)"
        ]

    def test_lowercase_false_keeps_snowflake_case(self) -> None:
        extractor = CopyActivityLineageExtractor(
            connections_cache={},
            report=FabricDataFactorySourceReport(),
            env="PROD",
            convert_urns_to_lowercase=False,
        )
        _, outputs = extractor.extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, SNOWFLAKE_SINK), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,MY_DB.STAGE.MY_ENTITY,PROD)"
        ]

    def test_lowercase_with_platform_instance(self) -> None:
        conn = _make_connection("conn-sf", "warehouse-conn", "Snowflake")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-sf": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
            platform_instance_map={"warehouse-conn": "my_instance"},
            convert_urns_to_lowercase=True,
        )
        sink = _dataset_settings(
            "SnowflakeTable",
            {"database": "MY_DB", "schema": "STAGE", "table": "MY_ENTITY"},
            connection_id="conn-sf",
        )
        _, outputs = extractor.extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
            "my_instance.my_db.stage.my_entity,PROD)"
        ]

    def test_database_only_for_three_part_platforms(self) -> None:
        props = {"database": "my_db", "schema": "my_schema", "table": "my_table"}
        assert (
            CopyActivityLineageExtractor._extract_table_name(
                props, include_database=True
            )
            == "my_db.my_schema.my_table"
        )
        assert (
            CopyActivityLineageExtractor._extract_table_name(props)
            == "my_schema.my_table"
        )

    def test_database_needs_schema(self) -> None:
        # database.table matches no connector's name; keep the old table-only name.
        props = {"database": "my_db", "table": "my_table"}
        assert (
            CopyActivityLineageExtractor._extract_table_name(
                props, include_database=True
            )
            == "my_table"
        )

    def test_unreadable_connection_matched_by_id(self) -> None:
        extractor = CopyActivityLineageExtractor(
            connections_cache={},
            report=FabricDataFactorySourceReport(),
            env="PROD",
            platform_instance_map={"conn-not-in-cache": "my_instance"},
        )
        _, outputs = extractor.extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, SNOWFLAKE_SINK), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
            "my_instance.my_db.stage.my_entity,PROD)"
        ]

    def test_connection_id_mapping_survives_readable_connection(self) -> None:
        # Granting the service principal access must not drop the instance.
        conn = _make_connection("conn-sf", "warehouse-conn", "Snowflake")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-sf": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
            platform_instance_map={"conn-sf": "my_instance"},
        )
        sink = _dataset_settings(
            "SnowflakeTable",
            {"database": "MY_DB", "schema": "STAGE", "table": "MY_ENTITY"},
            connection_id="conn-sf",
        )
        _, outputs = extractor.extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
            "my_instance.my_db.stage.my_entity,PROD)"
        ]

    def test_non_string_name_part_skips_only_that_dataset(self) -> None:
        report = FabricDataFactorySourceReport()
        sink = _dataset_settings(
            "SnowflakeTable",
            {"schema": "STAGE", "table": {"value": "my_table", "type": "String"}},
        )
        inputs, outputs = _extractor(report).extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert inputs == [
            "urn:li:dataset:(urn:li:dataPlatform:dataverse,my_entity,PROD)"
        ]
        assert outputs == []
        assert report.num_unnamed_datasets_skipped == 1

    def test_dynamic_database_without_schema_is_not_in_name(self) -> None:
        report = FabricDataFactorySourceReport()
        sink = _dataset_settings(
            "SnowflakeTable",
            {"database": "@pipeline().parameters.Db", "table": "MY_TABLE"},
        )
        _, outputs = _extractor(report).extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,my_table,PROD)"
        ]
        assert report.num_dynamic_dataset_names_skipped == 0

    def test_lowercase_keeps_file_paths(self) -> None:
        conn = _make_connection("conn-blob", "storage-conn", "AzureBlobs")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-blob": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
            convert_urns_to_lowercase=True,
        )
        sink = _dataset_settings(
            "DelimitedText",
            {
                "location": {
                    "container": "Raw",
                    "folderPath": "Data/In",
                    "fileName": "File.csv",
                }
            },
            connection_id="conn-blob",
        )
        inputs, outputs = extractor.extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert inputs == [
            "urn:li:dataset:(urn:li:dataPlatform:dataverse,my_entity,PROD)"
        ]
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:abs,Raw/Data/In/File.csv,PROD)"
        ]

    def test_escaped_at_sign_in_file_path(self) -> None:
        conn = _make_connection("conn-blob", "storage-conn", "AzureBlobs")
        extractor = CopyActivityLineageExtractor(
            connections_cache={"conn-blob": conn},
            report=FabricDataFactorySourceReport(),
            env="PROD",
        )
        sink = _dataset_settings(
            "DelimitedText",
            {"location": {"container": "raw", "fileName": "@@export.csv"}},
            connection_id="conn-blob",
        )
        _, outputs = extractor.extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:abs,raw/@export.csv,PROD)"
        ]


class TestDynamicDatasetNames:
    """A ForEach over a config table names datasets with expressions such as
    @item().TableName. They are resolved only at run time and must not end up
    inside URNs."""

    def test_expression_names_are_skipped_and_counted(self) -> None:
        report = FabricDataFactorySourceReport()
        source = _dataset_settings(
            "CommonDataServiceForAppsEntity",
            {"entityName": {"value": "@item().TableName", "type": "Expression"}},
        )
        sink = _dataset_settings(
            "SnowflakeTable",
            {"database": "MY_DB", "schema": "STAGE", "table": "@{item().TableName}"},
        )
        inputs, outputs = _extractor(report).extract_lineage(
            _copy_activity(source, sink), WS_ID
        )
        assert inputs == []
        assert outputs == []
        assert report.num_dynamic_dataset_names_skipped == 2
        assert [info.title for info in report.infos] == [
            "Copy activity dataset name is dynamic"
        ]

    def test_query_source_without_entity_is_skipped_and_counted(self) -> None:
        # A Dataverse source that reads with FetchXML carries the query on the
        # activity's source block; its dataset names no entity.
        report = FabricDataFactorySourceReport()
        activity = _make_activity(
            name="CopyEntity",
            type_properties={
                "source": {
                    "type": "CommonDataServiceForAppsSource",
                    "query": "<fetch><entity name='my_entity' /></fetch>",
                    "datasetSettings": _dataset_settings(
                        "CommonDataServiceForAppsEntity", {}
                    ),
                },
                "sink": {"datasetSettings": SNOWFLAKE_SINK},
            },
        )
        inputs, outputs = _extractor(report).extract_lineage(activity, WS_ID)
        assert inputs == []
        assert len(outputs) == 1
        assert report.num_unnamed_datasets_skipped == 1
        assert [info.title for info in report.infos] == [
            "Copy activity dataset has no table name"
        ]

    def test_escaped_at_sign_is_a_literal(self) -> None:
        report = FabricDataFactorySourceReport()
        sink = _dataset_settings(
            "SnowflakeTable", {"schema": "STAGE", "table": "@@my_table"}
        )
        _, outputs = _extractor(report).extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,stage.@my_table,PROD)"
        ]
        assert report.num_dynamic_dataset_names_skipped == 0

    def test_interpolation_inside_a_name_is_dynamic(self) -> None:
        report = FabricDataFactorySourceReport()
        sink = _dataset_settings(
            "SnowflakeTable", {"schema": "STAGE", "table": "tbl_@{item().Name}"}
        )
        _, outputs = _extractor(report).extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == []
        assert report.num_dynamic_dataset_names_skipped == 1

    def test_escaped_interpolation_is_a_literal(self) -> None:
        report = FabricDataFactorySourceReport()
        sink = _dataset_settings(
            "SnowflakeTable", {"schema": "STAGE", "table": "tbl_@@{x}"}
        )
        _, outputs = _extractor(report).extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == [
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,stage.tbl_@{x},PROD)"
        ]
        assert report.num_dynamic_dataset_names_skipped == 0

    def test_dynamic_database_ignored_off_three_part_platforms(self) -> None:
        # Dataverse names never include the database, so a dynamic one is harmless.
        report = FabricDataFactorySourceReport()
        source = _dataset_settings(
            "CommonDataServiceForAppsEntity",
            {"database": "@pipeline().parameters.Db", "entityName": "my_entity"},
        )
        inputs, _ = _extractor(report).extract_lineage(
            _copy_activity(source, SNOWFLAKE_SINK), WS_ID
        )
        assert inputs == [
            "urn:li:dataset:(urn:li:dataPlatform:dataverse,my_entity,PROD)"
        ]
        assert report.num_dynamic_dataset_names_skipped == 0

    def test_onelake_expression_artifact_is_skipped(self) -> None:
        report = FabricDataFactorySourceReport()
        sink = _dataset_settings(
            "LakehouseTable",
            {
                "artifactId": "@pipeline().parameters.LakehouseId",
                "workspaceId": WS_ID,
                "schema": "dbo",
                "table": "my_table",
            },
        )
        _, outputs = _extractor(report).extract_lineage(
            _copy_activity(DATAVERSE_SOURCE, sink), WS_ID
        )
        assert outputs == []
        assert report.num_dynamic_dataset_names_skipped == 1

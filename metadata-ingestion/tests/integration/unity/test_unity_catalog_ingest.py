import contextlib
import json
import uuid
from collections import namedtuple
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ContextManager, Dict, Iterable, List, Optional, Set
from unittest import mock
from unittest.mock import patch

import databricks
import pytest
import time_machine
from databricks.sdk.service.catalog import (
    CatalogInfo,
    SchemaInfo,
    VolumeInfo,
    VolumeType,
)
from databricks.sdk.service.files import DirectoryEntry
from databricks.sdk.service.iam import ServicePrincipal
from databricks.sdk.service.sql import QueryStatementType

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.unity.hive_metastore_proxy import HiveMetastoreProxy
from datahub.ingestion.source.unity.proxy import UnityCatalogApiProxy
from datahub.ingestion.source.unity.proxy_types import Query
from datahub.testing import mce_helpers
from tests.test_helpers.platform_instance_helpers import (
    assert_platform_instance_honoured,
    load_proposals,
)

FROZEN_TIME = "2021-12-07 07:00:00"
SERVICE_PRINCIPAL_ID_1 = str(uuid.uuid4())
SERVICE_PRINCIPAL_ID_2 = str(uuid.uuid4())

pytestmark = pytest.mark.integration_batch_1


def register_mock_ml_model_data(workspace_client):
    """Register mock data for ML models with run details and signatures."""
    from io import BytesIO

    from databricks.sdk.service.catalog import (
        ModelVersionInfo,
        RegisteredModelInfo,
    )
    from databricks.sdk.service.ml import (
        Metric,
        Param,
        Run,
        RunData,
        RunInfo,
        RunInfoStatus,
        RunTag,
    )

    # Mock registered models
    workspace_client.registered_models.list.return_value = [
        RegisteredModelInfo.from_dict(
            {
                "name": "test_model",
                "full_name": "quickstart_catalog.quickstart_schema.test_model",
                "catalog_name": "quickstart_catalog",
                "schema_name": "quickstart_schema",
                "comment": "Test model with MLflow integration",
                "created_at": 1666185700000,
                "updated_at": 1666186000000,
                "created_by": "abc@acryl.io",
                "updated_by": "abc@acryl.io",
            }
        )
    ]

    # Mock model version with run_id
    model_version = ModelVersionInfo.from_dict(
        {
            "name": "test_model",
            "version": 1,
            "catalog_name": "quickstart_catalog",
            "schema_name": "quickstart_schema",
            "model_name": "test_model",
            "comment": "Version 1 with signature",
            "created_at": 1666185800000,
            "updated_at": 1666186000000,
            "created_by": "abc@acryl.io",
            "run_id": "test_run_abc123",
            "aliases": [
                {"alias_name": "prod"},
                {"alias_name": "champion"},
            ],
        }
    )

    workspace_client.model_versions.list.return_value = [model_version]
    workspace_client.model_versions.get.return_value = model_version

    # Mock MLflow run details
    mock_run_info = RunInfo(
        run_id="test_run_abc123",
        experiment_id="exp_456",
        status=RunInfoStatus.FINISHED,
        start_time=1666185800000,
        end_time=1666186000000,
        user_id="abc@acryl.io",
    )

    mock_run_data = RunData(
        metrics=[
            Metric(key="accuracy", value=0.95),
            Metric(key="f1_score", value=0.93),
            Metric(key="precision", value=0.94),
        ],
        params=[
            Param(key="learning_rate", value="0.001"),
            Param(key="batch_size", value="32"),
            Param(key="epochs", value="100"),
        ],
        tags=[
            RunTag(key="mlflow.user", value="abc@acryl.io"),
            RunTag(key="mlflow.source.type", value="NOTEBOOK"),
            RunTag(key="model_type", value="classifier"),
        ],
    )

    mock_run = Run(info=mock_run_info, data=mock_run_data)
    mock_response = mock.MagicMock()
    mock_response.run = mock_run

    # Mock MLmodel file content with signature
    mlmodel_yaml = """
artifact_path: model
flavors:
  python_function:
    env: conda.yaml
    loader_module: mlflow.sklearn
    model_path: model.pkl
    python_version: 3.10.10
  sklearn:
    pickled_model: model.pkl
    sklearn_version: 1.7.1
    serialization_format: cloudpickle
mlflow_version: 2.0.1
model_uuid: abc123
signature:
  inputs: '[{"name": "feature1", "type": "double"}, {"name": "feature2", "type": "double"}, {"name": "feature3", "type": "long"}]'
  outputs: '[{"name": "prediction", "type": "long"}]'
  params: '[{"name": "temperature", "type": "float", "default": 0.7}]'
"""

    mock_download_response = mock.MagicMock()
    mock_download_response.contents = BytesIO(mlmodel_yaml.encode("utf-8"))

    return mock_response, mock_download_response


def register_mock_api(request_mock):
    api_vs_response = {
        "https://dummy.cloud.databricks.com/": {
            "method": "GET",
            "status_code": 200,
            "json": {"value": []},
        },
    }

    for url in api_vs_response:
        request_mock.register_uri(
            api_vs_response[url]["method"],
            url,
            json=api_vs_response[url]["json"],
            status_code=api_vs_response[url]["status_code"],
        )


def register_mock_data(workspace_client, include_federation=False):
    workspace_client.catalogs.list.return_value = [
        CatalogInfo.from_dict(d)
        for d in [
            {
                "name": "quickstart_catalog",
                "owner": "account users",
                "comment": "",
                "metastore_id": "2c983545-d403-4f87-9063-5b7e3b6d3736",
                "created_at": 1666185610019,
                "created_by": "abc@acryl.io",
                "updated_at": 1666186064332,
                "updated_by": "abc@acryl.io",
                "catalog_type": "MANAGED_CATALOG",
            }
        ]
    ]

    if include_federation:
        # Lakehouse Federation: a foreign catalog mirroring an external Postgres db.
        existing_catalogs = list(workspace_client.catalogs.list.return_value)
        existing_catalogs.append(
            CatalogInfo.from_dict(
                {
                    "name": "federated_catalog",
                    "catalog_type": "FOREIGN_CATALOG",
                    "connection_name": "pg_conn",
                    "options": {"database": "my_db"},
                    "comment": "Foreign catalog over Postgres",
                    "owner": "account users",
                    "metastore_id": "123",
                }
            )
        )
        workspace_client.catalogs.list.return_value = existing_catalogs

        from databricks.sdk.service.catalog import ConnectionInfo, ConnectionType

        workspace_client.connections.list.return_value = [
            ConnectionInfo(name="pg_conn", connection_type=ConnectionType.POSTGRESQL)
        ]

    original_schemas = [
        SchemaInfo.from_dict(d)
        for d in [
            {
                "name": "quickstart_schema",
                "catalog_name": "quickstart_catalog",
                "owner": "account users",
                "comment": "A new Unity Catalog schema called quickstart_schema",
                "properties": {"owner": "root"},
                "metastore_id": "2c983545-d403-4f87-9063-5b7e3b6d3736",
                "full_name": "quickstart_catalog.quickstart_schema",
                "created_at": 1666185645311,
                "created_by": "abc@acryl.io",
                "updated_at": 1666186056973,
                "updated_by": "abc@acryl.io",
                "catalog_type": "MANAGED_CATALOG",
            },
        ]
    ]

    if include_federation:
        federated_schema = SchemaInfo.from_dict(
            {
                "name": "my_schema",
                "catalog_name": "federated_catalog",
                "owner": "account users",
                "comment": "Foreign schema mirroring Postgres my_schema",
                "properties": {},
                "metastore_id": "123",
                "full_name": "federated_catalog.my_schema",
                "created_at": 1666185645311,
                "created_by": "abc@acryl.io",
                "updated_at": 1666186056973,
                "updated_by": "abc@acryl.io",
                "catalog_type": "FOREIGN_CATALOG",
            }
        )

        def _schemas_list(*args, **kwargs):
            if kwargs.get("catalog_name") == "federated_catalog":
                return [federated_schema]
            return original_schemas

        workspace_client.schemas.list.side_effect = _schemas_list
    else:
        workspace_client.schemas.list.return_value = original_schemas

    # Set as function so TableInfo can be patched
    def _tables_list(*args, **kwargs):
        # Build TableInfo objects lazily (per-call) rather than once up front: the
        # caller patches `databricks.sdk.service.catalog.TableInfo` to
        # TableInfoWithGeneration only while this mock is being invoked, and
        # from_dict() must run under that patch to pick up the `generation` field.
        if include_federation and kwargs.get("catalog_name") == "federated_catalog":
            return [
                databricks.sdk.service.catalog.TableInfo.from_dict(
                    {
                        "name": "t",
                        "catalog_name": "federated_catalog",
                        "schema_name": "my_schema",
                        "table_type": "FOREIGN",
                        "columns": [
                            {
                                "name": "id",
                                "type_name": "INT",
                                "type_text": "int",
                                "nullable": True,
                                "position": 0,
                            }
                        ],
                    }
                )
            ]
        return _build_original_tables()

    def _build_original_tables():
        return [
            databricks.sdk.service.catalog.TableInfo.from_dict(
                {
                    "name": "quickstart_table",
                    "catalog_name": "quickstart_catalog",
                    "schema_name": "quickstart_schema",
                    "table_type": "MANAGED",
                    "data_source_format": "DELTA",
                    "columns": [
                        {
                            "name": "columnA",
                            "type_text": "int",
                            "type_json": '{"name":"columnA","type":"integer","nullable":true,"metadata":{}}',
                            "type_name": "INT",
                            "type_precision": 0,
                            "type_scale": 0,
                            "position": 0,
                            "nullable": True,
                        },
                        {
                            "name": "columnB",
                            "type_text": "string",
                            "type_json": '{"name":"columnB","type":"string","nullable":true,"metadata":{}}',
                            "type_name": "STRING",
                            "type_precision": 0,
                            "type_scale": 0,
                            "position": 1,
                            "nullable": True,
                        },
                    ],
                    "storage_location": "s3://db-02eec1f70bfe4115445be9fdb1aac6ac-s3-root-bucket/metastore/2c983545-d403-4f87-9063-5b7e3b6d3736/tables/cff27aa1-1c6a-4d78-b713-562c660c2896",
                    "owner": "account users",
                    "properties": {
                        "delta.lastCommitTimestamp": "1666185711000",
                        "delta.lastUpdateVersion": "1",
                        "delta.minReaderVersion": "1",
                        "delta.minWriterVersion": "2",
                        "spark.sql.statistics.numRows": "10",
                        "spark.sql.statistics.totalSize": "512",
                    },
                    "generation": 2,
                    "metastore_id": "2c983545-d403-4f87-9063-5b7e3b6d3736",
                    "full_name": "quickstart_catalog.quickstart_schema.quickstart_table",
                    "data_access_configuration_id": "00000000-0000-0000-0000-000000000000",
                    "created_at": 1666185698688,
                    "created_by": "abc@acryl.io",
                    "updated_at": 1666186049633,
                    "updated_by": "abc@acryl.io",
                    "table_id": "cff27aa1-1c6a-4d78-b713-562c660c2896",
                }
            ),
            databricks.sdk.service.catalog.TableInfo.from_dict(
                {
                    "name": "quickstart_table_external",
                    "catalog_name": "quickstart_catalog",
                    "schema_name": "quickstart_schema",
                    "table_type": "EXTERNAL",
                    "data_source_format": "DELTA",
                    "columns": [
                        {
                            "name": "columnA",
                            "type_text": "int",
                            "type_json": '{"name":"columnA","type":"integer","nullable":true,"metadata":{}}',
                            "type_name": "INT",
                            "type_precision": 0,
                            "type_scale": 0,
                            "position": 0,
                            "nullable": True,
                        },
                        {
                            "name": "columnB",
                            "type_text": "string",
                            "type_json": '{"name":"columnB","type":"string","nullable":true,"metadata":{}}',
                            "type_name": "STRING",
                            "type_precision": 0,
                            "type_scale": 0,
                            "position": 1,
                            "nullable": True,
                        },
                    ],
                    "storage_location": "s3://db-02eec1f70bfe4115445be9fdb1aac6ac-s3-root-bucket/metastore/2c983545-d403-4f87-9063-5b7e3b6d3736/tables/cff27aa1-1c6a-4d78-b713-562c660c2896",
                    "owner": "account users",
                    "properties": {
                        "delta.lastCommitTimestamp": "1666185711000",
                        "delta.lastUpdateVersion": "1",
                        "delta.minReaderVersion": "1",
                        "delta.minWriterVersion": "2",
                        "spark.sql.statistics.numRows": "10",
                        "spark.sql.statistics.totalSize": "512",
                    },
                    "generation": 2,
                    "metastore_id": "2c983545-d403-4f87-9063-5b7e3b6d3736",
                    "full_name": "quickstart_catalog.quickstart_schema.quickstart_table_external",
                    "data_access_configuration_id": "00000000-0000-0000-0000-000000000000",
                    "created_at": 1666185698688,
                    "created_by": "abc@acryl.io",
                    "updated_at": 1666186049633,
                    "updated_by": "abc@acryl.io",
                    "table_id": "cff27aa1-1c6a-4d78-b713-562c660c2896",
                }
            ),
        ]

    workspace_client.tables.list = _tables_list

    workspace_client.tables.get = lambda *args, **kwargs: (
        databricks.sdk.service.catalog.TableInfo.from_dict(
            {
                "name": "quickstart_table",
                "catalog_name": "quickstart_catalog",
                "schema_name": "quickstart_schema",
                "table_type": "MANAGED",
                "data_source_format": "DELTA",
                "columns": [
                    {
                        "name": "columnA",
                        "type_text": "int",
                        "type_json": '{"name":"columnA","type":"integer","nullable":true,"metadata":{}}',
                        "type_name": "INT",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 0,
                        "nullable": True,
                    },
                    {
                        "name": "columnB",
                        "type_text": "string",
                        "type_json": '{"name":"columnB","type":"string","nullable":true,"metadata":{}}',
                        "type_name": "STRING",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 1,
                        "nullable": True,
                    },
                ],
                "storage_location": "s3://db-02eec1f70bfe4115445be9fdb1aac6ac-s3-root-bucket/metastore/2c983545-d403-4f87-9063-5b7e3b6d3736/tables/cff27aa1-1c6a-4d78-b713-562c660c2896",
                "owner": "account users",
                "properties": {
                    "delta.lastCommitTimestamp": "1666185711000",
                    "delta.lastUpdateVersion": "1",
                    "delta.minReaderVersion": "1",
                    "delta.minWriterVersion": "2",
                    "spark.sql.statistics.numRows": "10",
                    "spark.sql.statistics.totalSize": "512",
                },
                "generation": 2,
                "metastore_id": "2c983545-d403-4f87-9063-5b7e3b6d3736",
                "full_name": "quickstart_catalog.quickstart_schema.quickstart_table",
                "data_access_configuration_id": "00000000-0000-0000-0000-000000000000",
                "created_at": 1666185698688,
                "created_by": "abc@acryl.io",
                "updated_at": 1666186049633,
                "updated_by": "abc@acryl.io",
                "table_id": "cff27aa1-1c6a-4d78-b713-562c660c2896",
            }
        )
    )

    workspace_client.service_principals.list.return_value = [
        ServicePrincipal.from_dict(d)
        for d in [
            {
                "displayName": "Service Principal 1",
                "active": True,
                "id": "4940620261358622",
                "applicationId": SERVICE_PRINCIPAL_ID_1,
            },
            {
                "displayName": "Service Principal 2",
                "active": True,
                "id": "8202844266343024",
                "applicationId": SERVICE_PRINCIPAL_ID_2,
            },
        ]
    ]


TableEntry = namedtuple("TableEntry", ["database", "tableName", "isTemporary"])
ViewEntry = namedtuple(
    "ViewEntry", ["namespace", "viewName", "isTemporary", "isMaterialized"]
)


def mock_hive_sql(query):
    if query == "DESCRIBE EXTENDED `bronze_kambi`.`bet` betStatusId":
        return [
            ("col_name", "betStatusId"),
            ("data_type", "bigint"),
            ("comment", None),
            ("min", None),
            ("max", None),
            ("num_nulls", 0),
            ("distinct_count", 1),
            ("avg_col_len", 8),
            ("max_col_len", 8),
            ("histogram", None),
        ]
    elif query == "DESCRIBE EXTENDED `bronze_kambi`.`bet` channelId":
        return [
            ("col_name", "channelId"),
            ("data_type", "bigint"),
            ("comment", None),
            ("min", None),
            ("max", None),
            ("num_nulls", 0),
            ("distinct_count", 1),
            ("avg_col_len", 8),
            ("max_col_len", 8),
            ("histogram", None),
        ]
    elif query == "DESCRIBE EXTENDED `bronze_kambi`.`bet` combination":
        return [
            ("col_name", "combination"),
            (
                "data_type",
                "struct<combinationRef:bigint,currentOdds:double,eachWay:boolean,liveBetting:boolean,odds:double,outcomes:array<struct<betOfferTypeId:bigint,criterionId:bigint,criterionName:string,currentOdds:double,eventGroupId:bigint,eventGroupPath:array<struct<id:bigint,name:string>>,eventId:bigint,eventName:string,eventStartDate:string,live:boolean,odds:double,outcomeIds:array<bigint>,outcomeLabel:string,sportId:string,status:string,voidReason:string>>,payout:double,rewardExtraPayout:double,stake:double>",
            ),
            ("comment", None),
            ("min", None),
            ("max", None),
            ("num_nulls", None),
            ("distinct_count", None),
            ("avg_col_len", None),
            ("max_col_len", None),
            ("histogram", None),
        ]
    elif query == "DESCRIBE EXTENDED `bronze_kambi`.`bet`":
        return [
            ("betStatusId", "bigint", None),
            ("channelId", "bigint", None),
            (
                "combination",
                "struct<combinationRef:bigint,currentOdds:double,eachWay:boolean,liveBetting:boolean,odds:double,outcomes:array<struct<betOfferTypeId:bigint,criterionId:bigint,criterionName:string,currentOdds:double,eventGroupId:bigint,eventGroupPath:array<struct<id:bigint,name:string>>,eventId:bigint,eventName:string,eventStartDate:string,live:boolean,odds:double,outcomeIds:array<bigint>,outcomeLabel:string,sportId:string,status:string,voidReason:string>>,payout:double,rewardExtraPayout:double,stake:double>",
                None,
            ),
            ("", "", ""),
            ("# Detailed Table Information", "", ""),
            ("Catalog", "hive_metastore", ""),
            ("Database", "bronze_kambi", ""),
            ("Table", "bet", ""),
            ("Created Time", "Wed Jun 22 05:14:56 UTC 2022", ""),
            ("Last Access", "UNKNOWN", ""),
            ("Created By", "Spark 3.2.1", ""),
            ("Statistics", "1024 bytes, 3 rows", ""),
            ("Type", "MANAGED", ""),
            ("Location", "dbfs:/user/hive/warehouse/bronze_kambi.db/bet", ""),
            ("Provider", "delta", ""),
            ("Owner", "root", ""),
            ("Is_managed_location", "true", ""),
            (
                "Table Properties",
                "[delta.autoOptimize.autoCompact=true,delta.autoOptimize.optimizeWrite=true,delta.minReaderVersion=1,delta.minWriterVersion=2]",
                "",
            ),
        ]
    elif query == "DESCRIBE EXTENDED `bronze_kambi`.`external_metastore`":
        return [
            ("betStatusId", "bigint", None),
            ("channelId", "bigint", None),
            (
                "combination",
                "struct<combinationRef:bigint,currentOdds:double,eachWay:boolean,liveBetting:boolean,odds:double,outcomes:array<struct<betOfferTypeId:bigint,criterionId:bigint,criterionName:string,currentOdds:double,eventGroupId:bigint,eventGroupPath:array<struct<id:bigint,name:string>>,eventId:bigint,eventName:string,eventStartDate:string,live:boolean,odds:double,outcomeIds:array<bigint>,outcomeLabel:string,sportId:string,status:string,voidReason:string>>,payout:double,rewardExtraPayout:double,stake:double>",
                None,
            ),
            ("", "", ""),
            ("# Detailed Table Information", "", ""),
            ("Catalog", "hive_metastore", ""),
            ("Database", "bronze_kambi", ""),
            ("Table", "external_metastore", ""),
            ("Created Time", "Wed Jun 22 05:14:56 UTC 2022", ""),
            ("Last Access", "UNKNOWN", ""),
            ("Created By", "Spark 3.2.1", ""),
            ("Statistics", "1024 bytes, 3 rows", ""),
            ("Type", "EXTERNAL", ""),
            ("Location", "s3://external_metastore/", ""),
            ("Provider", "delta", ""),
            ("Owner", "root", ""),
            ("Is_managed_location", "true", ""),
            (
                "Table Properties",
                "[delta.autoOptimize.autoCompact=true,delta.autoOptimize.optimizeWrite=true,delta.minReaderVersion=1,delta.minWriterVersion=2]",
                "",
            ),
        ]
    elif query == "DESCRIBE EXTENDED `bronze_kambi`.`view1`":
        return [
            ("betStatusId", "bigint", None),
            ("channelId", "bigint", None),
            (
                "combination",
                "struct<combinationRef:bigint,currentOdds:double,eachWay:boolean,liveBetting:boolean,odds:double,outcomes:array<struct<betOfferTypeId:bigint,criterionId:bigint,criterionName:string,currentOdds:double,eventGroupId:bigint,eventGroupPath:array<struct<id:bigint,name:string>>,eventId:bigint,eventName:string,eventStartDate:string,live:boolean,odds:double,outcomeIds:array<bigint>,outcomeLabel:string,sportId:string,status:string,voidReason:string>>,payout:double,rewardExtraPayout:double,stake:double>",
                None,
            ),
            ("", "", ""),
            ("# Detailed Table Information", "", ""),
            ("Catalog", "hive_metastore", ""),
            ("Database", "bronze_kambi", ""),
            ("Table", "view1", ""),
            ("Created Time", "Wed Jun 22 05:14:56 UTC 2022", ""),
            ("Last Access", "UNKNOWN", ""),
            ("Created By", "Spark 3.2.1", ""),
            ("Type", "VIEW", ""),
            ("Owner", "root", ""),
        ]
    elif query == "DESCRIBE EXTENDED `bronze_kambi`.`delta_error_table`":
        raise Exception(
            "[DELTA_PATH_DOES_NOT_EXIST] doesn't exist, or is not a Delta table."
        )
    elif query == "SHOW CREATE TABLE `bronze_kambi`.`view1`":
        return [
            (
                "CREATE VIEW `hive_metastore`.`bronze_kambi`.`view1` AS SELECT * FROM `hive_metastore`.`bronze_kambi`.`bet`",
            )
        ]
    elif query == "SHOW TABLES FROM `bronze_kambi`":
        return [
            TableEntry("bronze_kambi", "bet", False),
            TableEntry("bronze_kambi", "external_metastore", False),
            TableEntry("bronze_kambi", "delta_error_table", False),
            TableEntry("bronze_kambi", "view1", False),
        ]
    elif query == "SHOW VIEWS FROM `bronze_kambi`":
        return [ViewEntry("bronze_kambi", "view1", False, False)]

    return []


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
@pytest.mark.parametrize(
    "platform_instance, mce_golden_file",
    [
        pytest.param(None, "unity_catalog_mces_golden.json", id="default"),
        pytest.param(
            "my_instance",
            "unity_catalog_platform_instance_mces_golden.json",
            id="platform_instance",
        ),
    ],
)
def test_ingestion(
    pytestconfig, tmp_path, requests_mock, platform_instance, mce_golden_file
):
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"

    register_mock_api(request_mock=requests_mock)

    output_file_name = "unity_catalog_mcps.json"

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)

        inspector = mock.MagicMock()
        inspector.get_schema_names.return_value = ["bronze_kambi"]
        get_inspector.return_value = inspector

        execute_sql.side_effect = mock_hive_sql

        config_dict: dict = {
            "run_id": "unity-catalog-test",
            "pipeline_name": "unity-catalog-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "platform_instance": platform_instance,
                    "include_ownership": True,
                    "include_hive_metastore": True,
                    "include_usage_statistics": False,
                    "warehouse_id": "test",
                    "emit_siblings": True,
                    "delta_lake_options": {
                        "platform_instance_name": None,
                        "env": "PROD",
                    },
                    "profiling": {
                        "enabled": True,
                        "method": "analyze",
                        "call_analyze": False,
                    },
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": f"/{tmp_path}/{output_file_name}",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"/{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/{mce_golden_file}",
        )
        if platform_instance:
            assert_platform_instance_honoured(
                load_proposals(f"/{tmp_path}/{output_file_name}"),
                platform="databricks",
                instance=platform_instance,
                entity_types={"container", "dataset"},
            )


class _ResultsRow:
    """Mimics a databricks.sql Row: the extractor only calls asDict()."""

    def __init__(self, values: Dict[str, object]) -> None:
        self._values = values

    def asDict(self) -> Dict[str, object]:
        return self._values


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
@pytest.mark.parametrize("platform_instance", [None, "my_instance"])
def test_data_quality_ingestion(
    pytestconfig, tmp_path, requests_mock, platform_instance
):
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"
    register_mock_api(request_mock=requests_mock)

    output_file_name = "unity_catalog_data_quality_mcps.json"

    # One anomaly-detection scan of quickstart_table. event_time must fall inside the
    # extractor's query window [FROZEN_TIME - max_window_days, FROZEN_TIME] and the
    # table_id must match the ingested table. These are Databricks' own verdicts:
    # freshness Healthy -> SUCCESS, daily row count Unhealthy -> FAILURE, total row
    # count Healthy -> SUCCESS. The flat keys mirror the aliases in the extractor's
    # SELECT against system.data_quality_monitoring.table_results.
    event_time = datetime(2021, 12, 6, 8, tzinfo=timezone.utc)
    results_rows = [
        _ResultsRow(
            {
                "table_id": "cff27aa1-1c6a-4d78-b713-562c660c2896",
                "event_time": event_time,
                "commit_freshness_status": "Healthy",
                "commit_freshness_error_code": None,
                "commit_freshness_last_value": datetime(
                    2021, 12, 6, 7, 30, tzinfo=timezone.utc
                ),
                "commit_freshness_predicted_value": datetime(
                    2021, 12, 6, 7, 45, tzinfo=timezone.utc
                ),
                "daily_row_count_status": "Unhealthy",
                "daily_row_count_error_code": None,
                "daily_row_count_last_value": 500,
                "daily_row_count_min_predicted_value": 10,
                "daily_row_count_max_predicted_value": 1000,
                "total_row_count_status": "Healthy",
                "total_row_count_error_code": None,
                "total_row_count_last_value": 12000,
                "total_row_count_min_predicted_value": 11000,
                "total_row_count_max_predicted_value": 13000,
            }
        ),
    ]

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(
            UnityCatalogApiProxy,
            "stream_sql_query_or_raise",
            return_value=iter(results_rows),
        ) as mock_query,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)

        config_dict: dict = {
            "run_id": "unity-catalog-dq-test",
            "pipeline_name": "unity-catalog-dq-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "warehouse_id": "test",
                    "include_hive_metastore": False,
                    "include_ownership": False,
                    "include_table_lineage": False,
                    "include_column_lineage": False,
                    "include_usage_statistics": False,
                    "include_ml_models": False,
                    "include_notebooks": False,
                    "profiling": {"enabled": False},
                    "catalog_pattern": {"allow": ["quickstart_catalog"]},
                    "table_pattern": {
                        "allow": [
                            r"quickstart_catalog\.quickstart_schema\.quickstart_table$"
                        ]
                    },
                    "data_quality": {"enabled": True, "max_window_days": 1},
                    "platform_instance": platform_instance,
                },
            },
            "sink": {
                "type": "file",
                "config": {"filename": f"{tmp_path}/{output_file_name}"},
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

    # The window ends at the run's end_time (FROZEN_TIME) and spans max_window_days,
    # and table ids are matched in Python rather than in the SQL.
    query, params = mock_query.call_args.args
    assert "system.data_quality_monitoring.table_results" in query
    assert "event_time >= ? AND event_time <= ?" in query
    assert "cff27aa1-1c6a-4d78-b713-562c660c2896" not in query
    frozen = datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc)
    assert list(params) == [frozen - timedelta(days=1), frozen]

    if platform_instance is None:
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/unity_catalog_data_quality_mces_golden.json",
        )
    else:
        assert_platform_instance_honoured(
            load_proposals(f"{tmp_path}/{output_file_name}"),
            platform="databricks",
            instance=platform_instance,
            entity_types={"container", "dataset", "assertion"},
            without_browse_path={"assertion"},
        )


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
@pytest.mark.parametrize("platform_instance", [None, "my_instance"])
def test_pipeline_expectations_ingestion(
    pytestconfig, tmp_path, requests_mock, platform_instance
):
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"
    output_file_name = "unity_catalog_pipeline_expectations_mcps.json"

    _run_expectations_pipeline(
        tmp_path / output_file_name,
        requests_mock,
        _EXPECTATION_EVENTS,
        platform_instance=platform_instance,
    )

    if platform_instance is None:
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/unity_catalog_pipeline_expectations_mces_golden.json",
        )
    else:
        assert_platform_instance_honoured(
            load_proposals(tmp_path / output_file_name),
            platform="databricks",
            instance=platform_instance,
            entity_types={"container", "dataset", "assertion"},
            without_browse_path={"assertion"},
        )


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_pipeline_expectation_assertions_survive_a_run_without_updates(
    tmp_path: Path, requests_mock: Any
) -> None:
    # Which assertions a run sees depends on which updates finished in the window, so
    # a run with no updates must not soft-delete the earlier run's assertions.
    stateful = _stateful(tmp_path)
    first = _run_expectations_pipeline(
        tmp_path / "first.json", requests_mock, _EXPECTATION_EVENTS, **stateful
    )
    assertion_urns = {
        m["entityUrn"] for m in first if m["entityUrn"].startswith("urn:li:assertion:")
    }
    assert len(assertion_urns) == 2

    second = _run_expectations_pipeline(
        tmp_path / "second.json", requests_mock, [], **stateful
    )
    assert not assertion_urns & _soft_deleted(second)


_EXPECTATION_DATASET = "quickstart_catalog.quickstart_schema.quickstart_table"
# One update, newest event first as the REST API returns them: its terminal event, one
# micro-batch with a passing expectation (0 failed) and a failing one (2 failed), and
# its start. All inside the default one-day window before FROZEN_TIME. Lakeflow
# reports the dataset fully-qualified on Unity Catalog pipelines, so the extractor
# must parse it rather than re-prefix the target.
_EXPECTATION_EVENTS: List[Dict[str, Any]] = [
    {
        "event_type": "update_progress",
        "timestamp": "2021-12-06T12:05:00.000Z",
        "origin": {"update_id": "update-1"},
        "details": {"update_progress": {"state": "COMPLETED"}},
    },
    {
        "event_type": "flow_progress",
        "timestamp": "2021-12-06T12:00:00.000Z",
        "origin": {"update_id": "update-1"},
        "details": {
            "flow_progress": {
                "data_quality": {
                    "expectations": [
                        {
                            "name": "valid_id",
                            "dataset": _EXPECTATION_DATASET,
                            "passed_records": 10,
                            "failed_records": 0,
                            "action": "ALLOW",
                        },
                        {
                            "name": "non_null_amount",
                            "dataset": _EXPECTATION_DATASET,
                            "passed_records": 8,
                            "failed_records": 2,
                            "action": "FAIL",
                        },
                    ]
                }
            }
        },
    },
    {
        "event_type": "create_update",
        "timestamp": "2021-12-06T11:55:00.000Z",
        "origin": {"update_id": "update-1"},
    },
]


def _run_expectations_pipeline(
    output_path: Path,
    requests_mock: Any,
    events: List[Dict[str, Any]],
    **config: Any,
) -> List[Dict[str, Any]]:
    register_mock_api(request_mock=requests_mock)
    with patch(
        "datahub.ingestion.source.unity.connection.WorkspaceClient"
    ) as mock_client:
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)
        workspace_client.pipelines.list_pipelines.return_value = [
            SimpleNamespace(pipeline_id="pipeline-1", name="quickstart_pipeline")
        ]
        workspace_client.pipelines.get.return_value = SimpleNamespace(
            spec=SimpleNamespace(
                catalog="quickstart_catalog", schema="quickstart_schema", target=None
            )
        )
        workspace_client.api_client.do.return_value = {"events": events}

        pipeline = Pipeline.create(
            {
                "run_id": "unity-catalog-expectations-test",
                "pipeline_name": "unity-catalog-expectations-test-pipeline",
                "source": {
                    "type": "unity-catalog",
                    "config": {
                        "workspace_url": "https://dummy.cloud.databricks.com",
                        "token": "fake",
                        "include_hive_metastore": False,
                        "include_ownership": False,
                        "include_table_lineage": False,
                        "include_column_lineage": False,
                        "include_usage_statistics": False,
                        "include_ml_models": False,
                        "include_notebooks": False,
                        "profiling": {"enabled": False},
                        "catalog_pattern": {"allow": ["quickstart_catalog"]},
                        "table_pattern": {
                            "allow": [
                                r"quickstart_catalog\.quickstart_schema\.quickstart_table$"
                            ]
                        },
                        "pipeline_expectations": {"enabled": True},
                        **config,
                    },
                },
                "sink": {"type": "file", "config": {"filename": str(output_path)}},
            }
        )
        pipeline.run()
        pipeline.raise_from_status()
    return json.loads(output_path.read_text())


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_federation_ingestion(pytestconfig, tmp_path, requests_mock):
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"
    register_mock_api(request_mock=requests_mock)
    output_file_name = "unity_catalog_federation_mcps.json"
    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
    ):
        workspace_client = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client, include_federation=True)
        inspector = mock.MagicMock()
        inspector.get_schema_names.return_value = []
        get_inspector.return_value = inspector
        execute_sql.side_effect = mock_hive_sql

        config_dict = {
            "run_id": "unity-federation-test",
            "pipeline_name": "unity-federation-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_hive_metastore": False,
                    "include_usage_statistics": False,
                    "warehouse_id": "test",
                    "include_federation_lineage": True,
                    "federation_connection_details": {
                        "pg_conn": {"platform_instance": "prod-pg", "env": "PROD"}
                    },
                },
            },
            "sink": {
                "type": "file",
                "config": {"filename": f"/{tmp_path}/{output_file_name}"},
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"/{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/unity_catalog_federation_mces_golden.json",
        )


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
@pytest.mark.parametrize("platform_instance", [None, "my_instance"])
def test_ml_model_with_signature_and_run_details(
    pytestconfig, tmp_path, requests_mock, platform_instance
):
    """Test that ML model ingestion correctly captures signature and run details from MLflow."""
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"

    register_mock_api(request_mock=requests_mock)

    output_file_name = "unity_catalog_ml_model_mcps.json"

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)

        # Register ML model mock data
        mock_run_response, mock_download_response = register_mock_ml_model_data(
            workspace_client
        )

        # Mock the MLflow APIs
        with (
            patch(
                "datahub.ingestion.source.unity.proxy.ExperimentsAPI"
            ) as mock_experiments_api,
            patch("datahub.ingestion.source.unity.proxy.FilesAPI") as mock_files_api,
        ):
            # Setup ExperimentsAPI mock
            experiments_instance = mock.MagicMock()
            experiments_instance.get_run.return_value = mock_run_response
            mock_experiments_api.return_value = experiments_instance

            # Setup FilesAPI mock
            files_instance = mock.MagicMock()
            files_instance.download.return_value = mock_download_response
            mock_files_api.return_value = files_instance

            inspector = mock.MagicMock()
            inspector.get_schema_names.return_value = ["bronze_kambi"]
            get_inspector.return_value = inspector

            execute_sql.side_effect = mock_hive_sql

            config_dict: dict = {
                "run_id": "unity-catalog-ml-model-test",
                "pipeline_name": "unity-catalog-ml-model-test-pipeline",
                "source": {
                    "type": "unity-catalog",
                    "config": {
                        "workspace_url": "https://dummy.cloud.databricks.com",
                        "token": "fake",
                        "include_ownership": True,
                        "include_hive_metastore": True,
                        "include_usage_statistics": False,
                        "warehouse_id": "test",
                        "include_ml_model_aliases": True,
                        "platform_instance": platform_instance,
                    },
                },
                "sink": {
                    "type": "file",
                    "config": {
                        "filename": f"/{tmp_path}/{output_file_name}",
                    },
                },
            }
            pipeline = Pipeline.create(config_dict)
            pipeline.run()
            pipeline.raise_from_status()

            if platform_instance is None:
                mce_helpers.check_golden_file(
                    pytestconfig,
                    output_path=f"/{tmp_path}/{output_file_name}",
                    golden_path=f"{test_resources_dir}/unity_catalog_ml_model_mces_golden.json",
                )
            else:
                assert_platform_instance_honoured(
                    load_proposals(f"/{tmp_path}/{output_file_name}"),
                    platform="databricks",
                    instance=platform_instance,
                    entity_types={"container", "dataset", "mlModelGroup", "mlModel"},
                    # Deliberately left out of ML URNs; see gen_ml_model_urn.
                    urn_without_instance={"mlModelGroup", "mlModel"},
                )


def register_metric_view_mock_data(
    workspace_client: mock.MagicMock, view_definition: Optional[str] = None
) -> None:
    """Distinct metastore/catalog so this mock can be used without colliding with register_mock_data."""
    metric_view_metastore_id = "11111111-1111-1111-1111-111111111111"

    catalog_dict = {
        "name": "metric_catalog",
        "owner": "abc@acryl.io",
        "comment": "",
        "metastore_id": metric_view_metastore_id,
        "catalog_type": "MANAGED_CATALOG",
        "created_at": 1700000000000,
        "created_by": "abc@acryl.io",
        "updated_at": 1700000010000,
        "updated_by": "abc@acryl.io",
    }
    workspace_client.catalogs.list.return_value = [CatalogInfo.from_dict(catalog_dict)]
    workspace_client.catalogs.get.return_value = CatalogInfo.from_dict(catalog_dict)

    workspace_client.schemas.list.return_value = [
        SchemaInfo.from_dict(
            {
                "name": "analytics",
                "catalog_name": "metric_catalog",
                "owner": "abc@acryl.io",
                "comment": "",
                "metastore_id": metric_view_metastore_id,
                "full_name": "metric_catalog.analytics",
                "created_at": 1700000000000,
                "created_by": "abc@acryl.io",
                "updated_at": 1700000010000,
                "updated_by": "abc@acryl.io",
                "catalog_type": "MANAGED_CATALOG",
            }
        )
    ]

    metric_view_yaml = (
        "version: 1.1\n"
        "source: metric_catalog.analytics.orders\n"
        "filter: \"o_orderstatus = 'F'\"\n"
        "joins:\n"
        "  - name: customer\n"
        "    source: metric_catalog.analytics.customer\n"
        "    on: o_custkey = c_custkey\n"
        "materialization:\n"
        "  schedule: every 6 hours\n"
        "  mode: relaxed\n"
        "dimensions:\n"
        "  - name: order_date\n"
        "    expr: o_orderdate\n"
        "    comment: Calendar date the order was placed.\n"
        "    display_name: Order Date\n"
        "    synonyms: [date, day]\n"
        "measures:\n"
        "  - name: total_revenue\n"
        "    expr: SUM(o_totalprice)\n"
        "    comment: Sum of order totals in USD.\n"
        "    synonyms: [revenue, sales]\n"
        "    format:\n"
        "      type: currency\n"
        "      currency_code: USD\n"
        "  - name: order_count\n"
        "    expr: COUNT(1)\n"
        "    comment: Number of orders placed.\n"
        "  - name: aov\n"
        "    expr: MEASURE(total_revenue) / MEASURE(order_count)\n"
        "    comment: Average order value.\n"
        "    format:\n"
        "      type: currency\n"
        "      currency_code: USD\n"
        "  - name: last_order_date\n"
        "    expr: MAX(o_orderdate)\n"
        "    comment: Most recent order date.\n"
        "  - name: rolling_7d\n"
        "    expr: COUNT(DISTINCT o_orderkey)\n"
        "    comment: Rolling 7-day distinct order count.\n"
        "    window:\n"
        "      - order: order_date\n"
        "        range: trailing 7 day\n"
        "        semiadditive: last\n"
    )

    orders_dict = {
        "name": "orders",
        "catalog_name": "metric_catalog",
        "schema_name": "analytics",
        "table_type": "MANAGED",
        "data_source_format": "DELTA",
        "columns": [
            {
                "name": "o_orderdate",
                "type_text": "date",
                "type_json": (
                    '{"name":"o_orderdate","type":"date","nullable":true,"metadata":{}}'
                ),
                "type_name": "DATE",
                "type_precision": 0,
                "type_scale": 0,
                "position": 0,
                "nullable": True,
            },
            {
                "name": "o_totalprice",
                "type_text": "double",
                "type_json": (
                    '{"name":"o_totalprice","type":"double","nullable":true,'
                    '"metadata":{}}'
                ),
                "type_name": "DOUBLE",
                "type_precision": 0,
                "type_scale": 0,
                "position": 1,
                "nullable": True,
            },
        ],
        "owner": "abc@acryl.io",
        "metastore_id": metric_view_metastore_id,
        "full_name": "metric_catalog.analytics.orders",
        "created_at": 1700000000000,
        "created_by": "abc@acryl.io",
        "updated_at": 1700000010000,
        "updated_by": "abc@acryl.io",
        "table_id": "orders-id",
    }
    revenue_metrics_dict = {
        "name": "revenue_metrics",
        "catalog_name": "metric_catalog",
        "schema_name": "analytics",
        "table_type": "METRIC_VIEW",
        "data_source_format": "DELTA",
        "columns": [
            {
                "name": "order_date",
                "type_text": "date",
                "type_json": (
                    '{"name":"order_date","type":"date","nullable":true,"metadata":{}}'
                ),
                "type_name": "DATE",
                "type_precision": 0,
                "type_scale": 0,
                "position": 0,
                "nullable": True,
            },
            {
                "name": "total_revenue",
                "type_text": "double",
                "type_json": (
                    '{"name":"total_revenue","type":"double","nullable":true,'
                    '"metadata":{}}'
                ),
                "type_name": "DOUBLE",
                "type_precision": 0,
                "type_scale": 0,
                "position": 1,
                "nullable": True,
            },
            {
                "name": "order_count",
                "type_text": "long",
                "type_json": (
                    '{"name":"order_count","type":"long","nullable":true,"metadata":{}}'
                ),
                "type_name": "LONG",
                "type_precision": 0,
                "type_scale": 0,
                "position": 2,
                "nullable": True,
            },
            {
                "name": "aov",
                "type_text": "double",
                "type_json": (
                    '{"name":"aov","type":"double","nullable":true,"metadata":{}}'
                ),
                "type_name": "DOUBLE",
                "type_precision": 0,
                "type_scale": 0,
                "position": 3,
                "nullable": True,
            },
            {
                "name": "rolling_7d",
                "type_text": "long",
                "type_json": (
                    '{"name":"rolling_7d","type":"long","nullable":true,"metadata":{}}'
                ),
                "type_name": "LONG",
                "type_precision": 0,
                "type_scale": 0,
                "position": 4,
                "nullable": True,
            },
        ],
        "owner": "abc@acryl.io",
        "metastore_id": metric_view_metastore_id,
        "full_name": "metric_catalog.analytics.revenue_metrics",
        "view_definition": view_definition or metric_view_yaml,
        "properties": {
            "metric_view.from.name": "metric_catalog.analytics.orders",
            "metric_view.from.type": "ASSET",
            "metric_view.materialization.enabled": "true",
            "view.sqlConfig.spark.sql.session.timeZone": "Etc/UTC",
            "view.sqlConfig.spark.sql.ansi.enabled": "true",
        },
        "created_at": 1700000000000,
        "created_by": "abc@acryl.io",
        "updated_at": 1700000010000,
        "updated_by": "abc@acryl.io",
        "table_id": "metric-view-id",
        "comment": "Aggregated revenue metric view.",
    }

    workspace_client.tables.list = lambda *args, **kwargs: [
        databricks.sdk.service.catalog.TableInfo.from_dict(orders_dict),
        databricks.sdk.service.catalog.TableInfo.from_dict(revenue_metrics_dict),
    ]
    workspace_client.tables.get = lambda *args, **kwargs: (
        databricks.sdk.service.catalog.TableInfo.from_dict(revenue_metrics_dict)
    )

    workspace_client.service_principals.list.return_value = []
    workspace_client.groups.list.return_value = []
    workspace_client.workspace.list.return_value = []
    workspace_client.registered_models.list.return_value = []
    workspace_client.model_versions.list.return_value = []


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_metric_view_ingestion(pytestconfig, tmp_path, requests_mock):
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"
    register_mock_api(request_mock=requests_mock)
    output_file_name = "unity_catalog_metric_view_mcps.json"

    with patch(
        "datahub.ingestion.source.unity.connection.WorkspaceClient"
    ) as mock_client:
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_metric_view_mock_data(workspace_client)

        config_dict: dict = {
            "run_id": "unity-catalog-metric-view-test",
            "pipeline_name": "unity-catalog-metric-view-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_metric_views": True,
                    "include_hive_metastore": False,
                    "include_ownership": False,
                    "include_notebooks": False,
                    "include_usage_statistics": False,
                    "include_tags": False,
                    "include_table_lineage": False,
                    "include_column_lineage": True,
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": f"/{tmp_path}/{output_file_name}",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"/{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/metric_view_mces_golden.json",
        )


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_metric_view_ingestion_flag_off(pytestconfig, tmp_path, requests_mock):
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"
    register_mock_api(request_mock=requests_mock)
    output_file_name = "unity_catalog_metric_view_flag_off_mcps.json"

    with patch(
        "datahub.ingestion.source.unity.connection.WorkspaceClient"
    ) as mock_client:
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_metric_view_mock_data(workspace_client)

        config_dict: dict = {
            "run_id": "unity-catalog-metric-view-flag-off-test",
            "pipeline_name": "unity-catalog-metric-view-flag-off-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_metric_views": False,
                    "include_hive_metastore": False,
                    "include_ownership": False,
                    "include_notebooks": False,
                    "include_usage_statistics": False,
                    "include_tags": False,
                    "include_table_lineage": False,
                    "include_column_lineage": True,
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": f"/{tmp_path}/{output_file_name}",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"/{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/metric_view_flag_off_mces_golden.json",
        )


def register_mock_data_with_constraints(workspace_client):
    """Extend the standard mock data so that:
    - tables.list() returns a column with partition_index (for isPartitioningKey)
    - tables.get() returns PK + FK constraints (unavailable via list())
    """

    register_mock_data(workspace_client)

    # Override tables.list so columnA carries partition_index
    workspace_client.tables.list = lambda *args, **kwargs: [
        databricks.sdk.service.catalog.TableInfo.from_dict(
            {
                "name": "quickstart_table",
                "catalog_name": "quickstart_catalog",
                "schema_name": "quickstart_schema",
                "table_type": "MANAGED",
                "data_source_format": "DELTA",
                "columns": [
                    {
                        "name": "columnA",
                        "type_text": "int",
                        "type_json": '{"name":"columnA","type":"integer","nullable":true,"metadata":{}}',
                        "type_name": "INT",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 0,
                        "nullable": True,
                        "partition_index": 0,
                    },
                    {
                        "name": "columnB",
                        "type_text": "string",
                        "type_json": '{"name":"columnB","type":"string","nullable":true,"metadata":{}}',
                        "type_name": "STRING",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 1,
                        "nullable": True,
                    },
                ],
                "storage_location": "s3://db-02eec1f70bfe4115445be9fdb1aac6ac-s3-root-bucket/tables/cff27aa1",
                "owner": "account users",
                "properties": {},
                "generation": 2,
                "metastore_id": "2c983545-d403-4f87-9063-5b7e3b6d3736",
                "full_name": "quickstart_catalog.quickstart_schema.quickstart_table",
                "created_at": 1666185698688,
                "created_by": "abc@acryl.io",
                "updated_at": 1666186049633,
                "updated_by": "abc@acryl.io",
                "table_id": "cff27aa1-1c6a-4d78-b713-562c660c2896",
            }
        ),
    ]

    # Override tables.get to return PK + FK table_constraints
    workspace_client.tables.get = lambda *args, **kwargs: (
        databricks.sdk.service.catalog.TableInfo.from_dict(
            {
                "name": "quickstart_table",
                "catalog_name": "quickstart_catalog",
                "schema_name": "quickstart_schema",
                "table_type": "MANAGED",
                "data_source_format": "DELTA",
                "columns": [
                    {
                        "name": "columnA",
                        "type_text": "int",
                        "type_json": '{"name":"columnA","type":"integer","nullable":true,"metadata":{}}',
                        "type_name": "INT",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 0,
                        "nullable": True,
                        "partition_index": 0,
                    },
                    {
                        "name": "columnB",
                        "type_text": "string",
                        "type_json": '{"name":"columnB","type":"string","nullable":true,"metadata":{}}',
                        "type_name": "STRING",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 1,
                        "nullable": True,
                    },
                ],
                "storage_location": "s3://db-02eec1f70bfe4115445be9fdb1aac6ac-s3-root-bucket/...",
                "owner": "account users",
                "properties": {},
                "generation": 2,
                "metastore_id": "2c983545-d403-4f87-9063-5b7e3b6d3736",
                "full_name": "quickstart_catalog.quickstart_schema.quickstart_table",
                "created_at": 1666185698688,
                "created_by": "abc@acryl.io",
                "updated_at": 1666186049633,
                "updated_by": "abc@acryl.io",
                "table_id": "cff27aa1-1c6a-4d78-b713-562c660c2896",
                "table_constraints": [
                    {
                        "primary_key_constraint": {
                            "name": "quickstart_table_pk",
                            "child_columns": ["columnA"],
                        }
                    },
                    {
                        "foreign_key_constraint": {
                            "name": "quickstart_table_fk",
                            "child_columns": ["columnB"],
                            "parent_table": "quickstart_catalog.quickstart_schema.quickstart_table_ref",
                            "parent_columns": ["columnA"],
                        }
                    },
                ],
            }
        )
    )


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_ingestion_with_constraints(pytestconfig, tmp_path, requests_mock):
    """Test that PK, FK, and partition key constraints are correctly ingested."""
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"

    register_mock_api(request_mock=requests_mock)

    output_file_name = "unity_catalog_constraints_mcps.json"

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data_with_constraints(workspace_client)

        inspector = mock.MagicMock()
        inspector.get_schema_names.return_value = []
        get_inspector.return_value = inspector
        execute_sql.side_effect = mock_hive_sql

        config_dict: dict = {
            "run_id": "unity-catalog-constraints-test",
            "pipeline_name": "unity-catalog-constraints-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_ownership": False,
                    "include_hive_metastore": False,
                    "include_table_lineage": False,
                    "include_column_lineage": False,
                    "include_usage_statistics": False,
                    "include_table_constraints": True,
                    "include_partition_keys": True,
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": f"/{tmp_path}/{output_file_name}",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        mce_golden_file = "unity_catalog_constraints_mces_golden.json"

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"/{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/{mce_golden_file}",
        )


def test_constraints_disabled_does_not_call_tables_get(requests_mock):
    """When include_table_constraints=False, get_table_constraints() must not be called."""
    from datahub.ingestion.source.unity.proxy import UnityCatalogApiProxy

    register_mock_api(request_mock=requests_mock)

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
        patch.object(
            UnityCatalogApiProxy, "get_table_constraints"
        ) as mock_get_constraints,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)

        inspector = mock.MagicMock()
        inspector.get_schema_names.return_value = []
        get_inspector.return_value = inspector
        execute_sql.side_effect = mock_hive_sql

        config_dict: dict = {
            "run_id": "unity-catalog-no-constraints-test",
            "pipeline_name": "unity-catalog-no-constraints-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_ownership": False,
                    "include_hive_metastore": False,
                    "include_table_lineage": False,
                    "include_column_lineage": False,
                    "include_usage_statistics": False,
                    "include_table_constraints": False,
                    "include_partition_keys": False,
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": "/dev/null",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        mock_get_constraints.assert_not_called()


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_partition_keys_without_constraints(pytestconfig, tmp_path, requests_mock):
    """When include_partition_keys=True but include_table_constraints=False,
    isPartitioningKey is set while isPartOfKey stays None."""

    register_mock_api(request_mock=requests_mock)

    output_file_name = "unity_catalog_partition_only_mcps.json"

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data_with_constraints(workspace_client)

        inspector = mock.MagicMock()
        inspector.get_schema_names.return_value = []
        get_inspector.return_value = inspector
        execute_sql.side_effect = mock_hive_sql

        config_dict: dict = {
            "run_id": "unity-catalog-partition-only-test",
            "pipeline_name": "unity-catalog-partition-only-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_ownership": False,
                    "include_hive_metastore": False,
                    "include_table_lineage": False,
                    "include_column_lineage": False,
                    "include_usage_statistics": False,
                    "include_table_constraints": False,
                    "include_partition_keys": True,
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": f"/{tmp_path}/{output_file_name}",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        # Verify isPartitioningKey is set but isPartOfKey is False (schema default)
        # Note: isPartOfKey is a non-nullable boolean in the Avro schema and always
        # defaults to False — it cannot be None in serialized output.
        import json

        output_path = f"/{tmp_path}/{output_file_name}"
        with open(output_path) as f:
            mcps = json.load(f)
        schema_aspects = [
            mcp
            for mcp in mcps
            if mcp.get("aspect", {}).get("json", {}).get("fields") is not None
        ]
        assert len(schema_aspects) > 0
        for schema in schema_aspects:
            fields = schema["aspect"]["json"]["fields"]
            for field in fields:
                # isPartOfKey defaults to False (non-nullable boolean in Avro schema)
                assert field.get("isPartOfKey") is False, (
                    f"Expected isPartOfKey=False for field {field['fieldPath']} "
                    f"when include_table_constraints=False"
                )
            # columnA has partition_index=0, so it should have isPartitioningKey=True
            partition_fields = [f for f in fields if f.get("isPartitioningKey") is True]
            assert len(partition_fields) > 0, (
                "Expected at least one field with isPartitioningKey=True"
            )
            # primaryKeys should be None (absent)
            assert schema["aspect"]["json"].get("primaryKeys") is None


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_constraints_exception_path(requests_mock):
    """When the tables.get() call inside get_table_constraints() raises an
    exception, the pipeline continues gracefully (no PK/FK emitted, warning
    reported)."""

    register_mock_api(request_mock=requests_mock)

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)

        inspector = mock.MagicMock()
        inspector.get_schema_names.return_value = []
        get_inspector.return_value = inspector
        execute_sql.side_effect = mock_hive_sql

        # Simulate a rate-limit / permission error on tables.get()
        workspace_client.tables.get = mock.MagicMock(
            side_effect=Exception("403 Forbidden: insufficient privileges")
        )

        config_dict: dict = {
            "run_id": "unity-catalog-constraint-error-test",
            "pipeline_name": "unity-catalog-constraint-error-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_ownership": False,
                    "include_hive_metastore": False,
                    "include_table_lineage": False,
                    "include_column_lineage": False,
                    "include_usage_statistics": False,
                    "include_table_constraints": True,
                    "include_partition_keys": False,
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": "/dev/null",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        # The pipeline succeeded despite the exception — graceful degradation
        workspace_client.tables.get.assert_called()


def _make_usage_queries() -> Iterable[Query]:
    """Return a small fixed set of Query objects covering a SELECT and an INSERT."""
    # Frozen at FROZEN_TIME; both queries reference the ingested table so the
    # aggregator can resolve them to DataHub dataset URNs.
    ts_start = datetime(2021, 12, 7, 6, 0, 0, tzinfo=timezone.utc)
    ts_end = datetime(2021, 12, 7, 6, 0, 1, tzinfo=timezone.utc)
    return [
        Query(
            query_id="q-select-001",
            query_text="SELECT columnA, columnB FROM quickstart_catalog.quickstart_schema.quickstart_table WHERE columnA > 0",
            statement_type=QueryStatementType.SELECT,
            start_time=ts_start,
            end_time=ts_end,
            user_id=1001,
            user_name="user@example.com",
            executed_as_user_id=1001,
            executed_as_user_name="user@example.com",
        ),
        Query(
            query_id="q-insert-002",
            query_text="INSERT INTO quickstart_catalog.quickstart_schema.quickstart_table SELECT columnA, columnB FROM quickstart_catalog.quickstart_schema.quickstart_table_external",
            statement_type=QueryStatementType.INSERT,
            start_time=ts_start,
            end_time=ts_end,
            user_id=1001,
            user_name="user@example.com",
            executed_as_user_id=1001,
            executed_as_user_name="user@example.com",
        ),
    ]


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_unity_catalog_usage_via_aggregator(pytestconfig, tmp_path, requests_mock):
    """Golden test for the SqlParsingAggregator-based usage path.

    Mocks get_query_history_via_system_tables (the SYSTEM_TABLES path) with a
    small fixed set of Query objects and verifies the aggregator emits
    datasetUsageStatistics, operation, and queryProperties/querySubjects aspects.
    """
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"

    register_mock_api(request_mock=requests_mock)

    output_file_name = "unity_catalog_usage_aggregator_mcps.json"

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch.object(HiveMetastoreProxy, "get_inspector") as get_inspector,
        patch.object(HiveMetastoreProxy, "_execute_sql") as execute_sql,
        patch.object(
            UnityCatalogApiProxy,
            "get_query_history_via_system_tables",
            return_value=list(_make_usage_queries()),
        ),
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)

        inspector = mock.MagicMock()
        inspector.get_schema_names.return_value = []
        get_inspector.return_value = inspector
        execute_sql.side_effect = mock_hive_sql

        config_dict: dict = {
            "run_id": "unity-catalog-usage-aggregator-test",
            "pipeline_name": "unity-catalog-usage-aggregator-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "warehouse_id": "test-warehouse",
                    "include_hive_metastore": False,
                    "include_ownership": False,
                    "include_table_lineage": False,
                    "include_column_lineage": False,
                    "include_usage_statistics": True,
                    "usage_data_source": "SYSTEM_TABLES",
                    "include_queries": True,
                    "include_operational_stats": True,
                    "start_time": "2021-12-07T00:00:00Z",
                    "end_time": "2021-12-08T00:00:00Z",
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": f"/{tmp_path}/{output_file_name}",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"/{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/unity_catalog_usage_aggregator_mces_golden.json",
        )


def _view_filter_tables():
    """One managed table and one view in quickstart_catalog.quickstart_schema."""
    columns = [
        {
            "name": "columnA",
            "type_text": "int",
            "type_json": '{"name":"columnA","type":"integer","nullable":true,"metadata":{}}',
            "type_name": "INT",
            "type_precision": 0,
            "type_scale": 0,
            "position": 0,
            "nullable": True,
        }
    ]
    return [
        databricks.sdk.service.catalog.TableInfo.from_dict(
            {
                "name": "my_table",
                "catalog_name": "quickstart_catalog",
                "schema_name": "quickstart_schema",
                "table_type": "MANAGED",
                "data_source_format": "DELTA",
                "columns": columns,
                "full_name": "quickstart_catalog.quickstart_schema.my_table",
                "table_id": "aaaaaaaa-0000-0000-0000-000000000001",
            }
        ),
        databricks.sdk.service.catalog.TableInfo.from_dict(
            {
                "name": "my_view",
                "catalog_name": "quickstart_catalog",
                "schema_name": "quickstart_schema",
                "table_type": "VIEW",
                "view_definition": "SELECT columnA FROM quickstart_catalog.quickstart_schema.my_table",
                "columns": columns,
                "full_name": "quickstart_catalog.quickstart_schema.my_view",
                "table_id": "aaaaaaaa-0000-0000-0000-000000000002",
            }
        ),
    ]


def _run_view_filter_pipeline(tmp_path, requests_mock, source_extra):
    """Run a minimal UC ingestion over one table + one view; return emitted dataset URNs."""
    register_mock_api(request_mock=requests_mock)
    output_file_name = "unity_catalog_view_filter_mcps.json"

    with patch(
        "datahub.ingestion.source.unity.connection.WorkspaceClient"
    ) as mock_client:
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)
        # Override the schema's objects with exactly one table and one view.
        workspace_client.tables.list = lambda *args, **kwargs: _view_filter_tables()

        config_dict: dict = {
            "run_id": "unity-catalog-view-filter-test",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_hive_metastore": False,
                    "include_ownership": False,
                    "include_table_lineage": False,
                    "include_column_lineage": False,
                    "include_usage_statistics": False,
                    "include_table_constraints": False,
                    "include_partition_keys": False,
                    **source_extra,
                },
            },
            "sink": {
                "type": "file",
                "config": {"filename": f"/{tmp_path}/{output_file_name}"},
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

    import json

    with open(f"/{tmp_path}/{output_file_name}") as f:
        mcps = json.load(f)
    return {
        mcp["entityUrn"]
        for mcp in mcps
        if mcp.get("entityUrn", "").startswith("urn:li:dataset:")
    }


def test_views_ingested_by_default(pytestconfig, tmp_path, requests_mock):
    urns = _run_view_filter_pipeline(tmp_path, requests_mock, {})
    assert any("my_table" in urn for urn in urns)
    assert any("my_view" in urn for urn in urns)


def test_include_views_false_skips_views(pytestconfig, tmp_path, requests_mock):
    urns = _run_view_filter_pipeline(tmp_path, requests_mock, {"include_views": False})
    assert any("my_table" in urn for urn in urns)
    assert not any("my_view" in urn for urn in urns)


def test_view_pattern_deny_skips_views(pytestconfig, tmp_path, requests_mock):
    urns = _run_view_filter_pipeline(
        tmp_path, requests_mock, {"view_pattern": {"deny": [".*"]}}
    )
    assert any("my_table" in urn for urn in urns)
    assert not any("my_view" in urn for urn in urns)


def test_include_tables_false_skips_tables(pytestconfig, tmp_path, requests_mock):
    urns = _run_view_filter_pipeline(tmp_path, requests_mock, {"include_tables": False})
    assert not any("my_table" in urn for urn in urns)
    assert any("my_view" in urn for urn in urns)


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
@pytest.mark.parametrize("platform_instance", [None, "my_instance"])
def test_metric_view_ingestion_semantic_model(
    pytestconfig, tmp_path, requests_mock, platform_instance
):
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"
    register_mock_api(request_mock=requests_mock)
    output_file_name = "unity_catalog_metric_view_semantic_model_mcps.json"

    with patch(
        "datahub.ingestion.source.unity.connection.WorkspaceClient"
    ) as mock_client:
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_metric_view_mock_data(workspace_client)

        config_dict: dict = {
            "run_id": "unity-catalog-metric-view-sm-test",
            "pipeline_name": "unity-catalog-metric-view-sm-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_metric_views": True,
                    # No graph in this pipeline, so emission must be requested.
                    "emit_semantic_model_entities": True,
                    "include_hive_metastore": False,
                    "include_ownership": False,
                    "include_notebooks": False,
                    "include_usage_statistics": False,
                    "include_tags": False,
                    "include_table_lineage": False,
                    "include_column_lineage": True,
                    "platform_instance": platform_instance,
                },
            },
            "sink": {
                "type": "file",
                "config": {
                    "filename": f"/{tmp_path}/{output_file_name}",
                },
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        if platform_instance is None:
            mce_helpers.check_golden_file(
                pytestconfig,
                output_path=f"/{tmp_path}/{output_file_name}",
                golden_path=f"{test_resources_dir}/metric_view_semantic_model_mces_golden.json",
            )
        else:
            assert_platform_instance_honoured(
                load_proposals(f"/{tmp_path}/{output_file_name}"),
                platform="databricks",
                instance=platform_instance,
                entity_types={"container", "dataset", "semanticModel", "metric"},
            )


def register_metric_view_payload_mock_data(
    workspace_client: mock.MagicMock, payload: Dict[str, Any]
) -> None:
    """Serve one metric view exactly as the tables API returns it."""
    metastore_id = "22222222-2222-2222-2222-222222222222"
    catalog_dict = {
        "name": payload["catalog_name"],
        "owner": "test-user@example.com",
        "metastore_id": metastore_id,
        "catalog_type": "MANAGED_CATALOG",
    }
    workspace_client.catalogs.list.return_value = [CatalogInfo.from_dict(catalog_dict)]
    workspace_client.catalogs.get.return_value = CatalogInfo.from_dict(catalog_dict)
    workspace_client.schemas.list.return_value = [
        SchemaInfo.from_dict(
            {
                "name": payload["schema_name"],
                "catalog_name": payload["catalog_name"],
                "owner": "test-user@example.com",
                "metastore_id": metastore_id,
                "full_name": f"{payload['catalog_name']}.{payload['schema_name']}",
            }
        )
    ]
    workspace_client.tables.list = lambda *args, **kwargs: [
        databricks.sdk.service.catalog.TableInfo.from_dict(payload)
    ]
    workspace_client.tables.get = lambda *args, **kwargs: (
        databricks.sdk.service.catalog.TableInfo.from_dict(payload)
    )
    workspace_client.service_principals.list.return_value = []
    workspace_client.groups.list.return_value = []
    workspace_client.workspace.list.return_value = []
    workspace_client.registered_models.list.return_value = []
    workspace_client.model_versions.list.return_value = []


def _aspects_by_urn(
    mcps: List[Dict[str, Any]], aspect_name: str
) -> Dict[str, Dict[str, Any]]:
    return {
        m["entityUrn"]: m["aspect"]["json"]
        for m in mcps
        if m.get("aspectName") == aspect_name
    }


_SALES_METRICS = "main.metric_view_test.sales_metrics"


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
@pytest.mark.parametrize("emit_semantic_model_entities", [True, False])
def test_metric_view_real_payload_field_metadata(
    pytestconfig: pytest.Config,
    tmp_path: Path,
    requests_mock: Any,
    emit_semantic_model_entities: bool,
) -> None:
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    # Unity Catalog returns the metric view's YAML without the fields' comment,
    # display_name, synonyms and format; they are on the columns instead.
    payload = json.loads(
        (
            pytestconfig.rootpath
            / "tests/integration/unity/sales_metrics_uc_table_api.json"
        ).read_text()
    )
    register_mock_api(request_mock=requests_mock)
    output_path = tmp_path / "metric_view_real_payload.json"
    with patch(
        "datahub.ingestion.source.unity.connection.WorkspaceClient"
    ) as mock_client:
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_metric_view_payload_mock_data(workspace_client, payload)
        pipeline = Pipeline.create(
            {
                "run_id": "unity-catalog-metric-view-payload-test",
                "source": {
                    "type": "unity-catalog",
                    "config": {
                        "workspace_url": "https://dummy.cloud.databricks.com",
                        "token": "fake",
                        "include_metric_views": True,
                        "emit_semantic_model_entities": emit_semantic_model_entities,
                        "include_hive_metastore": False,
                        "include_ownership": False,
                        "include_notebooks": False,
                        "include_usage_statistics": False,
                        "include_tags": False,
                        "include_table_lineage": False,
                        "include_column_lineage": True,
                    },
                },
                "sink": {"type": "file", "config": {"filename": str(output_path)}},
            }
        )
        pipeline.run()
        pipeline.raise_from_status()
    mcps = json.loads(output_path.read_text())

    if not emit_semantic_model_entities:
        dataset = (
            f"urn:li:dataset:(urn:li:dataPlatform:databricks,{_SALES_METRICS},PROD)"
        )
        props = _aspects_by_urn(mcps, "datasetProperties")[dataset]["customProperties"]
        assert props["metric_view.field.region.display_name"] == "Customer region"
        assert props["metric_view.field.region.synonyms"] == "area,territory"
        assert props["metric_view.field.revenue.format.type"] == "currency"
        return

    customer = f"urn:li:dataset:(urn:li:dataPlatform:databricks,{_SALES_METRICS}.customer,PROD)"
    fields = {
        f["fieldPath"]: f
        for f in _aspects_by_urn(mcps, "schemaMetadata")[customer]["fields"]
    }
    assert fields["region"]["description"] == "Sales region of the customer."
    revenue = (
        "urn:li:metric:(urn:li:dataPlatform:databricks,"
        "main.metric_view_test.sales_metrics,revenue)"
    )
    assert _aspects_by_urn(mcps, "metricInfo")[revenue]["name"] == "Revenue (USD)"
    assert _aspects_by_urn(mcps, "aiContext")[revenue]["synonyms"]


def _run_metric_view_pipeline(
    tmp_path: Path,
    requests_mock: Any,
    run_name: str,
    view_definition: Optional[str] = None,
    failure: Optional[ContextManager[object]] = None,
    **config: Any,
) -> List[Dict[str, Any]]:
    register_mock_api(request_mock=requests_mock)
    output_path = tmp_path / f"{run_name}.json"
    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        failure or contextlib.nullcontext(),
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_metric_view_mock_data(workspace_client, view_definition)
        pipeline = Pipeline.create(
            {
                "run_id": f"unity-catalog-metric-view-{run_name}",
                "pipeline_name": "unity-catalog-metric-view-flip-pipeline",
                "source": {
                    "type": "unity-catalog",
                    "config": {
                        "workspace_url": "https://dummy.cloud.databricks.com",
                        "token": "fake",
                        "include_metric_views": True,
                        "include_hive_metastore": False,
                        "include_ownership": False,
                        "include_notebooks": False,
                        "include_usage_statistics": False,
                        "include_tags": False,
                        "include_table_lineage": False,
                        "include_column_lineage": True,
                        **config,
                    },
                },
                "sink": {"type": "file", "config": {"filename": str(output_path)}},
            }
        )
        pipeline.run()
        pipeline.raise_from_status()
    return json.loads(output_path.read_text())


def _soft_deleted(mcps: List[Dict[str, Any]]) -> set:
    return {
        urn
        for urn, status in _aspects_by_urn(mcps, "status").items()
        if status["removed"]
    }


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_flag_flip_soft_deletes_legacy_tags(
    pytestconfig: pytest.Config, tmp_path: Path, requests_mock: Any
) -> None:
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    stateful = _stateful(tmp_path)

    legacy = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "legacy",
        emit_semantic_model_entities=False,
        **stateful,
    )
    assert _LEGACY_TAGS | {_METRIC_VIEW_DATASET} <= {m["entityUrn"] for m in legacy}
    assert not _soft_deleted(legacy)

    # The tags were only ever attached by the `Metric View` dataset path, so the
    # switch retires them along with the dataset.
    semantic = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "semantic",
        emit_semantic_model_entities=True,
        **stateful,
    )
    assert _soft_deleted(semantic) == _LEGACY_TAGS | {_METRIC_VIEW_DATASET}

    again = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "semantic_again",
        emit_semantic_model_entities=True,
        **stateful,
    )
    assert not _soft_deleted(again)


_METRIC_VIEW = "metric_catalog.analytics.revenue_metrics"
_METRIC_VIEW_DATASET = (
    f"urn:li:dataset:(urn:li:dataPlatform:databricks,{_METRIC_VIEW},PROD)"
)
_LEGACY_TAGS = {
    "urn:li:tag:Dimension",
    "urn:li:tag:Measure",
    "urn:li:tag:Window Measure",
}
_UNREADABLE_YAML = 'version: 1.1\nsource: "unterminated\n'


def _stateful(tmp_path: Path) -> Dict[str, Any]:
    return {
        "stateful_ingestion": {
            "enabled": True,
            "remove_stale_metadata": True,
            "fail_safe_threshold": 100,
            "state_provider": {
                "type": "file",
                "config": {"filename": str(tmp_path / "checkpoint.json")},
            },
        }
    }


def _checkpointed_urns(tmp_path: Path) -> Set[str]:
    """URNs in the last committed checkpoint, as the stale-removal handler wrote it."""
    from datahub.emitter.mcp import MetadataChangeProposalWrapper
    from datahub.ingestion.source.file import read_metadata_file
    from datahub.ingestion.source.state.checkpoint import Checkpoint
    from datahub.ingestion.source.state.entity_removal_state import (
        GenericCheckpointState,
    )
    from datahub.metadata.schema_classes import DatahubIngestionCheckpointClass
    from datahub.utilities.urns.urn import guess_entity_type

    (aspect,) = [
        obj.aspect
        for obj in read_metadata_file(tmp_path / "checkpoint.json")
        if isinstance(obj, MetadataChangeProposalWrapper)
        and isinstance(obj.aspect, DatahubIngestionCheckpointClass)
    ]
    checkpoint = Checkpoint.create_from_checkpoint_aspect(
        job_name="checkpoint",
        checkpoint_aspect=aspect,
        state_class=GenericCheckpointState,
    )
    assert checkpoint is not None
    assert all(guess_entity_type(urn) for urn in checkpoint.state.urns)
    return set(checkpoint.state.urns)


def _semantic_entity_urns(mcps: List[Dict[str, Any]]) -> Set[str]:
    """The view's semantic model, metrics, logical datasets and their fields."""
    return {
        m["entityUrn"]
        for m in mcps
        if m["entityUrn"].startswith(("urn:li:semanticModel:", "urn:li:metric:"))
        or f"{_METRIC_VIEW}." in m["entityUrn"]
    }


def _fail_mapping() -> ContextManager[object]:
    from datahub.sdk.semantic_model import SemanticModel

    original = SemanticModel.as_workunits

    def as_workunits(self: SemanticModel, *args: Any, **kwargs: Any) -> Any:
        if str(self.urn).endswith(",revenue_metrics)"):
            raise RuntimeError("semantic model rejected")
        return original(self, *args, **kwargs)

    return patch.object(SemanticModel, "as_workunits", as_workunits)


def _failure_run_args(kind: str) -> Dict[str, Any]:
    if kind == "yaml":
        return {"view_definition": _UNREADABLE_YAML}
    return {"failure": _fail_mapping()}


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
@pytest.mark.parametrize("kind", ["yaml", "mapping"])
def test_failed_view_keeps_its_semantic_entities_across_runs(
    pytestconfig: pytest.Config, tmp_path: Path, requests_mock: Any, kind: str
) -> None:
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    semantic = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "semantic",
        emit_semantic_model_entities=True,
        **_stateful(tmp_path),
    )
    semantic_urns = _semantic_entity_urns(semantic)
    assert any(urn.startswith("urn:li:schemaField:") for urn in semantic_urns)

    failed = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "failed",
        emit_semantic_model_entities=True,
        **_failure_run_args(kind),
        **_stateful(tmp_path),
    )

    assert not _soft_deleted(failed)
    # Neither the semantic model nor a `Metric View` dataset is emitted.
    assert not _semantic_entity_urns(failed)
    assert _METRIC_VIEW_DATASET not in {m["entityUrn"] for m in failed}
    assert semantic_urns <= _checkpointed_urns(tmp_path)


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_switching_back_to_datasets_soft_deletes_semantic_entities(
    pytestconfig: pytest.Config, tmp_path: Path, requests_mock: Any
) -> None:
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    semantic = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "semantic",
        emit_semantic_model_entities=True,
        **_stateful(tmp_path),
    )
    legacy = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "legacy",
        emit_semantic_model_entities=False,
        **_stateful(tmp_path),
    )

    assert _soft_deleted(legacy) == _semantic_entity_urns(semantic)
    assert {"semanticModel", "metric", "dataset", "schemaField"} == {
        urn.split(":")[2] for urn in _soft_deleted(legacy)
    }
    assert _METRIC_VIEW_DATASET in {m["entityUrn"] for m in legacy}


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_view_failing_on_the_first_semantic_run_removes_its_dataset(
    pytestconfig: pytest.Config, tmp_path: Path, requests_mock: Any
) -> None:
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")

    _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "legacy",
        emit_semantic_model_entities=False,
        **_stateful(tmp_path),
    )
    failed = _run_metric_view_pipeline(
        tmp_path,
        requests_mock,
        "failed",
        emit_semantic_model_entities=True,
        view_definition=_UNREADABLE_YAML,
        **_stateful(tmp_path),
    )

    # Only semantic-model entities of a failed view are kept; the dataset from
    # the earlier dataset-mode run is removed with the legacy tags.
    assert _soft_deleted(failed) == {_METRIC_VIEW_DATASET} | _LEGACY_TAGS
    assert not [urn for urn in _checkpointed_urns(tmp_path) if _METRIC_VIEW in urn]


def _register_volume_mock_data(workspace_client):
    """Add one managed volume with a small nested file tree to the mock schema."""
    workspace_client.volumes.list.return_value = [
        VolumeInfo.from_dict(
            {
                "name": "landing",
                "catalog_name": "quickstart_catalog",
                "schema_name": "quickstart_schema",
                "full_name": "quickstart_catalog.quickstart_schema.landing",
                "volume_type": VolumeType.MANAGED.value,
                "storage_location": "s3://db-bucket/volumes/landing",
                "owner": "account users",
                "comment": "Landing zone for raw files",
                "volume_id": "vol-0000-0001",
                "created_at": 1666185645311,
                "created_by": "abc@acryl.io",
                "updated_at": 1666186056973,
                "updated_by": "abc@acryl.io",
            }
        )
    ]

    root = "/Volumes/quickstart_catalog/quickstart_schema/landing"

    def _list_directory_contents(directory_path, page_size=None):
        if directory_path == root:
            return [
                DirectoryEntry(path=f"{root}/raw", is_directory=True, name="raw"),
                DirectoryEntry(
                    path=f"{root}/readme.md",
                    is_directory=False,
                    name="readme.md",
                    file_size=42,
                    last_modified=1666186056973,
                ),
            ]
        if directory_path == f"{root}/raw":
            return [
                DirectoryEntry(
                    path=f"{root}/raw/orders", is_directory=True, name="orders"
                ),
            ]
        if directory_path == f"{root}/raw/orders":
            return [
                DirectoryEntry(
                    path=f"{root}/raw/orders/2022", is_directory=True, name="2022"
                ),
            ]
        if directory_path == f"{root}/raw/orders/2022":
            return [
                DirectoryEntry(
                    path=f"{root}/raw/orders/2022/part-0.parquet",
                    is_directory=False,
                    name="part-0.parquet",
                    file_size=2048,
                    last_modified=1666186056973,
                ),
                DirectoryEntry(
                    path=f"{root}/raw/orders/2022/part-1.parquet",
                    is_directory=False,
                    name="part-1.parquet",
                    file_size=1024,
                    last_modified=1666185645311,
                ),
            ]
        return []

    return _list_directory_contents


@time_machine.travel(
    datetime.fromisoformat(FROZEN_TIME).replace(tzinfo=timezone.utc), tick=False
)
def test_volume_ingestion(pytestconfig, tmp_path, requests_mock):
    """Golden coverage for volumes + volume datasets; tables/views/hive disabled so
    the golden isolates volume-specific aspects."""
    test_resources_dir = pytestconfig.rootpath / "tests/integration/unity"
    register_mock_api(request_mock=requests_mock)
    output_file_name = "unity_catalog_volumes_mcps.json"

    with (
        patch(
            "datahub.ingestion.source.unity.connection.WorkspaceClient"
        ) as mock_client,
        patch("datahub.ingestion.source.unity.proxy.FilesAPI") as mock_files_api,
    ):
        workspace_client: mock.MagicMock = mock.MagicMock()
        mock_client.return_value = workspace_client
        register_mock_data(workspace_client)
        list_directory_contents = _register_volume_mock_data(workspace_client)

        files_instance = mock.MagicMock()
        files_instance.list_directory_contents.side_effect = list_directory_contents
        mock_files_api.return_value = files_instance

        config_dict: dict = {
            "run_id": "unity-catalog-volumes-test",
            "pipeline_name": "unity-catalog-volumes-test-pipeline",
            "source": {
                "type": "unity-catalog",
                "config": {
                    "workspace_url": "https://dummy.cloud.databricks.com",
                    "token": "fake",
                    "include_hive_metastore": False,
                    "include_tables": False,
                    "include_views": False,
                    "include_ownership": True,
                    "include_usage_statistics": False,
                    "include_volumes": True,
                    "volume_path_specs": [
                        {
                            "include": "/Volumes/quickstart_catalog/quickstart_schema/landing/raw/{table}/*/*.parquet"
                        }
                    ],
                    "warehouse_id": "test",
                },
            },
            "sink": {
                "type": "file",
                "config": {"filename": f"/{tmp_path}/{output_file_name}"},
            },
        }
        pipeline = Pipeline.create(config_dict)
        pipeline.run()
        pipeline.raise_from_status()

        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=f"/{tmp_path}/{output_file_name}",
            golden_path=f"{test_resources_dir}/unity_catalog_volumes_mces_golden.json",
        )

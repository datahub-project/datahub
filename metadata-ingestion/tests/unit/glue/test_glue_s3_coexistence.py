"""Glue storage lineage must point at the dataset URN the S3 source emits.

Glue and S3 recipes commonly cover the same buckets. For the Glue -> S3 lineage edge
to land on the S3 dataset, Glue has to build the upstream URN the same way the S3
source does: same ``platform_instance`` / ``env`` (via ``target_platform_configs.s3``)
and the same ``{table}`` folding of partition directories (via the S3 recipe's
``path_specs``).
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pydantic
import pytest
from botocore.stub import Stubber
from moto import mock_aws

import datahub.metadata.schema_classes as models
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.aws.glue import GlueSource, GlueSourceConfig
from datahub.ingestion.source.aws.s3_util import make_s3_urn_for_lineage
from datahub.ingestion.source.data_lake_common.config import (
    DataLakeLineageProviderConfig,
)
from datahub.ingestion.source.s3.source import S3Source, TableData
from tests.test_helpers.state_helpers import (
    get_current_checkpoint_from_pipeline,
    run_and_get_pipeline,
)

GLUE_LOGGER = "datahub.ingestion.source.aws.glue"
FLOW_URN = "urn:li:dataFlow:(urn:li:dataPlatform:glue,flow,PROD)"
TABLE_SPEC = "s3://my-bucket/{table}/*/*.parquet"
TABLE_URN = make_s3_urn_for_lineage("s3://my-bucket/my_table", "PROD")
DATABASE = {"Name": "my_db", "CatalogId": "123456789012"}
AWS_CONFIG: Dict[str, str] = {
    "aws_region": "us-east-1",
    "aws_access_key_id": "testing",
    "aws_secret_access_key": "testing",
}


def _glue_source(**config: Any) -> GlueSource:
    return GlueSource(
        ctx=PipelineContext(run_id="glue-s3-coexistence"),
        config=GlueSourceConfig(
            **{
                "aws_region": "us-east-1",
                "emit_storage_lineage": True,
                "use_s3_bucket_tags": False,
                "use_s3_object_tags": False,
                "extract_transforms": False,
                **config,
            }
        ),
    )


def _glue_table(
    location: str, name: str = "my_table", iceberg: bool = False
) -> Dict[str, Any]:
    table: Dict[str, Any] = {
        "Name": name,
        "DatabaseName": DATABASE["Name"],
        "CatalogId": DATABASE["CatalogId"],
        "StorageDescriptor": {
            "Columns": [{"Name": "col_a", "Type": "string", "Comment": ""}],
            "Location": location,
        },
    }
    if iceberg:
        table["Parameters"] = {"table_type": "ICEBERG"}
    return table


def _glue_urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:glue,my_db.{name},PROD)"


def _mcp(wu: MetadataWorkUnit) -> MetadataChangeProposalWrapper:
    assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
    return wu.metadata


def _upstream_lineage_wus(wus: List[MetadataWorkUnit]) -> List[MetadataWorkUnit]:
    return [
        wu
        for wu in wus
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, models.UpstreamLineageClass)
    ]


def _upstream_lineage(wu: MetadataWorkUnit) -> models.UpstreamLineageClass:
    aspect = _mcp(wu).aspect
    assert isinstance(aspect, models.UpstreamLineageClass)
    return aspect


def _has_dataset_properties(wus: List[MetadataWorkUnit]) -> bool:
    return any(
        isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, models.DatasetPropertiesClass)
        for wu in wus
    )


def _table_and_storage_wus(
    source: GlueSource, *tables: Dict[str, Any]
) -> List[MetadataWorkUnit]:
    """Everything the run emits for ``tables``: per-table workunits plus the
    downstream storage lineage that is flushed once all tables are processed."""
    wus = [wu for table in tables for wu in source._gen_table_wu(table)]
    return wus + list(source._gen_downstream_storage_lineage())


def _storage_upstream(source: GlueSource, location: str) -> Optional[str]:
    """The single storage upstream URN Glue emits for ``location``, or None."""
    wus = _upstream_lineage_wus(_table_and_storage_wus(source, _glue_table(location)))
    if not wus:
        return None
    assert len(wus) == 1
    upstreams = _upstream_lineage(wus[0]).upstreams
    assert len(upstreams) == 1
    return upstreams[0].dataset


def _run_get_workunits(
    source: GlueSource, tables: List[Dict[str, Any]]
) -> List[MetadataWorkUnit]:
    with Stubber(source.glue_client) as stubber:
        stubber.add_response("get_databases", {"DatabaseList": [DATABASE]}, {})
        stubber.add_response(
            "get_tables", {"TableList": tables}, {"DatabaseName": DATABASE["Name"]}
        )
        wus = list(source.get_workunits())
        stubber.assert_no_pending_responses()
    return wus


def _s3_source_dataset_urn(
    file_path: str,
    path_spec: str,
    platform_instance: Optional[str],
    env: str,
) -> str:
    """The dataset URN the S3 source emits for the table that ``file_path`` belongs to,
    computed through the S3 source's own naming code rather than a copy of its rule."""
    with mock_aws():
        s3_source = S3Source.create(
            config_dict={
                "path_specs": [{"include": path_spec}],
                "platform_instance": platform_instance,
                "env": env,
                "aws_config": AWS_CONFIG,
            },
            ctx=PipelineContext(run_id="s3-coexistence"),
        )
        spec = s3_source.source_config.path_specs[0]
        table_name, table_path = s3_source.extract_table_name_and_path(spec, file_path)
        table_data = TableData(
            display_name=table_name,
            is_s3=True,
            full_path=file_path,
            timestamp=datetime(2024, 1, 1, tzinfo=timezone.utc),
            table_path=table_path,
            size_in_bytes=1,
            number_of_files=1,
        )
        urns = {
            _mcp(wu).entityUrn
            for wu in s3_source.ingest_table(table_data, spec)
            if isinstance(wu.metadata, MetadataChangeProposalWrapper)
            and isinstance(wu.metadata.aspect, models.DatasetPropertiesClass)
        }
    assert len(urns) == 1
    urn = urns.pop()
    assert urn is not None
    return urn


# --- Change 1: target_platform_configs["s3"] -------------------------------------


def test_storage_lineage_without_s3_target_config_is_unchanged() -> None:
    source = _glue_source()

    assert _storage_upstream(source, "s3://my-bucket/my_table") == TABLE_URN


def test_storage_lineage_applies_s3_target_instance_and_env() -> None:
    source = _glue_source(
        target_platform_configs={
            "s3": {"platform_instance": "lake", "env": "DEV"},
        }
    )

    assert (
        _storage_upstream(source, "s3://my-bucket/my_table")
        == "urn:li:dataset:(urn:li:dataPlatform:s3,lake.my-bucket/my_table,DEV)"
    )


def test_storage_lineage_s3_target_env_falls_back_to_glue_env() -> None:
    source = _glue_source(
        env="QA",
        target_platform_configs={"s3": {"platform_instance": "lake"}},
    )

    assert (
        _storage_upstream(source, "s3://my-bucket/my_table")
        == "urn:li:dataset:(urn:li:dataPlatform:s3,lake.my-bucket/my_table,QA)"
    )


def test_storage_lineage_s3_target_env_without_instance() -> None:
    source = _glue_source(target_platform_configs={"s3": {"env": "DEV"}})

    assert _storage_upstream(
        source, "s3://my-bucket/my_table"
    ) == make_s3_urn_for_lineage("s3://my-bucket/my_table", "DEV")


def test_s3_target_env_is_upper_cased_like_the_s3_source() -> None:
    # Every connector's `env` is upper-cased by EnvConfigMixin; the target entry
    # must follow, or a recipe copied verbatim ("dev") builds a different URN.
    source = _glue_source(target_platform_configs={"s3": {"env": "dev"}})

    assert _storage_upstream(
        source, "s3://my-bucket/my_table"
    ) == make_s3_urn_for_lineage("s3://my-bucket/my_table", "DEV")


def test_s3_target_env_rejects_malformed_values() -> None:
    with pytest.raises(pydantic.ValidationError):
        GlueSourceConfig(
            aws_region="us-east-1",
            target_platform_configs={"s3": {"env": "my-env"}},
        )


def test_job_s3_node_applies_s3_target_instance() -> None:
    source = _glue_source(
        target_platform_configs={"s3": {"platform_instance": "lake"}},
    )
    node = {
        "NodeType": "DataSink",
        "Id": "DataSink0",
        "Args": [
            {"Name": "connection_type", "Value": '"s3"', "Param": False},
            {
                "Name": "connection_options",
                "Value": '{"path": "s3://my-bucket/output/"}',
                "Param": False,
            },
        ],
    }

    result = source.process_dataflow_node(node, FLOW_URN)

    assert result is not None
    assert (
        result["urn"]
        == "urn:li:dataset:(urn:li:dataPlatform:s3,lake.my-bucket/output,PROD)"
    )


# --- Change 2: fold the Location to the {table} boundary with path_specs ----------


def test_partition_location_folds_to_table_with_matching_path_spec() -> None:
    source = _glue_source(
        datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
    )

    assert _storage_upstream(source, "s3://my-bucket/my_table/dt=2024-01-01") == (
        TABLE_URN
    )
    assert source.report.num_storage_lineage_folded == 1


def test_partition_location_without_path_specs_keeps_raw_location() -> None:
    source = _glue_source()

    assert _storage_upstream(
        source, "s3://my-bucket/my_table/dt=2024-01-01/"
    ) == make_s3_urn_for_lineage("s3://my-bucket/my_table/dt=2024-01-01", "PROD")
    # Raw Locations are only worth counting once path specs are in play.
    assert source.report.num_storage_lineage_raw_location == 0


def test_unmatched_location_with_path_specs_keeps_raw_location_and_counts() -> None:
    source = _glue_source(
        datalake_lineage_config={
            "path_specs": [{"include": "s3://other-bucket/{table}/*.parquet"}]
        },
    )

    assert _storage_upstream(
        source, "s3://my-bucket/my_table/dt=2024-01-01"
    ) == make_s3_urn_for_lineage("s3://my-bucket/my_table/dt=2024-01-01", "PROD")
    assert source.report.num_storage_lineage_raw_location == 1


def test_excluded_location_emits_no_storage_lineage() -> None:
    source = _glue_source(
        datalake_lineage_config={
            "path_specs": [
                {"include": TABLE_SPEC, "exclude": ["**/my_table/**"]},
            ]
        },
    )

    assert _storage_upstream(source, "s3://my-bucket/my_table/dt=2024-01-01") is None
    assert source.report.num_storage_lineage_excluded_by_path_spec == 1


def test_unmatched_location_emits_no_storage_lineage_when_ignored() -> None:
    source = _glue_source(
        datalake_lineage_config={
            "path_specs": [{"include": "s3://other-bucket/{table}/*.parquet"}],
            "ignore_non_path_spec_path": True,
        },
    )

    assert _storage_upstream(source, "s3://my-bucket/my_table/dt=2024-01-01") is None
    assert source.report.num_storage_lineage_unmatched_by_path_spec == 1


def test_non_s3_location_is_counted_and_emits_no_storage_lineage() -> None:
    # Glue storage lineage is S3-only; any other URI is skipped, but visibly.
    source = _glue_source()

    assert _storage_upstream(source, "gs://my-bucket/my_table") is None
    assert source.report.num_storage_lineage_non_s3_location == 1


def test_bare_s3_location_is_counted_and_does_not_abort_table() -> None:
    source = _glue_source()

    wus = _table_and_storage_wus(source, _glue_table("s3://"))

    assert _upstream_lineage_wus(wus) == []
    assert _has_dataset_properties(wus)
    assert source.report.num_storage_lineage_unresolved_location == 1


def test_empty_location_is_not_counted_as_non_s3() -> None:
    # Views carry an empty Location in their StorageDescriptor; nothing to link.
    source = _glue_source()

    assert _storage_upstream(source, "") is None
    assert source.report.num_storage_lineage_non_s3_location == 0
    assert source.report.num_storage_lineage_unresolved_location == 0


def test_path_spec_failure_is_counted_and_does_not_abort_table() -> None:
    # A path spec that blows up on one odd Location must not take the rest of the
    # table (or the run) down with it: the table's other aspects are still emitted.
    source = _glue_source(
        datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
    )

    with patch.object(
        DataLakeLineageProviderConfig,
        "resolve_urn_for_lineage",
        side_effect=RuntimeError("boom"),
    ):
        wus = _table_and_storage_wus(source, _glue_table("s3://my-bucket/my_table"))

    assert _upstream_lineage_wus(wus) == []
    assert _has_dataset_properties(wus)
    assert source.report.num_storage_lineage_unresolved_location == 1


# --- downstream direction ------------------------------------------------------------


def test_downstream_direction_uses_folded_urn() -> None:
    source = _glue_source(
        glue_storage_lineage_direction="downstream",
        datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
        target_platform_configs={"s3": {"platform_instance": "lake"}},
    )

    wus = _upstream_lineage_wus(
        _table_and_storage_wus(
            source, _glue_table("s3://my-bucket/my_table/dt=2024-01-01")
        )
    )

    assert [_mcp(wu).entityUrn for wu in wus] == [
        "urn:li:dataset:(urn:li:dataPlatform:s3,lake.my-bucket/my_table,PROD)"
    ]


def test_downstream_storage_workunit_is_not_a_primary_source() -> None:
    # The S3 dataset belongs to the S3 recipe. If Glue's stale-entity removal
    # recorded it, a changed Location or path spec would soft-delete it.
    source = _glue_source(glue_storage_lineage_direction="downstream")

    wus = _upstream_lineage_wus(
        _table_and_storage_wus(source, _glue_table("s3://my-bucket/my_table"))
    )

    assert len(wus) == 1
    assert not wus[0].is_primary_source


def test_downstream_iceberg_edge_stays_on_iceberg_urn_and_is_not_primary() -> None:
    # Iceberg tables link to the iceberg platform URN, which path specs and the S3
    # target config never touch. The ownership rule is the same as for S3.
    source = _glue_source(
        glue_storage_lineage_direction="downstream",
        datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
        target_platform_configs={"s3": {"platform_instance": "lake"}},
    )

    wus = _upstream_lineage_wus(
        _table_and_storage_wus(
            source,
            _glue_table("s3://my-bucket/my_table/dt=2024-01-01", iceberg=True),
        )
    )

    assert len(wus) == 1
    assert _mcp(wus[0]).entityUrn == (
        "urn:li:dataset:(urn:li:dataPlatform:iceberg,my_db.my_table,PROD)"
    )
    assert [u.dataset for u in _upstream_lineage(wus[0]).upstreams] == [
        _glue_urn("my_table")
    ]
    assert not wus[0].is_primary_source


def test_downstream_tables_sharing_a_folder_emit_one_aspect() -> None:
    # Two Glue tables folding to the same S3 folder must land in one UpstreamLineage
    # aspect on the S3 URN; separate full aspects would overwrite each other.
    source = _glue_source(
        glue_storage_lineage_direction="downstream",
        datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
    )

    wus = _upstream_lineage_wus(
        _table_and_storage_wus(
            source,
            _glue_table("s3://my-bucket/my_table/dt=2024-01-01", name="a"),
            _glue_table("s3://my-bucket/my_table/dt=2024-01-02", name="b"),
        )
    )

    assert len(wus) == 1
    assert _mcp(wus[0]).entityUrn == TABLE_URN
    assert [u.dataset for u in _upstream_lineage(wus[0]).upstreams] == [
        _glue_urn("a"),
        _glue_urn("b"),
    ]


def test_get_workunits_flushes_downstream_lineage_once_per_storage_urn() -> None:
    # Drives the public entry point, so moving or dropping the flush is caught.
    source = _glue_source(
        glue_storage_lineage_direction="downstream",
        datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
    )
    tables = [
        _glue_table("s3://my-bucket/my_table/dt=2024-01-01", name="a"),
        _glue_table("s3://my-bucket/my_table/dt=2024-01-02", name="b"),
        _glue_table("s3://my-bucket/other_table/dt=2024-01-01", name="c"),
        _glue_table("s3://my-bucket/ice/dt=2024-01-01", name="ice", iceberg=True),
    ]

    wus = _upstream_lineage_wus(_run_get_workunits(source, tables))

    assert {
        _mcp(wu).entityUrn: [u.dataset for u in _upstream_lineage(wu).upstreams]
        for wu in wus
    } == {
        TABLE_URN: [_glue_urn("a"), _glue_urn("b")],
        make_s3_urn_for_lineage("s3://my-bucket/other_table", "PROD"): [_glue_urn("c")],
        "urn:li:dataset:(urn:li:dataPlatform:iceberg,my_db.ice,PROD)": [
            _glue_urn("ice")
        ],
    }
    assert all(not wu.is_primary_source for wu in wus)


def test_one_failing_table_does_not_abort_the_run() -> None:
    source = _glue_source(glue_storage_lineage_direction="downstream")
    tables = [
        _glue_table("s3://my-bucket/bad", name="bad"),
        _glue_table("s3://my-bucket/good", name="good"),
    ]
    real_gen_table_wu = GlueSource._gen_table_wu

    def gen_table_wu(self: GlueSource, table: Dict[str, Any]) -> Any:
        if table["Name"] == "bad":
            raise RuntimeError("boom")
        return real_gen_table_wu(self, table)

    with patch.object(GlueSource, "_gen_table_wu", gen_table_wu):
        wus = _upstream_lineage_wus(_run_get_workunits(source, tables))

    assert [_mcp(wu).entityUrn for wu in wus] == [
        make_s3_urn_for_lineage("s3://my-bucket/good", "PROD")
    ]
    assert len(list(source.report.failures)) == 1


def test_warns_once_when_no_location_matched_any_path_spec() -> None:
    source = _glue_source(
        datalake_lineage_config={
            "path_specs": [{"include": "s3://other-bucket/{table}/*.parquet"}]
        },
    )
    tables = [
        _glue_table("s3://my-bucket/my_table/dt=2024-01-01", name="a"),
        _glue_table("s3://my-bucket/my_table/dt=2024-01-02", name="b"),
    ]

    _run_get_workunits(source, tables)

    assert source.report.num_storage_lineage_raw_location == 2
    assert source.report.num_storage_lineage_folded == 0
    assert len(list(source.report.warnings)) == 1


def test_stateful_downstream_run_does_not_record_or_soft_delete_storage_urns(
    tmp_path: Path, mock_time: None, mock_datahub_graph: Any
) -> None:
    # The S3 and Iceberg datasets belong to their own recipes. Glue's checkpoint must
    # not contain them, and a table that moves away from a folder must not soft-delete
    # the dataset that folder still is for the S3 recipe.
    output_path = tmp_path / "run2.json"
    pipeline_config: Dict[str, Any] = {
        "source": {
            "type": "glue",
            "config": {
                "aws_region": "us-east-1",
                "extract_transforms": False,
                "use_s3_bucket_tags": False,
                "use_s3_object_tags": False,
                "emit_storage_lineage": True,
                "glue_storage_lineage_direction": "downstream",
                "datalake_lineage_config": {"path_specs": [{"include": TABLE_SPEC}]},
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "fail_safe_threshold": 100.0,
                    "state_provider": {
                        "type": "datahub",
                        "config": {"datahub_api": {"server": "http://localhost:8080"}},
                    },
                },
            },
        },
        "sink": {"type": "console"},
        "pipeline_name": "glue-s3-coexistence-stateful",
        "run_id": "glue-s3-coexistence-run",
    }
    run1_tables = [
        _glue_table("s3://my-bucket/my_table/dt=2024-01-01", name="a"),
        _glue_table("s3://my-bucket/ice/dt=2024-01-01", name="ice", iceberg=True),
    ]
    run2_tables = [
        _glue_table("s3://my-bucket/other_table/dt=2024-01-02", name="a"),
    ]

    with (
        patch(
            "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
            mock_datahub_graph,
        ) as mock_checkpoint,
        patch(
            "datahub.ingestion.source.aws.glue.GlueSource.get_all_databases_and_tables",
            side_effect=[([DATABASE], run1_tables), ([DATABASE], run2_tables)],
        ),
    ):
        mock_checkpoint.return_value = mock_datahub_graph
        pipeline_run1 = run_and_get_pipeline(pipeline_config)
        checkpoint1 = get_current_checkpoint_from_pipeline(pipeline_run1)

        pipeline_config["sink"] = {
            "type": "file",
            "config": {"filename": str(output_path)},
        }
        run_and_get_pipeline(pipeline_config)

    assert checkpoint1 is not None
    recorded = set(checkpoint1.state.urns)
    assert not any(
        ":dataPlatform:s3," in urn or ":dataPlatform:iceberg," in urn
        for urn in recorded
    )
    assert _glue_urn("ice") in recorded

    soft_deleted = {
        mcp["entityUrn"]
        for mcp in json.loads(output_path.read_text())
        if mcp.get("aspectName") == "status" and mcp["aspect"]["json"]["removed"]
    }
    assert soft_deleted == {_glue_urn("ice")}


# --- Coexistence contract: Glue's upstream == the S3 source's dataset URN ----------


@pytest.mark.parametrize("platform_instance", [None, "lake"])
@pytest.mark.parametrize(
    "location, file_path",
    [
        # Hive-style partition directory.
        (
            "s3://my-bucket/my_table/dt=2024-01-01",
            "s3://my-bucket/my_table/dt=2024-01-01/part-0.parquet",
        ),
        # Snapshot-style directory whose name changes on every run.
        (
            "s3://my-bucket/my_table/run=1700000000.123/",
            "s3://my-bucket/my_table/run=1700000000.123/part-0.parquet",
        ),
        # Location already at the table root.
        (
            "s3://my-bucket/my_table/",
            "s3://my-bucket/my_table/dt=2024-01-01/part-0.parquet",
        ),
        # Hadoop-style schemes in the Glue Location still match an s3:// path spec.
        (
            "s3a://my-bucket/my_table/dt=2024-01-01",
            "s3://my-bucket/my_table/dt=2024-01-01/part-0.parquet",
        ),
    ],
)
def test_glue_upstream_equals_s3_source_dataset_urn(
    location: str, file_path: str, platform_instance: Optional[str]
) -> None:
    env = "DEV"
    s3_urn = _s3_source_dataset_urn(file_path, TABLE_SPEC, platform_instance, env)
    glue = _glue_source(
        datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
        target_platform_configs={
            "s3": {"platform_instance": platform_instance, "env": env}
        },
    )

    assert _storage_upstream(glue, location) == s3_urn


# --- config validation -----------------------------------------------------------


def _glue_warnings(caplog: pytest.LogCaptureFixture) -> List[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == GLUE_LOGGER and r.levelno >= logging.WARNING
    ]


def test_non_s3_path_spec_is_rejected() -> None:
    with pytest.raises(pydantic.ValidationError):
        GlueSourceConfig(
            aws_region="us-east-1",
            emit_storage_lineage=True,
            datalake_lineage_config={
                "path_specs": [
                    {"include": TABLE_SPEC},
                    {"include": "gs://my-bucket/{table}/*.parquet"},
                ]
            },
        )


def test_path_specs_without_storage_lineage_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger=GLUE_LOGGER):
        source = _glue_source(
            emit_storage_lineage=False,
            datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
        )

    assert len(_glue_warnings(caplog)) == 1
    # Also surfaced in the ingestion report, which is what the UI shows.
    assert len(list(source.report.warnings)) == 1


def test_s3_path_specs_with_storage_lineage_do_not_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger=GLUE_LOGGER):
        source = _glue_source(
            datalake_lineage_config={"path_specs": [{"include": TABLE_SPEC}]},
        )

    assert _glue_warnings(caplog) == []
    assert list(source.report.warnings) == []

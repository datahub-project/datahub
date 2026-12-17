from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from unittest.mock import patch

from google.api_core.exceptions import Forbidden

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.bigquery_v2.bigquery import BigqueryV2Source
from datahub.ingestion.source.bigquery_v2.bigquery_config import BigQueryV2Config
from datahub.ingestion.source.bigquery_v2.bigquery_connection import (
    BigQueryConnectionConfig,
)
from datahub.ingestion.source.bigquery_v2.bigquery_schema import (
    BigqueryDataset,
    BigqueryProject,
    BigQuerySchemaApi,
)
from datahub.ingestion.source.bigquery_v2.bigquery_schema_gen import (
    BigQuerySchemaGenerator,
)
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stateful_ingestion_base import StateProviderWrapper
from datahub.metadata.schema_classes import StatusClass

TAG_URN = "urn:li:tag:team:analytics"


def _table_urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:bigquery,{name},PROD)"


def _project_urn(source: BigqueryV2Source, project_id: str) -> str:
    return source.bq_schema_extractor.gen_project_id_key(project_id).as_urn()


def _dataset_urn(source: BigqueryV2Source, project_id: str, dataset: str) -> str:
    return source.bq_schema_extractor.gen_dataset_key(project_id, dataset).as_urn()


def _run(
    tmp_path: Path,
    last_urns: Callable[[BigqueryV2Source], List[str]],
    datasets: Dict[str, List[str]],
    unreadable_datasets: Set[Tuple[str, str]],
    project_ids: Sequence[str] = ("ok-proj", "off-proj"),
    last_state_error: Optional[Exception] = None,
) -> Tuple[BigqueryV2Source, Set[str]]:
    """Runs the source with stale removal on and returns the URNs it soft-deleted.

    A project missing from `datasets` cannot be listed. Each listed dataset emits
    only its container, except those in `unreadable_datasets`, which raise."""
    config: Dict[str, Any] = {
        "include_table_lineage": False,
        "include_usage_statistics": False,
        "stateful_ingestion": {
            "enabled": True,
            "remove_stale_metadata": True,
            "fail_safe_threshold": 100.0,
            "state_provider": {
                "type": "file",
                "config": {"filename": str(tmp_path / "state.json")},
            },
        },
    }
    projects = [BigqueryProject(id=p, name=p) for p in project_ids]

    def list_datasets(project_id: str, **kwargs: Any) -> List[BigqueryDataset]:
        if project_id not in datasets:
            raise Forbidden(f"Access Denied: Project {project_id}")
        return [BigqueryDataset(name=name) for name in datasets[project_id]]

    def process_schema(
        schema_gen: BigQuerySchemaGenerator,
        project_id: str,
        bigquery_dataset: BigqueryDataset,
        *args: Any,
    ) -> Iterable[MetadataWorkUnit]:
        if (project_id, bigquery_dataset.name) in unreadable_datasets:
            raise Forbidden("tables.list denied")
        yield from schema_gen.gen_dataset_containers(bigquery_dataset.name, project_id)

    with (
        patch.object(
            BigQueryConnectionConfig, "get_bigquery_client", new=lambda self: None
        ),
        patch.object(BigQueryV2Config, "get_projects_client"),
        patch.object(
            BigQuerySchemaApi, "get_datasets_for_project_id", side_effect=list_datasets
        ),
        patch.object(
            BigQuerySchemaGenerator,
            "_process_schema",
            side_effect=process_schema,
            autospec=True,
        ),
        patch(
            "datahub.ingestion.source.bigquery_v2.bigquery.get_projects",
            return_value=projects,
        ),
    ):
        source = BigqueryV2Source(
            config=BigQueryV2Config.model_validate(config),
            ctx=PipelineContext(run_id="test", pipeline_name="test-pipeline"),
        )
        with (
            patch.object(
                StateProviderWrapper,
                "_get_last_checkpoint",
                return_value=SimpleNamespace(
                    state=GenericCheckpointState(urns=last_urns(source))
                ),
            ),
            patch.object(
                StateProviderWrapper,
                "previous_stale_urns",
                side_effect=last_state_error,
                autospec=True,
            )
            if last_state_error
            else nullcontext(),
        ):
            workunits = list(source.get_workunits())

    soft_deleted = {
        wu.metadata.entityUrn
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, StatusClass)
        and wu.metadata.aspect.removed
        and wu.metadata.entityUrn
    }
    return source, soft_deleted


def test_unlisted_project_keeps_its_datasets_and_containers(tmp_path: Path) -> None:
    def last_urns(source: BigqueryV2Source) -> List[str]:
        return [
            _table_urn("off-proj.ds_a.events"),
            _table_urn("OFF-PROJ.ds_b.events"),
            _project_urn(source, "off-proj"),
            _dataset_urn(source, "off-proj", "ds_a"),
            # An empty dataset no table names: it may belong to the unread project.
            _dataset_urn(source, "off-proj", "ds_empty"),
            TAG_URN,
            _table_urn("ok-proj.ds_c.gone"),
            _dataset_urn(source, "ok-proj", "ds_c"),
            _project_urn(source, "ok-proj"),
        ]

    source, soft_deleted = _run(
        tmp_path,
        last_urns,
        datasets={"ok-proj": ["ds_d"]},
        unreadable_datasets=set(),
    )

    assert not source.report.failures
    assert "Unable to get datasets for project" in {
        w.title for w in source.report.warnings
    }
    assert soft_deleted == {
        _table_urn("ok-proj.ds_c.gone"),
        _dataset_urn(source, "ok-proj", "ds_c"),
    }
    assert source.report.stale_removal_kept_entities == 6


def test_unreadable_dataset_keeps_only_that_dataset(tmp_path: Path) -> None:
    def last_urns(source: BigqueryV2Source) -> List[str]:
        return [
            _table_urn("ok-proj.broken.events"),
            _table_urn("ok-proj.broken.daily_view"),
            _dataset_urn(source, "ok-proj", "broken"),
            _table_urn("ok-proj.good.gone"),
            _table_urn("ok-proj.gone_ds.events"),
            _dataset_urn(source, "ok-proj", "gone_ds"),
            _project_urn(source, "ok-proj"),
        ]

    source, soft_deleted = _run(
        tmp_path,
        last_urns,
        datasets={"ok-proj": ["broken", "good"], "off-proj": []},
        unreadable_datasets={("ok-proj", "broken")},
    )

    assert not source.report.failures
    assert "Unable to get tables for dataset" in {
        w.title for w in source.report.warnings
    }
    assert soft_deleted == {
        _table_urn("ok-proj.good.gone"),
        _table_urn("ok-proj.gone_ds.events"),
        _dataset_urn(source, "ok-proj", "gone_ds"),
    }
    assert source.report.stale_removal_kept_entities == 3


def test_run_fails_when_no_project_could_be_read(tmp_path: Path) -> None:
    def last_urns(source: BigqueryV2Source) -> List[str]:
        return [
            _table_urn("ok-proj.ds_a.events"),
            _table_urn("off-proj.ds_b.events"),
        ]

    source, soft_deleted = _run(
        tmp_path, last_urns, datasets={}, unreadable_datasets=set()
    )

    failures = [
        f
        for f in source.report.failures
        if f.title == "No BigQuery dataset could be read"
    ]
    assert len(failures) == 1
    assert "off-proj, ok-proj" in str(failures[0].context)
    assert soft_deleted == set()


def test_run_fails_when_every_dataset_is_unreadable(tmp_path: Path) -> None:
    def last_urns(source: BigqueryV2Source) -> List[str]:
        return [_table_urn("ok-proj.ds_a.events"), _table_urn("ok-proj.ds_b.events")]

    source, soft_deleted = _run(
        tmp_path,
        last_urns,
        datasets={"ok-proj": ["ds_a", "ds_b"], "off-proj": []},
        unreadable_datasets={("ok-proj", "ds_a"), ("ok-proj", "ds_b")},
    )

    failures = [
        f
        for f in source.report.failures
        if f.title == "No BigQuery dataset could be read"
    ]
    assert len(failures) == 1
    assert "ok-proj.ds_a, ok-proj.ds_b" in str(failures[0].context)
    assert soft_deleted == set()


def test_unreadable_checkpoint_keeps_the_failure(tmp_path: Path) -> None:
    def last_urns(source: BigqueryV2Source) -> List[str]:
        return [_table_urn("off-proj.ds_b.events"), _table_urn("ok-proj.ds_a.gone")]

    source, soft_deleted = _run(
        tmp_path,
        last_urns,
        datasets={"ok-proj": ["ds_a"]},
        unreadable_datasets=set(),
        last_state_error=ConnectionError("state store unreachable"),
    )

    assert "Unable to get datasets for project" in {
        f.title for f in source.report.failures
    }
    assert soft_deleted == set()


def test_domain_scoped_project_is_kept(tmp_path: Path) -> None:
    off_proj = "example.com:off-proj"

    def last_urns(source: BigqueryV2Source) -> List[str]:
        return [
            _table_urn(f"{off_proj}.ds_a.events"),
            _project_urn(source, off_proj),
            _dataset_urn(source, off_proj, "ds_a"),
            _table_urn("ok-proj.ds_c.gone"),
        ]

    source, soft_deleted = _run(
        tmp_path,
        last_urns,
        datasets={"ok-proj": ["ds_d"]},
        unreadable_datasets=set(),
        project_ids=("ok-proj", off_proj),
    )

    assert not source.report.failures
    assert soft_deleted == {_table_urn("ok-proj.ds_c.gone")}


def test_dataset_of_domain_scoped_project_is_kept(tmp_path: Path) -> None:
    ok_proj = "example.com:ok-proj"

    def last_urns(source: BigqueryV2Source) -> List[str]:
        return [
            _table_urn(f"{ok_proj}.broken.events"),
            _dataset_urn(source, ok_proj, "broken"),
            _table_urn(f"{ok_proj}.good.gone"),
        ]

    source, soft_deleted = _run(
        tmp_path,
        last_urns,
        datasets={ok_proj: ["broken", "good"]},
        unreadable_datasets={(ok_proj, "broken")},
        project_ids=(ok_proj,),
    )

    assert not source.report.failures
    assert soft_deleted == {_table_urn(f"{ok_proj}.good.gone")}

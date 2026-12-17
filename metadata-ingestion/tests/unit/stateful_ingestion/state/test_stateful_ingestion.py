import pathlib
import time
from dataclasses import dataclass, field as dataclass_field
from typing import Any, Callable, Dict, Iterable, List, Optional, cast
from unittest import mock

import pydantic
import pytest
import time_machine
from pydantic import Field

import datahub.ingestion.source
from datahub.api.entities.dataprocess.dataprocess_instance import DataProcessInstance
from datahub.configuration.common import AllowDenyPattern
from datahub.configuration.source_common import DatasetSourceConfigMixin
from datahub.emitter.mce_builder import DEFAULT_ENV
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stale_removal_keeps import (
    KeepMatcherError,
    StaleRemovalKeeps,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulIngestionSourceBase,
    StateProviderWrapper,
)
from datahub.metadata.com.linkedin.pegasus2avro.dataprocess import (
    DataProcessInstanceProperties,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DataPlatformInstanceClass,
    StatusClass,
)
from datahub.metadata.urns import DataPlatformUrn, QueryUrn
from datahub.testing import mce_helpers
from datahub.utilities.urns.dataset_urn import DatasetUrn
from tests.test_helpers.state_helpers import (
    get_current_checkpoint_from_pipeline,
    validate_all_providers_have_committed_successfully,
)

FROZEN_TIME = "2020-04-14 07:00:00"

dummy_datasets: List = ["dummy_dataset1", "dummy_dataset2", "dummy_dataset3"]


@dataclass
class DummySourceReport(StaleEntityRemovalSourceReport):
    datasets_scanned: int = 0
    filtered_datasets: List[str] = dataclass_field(default_factory=list)

    def report_datasets_scanned(self, count: int = 1) -> None:
        self.datasets_scanned += count

    def report_datasets_dropped(self, model: str) -> None:
        self.filtered_datasets.append(model)


class DummySourceConfig(StatefulIngestionConfigBase, DatasetSourceConfigMixin):
    dataset_patterns: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for datasets to filter in ingestion.",
    )
    # Configuration for stateful ingestion
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = pydantic.Field(
        default=None, description="Dummy source Ingestion Config."
    )
    report_failure: bool = Field(
        default=False,
        description="Should this dummy source report a failure.",
    )
    keep_from_stale_removal: List[str] = Field(
        default=[],
        description="Datasets this dummy source skips and keeps from stale removal.",
    )
    keep_with_broken_matcher: Optional[str] = Field(
        default=None,
        description="A dataset this dummy source skips, kept by a matcher that raises.",
    )
    dpi_id_to_ingest: Optional[str] = Field(
        default=None,
        description="Data process instance id to ingest.",
    )
    query_id_to_ingest: Optional[str] = Field(
        default=None, description="Query id to ingest"
    )


class DummySource(StatefulIngestionSourceBase):
    """
    This is dummy source which only extract dummy datasets
    """

    source_config: DummySourceConfig
    reporter: DummySourceReport

    def __init__(self, config: DummySourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.source_config = config
        self.reporter = DummySourceReport()

    @classmethod
    def create(cls, config_dict, ctx):
        config = DummySourceConfig.model_validate(config_dict)
        return cls(config, ctx)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        for dataset in dummy_datasets:
            if not self.source_config.dataset_patterns.allowed(dataset):
                self.reporter.report_datasets_dropped(dataset)
                continue
            else:
                self.reporter.report_datasets_scanned()
            dataset_urn = DatasetUrn.create_from_ids(
                platform_id="postgres",
                table_name=dataset,
                env=DEFAULT_ENV,
            )
            yield MetadataChangeProposalWrapper(
                entityUrn=str(dataset_urn),
                aspect=StatusClass(removed=False),
            ).as_workunit()

        if self.source_config.dpi_id_to_ingest:
            dpi = DataProcessInstance(
                id=self.source_config.dpi_id_to_ingest,
                orchestrator="dummy",
            )

            yield MetadataChangeProposalWrapper(
                entityUrn=str(dpi.urn),
                aspect=DataProcessInstanceProperties(
                    name=dpi.id,
                    created=AuditStampClass(
                        time=int(time.time() * 1000),
                        actor="urn:li:corpuser:datahub",
                    ),
                    type=dpi.type,
                ),
            ).as_workunit()

        if self.source_config.query_id_to_ingest:
            yield MetadataChangeProposalWrapper(
                entityUrn=QueryUrn(self.source_config.query_id_to_ingest).urn(),
                aspect=DataPlatformInstanceClass(
                    platform=DataPlatformUrn("bigquery").urn()
                ),
            ).as_workunit()

        if self.source_config.report_failure:
            self.reporter.failure("Dummy error", "Error")
        for kept in self.source_config.keep_from_stale_removal:
            self.reporter.warning("Skipped a dataset", kept)
            self.state_provider.keep_from_stale_removal(kept, _dataset_matcher(kept))
        if self.source_config.keep_with_broken_matcher:
            self.state_provider.keep_from_stale_removal(
                self.source_config.keep_with_broken_matcher, _raise
            )

    def get_report(self) -> SourceReport:
        return self.reporter


def _dataset_matcher(dataset: str) -> Callable[[str], bool]:
    return lambda urn: f",{dataset}," in urn


@pytest.fixture(scope="module")
def mock_generic_checkpoint_state():
    with mock.patch(
        "datahub.ingestion.source.state.entity_removal_state.GenericCheckpointState"
    ) as mock_checkpoint_state:
        checkpoint_state = mock_checkpoint_state.return_value
        checkpoint_state.serde.return_value = "utf-8"
        yield mock_checkpoint_state


@time_machine.travel(FROZEN_TIME, tick=False)
def test_stateful_ingestion(pytestconfig, tmp_path, mock_time):
    # test stateful ingestion using dummy source
    state_file_name: str = "checkpoint_state_mces.json"
    golden_state_file_name: str = "golden_test_checkpoint_state.json"
    golden_state_file_name_after_deleted: str = (
        "golden_test_checkpoint_state_after_deleted.json"
    )
    output_file_name: str = "dummy_mces.json"
    golden_file_name: str = "golden_test_stateful_ingestion.json"
    output_file_name_after_deleted: str = "dummy_mces_stateful_after_deleted.json"
    golden_file_name_after_deleted: str = (
        "golden_test_stateful_ingestion_after_deleted.json"
    )

    test_resources_dir = pytestconfig.rootpath / "tests/unit/stateful_ingestion/state"

    base_pipeline_config = {
        "run_id": "dummy-test-stateful-ingestion",
        "pipeline_name": "dummy_stateful",
        "source": {
            "type": "tests.unit.stateful_ingestion.state.test_stateful_ingestion.DummySource",
            "config": {
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "fail_safe_threshold": 100,
                    "state_provider": {
                        "type": "file",
                        "config": {
                            "filename": f"{tmp_path}/{state_file_name}",
                        },
                    },
                },
                "dpi_id_to_ingest": "job1",
                "query_id_to_ingest": "query1",
            },
        },
        "sink": {
            "type": "file",
            "config": {},
        },
    }

    with (
        mock.patch(
            "datahub.ingestion.source.state.stale_entity_removal_handler.StaleEntityRemovalHandler._get_state_obj"
        ) as mock_state,
        mock.patch(
            "datahub.ingestion.source.state.stale_entity_removal_handler.STATEFUL_INGESTION_IGNORED_ENTITY_TYPES",
            {},
            # Second mock is to imitate earlier behavior where entity type check was not present when adding entity to state
        ),
    ):
        mock_state.return_value = GenericCheckpointState(serde="utf-8")
        pipeline_run1 = None
        pipeline_run1_config: Dict[str, Dict[str, Dict[str, Any]]] = dict(  # type: ignore
            base_pipeline_config  # type: ignore
        )
        pipeline_run1_config["sink"]["config"]["filename"] = (
            f"{tmp_path}/{output_file_name}"
        )
        pipeline_run1 = Pipeline.create(pipeline_run1_config)
        pipeline_run1.run()
        pipeline_run1.raise_from_status()
        pipeline_run1.pretty_print_summary()

        # validate both dummy source mces and checkpoint state mces files
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / output_file_name,
            golden_path=f"{test_resources_dir}/{golden_file_name}",
        )
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / state_file_name,
            golden_path=f"{test_resources_dir}/{golden_state_file_name}",
        )
        checkpoint1 = get_current_checkpoint_from_pipeline(pipeline_run1)
        assert checkpoint1
        assert checkpoint1.state

    with mock.patch(
        "datahub.ingestion.source.state.stale_entity_removal_handler.StaleEntityRemovalHandler._get_state_obj"
    ) as mock_state:
        mock_state.return_value = GenericCheckpointState(serde="utf-8")
        pipeline_run2 = None
        pipeline_run2_config: Dict[str, Dict[str, Dict[str, Any]]] = dict(
            base_pipeline_config  # type: ignore
        )
        pipeline_run2_config["source"]["config"]["dataset_patterns"] = {
            "allow": ["dummy_dataset1", "dummy_dataset2"],
        }
        pipeline_run2_config["source"]["config"]["dpi_id_to_ingest"] = "job2"
        pipeline_run2_config["source"]["config"]["query_id_to_ingest"] = "query2"

        pipeline_run2_config["sink"]["config"]["filename"] = (
            f"{tmp_path}/{output_file_name_after_deleted}"
        )
        pipeline_run2 = Pipeline.create(pipeline_run2_config)
        pipeline_run2.run()
        pipeline_run2.raise_from_status()
        pipeline_run2.pretty_print_summary()

        # validate both updated dummy source mces and checkpoint state mces files after deleting dataset
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / output_file_name_after_deleted,
            golden_path=f"{test_resources_dir}/{golden_file_name_after_deleted}",
        )
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / state_file_name,
            golden_path=f"{test_resources_dir}/{golden_state_file_name_after_deleted}",
        )
        checkpoint2 = get_current_checkpoint_from_pipeline(pipeline_run2)
        assert checkpoint2
        assert checkpoint2.state

        # Validate that all providers have committed successfully.
        validate_all_providers_have_committed_successfully(
            pipeline=pipeline_run1, expected_providers=1
        )
        validate_all_providers_have_committed_successfully(
            pipeline=pipeline_run2, expected_providers=1
        )

        # Perform all assertions on the states. The deleted table should not be
        # part of the second state
        state1 = cast(GenericCheckpointState, checkpoint1.state)
        state2 = cast(GenericCheckpointState, checkpoint2.state)

        difference_dataset_urns = list(
            state1.get_urns_not_in(type="dataset", other_checkpoint_state=state2)
        )
        # the difference in dataset urns is the dataset which is not allowed to ingest
        assert len(difference_dataset_urns) == 1
        deleted_dataset_urns: List[str] = [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,dummy_dataset3,PROD)",
        ]
        assert sorted(deleted_dataset_urns) == sorted(difference_dataset_urns)

        report = pipeline_run2.source.get_report()
        assert isinstance(report, StaleEntityRemovalSourceReport)
        # assert report last ingestion state non_deletable entity urns
        non_deletable_urns: List[str] = [
            "urn:li:dataProcessInstance:478810e859f870a54f72c681f41af619",
            "urn:li:query:query1",
        ]
        assert sorted(non_deletable_urns) == sorted(
            report.last_state_non_deletable_entities
        )

        # Verify per-entity-type deletion summary
        summary = report.entity_type_deletion_summary
        # dataset: 3 in previous (run 1), 2 in current (run 2), 1 actually soft-deleted
        assert summary["dataset"].previous_checkpoint_count == 3
        assert summary["dataset"].current_checkpoint_count == 2
        assert summary["dataset"].soft_deleted_count == 1
        # DPI and query were in previous state (run 1 mocked ignored types)
        # but are non-deletable, so soft_deleted_count should be 0
        assert summary["dataProcessInstance"].soft_deleted_count == 0
        assert summary["query"].soft_deleted_count == 0


@time_machine.travel(FROZEN_TIME, tick=False)
def test_stateful_ingestion_failure(pytestconfig, tmp_path, mock_time):
    # test stateful ingestion using dummy source with pipeline execution failed in second ingestion
    state_file_name: str = "checkpoint_state_mces_failure.json"
    golden_state_file_name: str = "golden_test_checkpoint_state_failure.json"
    golden_state_file_name_after_deleted: str = (
        "golden_test_checkpoint_state_after_deleted_failure.json"
    )
    output_file_name: str = "dummy_mces_failure.json"
    golden_file_name: str = "golden_test_stateful_ingestion_failure.json"
    output_file_name_after_deleted: str = (
        "dummy_mces_stateful_after_deleted_failure.json"
    )
    golden_file_name_after_deleted: str = (
        "golden_test_stateful_ingestion_after_deleted_failure.json"
    )

    test_resources_dir = pytestconfig.rootpath / "tests/unit/stateful_ingestion/state"

    base_pipeline_config = {
        "run_id": "dummy-test-stateful-ingestion",
        "pipeline_name": "dummy_stateful",
        "source": {
            "type": "tests.unit.stateful_ingestion.state.test_stateful_ingestion.DummySource",
            "config": {
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "state_provider": {
                        "type": "file",
                        "config": {
                            "filename": f"{tmp_path}/{state_file_name}",
                        },
                    },
                },
            },
        },
        "sink": {
            "type": "file",
            "config": {},
        },
    }

    with mock.patch(
        "datahub.ingestion.source.state.stale_entity_removal_handler.StaleEntityRemovalHandler._get_state_obj"
    ) as mock_state:
        mock_state.return_value = GenericCheckpointState(serde="utf-8")
        pipeline_run1 = None
        pipeline_run1_config: Dict[str, Dict[str, Dict[str, Any]]] = dict(  # type: ignore
            base_pipeline_config  # type: ignore
        )
        pipeline_run1_config["sink"]["config"]["filename"] = (
            f"{tmp_path}/{output_file_name}"
        )
        pipeline_run1 = Pipeline.create(pipeline_run1_config)
        pipeline_run1.run()
        pipeline_run1.raise_from_status()
        pipeline_run1.pretty_print_summary()

        # validate both dummy source mces and checkpoint state mces files
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / output_file_name,
            golden_path=f"{test_resources_dir}/{golden_file_name}",
        )
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / state_file_name,
            golden_path=f"{test_resources_dir}/{golden_state_file_name}",
        )
        checkpoint1 = get_current_checkpoint_from_pipeline(pipeline_run1)
        assert checkpoint1
        assert checkpoint1.state

    with mock.patch(
        "datahub.ingestion.source.state.stale_entity_removal_handler.StaleEntityRemovalHandler._get_state_obj"
    ) as mock_state:
        mock_state.return_value = GenericCheckpointState(serde="utf-8")
        pipeline_run2 = None
        pipeline_run2_config: Dict[str, Dict[str, Dict[str, Any]]] = dict(
            base_pipeline_config  # type: ignore
        )
        pipeline_run2_config["source"]["config"]["dataset_patterns"] = {
            "allow": ["dummy_dataset1", "dummy_dataset2"],
        }
        pipeline_run2_config["source"]["config"]["report_failure"] = True
        pipeline_run2_config["sink"]["config"]["filename"] = (
            f"{tmp_path}/{output_file_name_after_deleted}"
        )
        pipeline_run2 = Pipeline.create(pipeline_run2_config)
        pipeline_run2.run()
        pipeline_run2.pretty_print_summary()

        # validate both updated dummy source mces and checkpoint state mces files after deleting dataset
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / output_file_name_after_deleted,
            golden_path=f"{test_resources_dir}/{golden_file_name_after_deleted}",
        )
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=tmp_path / state_file_name,
            golden_path=f"{test_resources_dir}/{golden_state_file_name_after_deleted}",
        )
        checkpoint2 = get_current_checkpoint_from_pipeline(pipeline_run2)
        assert checkpoint2
        assert checkpoint2.state

        # Validate that all providers have committed successfully.
        validate_all_providers_have_committed_successfully(
            pipeline=pipeline_run1, expected_providers=1
        )
        validate_all_providers_have_committed_successfully(
            pipeline=pipeline_run2, expected_providers=1
        )

        # Perform assertions on the states. The deleted table should be
        # still part of the second state as pipeline run failed
        state1 = cast(GenericCheckpointState, checkpoint1.state)
        state2 = cast(GenericCheckpointState, checkpoint2.state)
        assert state1 == state2

        # Summary should still be computed even when deletions are skipped
        report2 = pipeline_run2.source.get_report()
        assert isinstance(report2, StaleEntityRemovalSourceReport)
        failure_summary = report2.entity_type_deletion_summary
        assert failure_summary["dataset"].previous_checkpoint_count == 3
        assert failure_summary["dataset"].current_checkpoint_count == 2
        # No actual deletions because source reported failure
        assert failure_summary["dataset"].soft_deleted_count == 0


def _run_kept_pipeline(
    tmp_path: Any, fail_safe_threshold: float, config_overrides: Dict[str, Any]
) -> Pipeline:
    config: Dict[str, Any] = {
        "run_id": "dummy-test-kept-from-stale-removal",
        "pipeline_name": "dummy_stateful_kept",
        "source": {
            "type": "tests.unit.stateful_ingestion.state.test_stateful_ingestion.DummySource",
            "config": {
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "fail_safe_threshold": fail_safe_threshold,
                    "state_provider": {
                        "type": "file",
                        "config": {"filename": f"{tmp_path}/state.json"},
                    },
                },
                **config_overrides,
            },
        },
        "sink": {"type": "file", "config": {"filename": f"{tmp_path}/out.json"}},
    }
    with mock.patch(
        "datahub.ingestion.source.state.stale_entity_removal_handler.StaleEntityRemovalHandler._get_state_obj"
    ) as mock_state:
        mock_state.return_value = GenericCheckpointState(serde="utf-8")
        pipeline = Pipeline.create(config)
        pipeline.run()
    return pipeline


_KEPT_WARNING = "Kept entities the source skipped from stale entity removal"


def _report(pipeline: Pipeline) -> StaleEntityRemovalSourceReport:
    report = pipeline.source.get_report()
    assert isinstance(report, StaleEntityRemovalSourceReport)
    return report


def _state_urns(pipeline: Pipeline) -> List[str]:
    checkpoint = get_current_checkpoint_from_pipeline(pipeline)
    assert checkpoint
    return cast(GenericCheckpointState, checkpoint.state).urns


def test_kept_entities_survive_stale_removal_until_they_are_really_gone(
    tmp_path, mock_time
):
    _run_kept_pipeline(tmp_path, 100.0, {})
    # dummy_dataset2 was skipped and is kept; dummy_dataset3 is really gone.
    pipeline2 = _run_kept_pipeline(
        tmp_path,
        100.0,
        {
            "dataset_patterns": {"allow": ["dummy_dataset1"]},
            "keep_from_stale_removal": ["dummy_dataset2"],
        },
    )

    assert not pipeline2.has_failures()
    report2 = _report(pipeline2)
    assert report2.stale_removal_kept_entities == 1
    deleted = list(report2.soft_deleted_stale_entities)
    assert len(deleted) == 1 and ",dummy_dataset3," in deleted[0]
    assert any(",dummy_dataset2," in urn for urn in _state_urns(pipeline2))
    assert _KEPT_WARNING in [w.title for w in report2.warnings]

    # Once dummy_dataset2 is read again and is gone, it is removed.
    pipeline3 = _run_kept_pipeline(
        tmp_path, 100.0, {"dataset_patterns": {"allow": ["dummy_dataset1"]}}
    )
    deleted = list(_report(pipeline3).soft_deleted_stale_entities)
    assert len(deleted) == 1 and ",dummy_dataset2," in deleted[0]


def test_kept_entities_do_not_trip_the_fail_safe_threshold(tmp_path, mock_time):
    _run_kept_pipeline(tmp_path, 50.0, {})
    # Without the keep, two of three datasets missing would exceed the threshold.
    pipeline2 = _run_kept_pipeline(
        tmp_path,
        50.0,
        {
            "dataset_patterns": {"allow": ["dummy_dataset1"]},
            "keep_from_stale_removal": ["dummy_dataset2", "dummy_dataset3"],
        },
    )

    assert not pipeline2.has_failures()
    report2 = _report(pipeline2)
    assert report2.stale_removal_kept_entities == 2
    assert not report2.soft_deleted_stale_entities


def test_an_emitted_entity_under_a_kept_scope_is_not_counted_as_kept(
    tmp_path, mock_time
):
    _run_kept_pipeline(tmp_path, 100.0, {})
    pipeline2 = _run_kept_pipeline(
        tmp_path,
        100.0,
        {
            "dataset_patterns": {"allow": ["dummy_dataset1"]},
            "keep_from_stale_removal": ["dummy_dataset1", "dummy_dataset2"],
        },
    )

    report2 = _report(pipeline2)
    assert report2.stale_removal_kept_entities == 1
    state_urns = _state_urns(pipeline2)
    assert len(state_urns) == 2
    assert len([u for u in state_urns if ",dummy_dataset1," in u]) == 1


def test_no_kept_entities_means_no_kept_warning(tmp_path, mock_time):
    _run_kept_pipeline(tmp_path, 100.0, {})
    pipeline2 = _run_kept_pipeline(
        tmp_path, 100.0, {"keep_from_stale_removal": ["dummy_dataset2"]}
    )

    report2 = _report(pipeline2)
    assert report2.stale_removal_kept_entities == 0
    assert _KEPT_WARNING not in [w.title for w in report2.warnings]


def test_a_run_that_skipped_everything_still_hits_the_no_metadata_fail_safe(
    tmp_path, mock_time
):
    _run_kept_pipeline(tmp_path, 100.0, {})
    pipeline2 = _run_kept_pipeline(
        tmp_path,
        100.0,
        {
            "dataset_patterns": {"deny": [".*"]},
            "keep_from_stale_removal": dummy_datasets,
        },
    )

    assert pipeline2.has_failures()
    assert _report(pipeline2).events_produced == 0
    assert not _report(pipeline2).soft_deleted_stale_entities
    assert len(_state_urns(pipeline2)) == 3


def _raise(urn: str) -> bool:
    raise ValueError("cannot parse")


def test_a_broken_keep_matcher_stops_the_selection() -> None:
    keeps = StaleRemovalKeeps()
    calls: List[str] = []

    def broken(urn: str) -> bool:
        calls.append(urn)
        return _raise(urn)

    keeps.add("first", lambda urn: urn == "urn:li:corpuser:user1")
    keeps.add("s3://bkt/data", broken)
    with pytest.raises(KeepMatcherError) as raised:
        keeps.select(
            ["urn:li:corpuser:user1", "urn:li:corpuser:user2", "urn:li:corpuser:user3"]
        )

    assert calls == ["urn:li:corpuser:user2"]
    assert (raised.value.scope, raised.value.urn) == (
        "s3://bkt/data",
        "urn:li:corpuser:user2",
    )


def test_a_broken_keep_matcher_fails_the_run_and_deletes_nothing(tmp_path, mock_time):
    _run_kept_pipeline(tmp_path, 100.0, {})
    # dummy_dataset3 would be soft-deleted if the broken matcher only warned.
    pipeline2 = _run_kept_pipeline(
        tmp_path,
        100.0,
        {
            "dataset_patterns": {"allow": ["dummy_dataset1"]},
            "keep_with_broken_matcher": "dummy_dataset2",
        },
    )

    report2 = _report(pipeline2)
    assert "Could not check entities against a skipped scope" in [
        f.title for f in report2.failures
    ]
    assert not report2.soft_deleted_stale_entities
    assert len(_state_urns(pipeline2)) == 3


def test_kept_entities_do_not_hide_a_large_drop_in_what_was_read(tmp_path, mock_time):
    _run_kept_pipeline(tmp_path, 40.0, {})
    # Of the datasets read, one of two is gone (50%). Counting the kept dataset
    # on both sides would make that one of three (33%), under the threshold.
    pipeline2 = _run_kept_pipeline(
        tmp_path,
        40.0,
        {
            "dataset_patterns": {"allow": ["dummy_dataset1"]},
            "keep_from_stale_removal": ["dummy_dataset2"],
        },
    )

    report2 = _report(pipeline2)
    assert pipeline2.has_failures()
    assert not report2.soft_deleted_stale_entities
    assert report2.stale_removal_kept_entities == 0
    assert _KEPT_WARNING not in [w.title for w in report2.warnings]
    assert len(_state_urns(pipeline2)) == 3


def test_keeps_do_not_run_when_a_failure_copies_the_whole_state(tmp_path, mock_time):
    _run_kept_pipeline(tmp_path, 100.0, {})
    pipeline2 = _run_kept_pipeline(
        tmp_path,
        100.0,
        {
            "dataset_patterns": {"allow": ["dummy_dataset1"]},
            "keep_from_stale_removal": ["dummy_dataset2"],
            "report_failure": True,
        },
    )

    report2 = _report(pipeline2)
    assert report2.stale_removal_kept_entities == 0
    assert _KEPT_WARNING not in [w.title for w in report2.warnings]
    assert not report2.soft_deleted_stale_entities
    assert len(_state_urns(pipeline2)) == 3


def _stale_removal_run(
    report: StaleEntityRemovalSourceReport,
    keeps: StaleRemovalKeeps,
    previous_urns: List[str],
) -> GenericCheckpointState:
    """One stale-removal run against `report` that emitted nothing new."""
    current = GenericCheckpointState()
    state_provider = mock.Mock()
    state_provider.is_stateful_ingestion_configured.return_value = True
    state_provider.stale_removal_keeps = keeps
    state_provider.get_current_checkpoint.return_value = mock.Mock(state=current)
    state_provider.get_last_checkpoint.return_value = mock.Mock(
        state=GenericCheckpointState(urns=previous_urns)
    )
    handler = StaleEntityRemovalHandler(
        state_provider=state_provider,
        report=report,
        config=mock.Mock(
            stateful_ingestion=StatefulStaleMetadataRemovalConfig(enabled=True)
        ),
        state_type_class=GenericCheckpointState,
        pipeline_name="pipeline",
        run_id="run",
    )
    list(handler.gen_removed_entity_workunits())
    return current


def _dataset_urn(name: str) -> str:
    return str(DatasetUrn.create_from_ids("dummy", name, DEFAULT_ENV))


def _report_with_events() -> StaleEntityRemovalSourceReport:
    report = StaleEntityRemovalSourceReport()
    report.events_produced = 1
    return report


def test_kept_entities_are_counted_per_stale_removal_run() -> None:
    # One report serves several stale-removal runs when a source keeps one
    # checkpoint per workspace; each run's warning must count only its own keeps.
    report = _report_with_events()
    keeps = StaleRemovalKeeps()
    keeps.add("everything", lambda urn: True)

    for workspace in ["ws_a", "ws_b"]:
        current = _stale_removal_run(report, keeps, [_dataset_urn(workspace)])
        assert current.urns == [_dataset_urn(workspace)]

    assert report.stale_removal_kept_entities == 2
    assert list(report.stale_removal_kept_scopes) == ["everything"]
    [warning] = [w for w in report.warnings if w.title == _KEPT_WARNING]
    assert [context.split()[0] for context in warning.context] == ["1", "1"]


def test_kept_warning_says_how_many_scopes_were_not_listed() -> None:
    report = _report_with_events()
    keeps = StaleRemovalKeeps()
    for index in range(12):
        keeps.add(f"scope_{index}", lambda urn: True)
    keeps.add("scope_0", lambda urn: True)

    _stale_removal_run(report, keeps, [_dataset_urn("kept")])

    [warning] = [w for w in report.warnings if w.title == _KEPT_WARNING]
    [context] = warning.context
    assert context.endswith("and 2 more")


def test_exact_urn_keeps_keep_only_listed_urns_from_the_last_run() -> None:
    report = _report_with_events()
    keeps = StaleRemovalKeeps()
    kept, never_ingested = _dataset_urn("kept"), _dataset_urn("never_ingested")
    keeps.add_urns("one table", [kept, never_ingested])

    current = _stale_removal_run(report, keeps, [kept])

    # A listed URN the last run never had is not tracked: soft-deleting it later
    # would create an empty entity.
    assert current.urns == [kept]
    assert report.stale_removal_kept_entities == 1
    assert list(report.stale_removal_kept_scopes) == ["one table"]


def test_a_matcher_passed_for_many_scopes_is_asked_once_per_urn() -> None:
    keeps = StaleRemovalKeeps()
    matcher = mock.Mock(return_value=False)
    for scope in ["folder_a", "folder_b", "folder_c"]:
        keeps.add(scope, matcher)

    keeps.select([_dataset_urn("t1"), _dataset_urn("t2")])

    assert matcher.call_count == 2
    assert keeps.scopes == ["folder_a", "folder_b", "folder_c"]


def _state_provider_with_stale_removal(
    remove_stale_metadata: bool = True,
) -> StateProviderWrapper:
    state_provider = StateProviderWrapper(None, PipelineContext(run_id="run"))
    # Configured as stateful without a real checkpoint store.
    state_provider.is_stateful_ingestion_configured = mock.Mock(  # type: ignore[method-assign]
        return_value=True
    )
    StaleEntityRemovalHandler(
        state_provider=state_provider,
        report=StaleEntityRemovalSourceReport(),
        config=mock.Mock(
            stateful_ingestion=StatefulStaleMetadataRemovalConfig(
                enabled=True, remove_stale_metadata=remove_stale_metadata
            )
        ),
        state_type_class=GenericCheckpointState,
        pipeline_name="pipeline",
        run_id="run",
        platform="dummy",
    )
    return state_provider


def test_previous_stale_urns_reads_the_handlers_current_job() -> None:
    state_provider = _state_provider_with_stale_removal()
    [handler] = state_provider._stale_removal_handlers
    urns_by_job = {
        "dummy_stale_entity_removal_ws_a": [_dataset_urn("a")],
        "dummy_stale_entity_removal_ws_b": [_dataset_urn("b")],
    }
    state_provider.get_last_checkpoint = mock.Mock(  # type: ignore[method-assign]
        side_effect=lambda job_id, _: mock.Mock(
            state=GenericCheckpointState(urns=urns_by_job[job_id])
        )
    )

    handler.set_job_id("ws_a")
    assert state_provider.previous_stale_urns() == {_dataset_urn("a")}
    handler.set_job_id("ws_b")
    assert state_provider.previous_stale_urns() == {_dataset_urn("b")}
    handler.set_job_id("ws_a")
    assert state_provider.previous_stale_urns() == {_dataset_urn("a")}
    # Each checkpoint is read once.
    assert state_provider.get_last_checkpoint.call_count == 2


def test_a_keep_registered_after_stale_removal_ran_fails_the_run() -> None:
    state_provider = _state_provider_with_stale_removal()
    [handler] = state_provider._stale_removal_handlers
    state_provider.get_last_checkpoint = mock.Mock(  # type: ignore[method-assign]
        return_value=mock.Mock(state=GenericCheckpointState(urns=[_dataset_urn("a")]))
    )
    state_provider.get_current_checkpoint = mock.Mock(  # type: ignore[method-assign]
        return_value=mock.Mock(state=GenericCheckpointState())
    )
    handler.report.events_produced = 1

    state_provider.keep_from_stale_removal("before", urns=[_dataset_urn("a")])
    list(handler.gen_removed_entity_workunits())
    assert not handler.report.failures

    state_provider.keep_from_stale_removal("too late", urns=[_dataset_urn("a")])
    assert len(handler.report.failures) == 1

    # The next checkpoint's stale removal has not run yet, so its keeps are on time.
    handler.set_job_id("ws_b")
    state_provider.keep_from_stale_removal("next job", urns=[_dataset_urn("a")])
    assert len(handler.report.failures) == 1


def test_sources_never_write_to_the_stale_removal_handler() -> None:
    # Sources record entities through `state_provider.record_as_emitted` or keep
    # them through `keep_from_stale_removal`, so every write goes through one place.
    source_dir = pathlib.Path(datahub.ingestion.source.__file__).parent
    offenders = [
        str(path.relative_to(source_dir))
        for path in source_dir.rglob("*.py")
        if path.parent.name != "state"
        and ".add_entity_to_state(" in path.read_text(encoding="utf-8")
    ]
    assert offenders == []


def test_previous_stale_urns_is_none_when_stale_removal_is_off() -> None:
    state_provider = _state_provider_with_stale_removal(remove_stale_metadata=False)
    state_provider.get_last_checkpoint = mock.Mock()  # type: ignore[method-assign]

    assert state_provider.previous_stale_urns() is None
    state_provider.get_last_checkpoint.assert_not_called()


def test_previous_stale_urns_before_the_handler_exists_raises() -> None:
    # Answering "nothing" here would let a source read an empty previous run
    # and treat every entity as new.
    state_provider = StateProviderWrapper(None, PipelineContext(run_id="run"))
    state_provider.is_stateful_ingestion_configured = mock.Mock(  # type: ignore[method-assign]
        return_value=True
    )

    with pytest.raises(ValueError):
        state_provider.previous_stale_urns()


def test_build_checkpoint_comparison() -> None:
    """Verify checkpoint comparison groups counts by entity type correctly."""
    last_state = GenericCheckpointState(serde="utf-8")
    last_state.add_checkpoint_urn(
        type="", urn="urn:li:dataset:(urn:li:dataPlatform:postgres,t1,PROD)"
    )
    last_state.add_checkpoint_urn(
        type="", urn="urn:li:dataset:(urn:li:dataPlatform:postgres,t2,PROD)"
    )
    last_state.add_checkpoint_urn(type="", urn="urn:li:corpuser:user1")

    cur_state = GenericCheckpointState(serde="utf-8")
    cur_state.add_checkpoint_urn(
        type="", urn="urn:li:dataset:(urn:li:dataPlatform:postgres,t1,PROD)"
    )
    cur_state.add_checkpoint_urn(type="", urn="urn:li:container:c1")

    summary = StaleEntityRemovalHandler._build_checkpoint_comparison(
        last_state, cur_state
    )

    # dataset: 2 previous, 1 current (t2 disappeared)
    assert summary["dataset"].previous_checkpoint_count == 2
    assert summary["dataset"].current_checkpoint_count == 1
    # corpuser: only in previous
    assert summary["corpuser"].previous_checkpoint_count == 1
    assert summary["corpuser"].current_checkpoint_count == 0
    # container: only in current
    assert summary["container"].previous_checkpoint_count == 0
    assert summary["container"].current_checkpoint_count == 1
    # soft_deleted_count is 0 everywhere — only set during actual deletion loop
    assert all(s.soft_deleted_count == 0 for s in summary.values())

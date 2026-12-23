import json
import threading
import tracemalloc
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import (
    Any,
    Callable,
    ContextManager,
    Dict,
    Generator,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
    cast,
)
from unittest.mock import MagicMock, patch

import google.cloud.aiplatform as aiplatform
import pytest
from google.api_core.exceptions import (
    NotFound,
    PermissionDenied,
    RetryError,
    ServiceUnavailable,
)
from google.auth.credentials import AnonymousCredentials
from google.cloud.aiplatform_v1.types import Artifact, Event, LineageSubgraph

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import Source
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_builder import VertexAIURIParser
from datahub.ingestion.source.vertexai.vertexai_config import VertexAIConfig
from datahub.ingestion.source.vertexai.vertexai_constants import (
    LINKS_LOST_ON_STOP,
    MODEL_OUTPUT_NO_VERSION_TITLE,
    REFUSALS_BEFORE_STOP,
    DetailCalls,
    ResourceTypes,
)
from datahub.ingestion.source.vertexai.vertexai_model_extractor import (
    VertexAIModelExtractor,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    HeldRuns,
    HeldTaskRun,
    ModelUsageTracker,
    PipelineRunRecord,
    RefRole,
    ScopeLinks,
    TaskRunRef,
    WrittenVersion,
)
from datahub.ingestion.source.vertexai.vertexai_pipeline_extractor import (
    VertexAIPipelineExtractor,
    _NewestModelOutput,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_scope import DetailReader, DetailResult
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAICheckpointState,
    VertexAIStateHandler,
)
from datahub.ingestion.source.vertexai.vertexai_training_extractor import (
    VertexAITrainingExtractor,
)
from datahub.metadata.schema_classes import (
    DataProcessInstanceInputClass,
    DataProcessInstanceOutputClass,
    DataProcessInstancePropertiesClass,
    MLModelGroupPropertiesClass,
    MLModelPropertiesClass,
)
from datahub.utilities.file_backed_collections import ConnectionWrapper
from tests.integration.vertexai.mock_vertexai import (
    MOCK_CREATE_TIME,
    MOCK_EXECUTION_CREATE_TIME,
    MOCK_UPDATE_TIME,
    PIPELINE_TASKS_FIXTURE_DIR,
    OnePagePager,
    StoredAspectsGraph,
    gen_mock_dataset,
    gen_mock_experiment,
    gen_mock_experiment_execution,
    gen_mock_experiment_run,
    gen_mock_links_model,
    gen_mock_metadata_artifact,
    gen_mock_model,
    gen_mock_training_automl_job,
    gen_mock_training_custom_job,
    run_model_links_world,
    sdk_model_class,
    serve_listings,
)

_TRAINING_MODULE = "datahub.ingestion.source.vertexai.vertexai_training_extractor"
_MODEL_MODULE = "datahub.ingestion.source.vertexai.vertexai_model_extractor"


def _throttled() -> RetryError:
    return RetryError("retries exhausted", cause=ServiceUnavailable("busy"))


def test_only_a_stopped_pipeline_lookup_holds_back_the_models() -> None:
    """Models are written whole, links included, so a stopped read that drops a
    model link must either rebuild it or hold the models back. A kept training
    job's links are rebuilt from its listing (the tests below), and experiment
    links are written on the execution, never on a model (the tripwire below).
    Only a pipeline's task details name the models its tasks use, so only its
    stop holds back."""
    assert {DetailCalls.PIPELINE_LOOKUP} == LINKS_LOST_ON_STOP


def _source(**overrides: object) -> VertexAISource:
    source = VertexAISource(
        ctx=PipelineContext(run_id="model-links"),
        config=VertexAIConfig.model_validate(
            {
                "project_ids": ["proj-one"],
                "regions": ["us-central1"],
                "include_models": True,
                "include_evaluations": False,
                "include_pipelines": False,
                "include_experiments": False,
                "use_ml_metadata_for_lineage": False,
                "extract_execution_metrics": False,
                **overrides,
            }
        ),
    )
    source._current_project_id = "proj-one"
    source._current_region = "us-central1"
    source.training_extractor._carry = MagicMock()
    source.model_extractor._carry = MagicMock()
    return source


def _automl_job(model_num: int, version: str, suffix: str = "") -> Any:
    job = gen_mock_training_automl_job()
    config = cast(MagicMock, job.to_dict).return_value
    # The SDK names a model by the last segment of its resource name.
    config["modelToUpload"]["name"] = (
        f"projects/123/locations/us-central1/models/"
        f"{gen_mock_model(model_num).name}{suffix}"
    )
    config["modelToUpload"]["versionId"] = version
    return job


# jobs, listed models, output model the lookup finds (None: deleted), datasets
_CASES: Dict[str, Tuple[Any, List[int], Optional[int], bool]] = {
    "automl": (lambda: _automl_job(1, "1"), [1], 1, True),
    "automl_version_2": (lambda: _automl_job(2, "2"), [2], 2, True),
    "automl_name_with_version": (lambda: _automl_job(1, "1", "@1"), [1], 1, True),
    "automl_unlisted_dataset": (lambda: _automl_job(1, "1"), [1], 1, False),
    "automl_model_deleted": (lambda: _automl_job(1, "1"), [], None, True),
    "automl_version_gone": (lambda: _automl_job(1, "3"), [1], 1, True),
    "custom": (gen_mock_training_custom_job, [1], None, True),
    "two_automl_jobs_one_version": (
        lambda: [_automl_job(1, "1"), _renamed(_automl_job(1, "1"), "automl-2")],
        [1],
        1,
        True,
    ),
}


def _renamed(job: Any, name: str) -> Any:
    job.name = name
    return job


def _run(case: str, lookup_stopped: bool) -> Tuple[Dict[str, Any], Set[str]]:
    """Training then the model step; returns the links on the written model
    versions and groups, and the URNs that got a lineage-only write."""
    make_job, models, output, datasets = _CASES[case]
    made = make_job()
    jobs = made if isinstance(made, list) else [made]
    source = _source()
    automl = "AutoML" in type(jobs[0]).__name__
    training_lists = {
        "AutoMLTabularTrainingJob": jobs if automl else [],
        "CustomJob": [] if automl else jobs,
        "TabularDataset": [gen_mock_dataset()] if datasets else [],
    }
    listed_models = [gen_mock_model(n) for n in models]

    def training_list(cls: type, *_args: object, **_kw: object) -> List[Any]:
        return training_lists.get(cls.__name__, [])

    def model_list(cls: type, *_args: object, **_kw: object) -> List[Any]:
        return listed_models if cls is aiplatform.Model else []

    stop = _throttled()
    with (
        serve_listings(_TRAINING_MODULE, side_effect=training_list),
        patch(
            f"{_TRAINING_MODULE}.Model",
            new=(
                sdk_model_class(model=gen_mock_model(output))
                if output
                else sdk_model_class(error=NotFound("deleted"))
            ),
        ),
        patch(
            f"{_TRAINING_MODULE}.get_job_result_status",
            **({"side_effect": stop} if lookup_stopped else {"return_value": None}),
        ),
        patch(f"{_MODEL_MODULE}.rate_limited_gapic_list", side_effect=model_list),
    ):
        list(source.training_extractor.get_workunits())
        written = {wu.get_urn() for wu in source.model_extractor.get_model_workunits()}
        lineage_only = {
            wu.get_urn() for wu in source.model_extractor.emit_pending_lineage_updates()
        }
    tracker = source.model_usage_tracker
    links = {
        urn: (
            sorted(rel.training_jobs),
            sorted(rel.training_data_urns),
        )
        for urn, rel in tracker.relationships.items()
        if urn in written
    }
    return links, lineage_only


@pytest.mark.parametrize("case", sorted(_CASES))
def test_a_kept_job_gives_the_written_models_the_links_a_clean_read_gives(
    case: str,
) -> None:
    clean = _run(case, lookup_stopped=False)
    kept = _run(case, lookup_stopped=True)

    # A kept job's links are rebuilt from its listing, so the models can be
    # written without erasing them, and a model the step does not write gets no
    # lineage-only write.
    assert kept == clean


def test_experiment_links_do_not_reach_written_model_entities() -> None:
    source = _source()
    model = gen_mock_model(1)
    execution = gen_mock_experiment_execution(
        "reads-model", inputs=[model.resource_name]
    )

    list(
        source.experiment_extractor._gen_run_execution(
            execution, gen_mock_experiment_run(), gen_mock_experiment()
        )
    )

    tracker = source.model_usage_tracker
    assert tracker.scope.held.count == 1, "the execution was not held"
    # Experiment links are written on the execution only. When this fails, they
    # reach the model entities: a stopped experiment read must then hold the models
    # back (LINKS_LOST_ON_STOP and the ledger's hold-back), or rebuild the links,
    # or a throttle will erase them.
    assert not tracker.relationships


PROJECT = "my-project"
BILLING_ID = "1000000000000000100"
PIPELINE_RUN = (
    f"urn:li:dataProcessInstance:{PROJECT}.pipeline_run.links-pipe-20261201100000"
)
UPLOAD_RUN = f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.links-pipe-20261201100000_model-upload"
MODELS = "projects/123456789012/locations/us-central1/models/4242"
VERSION_CREATED = 1_000_000
# Wide enough to hold the create time the offline world gives its versions.
WORLD_WINDOW = (0, 4_000_000_000_000)


def _version_urn(version_id: str) -> str:
    return f"urn:li:mlModel:(urn:li:dataPlatform:vertexai,{PROJECT}.model.4242_{version_id},PROD)"


def _version(
    version_id: str,
    aliases: Tuple[str, ...] = (),
    billing_id: Optional[str] = None,
    create_millis: Optional[int] = VERSION_CREATED,
) -> WrittenVersion:
    return WrittenVersion(
        urn=_version_urn(version_id),
        model_id="4242",
        version_id=version_id,
        aliases=aliases,
        billing_id=billing_id,
        create_millis=create_millis,
    )


def _held(
    name: str,
    output_uri: str,
    *,
    pipeline_run_urn: str = PIPELINE_RUN,
    window: Tuple[Optional[int], Optional[int]] = (0, 2_000_000),
    typed: bool = True,
    role: RefRole = RefRole.OUTPUT,
) -> HeldTaskRun:
    return HeldTaskRun(
        run_urn=f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.run_{name}",
        pipeline_run_urn=pipeline_run_urn,
        start_millis=window[0],
        end_millis=window[1],
        input_dataset_urns=(),
        output_dataset_urns=(),
        refs=(
            TaskRunRef(
                ref=VertexAIURIParser(env="PROD").parse_artifact_ref(output_uri),
                role=role,
                typed_model_output=typed,
            ),
        ),
    )


def _record(
    tracker: ModelUsageTracker,
    versions: Iterable[WrittenVersion],
    held: Iterable[HeldTaskRun],
    runs: Iterable[PipelineRunRecord],
) -> None:
    tracker.learn_project_number("123456789012")
    for version in versions:
        tracker.record_written_version(version)
    for run in held:
        tracker.hold_task_run(run)
    for record in runs:
        tracker.record_pipeline_run(record)


def _tracker(
    versions: Iterable[WrittenVersion],
    held: Iterable[HeldTaskRun] = (),
    runs: Iterable[PipelineRunRecord] = (),
) -> ModelUsageTracker:
    tracker = ModelUsageTracker()
    tracker.start_scope(PROJECT, "us-central1")
    _record(tracker, versions, held, runs)
    return tracker


def _run_record() -> PipelineRunRecord:
    return PipelineRunRecord(run_urn=PIPELINE_RUN, billing_id=BILLING_ID)


@pytest.mark.parametrize(
    "billing_id,output_uri,window,picked",
    [
        pytest.param(
            BILLING_ID,
            f"{MODELS}@2",
            (None, None),
            True,
            id="test_upload_component_typed_output_with_billing_label_is_producer",
        ),
        pytest.param(
            None,
            f"{MODELS}@2",
            (0, 2_000_000),
            True,
            id="test_other_component_typed_output_passing_time_check_is_producer",
        ),
        pytest.param(
            None,
            f"{MODELS}@2",
            (VERSION_CREATED + 1, VERSION_CREATED + 2),
            False,
            id="test_cached_step_output_fails_time_check_and_is_not_producer",
        ),
        pytest.param(
            None,
            "projects/123456789012/locations/europe-west4/models/4242@2",
            (0, 2_000_000),
            False,
            id="test_producer_link_only_for_version_written_in_scope",
        ),
    ],
)
def test_producer_is_picked_only_for_a_typed_output_in_scope_and_time(
    billing_id: Optional[str],
    output_uri: str,
    window: Tuple[Optional[int], Optional[int]],
    picked: bool,
) -> None:
    version = _version("2", billing_id=billing_id)
    held = _held("model-upload", output_uri, window=window)
    tracker = _tracker([version], [held], [_run_record()] if billing_id else [])

    pick = tracker.pick_producer(version)

    assert pick.producer_urn == (held.run_urn if picked else None)


def test_two_candidate_steps_tie_broken_by_time_else_pipeline_run_fallback() -> None:
    version = _version("2", billing_id=BILLING_ID)
    inside = _held("a", f"{MODELS}@2")
    outside = _held("b", f"{MODELS}@2", window=(VERSION_CREATED + 1, 3_000_000))
    both_inside = _held("c", f"{MODELS}@2")

    tie_broken = _tracker([version], [inside, outside], [_run_record()])
    assert tie_broken.pick_producer(version).producer_urn == inside.run_urn

    unresolved = _tracker([version], [inside, both_inside], [_run_record()])
    pick = unresolved.pick_producer(version)
    assert pick.producer_urn == PIPELINE_RUN


def test_typed_producer_output_with_alias_resolves_to_alias_holder() -> None:
    champion = _version("2", aliases=("champion",))
    other = _version("1", aliases=("default",))
    held = _held("model-upload", f"{MODELS}@champion")
    tracker = _tracker([other, champion], [held])

    assert tracker.pick_producer(champion).producer_urn == held.run_urn
    assert tracker.pick_producer(other).producer_urn is None


def test_label_naming_unread_run_gives_no_producer_and_is_counted() -> None:
    source = _links_source()
    # The labelled run is not in `pipeline_runs`: it was not read, or it was kept.
    _write_models(source, [_links_model(["3"])])

    assert source.report.model_producer_run_not_read == 1
    assert source.report.model_versions_without_producer == 0
    pick = source.model_usage_tracker.pick_producer(
        source.model_usage_tracker.scope.written_versions[("4242", "3")]
    )
    assert pick.reason == "run_not_read"
    assert pick.producer_urn is None


def test_sdk_uploaded_version_without_label_and_no_typed_output_gets_no_producer() -> (
    None
):
    version = _version("1")
    tracker = _tracker([version], [_held("model-upload", f"{MODELS}@2")])
    assert tracker.pick_producer(version).producer_urn is None

    source = _links_source()
    _write_models(source, [_links_model(["1"])])
    assert source.report.model_versions_without_producer == 1


@pytest.mark.parametrize(
    "billing_id,other_uri,other_pipeline_run",
    [
        pytest.param(
            BILLING_ID,
            f"{MODELS}@2",
            f"{PIPELINE_RUN}-other",
            id="test_pick_producer_reads_only_runs_of_the_labelled_pipeline_run",
        ),
        pytest.param(
            None,
            "projects/123456789012/locations/us-central1/models/9999@1",
            PIPELINE_RUN,
            id="test_pick_producer_reads_only_runs_naming_the_versions_model",
        ),
    ],
)
def test_pick_producer_reads_only_the_runs_that_can_name_the_version(
    billing_id: Optional[str],
    other_uri: str,
    other_pipeline_run: str,
) -> None:
    version = _version("2", billing_id=billing_id)
    mine = _held("mine", f"{MODELS}@2")
    others = [
        _held(f"other-{i}", other_uri, pipeline_run_urn=other_pipeline_run)
        for i in range(50)
    ]
    tracker = _tracker(
        [version], [*others, mine], [_run_record()] if billing_id else []
    )
    with (
        patch.object(
            HeldRuns, "runs", side_effect=AssertionError("scanned every held run")
        ),
        patch.object(
            ModelUsageTracker,
            "resolve_model_ref",
            autospec=True,
            side_effect=ModelUsageTracker.resolve_model_ref,
        ) as resolve,
    ):
        pick = tracker.pick_producer(version)

    assert pick.producer_urn == mine.run_urn
    assert resolve.call_count <= 2


def test_a_run_held_again_moves_to_the_end_and_the_file_goes_with_the_scope() -> None:
    tracker = ModelUsageTracker()
    tracker.start_scope(PROJECT, "us-central1")
    first, second = _held("first", f"{MODELS}@2"), _held("second", f"{MODELS}@2")
    held = tracker.scope.held
    tracker.hold_task_run(first)
    # A read writes the cache to the file, so the order below cannot come from it.
    assert held.for_pipeline_run(PIPELINE_RUN) == [first]
    for run in (second, first):
        tracker.hold_task_run(run)

    assert held.count == 2
    assert list(held.runs()) == [second, first]
    assert held.for_pipeline_run(PIPELINE_RUN) == [second, first]
    assert held.with_output_model("4242") == [second, first]
    with patch.object(
        ConnectionWrapper, "close", autospec=True, side_effect=ConnectionWrapper.close
    ) as close:
        tracker.end_scope()
    close.assert_called_once()


def test_runs_held_from_two_threads_are_all_read_back() -> None:
    # Phase 1 holds runs from worker threads into one scope.
    template = _held("step", f"{MODELS}@2")
    tracker = ModelUsageTracker()
    tracker.start_scope(PROJECT, "us-central1")

    def hold(prefix: str) -> None:
        for i in range(2_000):
            tracker.hold_task_run(replace(template, run_urn=f"{prefix}-{i}"))

    threads = [threading.Thread(target=hold, args=(p,)) for p in ("a", "b")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    held = tracker.scope.held
    expected = {f"{p}-{i}" for p in "ab" for i in range(2_000)}
    assert held.count == 4_000
    assert {run.run_urn for run in held.runs()} == expected
    assert {run.run_urn for run in held.with_output_model("4242")} == expected
    tracker.end_scope()


def test_held_runs_spill_to_disk_so_memory_stays_flat() -> None:
    # tracemalloc traces the Python heap only. FileBackedDict keeps up to 900 runs in
    # its cache there; SQLite's own page cache (about 2 MiB by default) is outside it.
    # The traced peak stays near 3 MiB from 25k runs to 100k; held in memory, 25k
    # runs took about 26 MiB.
    runs = 25_000
    template = _held("step", f"{MODELS}@2")
    tracker = ModelUsageTracker()
    tracker.start_scope(PROJECT, "us-central1")
    tracemalloc.start()
    try:
        before, _ = tracemalloc.get_traced_memory()
        for i in range(runs):
            tracker.hold_task_run(replace(template, run_urn=f"run-{i}"))
        read = 0
        for i, run in enumerate(tracker.scope.held.runs()):
            assert run.run_urn == f"run-{i}"
            read += 1
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        tracker.end_scope()

    assert read == runs
    assert peak - before < 8 * 2**20


def _links_source(**overrides: object) -> VertexAISource:
    source = _source(**{"include_pipelines": True, **overrides})
    source._current_project_id = PROJECT
    source.model_usage_tracker.start_scope(PROJECT, "us-central1")
    return source


def _links_model(version_ids: List[str]) -> Any:
    """Model 4242 of the offline world, listing only these versions."""
    model = gen_mock_links_model()
    registry = model.versioning_registry
    listed = registry.client.list_model_versions.return_value
    registry.client.list_model_versions.return_value = OnePagePager(
        proto for proto in listed if proto.version_id in version_ids
    )
    return model


def _write_models(source: VertexAISource, models: List[Any]) -> List[MetadataWorkUnit]:
    def model_list(cls: type, *_args: object, **_kw: object) -> List[Any]:
        return models if cls is aiplatform.Model else []

    with patch(f"{_MODEL_MODULE}.rate_limited_gapic_list", side_effect=model_list):
        return list(source.model_extractor.get_model_workunits())


def _properties(
    workunits: Iterable[MetadataWorkUnit],
) -> Dict[str, MLModelPropertiesClass]:
    found: Dict[str, MLModelPropertiesClass] = {}
    for wu in workunits:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, MLModelPropertiesClass):
            found[wu.get_urn()] = aspect
    return found


def test_automl_job_stays_producer_when_pipeline_step_outputs_same_version() -> None:
    source = _links_source()
    automl = "urn:li:dataProcessInstance:my-project.automl-job"
    tracker = source.model_usage_tracker
    tracker.track_model_training_job(_version_urn("1"), automl)
    held = _held("model-upload", f"{MODELS}@1", window=WORLD_WINDOW)
    tracker.hold_task_run(held)

    written = _properties(_write_models(source, [_links_model(["1"])]))

    assert written[_version_urn("1")].trainingJobs == [automl]
    # The step is still recorded as the version's producer, so it gets the output.
    assert tracker.scope.producers == {_version_urn("1"): held.run_urn}


def test_pipeline_run_producer_is_counted_when_an_automl_job_is_the_training_job() -> (
    None
):
    source = _links_source()
    automl = "urn:li:dataProcessInstance:my-project.automl-job"
    tracker = source.model_usage_tracker
    tracker.record_pipeline_run(_run_record())
    tracker.track_model_training_job(_version_urn("2"), automl)

    written = _properties(_write_models(source, [_links_model(["2"])]))

    assert written[_version_urn("2")].trainingJobs == [automl]
    assert tracker.scope.producers == {_version_urn("2"): PIPELINE_RUN}
    assert source.report.model_links_producer_pipeline_run == 1


_OLD_STEP = f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.run_old-step"
_OTHER_JOB = f"urn:li:dataProcessInstance:{PROJECT}.job.other-job"
# Another source's link whose name happens to contain a run kind.
_FOREIGN_JOB = (
    "urn:li:dataJob:(urn:li:dataFlow:(airflow,my_dag,PROD),group.pipeline_task_run.t)"
)


def _source_storing(
    version_id: str,
    training_jobs: List[str],
    downstream_jobs: Optional[List[str]] = None,
) -> VertexAISource:
    """The links source, with DataHub storing these job links on the version."""
    source = _links_source()
    source.model_extractor._graph = StoredAspectsGraph(
        {
            _version_urn(version_id): {
                MLModelPropertiesClass.ASPECT_NAME: MLModelPropertiesClass(
                    name="stored",
                    trainingJobs=training_jobs,
                    downstreamJobs=downstream_jobs,
                )
            }
        }
    )
    return source


def test_a_step_pick_replaces_a_stored_pipeline_run_producer() -> None:
    source = _source_storing("1", [PIPELINE_RUN, _OTHER_JOB])
    held = _held("model-upload", f"{MODELS}@1", window=WORLD_WINDOW)
    source.model_usage_tracker.hold_task_run(held)

    written = _properties(_write_models(source, [_links_model(["1"])]))

    assert written[_version_urn("1")].trainingJobs == [_OTHER_JOB, held.run_urn]


def test_a_link_from_another_source_naming_a_run_kind_is_kept() -> None:
    source = _source_storing(
        "1", [_FOREIGN_JOB, PIPELINE_RUN], downstream_jobs=[_FOREIGN_JOB, _OLD_STEP]
    )
    held = _held("model-upload", f"{MODELS}@1", window=WORLD_WINDOW)
    source.model_usage_tracker.hold_task_run(held)

    written = _properties(_write_models(source, [_links_model(["1"])]))

    assert written[_version_urn("1")].trainingJobs == [_FOREIGN_JOB, held.run_urn]
    assert written[_version_urn("1")].downstreamJobs == [_FOREIGN_JOB]


def test_an_automl_job_naming_the_version_replaces_a_stored_step_producer() -> None:
    source = _source_storing("1", [_OLD_STEP])
    automl = "urn:li:dataProcessInstance:my-project.automl-job"
    source.model_usage_tracker.track_model_training_job(_version_urn("1"), automl)

    written = _properties(_write_models(source, [_links_model(["1"])]))

    assert written[_version_urn("1")].trainingJobs == [automl]


def test_an_automl_job_naming_an_unwritten_version_replaces_a_stored_step() -> None:
    source = _source_storing("1", [_OLD_STEP])
    automl = "urn:li:dataProcessInstance:my-project.automl-job"
    source.model_usage_tracker.track_model_training_job(_version_urn("1"), automl)

    _write_models(source, [])
    updated = _properties(source.model_extractor.emit_pending_lineage_updates())

    assert updated[_version_urn("1")].trainingJobs == [automl]


@pytest.mark.parametrize(
    ("version_id", "steps", "counter"),
    [
        pytest.param("2", (), "model_producer_run_not_read", id="run_not_read"),
        pytest.param(
            "1",
            ("upload-a", "upload-b"),
            "model_producer_ambiguous",
            id="ambiguous",
        ),
        pytest.param("1", (), "model_versions_without_producer", id="no_candidate"),
    ],
)
def test_no_producer_pick_keeps_the_stored_source_run(
    version_id: str, steps: Tuple[str, ...], counter: str
) -> None:
    source = _source_storing(version_id, [_OLD_STEP])
    for step in steps:
        source.model_usage_tracker.hold_task_run(
            _held(step, f"{MODELS}@{version_id}", window=WORLD_WINDOW)
        )

    written = _properties(_write_models(source, [_links_model([version_id])]))

    assert written[_version_urn(version_id)].trainingJobs == [_OLD_STEP]
    assert getattr(source.report, counter) == 1
    assert source.report.model_producer_stored_step_dropped == 0


def test_a_tie_that_includes_the_stored_step_drops_it() -> None:
    # The stored step and a second one both ran while the version was created, so
    # either could have made it.
    stored = _held("s1", f"{MODELS}@1", window=WORLD_WINDOW)
    source = _source_storing("1", [stored.run_urn, _OTHER_JOB])
    for run in (stored, _held("s2", f"{MODELS}@1", window=WORLD_WINDOW)):
        source.model_usage_tracker.hold_task_run(run)

    written = _properties(_write_models(source, [_links_model(["1"])]))
    outputs: Dict[str, List[str]] = {}
    for wu in source.pipeline_extractor.gen_held_task_run_aspects(
        source.model_usage_tracker.scope, write=True, datasets_lost_for_now=False
    ):
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, DataProcessInstanceOutputClass):
            outputs[wu.get_urn()] = [e.destinationUrn for e in aspect.outputEdges or []]

    assert written[_version_urn("1")].trainingJobs == [_OTHER_JOB]
    assert outputs[stored.run_urn] == []
    assert source.report.model_producer_ambiguous == 1
    assert source.report.model_producer_stored_step_dropped == 1


def test_a_model_checkpoint_between_two_runs_leaves_every_model_written() -> None:
    # The second run starts from a saved model time no later than the model's own,
    # as a run that saved one would leave; it still lists and writes the model, so
    # a task run can link the version.
    saved = {ResourceTypes.MODEL: int(MOCK_UPDATE_TIME.timestamp() * 1000)}
    for times in ({}, saved):
        source = _links_source()
        with patch.object(
            VertexAIStateHandler,
            "get_last_checkpoint_state",
            return_value=VertexAICheckpointState(last_update_times=times),
        ):
            _write_models(source, [_links_model(["1"])])
        assert ("4242", "1") in source.model_usage_tracker.scope.written_versions


def test_version_denied_by_model_name_pattern_is_not_recorded_written() -> None:
    source = _links_source(model_name_pattern={"deny": ["my-model"]})

    _write_models(source, [_links_model(["1", "2", "3"])])

    assert not source.model_usage_tracker.scope.written_versions


def test_version_past_max_models_is_not_recorded_written() -> None:
    source = _links_source(max_models=1)
    other = gen_mock_model(1)

    _write_models(source, [_links_model(["1"]), other])

    written = source.model_usage_tracker.scope.written_versions
    assert ("4242", "1") in written
    assert (other.name, "1") not in written


def test_versions_not_read_for_kept_model_are_not_recorded_written() -> None:
    source = _links_source()
    model = _links_model(["1", "2"])
    model.versioning_registry.client.list_model_versions.side_effect = _throttled()

    _write_models(source, [model])

    scope = source.model_usage_tracker.scope
    assert "4242" in scope.kept_model_ids
    assert not scope.written_versions


def test_pipeline_tracked_version_gets_no_lineage_only_properties_write() -> None:
    source = _links_source()
    held = _held("model-upload", f"{MODELS}@2")
    source.model_usage_tracker.hold_task_run(held)
    source.model_usage_tracker.record_pipeline_run(_run_record())

    _write_models(source, [_links_model(["2", "3"])])

    versions = {_version_urn("2"), _version_urn("3")}
    pending = {
        wu.get_urn() for wu in source.model_extractor.emit_pending_lineage_updates()
    }
    assert not versions & pending
    assert versions <= source.model_usage_tracker.skipped_lineage_urns


RUN_ID = "links-pipe-20261201100000"
ROOT_TASK_ID = "-1000000000000000101"
REST = "https://us-central1-aiplatform.googleapis.com/v1"
DATASETS = "projects/123456789012/locations/us-central1/datasets/5150"
DATASET_URN = (
    f"urn:li:dataset:(urn:li:dataPlatform:vertexai,{PROJECT}.dataset.5150,PROD)"
)
GCS_PREPARED = "urn:li:dataset:(urn:li:dataPlatform:gcs,my-bucket/data/prepared,PROD)"
GCS_MODEL = "urn:li:dataset:(urn:li:dataPlatform:gcs,my-bucket/model/v2,PROD)"
GCS_MODEL_URI = "gs://my-bucket/model/v2"
# Holds the create time the offline world gives its versions.
VERSION_WINDOW = ("2022-03-21T15:59:00Z", "2022-03-21T16:01:00Z")
SECOND_JOB = "automl-second"
LATE_WINDOW = ("2026-12-01T10:07:00Z", "2026-12-01T10:08:30Z")
# Ends before the version create time of the offline world.
AFTER_END_WINDOW = ("2021-12-01T10:00:00Z", "2021-12-01T10:05:00Z")
DAG_EXECUTION = "system.DagExecution"
IMPORTER_EXECUTION = "system.ImporterExecution"
EMPTY_SCOPE = ScopeLinks(project_id="", region="")


def _task_run(path: str) -> str:
    return f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.{RUN_ID}_{path}"


TRAIN_RUN = _task_run("train")
IMPORTER_RUN = _task_run("importer")
USE_RUN = _task_run("use-model")
INPUT_ASPECT = "dataProcessInstanceInput"
OUTPUT_ASPECT = "dataProcessInstanceOutput"


@dataclass
class LinksWorld:
    mcps: List[Dict[str, Any]]
    report: VertexAISourceReport
    left_in_tracker: ScopeLinks


def _run_links_world(
    directory: Path, overrides: Optional[Dict[str, object]] = None, **kwargs: Any
) -> LinksWorld:
    sink = directory / "mcps.json"
    left: List[ScopeLinks] = []

    def capture(source: Source) -> None:
        assert isinstance(source, VertexAISource)
        left.append(source.model_usage_tracker.scope)

    report = run_model_links_world(str(sink), overrides, after_run=capture, **kwargs)
    return LinksWorld(json.loads(sink.read_text()), report, left[0])


def _indexes(world: LinksWorld, urn: str, aspect: str) -> List[int]:
    return [
        index
        for index, mcp in enumerate(world.mcps)
        if mcp["entityUrn"] == urn and mcp["aspectName"] == aspect
    ]


def _edges(world: LinksWorld, urn: str, aspect: str, edge_field: str) -> List[str]:
    return [
        edge["destinationUrn"]
        for index in _indexes(world, urn, aspect)
        for edge in world.mcps[index]["aspect"]["json"].get(edge_field, [])
    ]


def _inputs(world: LinksWorld, urn: str) -> List[str]:
    return _edges(world, urn, INPUT_ASPECT, "inputEdges")


def _outputs(world: LinksWorld, urn: str) -> List[str]:
    return _edges(world, urn, OUTPUT_ASPECT, "outputEdges")


def _last_model_properties(world: LinksWorld) -> int:
    indexes = [
        index
        for index, mcp in enumerate(world.mcps)
        if mcp["aspectName"] == "mlModelProperties"
    ]
    assert indexes, "the model step wrote no version"
    return max(indexes)


def _training_jobs(world: LinksWorld, urn: str) -> List[List[str]]:
    return [
        mcp["aspect"]["json"].get("trainingJobs", [])
        for mcp in world.mcps
        if mcp["entityUrn"] == urn and mcp["aspectName"] == "mlModelProperties"
    ]


def _downstream_jobs(world: LinksWorld, aspect: str) -> List[str]:
    found = [mcp["aspect"]["json"] for mcp in world.mcps if mcp["aspectName"] == aspect]
    assert found
    return [job for props in found for job in props.get("downstreamJobs", [])]


def _detail(
    run: Dict[str, Any],
    name: str,
    *,
    parent_id: str = ROOT_TASK_ID,
    inputs: Sequence[str] = (),
    outputs: Sequence[str] = (),
    typed_outputs: Sequence[str] = (),
    window: Tuple[str, str] = LATE_WINDOW,
    execution: Optional[Dict[str, Any]] = None,
    state: int = 3,
) -> str:
    details = run["jobDetail"]["taskDetails"]
    task_id = str(2_000_000_000_000_000_000 + len(details))
    entry: Dict[str, Any] = {
        "createTime": window[0],
        "endTime": window[1],
        "execution": execution or {"state": 3},
        "parentTaskId": parent_id,
        "startTime": window[0],
        "state": state,
        "taskId": task_id,
        "taskName": name,
    }
    if inputs:
        entry["inputs"] = {
            f"in{i}": {"artifacts": [{"schemaTitle": "system.Artifact", "uri": uri}]}
            for i, uri in enumerate(inputs)
        }
    produced: Dict[str, Any] = {
        f"out{i}": {"artifacts": [{"schemaTitle": "system.Artifact", "uri": uri}]}
        for i, uri in enumerate(outputs)
    }
    for i, uri in enumerate(typed_outputs):
        produced[f"model{i}"] = {
            "artifacts": [
                {
                    "metadata": {"resourceName": uri},
                    "schemaTitle": "google.VertexModel",
                    "uri": uri,
                }
            ]
        }
    if produced:
        entry["outputs"] = produced
    details.append(entry)
    return task_id


def _step_spec(name: str, **extra: Any) -> Dict[str, Any]:
    return {
        "componentRef": {"name": f"comp-{name}"},
        "taskInfo": {"name": name},
        **extra,
    }


def _leaf(run: Dict[str, Any], name: str, **kwargs: Any) -> None:
    run["pipelineSpec"]["root"]["dag"]["tasks"][name] = _step_spec(name)
    _detail(run, name, **kwargs)


def _task(run: Dict[str, Any], name: str) -> Dict[str, Any]:
    return next(d for d in run["jobDetail"]["taskDetails"] if d["taskName"] == name)


def _set_output_schema(run: Dict[str, Any], name: str, schema: str) -> None:
    for entry in _task(run, name)["outputs"].values():
        for artifact in entry["artifacts"]:
            artifact["schemaTitle"] = schema


def _into_version_window(run: Dict[str, Any], name: str) -> None:
    detail = _task(run, name)
    detail["createTime"] = detail["startTime"] = VERSION_WINDOW[0]
    detail["endTime"] = VERSION_WINDOW[1]


def _edit_two_sdk_trains(run: Dict[str, Any]) -> None:
    for name in ("sdk-train-a", "sdk-train-b"):
        _leaf(run, name, typed_outputs=[f"{MODELS}@1"], window=VERSION_WINDOW)


_FORMS: List[Tuple[str, str, str]] = [
    (
        "form-1",
        f"{REST}/projects/{PROJECT}/locations/us-central1/models/4242@champion",
        "2",
    ),
    ("form-2", f"{REST}/{MODELS}@2", "2"),
    ("form-3", MODELS, "1"),
    ("form-4", f"projects/{PROJECT}/locations/us-central1/models/4242", "1"),
    (
        "form-5",
        "https://console.cloud.google.com/vertex-ai/models/locations/us-central1"
        f"/models/4242?project={PROJECT}",
        "1",
    ),
    ("form-6", f"{REST}/projects/{PROJECT}/locations/us-central1/models/4242", "1"),
    ("form-7", f"{REST}/projects/{PROJECT}/locations/us-central1/models/4242@2", "2"),
    ("form-8", f"{REST}/{MODELS}", "1"),
    ("form-9", f"{REST}/{MODELS}@champion", "2"),
    ("form-10", f"projects/{PROJECT}/locations/us-central1/models/4242@2", "2"),
    ("form-11", f"projects/{PROJECT}/locations/us-central1/models/4242@champion", "2"),
    ("form-12", f"{MODELS}@2", "2"),
    ("form-13", f"{MODELS}@champion", "2"),
    ("form-14", f"{MODELS}@default", "1"),
]
HELD_RUNS = (
    TRAIN_RUN,
    UPLOAD_RUN,
    IMPORTER_RUN,
    USE_RUN,
    *(_task_run(name) for name, _, _ in _FORMS),
)
# The model references of the held runs: the upload's output, the importer's
# output, the `use-model` input and the written forms.
MODEL_REFS = 3 + len(_FORMS)


def _edit_misses(run: Dict[str, Any]) -> None:
    for name, uri in (
        ("miss-alias", f"projects/{PROJECT}/locations/us-central1/models/4242@nope"),
        (
            "miss-other-project",
            "projects/other-project/locations/us-central1/models/4242@2",
        ),
        (
            "miss-other-region",
            f"projects/{PROJECT}/locations/europe-west4/models/4242@champion",
        ),
        ("miss-pinned", f"projects/{PROJECT}/locations/us-central1/models/4242@9"),
        ("miss-dataset", "projects/123456789012/locations/europe-west4/datasets/5150"),
        ("not-a-model", "projects/123456789012/locations/us-central1/endpoints/77"),
        ("unparseable", "projects/123456789012/locations/us-central1/models"),
    ):
        _leaf(run, name, inputs=[uri])
    _leaf(
        run,
        "untyped-unresolved",
        outputs=[f"{MODELS}@3"],
        window=AFTER_END_WINDOW,
    )


def _edit_shapes(run: Dict[str, Any]) -> None:
    uri = f"{REST}/projects/{PROJECT}/locations/us-central1/models/4242@champion"
    root_tasks = run["pipelineSpec"]["root"]["dag"]["tasks"]
    components = run["pipelineSpec"]["components"]
    root_tasks["exit-handler-1"] = _step_spec("exit-handler-1")
    components["comp-exit-handler-1"] = {
        "dag": {
            "tasks": {
                "use-model": _step_spec("use-model"),
                "nested-writer": _step_spec("nested-writer"),
            }
        }
    }
    wrapper = _detail(
        run,
        "exit-handler-1",
        execution={"schemaTitle": DAG_EXECUTION, "state": 3},
        inputs=[uri],
    )
    _detail(run, "use-model", parent_id=wrapper, inputs=[uri])
    _detail(
        run,
        "nested-writer",
        parent_id=wrapper,
        outputs=[f"{MODELS}@3"],
        window=AFTER_END_WINDOW,
    )
    root_tasks["for-loop-2"] = _step_spec(
        "for-loop-2",
        parameterIterator={"itemInput": "item", "items": {"raw": "[1, 2]"}},
    )
    components["comp-for-loop-2"] = {
        "dag": {"tasks": {"evaluate": _step_spec("evaluate")}}
    }
    loop = _detail(run, "for-loop-2")
    worker = _detail(run, "for-loop-2-worker-0", parent_id=loop)
    _detail(
        run,
        "evaluate",
        parent_id=worker,
        inputs=[f"{MODELS}@2"],
    )
    _leaf(run, "export-dataset", outputs=[DATASETS])


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> LinksWorld:
    return _run_links_world(tmp_path_factory.mktemp("base"))


@pytest.fixture(scope="module")
def misses(tmp_path_factory: pytest.TempPathFactory) -> LinksWorld:
    return _run_links_world(tmp_path_factory.mktemp("misses"), edit_run=_edit_misses)


@pytest.fixture(scope="module")
def shapes(tmp_path_factory: pytest.TempPathFactory) -> LinksWorld:
    return _run_links_world(tmp_path_factory.mktemp("shapes"), edit_run=_edit_shapes)


def _faulted(
    tmp_path_factory: pytest.TempPathFactory,
    patcher: ContextManager[object],
    overrides: Optional[Dict[str, object]] = None,
    **kwargs: Any,
) -> LinksWorld:
    with patcher:
        return _run_links_world(tmp_path_factory.mktemp("faulted"), overrides, **kwargs)


def _fault(owner: Any, attr: str, error: Exception) -> ContextManager[object]:
    return patch.object(owner, attr, side_effect=error)


def _world_with(
    patcher: ContextManager[object],
    overrides: Optional[Dict[str, object]] = None,
    **kwargs: Any,
) -> Callable[[pytest.TempPathFactory], LinksWorld]:
    return lambda factory: _faulted(factory, patcher, overrides, **kwargs)


def _list_ending_with(owner: Any, error: Exception) -> ContextManager[object]:
    read = owner.get_workunits

    def list_that_fails_after_the_reads(extractor: Any) -> Iterator[MetadataWorkUnit]:
        yield from read(extractor)
        raise error

    return patch.object(owner, "get_workunits", list_that_fails_after_the_reads)


_JOB_STATUS = f"{_TRAINING_MODULE}.get_job_result_status"
_JOB_KEPT = patch(_JOB_STATUS, side_effect=_throttled())


def _stopped_second_job(job: Any) -> Any:
    if job.name == SECOND_JOB:
        raise _throttled()
    return None


UNLISTED_DATASET_RUN = _task_run("unlisted-dataset")


def _edit_unlisted_dataset(run: Dict[str, Any]) -> None:
    # No training job names this dataset, so only the lost list can hold the run.
    _leaf(
        run,
        "unlisted-dataset",
        inputs=["projects/123456789012/locations/us-central1/datasets/9999"],
    )


OTHER_REGION_DATASET_RUN = _task_run("other-region-dataset")


def _edit_other_region_dataset(run: Dict[str, Any]) -> None:
    # The same dataset ID as the kept job's, in a region this ingestion does not read.
    _leaf(
        run,
        "other-region-dataset",
        inputs=["projects/123456789012/locations/europe-west4/datasets/5150"],
    )


_MODEL_STEP_OFF: Dict[str, object] = {
    "include_models": False,
    "include_evaluations": False,
}
_KEPT_JOB = _world_with(_JOB_KEPT, allow_failures=True)
_DATASET_LIST_STOPPED = _world_with(
    _fault(VertexAITrainingExtractor, "_list_datasets", _throttled()),
    edit_run=_edit_unlisted_dataset,
    allow_failures=True,
)


def _connector_bug_in_task_detail_lookup(
    tmp_path_factory: pytest.TempPathFactory,
) -> LinksWorld:
    def lookup_with_a_bug(
        extractor: VertexAIPipelineExtractor, pipeline: Any
    ) -> DetailResult[Any]:
        def read() -> Any:
            raise RuntimeError("bug")

        return extractor._read_detail(
            DetailCalls.PIPELINE_LOOKUP, read, item=pipeline.name
        )

    return _faulted(
        tmp_path_factory,
        patch.object(
            VertexAIPipelineExtractor, "_read_pipeline_task_details", lookup_with_a_bug
        ),
    )


def _connector_bug_after_a_google_loss_on_the_same_read(
    tmp_path_factory: pytest.TempPathFactory,
) -> LinksWorld:
    read_artifacts = VertexAIPipelineExtractor._collect_task_run_refs
    seen_google_loss: List[str] = []

    def artifacts_lost_twice(
        extractor: VertexAIPipelineExtractor, task_detail: Any, step_kind: Any
    ) -> Any:
        # The first step's read is refused by Google, then the producer step's has a bug.
        if task_detail.task_name == "model-upload":
            raise RuntimeError("bug")
        if not seen_google_loss:
            seen_google_loss.append(task_detail.task_name)
            raise NotFound("gone")
        return read_artifacts(extractor, task_detail, step_kind)

    world = _faulted(
        tmp_path_factory,
        patch.object(
            VertexAIPipelineExtractor, "_collect_task_run_refs", artifacts_lost_twice
        ),
        allow_failures=True,
    )
    assert seen_google_loss
    return world


def _edit_dataset_and_model(run: Dict[str, Any]) -> None:
    _leaf(run, "dataset-and-model", inputs=[DATASETS, f"{MODELS}@2"])


def _kept_and_written_dataset(tmp_path_factory: pytest.TempPathFactory) -> LinksWorld:
    second = _renamed(gen_mock_training_automl_job(), SECOND_JOB)
    cast(MagicMock, second.to_dict).return_value = {
        "inputDataConfig": {"datasetId": "5150"}
    }
    return _faulted(
        tmp_path_factory,
        patch(_JOB_STATUS, _stopped_second_job),
        extra_training_jobs=[second],
        allow_failures=True,
    )


def _versions_fail_with(error: Exception) -> ContextManager[object]:
    def failing_versions() -> Any:
        model = gen_mock_links_model()
        model.versioning_registry.client.list_model_versions.side_effect = error
        return model

    return patch(
        "tests.integration.vertexai.mock_vertexai.gen_mock_links_model",
        side_effect=failing_versions,
    )


def test_model_group_trainingjobs_gets_no_pipeline_run_entry(
    base: LinksWorld,
) -> None:
    groups = [
        mcp["aspect"]["json"]
        for mcp in base.mcps
        if mcp["aspectName"] == "mlModelGroupProperties"
    ]
    assert groups
    for props in groups:
        for job in props.get("trainingJobs", []):
            assert "pipeline_task_run" not in job and "pipeline_run" not in job


MODEL_GROUP = f"urn:li:mlModelGroup:(urn:li:dataPlatform:vertexai,{PROJECT}.model_group.4242,PROD)"
EUROPE_MODELS = "projects/123456789012/locations/europe-west4/models/4242"


def _training_jobs_per_write(
    workunits: Iterable[MetadataWorkUnit],
) -> Dict[str, List[Optional[List[str]]]]:
    written: Dict[str, List[Optional[List[str]]]] = {}
    for wu in workunits:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, (MLModelPropertiesClass, MLModelGroupPropertiesClass)):
            written.setdefault(wu.get_urn(), []).append(aspect.trainingJobs)
    return written


def test_model_listed_twice_keeps_pipeline_producer_off_the_group() -> None:
    source = _links_source()
    step = _held("model-upload", f"{MODELS}@1", window=WORLD_WINDOW)
    source.model_usage_tracker.hold_task_run(step)
    model = _links_model(["1"])

    written = _training_jobs_per_write(_write_models(source, [model, model]))

    assert written[MODEL_GROUP] == [None, None]
    assert written[_version_urn("1")] == [[step.run_urn], [step.run_urn]]


def test_version_whose_producer_is_its_pipeline_run_counts_once_when_listed_twice() -> (
    None
):
    source = _links_source()
    source.model_usage_tracker.record_pipeline_run(_run_record())
    model = _links_model(["2"])

    _write_models(source, [model, model])

    assert source.model_usage_tracker.scope.producers == {
        _version_urn("2"): PIPELINE_RUN
    }
    assert source.report.model_links_producer_pipeline_run == 1


def test_same_model_id_in_two_regions_keeps_each_regions_own_producer() -> None:
    source = _links_source()
    tracker = source.model_usage_tracker
    first_step = _held("first-upload", f"{MODELS}@1", window=WORLD_WINDOW)
    tracker.hold_task_run(first_step)
    first = _training_jobs_per_write(_write_models(source, [_links_model(["1"])]))

    # Model URNs carry no region, so the other region's model has the same URN.
    source._current_region = "europe-west4"
    source.model_extractor.reset_regional_caches()
    tracker.start_scope(PROJECT, "europe-west4")
    other_model = _links_model(["1"])
    other_model.resource_name = EUROPE_MODELS
    other_step = _held("other-upload", f"{EUROPE_MODELS}@1", window=WORLD_WINDOW)
    tracker.hold_task_run(other_step)
    other = _training_jobs_per_write(_write_models(source, [other_model]))

    assert first[_version_urn("1")] == [[first_step.run_urn]]
    assert other[_version_urn("1")] == [[other_step.run_urn]]
    assert first[MODEL_GROUP] == other[MODEL_GROUP] == [None]
    assert tracker.scope.producers == {_version_urn("1"): other_step.run_urn}


def test_held_run_and_pipeline_run_edges_written_once_after_model_step(
    base: LinksWorld,
) -> None:
    last_model = _last_model_properties(base)
    for run in HELD_RUNS:
        written = _indexes(base, run, INPUT_ASPECT)
        assert len(written) == 1
        assert written[0] > last_model
    for urn in (UPLOAD_RUN, PIPELINE_RUN):
        written = _indexes(base, urn, OUTPUT_ASPECT)
        assert len(written) == 1
        assert written[0] > last_model
    assert not _outputs(base, TRAIN_RUN)
    assert _outputs(base, UPLOAD_RUN) == [_version_urn("2")]
    assert _outputs(base, PIPELINE_RUN) == [_version_urn("3")]


def test_importer_output_links_as_use(base: LinksWorld) -> None:
    assert _inputs(base, IMPORTER_RUN) == [_version_urn("2")]
    assert not _outputs(base, IMPORTER_RUN)


IMPORTED_DATASET_RUN = _task_run("import-dataset")


def test_importer_typed_output_made_while_it_ran_and_dataset_output_are_inputs(
    tmp_path: Path,
) -> None:
    def edit(run: Dict[str, Any]) -> None:
        _into_version_window(run, "importer")
        _set_output_schema(run, "importer", "google.VertexModel")
        # Pinned: an alias holder made while the step ran is not linked.
        for entry in _task(run, "importer")["outputs"].values():
            for artifact in entry["artifacts"]:
                artifact["uri"] = artifact["uri"].replace("@champion", "@2")
        _leaf(
            run,
            "import-dataset",
            outputs=[DATASETS],
            execution={"schemaTitle": IMPORTER_EXECUTION, "state": 3},
        )

    world = _run_links_world(tmp_path, edit_run=edit)

    version = _version_urn("2")
    assert _outputs(world, UPLOAD_RUN) == [version]
    assert _inputs(world, IMPORTER_RUN) == [version]
    assert not _outputs(world, IMPORTER_RUN)
    assert DATASET_URN in {mcp["entityUrn"] for mcp in world.mcps}
    assert _inputs(world, IMPORTED_DATASET_RUN) == [DATASET_URN]
    assert not _outputs(world, IMPORTED_DATASET_RUN)


def test_held_peak_is_the_largest_scope_not_the_total(tmp_path: Path) -> None:
    world = _run_links_world(tmp_path, {"regions": ["us-central1", "us-east1"]})

    assert world.report.model_links_task_runs_held == 2 * len(HELD_RUNS)
    assert world.report.model_links_task_runs_held_peak == len(HELD_RUNS)
    # Both regions hold as many runs, so the world alone cannot tell the largest
    # scope from the last one.
    report = VertexAISourceReport()
    report.report_model_links_task_run_held(False, 3)
    report.report_model_links_task_run_held(False, 2)
    assert report.model_links_task_runs_held_peak == 3


def test_typed_output_not_picked_as_producer_or_cached_links_as_a_use(
    tmp_path: Path,
) -> None:
    def edit(run: Dict[str, Any]) -> None:
        _into_version_window(run, "model-upload")
        _leaf(run, "late-upload", typed_outputs=[f"{MODELS}@2"])
        _leaf(
            run,
            "cached-upload",
            typed_outputs=[f"{MODELS}@2"],
            execution={"state": 5},
            state=8,
        )

    uploads = _run_links_world(tmp_path, edit_run=edit)

    version = _version_urn("2")
    assert _outputs(uploads, UPLOAD_RUN) == [version]
    late = _task_run("late-upload")
    assert _inputs(uploads, late) == [version]
    assert version not in _outputs(uploads, late)
    cached = _task_run("cached-upload")
    assert _inputs(uploads, cached) == [version]
    assert not _outputs(uploads, cached)


@pytest.mark.parametrize("name,uri,version", _FORMS)
def test_every_written_reference_form_links_to_one_version(
    base: LinksWorld, name: str, uri: str, version: str
) -> None:
    assert _inputs(base, _task_run(name)) == [_version_urn(version)]


def test_nested_and_loop_pass_task_runs_link_with_run_path_urn(
    shapes: LinksWorld,
) -> None:
    assert _inputs(shapes, _task_run("exit-handler-1.use-model")) == [_version_urn("2")]
    assert not _indexes(shapes, _task_run("exit-handler-1"), INPUT_ASPECT)
    loop_pass = _task_run("for-loop-2.for-loop-2-worker-0.evaluate")
    assert _inputs(shapes, loop_pass) == [_version_urn("2")]
    nested = _task_run("exit-handler-1.nested-writer")
    assert len(_indexes(shapes, nested, INPUT_ASPECT)) == 1
    assert not _inputs(shapes, nested) and not _outputs(shapes, nested)
    assert shapes.report.model_refs_untyped_output_unresolved == 1


@pytest.mark.parametrize(
    "aspect",
    [
        pytest.param(
            "mlModelProperties",
            id="test_no_version_downstreamjobs_holds_pipeline_task_run",
        ),
        pytest.param(
            "mlModelGroupProperties",
            id="test_no_model_group_downstreamjobs_holds_pipeline_task_run",
        ),
    ],
)
def test_no_downstreamjobs_holds_a_pipeline_task_run(
    base: LinksWorld, aspect: str
) -> None:
    assert not [
        job for job in _downstream_jobs(base, aspect) if "pipeline_task_run" in job
    ]


def test_task_output_vertex_dataset_links_when_written_this_run(
    shapes: LinksWorld,
) -> None:
    assert _outputs(shapes, _task_run("export-dataset")) == [DATASET_URN]


def test_include_training_jobs_off_counts_the_version_and_dataset_left_unlinked(
    tmp_path: Path,
) -> None:
    no_training = _run_links_world(tmp_path, {"include_training_jobs": False})

    assert no_training.report.model_versions_without_producer == 1
    assert DATASET_URN not in _inputs(no_training, TRAIN_RUN)
    assert no_training.report.vertex_dataset_refs_not_written_this_run == 1


def _assert_run_keeps_stored_aspects(world: LinksWorld, run: str) -> None:
    assert not _indexes(world, run, INPUT_ASPECT)
    assert not _indexes(world, run, OUTPUT_ASPECT)
    # Only the runs that reference the kept dataset are held back.
    assert _indexes(world, USE_RUN, INPUT_ASPECT)


@pytest.mark.parametrize(
    "build,runs,not_written,linked",
    [
        pytest.param(
            _KEPT_JOB,
            [TRAIN_RUN],
            1,
            0,
            id="test_run_using_dataset_of_kept_job_keeps_stored_aspects",
        ),
        pytest.param(
            _world_with(_JOB_KEPT, {"include_models": False}, allow_failures=True),
            [TRAIN_RUN],
            1,
            None,
            id="test_kept_dataset_keeps_run_with_models_off",
        ),
        pytest.param(
            _DATASET_LIST_STOPPED,
            [TRAIN_RUN, UNLISTED_DATASET_RUN],
            2,
            None,
            id="test_run_using_dataset_keeps_stored_aspects_when_dataset_list_stopped",
        ),
        pytest.param(
            _world_with(
                _fault(VertexAITrainingExtractor, "get_workunits", _throttled()),
                _MODEL_STEP_OFF,
                allow_failures=True,
            ),
            [TRAIN_RUN],
            1,
            None,
            id="test_run_using_dataset_keeps_stored_aspects_when_job_list_stopped",
        ),
        pytest.param(
            _world_with(
                _fault(VertexAITrainingExtractor, "get_workunits", RuntimeError("bug")),
                _MODEL_STEP_OFF,
                allow_failures=True,
            ),
            [TRAIN_RUN],
            1,
            None,
            id="test_connector_bug_in_job_list_keeps_dataset_links",
        ),
        pytest.param(
            _world_with(
                _fault(
                    VertexAITrainingExtractor, "_list_datasets", RuntimeError("bug")
                ),
                edit_run=_edit_unlisted_dataset,
                allow_failures=True,
            ),
            [TRAIN_RUN, UNLISTED_DATASET_RUN],
            2,
            None,
            id="test_connector_bug_in_dataset_list_keeps_dataset_links",
        ),
        pytest.param(
            _world_with(
                patch(
                    f"{_TRAINING_MODULE}.AutoMLJobConfig", side_effect=ValueError("bug")
                ),
                edit_run=_edit_unlisted_dataset,
            ),
            [TRAIN_RUN, UNLISTED_DATASET_RUN],
            None,
            None,
            id="test_connector_bug_in_automl_config_keeps_dataset_links",
        ),
    ],
)
def test_run_using_a_dataset_that_may_be_incomplete_keeps_stored_aspects(
    tmp_path_factory: pytest.TempPathFactory,
    build: Callable[[pytest.TempPathFactory], LinksWorld],
    runs: List[str],
    not_written: Optional[int],
    linked: Optional[int],
) -> None:
    world = build(tmp_path_factory)
    for run in runs:
        _assert_run_keeps_stored_aspects(world, run)
    if not_written is not None:
        assert world.report.vertex_dataset_refs_not_written_this_run == not_written
    if linked is not None:
        assert world.report.vertex_dataset_refs_linked == linked


@pytest.mark.parametrize(
    "attr, overrides",
    [
        pytest.param(
            "_list_datasets",
            None,
            id="test_run_using_dataset_written_without_link_when_dataset_list_lost_for_good",
        ),
        pytest.param(
            "get_workunits",
            _MODEL_STEP_OFF,
            id="test_run_using_dataset_written_without_link_when_job_list_lost_for_good",
        ),
    ],
)
def test_run_using_dataset_written_without_link_when_a_list_is_lost_for_good(
    tmp_path_factory: pytest.TempPathFactory,
    attr: str,
    overrides: Optional[Dict[str, object]],
) -> None:
    lost = _fault(VertexAITrainingExtractor, attr, PermissionDenied("denied"))
    world = _faulted(tmp_path_factory, lost, overrides, allow_failures=True)
    assert _indexes(world, TRAIN_RUN, INPUT_ASPECT)
    assert DATASET_URN not in _inputs(world, TRAIN_RUN)
    assert world.report.vertex_dataset_refs_not_written_this_run == 1


def test_kept_dataset_still_writes_pipeline_run_output(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    # Only a kept model leaves a pipeline run's fallback output unwritten.
    for build in (_KEPT_JOB, _DATASET_LIST_STOPPED):
        assert _outputs(build(tmp_path_factory), PIPELINE_RUN) == [_version_urn("3")]


def test_kept_dataset_in_another_region_does_not_keep_run(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    world = _faulted(
        tmp_path_factory,
        _JOB_KEPT,
        edit_run=_edit_other_region_dataset,
        allow_failures=True,
    )
    assert _indexes(world, OTHER_REGION_DATASET_RUN, INPUT_ASPECT)
    assert DATASET_URN not in _inputs(world, OTHER_REGION_DATASET_RUN)
    # The train run's reference is kept; this one is written and counted.
    _assert_run_keeps_stored_aspects(world, TRAIN_RUN)
    assert world.report.vertex_dataset_refs_not_written_this_run == 2


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(
            _world_with(
                _list_ending_with(VertexAITrainingExtractor, _throttled()),
                _MODEL_STEP_OFF,
                allow_failures=True,
            ),
            id="test_dataset_written_before_job_list_stopped_links_normally",
        ),
        pytest.param(
            _kept_and_written_dataset, id="test_dataset_kept_and_written_links_normally"
        ),
    ],
)
def test_dataset_written_while_a_later_job_is_kept_links_normally(
    tmp_path_factory: pytest.TempPathFactory,
    build: Callable[[pytest.TempPathFactory], LinksWorld],
) -> None:
    world = build(tmp_path_factory)
    urns = {mcp["entityUrn"] for mcp in world.mcps}
    # The premise: the first job was written, the second was not, and the dataset
    # was written anyway.
    assert any("mock_auto_automl_tabular_job" in urn for urn in urns)
    assert not any(SECOND_JOB in urn for urn in urns)
    assert DATASET_URN in urns
    assert DATASET_URN in _inputs(world, TRAIN_RUN)
    assert world.report.vertex_dataset_refs_linked == 1
    assert world.report.vertex_dataset_refs_not_written_this_run == 0


def _assert_model_step_held_back(world: LinksWorld) -> None:
    # A written version would replace its stored producer link, and a written
    # pipeline run output would replace its stored versions.
    assert not [mcp for mcp in world.mcps if mcp["aspectName"] == "mlModelProperties"]
    assert not _indexes(world, PIPELINE_RUN, OUTPUT_ASPECT)
    assert world.left_in_tracker == EMPTY_SCOPE


def _pipeline_bug(attr: str, **kwargs: Any) -> Callable[[Any], LinksWorld]:
    return _world_with(
        _fault(VertexAIPipelineExtractor, attr, RuntimeError("bug")), **kwargs
    )


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(
            _pipeline_bug("get_workunits", allow_failures=True),
            id="test_connector_bug_in_pipeline_list_holds_model_step_back",
        ),
        pytest.param(
            _connector_bug_in_task_detail_lookup,
            id="test_connector_bug_in_task_detail_lookup_holds_model_step_back",
        ),
        pytest.param(
            _pipeline_bug("_get_pipeline_metadata"),
            id="test_connector_bug_in_pipeline_build_holds_model_step_back",
        ),
        pytest.param(
            _pipeline_bug("_collect_task_run_refs"),
            id="test_connector_bug_in_task_artifacts_holds_model_step_back",
        ),
        pytest.param(
            _connector_bug_after_a_google_loss_on_the_same_read,
            id="test_connector_bug_after_a_google_loss_on_the_same_read_holds_model_step_back",
        ),
    ],
)
def test_connector_bug_holds_model_step_back(
    tmp_path_factory: pytest.TempPathFactory, build: Callable[[Any], LinksWorld]
) -> None:
    _assert_model_step_held_back(build(tmp_path_factory))


def test_connector_bug_in_pipeline_list_after_runs_matches_a_temporary_stop(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    world, stopped_world = (
        _faulted(
            tmp_path_factory,
            _list_ending_with(VertexAIPipelineExtractor, error),
            allow_failures=True,
        )
        for error in (RuntimeError("bug"), _throttled())
    )
    _assert_model_step_held_back(world)
    _assert_held_runs_unwritten(world)
    stopped = stopped_world.report
    assert world.report.model_refs_not_written_this_run == (
        stopped.model_refs_not_written_this_run
    )
    assert world.report.model_refs_not_written_this_run > 0
    assert world.report.vertex_dataset_refs_not_written_this_run == (
        stopped.vertex_dataset_refs_not_written_this_run
    )
    assert world.report.model_links_task_runs_held == stopped.model_links_task_runs_held


def test_job_list_stopped_with_models_on_holds_runs_back(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    world = _faulted(
        tmp_path_factory,
        _fault(VertexAITrainingExtractor, "get_workunits", _throttled()),
        allow_failures=True,
    )
    _assert_held_runs_unwritten(world)
    assert world.report.vertex_dataset_refs_not_written_this_run == 1


def test_kept_dataset_holds_back_the_runs_model_link_too(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    world = _faulted(
        tmp_path_factory,
        _JOB_KEPT,
        edit_run=_edit_dataset_and_model,
        allow_failures=True,
    )
    _assert_run_keeps_stored_aspects(world, _task_run("dataset-and-model"))
    assert _indexes(world, _version_urn("2"), "mlModelProperties"), (
        "the model version is written in this ingestion"
    )
    assert world.report.model_refs_not_written_this_run == 1
    assert world.report.vertex_dataset_refs_not_written_this_run == 2


def test_include_models_off_counts_every_reference_and_writes_after_phase_one(
    tmp_path: Path,
) -> None:
    models_off = _run_links_world(tmp_path, {"include_models": False})
    train_inputs = _indexes(models_off, TRAIN_RUN, INPUT_ASPECT)
    dataset_written = _indexes(models_off, DATASET_URN, "datasetProperties")
    assert len(train_inputs) == 1 and dataset_written
    assert train_inputs[0] > max(dataset_written)
    assert DATASET_URN in _inputs(models_off, TRAIN_RUN)
    assert not _inputs(models_off, USE_RUN)
    assert not _outputs(models_off, UPLOAD_RUN)
    assert not _outputs(models_off, PIPELINE_RUN)
    assert models_off.report.model_refs_not_written_this_run == MODEL_REFS


def _assert_held_runs_unwritten(world: LinksWorld) -> None:
    for run in HELD_RUNS:
        # The run itself is written; only its edges wait for a good run.
        assert _indexes(world, run, "dataProcessInstanceProperties")
        assert not _indexes(world, run, INPUT_ASPECT)
        assert not _indexes(world, run, OUTPUT_ASPECT)
    assert not _indexes(world, PIPELINE_RUN, OUTPUT_ASPECT)


@pytest.mark.parametrize(
    "build,counters",
    [
        pytest.param(
            _world_with(
                _fault(VertexAIModelExtractor, "_list_models", RuntimeError("bug")),
                allow_failures=True,
            ),
            {"model_refs_not_written_this_run": MODEL_REFS},
            id="test_connector_bug_in_model_step_keeps_held_runs",
        ),
        pytest.param(
            # Phase 1 catches its own errors, so this one reaches the project's
            # handler with the pipeline run's task runs held.
            _world_with(
                _fault(VertexAISource, "_keep_lost_phase1", RuntimeError("broke")),
                allow_failures=True,
            ),
            {
                "model_links_task_runs_held": len(HELD_RUNS),
                "model_links_task_runs_dropped": len(HELD_RUNS),
            },
            id="test_held_records_released_when_an_error_ends_the_project",
        ),
        pytest.param(
            lambda factory: _run_links_world(
                factory.mktemp("held_back"), stopped_second_run=True
            ),
            {
                "model_links_user": 0,
                "model_links_task_runs_held": len(HELD_RUNS),
                "model_refs_not_written_this_run": MODEL_REFS,
                "vertex_dataset_refs_not_written_this_run": 1,
            },
            id="test_model_step_held_back_writes_nothing_for_held_runs",
        ),
        pytest.param(
            # Not a lookup of a pipeline task, so nothing holds the model step back;
            # the model list itself is lost to a temporary error.
            _world_with(
                _fault(VertexAIModelExtractor, "_list_models", _throttled()),
                allow_failures=True,
            ),
            {
                "model_links_task_runs_held": len(HELD_RUNS),
                "model_refs_not_written_this_run": MODEL_REFS,
                "vertex_dataset_refs_not_written_this_run": 1,
            },
            id="test_model_step_lost_for_now_writes_nothing_for_held_runs",
        ),
    ],
)
def test_model_step_that_wrote_nothing_leaves_held_runs_unwritten(
    tmp_path_factory: pytest.TempPathFactory,
    build: Callable[[pytest.TempPathFactory], LinksWorld],
    counters: Dict[str, int],
) -> None:
    world = build(tmp_path_factory)
    _assert_held_runs_unwritten(world)
    assert world.left_in_tracker == EMPTY_SCOPE
    for name, expected in counters.items():
        assert getattr(world.report, name) == expected
    assert not [mcp for mcp in world.mcps if mcp["aspectName"] == "mlModelProperties"]


@pytest.mark.parametrize("step", ["miss-alias", "miss-pinned"])
def test_held_run_aspects_written_empty_when_model_edge_disappears(
    misses: LinksWorld, step: str
) -> None:
    # No written version holds the reference, so the stored edge is replaced.
    run = _task_run(step)
    assert len(_indexes(misses, run, INPUT_ASPECT)) == 1
    assert len(_indexes(misses, run, OUTPUT_ASPECT)) == 1
    assert not _inputs(misses, run)
    assert not _outputs(misses, run)


def test_kept_model_leaves_referencing_runs_unwritten(tmp_path: Path) -> None:
    with _versions_fail_with(_throttled()):
        kept_model = _run_links_world(tmp_path, allow_failures=True)
    # The throttled version list also stops the AutoML output-model lookup, which
    # lists the same versions, so the job's dataset is not written either.
    for run in (USE_RUN, UPLOAD_RUN, IMPORTER_RUN, TRAIN_RUN):
        assert not _indexes(kept_model, run, INPUT_ASPECT)
        assert not _indexes(kept_model, run, OUTPUT_ASPECT)
    assert kept_model.report.model_refs_not_written_this_run == MODEL_REFS
    assert kept_model.report.vertex_dataset_refs_not_written_this_run == 1


def test_model_list_lasting_error_writes_held_aspects_without_model_edges(
    tmp_path: Path,
) -> None:
    with _fault(VertexAIModelExtractor, "_list_models", PermissionDenied("denied")):
        model_list_lost = _run_links_world(tmp_path, allow_failures=True)
    assert sorted(_inputs(model_list_lost, TRAIN_RUN)) == sorted(
        [GCS_PREPARED, DATASET_URN]
    )
    assert _inputs(model_list_lost, UPLOAD_RUN) == [GCS_MODEL]
    for run in HELD_RUNS:
        assert len(_indexes(model_list_lost, run, INPUT_ASPECT)) == 1
        assert len(_indexes(model_list_lost, run, OUTPUT_ASPECT)) == 1
    assert not _inputs(model_list_lost, USE_RUN)
    assert not _outputs(model_list_lost, UPLOAD_RUN)
    assert model_list_lost.report.model_refs_not_written_this_run == MODEL_REFS


def test_task_details_lost_to_a_lasting_error_pick_no_producer(
    tmp_path: Path,
) -> None:
    read_detail = DetailReader.__call__

    def lookup_not_found(
        reader: DetailReader,
        call_kind: str,
        read: Callable[[], object],
        item: Optional[str] = None,
    ) -> DetailResult[object]:
        def not_found() -> object:
            raise NotFound("job gone")

        return read_detail(
            reader,
            call_kind,
            not_found if call_kind == DetailCalls.PIPELINE_LOOKUP else read,
            item,
        )

    with patch.object(DetailReader, "__call__", lookup_not_found):
        world = _run_links_world(tmp_path, {"include_training_jobs": False})

    # A run whose steps were not read is not a run this ingestion read: its
    # labelled versions keep their stored source run.
    assert not [mcp for mcp in world.mcps if mcp["entityUrn"] == UPLOAD_RUN]
    assert not _outputs(world, PIPELINE_RUN)
    assert world.report.model_links_producer_pipeline_run == 0
    assert world.report.model_producer_run_not_read == 2
    assert world.report.model_versions_without_producer == 1


def test_never_started_step_gets_no_edge_and_fallback_may_apply(
    tmp_path: Path,
) -> None:
    def not_started(run: Dict[str, Any]) -> None:
        upload = _task(run, "model-upload")
        upload["state"] = 1
        del upload["startTime"]

    world = _run_links_world(tmp_path, edit_run=not_started)

    assert not [mcp for mcp in world.mcps if mcp["entityUrn"] == UPLOAD_RUN]
    assert sorted(_outputs(world, PIPELINE_RUN)) == sorted(
        [_version_urn("2"), _version_urn("3")]
    )
    assert _inputs(world, USE_RUN) == [_version_urn("2")]
    assert world.report.model_links_producer_pipeline_run == 2


def test_task_runs_held_counted_when_join_is_skipped(tmp_path: Path) -> None:
    with patch.object(
        VertexAISource, "_join_model_links", side_effect=lambda *_a, **_k: iter(())
    ):
        world = _run_links_world(tmp_path)

    assert world.report.model_links_task_runs_held == len(HELD_RUNS)


def test_a_pipeline_run_listed_twice_is_held_once_and_the_last_read_wins(
    tmp_path: Path,
) -> None:
    # The listing is ordered by update time, so a run that updates while it is read
    # comes back on two pages, the second copy being the newer read.
    repeated = json.loads(
        (PIPELINE_TASKS_FIXTURE_DIR / "model_links_run.json").read_text()
    )
    (use,) = [
        artifact
        for entry in _task(repeated, "use-model")["inputs"].values()
        for artifact in entry["artifacts"]
    ]
    use["uri"] = use["uri"].replace("@champion", "@3")

    world = _run_links_world(tmp_path, extra_runs=[repeated])

    assert _training_jobs(world, _version_urn("2")) == [[UPLOAD_RUN]]
    assert _version_urn("2") not in _inputs(world, UPLOAD_RUN)
    assert _inputs(world, USE_RUN) == [_version_urn("3")]
    assert world.report.model_links_task_runs_held == len(HELD_RUNS)
    assert world.report.model_links_task_runs_held_peak == len(HELD_RUNS)


def _name_artifacts_by_metadata_only(run: Dict[str, Any]) -> None:
    for step, side in (("model-upload", "outputs"), ("use-model", "inputs")):
        for entry in _task(run, step)[side].values():
            for artifact in entry["artifacts"]:
                artifact.setdefault("metadata", {}).setdefault(
                    "resourceName", artifact["uri"]
                )
                artifact["uri"] = ""


def _aspects_of(world: LinksWorld) -> List[Tuple[str, str, str]]:
    return sorted(
        (m["entityUrn"], m["aspectName"], json.dumps(m["aspect"], sort_keys=True))
        for m in world.mcps
    )


def test_artifact_without_uri_is_read_by_its_metadata_resource_name(
    base: LinksWorld, tmp_path: Path
) -> None:
    world = _run_links_world(tmp_path, edit_run=_name_artifacts_by_metadata_only)

    assert _outputs(world, UPLOAD_RUN) == [_version_urn("2")]
    assert _inputs(world, USE_RUN) == [_version_urn("2")]
    # Sorted: the phase 1 reads run in threads, so the order of the stream varies.
    assert _aspects_of(world) == _aspects_of(base)


def test_connector_bug_building_a_dataset_leaves_it_unlinked(tmp_path: Path) -> None:
    with patch(f"{_TRAINING_MODULE}.DatasetCustomProperties", side_effect=ValueError):
        world = _run_links_world(tmp_path, allow_failures=True)

    assert DATASET_URN not in {mcp["entityUrn"] for mcp in world.mcps}
    # The read is lost to the bug, so the train run keeps its stored aspects.
    _assert_run_keeps_stored_aspects(world, TRAIN_RUN)
    assert world.report.vertex_dataset_refs_not_written_this_run == 1


BQ_RESOURCE_PATH = "projects/my-proj/datasets/my_ds/tables/my_table"
BQ_URL = f"https://www.googleapis.com/bigquery/v2/{BQ_RESOURCE_PATH}"
BQ_TABLE = "urn:li:dataset:(urn:li:dataPlatform:bigquery,my-proj.my_ds.my_table,PROD)"


def test_a_kept_model_does_not_keep_a_run_naming_another_regions_model(
    tmp_path: Path,
) -> None:
    def edit(run: Dict[str, Any]) -> None:
        # The same model ID as the kept one, in a region this ingestion does not read.
        _leaf(
            run,
            "elsewhere",
            inputs=["projects/123456789012/locations/europe-west4/models/4242@2"],
        )

    with _versions_fail_with(_throttled()):
        world = _run_links_world(tmp_path, edit_run=edit, allow_failures=True)

    # The model is kept: the run naming it in this region keeps its stored aspects.
    assert not _indexes(world, USE_RUN, INPUT_ASPECT)
    assert _indexes(world, _task_run("elsewhere"), INPUT_ASPECT)
    assert not _inputs(world, _task_run("elsewhere"))


EXTRA_FILE = "urn:li:dataset:(urn:li:dataPlatform:gcs,my-bucket/data/extra.csv,PROD)"
READER_RUN = _task_run("reader")


def _add_reader(run: Dict[str, Any]) -> None:
    _leaf(run, "reader", inputs=["gs://my-bucket/data/extra.csv", f"{MODELS}@2"])


@pytest.mark.parametrize(
    "error",
    [PermissionDenied("denied"), NotFound("gone")],
    ids=["refused", "not_found"],
)
def test_runs_using_a_model_whose_version_list_is_lost_for_good_are_written_without_it(
    tmp_path: Path, error: Exception
) -> None:
    with _versions_fail_with(error):
        world = _run_links_world(tmp_path, edit_run=_add_reader, allow_failures=True)

    # The model link is gone and the aspect is written, so a stored link is replaced.
    assert _indexes(world, USE_RUN, INPUT_ASPECT)
    assert not _inputs(world, USE_RUN)
    assert _inputs(world, READER_RUN) == [EXTRA_FILE]
    report = world.report
    assert report.model_refs_version_list_lost == MODEL_REFS + 1
    assert report.model_refs_not_written_this_run == 0
    assert not (
        report.model_links_user
        or report.model_links_producer_task_run
        or report.model_refs_alias_not_held
        or report.model_refs_alias_newer_than_step
        or report.model_refs_untyped_output_unresolved
    )


@pytest.mark.parametrize(
    "error",
    [_throttled(), ValueError("bug")],
    ids=["temporary", "connector_bug"],
)
def test_guard_runs_using_a_model_lost_for_now_keep_their_stored_aspects(
    tmp_path: Path, error: Exception
) -> None:
    with _versions_fail_with(error):
        world = _run_links_world(tmp_path, edit_run=_add_reader, allow_failures=True)

    assert not _indexes(world, USE_RUN, INPUT_ASPECT)
    assert not _indexes(world, READER_RUN, INPUT_ASPECT)
    assert world.report.model_refs_version_list_lost == 0


_REFUSED = "no aiplatform.models.list"


def _listed_model(number: int, error: Exception) -> Any:
    model = gen_mock_model(number)
    assert isinstance(model, MagicMock)
    model.name = f"m{number:02d}"
    model.resource_name = (
        f"projects/123456789012/locations/us-central1/models/{model.name}"
    )
    model.versioning_registry.client.list_model_versions.side_effect = error
    return model


def _reader(name: str, uri: str) -> HeldTaskRun:
    return replace(
        _held(name, uri, typed=False, role=RefRole.INPUT),
        input_dataset_urns=(EXTRA_FILE,),
    )


def _reader_of(model: Any) -> HeldTaskRun:
    return _reader(
        f"reads-{model.name}",
        f"projects/123456789012/locations/us-central1/models/{model.name}@1",
    )


def _join_written_edges(
    source: VertexAISource, runs: List[HeldTaskRun], *, write: bool = True
) -> Dict[str, List[str]]:
    """The input edges of each run the join wrote, the runs it kept left out."""
    for run in runs:
        source.model_usage_tracker.hold_task_run(run)
    written: Dict[str, List[str]] = {}
    for wu in source.pipeline_extractor.gen_held_task_run_aspects(
        source.model_usage_tracker.scope, write=write, datasets_lost_for_now=False
    ):
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, DataProcessInstanceInputClass):
            written[wu.get_urn()] = [e.destinationUrn for e in aspect.inputEdges or []]
    return written


_OTHER_VERSION = replace(
    _version("1", billing_id=BILLING_ID),
    urn=f"urn:li:mlModel:(urn:li:dataPlatform:vertexai,{PROJECT}.model.m01_1,PROD)",
    model_id="m01",
)


def _pipeline_run_output(other_model_error: Optional[Exception]) -> Optional[List[str]]:
    """The pipeline run's output after one ingestion in which it produced 4242@2,
    and m01@1 too when m01's version list is read."""
    source = _links_source()
    tracker = source.model_usage_tracker
    tracker.record_pipeline_run(_run_record())
    written = [_version("2", billing_id=BILLING_ID)]
    if other_model_error is None:
        written.append(_OTHER_VERSION)
    else:
        _write_models(source, [_listed_model(1, other_model_error)])
    for version in written:
        tracker.record_written_version(version)
        tracker.scope.producers[version.urn] = PIPELINE_RUN
    for wu in source.pipeline_extractor.gen_held_task_run_aspects(
        tracker.scope, write=True, datasets_lost_for_now=False
    ):
        aspect = getattr(wu.metadata, "aspect", None)
        if wu.get_urn() == PIPELINE_RUN and isinstance(
            aspect, DataProcessInstanceOutputClass
        ):
            return [edge.destinationUrn for edge in aspect.outputEdges or []]
    return None


def test_only_a_model_kept_for_now_freezes_the_pipeline_run_outputs() -> None:
    assert _pipeline_run_output(None) == sorted([_version_urn("2"), _OTHER_VERSION.urn])
    # Lost for good: the output is rewritten without m01's version, whose stored
    # trainingJobs still names the run until m01 can be read again.
    assert _pipeline_run_output(PermissionDenied(_REFUSED)) == [_version_urn("2")]
    assert _pipeline_run_output(_throttled()) is None


def test_refusal_stop_keeps_the_models_it_skipped_for_good() -> None:
    assert REFUSALS_BEFORE_STOP == 25
    source = _links_source()
    models = [_listed_model(n, PermissionDenied(_REFUSED)) for n in range(1, 31)]
    refused_by_own_call, skipped_by_stop = models[0], models[-1]
    runs = [_reader_of(refused_by_own_call), _reader_of(skipped_by_stop)]

    _write_models(source, models)
    written = _join_written_edges(source, runs)

    assert (
        skipped_by_stop.versioning_registry.client.list_model_versions.call_count == 0
    )
    assert written == {run.run_urn: [EXTRA_FILE] for run in runs}
    assert source.report.model_refs_version_list_lost == 2
    assert source.report.model_refs_not_written_this_run == 0


def test_temporary_error_before_the_refusal_stop_keeps_the_later_models_for_now() -> (
    None
):
    source = _links_source()
    models = [
        *(_listed_model(n, PermissionDenied(_REFUSED)) for n in range(1, 11)),
        _listed_model(11, _throttled()),
        *(_listed_model(n, PermissionDenied(_REFUSED)) for n in range(12, 31)),
    ]
    refused_before, skipped_after = models[0], models[-1]
    runs = [_reader_of(refused_before), _reader_of(skipped_after)]

    _write_models(source, models)
    written = _join_written_edges(source, runs)

    assert written == {runs[0].run_urn: [EXTRA_FILE]}
    assert source.report.model_refs_version_list_lost == 1
    assert source.report.model_refs_not_written_this_run == 1


def test_run_using_a_model_lost_for_good_and_one_kept_for_now_keeps_stored_aspects() -> (
    None
):
    source = _links_source()
    refused = _listed_model(1, PermissionDenied(_REFUSED))
    throttled = _listed_model(2, _throttled())
    both = replace(
        _reader_of(refused), refs=_reader_of(refused).refs + _reader_of(throttled).refs
    )

    _write_models(source, [refused, throttled])
    written = _join_written_edges(source, [both])

    assert written == {}
    assert source.report.model_refs_not_written_this_run == 2
    assert source.report.model_refs_version_list_lost == 0
    assert source.report.external_dataset_refs_not_written_this_run == 1


_REFUSAL = PermissionDenied(_REFUSED)
_LINKED_IN_FULL = [EXTRA_FILE, _version_urn("2")]


@pytest.mark.parametrize(
    "listings,reader_uri,write,linked",
    [
        ([_REFUSAL, None], f"{MODELS}@2", True, _LINKED_IN_FULL),
        ([None, _REFUSAL], f"{MODELS}@2", True, _LINKED_IN_FULL),
        ([ValueError("bug"), _REFUSAL], f"{MODELS}@2", True, None),
        ([_REFUSAL, ValueError("bug")], f"{MODELS}@2", True, None),
        ([_REFUSAL, _throttled()], f"{MODELS}@2", True, None),
        ([_REFUSAL], f"{MODELS}@2", False, None),
        ([_REFUSAL], f"{EUROPE_MODELS}@2", True, [EXTRA_FILE]),
    ],
    ids=[
        "refused_then_written",
        "written_then_refused",
        "bug_then_refusal",
        "refusal_then_bug",
        "refusal_then_temporary",
        "model_step_lost",
        "another_regions_model_with_the_same_id",
    ],
)
def test_a_model_is_lost_for_good_only_when_its_every_listing_here_is_refused(
    listings: List[Optional[Exception]],
    reader_uri: str,
    write: bool,
    linked: Optional[List[str]],
) -> None:
    source = _links_source()
    models = [_links_model(["2"]) for _ in listings]
    for model, error in zip(models, listings, strict=True):
        model.versioning_registry.client.list_model_versions.side_effect = error
    reader = _reader("reader", reader_uri)

    _write_models(source, models)
    written = _join_written_edges(source, [reader], write=write)

    expected = {} if linked is None else {reader.run_urn: sorted(linked)}
    assert {urn: sorted(edges) for urn, edges in written.items()} == expected
    # Unless its version is linked, the reference is left unwritten, never lost.
    model_linked = _version_urn("2") in (linked or [])
    assert source.report.model_refs_not_written_this_run == (0 if model_linked else 1)
    assert source.report.model_refs_version_list_lost == 0


def _name_only_by_metadata(run: Dict[str, Any], step: str, name: object) -> None:
    _leaf(run, step, inputs=[""])
    (artifact,) = [
        artifact
        for entry in _task(run, step)["inputs"].values()
        for artifact in entry["artifacts"]
    ]
    artifact["metadata"] = {"resourceName": name}


@pytest.mark.parametrize(
    "name,by_metadata,table",
    [
        pytest.param(BQ_RESOURCE_PATH, False, BQ_TABLE, id="bigquery_path"),
        pytest.param(BQ_URL, False, BQ_TABLE, id="bigquery_url"),
        pytest.param(
            "gs://my-bucket/data/extra.csv",
            True,
            EXTRA_FILE,
            id="cloud_storage_by_metadata",
        ),
        pytest.param(BQ_RESOURCE_PATH, True, BQ_TABLE, id="bigquery_by_metadata"),
    ],
)
def test_external_dataset_artifact_is_an_input(
    tmp_path: Path, name: str, by_metadata: bool, table: str
) -> None:
    def edit(run: Dict[str, Any]) -> None:
        if by_metadata:
            _name_only_by_metadata(run, "external", name)
        else:
            _leaf(run, "external", inputs=[name])

    world = _run_links_world(tmp_path, edit_run=edit)

    assert _inputs(world, _task_run("external")) == [table]


def test_a_task_run_that_is_not_held_gets_sorted_edges_once_each(
    tmp_path: Path,
) -> None:
    # It names no model or Vertex AI dataset, so it is written at read time; it has
    # no output, so no output aspect is written.
    files = ["zeta.csv", "alpha.csv", "zeta.csv"]
    world = _run_links_world(
        tmp_path,
        edit_run=lambda run: _leaf(
            run, "files-reader", inputs=[f"gs://my-bucket/data/{f}" for f in files]
        ),
    )

    run = _task_run("files-reader")
    assert _inputs(world, run) == [
        f"urn:li:dataset:(urn:li:dataPlatform:gcs,my-bucket/data/{f},PROD)"
        for f in ("alpha.csv", "zeta.csv")
    ]
    assert len(_indexes(world, run, INPUT_ASPECT)) == 1
    assert not _indexes(world, run, OUTPUT_ASPECT)


@pytest.mark.parametrize("name", [None, 123], ids=["no_name", "resource_name_not_text"])
def test_artifact_without_a_usable_name_links_and_counts_nothing(
    base: LinksWorld, tmp_path: Path, name: Optional[int]
) -> None:
    def edit(run: Dict[str, Any]) -> None:
        if name is None:
            _leaf(run, "unnamed", inputs=[""])
        else:
            _name_only_by_metadata(run, "unnamed", name)

    world = _run_links_world(tmp_path, edit_run=edit)

    assert not _inputs(world, _task_run("unnamed"))
    assert (
        world.report.model_links_task_runs_held
        == base.report.model_links_task_runs_held
    )
    assert (
        world.report.artifact_refs_unparseable == base.report.artifact_refs_unparseable
    )
    assert (
        world.report.artifact_refs_not_a_model == base.report.artifact_refs_not_a_model
    )


def test_a_version_does_not_reuse_the_billing_label_of_another_region() -> None:
    source = _links_source()
    _write_models(source, [_links_model(["2"])])
    assert source.model_usage_tracker.scope.written_versions[
        ("4242", "2")
    ].billing_id == (BILLING_ID)

    # Region B has a model with the same ID and a version with the same number, and
    # no label.
    source.model_extractor.reset_regional_caches()
    source.model_usage_tracker.start_scope(PROJECT, "europe-west4")
    unlabelled = _links_model(["2"])
    unlabelled.versioning_registry.client.list_model_versions.return_value[
        0
    ].labels = {}
    _write_models(source, [unlabelled])

    written = source.model_usage_tracker.scope.written_versions
    assert written[("4242", "2")].billing_id is None


@pytest.mark.parametrize(
    "billing_id,expected",
    [
        pytest.param(None, (None, "no_label_no_candidate"), id="unlabelled"),
        pytest.param(BILLING_ID, (PIPELINE_RUN, None), id="labelled"),
    ],
)
def test_a_step_that_only_uses_a_version_is_never_its_producer(
    billing_id: Optional[str], expected: Tuple[Optional[str], Optional[str]]
) -> None:
    version = _version("2", billing_id=billing_id)
    user = _held("use-model", f"{MODELS}@2", typed=False, role=RefRole.INPUT)
    tracker = _tracker([version], [user], [_run_record()] if billing_id else [])

    pick = tracker.pick_producer(version)

    assert (pick.producer_urn, pick.reason) == expected


def test_base_world_counters_and_release(base: LinksWorld) -> None:
    report = base.report
    (jobs,) = _training_jobs(base, _version_urn("1"))
    assert [job.rsplit(".", 1)[-1] for job in jobs] == ["mock_auto_automl_tabular_job"]
    assert report.model_versions_without_producer == 0
    assert _training_jobs(base, _version_urn("2")) == [[UPLOAD_RUN]]
    assert _training_jobs(base, _version_urn("3")) == [[PIPELINE_RUN]]
    assert report.model_links_producer_task_run == 1
    assert report.model_links_producer_pipeline_run == 1
    assert report.model_links_user == 2 + len(_FORMS)
    assert report.model_links_task_runs_held == len(HELD_RUNS)
    assert DATASET_URN in _inputs(base, TRAIN_RUN)
    assert report.vertex_dataset_refs_linked == 1
    assert base.left_in_tracker == EMPTY_SCOPE


def test_misses_world_counts_each_reference_under_its_reason(
    misses: LinksWorld,
) -> None:
    report = misses.report
    assert report.model_refs_not_written_this_run == 3
    assert report.model_refs_alias_not_held == 1
    assert report.vertex_dataset_refs_not_written_this_run == 1
    assert report.artifact_refs_not_a_model == 1
    assert report.artifact_refs_unparseable == 1
    assert report.model_refs_untyped_output_unresolved == 1
    step = _task_run("untyped-unresolved")
    assert not _inputs(misses, step) and not _outputs(misses, step)
    for outside in ("miss-other-project", "miss-other-region"):
        assert not _inputs(misses, _task_run(outside))


def test_only_runs_with_an_unusable_reference_are_recorded_as_counted(
    base: LinksWorld, tmp_path: Path
) -> None:
    calls: List[str] = []
    counted: List[str] = []
    count = VertexAIPipelineExtractor._count_unusable_refs

    def record(
        extractor: VertexAIPipelineExtractor, dpi_urn: str, refs: List[TaskRunRef]
    ) -> None:
        report = extractor.report
        before = report.artifact_refs_not_a_model + report.artifact_refs_unparseable
        count(extractor, dpi_urn, refs)
        calls.append(dpi_urn)
        if report.artifact_refs_not_a_model + report.artifact_refs_unparseable > before:
            counted.append(dpi_urn)

    def listed_twice(
        edit: Callable[[Dict[str, Any]], None],
        name: str,
        edit_again: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> VertexAISourceReport:
        (tmp_path / name).mkdir()
        counted.clear()
        again = json.loads(
            (PIPELINE_TASKS_FIXTURE_DIR / "model_links_run.json").read_text()
        )
        (edit_again or edit)(again)
        with patch.object(
            VertexAIPipelineExtractor,
            "_count_unusable_refs",
            autospec=True,
            side_effect=record,
        ):
            return _run_links_world(
                tmp_path / name, edit_run=edit, extra_runs=[again]
            ).report

    clean = listed_twice(lambda run: None, "clean")
    assert calls and not counted
    assert clean.artifact_refs_not_a_model == base.report.artifact_refs_not_a_model
    assert clean.artifact_refs_unparseable == base.report.artifact_refs_unparseable

    misses = listed_twice(_edit_misses, "misses")
    assert sorted(counted) == sorted(
        [_task_run("not-a-model"), _task_run("unparseable")]
    )
    assert misses.artifact_refs_not_a_model == 1
    assert misses.artifact_refs_unparseable == 1

    # The same step's first read names nothing unusable and its second read does:
    # it is counted from the second read.
    later = listed_twice(
        lambda run: _leaf(run, "not-a-model", inputs=["gs://my-bucket/data/extra.csv"]),
        "later",
        edit_again=lambda run: _leaf(
            run,
            "not-a-model",
            inputs=["projects/123456789012/locations/us-central1/endpoints/77"],
        ),
    )
    assert counted == [_task_run("not-a-model")]
    assert later.artifact_refs_not_a_model == 1


def test_pipeline_kept_after_a_connector_error_counts_none_of_its_references(
    tmp_path: Path,
) -> None:
    # Raised after the task runs' artifacts were read, so the pipeline is kept.
    with _fault(
        VertexAIPipelineExtractor, "_get_pipeline_tasks_metadata", RuntimeError("bug")
    ):
        world = _run_links_world(tmp_path, edit_run=_edit_misses, allow_failures=True)

    assert not [mcp for mcp in world.mcps if "pipeline_task_run" in mcp["entityUrn"]]
    assert world.report.artifact_refs_not_a_model == 0
    assert world.report.artifact_refs_unparseable == 0
    assert world.report.model_refs_not_written_this_run == 0


def test_include_pipelines_off_counts_no_producer_outcome(tmp_path: Path) -> None:
    world = _run_links_world(
        tmp_path, {"include_pipelines": False, "include_training_jobs": False}
    )

    assert world.report.model_producer_run_not_read == 0
    assert world.report.model_versions_without_producer == 0
    assert world.report.model_producer_ambiguous == 0


def test_counter_producer_ambiguous(tmp_path: Path) -> None:
    world = _run_links_world(
        tmp_path, {"include_training_jobs": False}, edit_run=_edit_two_sdk_trains
    )

    assert world.report.model_producer_ambiguous == 1
    assert world.report.model_versions_without_producer == 0


@dataclass
class JoinedRuns:
    source: VertexAISource
    edges: Dict[Tuple[str, str], List[str]]

    def inputs(self, run: HeldTaskRun) -> List[str]:
        return self.edges.get((run.run_urn, "inputEdges"), [])

    def outputs(self, run: HeldTaskRun) -> List[str]:
        return self.edges.get((run.run_urn, "outputEdges"), [])


def _join_held(
    versions: Iterable[WrittenVersion],
    held: Iterable[HeldTaskRun],
    runs: Iterable[PipelineRunRecord] = (),
) -> JoinedRuns:
    """Joins held runs as the region loop does: the producers the model step picks,
    then the aspects of the held runs."""
    source = _links_source()
    tracker = source.model_usage_tracker
    written = list(versions)
    _record(tracker, written, held, runs)
    for version in written:
        pick = tracker.pick_producer(version)
        if pick.producer_urn is not None:
            tracker.scope.producers[version.urn] = pick.producer_urn
    edges: Dict[Tuple[str, str], List[str]] = {}
    for wu in source.pipeline_extractor.gen_held_task_run_aspects(
        tracker.scope, write=True, datasets_lost_for_now=False
    ):
        aspect = getattr(wu.metadata, "aspect", None)
        for edge_field in ("inputEdges", "outputEdges"):
            for edge in getattr(aspect, edge_field, None) or []:
                edges.setdefault((wu.get_urn(), edge_field), []).append(
                    edge.destinationUrn
                )
    return JoinedRuns(source=source, edges=edges)


def test_typed_output_in_a_tie_is_no_input_of_the_steps_that_made_it() -> None:
    # Two typed steps name the version, so the pipeline run is its producer; the
    # version was created while both ran, so neither step used it.
    version = _version("2", billing_id=BILLING_ID)
    first, second = _held("a", f"{MODELS}@2"), _held("c", f"{MODELS}@2")

    joined = _join_held([version], [first, second], [_run_record()])

    assert joined.inputs(first) == joined.inputs(second) == []
    assert joined.source.report.model_refs_typed_output_unresolved == 2


def test_typed_output_with_no_end_time_is_no_input_of_its_step() -> None:
    # No label and no end time: no producer can be picked, and the version was
    # created after the step started.
    version = _version("2")
    step = _held("upload", f"{MODELS}@2", window=(0, None))

    joined = _join_held([version], [step])

    assert joined.inputs(step) == []
    assert joined.source.report.model_refs_typed_output_unresolved == 1


def test_typed_output_of_a_version_made_before_the_step_is_a_use() -> None:
    # A cached or fetching step names a version that existed before it started.
    version = _version("2")
    step = _held(
        "cached", f"{MODELS}@2", window=(VERSION_CREATED + 1, VERSION_CREATED + 2)
    )

    joined = _join_held([version], [step])

    assert joined.inputs(step) == [version.urn]
    assert joined.source.report.model_refs_typed_output_unresolved == 0


def test_untyped_output_created_before_step_is_use(
    base: LinksWorld, tmp_path: Path
) -> None:
    world = _run_links_world(
        tmp_path,
        edit_run=lambda run: _leaf(run, "reader", outputs=[f"{MODELS}@1"]),
    )

    step = _task_run("reader")
    assert _inputs(world, step) == [_version_urn("1")]
    assert not _outputs(world, step)
    assert world.report.model_links_user == base.report.model_links_user + 1
    assert world.report.model_refs_untyped_output_unresolved == 0


@pytest.mark.parametrize(
    "create_millis,window",
    [
        pytest.param(None, (0, 2_000_000), id="no_create_time"),
        pytest.param(VERSION_CREATED, (None, 2_000_000), id="no_step_start"),
        pytest.param(
            VERSION_CREATED + 10, (0, VERSION_CREATED), id="created_after_end"
        ),
    ],
)
def test_untyped_output_unresolved_is_counted(
    create_millis: Optional[int], window: Tuple[Optional[int], int]
) -> None:
    version = _version("1", create_millis=create_millis)
    step = _held("step", f"{MODELS}@1", window=window, typed=False)

    joined = _join_held([version], [step])

    assert not joined.inputs(step) and not joined.outputs(step)
    assert joined.source.report.model_refs_untyped_output_unresolved == 1
    assert joined.source.report.model_links_user == 0
    assert joined.source.report.model_links_producer_task_run == 0


def test_versionless_reference_counts_by_the_side_it_is_on() -> None:
    uri = f"{MODELS}@nope"
    version = _version("1")
    output = _held("writer", uri, typed=False)
    reader = _held("reader", uri, typed=False, role=RefRole.INPUT)

    written = _join_held([version], [output]).source.report
    assert written.model_refs_untyped_output_unresolved == 1
    assert written.model_refs_alias_not_held == 0

    read = _join_held([version], [reader]).source.report
    assert read.model_refs_alias_not_held == 1
    assert read.model_refs_untyped_output_unresolved == 0


def test_untyped_output_label_naming_other_run_vetoes_producer() -> None:
    other_run = f"urn:li:dataProcessInstance:{PROJECT}.pipeline_run.other-pipe"
    version = _version("1", billing_id="999")
    step = _held("step", f"{MODELS}@1", typed=False)
    records = [
        _run_record(),
        PipelineRunRecord(run_urn=other_run, billing_id="999"),
    ]

    joined = _join_held([version], [step], records)

    pick = joined.source.model_usage_tracker.pick_producer(version)
    assert pick.producer_urn == other_run
    assert not joined.outputs(step)
    assert joined.source.report.model_refs_untyped_output_unresolved == 1


def test_typed_output_wins_over_untyped_for_same_version() -> None:
    version = _version("2", billing_id=BILLING_ID)
    typed = _held(
        "model-upload", f"{MODELS}@2", window=(VERSION_CREATED + 1, 3_000_000)
    )
    untyped = _held("sdk-step", f"{MODELS}@2", typed=False)

    labelled = _join_held([version], [typed, untyped], [_run_record()])
    assert labelled.outputs(typed) == [version.urn]
    assert not labelled.outputs(untyped)
    assert labelled.source.report.model_refs_untyped_output_unresolved == 1

    # Without a label, a typed output that passes the time check still wins.
    timed_typed = _held("model-upload", f"{MODELS}@2")
    unlabelled = _join_held([_version("2")], [timed_typed, untyped])
    assert unlabelled.outputs(timed_typed) == [version.urn]
    assert not unlabelled.outputs(untyped)


def test_pipeline_run_no_longer_fallback_gets_empty_output(tmp_path: Path) -> None:
    # Version 3 now has a task-run producer, so the labelled run is nobody's fallback.
    world = _run_links_world(
        tmp_path,
        edit_run=lambda run: _leaf(
            run, "upload-3", typed_outputs=[f"{MODELS}@3"], window=VERSION_WINDOW
        ),
    )

    written = _indexes(world, PIPELINE_RUN, OUTPUT_ASPECT)
    assert len(written) == 1
    assert world.mcps[written[0]]["aspect"]["json"].get("outputEdges", []) == []
    assert _outputs(world, _task_run("upload-3")) == [_version_urn("3")]
    assert world.report.model_links_producer_pipeline_run == 0


def test_unread_pipeline_run_gets_no_output_write(tmp_path: Path) -> None:
    def relabel(run: Dict[str, Any]) -> None:
        run["labels"] = {"vertex-ai-pipelines-run-billing-id": "1000000000000000999"}

    world = _run_links_world(tmp_path, edit_run=relabel)

    assert _indexes(world, PIPELINE_RUN, "dataProcessInstanceProperties")
    assert not _indexes(world, PIPELINE_RUN, OUTPUT_ASPECT)
    assert world.report.model_producer_run_not_read == 2


def test_pipeline_run_output_kept_when_scope_kept_a_model(tmp_path: Path) -> None:
    # A kept model's versions are not read, so the labelled run may still have
    # produced one of them; its stored output edge to that version must survive.
    kept = gen_mock_model(2)
    assert isinstance(kept, MagicMock)
    kept.name = "4343"
    kept.resource_name = "projects/123456789012/locations/us-central1/models/4343"
    kept.versioning_registry.client.list_model_versions.side_effect = _throttled()
    list_models = VertexAIModelExtractor._list_models

    # Listed after model 4242, so the stop on its versions keeps only this model.
    def with_kept_model(extractor: VertexAIModelExtractor) -> List[Any]:
        return [*list_models(extractor), kept]

    with patch.object(VertexAIModelExtractor, "_list_models", new=with_kept_model):
        world = _run_links_world(tmp_path, allow_failures=True)

    assert not [
        mcp
        for mcp in world.mcps
        if "4343" in mcp["entityUrn"] and mcp["aspectName"] == "mlModelProperties"
    ]
    assert not _indexes(world, PIPELINE_RUN, OUTPUT_ASPECT)
    assert _outputs(world, UPLOAD_RUN) == [_version_urn("2")]
    assert _training_jobs(world, _version_urn("3")) == [[PIPELINE_RUN]]
    # Counted by the model step, so it holds although no pipeline run output is written.
    assert world.report.model_links_producer_pipeline_run == 1


OTHER_WRITER = (
    f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run."
    "other-pipe-20261201100000_other-writer"
)


def _other_run(typed_output: str = f"{MODELS}@2") -> Dict[str, Any]:
    run = _root_only_run()
    run["name"] = run["name"].replace("links-pipe", "other-pipe")
    run["displayName"] = "other-pipe"
    run["labels"] = {"vertex-ai-pipelines-run-billing-id": "1000000000000000200"}
    (root,) = run["jobDetail"]["taskDetails"]
    root["taskName"] = "other-pipe-20261201100000"
    _leaf(run, "other-writer", typed_outputs=[typed_output])
    return run


def test_label_scopes_typed_wins_to_labelled_run(tmp_path: Path) -> None:
    def untyped_upload(run: Dict[str, Any]) -> None:
        _into_version_window(run, "model-upload")
        _set_output_schema(run, "model-upload", "system.Model")

    world = _run_links_world(
        tmp_path, edit_run=untyped_upload, extra_runs=[_other_run()]
    )

    version = _version_urn("2")
    trained_by = _training_jobs(world, version)
    assert trained_by == [[UPLOAD_RUN]]
    assert _outputs(world, UPLOAD_RUN) == [version]
    assert _inputs(world, OTHER_WRITER) == [version]
    assert not _outputs(world, OTHER_WRITER)


def test_unlabelled_untyped_maker_beats_typed_pass_through_failing_time_check(
    tmp_path: Path,
) -> None:
    # Version 1 carries no label; the later run's typed output only passes it on.
    world = _run_links_world(
        tmp_path,
        {"include_training_jobs": False},
        edit_run=lambda run: _leaf(
            run, "sdk-train", outputs=[f"{MODELS}@1"], window=VERSION_WINDOW
        ),
        extra_runs=[_other_run(typed_output=f"{MODELS}@1")],
    )

    version = _version_urn("1")
    maker = _task_run("sdk-train")
    assert _training_jobs(world, version) == [[maker]]
    assert _outputs(world, maker) == [version]
    assert _inputs(world, OTHER_WRITER) == [version]
    assert not _outputs(world, OTHER_WRITER)
    assert world.report.model_links_producer_task_run == 2


def test_plain_model_output_with_versioned_resource_name_names_its_producer(
    tmp_path: Path,
) -> None:
    def sdk_upload(run: Dict[str, Any]) -> None:
        _leaf(run, "sdk-upload", outputs=[f"{MODELS}@1"], window=VERSION_WINDOW)
        _set_output_schema(run, "sdk-upload", "system.Model")

    world = _run_links_world(
        tmp_path, {"include_training_jobs": False}, edit_run=sdk_upload
    )

    version = _version_urn("1")
    step = _task_run("sdk-upload")
    assert _training_jobs(world, version) == [[step]]
    assert _outputs(world, step) == [version]


def test_versioned_name_only_in_output_metadata_names_no_producer(
    tmp_path: Path,
) -> None:
    # The URI wins over the metadata, and KFP fills it with a gs:// path.
    def sdk_upload(run: Dict[str, Any]) -> None:
        _leaf(run, "sdk-upload", outputs=[GCS_MODEL_URI], window=VERSION_WINDOW)
        (artifact,) = _task(run, "sdk-upload")["outputs"]["out0"]["artifacts"]
        artifact["schemaTitle"] = "system.Model"
        artifact["metadata"] = {"resourceName": f"{MODELS}@1"}

    world = _run_links_world(
        tmp_path, {"include_training_jobs": False}, edit_run=sdk_upload
    )

    step = _task_run("sdk-upload")
    assert step not in _training_jobs(world, _version_urn("1"))[-1]
    assert _outputs(world, step) == [GCS_MODEL]


SECOND_RUN_ID = "links-pipe-20261202100000"
NAMED = f"{MODELS}@1"
# One time a step ran: its model output, if any, and the minute it ended, if it has.
StepPass = Tuple[Optional[str], Optional[int]]


def _upload_loop(run: Dict[str, Any], root_id: str, passes: List[StepPass]) -> None:
    run["pipelineSpec"]["root"]["dag"]["tasks"]["loop"] = _step_spec(
        "loop", parameterIterator={"itemInput": "item", "items": {"raw": "[1, 2]"}}
    )
    run["pipelineSpec"].setdefault("components", {})["comp-loop"] = {
        "dag": {"tasks": {"sdk-upload": _step_spec("sdk-upload")}}
    }
    loop_id = _detail(run, "loop", parent_id=root_id)
    for index, (output, minute) in enumerate(passes):
        worker_id = _detail(run, f"loop-worker-{index}", parent_id=loop_id)
        _detail(
            run,
            "sdk-upload",
            parent_id=worker_id,
            typed_outputs=[output] if output else [],
            window=("2026-12-02T10:00:00Z", f"2026-12-02T10:{minute or 0:02}:00Z"),
            state=2 if minute is None else 3 if output else 7,
        )
        if minute is None:
            del run["jobDetail"]["taskDetails"][-1]["endTime"]


def _second_run(passes: List[StepPass]) -> Dict[str, Any]:
    run = _root_only_run()
    run["name"] = run["name"].replace(RUN_ID, SECOND_RUN_ID)
    run["labels"] = {}
    (root,) = run["jobDetail"]["taskDetails"]
    root["taskName"] = SECOND_RUN_ID
    _upload_loop(run, root["taskId"], passes)
    return run


def _no_version_entries(world: LinksWorld) -> List[str]:
    entries = [
        context
        for i in world.report.infos
        if i.title == MODEL_OUTPUT_NO_VERSION_TITLE
        for context in i.context
    ]
    assert world.report.pipeline_tasks_model_output_without_version == len(entries)
    return entries


def _entry(run_id: str, task: str = "loop.sdk-upload", project: str = PROJECT) -> str:
    return (
        f"project={project}, region=us-central1, task=links-pipe/{task}, "
        f"newest pipeline run with a model output={run_id}"
    )


@pytest.mark.parametrize(
    ("first", "second", "reported_run"),
    [
        pytest.param([(MODELS, 5)], [(NAMED, 8), (NAMED, 9)], None, id="fixed"),
        pytest.param([(NAMED, 9)], [(MODELS, 5)], None, id="fixed_and_read_first"),
        pytest.param(
            [(NAMED, 5)], [(f"{MODELS}@champion", 9)], SECOND_RUN_ID, id="alias"
        ),
        pytest.param([(MODELS, 5)], [(NAMED, None)], RUN_ID, id="newest_is_running"),
        pytest.param([(MODELS, 5)], [(None, 9)], RUN_ID, id="newest_wrote_no_output"),
        pytest.param(
            [(NAMED, 5)], [(NAMED, 8), (MODELS, 9)], SECOND_RUN_ID, id="guess_ends_last"
        ),
        # The runs overlap: the newest one's guess ended before the other run did.
        pytest.param(
            [(NAMED, 5)],
            [(MODELS, 1), (NAMED, 9)],
            SECOND_RUN_ID,
            id="guess_ends_first",
        ),
        pytest.param(
            [(MODELS, 1), (NAMED, 9)], [(NAMED, 5)], RUN_ID, id="guess_run_read_first"
        ),
        pytest.param([(NAMED, 9)], [(MODELS, 9)], SECOND_RUN_ID, id="same_end"),
    ],
)
def test_model_output_without_version_is_judged_by_the_newest_pipeline_run(
    tmp_path: Path,
    first: List[StepPass],
    second: List[StepPass],
    reported_run: Optional[str],
) -> None:
    world = _run_links_world(
        tmp_path,
        edit_run=lambda run: _upload_loop(run, ROOT_TASK_ID, first),
        extra_runs=[_second_run(second)],
    )

    assert _no_version_entries(world) == (
        [_entry(reported_run)] if reported_run else []
    )


def test_a_lost_artifact_read_keeps_the_entry(tmp_path: Path) -> None:
    read = VertexAIPipelineExtractor._collect_task_run_refs

    def lose_the_named_output(extractor: Any, detail: Any, step_kind: Any) -> Any:
        uris = [a.uri for out in detail.outputs.values() for a in out.artifacts]
        if NAMED in uris:
            raise TypeError("bad artifact")
        return read(extractor, detail, step_kind)

    with patch.object(
        VertexAIPipelineExtractor, "_collect_task_run_refs", lose_the_named_output
    ):
        world = _run_links_world(
            tmp_path,
            edit_run=lambda run: _upload_loop(run, ROOT_TASK_ID, [(MODELS, 5)]),
            extra_runs=[_second_run([(NAMED, 9)])],
            allow_failures=True,
        )

    assert _no_version_entries(world) == [_entry(RUN_ID)]


@pytest.mark.parametrize(
    ("overrides", "reported"),
    [
        pytest.param({"include_models": False}, 0, id="models_off"),
        pytest.param({"include_pipelines": False}, 0, id="pipelines_off"),
        pytest.param({"regions": ["us-central1", "us-east1"]}, 2, id="two_regions"),
    ],
)
def test_model_output_without_version_is_reported_per_project_and_region(
    tmp_path: Path, overrides: Dict[str, object], reported: int
) -> None:
    world = _run_links_world(
        tmp_path,
        overrides,
        # An untyped output, as an SDK upload in a custom step writes it.
        edit_run=lambda run: _leaf(run, "sdk-upload", outputs=[MODELS]),
    )

    assert len(set(_no_version_entries(world))) == reported


@pytest.mark.parametrize("two_projects", [False, True])
def test_a_fix_elsewhere_does_not_hide_a_step(
    tmp_path: Path, two_projects: bool
) -> None:
    """Newer fixed steps of the same name: nested, and in another pipeline or project."""
    fixed = _second_run([(NAMED, 9)])
    _leaf(
        fixed, "sdk-upload", typed_outputs=[NAMED], window=("2026-12-03T10:00:00Z",) * 2
    )
    projects = {}
    if two_projects:
        projects = {RUN_ID: "prod-project", SECOND_RUN_ID: "dev-project"}
    else:
        fixed["pipelineSpec"]["pipelineInfo"]["name"] = "other-pipe"
    original = VertexAIPipelineExtractor._get_pipeline_workunits

    def own_runs_only(
        extractor: VertexAIPipelineExtractor, job: Any, *args: Any, **kwargs: Any
    ) -> Iterable[MetadataWorkUnit]:
        project = extractor._get_scope().project
        if projects.get(job.name, project) == project:
            yield from original(extractor, job, *args, **kwargs)

    def guess(run: Dict[str, Any]) -> None:
        _leaf(run, "sdk-upload", typed_outputs=[MODELS])
        _upload_loop(run, ROOT_TASK_ID, [(NAMED, 9)])

    with patch.object(
        VertexAIPipelineExtractor, "_get_pipeline_workunits", new=own_runs_only
    ):
        world = _run_links_world(
            tmp_path,
            {"project_id": None, "project_ids": sorted(projects.values(), reverse=True)}
            if two_projects
            else {},
            edit_run=guess,
            extra_runs=[fixed],
        )

    project = projects.get(RUN_ID, PROJECT)
    assert _no_version_entries(world) == [_entry(RUN_ID, "sdk-upload", project)]


@pytest.mark.parametrize("closed_early", [False, True])
def test_entries_survive_a_run_that_is_cut_short(closed_early: bool) -> None:
    source = _links_source()
    found = _NewestModelOutput(end_millis=1, names_no_version=True, run_name="run")
    source.pipeline_extractor._newest_model_outputs["task=upload"] = found

    def read_then_fail(_project_id: str) -> Iterable[MetadataWorkUnit]:
        yield MagicMock()
        raise TypeError("bug")

    with (
        patch.object(source, "_projects", [PROJECT]),
        patch.object(source, "_gen_workunits_for_project", read_then_fail),
        patch.object(source, "_resolve_project_regions", return_value={PROJECT: ["r"]}),
    ):
        stream = cast(
            Generator[MetadataWorkUnit, None, None], source.get_workunits_internal()
        )
        next(stream)
        if closed_early:
            stream.close()
        else:
            assert not list(stream)

    assert source.report.pipeline_tasks_model_output_without_version == 1


def test_duplicate_listing_with_an_unlabelled_version_keeps_one_producer(
    tmp_path: Path,
) -> None:
    run = json.loads((PIPELINE_TASKS_FIXTURE_DIR / "model_links_run.json").read_text())
    _leaf(run, "sdk-train", typed_outputs=[f"{MODELS}@1"], window=VERSION_WINDOW)

    world = _run_links_world(
        tmp_path,
        {"include_training_jobs": False},
        edit_run=lambda base: base.update(run),
        extra_runs=[run],
    )

    maker = _task_run("sdk-train")
    assert _training_jobs(world, _version_urn("1")) == [[maker]]
    assert _outputs(world, maker) == [_version_urn("1")]
    assert world.report.model_producer_ambiguous == 0


UPLOAD_PIPE_A = "upload-pipe-20261211222550"
UPLOAD_PIPE_B = "upload-pipe-20261211223200"
REUSE_PIPE = "reuse-pipe-20261211224000"
UPLOAD_A = f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.{UPLOAD_PIPE_A}_model-upload"
IMPORTER_A = (
    f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.{UPLOAD_PIPE_A}_importer"
)
UPLOAD_B = f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.{UPLOAD_PIPE_B}_model-upload"
REUSE = f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.{REUSE_PIPE}_reuse"


def _model_inputs(world: LinksWorld, urn: str) -> List[str]:
    return [u for u in _inputs(world, urn) if u.startswith("urn:li:mlModel:")]


def _alias_moved_by_uploads(versions: List[Any]) -> None:
    # Version 1 predates the first upload run; each upload made its version and took
    # `default`, so version 3 holds it now.
    created = {"1": "22:00:00", "2": "22:27:00", "3": "22:33:00"}
    labels = {"2": "1000000000000000200", "3": "1000000000000000300"}
    for proto in versions:
        proto.version_create_time = datetime.fromisoformat(
            f"2026-12-11T{created[proto.version_id]}+00:00"
        )
        proto.version_aliases = ["default"] if proto.version_id == "3" else []
        proto.labels = (
            {"vertex-ai-pipelines-run-billing-id": labels[proto.version_id]}
            if proto.version_id in labels
            else {}
        )


def _root_only_run() -> Dict[str, Any]:
    run = json.loads((PIPELINE_TASKS_FIXTURE_DIR / "model_links_run.json").read_text())
    run["jobDetail"]["taskDetails"] = [
        d for d in run["jobDetail"]["taskDetails"] if d["parentTaskId"] == "0"
    ]
    run["pipelineSpec"]["root"]["dag"]["tasks"] = {}
    return run


def _reuse_run() -> Dict[str, Any]:
    """A run that starts after version 3 was made, with one step that reads the bare model."""
    run = _root_only_run()
    run["name"] = run["name"].replace("links-pipe-20261201100000", REUSE_PIPE)
    (root,) = run["jobDetail"]["taskDetails"]
    root["taskName"] = REUSE_PIPE
    _leaf(
        run,
        "reuse",
        parent_id=root["taskId"],
        inputs=[MODELS],
        window=("2026-12-11T22:40:00Z", "2026-12-11T22:41:00Z"),
    )
    return run


@pytest.fixture(scope="module")
def upload_runs(tmp_path_factory: pytest.TempPathFactory) -> LinksWorld:
    return _run_links_world(
        tmp_path_factory.mktemp("upload_runs"),
        edit_run=lambda base: base.update(_root_only_run()),
        extra_runs=[
            json.loads(
                (PIPELINE_TASKS_FIXTURE_DIR / f"model_upload_run_{k}.json").read_text()
            )
            for k in ("a", "b")
        ]
        + [_reuse_run()],
        edit_versions=_alias_moved_by_uploads,
    )


def test_upload_step_parent_resolving_to_its_own_version_is_not_linked(
    upload_runs: LinksWorld,
) -> None:
    version = _version_urn("3")

    assert version not in _inputs(upload_runs, UPLOAD_B)
    assert _outputs(upload_runs, UPLOAD_B) == [version]
    assert _training_jobs(upload_runs, version) == [[UPLOAD_B]]
    # The parent model of both upload steps and the importer that reads it, in each run.
    assert upload_runs.report.model_refs_alias_newer_than_step == 4


def test_older_step_does_not_link_a_version_made_after_it_started(
    upload_runs: LinksWorld,
) -> None:
    for step in (IMPORTER_A, UPLOAD_A):
        assert _indexes(upload_runs, step, INPUT_ASPECT)
        assert _model_inputs(upload_runs, step) == []
    assert _outputs(upload_runs, UPLOAD_A) == [_version_urn("2")]


def test_step_started_after_the_alias_holder_was_made_links_it(
    upload_runs: LinksWorld,
) -> None:
    assert _inputs(upload_runs, REUSE) == [_version_urn("3")]


# The offline model's versions are created at 16:00:00 on 21 March 2022.
BEFORE_VERSIONS = ("2022-03-21T15:58:00Z", "2022-03-21T15:59:30Z")
AT_VERSIONS = ("2022-03-21T16:00:00Z", "2022-03-21T16:00:30Z")


def _edit_alias_uses(run: Dict[str, Any]) -> None:
    _leaf(run, "alias-boundary", inputs=[MODELS], window=AT_VERSIONS)
    _leaf(run, "alias-newer", inputs=[f"{MODELS}@champion"], window=BEFORE_VERSIONS)
    _leaf(
        run,
        "alias-newer-typed-output",
        typed_outputs=[f"{MODELS}@champion"],
        window=BEFORE_VERSIONS,
    )
    _leaf(run, "alias-older", inputs=[f"{MODELS}@champion"])


@pytest.fixture(scope="module")
def alias_uses(tmp_path_factory: pytest.TempPathFactory) -> LinksWorld:
    return _run_links_world(
        tmp_path_factory.mktemp("alias_uses"), edit_run=_edit_alias_uses
    )


@pytest.mark.parametrize(
    ("step", "linked"),
    [
        pytest.param("alias-boundary", [], id="created_exactly_when_the_step_started"),
        pytest.param("alias-newer", [], id="named_alias_with_a_newer_holder"),
        pytest.param(
            "alias-newer-typed-output", [], id="typed_output_not_the_producer"
        ),
        pytest.param(
            "alias-older", [_version_urn("2")], id="named_alias_with_an_older_holder"
        ),
    ],
)
def test_alias_use_links_only_a_version_made_before_the_step_started(
    alias_uses: LinksWorld, step: str, linked: List[str]
) -> None:
    run = _task_run(step)

    assert _indexes(alias_uses, run, INPUT_ASPECT)
    assert _model_inputs(alias_uses, run) == linked
    assert not [u for u in _outputs(alias_uses, run) if u.startswith("urn:li:mlModel:")]


def test_alias_uses_that_link_nothing_are_counted(alias_uses: LinksWorld) -> None:
    # The boundary step, the newer named alias and the typed output.
    assert alias_uses.report.model_refs_alias_newer_than_step == 3


@pytest.mark.parametrize(
    ("create_millis", "window"),
    [
        pytest.param(None, (0, 2_000_000), id="version_without_a_create_time"),
        pytest.param(
            VERSION_CREATED, (None, 2_000_000), id="step_without_a_start_time"
        ),
    ],
)
def test_alias_use_with_a_time_missing_links_nothing(
    create_millis: Optional[int], window: Tuple[Optional[int], Optional[int]]
) -> None:
    use = _held("use", MODELS, window=window, typed=False, role=RefRole.INPUT)

    joined = _join_held(
        [_version("1", ("default",), create_millis=create_millis)], [use]
    )

    assert joined.inputs(use) == []
    assert joined.source.report.model_refs_alias_newer_than_step == 1


# Each model or Vertex AI dataset reference adds to exactly one of these.
OUTCOME_COUNTERS = (
    "model_links_producer_task_run",
    "model_links_user",
    "model_links_experiment_output",
    "model_refs_not_written_this_run",
    "model_refs_version_list_lost",
    "model_refs_alias_not_held",
    "model_refs_alias_newer_than_step",
    "model_refs_untyped_output_unresolved",
    "model_refs_typed_output_unresolved",
    "model_refs_experiment_output_unpinned",
    "vertex_dataset_refs_linked",
    "vertex_dataset_refs_not_written_this_run",
    "artifact_refs_not_a_model",
    "artifact_refs_unparseable",
)
OTHER_REGION_MODELS = "https://europe-west4-aiplatform.googleapis.com/v1/projects/123456789012/locations/europe-west4/models/4242"


@dataclass
class _ExecutionJoin:
    source: VertexAISource
    stream: List[MetadataWorkUnit]
    urn: str

    def records(self) -> List[Any]:
        return [
            getattr(wu.metadata, "aspect", None)
            for wu in self.stream
            if wu.get_urn() == self.urn
        ]

    def properties(self) -> List[DataProcessInstancePropertiesClass]:
        return [
            r
            for r in self.records()
            if isinstance(r, DataProcessInstancePropertiesClass)
        ]

    def edges(self, edge_field: str) -> List[str]:
        return sorted(
            edge.destinationUrn
            for record in self.records()
            for edge in getattr(record, edge_field, None) or []
        )

    def edge_records(self) -> List[Any]:
        edge_types = (DataProcessInstanceInputClass, DataProcessInstanceOutputClass)
        return [r for r in self.records() if isinstance(r, edge_types)]

    def outcomes(self) -> int:
        return sum(getattr(self.source.report, name) for name in OUTCOME_COUNTERS)


def _join_execution(
    execution: Any,
    model: Optional[Any] = None,
    write: bool = True,
    written_datasets: Sequence[str] = (),
    models_listed: bool = True,
    datasets_lost: bool = False,
) -> _ExecutionJoin:
    """Phase 1 reads the execution, the model step writes 4242@1 and @2, then the
    join, in the order the region loop writes them."""
    source = _links_source()
    stream = list(
        source.experiment_extractor._gen_run_execution(
            execution, gen_mock_experiment_run(), gen_mock_experiment()
        )
    )
    if models_listed:
        stream += _write_models(source, [model or _links_model(["1", "2"])])
    source.model_usage_tracker.scope.written_dataset_ids.update(written_datasets)
    stream += source.pipeline_extractor.gen_held_task_run_aspects(
        source.model_usage_tracker.scope,
        write=write,
        datasets_lost_for_now=datasets_lost,
    )
    return _ExecutionJoin(source=source, stream=stream, urn=stream[0].get_urn())


@pytest.mark.parametrize(
    ("created", "fact"),
    [
        pytest.param(
            MOCK_EXECUTION_CREATE_TIME,
            "created before this run was logged",
            id="version_created_before_the_run",
        ),
        pytest.param(
            MOCK_CREATE_TIME,
            "created at or after this run was logged",
            id="version_created_as_the_run_was_logged",
        ),
    ],
)
def test_execution_output_links_its_pinned_version_with_when_it_was_created(
    created: datetime, fact: str
) -> None:
    joined = _join_execution(
        gen_mock_experiment_execution(
            "logs-model",
            inputs=["gs://my-bucket/data/prepared"],
            outputs=[
                f"{REST}/{MODELS}@1",
                f"{REST}/{MODELS}@2",
                "gs://my-bucket/model/v2",
            ],
            created=created,
        )
    )

    assert joined.edges("inputEdges") == [GCS_PREPARED]
    assert joined.edges("outputEdges") == sorted(
        [GCS_MODEL, _version_urn("1"), _version_urn("2")]
    )
    first, last = joined.properties()
    assert "model version 4242@2" not in first.customProperties
    expected = first.to_obj()
    expected["customProperties"]["model version 4242@1"] = fact
    expected["customProperties"]["model version 4242@2"] = fact
    assert last.to_obj() == expected
    assert joined.records()[-1] is last
    # An output link, never the version's source run.
    assert joined.urn not in joined.source.model_usage_tracker.scope.producers.values()
    version = _properties(joined.stream)[_version_urn("2")]
    assert joined.urn not in (version.trainingJobs or [])
    report = joined.source.report
    assert report.model_links_experiment_output == joined.outcomes() == 2
    assert (
        report.model_links_task_runs_held == report.model_links_task_runs_held_peak == 1
    )


@pytest.mark.parametrize("missing", ["execution", "version"])
def test_execution_output_fact_is_left_out_when_a_time_is_missing(
    missing: str,
) -> None:
    model = _links_model(["2"])
    if missing == "version":
        listed = model.versioning_registry.client.list_model_versions.return_value
        listed[0].version_create_time = None
    created = None if missing == "execution" else MOCK_EXECUTION_CREATE_TIME

    joined = _join_execution(
        gen_mock_experiment_execution(
            "logs-model", outputs=[f"{REST}/{MODELS}@2"], created=created
        ),
        model,
    )

    assert joined.edges("outputEdges") == [_version_urn("2")]
    assert len(joined.properties()) == 1


@pytest.mark.parametrize(
    ("output", "counter", "models_listed"),
    [
        pytest.param(
            f"{REST}/{MODELS}@champion",
            "model_refs_experiment_output_unpinned",
            True,
            id="alias",
        ),
        pytest.param(
            f"{REST}/{MODELS}@champion",
            "model_refs_experiment_output_unpinned",
            False,
            id="alias_no_model_listed",
        ),
        pytest.param(
            f"{REST}/{MODELS}", "model_refs_experiment_output_unpinned", True, id="bare"
        ),
        pytest.param(
            f"{REST}/{MODELS}@9",
            "model_refs_not_written_this_run",
            True,
            id="version_not_written",
        ),
        # Experiments are read in the first region only.
        pytest.param(
            f"{OTHER_REGION_MODELS}@2",
            "model_refs_not_written_this_run",
            True,
            id="other_region",
        ),
        pytest.param(
            f"{OTHER_REGION_MODELS}@champion",
            "model_refs_not_written_this_run",
            True,
            id="other_region_alias",
        ),
    ],
)
def test_execution_output_links_only_a_pinned_version_this_ingestion_wrote(
    output: str, counter: str, models_listed: bool
) -> None:
    joined = _join_execution(
        gen_mock_experiment_execution("logs-model", outputs=[output]),
        models_listed=models_listed,
    )

    assert joined.edges("outputEdges") == []
    assert getattr(joined.source.report, counter) == joined.outcomes() == 1
    assert len(joined.properties()) == 1


@pytest.mark.parametrize(
    ("uri", "created", "linked"),
    [
        pytest.param(
            f"{REST}/{MODELS}@1",
            MOCK_CREATE_TIME - timedelta(days=1),
            [_version_urn("1")],
            id="pinned_version",
        ),
        pytest.param(
            f"{REST}/{MODELS}@champion",
            MOCK_EXECUTION_CREATE_TIME,
            [_version_urn("2")],
            id="alias_held_by_a_version_created_before",
        ),
        pytest.param(
            f"{REST}/{MODELS}@champion",
            MOCK_CREATE_TIME,
            [],
            id="alias_held_by_a_version_created_at",
        ),
        # Experiments are read in the first region only.
        pytest.param(
            f"{OTHER_REGION_MODELS}@2",
            MOCK_EXECUTION_CREATE_TIME,
            [],
            id="other_region",
        ),
    ],
)
def test_execution_input_links_as_a_task_run_input_does(
    uri: str, created: datetime, linked: List[str]
) -> None:
    joined = _join_execution(
        gen_mock_experiment_execution("reads-model", inputs=[uri], created=created)
    )

    assert joined.edges("inputEdges") == linked
    assert joined.outcomes() == 1
    # Only an output gets a fact.
    assert len(joined.properties()) == 1


@pytest.mark.parametrize("sdk", [True, False], ids=["sdk_wrapper", "proto"])
@pytest.mark.parametrize(
    ("uri", "metadata", "linked"),
    [
        pytest.param(
            f"{REST}/{MODELS}@2", None, [_version_urn("2")], id="uri_without_metadata"
        ),
        pytest.param(
            "",
            {"resourceName": f"{MODELS}@2"},
            [_version_urn("2")],
            id="resource_name_only",
        ),
        pytest.param("", None, [], id="neither"),
    ],
)
def test_execution_artifact_is_read_by_its_uri_or_resource_name(
    uri: str, metadata: Optional[Dict[str, Any]], linked: List[str], sdk: bool
) -> None:
    execution = gen_mock_experiment_execution("logs-model")
    outputs = execution.get_output_artifacts
    assert isinstance(outputs, MagicMock)
    outputs.return_value = [
        gen_mock_metadata_artifact("output-0", uri, metadata, sdk=sdk)
    ]

    joined = _join_execution(execution)

    assert joined.edges("outputEdges") == linked


class TestExecutionLinksThroughTheLineageQuery:
    """The other execution tests read artifacts through the mock's getters (the
    conftest fixture); this one reads them as the connector does, from the
    execution's one lineage query."""

    @pytest.fixture(autouse=True)
    def run_reads_served_by_mocks(self) -> None:
        """Overrides the conftest fixture."""

    def test_versions_named_by_uri_or_resource_name_are_linked(self) -> None:
        execution: Any = gen_mock_experiment_execution("logs-model")
        execution.project = "my-project"
        execution.location = "us-central1"
        execution.credentials = AnonymousCredentials()
        execution.api_client = MagicMock()
        store = "projects/123456789012/locations/us-central1/metadataStores/default/artifacts"
        execution.api_client.query_execution_inputs_and_outputs.return_value = (
            LineageSubgraph(
                artifacts=[
                    Artifact(
                        name=f"{store}/by-name",
                        metadata={"resourceName": f"{MODELS}@champion"},
                    ),
                    Artifact(name=f"{store}/data", uri="gs://my-bucket/data/prepared"),
                    Artifact(name=f"{store}/by-uri", uri=f"{REST}/{MODELS}@2"),
                ],
                events=[
                    Event(artifact=f"{store}/by-name", type_=Event.Type.INPUT),
                    Event(artifact=f"{store}/data", type_=Event.Type.INPUT),
                    Event(artifact=f"{store}/by-uri", type_=Event.Type.OUTPUT),
                ],
            )
        )

        joined = _join_execution(execution)

        assert joined.edges("inputEdges") == sorted([GCS_PREPARED, _version_urn("2")])
        assert joined.edges("outputEdges") == [_version_urn("2")]


@pytest.mark.parametrize(
    ("refused", "edge_records"),
    [pytest.param(False, 2, id="full_read"), pytest.param(True, 0, id="refused_read")],
)
def test_execution_naming_no_model_rewrites_its_edges_only_after_a_full_read(
    refused: bool, edge_records: int
) -> None:
    execution = gen_mock_experiment_execution("logs-nothing")
    inputs = execution.get_input_artifacts
    assert isinstance(inputs, MagicMock)
    if refused:
        inputs.side_effect = PermissionDenied("denied")

    joined = _join_execution(execution)

    assert len(joined.edge_records()) == edge_records
    assert joined.edges("inputEdges") == joined.edges("outputEdges") == []


@pytest.mark.parametrize(
    ("written", "linked", "counter"),
    [
        pytest.param(True, [DATASET_URN], "vertex_dataset_refs_linked", id="written"),
        pytest.param(
            False, [], "vertex_dataset_refs_not_written_this_run", id="not_written"
        ),
    ],
)
def test_execution_links_a_vertex_dataset_as_a_task_run_does(
    written: bool, linked: List[str], counter: str
) -> None:
    execution = gen_mock_experiment_execution(
        "reads-dataset", inputs=[f"{REST}/{DATASETS}", "gs://my-bucket/data/prepared"]
    )

    joined = _join_execution(execution, written_datasets=["5150"] if written else [])

    assert getattr(joined.source.report, counter) == joined.outcomes() == 1
    assert joined.edges("inputEdges") == sorted([GCS_PREPARED, *linked])


@pytest.mark.parametrize(
    ("cause", "names", "counter"),
    [
        pytest.param(
            "model_kept",
            f"{REST}/{MODELS}@2",
            "model_refs_not_written_this_run",
            id="model_kept",
        ),
        pytest.param(
            "model_step_lost",
            f"{REST}/{MODELS}@2",
            "model_refs_not_written_this_run",
            id="model_step_lost",
        ),
        # Held for the join like a model-naming execution.
        pytest.param(
            "model_step_lost",
            f"{REST}/{DATASETS}",
            "vertex_dataset_refs_not_written_this_run",
            id="vertex_dataset_named",
        ),
        # No model listed: only the execution's own name gives the project number.
        pytest.param(
            "dataset_list_lost",
            f"{REST}/{DATASETS}",
            "vertex_dataset_refs_not_written_this_run",
            id="dataset_list_lost_no_model_listed",
        ),
    ],
)
def test_execution_the_join_skips_keeps_its_stored_links(
    cause: str, names: str, counter: str
) -> None:
    model = _links_model(["2"])
    if cause == "model_kept":
        model.versioning_registry.client.list_model_versions.side_effect = _throttled()
    execution = gen_mock_experiment_execution(
        "logs-model",
        inputs=["gs://my-bucket/data/prepared"],
        outputs=[names, "gs://my-bucket/model/v2"],
    )

    joined = _join_execution(
        execution,
        model,
        write=cause != "model_step_lost",
        models_listed=cause != "dataset_list_lost",
        datasets_lost=cause == "dataset_list_lost",
    )

    assert not joined.edge_records()
    assert len(joined.properties()) == 1
    report = joined.source.report
    assert getattr(report, counter) == 1
    assert report.external_dataset_refs_not_written_this_run == 2


@pytest.mark.parametrize("ref", ["@champion", "@2"], ids=["alias", "pinned_version"])
def test_execution_output_of_a_model_whose_version_list_is_lost_counts_as_lost(
    ref: str,
) -> None:
    model = _links_model(["1", "2"])
    model.versioning_registry.client.list_model_versions.side_effect = PermissionDenied(
        _REFUSED
    )

    joined = _join_execution(
        gen_mock_experiment_execution("logs-model", outputs=[f"{REST}/{MODELS}{ref}"]),
        model,
    )

    assert joined.edges("outputEdges") == []
    assert joined.source.report.model_refs_version_list_lost == joined.outcomes() == 1


def test_execution_edges_are_written_once_each_and_sorted() -> None:
    # The written list itself, not the helper's sorted view: an artifact listed twice
    # gives one edge.
    joined = _join_execution(
        gen_mock_experiment_execution(
            "reads-model",
            inputs=[
                f"{REST}/{MODELS}@2",
                "gs://my-bucket/data/prepared",
                "gs://my-bucket/model/v2",
                f"{REST}/{MODELS}@2",
            ],
        )
    )

    (record,) = [
        r for r in joined.edge_records() if isinstance(r, DataProcessInstanceInputClass)
    ]
    assert [edge.destinationUrn for edge in record.inputEdges or []] == sorted(
        [GCS_MODEL, GCS_PREPARED, _version_urn("2")]
    )


def test_an_execution_and_a_task_run_held_in_one_scope_both_link() -> None:
    source = _links_source()
    step = _held("model-upload", f"{MODELS}@1", window=WORLD_WINDOW)
    source.model_usage_tracker.hold_task_run(step)
    stream = list(
        source.experiment_extractor._gen_run_execution(
            gen_mock_experiment_execution("logs-model", outputs=[f"{REST}/{MODELS}@1"]),
            gen_mock_experiment_run(),
            gen_mock_experiment(),
        )
    )
    execution = stream[0].get_urn()
    stream += _write_models(source, [_links_model(["1"])])
    stream += source.pipeline_extractor.gen_held_task_run_aspects(
        source.model_usage_tracker.scope, write=True, datasets_lost_for_now=False
    )

    outputs: Dict[str, List[str]] = {}
    for wu in stream:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, DataProcessInstanceOutputClass):
            outputs[wu.get_urn()] = [e.destinationUrn for e in aspect.outputEdges or []]
    assert source.model_usage_tracker.scope.held.count == 2
    assert outputs[step.run_urn] == outputs[execution] == [_version_urn("1")]
    assert _properties(stream)[_version_urn("1")].trainingJobs == [step.run_urn]


@pytest.mark.parametrize(
    ("version", "with_step"),
    [
        pytest.param(_version("1", ("default",)), False, id="alone"),
        pytest.param(_version("1", ("default",)), True, id="beside_a_step"),
        pytest.param(
            _version("2", ("champion",), billing_id=BILLING_ID),
            True,
            id="beside_a_labelled_step",
        ),
    ],
)
def test_execution_never_competes_with_steps_for_the_source_run(
    version: WrittenVersion, with_step: bool
) -> None:
    output = f"{MODELS}@{version.version_id}"
    step = _held("model-upload", output)
    # Typed and inside the version's creation, which a real execution never is,
    # so only the guard keeps it out.
    execution = replace(_held("logs-model", output), execution=True)

    joined = _join_held(
        [version], [step, execution] if with_step else [execution], [_run_record()]
    )

    producers = joined.source.model_usage_tracker.scope.producers
    assert producers.get(version.urn) == (step.run_urn if with_step else None)
    assert joined.outputs(execution) == [version.urn]

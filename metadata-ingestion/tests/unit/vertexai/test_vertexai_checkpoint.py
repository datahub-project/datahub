import contextlib
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Type
from unittest.mock import MagicMock, patch

import google.cloud.aiplatform as aiplatform
import pytest
from google.api_core.exceptions import PermissionDenied
from google.cloud.aiplatform.metadata.execution import Execution

from datahub.configuration.common import OperationalError
from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import (
    IngestionCheckpointingProviderBase,
    JobId,
)
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.state.checkpoint import Checkpoint
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StateProviderWrapper,
)
from datahub.ingestion.source.state_provider.file_ingestion_checkpointing_provider import (
    FileIngestionCheckpointingProvider,
    FileIngestionStateProviderConfig,
)
from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_constants import (
    CHECKPOINT_READ_ERROR,
    DATAHUB_READ_ERROR_TITLE,
    INCREMENTAL_READS_NO_CONNECTION_TITLE,
    STATE_UNPARSEABLE_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    CheckpointReadError,
)
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAICheckpointState,
    VertexAIPairState,
    VertexAIStateHandler,
    pair_key,
)
from datahub.ingestion.source.vertexai.vertexai_utils import get_project_container
from datahub.metadata.schema_classes import (
    DatahubIngestionCheckpointClass,
    IngestionCheckpointStateClass,
)
from tests.integration.vertexai.mock_vertexai import (
    connect_to_datahub,
    gen_mock_endpoint,
    gen_mock_experiment_run,
    gen_mock_model_evaluation,
    gen_mock_models,
    with_metadata_node,
    with_run_execution,
)
from tests.integration.vertexai.test_vertexai import (
    _patch_vertexai_apis,
    get_pipeline_config,
)
from tests.integration.vertexai.test_vertexai_failure_scope import (
    _EXPERIMENT_EXTRACTOR as EXPERIMENT_EXTRACTOR,
    _read_records,
    enter_world,
    run_twice,
)

VERTEXAI_JOB_ID = JobId("vertexai-incremental-state")
# Releases up to 1.10.0 read this job and fail on a field they do not know.
RELEASED_JOB_ID = JobId("vertexai-checkpoint-state")
STALE_REMOVAL_JOB_ID = StaleEntityRemovalHandler.compute_job_id("vertexai")
PIPELINE_NAME = "vertexai-checkpoint"
MAX_STATE_SIZE = 2**24
PRIOR_STATE = VertexAICheckpointState(
    pairs={pair_key("p", "r"): VertexAIPairState(pipeline_time_millis=5)}
)


def _state_provider(tmp_path: Path) -> FileIngestionCheckpointingProvider:
    return FileIngestionCheckpointingProvider(
        FileIngestionStateProviderConfig(filename=str(tmp_path / "state.json"))
    )


def recipe(tmp_path: Path) -> Dict[str, Any]:
    config = get_pipeline_config(str(tmp_path / "mcps.json"))
    config["pipeline_name"] = PIPELINE_NAME
    config["source"]["config"]["stateful_ingestion"] = {
        "enabled": True,
        "remove_stale_metadata": True,
        "state_provider": {
            "type": "file",
            "config": {"filename": str(tmp_path / "state.json")},
        },
    }
    config["source"]["config"]["skip_unchanged_runs"] = True
    return config


def save_states(
    tmp_path: Path,
    *,
    pairs: Optional[Dict[str, VertexAIPairState]] = None,
    stale_urns: Optional[List[str]] = None,
) -> None:
    """What the last run left behind; None for a state it did not save."""
    provider = _state_provider(tmp_path)
    states: Dict[JobId, Any] = {}
    if pairs is not None:
        states[VERTEXAI_JOB_ID] = VertexAICheckpointState(pairs=pairs)
    if stale_urns is not None:
        states[STALE_REMOVAL_JOB_ID] = GenericCheckpointState(urns=stale_urns)
    for job_id, state in states.items():
        aspect = Checkpoint(
            job_name=job_id, pipeline_name=PIPELINE_NAME, run_id="prior", state=state
        ).to_checkpoint_aspect(MAX_STATE_SIZE)
        assert aspect is not None
        provider.state_to_commit[job_id] = aspect
    provider.commit()


def assert_switch_in_effect(source: Any) -> None:
    """Without this, a test whose switch is on but does nothing reads everything and
    can still pass."""
    assert isinstance(source, VertexAISource)
    if (
        source.config.skip_unchanged_runs
        and source.state_handler.is_checkpointing_enabled()
    ):
        assert source.state_handler.skips_unchanged()


def run_with_file_state(
    tmp_path: Path,
    prior: Optional[VertexAICheckpointState] = None,
    patches: Iterable[Any] = (),
    config_overrides: Optional[Dict[str, Any]] = None,
) -> Pipeline:
    if prior is not None:
        save_states(tmp_path, pairs=prior.pairs)
    config = recipe(tmp_path)
    config["source"]["config"].update(config_overrides or {})
    with contextlib.ExitStack() as stack:
        _patch_vertexai_apis(stack)
        connect_to_datahub(stack)
        for extra in patches:
            stack.enter_context(extra)
        pipeline = Pipeline.create(config)
        assert_switch_in_effect(pipeline.source)
        pipeline.run()
    return pipeline


def committed_job_state(
    tmp_path: Path, job_id: JobId
) -> Optional[VertexAICheckpointState]:
    aspect = _state_provider(tmp_path).get_latest_checkpoint(PIPELINE_NAME, job_id)
    checkpoint = Checkpoint.create_from_checkpoint_aspect(
        job_name=job_id,
        checkpoint_aspect=aspect,
        state_class=VertexAICheckpointState,
    )
    return checkpoint.state if checkpoint else None


def committed_stale_urns(tmp_path: Path) -> Set[str]:
    """The entities that stale removal compares the next ingestion with."""
    checkpoint = Checkpoint.create_from_checkpoint_aspect(
        job_name=STALE_REMOVAL_JOB_ID,
        checkpoint_aspect=_state_provider(tmp_path).get_latest_checkpoint(
            PIPELINE_NAME, STALE_REMOVAL_JOB_ID
        ),
        state_class=GenericCheckpointState,
    )
    return set(checkpoint.state.urns) if checkpoint else set()


def jobs_to_commit(pipeline: Pipeline) -> List[str]:
    """The jobs the run committed; empty when nothing was committed."""
    jobs: List[str] = []
    for _, provider in pipeline.ctx.get_committables():
        assert isinstance(provider, IngestionCheckpointingProviderBase)
        if provider.has_successfully_committed():
            jobs.extend(provider.state_to_commit)
    return jobs


def test_checkpoint_committed_when_run_reports_failure(tmp_path: Path) -> None:
    pipeline = run_with_file_state(
        tmp_path,
        patches=[
            patch.object(
                VertexAISource,
                "_gen_workunits_for_project",
                side_effect=PermissionDenied("x"),
            )
        ],
    )
    assert pipeline.source.get_report().failures
    assert isinstance(
        committed_job_state(tmp_path, VERTEXAI_JOB_ID), VertexAICheckpointState
    )


@pytest.mark.parametrize("skips", [True, False])
def test_an_older_version_finds_no_state_it_cannot_read(
    tmp_path: Path, skips: bool
) -> None:
    pipeline = run_with_file_state(
        tmp_path, config_overrides={"skip_unchanged_runs": skips}
    )
    saved = set(jobs_to_commit(pipeline))
    assert RELEASED_JOB_ID not in saved
    assert saved == {VERTEXAI_JOB_ID, STALE_REMOVAL_JOB_ID}


def test_state_of_a_later_version_loads_without_the_fields_it_added() -> None:
    pair = {"later_field": 1, "pipeline_time_millis": 5}
    state = VertexAICheckpointState.model_validate(
        {"later_field": 1, "pairs": {pair_key("p", "r"): pair}}
    )
    assert state == PRIOR_STATE


def test_saved_fields_of_a_project_and_region_stay_readable() -> None:
    # Saved states outlive the version that wrote them: a field may be added with a
    # default, but not renamed, retyped or removed.
    saved = {
        "pipeline_time_millis": 1,
        "first_window_start_millis": 2,
        "runs_in_flight": {"run": "42"},
        "saved_runs": {"flow": ["run"]},
        "rechecks": {"version": ["run"]},
        "job_window_start_millis": 3,
        "newest_job_create_millis": 4,
        "pipeline_window": {
            "start_millis": 5,
            "own_start_millis": 6,
            "read_all": False,
            "refused_millis": 9,
            "first": True,
        },
        "job_window": {
            "start_millis": 7,
            "own_start_millis": 8,
            "read_all": False,
            "refused_millis": None,
            "first": False,
        },
        "settled_rechecks": {"version": ["run"]},
    }
    loaded = VertexAICheckpointState.model_validate(
        {"older_runs_note_shown": False, "pairs": {"p/r": saved}}
    )
    assert loaded.older_runs_note_shown is False
    assert loaded.pairs["p/r"].model_dump(include=set(saved)) == saved
    # None: not known. An empty value would say that there is nothing.
    assert VertexAIPairState().saved_runs is None
    assert VertexAIPairState().rechecks is None
    assert VertexAICheckpointState().older_runs_note_shown is None


def _models_and_experiments_world(stack: contextlib.ExitStack) -> None:
    connect_to_datahub(stack)
    models = gen_mock_models(2)
    endpoint = gen_mock_endpoint([models[0].resource_name])

    def resources(project: str, cls: Type) -> Any:
        if cls is aiplatform.Model:
            return models
        if cls is aiplatform.Endpoint:
            return [endpoint]
        if cls is aiplatform.ModelEvaluation:
            return [gen_mock_model_evaluation()]
        return []

    built: List[Any] = []

    def resources_with_execution(project: str, cls: Type) -> Any:
        return built if cls is Execution else resources(project, cls)

    enter_world(stack, resources_with_execution)
    # Built after enter_world, which stubs the credentials the SDK objects ask for.
    run = with_metadata_node(gen_mock_experiment_run())
    built.append(with_run_execution(run))
    stack.enter_context(
        patch(
            f"{EXPERIMENT_EXTRACTOR}._list_experiment_runs_rate_limited",
            return_value=[run],
        )
    )


URN_MARKERS = {
    "models": "urn:li:mlModel:",
    "evaluations": ".model_evaluation.",
    "endpoints": ".endpoint.",
    "experiments": "urn:li:container:",
    "experiment_runs": ".experiment_run.",
    "executions": ".execution.",
}


def written_urns(records: List[Dict[str, Any]], kind: str) -> Set[str]:
    """The URNs of `kind` the run wrote; a soft-delete is not a write."""
    return {
        r["entityUrn"]
        for r in records
        if URN_MARKERS[kind] in r["entityUrn"]
        and r["aspect"]["json"].get("removed") is not True
        and (kind != "experiments" or ".experiment." in str(r["aspect"]["json"]))
    }


def test_second_run_on_committed_checkpoint_reads_models_and_experiments_in_full(
    tmp_path: Path,
) -> None:
    # The mock experiments, runs and evaluations carry times, so a time filter
    # on a committed checkpoint would drop them from run 2.
    run2_read_committed: List[bool] = []
    original = StateProviderWrapper.get_last_checkpoint

    def recording(
        wrapper: StateProviderWrapper, job_id: JobId, state_class: Any
    ) -> Any:
        checkpoint = original(wrapper, job_id, state_class)
        if job_id == VERTEXAI_JOB_ID:
            run2_read_committed.append(checkpoint is not None)
        return checkpoint

    def run2_world(stack: contextlib.ExitStack) -> None:
        _models_and_experiments_world(stack)
        stack.enter_context(
            patch.object(
                StateProviderWrapper,
                "get_last_checkpoint",
                autospec=True,
                side_effect=recording,
            )
        )

    runs = run_twice(
        tmp_path,
        healthy=_models_and_experiments_world,
        failing=run2_world,
        recipe_overrides={
            "project_ids": ["test-project-id"],
            "skip_unchanged_runs": True,
        },
    )
    assert run2_read_committed == [True]
    # The switch was in effect.
    assert INCREMENTAL_READS_NO_CONNECTION_TITLE not in {
        info.title for info in runs.run2_report.infos
    }
    for kind in URN_MARKERS:
        first = written_urns(runs.run1, kind)
        assert first, kind
        assert written_urns(runs.run2, kind) == first


# The fake provider answers with the parse error of the framework.
UNPARSEABLE = "unparseable"
SAVED_TIME = VertexAIPairState(pipeline_time_millis=5)


@pytest.mark.parametrize(
    "saved, in_stale_state, ignore_old_state, expected",
    [
        pytest.param(None, False, False, False, id="nothing_saved"),
        pytest.param(None, True, False, True, id="upgrade"),
        pytest.param(None, True, True, False, id="ignore_old_state"),
        pytest.param({"p/r": SAVED_TIME}, False, False, True, id="saved_time"),
        pytest.param({"p/r": VertexAIPairState()}, False, False, False, id="no_time"),
        # A committed checkpoint is a checkpoint, so the stale state is not asked.
        pytest.param({"p/r2": SAVED_TIME}, True, False, False, id="new_region"),
        pytest.param({}, True, False, False, id="empty_checkpoint"),
        pytest.param(UNPARSEABLE, True, False, True, id="unparseable_upgrade"),
        pytest.param(UNPARSEABLE, False, False, False, id="unparseable"),
    ],
)
def test_pair_has_earlier_saved_state(
    saved: Any, in_stale_state: bool, ignore_old_state: bool, expected: bool
) -> None:
    project = get_project_container(
        project_id="p", platform="vertexai", platform_instance=None, env="PROD"
    ).as_urn()

    def last_checkpoint(job_id: JobId, state_class: Any) -> Any:
        if job_id == STALE_REMOVAL_JOB_ID:
            urns = [project] if in_stale_state else []
            return MagicMock(state=GenericCheckpointState(urns=urns))
        pairs = {"p/r": 5} if saved == UNPARSEABLE else saved
        return (
            None
            if pairs is None
            else MagicMock(state=state_class.model_validate({"pairs": pairs}))
        )

    provider = MagicMock()
    provider.get_last_checkpoint.side_effect = last_checkpoint
    handler = VertexAIStateHandler(
        MagicMock(state_provider=provider),
        StatefulStaleMetadataRemovalConfig(
            enabled=True, ignore_old_state=ignore_old_state
        ),
    )
    carry = CarryForward(provider, "vertexai", report=VertexAISourceReport())
    assert handler.has_earlier_state("p", "r", carry) is expected


def test_stale_state_read_lost_to_datahub_raises_checkpoint_read_error_once() -> None:
    provider = MagicMock()
    provider.get_last_checkpoint.side_effect = OperationalError("x")
    carry = CarryForward(provider, "vertexai", report=VertexAISourceReport())
    for _ in range(2):
        with pytest.raises(CheckpointReadError):
            carry.project_ingested_before("p")
    assert provider.get_last_checkpoint.call_count == 1


def test_unexpected_stale_state_error_is_not_taken_for_no_state() -> None:
    provider = MagicMock()
    provider.get_last_checkpoint.side_effect = ValueError("not JSON")
    carry = CarryForward(provider, "vertexai", report=VertexAISourceReport())
    # Each project asks; none may read the failure as nothing saved.
    for _ in range(2):
        with pytest.raises(ValueError):
            carry.last_urns()


def save_payload(tmp_path: Path, payload: bytes) -> None:
    provider = _state_provider(tmp_path)
    provider.state_to_commit = {
        VERTEXAI_JOB_ID: DatahubIngestionCheckpointClass(
            timestampMillis=1,
            pipelineName=PIPELINE_NAME,
            platformInstanceId="",
            runId="prior-run",
            config="",
            state=IngestionCheckpointStateClass(
                formatVersion="1.0", serde="utf-8", payload=payload
            ),
        )
    }
    provider.commit()


def written_models(tmp_path: Path) -> Set[str]:
    return written_urns(_read_records(tmp_path / "mcps.json"), "models")


def unparseable_warnings(pipeline: Pipeline) -> List[Any]:
    return [
        w
        for w in pipeline.source.get_report().warnings
        if w.title == STATE_UNPARSEABLE_TITLE
    ]


MODELS_ONLY = {
    "include_models": True,
    "include_training_jobs": False,
    "include_experiments": False,
    "include_pipelines": False,
    "include_evaluations": False,
}
UNPARSEABLE_PAYLOAD = b'{"pairs": {"p/r": 5}}'


def test_unparseable_saved_state_counts_as_no_state(tmp_path: Path) -> None:
    save_payload(tmp_path, UNPARSEABLE_PAYLOAD)
    pipeline = run_with_file_state(tmp_path, config_overrides=MODELS_ONLY)
    (warning,) = unparseable_warnings(pipeline)
    assert warning.context[0].startswith(VERTEXAI_JOB_ID)
    assert not pipeline.source.get_report().failures
    assert written_models(tmp_path)
    assert VERTEXAI_JOB_ID in jobs_to_commit(pipeline)


def test_switch_off_says_nothing_about_an_unparseable_saved_state(
    tmp_path: Path,
) -> None:
    save_payload(tmp_path, UNPARSEABLE_PAYLOAD)
    pipeline = run_with_file_state(
        tmp_path, config_overrides={"skip_unchanged_runs": False}
    )
    failures = pipeline.source.get_report().failures
    assert (unparseable_warnings(pipeline), list(failures)) == ([], [])
    # The next ingestion starts from this one.
    assert VERTEXAI_JOB_ID in jobs_to_commit(pipeline)


def test_saved_state_that_is_not_json_still_fails_the_project(tmp_path: Path) -> None:
    save_payload(tmp_path, b"not json")
    pipeline = run_with_file_state(tmp_path)
    assert not unparseable_warnings(pipeline)
    assert VERTEXAI_JOB_ID not in jobs_to_commit(pipeline)


def test_models_only_recipe_lost_state_read_fails_the_project(
    tmp_path: Path,
) -> None:
    original_read = FileIngestionCheckpointingProvider.get_latest_checkpoint

    def read(
        provider: FileIngestionCheckpointingProvider,
        pipeline_name: str,
        job_name: JobId,
    ) -> Any:
        if job_name == VERTEXAI_JOB_ID:
            raise OperationalError("x")
        return original_read(provider, pipeline_name, job_name)

    with patch.object(
        FileIngestionCheckpointingProvider,
        "get_latest_checkpoint",
        autospec=True,
        side_effect=read,
    ):
        pipeline = run_with_file_state(
            tmp_path, prior=PRIOR_STATE, config_overrides=MODELS_ONLY
        )
    failures = pipeline.source.get_report().failures
    assert [(f.title, f.message) for f in failures] == [
        (DATAHUB_READ_ERROR_TITLE, CHECKPOINT_READ_ERROR)
    ]
    assert not written_models(tmp_path)
    assert jobs_to_commit(pipeline) == [STALE_REMOVAL_JOB_ID]


def test_stale_removal_state_is_not_read_when_removal_is_off(tmp_path: Path) -> None:
    stateful = recipe(tmp_path)["source"]["config"]["stateful_ingestion"]
    with patch.object(
        FileIngestionCheckpointingProvider,
        "get_latest_checkpoint",
        autospec=True,
        side_effect=FileIngestionCheckpointingProvider.get_latest_checkpoint,
    ) as read:
        run_with_file_state(
            tmp_path,
            prior=PRIOR_STATE,
            config_overrides={
                "stateful_ingestion": {**stateful, "remove_stale_metadata": False}
            },
        )
    assert {call.kwargs["job_name"] for call in read.call_args_list} == {
        VERTEXAI_JOB_ID
    }

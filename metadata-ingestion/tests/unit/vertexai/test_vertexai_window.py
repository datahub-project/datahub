import gc
import json
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from unittest.mock import Mock, patch

import google.cloud.aiplatform as aiplatform
import pytest
from google.api_core.exceptions import (
    GoogleAPICallError,
    NotFound,
    PermissionDenied,
    ServiceUnavailable,
)
from google.cloud.aiplatform import (
    PipelineJob,
    datasets as aiplatform_datasets,
    initializer,
)
from google.cloud.aiplatform_v1.services.pipeline_service.pagers import (
    ListPipelineJobsPager,
)
from google.cloud.aiplatform_v1.types import (
    ListPipelineJobsRequest,
    ListPipelineJobsResponse,
    PipelineJob as PipelineJobProto,
    PipelineJobDetail,
    PipelineState,
    PipelineTaskDetail,
)
from google.rpc.status_pb2 import Status

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import make_data_flow_urn, make_data_job_urn_with_flow
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_constants import (
    INCREMENTAL_READS_NO_CONNECTION_TITLE,
    LINKS_NOT_ADDED_LATER_TITLE,
    OLDER_RUNS_NOT_READ_TITLE,
    PIPELINE_BILLING_LABEL,
    RUN_NOT_READ_AGAIN_TITLE,
    DetailCalls,
    ResourceReads,
)
from datahub.ingestion.source.vertexai.vertexai_models import PipelineContainerKey
from datahub.ingestion.source.vertexai.vertexai_pipeline_extractor import (
    PackedRun,
    PipelineWindow,
    VertexAIPipelineExtractor,
    pack_run,
    unpack_run,
)
from datahub.ingestion.source.vertexai.vertexai_read_ledger import ReadLedger
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    CheckpointReadError,
    Scope,
    StoppedScopes,
)
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAICheckpointState,
    VertexAIPairState,
    VertexAIStateHandler,
    pair_key,
)
from datahub.ingestion.source.vertexai.vertexai_utils import get_project_container
from datahub.metadata.schema_classes import StatusClass
from datahub.utilities.time import datetime_to_ts_millis
from tests.integration.vertexai.mock_vertexai import (
    StoredAspectsGraph,
    connect_to_datahub,
    datahub_http_error,
    gen_mock_dataset,
    gen_mock_links_model,
    gen_mock_model,
    gen_mock_training_automl_job,
    sdk_model_class,
    serve_listings,
)
from tests.unit.vertexai.test_vertexai_checkpoint import (
    PIPELINE_NAME,
    VERTEXAI_JOB_ID,
    assert_switch_in_effect,
    committed_job_state,
    jobs_to_commit,
    save_states,
)

_VERTEXAI = "datahub.ingestion.source.vertexai"
PROJECT = "my-project"
REGION = "us-central1"
OTHER_REGION = "europe-west1"
NOW = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
SAVED = NOW - timedelta(days=1)
PRIOR_MILLIS = datetime_to_ts_millis(SAVED)
FLOW = "pipe-a"
IN_PROGRESS_STATES = (
    "PIPELINE_STATE_PENDING",
    "PIPELINE_STATE_QUEUED",
    "PIPELINE_STATE_RUNNING",
    "PIPELINE_STATE_CANCELLING",
    "PIPELINE_STATE_PAUSED",
)


def ago(**delta: float) -> datetime:
    return NOW - timedelta(**delta)


def run_name(run_id: str, region: str = REGION, project: str = PROJECT) -> str:
    return f"projects/{project}/locations/{region}/pipelineJobs/{run_id}"


def pipeline_run(
    run_id: str,
    updated: Optional[datetime],
    *,
    created: Optional[datetime] = None,
    pipeline: str = FLOW,
    state: str = "PIPELINE_STATE_SUCCEEDED",
    labels: Optional[Dict[str, str]] = None,
    nested: bool = False,
    region: str = REGION,
    project: str = PROJECT,
) -> PipelineJobProto:
    """A run whose pipeline has the step `outer`, holding `inner` when `nested`."""
    created = created or updated or NOW
    inner = {"dag": {"tasks": {"inner": {"componentRef": {"name": "comp-inner"}}}}}
    run = PipelineJobProto(
        name=run_name(run_id, region, project),
        display_name=pipeline,
        create_time=created,
        start_time=created,
        state=getattr(PipelineState, state),
        labels=labels or {},
        pipeline_spec={
            "pipelineInfo": {"name": pipeline},
            "components": {"comp-outer": inner} if nested else {},
            "root": {
                "dag": {"tasks": {"outer": {"componentRef": {"name": "comp-outer"}}}}
            },
        },
        job_detail=PipelineJobDetail(
            task_details=[PipelineTaskDetail(task_id=1, task_name=run_id)]
        ),
    )
    if updated is not None:
        run.update_time = updated
        if state not in IN_PROGRESS_STATES:
            run.end_time = updated
    return run


def with_unreadable_name(run: PipelineJobProto) -> PipelineJobProto:
    """Its `pipelineInfo` is a protobuf value of no kind, which raises when read."""
    PipelineJobProto.pb(run).pipeline_spec.fields["pipelineInfo"].Clear()
    return run


def without_a_urn(run_id: str, updated: datetime) -> PipelineJobProto:
    """A run without a compiled name, whose display name is only a timestamp."""
    run = pipeline_run(run_id, updated, pipeline="-20261101000000")
    PipelineJobProto.pb(run).ClearField("pipeline_spec")
    return run


class FakeVertex:
    """Answers the pipeline reads. It sorts by the order each page request asks
    for, pages by offset, and moves its own clock on with every page, so a run can
    start, change or end while a list is read."""

    def __init__(
        self,
        runs: Iterable[PipelineJobProto],
        *,
        page_size: int = 100,
        page_minutes: int = 0,
        changes: Sequence[Tuple[datetime, PipelineJobProto]] = (),
        now: datetime = NOW,
        host_ahead: timedelta = timedelta(0),
    ) -> None:
        self.runs = {run.name: run for run in runs}
        self.page_size = page_size
        self.page_minutes = page_minutes
        self.changes = list(changes)
        self.now = now
        self.host_ahead = host_ahead
        self.list_requests: List[ListPipelineJobsRequest] = []
        self.gets: List[str] = []
        # By region, by parent or by page token.
        self.list_errors: Dict[str, GoogleAPICallError] = {}
        self.get_errors: Dict[str, GoogleAPICallError] = {}
        # What GetPipelineJob answers when it differs from the listed run.
        self.single_reads: Dict[str, PipelineJobProto] = {}
        self.limiter_depth = 0
        self.calls_outside_limiter = 0

    def clock(self) -> int:
        """The clock of the host that ingests."""
        return datetime_to_ts_millis(self.now + self.host_ahead)

    def _call(self) -> None:
        if not self.limiter_depth:
            self.calls_outside_limiter += 1
        due = [run for at, run in self.changes if at <= self.now]
        self.changes = [(at, run) for at, run in self.changes if at > self.now]
        self.runs.update({run.name: run for run in due})

    def _page(self, request: ListPipelineJobsRequest, **_: Any) -> Any:
        self._call()
        self.list_requests.append(ListPipelineJobsRequest(request))
        region = request.parent.rsplit("/", 1)[-1]
        for place in (region, request.parent, request.page_token):
            if place in self.list_errors:
                raise self.list_errors[place]
        listed = [r for r in self.runs.values() if r.name.startswith(request.parent)]
        if request.filter:
            name, bound = request.filter.split(">=")
            assert name == "update_time"
            since = datetime.fromisoformat(json.loads(bound).replace("Z", "+00:00"))
            listed = [r for r in listed if r.update_time and r.update_time >= since]
        order_field, direction = request.order_by.split(" ")
        listed.sort(
            key=lambda r: (
                getattr(r, order_field) or datetime.min.replace(tzinfo=timezone.utc)
            ),
            reverse=direction == "desc",
        )
        start = int(request.page_token or 0)
        end = start + self.page_size
        page = []
        for run in listed[start:end]:
            message = PipelineJobProto(run)
            PipelineJobProto.pb(message).ClearField("job_detail")
            page.append(message)
        self.now += timedelta(minutes=self.page_minutes)
        return ListPipelineJobsResponse(
            pipeline_jobs=page,
            next_page_token=str(end) if end < len(listed) else "",
        )

    def list_pipeline_jobs(self, request: Dict[str, Any], **_: Any) -> Any:
        first = ListPipelineJobsRequest(request)
        return ListPipelineJobsPager(
            method=self._page, request=first, response=self._page(first)
        )

    def get_pipeline_job(self, name: str, **_: Any) -> PipelineJobProto:
        self._call()
        self.gets.append(name)
        # Each region has its own endpoint, which knows no other region's runs.
        if f"/locations/{initializer.global_config.location}/" not in name:
            raise NotFound(name)
        if name in self.get_errors:
            raise self.get_errors[name]
        if name in self.single_reads:
            return self.single_reads[name]
        if name not in self.runs:
            raise NotFound(name)
        return PipelineJobProto(self.runs[name])

    def __enter__(self) -> None:
        """The rate limiter of the run."""
        self.limiter_depth += 1

    def __exit__(self, *_: object) -> None:
        self.limiter_depth -= 1

    @property
    def filters(self) -> List[str]:
        return [r.filter for r in self.list_requests if not r.page_token]

    @property
    def read(self) -> List[str]:
        return [name.rsplit("/", 1)[-1] for name in self.gets]


@dataclass
class Result:
    vertex: FakeVertex
    pipeline: Pipeline
    records: List[Dict[str, Any]]
    state: Optional[VertexAICheckpointState]

    def pair(self, region: str = REGION) -> VertexAIPairState:
        assert self.state is not None
        return self.state.pairs[pair_key(PROJECT, region)]

    @property
    def saved_millis(self) -> Optional[int]:
        return self.pair().pipeline_time_millis

    @property
    def warning_titles(self) -> List[Optional[str]]:
        return [w.title for w in self.pipeline.source.get_report().warnings]

    def warning_contexts(self, title: str) -> List[str]:
        return [
            context
            for w in self.pipeline.source.get_report().warnings
            if w.title == title
            for context in w.context
        ]

    def aspects(self, name: str) -> List[Tuple[str, Dict[str, Any]]]:
        return [
            (r["entityUrn"], r["aspect"]["json"])
            for r in self.records
            if r.get("aspectName") == name
        ]

    @property
    def pages(self) -> List[Tuple[str, Dict[str, Any]]]:
        """The pipelines written, with their properties."""
        return self.aspects("dataFlowInfo")

    @property
    def folders(self) -> List[str]:
        return [
            urn
            for urn, properties in self.aspects("containerProperties")
            if "pipeline_name" in properties["customProperties"]
        ]

    @property
    def steps(self) -> List[str]:
        return [urn for urn, _ in self.aspects("dataJobInfo")]

    @property
    def written_runs(self) -> Set[str]:
        return {
            urn.rsplit(".", 1)[-1]
            for urn, _ in self.aspects("dataProcessInstanceProperties")
        }

    @property
    def soft_deleted(self) -> Set[str]:
        return {urn for urn, status in self.aspects("status") if status["removed"]}


Listing = Callable[[str, type], List[Any]]


def nothing_listed(region: str, cls: type) -> List[Any]:
    return []


def ingest(
    tmp_path: Path,
    vertex: FakeVertex,
    *,
    listing: Listing = nothing_listed,
    lists_jobs: bool = False,
    connected: bool = True,
    on_source: Optional[Callable[[VertexAISource], None]] = None,
    patches: Iterable[Any] = (),
    run_id: str = "vertexai-window",
    skip_unset: bool = False,
    sink: Optional[Dict[str, Any]] = None,
    **config: Any,
) -> Result:
    """One ingestion of `vertex` over the state file in `tmp_path`. `listing`
    answers every list that is not of pipeline runs; with `lists_jobs`, `vertex`
    answers the training reads itself. Unless `connected`, the connector has no
    DataHub to read from."""
    output = tmp_path / "mcps.json"
    current = {"region": REGION}

    def init(project: str, location: str, **_: Any) -> None:
        current["region"] = location
        initializer.global_config._project = project
        initializer.global_config._location = location

    def listed(cls: type, _caller: Any, **_: Any) -> List[Any]:
        return listing(current["region"], cls)

    recipe: Dict[str, Any] = {
        "run_id": run_id,
        "pipeline_name": PIPELINE_NAME,
        "source": {
            "type": "vertexai",
            "config": {
                "project_ids": [PROJECT],
                "regions": [REGION],
                "include_models": False,
                "include_evaluations": False,
                "include_experiments": False,
                "include_training_jobs": False,
                "use_ml_metadata_for_lineage": False,
                "extract_execution_metrics": False,
                "skip_unchanged_runs": True,
                "rate_limit": True,
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "fail_safe_threshold": 100,
                    "state_provider": {
                        "type": "file",
                        "config": {"filename": str(tmp_path / "state.json")},
                    },
                },
                **config,
            },
        },
        "sink": sink or {"type": "file", "config": {"filename": str(output)}},
    }
    if skip_unset:
        del recipe["source"]["config"]["skip_unchanged_runs"]
    with ExitStack() as stack:
        if connected:
            connect_to_datahub(stack)
        for enter in (
            patch("google.auth.default", return_value=(None, None)),
            patch.object(initializer.global_config, "_project", PROJECT),
            patch.object(initializer.global_config, "_location", REGION),
            patch.object(
                initializer.global_config, "create_client", return_value=vertex
            ),
            patch("google.cloud.aiplatform.init", side_effect=init),
            patch(f"{_VERTEXAI}.vertexai.RateLimiter", return_value=vertex),
            patch(
                f"{_VERTEXAI}.vertexai_pipeline_extractor.get_sys_time",
                side_effect=vertex.clock,
            ),
            patch(
                f"{_VERTEXAI}.vertexai_training_extractor.Model",
                new=sdk_model_class(model=gen_mock_model(1)),
            ),
            serve_listings(f"{_VERTEXAI}.vertexai_model_extractor", side_effect=listed),
            patch(
                f"{_VERTEXAI}.vertexai_training_extractor.get_sys_time",
                side_effect=vertex.clock,
            ),
            patch(f"{_VERTEXAI}.vertexai_state.get_sys_time", side_effect=vertex.clock),
            nullcontext()
            if lists_jobs
            else serve_listings(
                f"{_VERTEXAI}.vertexai_training_extractor", side_effect=listed
            ),
            *patches,
        ):
            stack.enter_context(enter)
        pipeline = Pipeline.create(recipe)
        assert isinstance(pipeline.source, VertexAISource)
        if connected:
            assert_switch_in_effect(pipeline.source)
        if on_source is not None:
            on_source(pipeline.source)
        pipeline.run()
    assert vertex.calls_outside_limiter == 0
    return Result(
        vertex=vertex,
        pipeline=pipeline,
        records=json.loads(output.read_text()) if output.exists() else [],
        state=committed_job_state(tmp_path, VERTEXAI_JOB_ID)
        if (tmp_path / "state.json").exists()
        else None,
    )


def flow_urn(pipeline: str = FLOW) -> str:
    return make_data_flow_urn("vertexai", pipeline, "PROD")


def step_urn(path: str, pipeline: str = FLOW) -> str:
    return make_data_job_urn_with_flow(flow_urn(pipeline), path)


def folder_urn(
    pipeline: str = FLOW, project: str = PROJECT, instance: Optional[str] = None
) -> str:
    return PipelineContainerKey(
        project_id=project,
        platform="vertexai",
        instance=instance,
        env="PROD",
        pipeline_name=pipeline,
    ).as_urn()


PROJECT_URN = get_project_container(
    project_id=PROJECT, platform="vertexai", platform_instance=None, env="PROD"
).as_urn()
# What stale-entity removal remembers of an ingested project with one pipeline.
STALE_URNS = [PROJECT_URN, folder_urn(), flow_urn(), step_urn("outer")]


def later_run(
    tmp_path: Path,
    vertex: FakeVertex,
    *,
    saved: Optional[datetime] = SAVED,
    in_flight: Optional[Dict[str, str]] = None,
    stale_urns: Optional[List[str]] = None,
    regions: Sequence[str] = (REGION,),
    **options: Any,
) -> Result:
    """An ingestion after one that saved `saved` for each region."""
    pair = VertexAIPairState(
        pipeline_time_millis=datetime_to_ts_millis(saved) if saved else None,
        runs_in_flight=in_flight or {},
    )
    save_states(
        tmp_path,
        pairs={pair_key(PROJECT, region): pair for region in regions},
        stale_urns=STALE_URNS if stale_urns is None else stale_urns,
    )
    return ingest(tmp_path, vertex, regions=list(regions), **options)


def first_run(
    tmp_path: Path, vertex: FakeVertex, *, earlier_state: bool, **options: Any
) -> Result:
    """The first windowed ingestion: an upgrade with `earlier_state`, else a new
    install."""
    if earlier_state:
        save_states(tmp_path, stale_urns=STALE_URNS)
    return ingest(tmp_path, vertex, **options)


def raise_on(run_id: str) -> Any:
    """A patch that makes the read of the pipelines stop at that run."""
    write = VertexAIPipelineExtractor._get_pipeline_workunits

    def stop(
        extractor: VertexAIPipelineExtractor, run: Any, *args: Any, **options: Any
    ) -> Iterable[Any]:
        if run.name == run_id:
            raise TypeError("bug")
        yield from write(extractor, run, *args, **options)

    return patch.object(VertexAIPipelineExtractor, "_get_pipeline_workunits", stop)


def millis(at: datetime) -> int:
    return datetime_to_ts_millis(at)


def test_later_run_lists_pipelines_updated_since_saved_time(tmp_path: Path) -> None:
    vertex = FakeVertex(
        [pipeline_run("old", ago(days=3)), pipeline_run("new", ago(hours=1))]
    )
    result = later_run(tmp_path, vertex)
    assert vertex.filters == ['update_time>="2026-11-30T09:50:00Z"']
    assert result.written_runs == {"new"}
    assert result.saved_millis == millis(ago(hours=1))


def test_run_in_flight_at_last_read_is_read_again_by_name(tmp_path: Path) -> None:
    started = pipeline_run(
        "run-1",
        ago(days=2),
        state="PIPELINE_STATE_RUNNING",
        labels={PIPELINE_BILLING_LABEL: "42"},
    )
    # Moves the saved time past the update time of the other, so only its name finds it.
    newer = pipeline_run("run-2", T2)
    first = first_run(tmp_path, FakeVertex([started, newer]), earlier_state=False)
    assert first.pair().runs_in_flight == {started.name: "42"}

    vertex = FakeVertex([started, newer], now=NOW + timedelta(days=1))
    still = ingest(tmp_path, vertex)
    assert vertex.read == ["run-2", "run-1"]
    assert still.pair().runs_in_flight == {started.name: "42"}

    ended = pipeline_run("run-1", ago(days=2))
    last = ingest(tmp_path, FakeVertex([ended, newer], now=NOW + timedelta(days=2)))
    assert last.vertex.read == ["run-2", "run-1"]
    assert last.written_runs >= {"run-1"}
    assert last.pair().runs_in_flight == {}


T1 = ago(hours=3)
T2 = ago(hours=1)


def test_saved_time_held_below_run_kept_after_transient_stop(
    tmp_path: Path, retries_run_out: None
) -> None:
    # t2 is read first and its error stops the reads, so t1 is kept unread.
    vertex = FakeVertex([pipeline_run("t1", T1), pipeline_run("t2", T2)])
    vertex.get_errors[run_name("t2")] = ServiceUnavailable("x")
    result = later_run(tmp_path, vertex)
    assert "t1" not in vertex.read
    assert result.saved_millis == millis(T1) - 1


def test_saved_time_held_below_run_with_transiently_unreadable_details(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex([pipeline_run("t1", T1), pipeline_run("t2", T2)])
    vertex.get_errors[run_name("t1")] = ServiceUnavailable("x")
    result = later_run(tmp_path, vertex)
    assert "t2" in result.written_runs
    assert result.saved_millis == millis(T1) - 1


def test_saved_time_unchanged_when_pipelines_read_is_lost_partway(
    tmp_path: Path,
) -> None:
    vertex = FakeVertex([pipeline_run("t1", T1), pipeline_run("t2", T2)])
    in_flight = {run_name("r"): "42"}
    result = later_run(
        tmp_path,
        vertex,
        in_flight=in_flight,
        include_training_jobs=True,
        patches=[raise_on("t1")],
    )
    assert result.written_runs == {"t2"}
    assert result.saved_millis == PRIOR_MILLIS
    assert result.pair().runs_in_flight == in_flight


def test_saved_time_unchanged_when_every_read_of_project_fails(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("t1", T1)])
    vertex.list_errors[REGION] = PermissionDenied("x")
    result = later_run(tmp_path, vertex)
    assert result.pipeline.source.get_report().failures
    assert result.saved_millis == PRIOR_MILLIS


@pytest.mark.parametrize("include_pipelines", [True, False])
def test_lost_stale_state_read_fails_a_project_with_pipelines_before_any_list(
    include_pipelines: bool, tmp_path: Path
) -> None:
    lost = CheckpointReadError("DataHub is down")
    result = later_run(
        tmp_path,
        FakeVertex([pipeline_run("t1", T1)]),
        include_pipelines=include_pipelines,
        patches=[patch.object(CarryForward, "last_urns", side_effect=lost)],
    )
    assert result.vertex.list_requests == []
    assert bool(result.pipeline.source.get_report().failures) == include_pipelines


def test_saved_time_unchanged_when_run_raises(tmp_path: Path) -> None:
    result = later_run(
        tmp_path,
        FakeVertex([pipeline_run("t1", T1)]),
        patches=[patch.object(CarryForward, "flush", side_effect=RuntimeError("x"))],
    )
    assert result.vertex.read == ["t1"]
    assert result.saved_millis == PRIOR_MILLIS


def test_first_run_reads_runs_changed_in_the_lookback(tmp_path: Path) -> None:
    vertex = FakeVertex(
        [
            pipeline_run("changed-13-days-ago", ago(days=13)),
            pipeline_run("changed-15-days-ago", ago(days=15)),
        ]
    )
    first_run(tmp_path, vertex, earlier_state=True)
    assert vertex.read == ["changed-13-days-ago"]


def test_first_run_reads_run_created_before_lookback_that_ended_inside_it(
    tmp_path: Path,
) -> None:
    vertex = FakeVertex([pipeline_run("long", ago(days=5), created=ago(days=20))])
    first_run(tmp_path, vertex, earlier_state=True)
    assert vertex.read == ["long"]


def test_first_run_with_lost_list_saves_no_time_and_removes_nothing(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex([pipeline_run("t1", T1)])
    vertex.list_errors[REGION] = ServiceUnavailable("x")
    result = first_run(tmp_path, vertex, earlier_state=True, include_training_jobs=True)
    assert result.saved_millis is None
    assert result.pair().first_window_start_millis is None
    assert result.soft_deleted == set()

    again = ingest(
        tmp_path, FakeVertex([pipeline_run("t1", T1)]), include_training_jobs=True
    )
    assert again.vertex.filters == [""]
    assert again.saved_millis == millis(T1)


def test_runs_after_an_empty_first_list_are_read_after_any_gap(tmp_path: Path) -> None:
    empty = first_run(tmp_path, FakeVertex([]), earlier_state=False)
    assert empty.saved_millis == millis(ago(days=14))

    runs = [
        pipeline_run(f"r{day}", NOW + timedelta(days=day), pipeline=f"pipe-{day}")
        for day in (1, 2, 3)
    ]
    later = ingest(tmp_path, FakeVertex(runs, now=NOW + timedelta(days=19)))
    assert set(later.vertex.read) == {"r1", "r2", "r3"}


@pytest.mark.parametrize(
    "earlier_state, state",
    [(False, "PIPELINE_STATE_SUCCEEDED"), (True, "PIPELINE_STATE_RUNNING")],
    ids=["newest_run_of_an_old_pipeline", "old_run_in_flight_at_the_upgrade"],
)
def test_first_run_that_loses_an_old_run_is_a_first_run_again(
    earlier_state: bool, state: str, tmp_path: Path, retries_run_out: None
) -> None:
    runs = [pipeline_run("old", ago(days=300), pipeline="pipe-old", state=state)]
    runs += [
        pipeline_run(f"outside{day}", ago(days=day), pipeline="pipe-b")
        for day in range(20, 300, 20)
    ]
    if earlier_state:
        save_states(tmp_path, stale_urns=STALE_URNS)
    for day in range(1, 5):
        now = NOW + timedelta(days=day)
        runs.append(pipeline_run(f"new{day}", now - timedelta(hours=1)))
        vertex = FakeVertex(runs, now=now)
        if day < 4:
            vertex.get_errors[run_name("old")] = ServiceUnavailable("x")
        result = ingest(tmp_path, vertex)
        assert vertex.filters == [""]
        assert f"new{day}" in result.written_runs
        assert "outside40" not in vertex.read
        assert RUN_NOT_READ_AGAIN_TITLE not in result.warning_titles
        assert (result.saved_millis is not None) == (day == 4)
    assert "old" in result.written_runs
    assert result.saved_millis == millis(now - timedelta(hours=1))


@pytest.mark.parametrize("on_day_6", [None, "held", "list_lost"])
def test_every_run_since_a_held_first_run_is_read(
    on_day_6: Optional[str], tmp_path: Path, retries_run_out: None
) -> None:
    old = pipeline_run("old", ago(days=60), state="PIPELINE_STATE_RUNNING")
    daily = [
        pipeline_run(f"r{day}", NOW + timedelta(days=day)) for day in range(-13, 19)
    ]

    def on_day(day: int) -> FakeVertex:
        return FakeVertex([old, *daily[: day + 14]], now=NOW + timedelta(days=day))

    for day in (0, 6) if on_day_6 else (0,):
        vertex = on_day(day)
        if day and on_day_6 == "list_lost":
            vertex.list_errors[REGION] = ServiceUnavailable("x")
        vertex.get_errors[old.name] = ServiceUnavailable("x")
        held = ingest(tmp_path, vertex)
        assert held.saved_millis is None
        assert held.pair().first_window_start_millis == millis(ago(days=14))

    result = ingest(tmp_path, on_day(19))
    assert set(result.vertex.read) == {"old", *(f"r{day}" for day in range(-13, 19))}
    assert result.saved_millis == millis(NOW + timedelta(days=18))


def test_first_run_reads_its_own_lookback_when_that_starts_earlier(
    tmp_path: Path,
) -> None:
    held = VertexAIPairState(first_window_start_millis=millis(ago(days=2)))
    save_states(tmp_path, pairs={pair_key(PROJECT, REGION): held})
    vertex = FakeVertex(
        [pipeline_run("r1", ago(days=5)), pipeline_run("r2", ago(days=1))]
    )
    ingest(tmp_path, vertex)
    assert set(vertex.read) == {"r1", "r2"}


def test_first_run_reads_runs_in_flight_whatever_their_age(tmp_path: Path) -> None:
    old = [
        pipeline_run(f"old-{state}", ago(days=60), state=state)
        for state in IN_PROGRESS_STATES
    ]
    vertex = FakeVertex([*old, pipeline_run("old-ended", ago(days=60))])
    result = first_run(tmp_path, vertex, earlier_state=True)
    assert set(vertex.read) == {f"old-{state}" for state in IN_PROGRESS_STATES}
    assert set(result.pair().runs_in_flight) == {run.name for run in old}


# `new` was created first, so a list by create time does not give the last change.
OUTSIDE_WINDOW = [
    pipeline_run("old-a1", ago(days=20), created=ago(days=20)),
    pipeline_run("old-a2", ago(days=16), created=ago(days=30)),
    pipeline_run("new-b", ago(days=1), pipeline="pipe-b"),
]


@pytest.mark.parametrize("earlier_state", [False, True])
def test_first_run_reads_newest_run_of_pipelines_outside_window(
    earlier_state: bool, tmp_path: Path
) -> None:
    vertex = FakeVertex(OUTSIDE_WINDOW)
    result = first_run(tmp_path, vertex, earlier_state=earlier_state)
    assert sorted(vertex.read) == ["new-b", "old-a2"]
    assert {urn for urn, _ in result.pages} == {flow_urn(), flow_urn("pipe-b")}


def test_first_run_writes_a_step_that_only_an_older_run_in_flight_shows(
    tmp_path: Path,
) -> None:
    older = pipeline_run(
        "r1", ago(days=30), state="PIPELINE_STATE_RUNNING", nested=True
    )
    newest = pipeline_run("r2", ago(days=20))
    result = first_run(tmp_path, FakeVertex([older, newest]), earlier_state=False)
    assert set(result.steps) == {step_urn("outer"), step_urn("outer.inner")}


def test_run_without_a_pipeline_id_does_not_stop_a_first_run(tmp_path: Path) -> None:
    stable_id = VertexAIPipelineExtractor._get_stable_pipeline_id

    def fails_on_x1(extractor: VertexAIPipelineExtractor, run: PipelineJob) -> str:
        if run.name == "x1":
            raise RuntimeError("boom")
        return stable_id(extractor, run)

    vertex = FakeVertex([pipeline_run("x1", ago(days=20)), OUTSIDE_WINDOW[-1]])
    with patch.object(
        VertexAIPipelineExtractor, "_get_stable_pipeline_id", new=fails_on_x1
    ):
        result = first_run(tmp_path, vertex, earlier_state=False)
    assert "new-b" in result.written_runs


def test_run_state_newer_than_the_sdk_does_not_stop_the_read(tmp_path: Path) -> None:
    newer_state = pipeline_run("newer-state", T1)
    PipelineJobProto.pb(newer_state).state = 99
    vertex = FakeVertex([newer_state, pipeline_run("plain", T2)])
    assert later_run(tmp_path, vertex).written_runs == {"newer-state", "plain"}


def test_later_run_reads_every_pipeline_change_after_a_gap(tmp_path: Path) -> None:
    vertex = FakeVertex(
        [pipeline_run(f"day-{days}", ago(days=days)) for days in (1, 20, 39, 41)]
    )
    later_run(tmp_path, vertex, saved=ago(days=40))
    assert vertex.read == ["day-1", "day-20", "day-39"]


def test_build_failure_reported_by_name_and_window_moves_past(tmp_path: Path) -> None:
    broken = pipeline_run("broken", T1)
    broken.pipeline_spec = {"root": []}
    result = later_run(
        tmp_path, FakeVertex([broken, pipeline_run("good", T2, pipeline="pipe-b")])
    )
    assert result.saved_millis == millis(T2)
    assert [
        "item=broken" in c for c in result.warning_contexts(RUN_NOT_READ_AGAIN_TITLE)
    ] == [True]


def test_refused_run_in_flight_is_read_again_and_not_reported_as_passed(
    tmp_path: Path,
) -> None:
    running = pipeline_run("running", T1, state="PIPELINE_STATE_RUNNING")
    vertex = FakeVertex([running, pipeline_run("newer", T2)])
    vertex.get_errors[running.name] = PermissionDenied("x")
    result = later_run(tmp_path, vertex)
    assert result.pair().runs_in_flight == {running.name: ""}
    assert RUN_NOT_READ_AGAIN_TITLE not in result.warning_titles


def test_only_runs_the_saved_time_has_passed_are_reported_as_skipped(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex(CHANGED)
    vertex.get_errors[run_name("t2")] = PermissionDenied("x")
    vertex.get_errors[run_name("t1")] = ServiceUnavailable("x")
    result = later_run(tmp_path, vertex)
    assert result.saved_millis == millis(T1) - 1
    assert RUN_NOT_READ_AGAIN_TITLE not in result.warning_titles


def test_saved_time_ignores_a_single_read_later_than_the_list(tmp_path: Path) -> None:
    listed_update = ago(minutes=10)
    vertex = FakeVertex([pipeline_run("r1", listed_update)])
    vertex.single_reads[run_name("r1")] = pipeline_run(
        "r1", NOW + timedelta(minutes=50)
    )
    assert later_run(tmp_path, vertex).saved_millis == millis(listed_update)


def test_saved_time_never_later_than_the_first_list_request(tmp_path: Path) -> None:
    def after(minutes: int) -> datetime:
        return NOW + timedelta(minutes=minutes)

    old = [
        pipeline_run(f"r{day}", ago(days=day), created=ago(days=day))
        for day in (1, 2, 3)
    ]
    vertex = FakeVertex(
        old,
        page_size=1,
        page_minutes=10,
        changes=[
            (after(8), pipeline_run("short", after(8), created=after(5))),
            (after(20), pipeline_run("r2", after(20), created=ago(days=2))),
        ],
    )
    first = first_run(tmp_path, vertex, earlier_state=True)
    assert "short" not in vertex.read
    assert first.saved_millis == millis(NOW)

    second = ingest(tmp_path, FakeVertex(vertex.runs.values(), now=after(60)))
    assert "short" in second.vertex.read


def test_run_that_changes_while_pages_are_read_is_listed(tmp_path: Path) -> None:
    runs = [
        pipeline_run(f"r{hours}", ago(hours=hours), created=ago(hours=hours))
        for hours in (1, 2, 3)
    ]
    # Listed by update time, r3 would move to page 1 after page 1 was read.
    changed = pipeline_run("r3", NOW + timedelta(minutes=5), created=ago(hours=3))
    vertex = FakeVertex(
        runs, page_size=1, page_minutes=10, changes=[(changed.update_time, changed)]
    )
    later_run(tmp_path, vertex)
    assert sorted(vertex.read) == ["r1", "r2", "r3"]


def test_run_listed_twice_is_read_once(tmp_path: Path) -> None:
    created = NOW + timedelta(minutes=5)
    vertex = FakeVertex(
        [pipeline_run("r1", T1), pipeline_run("r2", T2)],
        page_size=1,
        page_minutes=10,
        # A run created after page 1 pushes the last run of page 1 to page 2.
        changes=[(created, pipeline_run("r3", created))],
    )
    result = later_run(tmp_path, vertex)
    assert len(vertex.list_requests) == 3
    assert vertex.read == ["r2", "r1"]
    assert result.written_runs == {"r1", "r2"}


@pytest.mark.parametrize("newer_first", [True, False])
def test_newest_copy_of_a_run_listed_twice_is_kept(
    newer_first: bool, tmp_path: Path
) -> None:
    older = pipeline_run("r1", T1, state="PIPELINE_STATE_RUNNING")
    newer = pipeline_run("r1", T2)
    copies = [newer, older] if newer_first else [older, newer]
    vertex = FakeVertex([newer])
    page = ListPipelineJobsResponse(pipeline_jobs=copies)
    with patch.object(FakeVertex, "_page", return_value=page):
        result = later_run(tmp_path, vertex)
    assert vertex.read == ["r1"]
    assert result.saved_millis == millis(T2)
    assert result.pair().runs_in_flight == {}


def test_labels_of_a_run_with_lost_details_keep_the_order_of_the_list(
    tmp_path: Path,
) -> None:
    # Protobuf keeps no order of a map: `step` and `team` swap when a run is packed.
    labels = {"team": "t7", "step": "76", "run": "12"}
    runs = [pipeline_run("r1", T1, labels=labels)]
    parent = f"projects/{PROJECT}/locations/{REGION}"
    (listed,) = FakeVertex(runs).list_pipeline_jobs(
        {"parent": parent, "order_by": "create_time desc"}
    )
    vertex = FakeVertex(runs)
    vertex.get_errors[run_name("r1")] = PermissionDenied("x")
    ((_, page),) = ingest(tmp_path, vertex).pages
    assert page["customProperties"]["labels"] == ",".join(
        f"{name}:{value}" for name, value in listed.labels.items()
    )


class CountingVertex(FakeVertex):
    """Notes how many pipeline runs the connector holds at each request, and at each
    call of `count`."""

    def __init__(self, runs: Iterable[PipelineJobProto], **options: Any) -> None:
        super().__init__(runs, **options)
        self.held: List[int] = []

    def _call(self) -> None:
        super()._call()
        self.count()

    def count(self) -> None:
        self.held.append(sum(isinstance(o, PipelineJob) for o in gc.get_objects()))


@pytest.mark.parametrize("switch", [True, False])
def test_listed_and_read_runs_are_not_held(switch: bool, tmp_path: Path) -> None:
    runs = [pipeline_run(f"r{n}", ago(minutes=n)) for n in range(1, 21)]
    vertex = CountingVertex(runs, page_size=2)
    flow_run = VertexAIPipelineExtractor._flow_run

    def counted(extractor: VertexAIPipelineExtractor, run: PipelineJob) -> Any:
        vertex.count()
        return flow_run(extractor, run)

    # The last look at the listed runs makes no request.
    last_look = patch.object(VertexAIPipelineExtractor, "_flow_run", counted)
    first_run(
        tmp_path,
        vertex,
        earlier_state=False,
        skip_unchanged_runs=switch,
        patches=[last_look],
    )
    assert (len(vertex.list_requests), len(vertex.gets)) == (10, 20)
    assert max(vertex.held) - vertex.held[0] <= 3


def test_runs_of_one_pipeline_share_its_spec(tmp_path: Path) -> None:
    runs = [pipeline_run(f"r{n}", ago(hours=n)) for n in range(1, 4)]
    for run, keys in zip(runs, ("abcdefgh", "hgfedcba", "badcfehg"), strict=True):
        spec = PipelineJobProto.pb(run).pipeline_spec
        spec["deploymentSpec"] = {"image": run.name}
        for key in keys:
            spec[key] = key
    windows: List[PipelineWindow] = []
    from_list: List[PackedRun] = []
    choose = VertexAIPipelineExtractor._choose_runs

    def noted(extractor: VertexAIPipelineExtractor, window: PipelineWindow) -> Any:
        windows.append(replace(window))
        from_list.extend(run.packed for run in window.listed)
        return choose(extractor, window)

    noting = patch.object(VertexAIPipelineExtractor, "_choose_runs", noted)
    vertex = FakeVertex(runs)
    for name, run in vertex.runs.items():
        vertex.single_reads[name] = PipelineJobProto(run)
        PipelineJobProto.pb(vertex.single_reads[name]).pipeline_spec["new"] = "x"
    # What is noted of a run is replaced by what its own read says.
    first_run(tmp_path, vertex, earlier_state=False, patches=[noting])
    assert len(vertex.gets) == 3
    (listed,) = [window.listed for window in windows if window.listed]
    assert len(listed) == 3
    for packed in (from_list, [run.packed for run in listed]):
        assert len({id(run.spec) for run in packed}) == 1


def test_unpacked_run_is_without_its_deployment_and_task_details() -> None:
    message = pipeline_run("r1", T2, created=T1, labels={"team": "a"}, nested=True)
    PipelineJobProto.pb(message).pipeline_spec["deploymentSpec"] = {"image": "a"}
    message.error = Status(code=3, message="x")
    packed = pack_run(Mock(gca_resource=message), {})
    assert "pipeline_spec" not in PipelineJobProto.deserialize(packed.message)
    with (
        patch("google.auth.default", return_value=(None, None)),
        patch.object(initializer.global_config, "create_client"),
    ):
        unpacked = unpack_run(PipelineJob, packed)
    del PipelineJobProto.pb(message).pipeline_spec["deploymentSpec"]
    PipelineJobProto.pb(message).ClearField("job_detail")
    assert unpacked.gca_resource == message
    assert unpacked.resource_name == message.name


def test_list_lost_partway_sets_no_window(
    tmp_path: Path, retries_run_out: None
) -> None:
    runs = [without_a_urn("r1", ago(hours=1))]
    runs += [pipeline_run(f"r{n}", ago(hours=n)) for n in range(2, 4)]
    vertex = FakeVertex(runs, page_size=2)
    vertex.list_errors["2"] = ServiceUnavailable("x")
    result = first_run(tmp_path, vertex, earlier_state=True)
    assert vertex.gets == []
    assert result.soft_deleted == set()
    # The list is what was lost, not a run on a page that came before.
    warnings = result.pipeline.source.get_report().warnings
    assert not [c for w in warnings for c in w.context if "item=r1" in c]
    assert ingest(tmp_path, FakeVertex(runs)).vertex.filters == [""]


@pytest.mark.parametrize("error", [PermissionDenied("x"), NotFound("x")])
def test_run_with_lost_details_is_written_as_listed(
    error: GoogleAPICallError, tmp_path: Path
) -> None:
    runs = [pipeline_run("r1", T1, labels={"team": "one"})]
    runs.append(pipeline_run("r2", T2, labels={"team": "two"}, nested=True))
    vertex = FakeVertex(runs)
    vertex.get_errors[run_name("r2")] = error
    result = later_run(tmp_path, vertex)
    assert len(vertex.list_requests) == 1
    assert result.written_runs == {"r1", "r2"}
    # It keeps its place in the order of the runs, so it writes the pipeline.
    ((_, page),) = result.pages
    assert page["customProperties"]["labels"] == "team:two"
    assert result.steps == [step_urn("outer"), step_urn("outer.inner")]
    assert result.saved_millis == millis(T2)


def test_run_without_an_update_time_is_placed_by_its_create_time(
    tmp_path: Path,
) -> None:
    old = pipeline_run("old", None, created=ago(days=60))
    new = pipeline_run("new", None, created=ago(days=1))
    # A run that cannot be placed is read.
    timeless = pipeline_run("timeless", None)
    timeless.create_time = None
    vertex = FakeVertex([pipeline_run("r1", ago(days=1)), old, new, timeless])
    first_run(tmp_path, vertex, earlier_state=False)
    assert vertex.read == ["r1", "new", "timeless"]


def test_first_run_reads_one_old_run_of_those_without_a_pipeline_urn(
    tmp_path: Path,
) -> None:
    vertex = FakeVertex([without_a_urn(f"u{n}", ago(days=60 + n)) for n in range(3)])
    first_run(tmp_path, vertex, earlier_state=False)
    assert vertex.read == ["u0"]


@pytest.mark.parametrize("stateful", [False, True])
def test_other_runs_are_written_when_a_spec_is_unreadable(
    stateful: bool, tmp_path: Path
) -> None:
    vertex = FakeVertex(
        [with_unreadable_name(pipeline_run("bad", T2)), pipeline_run("good", T1)]
    )
    off: Dict[str, Any] = {
        "skip_unchanged_runs": False,
        "stateful_ingestion": {"enabled": False},
    }
    result = ingest(tmp_path, vertex, **({} if stateful else off))
    assert result.written_runs == {"good"}
    # Only stale removal needs to know the pipeline of every run.
    assert bool(result.pipeline.source.get_report().failures) == stateful


def test_every_old_run_with_an_unreadable_spec_is_read(tmp_path: Path) -> None:
    runs = [pipeline_run(f"bad{n}", ago(days=60 + n)) for n in range(2)]
    vertex = FakeVertex(map(with_unreadable_name, runs))
    first_run(tmp_path, vertex, earlier_state=False)
    assert vertex.read == ["bad0", "bad1"]


R1 = pipeline_run("r1", ago(hours=1), created=ago(hours=9), labels={"team": "one"})
R2 = pipeline_run("r2", ago(hours=5), created=ago(hours=6), labels={"team": "two"})


def test_pipeline_page_written_from_the_run_that_changed_last(tmp_path: Path) -> None:
    later = later_run(tmp_path, FakeVertex([R1, R2]))
    (tmp_path / "state.json").unlink()
    full = ingest(tmp_path, FakeVertex([R1, R2]))
    assert later.pages == full.pages
    assert [(urn, page["customProperties"]["labels"]) for urn, page in later.pages] == [
        (flow_urn(), "team:one")
    ]
    assert (later.folders, later.steps) == ([folder_urn()], [step_urn("outer")])


def test_run_in_flight_read_by_name_leaves_the_pipeline_page(tmp_path: Path) -> None:
    r1 = pipeline_run("r1", ago(days=3), state="PIPELINE_STATE_RUNNING")
    r2 = pipeline_run("r2", ago(days=2))
    result = later_run(tmp_path, FakeVertex([r1, r2]), in_flight={r1.name: ""})
    assert result.vertex.read == ["r1"]
    assert result.written_runs == {"r1"}
    assert (result.pages, result.folders, result.steps) == ([], [], [])
    # Not written, so they must be kept or stale-entity removal deletes them.
    assert not {folder_urn(), flow_urn(), step_urn("outer")} & result.soft_deleted


def test_first_run_old_run_in_flight_that_changed_last_writes_the_page(
    tmp_path: Path,
) -> None:
    r1 = pipeline_run("r1", ago(days=16), state="PIPELINE_STATE_RUNNING")
    r2 = pipeline_run("r2", ago(days=20))
    result = first_run(tmp_path, FakeVertex([r1, r2]), earlier_state=True)
    assert result.vertex.read == ["r1"]
    assert [urn for urn, _ in result.pages] == [flow_urn()]


def test_run_read_by_name_writes_a_step_datahub_does_not_have(tmp_path: Path) -> None:
    running = pipeline_run(
        "r1", ago(days=3), state="PIPELINE_STATE_RUNNING", nested=True
    )
    result = later_run(tmp_path, FakeVertex([running]), in_flight={running.name: ""})
    assert result.steps == [step_urn("outer.inner")]
    assert (result.pages, result.folders) == ([], [])


def test_run_read_by_name_writes_a_pipeline_datahub_does_not_have(
    tmp_path: Path,
) -> None:
    running = pipeline_run("r1", ago(days=3), state="PIPELINE_STATE_RUNNING")
    result = later_run(
        tmp_path,
        FakeVertex([running]),
        in_flight={running.name: ""},
        stale_urns=[PROJECT_URN],
    )
    assert [urn for urn, _ in result.pages] == [flow_urn()]
    assert (result.folders, result.steps) == ([folder_urn()], [step_urn("outer")])


def with_second_step(run: PipelineJobProto) -> PipelineJobProto:
    """Adds the step `second`, which depends on `outer`."""
    step = {"componentRef": {"name": "comp-outer"}}
    run.pipeline_spec = {
        "pipelineInfo": {"name": FLOW},
        "root": {
            "dag": {
                "tasks": {
                    "outer": step,
                    "second": {**step, "dependentTasks": ["outer"]},
                }
            }
        },
    }
    return run


def test_step_left_as_stored_keeps_its_browse_path_until_no_run_is_left(
    tmp_path: Path,
) -> None:
    slow = with_second_step(
        pipeline_run("slow", ago(days=3), state="PIPELINE_STATE_RUNNING")
    )
    newer = with_second_step(pipeline_run("newer", ago(hours=5)))
    other = pipeline_run("b1", ago(hours=1), pipeline="pipe-b")
    days = [
        ingest(
            tmp_path,
            FakeVertex(runs, now=NOW + timedelta(days=day)),
            platform_instance="inst",
        )
        for day, runs in enumerate(
            [[slow, newer, other], [slow, newer, other], [newer, other], [other]]
        )
    ]
    flow = make_data_flow_urn("vertexai", FLOW, "PROD", platform_instance="inst")
    outer, second = (
        make_data_job_urn_with_flow(flow, path) for path in ("outer", "second")
    )
    path_key = (second, "browsePathsV2", None)

    assert set(days[1].vertex.read) == {"slow", "b1"}
    assert [
        record["aspectName"]
        for record in days[1].records
        if record["entityUrn"] == second
    ] == ["dataJobInputOutput"]
    assert folder_urn(instance="inst") in {
        entry["id"] for entry in stored(days[0])[path_key]["path"]
    }
    assert stored(*days[:3])[path_key] == stored(days[0])[path_key]
    assert [{outer, second} & day.soft_deleted for day in days] == [
        set(),
        set(),
        set(),
        {outer, second},
    ]


def test_records_of_other_threads_between_those_of_a_pipeline_keep_its_browse_paths(
    tmp_path: Path,
) -> None:
    other = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dataProcessInstance:job", aspect=StatusClass(removed=False)
    ).as_workunit()
    read = VertexAISource.get_workunits_internal

    def mixed(source: VertexAISource) -> Iterable[MetadataWorkUnit]:
        for workunit in read(source):
            yield workunit
            yield other

    paths = []
    for name, patches in (
        ("plain", []),
        ("mixed", [patch.object(VertexAISource, "get_workunits_internal", mixed)]),
    ):
        (tmp_path / name).mkdir()
        run = with_second_step(pipeline_run("run", ago(hours=1)))
        result = ingest(
            tmp_path / name,
            FakeVertex([run]),
            patches=patches,
            platform_instance="inst",
        )
        paths.append(
            {k: v for k, v in stored(result).items() if k[1] == "browsePathsV2"}
        )
    flow = make_data_flow_urn("vertexai", FLOW, "PROD", platform_instance="inst")
    step = make_data_job_urn_with_flow(flow, "second")
    assert {flow, step} <= {urn for urn, _, _ in paths[0]}
    assert paths[1] == paths[0]


def removal_off(tmp_path: Path) -> Dict[str, Any]:
    return {
        "enabled": True,
        "remove_stale_metadata": False,
        "state_provider": {
            "type": "file",
            "config": {"filename": str(tmp_path / "state.json")},
        },
    }


def test_run_read_by_name_does_not_trust_a_stale_state_no_longer_saved(
    tmp_path: Path,
) -> None:
    # The pipeline was first written after stale removal was switched off.
    r1 = pipeline_run("r1", ago(days=3), state="PIPELINE_STATE_RUNNING")
    r2 = pipeline_run("r2", ago(days=2))
    result = later_run(
        tmp_path,
        FakeVertex([r1, r2]),
        in_flight={r1.name: ""},
        stale_urns=[PROJECT_URN],
        stateful_ingestion=removal_off(tmp_path),
    )
    assert result.written_runs == {"r1"}
    assert (result.pages, result.folders, result.steps) == ([], [], [])


def test_boundary_runs_reread_rewrite_same_events(tmp_path: Path) -> None:
    runs = [pipeline_run("r1", T2, created=T1)]
    first = first_run(tmp_path, FakeVertex(runs), earlier_state=False)
    second = ingest(tmp_path, FakeVertex(runs, now=NOW + timedelta(days=1)))
    assert second.vertex.read == ["r1"]
    events = first.aspects("dataProcessInstanceRunEvent")
    assert [event["timestampMillis"] for _, event in events] == [millis(T1), millis(T2)]
    assert second.aspects("dataProcessInstanceRunEvent") == events
    assert second.saved_millis == first.saved_millis


CHANGED = [pipeline_run("t1", T1), pipeline_run("t2", T2)]


@dataclass
class Reads:
    """Lists of one model, one AutoML job and its dataset, each of which can fail."""

    errors: Dict[type, Exception] = field(default_factory=dict)
    regions: Sequence[str] = (REGION, OTHER_REGION)
    model: Any = field(default_factory=gen_mock_links_model)

    def __call__(self, region: str, cls: type) -> List[Any]:
        if region in self.regions and cls in self.errors:
            raise self.errors[cls]
        listed: Dict[type, List[Any]] = {
            aiplatform.Model: [self.model],
            aiplatform.AutoMLTabularTrainingJob: [gen_mock_training_automl_job()],
            aiplatform_datasets.TabularDataset: [gen_mock_dataset()],
        }
        return listed.get(cls, [])


def run_with(
    tmp_path: Path,
    reads: Reads,
    *,
    vertex: Optional[FakeVertex] = None,
    **options: Any,
) -> Result:
    return later_run(
        tmp_path,
        vertex or FakeVertex(CHANGED),
        listing=reads,
        include_models=True,
        include_training_jobs=True,
        **options,
    )


def test_saved_time_held_when_model_read_held_back(
    tmp_path: Path, retries_run_out: None
) -> None:
    # A lost task-detail read holds the models back, so the time does not even
    # move up to the lost run.
    vertex = FakeVertex(CHANGED)
    vertex.get_errors[run_name("t1")] = ServiceUnavailable("x")
    assert run_with(tmp_path, Reads(), vertex=vertex).saved_millis == PRIOR_MILLIS


def test_saved_time_held_when_model_kept_after_stop(
    tmp_path: Path, retries_run_out: None
) -> None:
    reads = Reads()
    versions = reads.model.versioning_registry.client.list_model_versions
    versions.side_effect = ServiceUnavailable("x")
    assert run_with(tmp_path, reads).saved_millis == PRIOR_MILLIS


@pytest.mark.parametrize(
    "error", [PermissionDenied("x"), TypeError("bug")], ids=["refused", "connector_bug"]
)
def test_saved_time_advances_when_one_model_is_lost_for_good(
    error: Exception, tmp_path: Path
) -> None:
    reads = Reads()
    versions = reads.model.versioning_registry.client.list_model_versions
    versions.side_effect = error
    result = run_with(tmp_path, reads)
    assert result.saved_millis == millis(T2)
    assert LINKS_NOT_ADDED_LATER_TITLE in result.warning_titles


def test_saved_time_held_when_dataset_of_a_kept_job_is_not_read(
    tmp_path: Path, retries_run_out: None
) -> None:
    lost_model = sdk_model_class(error=ServiceUnavailable("x"))
    result = run_with(
        tmp_path,
        Reads(),
        patches=[
            patch(f"{_VERTEXAI}.vertexai_training_extractor.Model", new=lost_model)
        ],
    )
    assert result.saved_millis == PRIOR_MILLIS


@pytest.mark.parametrize(
    "lost",
    [
        aiplatform.Model,
        aiplatform_datasets.TabularDataset,
        aiplatform.CustomJob,
        aiplatform.AutoMLTabularTrainingJob,
    ],
)
def test_saved_time_held_when_a_list_is_lost_temporarily(
    lost: type, tmp_path: Path
) -> None:
    reads = Reads({lost: ServiceUnavailable("x")})
    assert run_with(tmp_path, reads).saved_millis == PRIOR_MILLIS


def test_held_first_run_is_a_first_run_again(tmp_path: Path) -> None:
    lost = Reads({aiplatform.CustomJob: ServiceUnavailable("x")})
    options: Dict[str, Any] = {"include_models": True, "include_training_jobs": True}
    held = first_run(
        tmp_path, FakeVertex(CHANGED), earlier_state=False, listing=lost, **options
    )
    assert held.saved_millis is None
    again = ingest(tmp_path, FakeVertex(CHANGED), listing=Reads(), **options)
    assert again.vertex.filters == [""]
    assert again.saved_millis == millis(T2)


def test_saved_time_advances_when_dataset_and_job_reads_clean(tmp_path: Path) -> None:
    result = run_with(tmp_path, Reads())
    assert result.saved_millis == millis(T2)
    assert LINKS_NOT_ADDED_LATER_TITLE not in result.warning_titles


@pytest.mark.parametrize(
    "lost",
    [
        aiplatform_datasets.TabularDataset,
        aiplatform.CustomJob,
        aiplatform.AutoMLTabularTrainingJob,
    ],
)
def test_saved_time_advances_when_dataset_or_job_read_lost_for_good(
    lost: type, tmp_path: Path
) -> None:
    result = run_with(tmp_path, Reads({lost: PermissionDenied("x")}))
    assert result.saved_millis == millis(T2)
    assert LINKS_NOT_ADDED_LATER_TITLE in result.warning_titles


def test_lasting_loss_is_not_repeated_when_no_run_was_read(tmp_path: Path) -> None:
    reads = Reads({aiplatform.CustomJob: PermissionDenied("x")})
    result = run_with(tmp_path, reads, vertex=FakeVertex([]))
    assert LINKS_NOT_ADDED_LATER_TITLE not in result.warning_titles


def test_links_are_lost_only_to_a_link_read_of_the_same_region() -> None:
    refused = PermissionDenied("x")
    stopped = StoppedScopes()
    ledger = ReadLedger(report=VertexAISourceReport(), stopped=stopped)
    ledger.record_read(PROJECT, REGION, ResourceReads.EXPERIMENTS, error=refused)
    for region, kind in (
        (REGION, DetailCalls.PIPELINE_LOOKUP),
        (OTHER_REGION, DetailCalls.TRAINING_DATASETS),
    ):
        stopped.refused(Scope(project=PROJECT, region=region, kind=kind), refused)
    assert not ledger.links_lost_for_good(PROJECT, REGION)
    assert ledger.links_lost_for_good(PROJECT, OTHER_REGION)


def in_both_regions() -> FakeVertex:
    return FakeVertex(
        pipeline_run(f"t2-{region}", T2, region=region)
        for region in (REGION, OTHER_REGION)
    )


def test_only_the_pair_with_a_temporary_loss_holds_its_saved_time(
    tmp_path: Path,
) -> None:
    reads = Reads({aiplatform.CustomJob: ServiceUnavailable("x")}, regions=[REGION])
    result = run_with(
        tmp_path, reads, vertex=in_both_regions(), regions=[REGION, OTHER_REGION]
    )
    assert result.saved_millis == PRIOR_MILLIS
    assert result.pair(OTHER_REGION).pipeline_time_millis == millis(T2)


def test_failed_pair_times_unchanged_clean_pairs_advance(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = in_both_regions()
    vertex.list_errors[REGION] = ServiceUnavailable("x")
    result = later_run(tmp_path, vertex, regions=[REGION, OTHER_REGION])
    assert result.saved_millis == PRIOR_MILLIS
    assert result.pair(OTHER_REGION).pipeline_time_millis == millis(T2)


@pytest.mark.parametrize("status", [503, 403])
def test_saved_time_held_when_model_step_lost_to_datahub(
    status: int, tmp_path: Path
) -> None:
    graph = StoredAspectsGraph()
    graph.read_error = datahub_http_error(status)

    def connect(source: VertexAISource) -> None:
        source.model_extractor._graph = graph
        source.model_extractor._sink_type = "datahub-rest"

    result = run_with(tmp_path, Reads(), on_source=connect)
    assert graph.reads
    assert result.saved_millis == PRIOR_MILLIS


def test_saved_time_advances_when_model_step_lost_to_connector_bug(
    tmp_path: Path,
) -> None:
    result = run_with(tmp_path, Reads({aiplatform.Model: TypeError("bug")}))
    assert result.saved_millis == millis(T2)
    assert LINKS_NOT_ADDED_LATER_TITLE in result.warning_titles


def links_not_written() -> Any:
    return patch.object(
        VertexAIPipelineExtractor,
        "gen_held_task_run_aspects",
        side_effect=TypeError("bug"),
    )


def test_saved_time_advances_with_a_warning_when_links_are_not_written(
    tmp_path: Path,
) -> None:
    result = run_with(tmp_path, Reads(), patches=[links_not_written()])
    assert result.saved_millis == millis(T2)
    assert LINKS_NOT_ADDED_LATER_TITLE in result.warning_titles


def test_no_warning_on_links_not_written_when_the_time_is_held(tmp_path: Path) -> None:
    reads = Reads({aiplatform.CustomJob: ServiceUnavailable("x")})
    result = run_with(tmp_path, reads, patches=[links_not_written()])
    assert result.saved_millis == PRIOR_MILLIS
    assert LINKS_NOT_ADDED_LATER_TITLE not in result.warning_titles


def test_dataset_links_lost_to_connector_bug_are_reported_without_models(
    tmp_path: Path,
) -> None:
    run = pipeline_run("t1", T1)
    run.job_detail.task_details.append(
        PipelineTaskDetail(
            task_id=2,
            parent_task_id=1,
            task_name="outer",
            create_time=ago(hours=4),
            start_time=ago(hours=4),
            end_time=T1,
        )
    )
    broken = patch.object(
        VertexAIPipelineExtractor,
        "_collect_task_run_refs",
        side_effect=TypeError("bug"),
    )
    vertex = FakeVertex([run, pipeline_run("t2", T2)])
    result = later_run(tmp_path, vertex, patches=[broken])
    assert result.saved_millis == millis(T2)
    assert LINKS_NOT_ADDED_LATER_TITLE in result.warning_titles


def test_refused_run_is_not_reported_as_skipped_when_the_time_is_held(
    tmp_path: Path,
) -> None:
    vertex = FakeVertex(CHANGED)
    vertex.get_errors[run_name("t1")] = PermissionDenied("x")
    reads = Reads({aiplatform.CustomJob: ServiceUnavailable("x")})
    result = run_with(tmp_path, reads, vertex=vertex)
    assert result.saved_millis == PRIOR_MILLIS
    assert RUN_NOT_READ_AGAIN_TITLE not in result.warning_titles


def test_in_flight_run_deleted_is_dropped_from_state(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("t2", T2)])
    result = later_run(tmp_path, vertex, in_flight={run_name("gone"): "42"})
    assert vertex.read == ["t2", "gone"]
    assert result.pair().runs_in_flight == {}
    assert result.saved_millis == millis(T2)
    assert result.warning_titles == []


def test_in_flight_run_that_cannot_be_read_stays_in_state(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("t2", T2)])
    vertex.get_errors[run_name("locked")] = PermissionDenied("x")
    in_flight = {run_name("locked"): "42"}
    result = later_run(tmp_path, vertex, in_flight=in_flight)
    assert result.pair().runs_in_flight == in_flight
    assert result.saved_millis == millis(T2)


def test_kept_run_without_update_time_does_not_reset_saved_time(
    tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeVertex([pipeline_run("t1", T1), pipeline_run("no-time", None)])
    vertex.get_errors[run_name("no-time")] = ServiceUnavailable("x")
    result = first_run(tmp_path, vertex, earlier_state=True)
    assert set(vertex.read) == {"t1", "no-time"}
    assert result.saved_millis == millis(T1)


@pytest.mark.parametrize(
    "others, saved", [([pipeline_run("t2", T2)], T2), ([], ago(days=14))]
)
def test_run_without_update_time_does_not_move_saved_time(
    others: List[PipelineJobProto], saved: datetime, tmp_path: Path
) -> None:
    untimed = pipeline_run("untimed", None, created=ago(minutes=5))
    vertex = FakeVertex([untimed, *others])
    result = first_run(tmp_path, vertex, earlier_state=True)
    assert "untimed" in vertex.read
    assert result.saved_millis == millis(saved)


SWITCH_OFF: Dict[str, Any] = {"skip_unchanged_runs": False}


def test_switch_off_reads_all_pipeline_history(tmp_path: Path) -> None:
    runs = [
        pipeline_run("old", ago(days=40)),
        pipeline_run("t2", T2),
        pipeline_run("older-than-saved", ago(days=3), pipeline="pipe-b"),
        pipeline_run("running", ago(days=9), state="PIPELINE_STATE_RUNNING"),
    ]
    result = later_run(tmp_path, FakeVertex(runs), **SWITCH_OFF)
    assert result.vertex.filters == [""]
    assert result.vertex.read == ["t2", "older-than-saved", "running", "old"]
    assert result.written_runs >= set(result.vertex.read)
    assert result.saved_millis == millis(T2)
    # The runs are large, so the region's later steps do not keep them.
    source = result.pipeline.source
    assert isinstance(source, VertexAISource)
    window = source.pipeline_extractor.window
    assert window is not None
    assert (window.listed, window.full_list) == ([], None)


def test_switch_off_saves_what_a_windowed_ingestion_saves(tmp_path: Path) -> None:
    runs = [
        pipeline_run("t2", T2),
        pipeline_run("old", ago(days=40), nested=True),
        pipeline_run(
            "running",
            ago(days=2),
            state="PIPELINE_STATE_RUNNING",
            labels={PIPELINE_BILLING_LABEL: "42"},
        ),
    ]
    saved = []
    for switch in (True, False):
        folder = tmp_path / str(switch)
        folder.mkdir()
        result = first_run(
            folder,
            FakeVertex(runs),
            earlier_state=False,
            skip_unchanged_runs=switch,
            include_training_jobs=True,
        )
        saved.append(result.pair())
    # Refused records of a full read are read again from the start, so these differ.
    starts = {"pipeline_window", "job_window"}
    assert saved[0].model_dump(exclude=starts) == saved[1].model_dump(exclude=starts)
    assert saved[1].runs_in_flight == {run_name("running"): "42"}
    assert saved[1].saved_runs == {
        flow_urn(): [run_name("t2"), run_name("old")],
    }
    assert saved[1].job_window_start_millis is not None
    assert saved[1].job_window is not None and saved[1].job_window.first


@pytest.mark.parametrize("jobs_listed_later", [False, True])
def test_switch_off_saved_time_never_later_than_the_list_request(
    tmp_path: Path, jobs_listed_later: bool
) -> None:
    def after(minutes: int) -> datetime:
        return NOW + timedelta(minutes=minutes)

    vertex = FakeVertex(
        [pipeline_run(f"r{day}", ago(days=day)) for day in (1, 2, 3)],
        page_size=1,
        page_minutes=10,
        changes=[
            (after(8), pipeline_run("short", after(8), created=after(5))),
            (after(20), pipeline_run("r2", after(20), created=ago(days=2))),
        ],
    )
    # With parallel reads either list can be requested first.
    clock = patch(
        f"{_VERTEXAI}.vertexai_training_extractor.get_sys_time",
        return_value=millis(after(30)),
    )
    first = later_run(
        tmp_path,
        vertex,
        include_training_jobs=jobs_listed_later,
        patches=[clock],
        **SWITCH_OFF,
    )
    assert "short" not in vertex.read
    assert first.saved_millis == millis(NOW)

    switched_on = ingest(
        tmp_path,
        FakeVertex(vertex.runs.values(), now=after(60)),
        include_training_jobs=jobs_listed_later,
    )
    assert "short" in switched_on.vertex.read


def test_switch_off_asks_for_no_run_by_name(tmp_path: Path) -> None:
    vertex = FakeVertex([pipeline_run("t2", T2)])
    in_flight = {run_name("not-listed"): "42"}
    result = later_run(tmp_path, vertex, in_flight=in_flight, **SWITCH_OFF)
    assert vertex.read == ["t2"]
    assert result.pair().runs_in_flight == in_flight


@pytest.mark.parametrize("lost", ["t1", "before-the-saved-time"])
def test_switch_off_after_a_temporary_loss_still_reads_everything(
    tmp_path: Path, retries_run_out: None, lost: str
) -> None:
    runs = [*CHANGED, pipeline_run("before-the-saved-time", ago(days=3))]
    vertex = FakeVertex(runs)
    vertex.get_errors[run_name(lost)] = ServiceUnavailable("x")
    later_run(tmp_path, vertex, **SWITCH_OFF)

    again = ingest(tmp_path, FakeVertex(runs), **SWITCH_OFF)
    assert again.vertex.filters == [""]
    assert again.vertex.read == ["t2", "t1", "before-the-saved-time"]
    assert again.saved_millis == millis(T2)


def lost_for_good(tmp_path: Path, changed: datetime = T1, **options: Any) -> Result:
    """The runs t0 and t1 changed at `changed`, and t2 later. T1 is refused, and the
    model links of the others are not written."""
    vertex = FakeVertex(
        pipeline_run(f"t{i}", at) for i, at in enumerate((changed, changed, T2))
    )
    vertex.get_errors[run_name("t1")] = PermissionDenied("x")
    return run_with(
        tmp_path, Reads(), vertex=vertex, patches=[links_not_written()], **options
    )


@pytest.mark.parametrize(
    "before_saved, left_out",
    [
        (timedelta(0), False),
        (timedelta(minutes=10), False),
        (timedelta(minutes=10, seconds=1), True),
    ],
)
def test_only_runs_the_next_ingestion_leaves_out_are_reported_as_skipped(
    before_saved: timedelta, left_out: bool, tmp_path: Path
) -> None:
    result = lost_for_good(tmp_path, changed=T2 - before_saved)
    assert result.saved_millis == millis(T2)
    assert (RUN_NOT_READ_AGAIN_TITLE in result.warning_titles) == left_out
    assert (LINKS_NOT_ADDED_LATER_TITLE in result.warning_titles) == left_out

    again = ingest(
        tmp_path,
        FakeVertex(result.vertex.runs.values()),
        include_models=True,
        include_training_jobs=True,
    )
    assert ({"t0", "t1"} <= set(again.vertex.read)) != left_out


def test_refused_run_is_not_reported_as_left_without_links_too(tmp_path: Path) -> None:
    vertex = FakeVertex(CHANGED)
    vertex.get_errors[run_name("t1")] = PermissionDenied("x")
    result = run_with(tmp_path, Reads(), vertex=vertex, patches=[links_not_written()])
    assert RUN_NOT_READ_AGAIN_TITLE in result.warning_titles
    assert LINKS_NOT_ADDED_LATER_TITLE not in result.warning_titles


def test_run_in_flight_is_not_reported_as_left_without_links(tmp_path: Path) -> None:
    # It has not changed for days, but the next ingestion reads it by name.
    running = pipeline_run("t1", ago(days=3), state="PIPELINE_STATE_RUNNING")
    result = run_with(
        tmp_path,
        Reads(),
        vertex=FakeVertex([running, pipeline_run("t2", T2)]),
        in_flight={running.name: ""},
        patches=[links_not_written()],
    )
    assert "t1" in result.vertex.read
    assert result.saved_millis == millis(T2)
    assert LINKS_NOT_ADDED_LATER_TITLE not in result.warning_titles


def test_switch_off_says_nothing_about_later_ingestions(tmp_path: Path) -> None:
    def later_texts(result: Result) -> List[Optional[str]]:
        report = result.pipeline.source.get_report()
        entries = [*report.warnings, *report.failures, *report.infos]
        return [
            entry.title
            for entry in entries
            if "ater ingestions" in entry.message
            or "skip_unchanged_runs" in entry.message
        ]

    on, off = tmp_path / "on", tmp_path / "off"
    on.mkdir()
    off.mkdir()
    assert set(later_texts(lost_for_good(on))) == {
        RUN_NOT_READ_AGAIN_TITLE,
        LINKS_NOT_ADDED_LATER_TITLE,
    }
    result = lost_for_good(off, **SWITCH_OFF)
    assert later_texts(result) == []
    # The read itself is still reported, on every ingestion.
    assert result.warning_titles


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(OperationalError("x"), id="datahub_lost"),
        pytest.param(ValueError("not JSON"), id="payload_broken"),
    ],
)
def test_switch_off_with_an_unreadable_saved_state_reads_everything_and_saves_nothing(
    tmp_path: Path, error: Exception
) -> None:
    state_read = Mock(side_effect=error)
    result = later_run(
        tmp_path,
        FakeVertex([*CHANGED, pipeline_run("old", ago(days=40))]),
        patches=[
            patch.object(VertexAIStateHandler, "get_last_checkpoint_state", state_read)
        ],
        include_training_jobs=True,
        include_models=True,
        **SWITCH_OFF,
    )
    assert result.vertex.read == ["t2", "t1", "old"]
    report = result.pipeline.source.get_report()
    assert (list(report.failures), list(report.warnings)) == ([], [])
    assert VERTEXAI_JOB_ID not in jobs_to_commit(result.pipeline)
    assert result.soft_deleted == set()
    state_read.assert_called_once()


def no_connection_notes(result: Result) -> List[str]:
    return [
        info.message
        for info in result.pipeline.source.get_report().infos
        if info.title == INCREMENTAL_READS_NO_CONNECTION_TITLE
    ]


def test_switch_on_without_a_datahub_connection_reads_and_saves_as_off(
    tmp_path: Path,
) -> None:
    def world() -> FakeVertex:
        running = pipeline_run("r1", ago(days=50), state="PIPELINE_STATE_RUNNING")
        return FakeVertex([*CHANGED, pipeline_run("old", ago(days=40)), running])

    off, unconnected = tmp_path / "off", tmp_path / "unconnected"
    off.mkdir()
    unconnected.mkdir()
    expected = later_run(off, world(), **SWITCH_OFF)
    result = later_run(unconnected, world(), connected=False)

    assert result.vertex.filters == [""]
    assert result.vertex.read == expected.vertex.read
    assert "old" in result.vertex.read
    assert stored(result) == stored(expected)
    assert result.soft_deleted == expected.soft_deleted
    assert result.state == expected.state
    assert len(no_connection_notes(result)) == 1
    assert "datahub_api" in no_connection_notes(result)[0]
    assert result.warning_titles == expected.warning_titles

    # The connection turns the switch on, from the progress that was saved.
    connected = ingest(unconnected, world())
    assert connected.vertex.filters == ['update_time>="2026-12-01T08:50:00Z"']
    assert no_connection_notes(connected) == []


def test_switch_off_without_a_datahub_connection_says_nothing(tmp_path: Path) -> None:
    result = later_run(tmp_path, FakeVertex(CHANGED), connected=False, **SWITCH_OFF)
    assert no_connection_notes(result) == []


def older_runs_notes(result: Result) -> List[List[str]]:
    """The contexts of each entry that says that older runs are skipped."""
    return [
        list(info.context)
        for info in result.pipeline.source.get_report().infos
        if info.title == OLDER_RUNS_NOT_READ_TITLE
    ]


def test_first_skip_after_an_older_version_says_that_older_runs_are_not_read(
    tmp_path: Path,
) -> None:
    projects = [PROJECT, "project-two"]
    both: Dict[str, Any] = {
        "project_ids": projects,
        "regions": [REGION, OTHER_REGION],
    }
    containers = [
        get_project_container(
            project_id=project, platform="vertexai", platform_instance=None, env="PROD"
        ).as_urn()
        for project in projects
    ]
    save_states(tmp_path, stale_urns=containers)
    first = ingest(tmp_path, FakeVertex(CHANGED), **both)
    assert older_runs_notes(first) == [[]]
    assert older_runs_notes(ingest(tmp_path, FakeVertex(CHANGED), **both)) == []


@pytest.mark.parametrize(
    "reads_all",
    [
        pytest.param(SWITCH_OFF, id="switch_off"),
        pytest.param({"connected": False}, id="no_datahub_connection"),
    ],
)
def test_first_skip_after_full_reads_says_once_that_older_runs_are_not_read(
    tmp_path: Path, reads_all: Dict[str, Any]
) -> None:
    # An older version ran first, so the full reads could give the note too early.
    save_states(tmp_path, stale_urns=STALE_URNS)
    results = [
        ingest(tmp_path, FakeVertex(CHANGED), **options)
        for options in (reads_all, {}, {}, reads_all, {})
    ]
    assert [len(older_runs_notes(r)) for r in results] == [0, 1, 0, 0, 0]


def test_no_note_about_older_runs_when_no_ingestion_read_them(tmp_path: Path) -> None:
    results = [
        ingest(tmp_path, FakeVertex(CHANGED), include_training_jobs=True)
        for _ in range(2)
    ]
    assert [older_runs_notes(r) for r in results] == [[], []]


def test_no_note_about_older_runs_when_the_saved_state_does_not_tell(
    tmp_path: Path,
) -> None:
    result = later_run(tmp_path, FakeVertex(CHANGED))
    assert result.state is not None
    assert result.state.older_runs_note_shown is None
    assert older_runs_notes(result) == []


def test_no_note_about_older_runs_when_the_recipe_reads_no_runs_or_jobs(
    tmp_path: Path,
) -> None:
    result = first_run(
        tmp_path, FakeVertex(CHANGED), earlier_state=True, include_pipelines=False
    )
    assert older_runs_notes(result) == []


def stored(*results: Result) -> Dict[Tuple[str, str, Optional[int]], Any]:
    """What DataHub holds after `results`, by entity, aspect and event time."""
    aspects: Dict[Tuple[str, str, Optional[int]], Any] = {}
    for result in results:
        for record in result.records:
            body = record["aspect"]["json"]
            if record["changeType"] == "PATCH":
                key = f"patch:{json.dumps(body, sort_keys=True)}"
            else:
                key = ""
            at = (
                body.get("timestampMillis")
                if record["aspectName"] == "dataProcessInstanceRunEvent"
                else None
            )
            aspects[(record["entityUrn"], record["aspectName"] + key, at)] = body
    return aspects


def test_switch_turned_on_after_off_ends_like_a_full_read(tmp_path: Path) -> None:
    def day(n: int) -> datetime:
        return NOW + timedelta(days=n)

    old = pipeline_run("old", ago(days=40), nested=True)
    deleted = pipeline_run("d1", ago(days=30), pipeline="pipe-deleted")
    running = pipeline_run(
        "long", ago(days=3), pipeline="pipe-long", state="PIPELINE_STATE_RUNNING"
    )
    ended = pipeline_run("long", ago(hours=-60), pipeline="pipe-long")
    ended.create_time = ended.start_time = running.create_time
    new = pipeline_run("n1", day(1) + timedelta(hours=5), pipeline="pipe-new")
    last_day = [old, ended, new]

    daily = tmp_path / "daily"
    full = tmp_path / "full"
    daily.mkdir()
    full.mkdir()
    results = [
        ingest(daily, FakeVertex([old, deleted, running]), **SWITCH_OFF),
        ingest(daily, FakeVertex([old, deleted, running], now=day(1)), **SWITCH_OFF),
        ingest(daily, FakeVertex(last_day, now=day(3))),
    ]
    assert results[-1].vertex.filters[0] != ""
    everything = ingest(full, FakeVertex(last_day, now=day(3)), **SWITCH_OFF)

    after_daily = stored(*results)
    gone = results[-1].soft_deleted
    assert gone == {
        folder_urn("pipe-deleted"),
        flow_urn("pipe-deleted"),
        step_urn("outer", "pipe-deleted"),
    }
    assert {k: v for k, v in after_daily.items() if k in stored(everything)} == stored(
        everything
    )
    left_over = {urn for urn, _, _ in after_daily.keys() - stored(everything).keys()}
    # A run instance is never soft-deleted, and a run in flight had its own start.
    assert left_over <= gone | {
        urn for urn in left_over if "dataProcessInstance" in urn
    }

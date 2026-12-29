import gc
import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Type, Union
from unittest.mock import patch

import google.cloud.aiplatform as aiplatform
import pytest
from google.api_core.exceptions import (
    GoogleAPICallError,
    PermissionDenied,
    ServiceUnavailable,
)
from google.cloud.aiplatform_v1.services.dataset_service.pagers import ListDatasetsPager
from google.cloud.aiplatform_v1.services.job_service.pagers import ListCustomJobsPager
from google.cloud.aiplatform_v1.services.pipeline_service.pagers import (
    ListTrainingPipelinesPager,
)
from google.cloud.aiplatform_v1.types import (
    CustomJob as CustomJobProto,
    Dataset as DatasetProto,
    InputDataConfig,
    JobState,
    ListCustomJobsRequest,
    ListCustomJobsResponse,
    ListDatasetsRequest,
    ListDatasetsResponse,
    ListTrainingPipelinesRequest,
    ListTrainingPipelinesResponse,
    Model as ModelProto,
    PipelineJob as PipelineJobProto,
    PipelineState,
    PipelineTaskDetail,
    PipelineTaskExecutorDetail,
    TrainingPipeline,
)
from google.protobuf import json_format, struct_pb2

from datahub.ingestion.source.vertexai.vertexai_constants import (
    BACKING_JOBS_SKIPPED_TITLE,
    PIPELINE_BILLING_LABEL,
    TRAINING_JOBS_LEFT_OUT,
    TRAINING_JOBS_LEFT_OUT_TITLE,
    TRAINING_JOBS_LIMIT_FIRST,
    TRAINING_JOBS_SKIPPED_LATER,
    WINDOW_OVERLAP,
    TrainingJobTypes,
)
from datahub.ingestion.source.vertexai.vertexai_ml_metadata_helper import (
    MLMetadataHelper,
)
from datahub.ingestion.source.vertexai.vertexai_models import ExecutionMetadata
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    CheckpointReadError,
)
from datahub.ingestion.source.vertexai.vertexai_state import VertexAIPairState, pair_key
from datahub.utilities.time import datetime_to_ts_millis
from tests.unit.vertexai.test_vertexai_window import (
    FLOW,
    NOW,
    OTHER_REGION,
    PROJECT,
    REGION,
    SAVED,
    SWITCH_OFF,
    FakeVertex,
    Result,
    ago,
    flow_urn,
    ingest,
    older_runs_notes,
    pipeline_run,
    raise_on,
    run_name,
    save_states,
)

_VERTEXAI = "datahub.ingestion.source.vertexai"
PARENT = f"projects/{PROJECT}/locations/{REGION}"
CUSTOM_JOB = TrainingJobTypes.CUSTOM_JOB
AUTOML_KINDS = (
    TrainingJobTypes.AUTOML_TABULAR_TRAINING_JOB,
    TrainingJobTypes.AUTOML_TEXT_TRAINING_JOB,
    TrainingJobTypes.AUTOML_IMAGE_TRAINING_JOB,
    TrainingJobTypes.AUTOML_VIDEO_TRAINING_JOB,
    TrainingJobTypes.AUTOML_FORECASTING_TRAINING_JOB,
)
WINDOWED_KINDS = [k for k in TrainingJobTypes.all() if k not in AUTOML_KINDS]
CUSTOM_TRAINING_KINDS = [k for k in WINDOWED_KINDS if k != CUSTOM_JOB]
# The other kinds come from the same list and take the same path.
ONE_OF_EACH_LIST = [CUSTOM_JOB, CUSTOM_TRAINING_KINDS[0]]
IN_FLIGHT_JOB = ("QUEUED", "PENDING", "RUNNING", "CANCELLING", "PAUSED", "UPDATING")
ENDED_JOB = ("SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED", "PARTIALLY_SUCCEEDED")
CONTAINER_POOL = {"containerSpec": {"imageUri": "image"}}
PACKAGE_POOL = {"pythonPackageSpec": {"pythonModule": "trainer.task"}}
POOLS_OF_KIND: Dict[str, Sequence[Dict[str, Any]]] = {
    TrainingJobTypes.CUSTOM_CONTAINER_TRAINING_JOB: [CONTAINER_POOL],
    TrainingJobTypes.CUSTOM_PYTHON_PACKAGE_TRAINING_JOB: [PACKAGE_POOL],
}
BILLING_ID = "42"
TASK_ID = 5

JobProto = Union[CustomJobProto, TrainingPipeline]


def job(
    kind: str,
    job_id: str,
    created: datetime,
    *,
    state: str = "SUCCEEDED",
    billing_id: Optional[str] = None,
    dataset_id: Optional[str] = None,
    uploads_model: bool = False,
    pools: Optional[Sequence[Optional[Dict[str, Any]]]] = None,
) -> JobProto:
    """A listed job; with `billing_id`, one that a pipeline task ran. The worker
    pools of a custom training pipeline are `pools`, or else those of its kind."""
    times = dict(create_time=created, start_time=created)
    if state in ENDED_JOB:
        times["end_time"] = created + timedelta(minutes=1)
    if kind == CUSTOM_JOB:
        return CustomJobProto(
            name=f"{PARENT}/customJobs/{job_id}",
            display_name=f"caip_pipelines_{billing_id}_{TASK_ID}"
            if billing_id
            else job_id,
            labels={PIPELINE_BILLING_LABEL: billing_id} if billing_id else {},
            state=getattr(JobState, f"JOB_STATE_{state}"),
            **times,
        )
    pipeline = TrainingPipeline(
        name=f"{PARENT}/trainingPipelines/{job_id}",
        display_name=job_id,
        training_task_definition=getattr(aiplatform, kind)._supported_training_schemas[
            0
        ],
        state=getattr(PipelineState, f"PIPELINE_STATE_{state}"),
        **times,
    )
    if pools is None:
        pools = POOLS_OF_KIND.get(kind)
    if pools is not None:
        pipeline.training_task_inputs = json_format.ParseDict(
            {"workerPoolSpecs": pools}, struct_pb2.Value()
        )
    if dataset_id:
        pipeline.input_data_config = InputDataConfig(dataset_id=dataset_id)
    if uploads_model:
        pipeline.model_to_upload = ModelProto(name=f"{PARENT}/models/7", version_id="1")
    return pipeline


def run_of_job(
    run_id: str = "run-1",
    *,
    changed: datetime,
    state: str = "PIPELINE_STATE_SUCCEEDED",
    task_id: int = TASK_ID,
) -> PipelineJobProto:
    """A run of billing id 42 whose step ran as the custom job `backing`."""
    run = pipeline_run(
        run_id, changed, state=state, labels={PIPELINE_BILLING_LABEL: BILLING_ID}
    )
    run.job_detail.task_details.append(
        PipelineTaskDetail(
            task_id=task_id,
            parent_task_id=1,
            task_name="outer",
            create_time=changed,
            start_time=changed,
            end_time=changed,
            state=PipelineTaskDetail.State.SUCCEEDED,
            executor_detail=PipelineTaskExecutorDetail(
                container_detail=PipelineTaskExecutorDetail.ContainerDetail(
                    main_job=f"{PARENT}/customJobs/backing"
                )
            ),
        )
    )
    return run


class FakeJobs(FakeVertex):
    """Also answers the training job reads, and filters its custom jobs as asked."""

    def __init__(
        self,
        jobs: Sequence[JobProto],
        *,
        runs: Iterable[PipelineJobProto] = (),
        **options: Any,
    ) -> None:
        super().__init__(runs, **options)
        self.jobs = list(jobs)
        self.job_filters: List[str] = []
        self.pipeline_filters: List[str] = []
        self.job_list_error: Optional[GoogleAPICallError] = None
        self.dataset_ids = ["900"]
        self.dataset_lists = 0
        self.dataset_list_error: Optional[GoogleAPICallError] = None

    def list_custom_jobs(self, request: Dict[str, Any], **_: Any) -> Any:
        self._call()
        asked = ListCustomJobsRequest(request)
        self.job_filters.append(asked.filter)
        if self.job_list_error:
            raise self.job_list_error
        listed = [j for j in self.jobs if isinstance(j, CustomJobProto)]
        if asked.filter:
            name, bound = asked.filter.split(">=")
            assert name == "create_time"
            since = datetime.fromisoformat(json.loads(bound).replace("Z", "+00:00"))
            listed = [j for j in listed if j.create_time >= since]
        listed = [j for j in listed if j.name.startswith(asked.parent)]
        return ListCustomJobsPager(
            method=self.list_custom_jobs,
            request=asked,
            response=ListCustomJobsResponse(custom_jobs=listed),
        )

    def list_training_pipelines(self, request: Dict[str, Any], **_: Any) -> Any:
        self._call()
        asked = ListTrainingPipelinesRequest(request)
        self.pipeline_filters.append(asked.filter)
        return ListTrainingPipelinesPager(
            method=self.list_training_pipelines,
            request=asked,
            response=ListTrainingPipelinesResponse(
                training_pipelines=[
                    j
                    for j in self.jobs
                    if isinstance(j, TrainingPipeline)
                    and j.name.startswith(asked.parent)
                ]
            ),
        )

    def list_datasets(self, request: Dict[str, Any], **_: Any) -> Any:
        self._call()
        self.dataset_lists += 1
        if self.dataset_list_error:
            raise self.dataset_list_error
        schemas = aiplatform.TabularDataset._supported_metadata_schema_uris
        assert schemas
        datasets = [
            DatasetProto(
                name=f"{PARENT}/datasets/{dataset_id}",
                display_name="input",
                metadata_schema_uri=schemas[0],
                create_time=ago(days=30),
            )
            for dataset_id in self.dataset_ids
        ]
        return ListDatasetsPager(
            method=self.list_datasets,
            request=ListDatasetsRequest(request),
            response=ListDatasetsResponse(datasets=datasets),
        )

    def get_model(self, name: str, **_: Any) -> Any:
        self._call()
        raise ServiceUnavailable("x")


class SlowJobs(FakeJobs):
    """Reads its custom jobs for an hour."""

    def list_custom_jobs(self, request: Dict[str, Any], **options: Any) -> Any:
        pager = super().list_custom_jobs(request, **options)
        self.now += timedelta(hours=1)
        return pager


class PagedJobs(FakeJobs):
    """Lists one custom job per page, and notes how many listed jobs the connector
    holds each time it asks for a page. `job_list_error` comes on the second."""

    def __init__(self, jobs: Sequence[JobProto], **options: Any) -> None:
        super().__init__(jobs, **options)
        self.held: List[int] = []

    def list_custom_jobs(self, request: Dict[str, Any], **_: Any) -> Any:
        self._call()
        asked = ListCustomJobsRequest(request)
        return ListCustomJobsPager(
            method=self._page_of_jobs, request=asked, response=self._page_of_jobs(asked)
        )

    def _page_of_jobs(
        self, request: ListCustomJobsRequest, **_: Any
    ) -> ListCustomJobsResponse:
        self.held.append(
            sum(isinstance(o, aiplatform.CustomJob) for o in gc.get_objects())
        )
        page = int(request.page_token or 0)
        if page and self.job_list_error:
            raise self.job_list_error
        more = page + 1 < len(self.jobs)
        return ListCustomJobsResponse(
            custom_jobs=[self.jobs[page]], next_page_token=str(page + 1) if more else ""
        )


def only(kind: str) -> Dict[str, Any]:
    return {"training_job_type_pattern": {"allow": [f"^{kind}$"]}}


def read(tmp_path: Path, vertex: FakeJobs, **config: Any) -> Result:
    """One ingestion of the jobs of `vertex`."""
    return ingest(
        tmp_path,
        vertex,
        lists_jobs=True,
        **{"include_training_jobs": True, "include_pipelines": False, **config},
    )


def after(
    tmp_path: Path,
    vertex: FakeJobs,
    *,
    window_start: datetime = SAVED,
    newest_job: Optional[datetime] = SAVED,
    in_flight: Optional[Dict[str, str]] = None,
    **config: Any,
) -> Result:
    """An ingestion after one that saved these times."""
    pair = VertexAIPairState(
        pipeline_time_millis=datetime_to_ts_millis(SAVED),
        runs_in_flight=in_flight or {},
        job_window_start_millis=datetime_to_ts_millis(window_start),
        newest_job_create_millis=(
            datetime_to_ts_millis(newest_job) if newest_job else None
        ),
    )
    save_states(tmp_path, pairs={pair_key(PROJECT, REGION): pair}, stale_urns=[])
    return read(tmp_path, vertex, **config)


def window_start(result: Result) -> Optional[int]:
    return result.pair().job_window_start_millis


def report(result: Result) -> VertexAISourceReport:
    source_report = result.pipeline.source.get_report()
    assert isinstance(source_report, VertexAISourceReport)
    return source_report


NOT_HELD = datetime_to_ts_millis(NOW - WINDOW_OVERLAP)
CREATED = ago(hours=3)
HELD = datetime_to_ts_millis(CREATED)


@pytest.mark.parametrize("job_type", ONE_OF_EACH_LIST)
@pytest.mark.parametrize("earlier_state", [True, False])
def test_first_run_reads_lookback_days_of_jobs(
    earlier_state: bool, job_type: str, tmp_path: Path
) -> None:
    if earlier_state:
        save_states(tmp_path, stale_urns=[])
    vertex = FakeJobs(
        [job(job_type, "before", ago(days=4)), job(job_type, "inside", ago(days=2))]
    )
    result = read(tmp_path, vertex, initial_lookback_days=3, **only(job_type))
    assert result.written_runs == {"inside"}
    assert window_start(result) == NOT_HELD
    assert result.pair().newest_job_create_millis == datetime_to_ts_millis(ago(days=2))


def test_lost_stale_state_read_fails_a_first_run_of_jobs_before_any_list(
    tmp_path: Path,
) -> None:
    vertex = FakeJobs([job(CUSTOM_JOB, "inside", ago(days=2))])
    lost = CheckpointReadError("DataHub is down")
    with patch.object(CarryForward, "last_urns", side_effect=lost):
        result = read(tmp_path, vertex, **only(CUSTOM_JOB))
    assert vertex.job_filters == []
    assert report(result).failures


def test_each_region_has_its_own_job_window(tmp_path: Path) -> None:
    def in_other_region(job_id: str, created: datetime) -> JobProto:
        other = job(CUSTOM_JOB, job_id, created)
        other.name = other.name.replace(REGION, OTHER_REGION)
        return other

    jobs = [
        job(CUSTOM_JOB, "before", ago(days=5)),
        job(CUSTOM_JOB, "in-flight", CREATED, state="RUNNING"),
        in_other_region("other-5-days-ago", ago(days=5)),
    ]
    result = after(tmp_path, FakeJobs(jobs), regions=[REGION, OTHER_REGION])
    assert result.written_runs == {"in-flight", "other-5-days-ago"}
    assert window_start(result) == HELD
    assert result.pair(OTHER_REGION).job_window_start_millis == NOT_HELD


@pytest.mark.parametrize("job_type", ONE_OF_EACH_LIST)
def test_job_listing_filters_by_create_time_from_window_start(
    job_type: str, tmp_path: Path
) -> None:
    vertex = FakeJobs(
        [
            job(job_type, "before", SAVED - timedelta(seconds=1)),
            job(job_type, "at", SAVED),
            job(job_type, "after", SAVED + timedelta(seconds=1)),
        ]
    )
    result = after(tmp_path, vertex, **only(job_type))
    assert result.written_runs == {"at", "after"}


def test_custom_jobs_filtered_by_the_server_and_training_pipelines_listed_once(
    tmp_path: Path,
) -> None:
    vertex = FakeJobs([])
    after(tmp_path, vertex)
    assert vertex.job_filters == ['create_time>="2026-11-30T10:00:00Z"']
    assert vertex.pipeline_filters == [""]


def test_every_job_read_without_saved_state(tmp_path: Path) -> None:
    vertex = FakeJobs(
        [
            job(CUSTOM_JOB, "custom", ago(days=400)),
            job(TrainingJobTypes.CUSTOM_TRAINING_JOB, "pipeline", ago(days=400)),
        ]
    )
    result = read(tmp_path, vertex, stateful_ingestion={"enabled": False})
    assert vertex.job_filters == [""]
    assert result.written_runs == {"custom", "pipeline"}


def test_job_state_newer_than_the_sdk_does_not_stop_the_read(tmp_path: Path) -> None:
    newer_state = job(CUSTOM_JOB, "newer-state", CREATED)
    CustomJobProto.pb(newer_state).state = 99
    vertex = FakeJobs([newer_state, job(CUSTOM_JOB, "plain", CREATED)])
    assert after(tmp_path, vertex).written_runs == {"newer-state", "plain"}


@pytest.mark.parametrize("later", [False, True], ids=["first_run", "later_run"])
def test_automl_training_pipelines_read_on_every_run(
    later: bool, tmp_path: Path
) -> None:
    jobs = [job(kind, f"old-{kind}", ago(days=400)) for kind in AUTOML_KINDS]
    ingestion = after if later else read
    result = ingestion(tmp_path, FakeJobs(jobs))
    assert result.written_runs == {f"old-{kind}" for kind in AUTOML_KINDS}


@pytest.mark.parametrize("why", ["in_flight", "kept_after_stop"])
def test_automl_job_does_not_hold_job_window(
    why: str, tmp_path: Path, retries_run_out: None
) -> None:
    kept = why == "kept_after_stop"
    automl = job(
        TrainingJobTypes.AUTOML_TABULAR_TRAINING_JOB,
        "automl",
        CREATED,
        state="SUCCEEDED" if kept else "RUNNING",
        uploads_model=kept,
    )
    result = after(
        tmp_path,
        FakeJobs([automl]),
        patches=[
            patch(f"{_VERTEXAI}.vertexai_training_extractor.Model", aiplatform.Model)
        ],
    )
    assert result.written_runs == (set() if kept else {"automl"})
    assert window_start(result) == NOT_HELD


def test_automl_jobs_keep_todays_cap_order(tmp_path: Path) -> None:
    kind = TrainingJobTypes.AUTOML_TABULAR_TRAINING_JOB
    jobs = [
        job(kind, "old1", ago(days=9)),
        job(kind, "old2", ago(days=8)),
        job(kind, "new1", CREATED),
    ]
    options: Dict[str, Any] = {"max_training_jobs_per_type": 2}
    for switch in ({}, SWITCH_OFF):
        result = after(tmp_path, FakeJobs(jobs), **options, **switch)
        assert result.written_runs == {"old1", "old2"}
        assert advice(result) == [""]


def test_automl_dataset_leaves_when_its_job_is_deleted(tmp_path: Path) -> None:
    kind = TrainingJobTypes.AUTOML_TABULAR_TRAINING_JOB
    automl = job(kind, "automl", ago(days=400), dataset_id="900")
    other = job(CUSTOM_JOB, "other", CREATED)
    first = read(tmp_path, FakeJobs([automl, other]))
    (dataset,) = {urn for urn, _ in first.aspects("datasetProperties")}

    still = read(tmp_path, FakeJobs([automl, other], now=NOW + timedelta(days=1)))
    assert dataset not in still.soft_deleted
    last = read(tmp_path, FakeJobs([other], now=NOW + timedelta(days=2)))
    assert dataset in last.soft_deleted


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
@pytest.mark.parametrize("lost", [None, ServiceUnavailable("x"), PermissionDenied("x")])
def test_job_limit_removes_only_automl_datasets_that_are_gone(
    lost: Optional[GoogleAPICallError],
    switch: Dict[str, Any],
    tmp_path: Path,
    retries_run_out: None,
) -> None:
    kind = TrainingJobTypes.AUTOML_TABULAR_TRAINING_JOB
    jobs = [
        job(kind, f"job-{dataset_id}", CREATED, dataset_id=dataset_id)
        for dataset_id in ("exists", "deleted", "job-deleted")
    ]
    vertex = FakeJobs(jobs)
    vertex.dataset_ids = ["exists", "deleted", "job-deleted"]
    first = read(tmp_path, vertex, **switch)
    urns = {urn for urn, _ in first.aspects("datasetProperties")}
    assert len(urns) == 3

    vertex = FakeJobs(jobs[:2], now=NOW + timedelta(days=1))
    vertex.dataset_ids = ["exists", "job-deleted"]
    vertex.dataset_list_error = lost
    result = read(tmp_path, vertex, max_training_jobs_per_type=0, **switch)
    gone = {urn for urn in urns if "deleted" in urn}
    assert urns & set(result.soft_deleted) == (set() if lost else gone)
    assert left_out(result)
    if lost is None:
        assert vertex.dataset_lists == 1


@pytest.mark.parametrize("job_type", ONE_OF_EACH_LIST)
def test_job_window_starts_ten_minutes_below_the_ingestion_start(
    job_type: str, tmp_path: Path
) -> None:
    read(tmp_path, FakeJobs([], host_ahead=timedelta(minutes=5)), **only(job_type))
    # Created after the first list, yet before the first ingestion by the host clock.
    late = job(job_type, "after-the-list", NOW + timedelta(minutes=1))
    result = read(
        tmp_path, FakeJobs([late], now=NOW + timedelta(days=1)), **only(job_type)
    )
    assert result.written_runs == {"after-the-list"}


def test_job_window_starts_below_the_first_of_the_two_job_lists(tmp_path: Path) -> None:
    assert window_start(after(tmp_path, SlowJobs([]))) == NOT_HELD


@pytest.mark.parametrize(
    "vertex_type", [FakeJobs, PagedJobs], ids=["first_page", "second_page"]
)
def test_job_times_unchanged_when_the_job_list_is_lost(
    vertex_type: Type[FakeJobs], tmp_path: Path, retries_run_out: None
) -> None:
    jobs = [job(CUSTOM_JOB, name, CREATED) for name in ("job-1", "job-2")]
    vertex = vertex_type(jobs, runs=[pipeline_run("run-1", CREATED)])
    vertex.job_list_error = ServiceUnavailable("x")
    result = after(tmp_path, vertex, include_pipelines=True)
    assert result.written_runs == {"run-1"}
    saved = datetime_to_ts_millis(SAVED)
    assert window_start(result) == saved
    assert result.pair().newest_job_create_millis == saved


def test_job_created_between_the_two_job_lists_is_new_to_the_next_ingestion(
    tmp_path: Path,
) -> None:
    listed_second = job(
        TrainingJobTypes.CUSTOM_TRAINING_JOB, "second", NOW + timedelta(minutes=2)
    )
    read(tmp_path, FakeJobs([listed_second]), include_pipelines=True)
    between = job(
        CUSTOM_JOB, "between", NOW + timedelta(minutes=1), billing_id=BILLING_ID
    )
    result = read(
        tmp_path,
        FakeJobs([between], now=NOW + timedelta(days=1)),
        include_pipelines=True,
    )
    assert report(result).backing_jobs_skipped_run_not_read == 1


def test_no_job_or_link_lost_after_a_held_first_run(
    tmp_path: Path, retries_run_out: None
) -> None:
    held_by = pipeline_run("old", ago(days=60), state="PIPELINE_STATE_RUNNING")
    linked = run_of_job(changed=CREATED)
    first = FakeJobs(
        [BACKING, job(CUSTOM_JOB, "custom", ago(days=6))], runs=[held_by, linked]
    )
    first.get_errors[held_by.name] = ServiceUnavailable("x")
    first.get_errors[linked.name] = ServiceUnavailable("x")
    held = read(tmp_path, first, include_pipelines=True)
    assert held.written_runs == {"custom"}
    assert held.saved_millis is None
    assert held.pair().first_window_start_millis == datetime_to_ts_millis(ago(days=14))
    assert window_start(held) == HELD

    between = job(CUSTOM_JOB, "between", NOW + timedelta(days=1))
    result = read(
        tmp_path,
        FakeJobs(
            [*first.jobs, between],
            runs=[held_by, linked],
            now=NOW + timedelta(days=19),
        ),
        include_pipelines=True,
    )
    assert report(result).backing_jobs_linked == 1
    assert result.written_runs == {"old", "run-1", "run-1_outer", "backing", "between"}
    assert result.saved_millis == HELD
    assert not result.soft_deleted


def test_newest_job_is_the_newest_of_all_types(tmp_path: Path) -> None:
    jobs = [
        job(CUSTOM_JOB, "newest", CREATED),
        job(CUSTOM_TRAINING_KINDS[0], "older", ago(hours=5)),
    ]
    result = after(tmp_path, FakeJobs(jobs))
    assert result.pair().newest_job_create_millis == HELD


@pytest.mark.parametrize(
    "error,include_pipelines,pipelines_lost",
    [
        pytest.param(ServiceUnavailable("x"), False, False, id="pipelines_off"),
        pytest.param(ServiceUnavailable("x"), True, True, id="both_lists_lost"),
        pytest.param(PermissionDenied("x"), True, False, id="refused_for_good"),
    ],
)
def test_lost_first_job_list_leaves_the_next_one_its_own_lookback(
    error: GoogleAPICallError,
    include_pipelines: bool,
    pipelines_lost: bool,
    tmp_path: Path,
    retries_run_out: None,
) -> None:
    jobs = [
        job(CUSTOM_JOB, "before", ago(days=13.5)),
        job(CUSTOM_JOB, "inside", ago(days=12.5)),
    ]
    lost = FakeJobs(jobs, runs=[pipeline_run("run-1", CREATED)])
    lost.job_list_error = error
    if pipelines_lost:
        lost.list_errors[REGION] = error
    read(tmp_path, lost, include_pipelines=include_pipelines)

    result = read(
        tmp_path,
        FakeJobs(jobs, now=NOW + timedelta(days=1)),
        include_pipelines=include_pipelines,
    )
    assert result.written_runs == {"inside"}


def test_first_job_window_ignores_a_run_window_that_is_read_no_more(
    tmp_path: Path, retries_run_out: None
) -> None:
    paused = pipeline_run("paused", ago(days=60), state="PIPELINE_STATE_PAUSED")
    jobs = [
        job(CUSTOM_JOB, "before", NOW + timedelta(days=5)),
        job(CUSTOM_JOB, "inside", NOW + timedelta(days=7)),
    ]

    def on_day(day: int, *, refused: bool) -> FakeJobs:
        vertex = FakeJobs(jobs, runs=[paused], now=NOW + timedelta(days=day))
        if refused:
            vertex.job_list_error = PermissionDenied("x")
        return vertex

    first = on_day(0, refused=True)
    first.get_errors[paused.name] = ServiceUnavailable("x")
    held = read(tmp_path, first, include_pipelines=True)
    assert held.saved_millis is None
    assert held.pair().first_window_start_millis is not None
    for day in (1, 19):
        refused = read(tmp_path, on_day(day, refused=True), include_pipelines=True)
        assert refused.saved_millis is not None

    result = read(tmp_path, on_day(20, refused=False), include_pipelines=True)
    assert result.written_runs == {"paused", "inside"}


def test_run_that_ends_while_jobs_are_read_first_gets_its_job_next_time(
    tmp_path: Path,
) -> None:
    ended = NOW + timedelta(minutes=30)
    runs = [
        run_of_job(changed=ended),
        pipeline_run("run-2", NOW + timedelta(minutes=58)),
    ]
    one_by_one = patch(
        f"{_VERTEXAI}.vertexai.get_vertexai_disable_parallelism", return_value=True
    )
    first = read(
        tmp_path,
        SlowJobs([], runs=runs),
        include_pipelines=True,
        patches=[one_by_one],
    )
    assert "run-1" in first.written_runs

    backing = job(
        CUSTOM_JOB, "backing", NOW + timedelta(minutes=25), billing_id=BILLING_ID
    )
    result = read(
        tmp_path,
        FakeJobs([backing], runs=runs, now=NOW + timedelta(days=1)),
        include_pipelines=True,
    )
    assert report(result).backing_jobs_linked == 1
    assert "backing" in result.written_runs


def test_newest_job_kept_when_none_is_listed(tmp_path: Path) -> None:
    result = after(tmp_path, FakeJobs([]))
    assert result.pair().newest_job_create_millis == datetime_to_ts_millis(SAVED)


def test_pipelines_turned_on_after_a_jobs_only_ingestion_are_all_written(
    tmp_path: Path,
) -> None:
    read(tmp_path, FakeJobs([job(CUSTOM_JOB, "custom", CREATED)]))
    old = pipeline_run("run-1", ago(days=60))
    result = read(tmp_path, FakeJobs([], runs=[old]), include_pipelines=True)
    assert [urn for urn, _ in result.pages] == [flow_urn(FLOW)]


@pytest.mark.parametrize(
    "job_type,state",
    [
        *((CUSTOM_JOB, state) for state in IN_FLIGHT_JOB),
        *((kind, "RUNNING") for kind in CUSTOM_TRAINING_KINDS),
    ],
)
def test_job_window_held_by_job_in_flight(
    job_type: str, state: str, tmp_path: Path
) -> None:
    jobs = [
        job(job_type, "ended", CREATED - timedelta(hours=1)),
        job(job_type, "in-flight", CREATED, state=state),
    ]
    result = after(tmp_path, FakeJobs(jobs), **only(job_type))
    assert window_start(result) == HELD


BACKING = job(CUSTOM_JOB, "backing", CREATED, billing_id=BILLING_ID)


@pytest.mark.parametrize("task_id", [TASK_ID, 6], ids=["linked", "task_not_found"])
@pytest.mark.parametrize("read_by", ["list", "name"])
def test_job_window_held_by_job_whose_run_is_in_flight(
    read_by: str, task_id: int, tmp_path: Path
) -> None:
    changed = CREATED if read_by == "list" else ago(days=2)
    run = run_of_job(changed=changed, state="PIPELINE_STATE_RUNNING", task_id=task_id)
    result = after(
        tmp_path,
        FakeJobs([BACKING], runs=[run]),
        include_pipelines=True,
        in_flight={run.name: BILLING_ID},
    )
    assert result.vertex.read == ["run-1"]
    assert report(result).backing_jobs_linked == int(task_id == TASK_ID)
    assert window_start(result) == HELD


def test_job_window_held_by_job_whose_run_read_failed(
    tmp_path: Path, retries_run_out: None
) -> None:
    run = run_of_job(changed=CREATED)
    vertex = FakeJobs([BACKING], runs=[run])
    vertex.get_errors[run.name] = ServiceUnavailable("x")
    result = after(tmp_path, vertex, include_pipelines=True)
    assert window_start(result) == HELD

    linked = read(
        tmp_path,
        FakeJobs([BACKING], runs=[run], now=NOW + timedelta(days=1)),
        include_pipelines=True,
    )
    assert report(linked).backing_jobs_linked == 1
    assert "backing" in linked.written_runs


@pytest.mark.parametrize("error", [ServiceUnavailable("x"), PermissionDenied("x")])
def test_job_window_held_by_job_when_the_pipeline_list_is_lost(
    error: GoogleAPICallError, tmp_path: Path, retries_run_out: None
) -> None:
    vertex = FakeJobs([BACKING, job(CUSTOM_JOB, "custom", ago(hours=5))])
    vertex.list_errors[REGION] = error
    result = after(tmp_path, vertex, include_pipelines=True)
    assert result.written_runs == {"custom"}
    assert window_start(result) == HELD


def test_only_jobs_of_unread_runs_hold_when_the_pipelines_read_stops_partway(
    tmp_path: Path,
) -> None:
    unread = job(CUSTOM_JOB, "unread", ago(hours=1), billing_id="43")
    older = pipeline_run("older", ago(hours=5), labels={PIPELINE_BILLING_LABEL: "43"})
    result = after(
        tmp_path,
        FakeJobs([BACKING, unread], runs=[run_of_job(changed=CREATED), older]),
        include_pipelines=True,
        patches=[raise_on("older")],
    )
    assert report(result).backing_jobs_linked == 1
    assert window_start(result) == datetime_to_ts_millis(ago(hours=1))


def ml_metadata(**fake: Dict[str, Any]) -> List[Any]:
    """Patches that answer these ML Metadata reads."""
    return [
        *(patch.object(MLMetadataHelper, name, **kw) for name, kw in fake.items()),
        patch(f"{_VERTEXAI}.vertexai.MetadataServiceClient"),
    ]


def unreadable(call_kind: str, error: GoogleAPICallError) -> List[Any]:
    """Patches that make one call of a custom job's details fail."""
    execution = ExecutionMetadata(execution_name="execution")
    helper: Dict[str, Dict[str, Any]] = {
        "ml_metadata": {"_read_job_executions": dict(side_effect=error)},
        "ml_metadata_artifacts": {
            "_read_job_executions": dict(return_value=[execution]),
            "_extract_artifact_lineage": dict(side_effect=error),
        },
        "training_job_lookup": {"_read_job_executions": dict(return_value=[])},
    }
    patches = ml_metadata(**helper[call_kind])
    if call_kind == "training_job_lookup":
        patches.append(
            patch(
                f"{_VERTEXAI}.vertexai_training_extractor.get_job_result_status",
                side_effect=error,
            )
        )
    return patches


@pytest.mark.parametrize("job_type", ONE_OF_EACH_LIST)
@pytest.mark.parametrize(
    "call_kind", ["ml_metadata", "ml_metadata_artifacts", "training_job_lookup"]
)
def test_job_window_held_by_job_kept_after_transient_stop(
    call_kind: str, job_type: str, tmp_path: Path
) -> None:
    # The first job read stops the call; the second is kept without a try.
    jobs = [
        job(job_type, "tried", CREATED + timedelta(hours=1)),
        job(job_type, "not-tried", CREATED),
    ]
    options = dict(use_ml_metadata_for_lineage=True, **only(job_type))
    for listed, held in ((jobs, HELD), (jobs[:1], HELD + 3_600_000)):
        result = after(
            tmp_path,
            FakeJobs(listed),
            patches=unreadable(call_kind, ServiceUnavailable("x")),
            **options,
        )
        assert result.written_runs == set()
        assert window_start(result) == held


@pytest.mark.parametrize("call_kind", ["ml_metadata", "ml_metadata_artifacts"])
def test_backing_job_kept_after_transient_stop_is_linked_by_the_next_ingestion(
    call_kind: str, tmp_path: Path, retries_run_out: None
) -> None:
    runs = [run_of_job(changed=CREATED), pipeline_run("newer", ago(hours=1))]
    options: Dict[str, Any] = dict(
        include_pipelines=True, use_ml_metadata_for_lineage=True
    )
    kept = after(
        tmp_path,
        FakeJobs([BACKING], runs=runs),
        patches=unreadable(call_kind, ServiceUnavailable("x")),
        **options,
    )
    assert report(kept).backing_jobs_linked == 0

    result = read(
        tmp_path,
        FakeJobs([BACKING], runs=runs, now=NOW + timedelta(days=1)),
        patches=ml_metadata(_read_job_executions=dict(return_value=[])),
        **options,
    )
    assert report(result).backing_jobs_linked == 1
    assert "backing" in result.written_runs


def test_kept_backing_job_does_not_move_the_pipeline_time_past_an_older_lost_run(
    tmp_path: Path, retries_run_out: None
) -> None:
    older = ago(hours=5)
    vertex = FakeJobs(
        [BACKING], runs=[run_of_job(changed=CREATED), pipeline_run("older", older)]
    )
    vertex.get_errors[run_name("older")] = ServiceUnavailable("x")
    result = after(
        tmp_path,
        vertex,
        patches=unreadable("ml_metadata", ServiceUnavailable("x")),
        include_pipelines=True,
        use_ml_metadata_for_lineage=True,
    )
    assert result.saved_millis == datetime_to_ts_millis(older) - 1


def test_kept_backing_job_of_a_run_in_flight_does_not_hold_the_pipeline_time(
    tmp_path: Path, retries_run_out: None
) -> None:
    running = run_of_job(changed=ago(days=2), state="PIPELINE_STATE_RUNNING")
    result = after(
        tmp_path,
        FakeJobs([BACKING], runs=[running, pipeline_run("newer", ago(hours=1))]),
        in_flight={running.name: BILLING_ID},
        patches=unreadable("ml_metadata", ServiceUnavailable("x")),
        include_pipelines=True,
        use_ml_metadata_for_lineage=True,
    )
    assert report(result).backing_jobs_linked == 0
    assert result.saved_millis == datetime_to_ts_millis(ago(hours=1))


@pytest.mark.parametrize(
    "call_kind", ["ml_metadata", "ml_metadata_artifacts", "training_job_lookup"]
)
def test_job_lasting_error_does_not_hold_job_window(
    call_kind: str, tmp_path: Path
) -> None:
    result = after(
        tmp_path,
        FakeJobs([job(CUSTOM_JOB, "custom", CREATED)]),
        patches=unreadable(call_kind, PermissionDenied("x")),
        use_ml_metadata_for_lineage=True,
    )
    assert result.written_runs == {"custom"}
    assert result.warning_titles
    assert window_start(result) == NOT_HELD


@pytest.mark.parametrize("include_pipelines", [True, False])
def test_note_says_that_older_runs_and_jobs_are_not_read_when_their_warnings_stop(
    include_pipelines: bool, tmp_path: Path
) -> None:
    old = pipeline_run("old-run", ago(days=40))
    runs = [old, pipeline_run("new-run", ago(days=1))]

    def day(**config: Any) -> Result:
        vertex = FakeJobs([job(CUSTOM_JOB, "old-job", ago(days=40))], runs=runs)
        vertex.get_errors[old.name] = PermissionDenied("x")
        return read(
            tmp_path,
            vertex,
            patches=unreadable("training_job_lookup", PermissionDenied("x")),
            include_pipelines=include_pipelines,
            **config,
        )

    def warned(result: Result) -> List[str]:
        contexts = [c for w in report(result).warnings for c in w.context]
        return [i for i in ("old-run", "old-job") if any(i in c for c in contexts)]

    full, skips = day(**SWITCH_OFF), day()
    assert warned(full) == (["old-run"] if include_pipelines else []) + ["old-job"]
    assert warned(skips) == []
    assert (len(older_runs_notes(full)), len(older_runs_notes(skips))) == (0, 1)


def test_job_of_a_run_lost_for_good_does_not_hold_job_window(tmp_path: Path) -> None:
    run = run_of_job(changed=CREATED)
    vertex = FakeJobs([BACKING], runs=[run])
    vertex.get_errors[run.name] = PermissionDenied("x")
    result = after(tmp_path, vertex, include_pipelines=True)
    assert BACKING_JOBS_SKIPPED_TITLE in result.warning_titles
    assert window_start(result) == NOT_HELD


def test_task_not_found_job_reported_once_and_does_not_hold_window(
    tmp_path: Path,
) -> None:
    run = run_of_job(changed=CREATED, task_id=6)
    result = after(tmp_path, FakeJobs([BACKING], runs=[run]), include_pipelines=True)
    assert report(result).backing_jobs_skipped_task_not_found == 1
    assert result.warning_titles.count(BACKING_JOBS_SKIPPED_TITLE) == 1
    assert window_start(result) == NOT_HELD

    # Listed and read again, as an older job still holds the window.
    again = after(
        tmp_path,
        FakeJobs([BACKING], runs=[run]),
        newest_job=CREATED,
        include_pipelines=True,
    )
    assert report(again).backing_jobs_skipped_task_not_found == 0
    assert report(again).backing_jobs_relisted == 1
    assert not again.warning_titles


def test_relisted_job_counted_not_warned(tmp_path: Path) -> None:
    result = after(
        tmp_path, FakeJobs([BACKING]), newest_job=CREATED, include_pipelines=True
    )
    assert report(result).backing_jobs_relisted == 1
    assert report(result).backing_jobs_skipped_run_not_read == 0
    assert not result.warning_titles
    assert window_start(result) == NOT_HELD


def test_job_of_a_run_in_flight_is_warned_once_while_its_task_is_missing(
    tmp_path: Path,
) -> None:
    run = run_of_job(changed=CREATED, state="PIPELINE_STATE_RUNNING", task_id=6)
    result = after(
        tmp_path,
        FakeJobs([BACKING], runs=[run]),
        newest_job=CREATED,
        include_pipelines=True,
    )
    assert report(result).backing_jobs_relisted == 1
    assert not result.warning_titles
    assert window_start(result) == HELD


def test_relisted_job_whose_run_read_failed_is_warned(
    tmp_path: Path, retries_run_out: None
) -> None:
    run = run_of_job(changed=CREATED)
    vertex = FakeJobs([BACKING], runs=[run])
    vertex.get_errors[run.name] = ServiceUnavailable("x")
    result = after(tmp_path, vertex, newest_job=CREATED, include_pipelines=True)
    assert report(result).backing_jobs_skipped_run_not_read == 1
    assert report(result).backing_jobs_relisted == 0
    assert BACKING_JOBS_SKIPPED_TITLE in result.warning_titles


def test_new_job_of_a_run_that_is_gone_is_warned(tmp_path: Path) -> None:
    result = after(tmp_path, FakeJobs([BACKING]), include_pipelines=True)
    assert report(result).backing_jobs_skipped_run_not_read == 1
    assert report(result).backing_jobs_relisted == 0
    assert BACKING_JOBS_SKIPPED_TITLE in result.warning_titles


def left_out(result: Result) -> List[str]:
    return result.warning_contexts(TRAINING_JOBS_LEFT_OUT_TITLE)


def advice(result: Result) -> List[str]:
    """What each warning on jobs left out adds to its first sentences."""
    return [
        warning.message.replace(TRAINING_JOBS_LEFT_OUT, "")
        for warning in report(result).warnings
        if warning.title == TRAINING_JOBS_LEFT_OUT_TITLE
    ]


def past_cap(kind: str, **options: Any) -> List[JobProto]:
    """Two jobs that would hold the window; the cap of one keeps the first."""
    return [
        job(kind, "within", CREATED),
        job(kind, "past", CREATED - timedelta(hours=1), **options),
    ]


@pytest.mark.parametrize(
    "job_type, resource",
    [
        (CUSTOM_JOB, CUSTOM_JOB),
        (CUSTOM_TRAINING_KINDS[0], "/".join(CUSTOM_TRAINING_KINDS)),
    ],
)
def test_job_past_cap_does_not_hold_window(
    job_type: str, resource: str, tmp_path: Path
) -> None:
    result = after(
        tmp_path,
        FakeJobs(past_cap(job_type, state="RUNNING")),
        max_training_jobs_per_type=1,
        **only(job_type),
    )
    assert result.written_runs == {"within"}
    assert report(result).training_jobs_skipped_by_cap == 1
    assert left_out(result) == [
        f"project={PROJECT}, region={REGION}, resource={resource}"
    ]
    assert advice(result) == [TRAINING_JOBS_SKIPPED_LATER]
    assert window_start(result) == NOT_HELD


def test_held_backing_job_past_cap_does_not_hold_window(tmp_path: Path) -> None:
    run = run_of_job(changed=CREATED, state="PIPELINE_STATE_RUNNING")
    result = after(
        tmp_path,
        FakeJobs(past_cap(CUSTOM_JOB, billing_id=BILLING_ID), runs=[run]),
        max_training_jobs_per_type=1,
        include_pipelines=True,
    )
    assert report(result).training_jobs_skipped_by_cap == 1
    assert report(result).backing_jobs_linked == 0
    assert window_start(result) == NOT_HELD


@pytest.mark.parametrize("newest_job", [ago(hours=5), None], ids=["later", "first"])
@pytest.mark.parametrize("job_type", ONE_OF_EACH_LIST)
def test_new_jobs_take_cap_slots_first(
    job_type: str, newest_job: Optional[datetime], tmp_path: Path
) -> None:
    jobs = [
        job(job_type, "old1", ago(hours=6)),
        job(job_type, "new1", ago(hours=4)),
        job(job_type, "old2", ago(hours=5)),
        job(job_type, "new2", ago(hours=3)),
    ]
    result = after(
        tmp_path,
        FakeJobs(jobs),
        newest_job=newest_job,
        max_training_jobs_per_type=2,
        **only(job_type),
    )
    expected: Set[str] = {"new1", "new2"} if newest_job else {"old1", "new1"}
    assert result.written_runs == expected
    assert result.pair().newest_job_create_millis == datetime_to_ts_millis(ago(hours=3))


def test_relisted_jobs_fill_the_cap_slots_left(tmp_path: Path) -> None:
    jobs = [
        job(CUSTOM_JOB, "old1", ago(hours=6)),
        job(CUSTOM_JOB, "old2", ago(hours=5)),
        job(CUSTOM_JOB, "new1", ago(hours=4)),
    ]
    result = after(
        tmp_path,
        FakeJobs(jobs),
        newest_job=ago(hours=5),
        max_training_jobs_per_type=2,
    )
    assert result.written_runs == {"new1", "old1"}


@pytest.mark.parametrize(
    "limit, written, left_out",
    [
        (0, set(), 4),
        (-1, {"new1", "new2", "old1"}, 5),
        (None, {"new1", "new2", "old1", "old2"}, 0),
    ],
)
def test_limit_of_zero_or_less(
    limit: Optional[int], written: Set[str], left_out: int, tmp_path: Path
) -> None:
    ages = {"old1": 7, "old2": 6, "new1": 4, "new2": 3}
    jobs = [job(CUSTOM_JOB, name, ago(hours=age)) for name, age in ages.items()]
    config = {"max_training_jobs_per_type": limit, **only(CUSTOM_JOB)}
    result = after(tmp_path, FakeJobs(jobs), newest_job=ago(hours=5), **config)
    assert result.written_runs == written
    assert report(result).training_jobs_skipped_by_cap == left_out
    assert result.pair().newest_job_create_millis == datetime_to_ts_millis(ago(hours=3))
    without_jobs = after(tmp_path, FakeJobs([]), **config)
    assert report(without_jobs).training_jobs_skipped_by_cap == -(limit or 0)


def test_job_list_holds_no_more_jobs_than_the_limit(tmp_path: Path) -> None:
    old = [job(CUSTOM_JOB, f"old{n}", ago(hours=6)) for n in range(10)]
    new = [job(CUSTOM_JOB, f"new{n}", ago(hours=4)) for n in range(10)]
    vertex = PagedJobs([*old, *new])
    result = after(
        tmp_path, vertex, newest_job=ago(hours=5), max_training_jobs_per_type=3
    )
    assert result.written_runs == {"new0", "new1", "new2"}
    assert report(result).training_jobs_skipped_by_cap == 17
    # Three new jobs, three listed before, and the one that was just read.
    assert len(vertex.held) == 20
    assert max(vertex.held) - vertex.held[0] <= 7


def test_switch_off_lists_all_jobs(tmp_path: Path) -> None:
    jobs = [
        job(kind, f"{kind.lower()}-{age}", ago(days=age))
        for kind in WINDOWED_KINDS
        for age in (2, 40)
    ]
    vertex = FakeJobs(jobs)
    result = after(tmp_path, vertex, **SWITCH_OFF)
    assert vertex.job_filters == [""]
    assert result.written_runs == {j.name.rsplit("/", 1)[-1] for j in jobs}
    # The next ingestion with the switch on starts where this one looked last.
    assert window_start(result) == NOT_HELD
    assert result.pair().newest_job_create_millis == datetime_to_ts_millis(SAVED)


@pytest.mark.parametrize("job_type", ONE_OF_EACH_LIST)
def test_switch_off_reads_the_jobs_the_cap_leaves_in_listing_order(
    job_type: str, tmp_path: Path
) -> None:
    jobs = [job(job_type, "known", ago(days=2)), job(job_type, "new", CREATED)]
    options = {"window_start": ago(days=3), **only(job_type), **SWITCH_OFF}
    result = after(tmp_path, FakeJobs(jobs), max_training_jobs_per_type=1, **options)
    assert result.written_runs == {"known"}
    assert advice(result) == [TRAINING_JOBS_LIMIT_FIRST]
    result = after(tmp_path, FakeJobs(jobs), max_training_jobs_per_type=2, **options)
    assert not left_out(result)


@pytest.mark.parametrize("job_type", ONE_OF_EACH_LIST)
def test_job_past_the_cap_of_a_full_read_is_skipped_until_the_next_full_read(
    job_type: str, tmp_path: Path
) -> None:
    # Why the docs ask for a report without this warning before the switch goes on.
    jobs = [job(job_type, "within", ago(days=41)), job(job_type, "past", ago(days=40))]

    def next_ingestion(cap: int, **config: Any) -> Result:
        return read(
            tmp_path,
            FakeJobs(jobs),
            max_training_jobs_per_type=cap,
            **only(job_type),
            **config,
        )

    first = next_ingestion(1, **SWITCH_OFF)
    assert left_out(first)
    assert not report(first).failures
    assert not report(first).lost_reads
    assert next_ingestion(1).written_runs == set()
    assert next_ingestion(2).written_runs == set()
    assert next_ingestion(2, **SWITCH_OFF).written_runs == {"within", "past"}


def test_switch_off_warns_of_a_skipped_backing_job_on_every_ingestion(
    tmp_path: Path,
) -> None:
    jobs = [job(CUSTOM_JOB, "backing", ago(days=2), billing_id=BILLING_ID)]
    result = after(tmp_path, FakeJobs(jobs), include_pipelines=True, **SWITCH_OFF)
    assert BACKING_JOBS_SKIPPED_TITLE in result.warning_titles
    assert report(result).backing_jobs_relisted == 0


def test_switch_off_old_job_does_not_move_the_job_window_back(tmp_path: Path) -> None:
    running = [
        job(CUSTOM_JOB, "long", ago(days=40), state="RUNNING"),
        job(CUSTOM_JOB, "short", CREATED, state="RUNNING"),
    ]
    # The lookback of the recipe counts only with the switch on.
    first = read(tmp_path, FakeJobs(running), initial_lookback_days=90, **SWITCH_OFF)
    assert first.written_runs == {"long", "short"}
    assert window_start(first) == HELD

    switched_on = read(tmp_path, FakeJobs(running))
    assert switched_on.written_runs == {"short"}


def test_switch_off_keeps_the_job_window_open_for_a_job_that_runs(
    tmp_path: Path,
) -> None:
    def day(n: int) -> datetime:
        return NOW + timedelta(days=n)

    running = [job(CUSTOM_JOB, "long", CREATED, state="RUNNING")]
    for n in (0, 20):
        result = read(tmp_path, FakeJobs(running, now=day(n)), **SWITCH_OFF)
        assert window_start(result) == HELD

    ended = [job(CUSTOM_JOB, "long", CREATED)]
    switched_on = read(tmp_path, FakeJobs(ended, now=day(21)))
    assert switched_on.written_runs == {"long"}


@pytest.mark.parametrize("full_reads", [0, 1, 2])
@pytest.mark.parametrize("age_days, gets_its_end", [(10, True), (15, False)])
def test_job_that_runs_when_first_seen_gets_its_end_within_the_lookback(
    age_days: int, gets_its_end: bool, full_reads: int, tmp_path: Path
) -> None:
    # One ingestion a day, the first ones with the switch off. The job ends before the
    # last one.
    kind, created = CUSTOM_TRAINING_KINDS[0], ago(days=age_days)
    running = [job(kind, "long", created, state="RUNNING")]
    last = max(full_reads, 1)
    for day in range(last):
        read(
            tmp_path,
            FakeJobs(running, now=NOW + timedelta(days=day)),
            skip_unchanged_runs=day >= full_reads,
        )
    ended = [job(kind, "long", created)]
    result = read(tmp_path, FakeJobs(ended, now=NOW + timedelta(days=last)))
    events = [event for _, event in result.aspects("dataProcessInstanceRunEvent")]
    assert ("COMPLETE" in {event["status"] for event in events}) == gets_its_end


@pytest.mark.parametrize("switch", [False, True])
@pytest.mark.parametrize("state", ["SUCCEEDED", "RUNNING"])
def test_job_without_a_create_time_is_read(
    tmp_path: Path, state: str, switch: bool
) -> None:
    timeless = job(CUSTOM_TRAINING_KINDS[0], "timeless", CREATED, state=state)
    timeless.create_time = None
    jobs = [timeless, job(CUSTOM_TRAINING_KINDS[0], "new", CREATED)]
    result = after(tmp_path, FakeJobs(jobs), skip_unchanged_runs=switch)
    assert result.written_runs == {"timeless", "new"}
    assert list(report(result).failures) == []
    assert window_start(result) == NOT_HELD

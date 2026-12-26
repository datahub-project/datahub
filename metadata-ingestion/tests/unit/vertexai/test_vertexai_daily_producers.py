from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import (
    AbstractSet,
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
)
from unittest.mock import patch

import google.cloud.aiplatform as aiplatform
import pytest
from google.api_core.exceptions import (
    GoogleAPICallError,
    PermissionDenied,
    ServiceUnavailable,
)
from google.cloud.aiplatform_v1.types import (
    Artifact,
    ListPipelineJobsRequest,
    PipelineJob as PipelineJobProto,
    PipelineTaskDetail,
)

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.sink.file import FileSink
from datahub.ingestion.source.vertexai import vertexai_scope
from datahub.ingestion.source.vertexai.vertexai_constants import (
    LINKS_NOT_ADDED_LATER_TITLE,
    PIPELINE_BILLING_LABEL,
    RUN_NOT_READ_AGAIN_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_pipeline_extractor import (
    PipelineWindow,
    VertexAIPipelineExtractor,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAIPairState,
    pair_key,
)
from datahub.metadata.schema_classes import (
    DataFlowInfoClass,
    DataProcessInstanceOutputClass,
    MLModelPropertiesClass,
)
from tests.integration.vertexai.mock_vertexai import (
    OnePagePager,
    StoredAspectsGraph,
    gen_mock_links_model,
)
from tests.unit.vertexai.test_vertexai_window import (
    OTHER_REGION,
    PROJECT,
    REGION,
    STALE_URNS,
    FakeVertex,
    Result,
    flow_urn,
    ingest,
    millis,
    pipeline_run,
    run_name,
    save_states,
)

NUMBER = "123456789012"
MODEL = f"projects/{NUMBER}/locations/{REGION}/models/4242"


def dec(day: int, hour: int = 0, minute: int = 0) -> datetime:
    return datetime(2026, 12, day, hour, minute, tzinfo=timezone.utc)


CREATED = dec(22, 2)


def version_urn(version_id: str = "1") -> str:
    return f"urn:li:mlModel:(urn:li:dataPlatform:vertexai,{PROJECT}.model.4242_{version_id},PROD)"


def task_run_urn(run_id: str, project: str = PROJECT) -> str:
    return f"urn:li:dataProcessInstance:{project}.pipeline_task_run.{run_id}_outer"


@dataclass(frozen=True)
class Maker:
    """A pipeline run whose one step names a version as its output."""

    run_id: str
    started: datetime
    step_ended: datetime
    ended: datetime
    typed: bool = True
    version_id: str = "1"
    # Its update time stays at its start until it ends.
    quiet: bool = False
    billing_id: Optional[str] = None

    def at(self, now: datetime) -> PipelineJobProto:
        running = now < self.ended
        run = pipeline_run(
            self.run_id,
            (self.started if self.quiet else now - timedelta(hours=1))
            if running
            else self.ended,
            created=self.started,
            state="PIPELINE_STATE_RUNNING" if running else "PIPELINE_STATE_SUCCEEDED",
            labels={PIPELINE_BILLING_LABEL: self.billing_id}
            if self.billing_id
            else None,
        )
        schema = "google.VertexModel" if self.typed else "system.Artifact"
        uri = f"{MODEL}@{self.version_id}"
        detail: Dict[str, Any] = {
            "task_id": 2,
            "parent_task_id": 1,
            "task_name": "outer",
            "start_time": self.started,
            "outputs": {
                "model": {"artifacts": [{"schema_title": schema, "uri": uri}]},
            },
        }
        if now >= self.step_ended:
            detail["end_time"] = self.step_ended
        run.job_detail.task_details.append(PipelineTaskDetail(detail))
        return run


class NumberedVertex(FakeVertex):
    """Names a run with the project number, as Vertex AI does, whatever it was asked by."""

    @staticmethod
    def _numbered(run: PipelineJobProto) -> PipelineJobProto:
        run = PipelineJobProto(run)
        run.name = run.name.replace(f"projects/{PROJECT}/", f"projects/{NUMBER}/")
        return run

    def _page(self, request: ListPipelineJobsRequest, **options: Any) -> Any:
        page = super()._page(request, **options)
        page.pipeline_jobs = [self._numbered(run) for run in page.pipeline_jobs]
        return page

    def get_pipeline_job(self, name: str, **options: Any) -> PipelineJobProto:
        name = name.replace(f"projects/{NUMBER}/", f"projects/{PROJECT}/")
        return self._numbered(super().get_pipeline_job(name, **options))


@dataclass
class Models:
    """The one model, with these versions, in one region."""

    created: Dict[str, Optional[datetime]] = field(
        default_factory=lambda: {"1": CREATED}
    )
    billing_ids: Dict[str, str] = field(default_factory=dict)
    region: str = REGION
    error: Optional[Exception] = None
    versions_error: Optional[Exception] = None

    def __call__(self, region: str, cls: type) -> List[Any]:
        if cls is not aiplatform.Model or region != self.region:
            return []
        if self.error is not None:
            raise self.error
        model = gen_mock_links_model()
        client = model.versioning_registry.client
        protos = {p.version_id: p for p in client.list_model_versions.return_value}
        listed = []
        for version_id, created in self.created.items():
            proto = protos[version_id]
            proto.version_create_time = created
            billing_id = self.billing_ids.get(version_id)
            proto.labels = {PIPELINE_BILLING_LABEL: billing_id} if billing_id else {}
            listed.append(proto)
        client.list_model_versions.return_value = OnePagePager(listed)
        client.list_model_versions.side_effect = self.versions_error
        return [model]


def newest_run(now: datetime) -> PipelineJobProto:
    """The daily run of the one pipeline, which names no model. It moves the saved time
    on, and shows that the pipeline still has a run."""
    ended = now - timedelta(minutes=5)
    return pipeline_run(f"newest-{now.day}", ended, created=now - timedelta(hours=1))


@dataclass
class World:
    """One recipe over some days, with the DataHub that it writes to."""

    path: Path
    makers: Sequence[Maker]
    models: Models = field(default_factory=Models)
    config: Dict[str, Any] = field(default_factory=dict)
    # Where the first ingestion continues from; None for a new install.
    saved: Optional[datetime] = dec(21, 3)
    graph: StoredAspectsGraph = field(default_factory=StoredAspectsGraph)
    deleted: Set[str] = field(default_factory=set)
    get_errors: Dict[str, GoogleAPICallError] = field(default_factory=dict)
    newest: List[PipelineJobProto] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.path.mkdir(exist_ok=True)
        if self.saved is not None:
            pair = VertexAIPairState(pipeline_time_millis=millis(self.saved))
            save_states(
                self.path,
                pairs={pair_key(PROJECT, REGION): pair},
                stale_urns=STALE_URNS,
            )

    def vertex(self, now: datetime) -> NumberedVertex:
        runs = [
            m.at(now)
            for m in self.makers
            if m.started <= now and m.run_id not in self.deleted
        ]
        self.newest.append(newest_run(now))
        vertex = NumberedVertex([*runs, *self.newest], now=now)
        vertex.get_errors = {run_name(r): e for r, e in self.get_errors.items()}
        return vertex

    def day(
        self,
        now: datetime,
        vertex: Optional[FakeVertex] = None,
        patches: Sequence[Any] = (),
        **config: Any,
    ) -> Result:
        """One ingestion, whose records DataHub then stores."""
        result = ingest(
            self.path,
            vertex or self.vertex(now),
            listing=self.models,
            patches=[
                patch.object(FileSink, "to_graph", return_value=self.graph),
                *patches,
            ],
            **{"include_models": True, **self.config, **config},
        )
        self.store(result)
        return result

    def store(self, result: Result) -> None:
        for record in result.records:
            if record.get("changeType") == "UPSERT":
                mcp = MetadataChangeProposalWrapper.from_obj(record)
                assert mcp.entityUrn and mcp.aspectName and mcp.aspect
                stored = self.graph.entity_graph.setdefault(mcp.entityUrn, {})
                stored[mcp.aspectName] = mcp.aspect

    def shown(self, version_id: str = "1") -> List[str]:
        """The makers that the page of the version shows."""
        aspects = self.graph.entity_graph.get(version_urn(version_id), {})
        properties = aspects.get(MLModelPropertiesClass.ASPECT_NAME)
        return sorted(properties.trainingJobs or []) if properties else []

    def outputs(self, version_id: str = "1") -> List[str]:
        """The steps whose page shows the version as their output."""
        found = []
        for urn, aspects in self.graph.entity_graph.items():
            output = aspects.get(DataProcessInstanceOutputClass.ASPECT_NAME)
            edges = (output.outputEdges or []) if output else []
            if version_urn(version_id) in {edge.destinationUrn for edge in edges}:
                found.append(urn)
        return sorted(found)

    def links(self) -> Tuple[List[str], List[str]]:
        return self.shown(), self.outputs()


def makers_read(result: Result) -> List[str]:
    return sorted(n for n in result.vertex.read if not n.startswith("newest"))


def models_written(result: Result) -> bool:
    return any(r.get("entityUrn") == version_urn() for r in result.records)


def rechecks(result: Result, version_id: str = "1") -> Optional[Set[str]]:
    """The runs that the next ingestion reads for the version; None without an entry."""
    entries = result.pair().rechecks
    assert entries is not None
    entry = entries.get(version_urn(version_id))
    return None if entry is None else set(entry)


def report(result: Result) -> VertexAISourceReport:
    found = result.pipeline.source.get_report()
    assert isinstance(found, VertexAISourceReport)
    return found


# S made the version's shown link on day 22; T, still running then, turns out to fit as well.
S = Maker("run-s", dec(22, 1), dec(22, 3), dec(22, 3, 30))
T = Maker("run-t", dec(22, 0, 30), dec(22, 10), dec(22, 11))
QUIET_T = replace(T, quiet=True)
DAYS = [dec(22, 6), dec(23, 6), dec(24, 6), dec(25, 6)]
STEP_S, STEP_T = task_run_urn("run-s"), task_run_urn("run-t")


# --- One ingestion: which guess counts ------------------------------------------------


def test_guess_for_version_before_window_not_used(tmp_path: Path) -> None:
    # The window starts at 02:50 on day 21. T is read, a run that is gone made it.
    maker = replace(T, started=dec(21, 1))
    world = World(tmp_path, [maker], Models({"1": dec(21, 2)}))
    result = world.day(dec(23, 6))
    assert "run-t" in result.vertex.read
    assert world.links() == ([], [])
    assert report(result).model_producer_timed_pick_not_confirmed == 1
    assert report(result).model_versions_without_producer == 0
    assert rechecks(result) is None


def test_guess_for_version_made_at_window_start_counts(tmp_path: Path) -> None:
    maker = replace(T, started=dec(21, 1))
    world = World(tmp_path, [maker], Models({"1": dec(21, 2, 50)}))
    result = world.day(dec(23, 6))
    assert world.links() == ([STEP_T], [STEP_T])
    assert report(result).model_producer_timed_pick_not_confirmed == 0


def test_guess_for_the_step_datahub_shows_counts(tmp_path: Path) -> None:
    # The run goes on until day 23, so it is read again when the version is old.
    maker = replace(S, ended=dec(23, 1))
    world = World(tmp_path, [maker])
    world.day(DAYS[0])
    result = world.day(DAYS[1])
    assert "run-s" in result.vertex.read
    assert world.links() == ([STEP_S], [STEP_S])
    assert rechecks(result) is None


def test_version_without_create_time_gets_no_guess(tmp_path: Path) -> None:
    world = World(tmp_path, [S], Models({"1": None}))
    result = world.day(DAYS[0])
    assert world.links() == ([], [])
    assert report(result).model_versions_without_producer == 1


@pytest.mark.parametrize("created, counts", [(dec(9, 7), True), (dec(9, 5), False)])
def test_first_run_guess_counts_from_the_lookback_start(
    created: datetime, counts: bool, tmp_path: Path
) -> None:
    # A new install on day 23 at 06:00 looks back 14 days.
    maker = replace(T, started=dec(9, 1))
    world = World(tmp_path, [maker], Models({"1": created}), saved=None)
    world.day(dec(23, 6))
    assert world.shown() == ([STEP_T] if counts else [])


def test_guess_in_the_window_counts_when_the_shown_steps_run_was_not_read(
    tmp_path: Path,
) -> None:
    # Every run that could have made the version is in the window, so a full read picks
    # the same step.
    world = World(tmp_path, [T], saved=dec(21, 3))
    world.graph.entity_graph[version_urn()] = {
        MLModelPropertiesClass.ASPECT_NAME: MLModelPropertiesClass(
            trainingJobs=[task_run_urn("run-old")]
        )
    }
    result = world.day(DAYS[1])
    assert world.links() == ([STEP_T], [STEP_T])
    assert rechecks(result) is None


def test_step_of_an_automl_version_keeps_its_output_when_read_again(
    tmp_path: Path,
) -> None:
    # The AutoML job is the shown maker, so the page of the version never names the step.
    job = f"urn:li:dataProcessInstance:{PROJECT}.job.automl"

    def track_job(world: World, now: datetime) -> Result:
        read = VertexAIPipelineExtractor.get_workunits

        def with_job(extractor: VertexAIPipelineExtractor) -> Any:
            extractor.model_usage_tracker.track_model_training_job(version_urn(), job)
            yield from read(extractor)

        return world.day(
            now,
            patches=[
                patch.object(VertexAIPipelineExtractor, "get_workunits", with_job)
            ],
        )

    world = World(tmp_path, [replace(S, ended=dec(23, 1))])
    track_job(world, DAYS[0])
    assert world.links() == ([job], [STEP_S])
    result = track_job(world, DAYS[1])
    assert "run-s" in result.vertex.read
    assert world.links() == ([job], [STEP_S])
    assert rechecks(result) is None


# --- The bench rows: some days end like the same days with the switch off -------------

X = Maker("run-x", dec(22, 1), dec(22, 3), dec(22, 3, 30))
X2 = Maker("run-x2", dec(22, 1, 30), dec(22, 9), dec(22, 9, 30))
Y = Maker("run-y", dec(22, 0, 30), dec(22, 9), dec(22, 9, 30))
Z = Maker("run-z", dec(22, 0, 45), dec(22, 10), dec(22, 10, 30))
FR_S = Maker("fr-s", dec(14, 2), dec(14, 4), dec(14, 4, 30))
FR_T = Maker("fr-t", dec(13, 1), dec(22, 10), dec(23, 12))
REV_X = Maker("rev-x", dec(18, 1), dec(18, 3), dec(18, 3, 30))
REV_Y = Maker("rev-y", dec(13, 1), dec(20, 10), dec(20, 10, 30))
GAP_X = Maker("gap-x", dec(8, 1), dec(8, 3), dec(8, 3, 30))
GAP_Y = Maker("gap-y", dec(7, 1), dec(10, 10), dec(10, 10, 30))


@dataclass(frozen=True)
class Row:
    makers: Sequence[Maker]
    created: datetime = CREATED
    days: Sequence[datetime] = tuple(DAYS)
    # The first ingestion is one of an earlier version, which saved no progress.
    upgrade: bool = False
    lookback: int = 7


ROWS = {
    "worst": Row([S, QUIET_T]),
    "first-run": Row([FR_S, FR_T], dec(14, 3), upgrade=True),
    "fr-rev": Row(
        [REV_X, REV_Y], dec(18, 2), [dec(19, 6), dec(23, 6), dec(24, 6)], upgrade=True
    ),
    "rerun-alone": Row([X, X2]),
    "tie-elsewhere": Row([X, Y, Z]),
    "gap": Row(
        [GAP_X, GAP_Y],
        dec(8, 2),
        [dec(9, 6), dec(23, 6), dec(24, 6), dec(25, 6)],
        upgrade=True,
        lookback=14,
    ),
}


def run_days(path: Path, row: Row, switch: bool) -> Tuple[World, List[Result]]:
    world = World(
        path,
        row.makers,
        Models({"1": row.created}),
        saved=None if row.upgrade else dec(21, 3),
        config={"skip_unchanged_runs": switch, "initial_lookback_days": row.lookback},
    )
    results = []
    for index, now in enumerate(row.days):
        earlier_version = row.upgrade and index == 0
        config: Dict[str, Any] = (
            {"skip_unchanged_runs": False} if earlier_version else {}
        )
        results.append(world.day(now, **config))
        if earlier_version:
            (path / "state.json").unlink()
            save_states(path, stale_urns=STALE_URNS)
    return world, results


@pytest.mark.parametrize("key", ROWS)
def test_daily_runs_end_like_a_full_read(key: str, tmp_path: Path) -> None:
    daily, results = run_days(tmp_path / "daily", ROWS[key], switch=True)
    full, _ = run_days(tmp_path / "full", ROWS[key], switch=False)
    assert daily.links() == full.links()
    # The list is empty again, and the last day read none of these runs.
    assert results[-1].pair().rechecks == {}
    assert makers_read(results[-1]) == []


# --- The re-check list ----------------------------------------------------------------


@pytest.mark.parametrize("typed", [True, False])
def test_second_fitting_step_keeps_shown_step_and_lists_both_runs(
    typed: bool, tmp_path: Path
) -> None:
    world = World(tmp_path, [replace(m, typed=typed) for m in (S, T)])
    world.day(DAYS[0])
    result = world.day(DAYS[1])
    assert makers_read(result) == ["run-t"]
    assert world.links() == ([STEP_S], [STEP_S])
    assert rechecks(result) == {"run-s", "run-t"}
    assert report(result).model_producer_may_be_wrong == 1
    assert report(result).model_producer_timed_pick_not_confirmed == 0


def test_tie_that_drops_the_shown_step_ends_the_check(tmp_path: Path) -> None:
    # No step is shown any more, so there is none that may be wrong.
    world = World(tmp_path, [X, Y, Z])
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.get_errors = {"run-z": PermissionDenied("x")}
    result = world.day(DAYS[2])
    assert world.links() == ([], [])
    assert rechecks(result) is None


def test_recheck_runs_are_read_once_and_settle_the_version(tmp_path: Path) -> None:
    world = World(tmp_path, [S, T])
    results = [world.day(now) for now in DAYS[:3]]
    # Vertex AI names both runs with the project number, the stored step with the id.
    assert makers_read(results[2]) == ["run-s", "run-t"]
    assert world.links() == ([], [])
    assert rechecks(results[2]) is None
    assert report(results[2]).model_producer_may_be_wrong == 0
    assert report(results[2]).model_producer_stored_step_dropped == 1


def test_recheck_run_that_the_window_reads_is_read_once(tmp_path: Path) -> None:
    # S changes again after day 23, so the window of day 24 lists it.
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.makers = [replace(S, ended=dec(24, 5)), T]
    result = world.day(DAYS[2])
    assert makers_read(result) == ["run-s", "run-t"]


@pytest.mark.parametrize(
    "unreadable, error",
    [("run-s", ServiceUnavailable("x")), ("run-t", PermissionDenied("x"))],
)
def test_recheck_run_unreadable_for_another_reason_stays_listed(
    unreadable: str,
    error: GoogleAPICallError,
    tmp_path: Path,
    retries_run_out: None,
) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.get_errors = {unreadable: error}
    result = world.day(DAYS[2])
    assert rechecks(result) == {"run-s", "run-t"}
    assert world.shown() == [STEP_S]
    world.get_errors = {}
    assert rechecks(world.day(DAYS[3])) is None
    assert world.links() == ([], [])


def test_temporary_recheck_failure_still_writes_the_models_and_moves_both_windows(
    tmp_path: Path, retries_run_out: None
) -> None:
    late = replace(S, run_id="run-late", version_id="2", started=dec(24, 1))
    late = replace(late, step_ended=dec(24, 3), ended=dec(24, 3, 30))
    world = World(tmp_path, [S, T, late], config={"include_training_jobs": True})
    world.day(DAYS[0])
    before = world.day(DAYS[1]).pair()
    world.models.created["2"] = dec(24, 2)
    world.get_errors = {"run-s": ServiceUnavailable("x")}
    after = world.day(DAYS[2]).pair()
    assert world.shown("2") == [task_run_urn("run-late")]
    assert after.pipeline_time_millis == millis(DAYS[2] - timedelta(minutes=5))
    assert before.job_window_start_millis is not None
    assert after.job_window_start_millis == before.job_window_start_millis + millis(
        DAYS[2]
    ) - millis(DAYS[1])


@pytest.mark.parametrize("error", [PermissionDenied("x"), ServiceUnavailable("x")])
def test_recheck_list_unchanged_when_model_step_held_or_lost(
    error: GoogleAPICallError, tmp_path: Path, retries_run_out: None
) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.models.error = error
    result = world.day(DAYS[2])
    assert rechecks(result) == {"run-s", "run-t"}
    assert report(result).model_producer_may_be_wrong == 1


def test_recheck_entry_of_a_kept_model_stays(
    tmp_path: Path, retries_run_out: None
) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.models.versions_error = ServiceUnavailable("x")
    assert rechecks(world.day(DAYS[2])) == {"run-s", "run-t"}


def test_recheck_entry_of_unlisted_or_labelled_version_removed(tmp_path: Path) -> None:
    makers = [
        *(S, T),
        replace(S, run_id="s-2", version_id="2"),
        replace(T, run_id="t-2", version_id="2"),
    ]
    world = World(tmp_path, makers, Models({"1": CREATED, "2": CREATED}))
    world.day(DAYS[0])
    day_1 = world.day(DAYS[1])
    assert rechecks(day_1) and rechecks(day_1, "2")
    world.models = Models({"2": CREATED}, billing_ids={"2": "77"})
    # A label names the maker, so what became of the other runs does not matter.
    world.get_errors = {"s-2": PermissionDenied("x")}
    assert world.day(DAYS[2]).pair().rechecks == {}


def test_shown_step_deleted_ends_the_check_when_the_other_run_is_refused(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, [S, T], get_errors={"run-t": PermissionDenied("x")})
    world.day(DAYS[0])
    world.get_errors = {}
    world.day(DAYS[1])
    world.deleted = {"run-s"}
    world.get_errors = {"run-t": PermissionDenied("x")}
    days = [world.day(now) for now in DAYS[2:4]]
    assert [makers_read(day) for day in days] == [["run-s", "run-t"], []]
    assert [rechecks(day) for day in days] == [set(), set()]


def test_third_fitting_step_joins_an_entry_that_could_not_be_read(
    tmp_path: Path,
) -> None:
    third = Maker("run-u", dec(22, 0, 15), dec(23, 10), dec(23, 11))
    world = World(tmp_path, [S, T, third])
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.get_errors = {"run-s": PermissionDenied("x")}
    assert rechecks(world.day(DAYS[2])) == {"run-s", "run-t", "run-u"}


def test_entries_of_one_region_are_not_saved_for_the_next(tmp_path: Path) -> None:
    world = World(tmp_path, [S, T], config={"regions": [REGION, OTHER_REGION]})
    world.day(DAYS[0])
    result = world.day(DAYS[1])
    assert rechecks(result) == {"run-s", "run-t"}
    assert not result.pair(OTHER_REGION).rechecks
    assert report(result).model_producer_may_be_wrong == 1


def test_shown_step_deleted_is_asked_once_then_only_counted(tmp_path: Path) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.deleted = {"run-s"}
    days = [world.day(dec(day, 6)) for day in (23, 24, 25, 26)]
    assert [day.vertex.read.count("run-s") for day in days] == [0, 1, 0, 0]
    assert [report(day).model_producer_may_be_wrong for day in days] == [1, 1, 1, 1]
    assert world.shown() == [STEP_S]


def test_fitting_step_deleted_confirms_the_shown_step(tmp_path: Path) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.deleted = {"run-t"}
    assert rechecks(world.day(DAYS[2])) is None
    assert world.links() == ([STEP_S], [STEP_S])


@pytest.mark.parametrize(
    "step",
    [
        task_run_urn("run-s", project="other-project"),
        f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.nopath",
    ],
)
def test_shown_step_without_a_run_name_is_only_counted(
    step: str, tmp_path: Path
) -> None:
    world = World(tmp_path, [T], saved=dec(22, 6))
    world.graph.entity_graph[version_urn()] = {
        MLModelPropertiesClass.ASPECT_NAME: MLModelPropertiesClass(trainingJobs=[step])
    }
    days = [world.day(now) for now in DAYS[1:3]]
    assert [rechecks(day) for day in days] == [set(), set()]
    assert world.shown() == [step]


def test_shown_run_that_the_window_lost_for_good_is_only_counted(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.makers = [replace(S, ended=dec(23, 1)), T]
    world.get_errors = {"run-s": PermissionDenied("x")}
    result = world.day(DAYS[1])
    assert makers_read(result) == ["run-s", "run-t"]
    assert rechecks(result) == set()
    assert world.shown() == [STEP_S]


def test_shown_step_of_another_region_is_asked_once_then_only_counted(
    tmp_path: Path,
) -> None:
    # A step's URN does not name its region, so its run is asked for in the version's.
    world = World(
        tmp_path, [T], saved=dec(22, 6), config={"regions": [REGION, OTHER_REGION]}
    )
    elsewhere = task_run_urn("run-elsewhere")
    world.graph.entity_graph[version_urn()] = {
        MLModelPropertiesClass.ASPECT_NAME: MLModelPropertiesClass(
            trainingJobs=[elsewhere]
        )
    }

    def day(now: datetime) -> Result:
        vertex = world.vertex(now)
        there = pipeline_run("run-elsewhere", dec(22, 3), region=OTHER_REGION)
        vertex.runs[there.name] = there
        return world.day(now, vertex)

    days = [day(now) for now in DAYS[1:4]]
    asked = [
        [
            name
            for name in d.vertex.gets
            if name.endswith("elsewhere") and REGION in name
        ]
        for d in days
    ]
    assert [len(names) for names in asked] == [0, 1, 0]
    assert [rechecks(d) for d in days] == [{"run-elsewhere", "run-t"}, set(), set()]
    assert world.shown() == [elsewhere]


@pytest.mark.parametrize("both_read_on_day_23", [False, True])
def test_better_proven_second_step_keeps_shown_step_and_stays_counted(
    both_read_on_day_23: bool, tmp_path: Path
) -> None:
    # Known limit: an ingestion with the switch off would show the typed step.
    shown = replace(S, typed=False)
    if both_read_on_day_23:
        shown = replace(shown, ended=dec(22, 12))
    world = World(tmp_path, [shown, T])
    days = [world.day(now) for now in DAYS]
    assert world.shown() == [STEP_S]
    assert [report(day).model_producer_may_be_wrong for day in days] == [0, 1, 1, 1]
    assert rechecks(days[-1]) == set()
    assert makers_read(days[-1]) == []


def test_shown_run_that_cannot_be_built_is_only_counted_and_never_holds_the_models_twice(
    tmp_path: Path,
) -> None:
    build = VertexAIPipelineExtractor._get_pipeline_metadata

    def broken(extractor: VertexAIPipelineExtractor, run: Any, details: Any) -> Any:
        if run.name == "run-s":
            raise TypeError("bug")
        return build(extractor, run, details)

    bug = [patch.object(VertexAIPipelineExtractor, "_get_pipeline_metadata", broken)]
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    days = [world.day(now, patches=bug) for now in DAYS[2:4]]
    assert [models_written(day) for day in days] == [False, True]
    assert [rechecks(day) for day in days] == [set(), set()]
    assert world.shown() == [STEP_S]
    # The build warns itself; that the run is not read again on its own is not news.
    assert RUN_NOT_READ_AGAIN_TITLE not in days[0].warning_titles


def artifacts_bug() -> Any:
    collect = VertexAIPipelineExtractor._collect_task_run_refs

    def broken(extractor: VertexAIPipelineExtractor, detail: Any, kind: Any) -> Any:
        if detail.start_time == S.started:
            raise TypeError("bug")
        return collect(extractor, detail, kind)

    return patch.object(VertexAIPipelineExtractor, "_collect_task_run_refs", broken)


def write_bug() -> Any:
    write = VertexAIPipelineExtractor._get_pipeline_workunits

    def broken(
        extractor: VertexAIPipelineExtractor, run: Any, *args: Any, **options: Any
    ) -> Any:
        if run.name == "run-s":
            raise TypeError("bug")
        yield from write(extractor, run, *args, **options)

    return patch.object(VertexAIPipelineExtractor, "_get_pipeline_workunits", broken)


@pytest.mark.parametrize("bug", [artifacts_bug, write_bug])
def test_error_of_ours_in_a_recheck_run_holds_the_models_only_once(
    bug: Callable[[], Any], tmp_path: Path
) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    days = [world.day(now, patches=[bug()]) for now in DAYS[2:4]]
    assert [models_written(day) for day in days] == [False, True]
    assert [rechecks(day) for day in days] == [set(), set()]
    assert days[1].saved_millis == millis(DAYS[3] - timedelta(minutes=5))
    assert world.shown() == [STEP_S]


@pytest.mark.parametrize("error", [ServiceUnavailable("x"), PermissionDenied("x")])
def test_recheck_run_that_keeps_failing_does_not_block_the_next_entry(
    error: GoogleAPICallError,
    tmp_path: Path,
    retries_run_out: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A temporary failure stops these reads for the region, as repeated refusals do.
    monkeypatch.setattr(vertexai_scope, "REFUSALS_BEFORE_STOP", 1)
    makers = [
        *(S, T),
        replace(S, run_id="s-2", version_id="2"),
        replace(T, run_id="t-2", version_id="2"),
    ]
    world = World(tmp_path, makers, Models({"1": CREATED, "2": CREATED}))
    world.day(DAYS[0])
    world.day(DAYS[1])
    world.get_errors = {"run-s": error}
    first, second = (world.day(now) for now in DAYS[2:4])
    assert set(makers_read(first)) == {"run-s"}
    assert rechecks(first, "2") == {"s-2", "t-2"}
    assert {"run-s", "s-2", "t-2"} <= set(makers_read(second))
    assert rechecks(second, "2") is None
    assert (world.shown("2"), rechecks(second)) == ([], {"run-s", "run-t"})


def test_recheck_run_gives_no_skipped_run_or_link_warning(
    tmp_path: Path, retries_run_out: None
) -> None:
    world = World(tmp_path, [S, T], config={"include_training_jobs": True})
    world.day(DAYS[0])
    world.day(DAYS[1])
    # Only the two re-check runs are read, and they lose links for good: the list of
    # training jobs is refused.
    vertex = NumberedVertex([S.at(DAYS[2]), T.at(DAYS[2])], now=DAYS[2])
    result = world.day(DAYS[2], vertex, patches=[refused_training_jobs()])
    assert makers_read(result) == ["run-s", "run-t"]
    assert LINKS_NOT_ADDED_LATER_TITLE not in result.warning_titles


def refused_training_jobs() -> Any:
    return patch(
        "datahub.ingestion.source.vertexai.vertexai_training_extractor.VertexAITrainingExtractor.get_workunits",
        side_effect=PermissionDenied("x"),
    )


def test_recheck_of_an_old_run_leaves_the_pipeline_page(tmp_path: Path) -> None:
    # Vertex AI has only the two old runs left, and neither writes the page.
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    vertex = NumberedVertex([S.at(DAYS[2]), T.at(DAYS[2])], now=DAYS[2])
    assert makers_read(world.day(DAYS[2], vertex)) == ["run-s", "run-t"]
    page = world.graph.entity_graph[flow_urn()][DataFlowInfoClass.ASPECT_NAME]
    assert page.customProperties["resource_name"].endswith("/newest-23")


def test_recheck_run_with_a_kept_job_does_not_hold_the_pipeline_time(
    tmp_path: Path,
) -> None:
    hold = PipelineWindow.hold_runs_of

    def job_kept(window: PipelineWindow, _: AbstractSet[str]) -> None:
        hold(window, {"77"})

    makers = [replace(S, billing_id="77"), T]
    world = World(tmp_path, makers, config={"include_training_jobs": True})
    world.day(DAYS[0])
    world.day(DAYS[1])
    result = world.day(
        DAYS[2],
        patches=[patch.object(PipelineWindow, "hold_runs_of", job_kept)],
    )
    assert "run-s" in result.vertex.read
    assert result.saved_millis == millis(DAYS[2] - timedelta(minutes=5))


# --- Runs that are missing while the model step still judges --------------------------


def test_run_of_the_window_lost_for_now_judges_no_version(
    tmp_path: Path, retries_run_out: None
) -> None:
    world = World(tmp_path, [S, T], get_errors={"run-s": ServiceUnavailable("x")})
    world.day(DAYS[1])
    assert world.links() == ([], [])


def test_run_of_the_window_lost_for_good_picks_like_a_full_read(tmp_path: Path) -> None:
    worlds = [
        World(
            tmp_path / str(switch),
            [S, T],
            get_errors={"run-s": PermissionDenied("x")},
            config={"skip_unchanged_runs": switch},
        )
        for switch in (True, False)
    ]
    for world in worlds:
        world.day(DAYS[1])
    assert worlds[0].links() == worlds[1].links() == ([STEP_T], [STEP_T])


def test_refused_pipeline_list_leaves_the_recheck_entries(tmp_path: Path) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    world.day(DAYS[1])
    vertex = world.vertex(DAYS[2])
    vertex.list_errors = {REGION: PermissionDenied("x")}
    result = world.day(DAYS[2], vertex)
    assert models_written(result)
    assert world.shown() == [STEP_S]
    assert rechecks(result) == {"run-s", "run-t"}
    assert report(result).model_producer_may_be_wrong == 1


def test_version_made_after_the_list_is_judged_again_next_time(tmp_path: Path) -> None:
    # Both runs fit a version made at 06:00:30 on day 22. The second one starts after the
    # list was requested, so that day only the first is seen.
    created = DAYS[0] + timedelta(seconds=30)
    first = Maker("run-first", dec(22, 1), DAYS[0] + timedelta(minutes=1), dec(22, 9))
    second = Maker(
        "run-second", DAYS[0] + timedelta(seconds=10), dec(22, 7), dec(22, 8)
    )
    links = []
    for switch in (True, False):
        world = World(
            tmp_path / str(switch),
            [first, second],
            Models({"1": created}),
            config={"skip_unchanged_runs": switch},
        )
        vertex = world.vertex(DAYS[0])
        # Read a minute later than it is listed, the step has ended.
        vertex.single_reads[run_name("run-first")] = first.at(
            DAYS[0] + timedelta(minutes=2)
        )
        world.day(DAYS[0], vertex)
        assert world.shown() == [task_run_urn("run-first")]
        world.day(DAYS[1])
        links.append(world.links())
    assert links[0] == links[1] == ([], [])


# --- The switch, and the counts -------------------------------------------------------


@pytest.mark.parametrize("entry", [[], ["run-s", "run-t"]])
def test_switch_off_judges_every_version_and_empties_the_recheck_list(
    entry: List[str], tmp_path: Path
) -> None:
    world = World(tmp_path, [S, T], saved=None)
    pair = VertexAIPairState(
        pipeline_time_millis=millis(DAYS[1]),
        rechecks={version_urn(): entry, version_urn("gone"): ["run-gone"]},
    )
    save_states(
        tmp_path, pairs={pair_key(PROJECT, REGION): pair}, stale_urns=STALE_URNS
    )
    world.graph.entity_graph[version_urn()] = {
        MLModelPropertiesClass.ASPECT_NAME: MLModelPropertiesClass(
            trainingJobs=[STEP_S]
        )
    }
    result = world.day(DAYS[2], skip_unchanged_runs=False)
    # Every run is listed, so none is asked for.
    assert makers_read(result) == ["run-s", "run-t"]
    assert result.pair().rechecks == {}
    assert world.shown() == []
    assert report(result).model_producer_may_be_wrong == 0
    assert report(result).model_producer_timed_pick_not_confirmed == 0


def test_switch_off_takes_a_step_that_fits_an_old_version_alone(tmp_path: Path) -> None:
    world = World(tmp_path, [T], saved=DAYS[1])
    result = world.day(DAYS[2], skip_unchanged_runs=False)
    assert world.links() == ([STEP_T], [STEP_T])
    assert result.pair().rechecks == {}


@pytest.mark.parametrize("makers", [[T], []])
def test_version_that_shows_a_job_counts_only_when_a_step_fits(
    makers: List[Maker], tmp_path: Path
) -> None:
    job = f"urn:li:dataProcessInstance:{PROJECT}.job.automl"
    world = World(tmp_path, makers, saved=dec(22, 6))
    world.graph.entity_graph[version_urn()] = {
        MLModelPropertiesClass.ASPECT_NAME: MLModelPropertiesClass(trainingJobs=[job])
    }
    result = world.day(DAYS[1])
    assert world.shown() == [job]
    assert report(result).model_producer_timed_pick_not_confirmed == len(makers)
    assert report(result).model_versions_without_producer == 0


def test_refused_pipeline_list_of_a_new_region_saves_nothing_for_it(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, [S, T], saved=None)
    vertex = world.vertex(DAYS[0])
    vertex.list_errors = {REGION: PermissionDenied("x")}
    state = world.day(DAYS[0], vertex).state
    assert state is not None and state.pairs == {}


def test_entries_are_saved_when_only_the_evaluations_fail(tmp_path: Path) -> None:
    # The saved time has moved past T, so no later window reads it again.
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    evaluations = patch(
        "datahub.ingestion.source.vertexai.vertexai_model_extractor.VertexAIModelExtractor.get_evaluation_workunits",
        side_effect=TypeError("bug"),
    )
    result = world.day(DAYS[1], include_evaluations=True, patches=[evaluations])
    assert models_written(result)
    assert rechecks(result) == {"run-s", "run-t"}


def test_recheck_run_gives_no_entry_about_its_model_outputs(tmp_path: Path) -> None:
    # An earlier ingestion reported them, and a run after it may have corrected the step.
    def day(now: datetime) -> Result:
        vertex = world.vertex(now)
        for maker in ("run-s", "run-t"):
            run = vertex.runs[run_name(maker)]
            outputs = run.job_detail.task_details[-1].outputs["model"]
            outputs.artifacts.append(
                Artifact(schema_title="google.VertexModel", uri=MODEL)
            )
        return world.day(now, vertex)

    world = World(tmp_path, [S, T])
    days = [day(now) for now in DAYS[:3]]
    assert makers_read(days[2]) == ["run-s", "run-t"]
    counts = [report(d).pipeline_tasks_model_output_without_version for d in days]
    assert counts == [1, 1, 0]


def test_entries_wait_while_the_recipe_reads_no_models(tmp_path: Path) -> None:
    # The first day without models reads the last day again, and these runs are older.
    world = World(tmp_path, [S, T], config={"initial_lookback_days": 1})
    world.day(DAYS[0])
    world.day(DAYS[1])
    for now in DAYS[2:4]:
        result = world.day(now, include_models=False)
        assert makers_read(result) == []
        assert rechecks(result) == {"run-s", "run-t"}

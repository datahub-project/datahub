import itertools
import json
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, Type
from unittest.mock import Mock, patch

import pytest
import requests
from google.api_core.exceptions import PermissionDenied, ServiceUnavailable

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import RecordEnvelope
from datahub.ingestion.api.sink import Sink
from datahub.ingestion.reporting.datahub_ingestion_run_summary_provider import (
    DatahubIngestionRunSummaryProvider,
)
from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_constants import (
    LAST_WINDOW_READ_AGAIN_TITLE,
    RECORDS_GIVEN_UP_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_state import (
    LastRecords,
    SavedWindow,
    VertexAIPairState,
    pair_key,
    start_again,
)
from datahub.metadata.schema_classes import (
    ExecutionRequestResultClass,
    StructuredExecutionReportClass,
)
from tests.integration.vertexai.mock_vertexai import StoredAspectsGraph
from tests.test_helpers.graph_helpers import MockDataHubGraph
from tests.unit.vertexai import test_vertexai_daily_producers as daily_producers
from tests.unit.vertexai.test_vertexai_daily_producers import (
    CREATED,
    Maker,
    Models,
    NumberedVertex,
    S,
    T,
    World,
    dec,
    report,
    version_urn,
)
from tests.unit.vertexai.test_vertexai_job_window import CUSTOM_JOB, FakeJobs, job
from tests.unit.vertexai.test_vertexai_window import (
    PROJECT,
    REGION,
    SWITCH_OFF,
    Result,
    ingest,
    millis,
    pipeline_run,
    save_states,
)

Refuses = Callable[[str, str], bool]
EXECUTION_REQUEST = "urn:li:dataHubExecutionRequest:"
RESULT = ExecutionRequestResultClass.ASPECT_NAME


def nothing(urn: str, aspect: str) -> bool:
    return False


def about(*names: str, aspect: Optional[str] = None) -> Refuses:
    """Refuses the records of the entities with one of `names` in their URN."""
    return lambda urn, asked: (
        any(name in urn for name in names) and aspect in (None, asked)
    )


def everything(urn: str, aspect: str) -> bool:
    return True


class ReportingGraph(StoredAspectsGraph):
    """Holds the results it was given. It counts their reads, which can fail."""

    def __init__(self) -> None:
        super().__init__()
        self.results_asked: List[str] = []
        self.result_error: Optional[Exception] = None

    def get_aspect(self, entity_urn: str, aspect_type: Type, version: int = 0) -> Any:
        if aspect_type is ExecutionRequestResultClass:
            self.results_asked.append(entity_urn)
            if self.result_error is not None:
                raise self.result_error
        return MockDataHubGraph.get_aspect(self, entity_urn, aspect_type, version)


class Vertex(NumberedVertex, FakeJobs):
    """Answers the reads of runs and of training jobs."""


@dataclass
class ReportedWorld(World):
    """A `World` whose DataHub can refuse records, and stores what each ingestion
    reported about them."""

    graph: ReportingGraph = field(default_factory=ReportingGraph)
    models: Models = field(default_factory=lambda: Models({}))
    jobs: Sequence[Any] = ()
    runs: Sequence[Any] = ()
    refuses: Refuses = nothing
    stores_result: bool = True

    def vertex(self, now: datetime) -> Vertex:
        plain = super().vertex(now)
        runs = [r for r in self.runs if r.create_time <= now]
        jobs = [j for j in self.jobs if j.create_time <= now]
        vertex = Vertex(jobs, runs=[*plain.runs.values(), *runs], now=now)
        vertex.get_errors = plain.get_errors
        return vertex

    def ingest(
        self,
        now: datetime,
        *,
        refuses: Refuses = nothing,
        stores_result: bool = True,
        run_id: Optional[str] = None,
        loses_a_list: bool = False,
        **options: Any,
    ) -> Result:
        self.refuses, self.stores_result = refuses, stores_result
        result = self.day(
            now,
            run_id=run_id or f"run-of-{now:%m-%d}",
            lists_jobs=True,
            **{"include_training_jobs": True, **options},
        )
        assert bool(result.pipeline.source.get_report().failures) is loses_a_list
        return result

    def store(self, result: Result) -> None:
        taken = []
        for record in result.records:
            if self.refuses(record["entityUrn"], record["aspectName"]):
                result.pipeline.sink.get_report().report_failure(record["entityUrn"])
            else:
                taken.append(record)
        super().store(replace(result, records=taken))
        if self.stores_result:
            self.report_as_datahub_does(result)

    def report_as_datahub_does(self, result: Result) -> None:
        def store(envelope: RecordEnvelope, _: Any) -> None:
            mcp = envelope.record
            assert isinstance(mcp, MetadataChangeProposalWrapper)
            assert mcp.entityUrn and mcp.aspect
            aspects = self.graph.entity_graph.setdefault(mcp.entityUrn, {})
            aspects[mcp.aspect.ASPECT_NAME] = mcp.aspect

        pipeline = result.pipeline
        DatahubIngestionRunSummaryProvider(
            Mock(spec=Sink, write_record_async=store), False, pipeline.ctx
        ).on_completion("SUCCESS", pipeline._get_structured_report(), pipeline.ctx)

    def stored(self) -> Dict[Tuple[str, str], Any]:
        return {
            (urn, name): aspect.to_obj()
            for urn, aspects in self.graph.entity_graph.items()
            for name, aspect in aspects.items()
            if not urn.startswith(("urn:li:dataHub",))
        }

    def full_read(self, now: datetime, **config: Any) -> Dict[Tuple[str, str], Any]:
        """What DataHub holds after one ingestion that reads everything."""
        full = ReportedWorld(
            self.path / "full",
            self.makers,
            self.models,
            saved=None,
            newest=list(self.newest),
            jobs=self.jobs,
            runs=self.runs,
        )
        full.ingest(now, **{**config, "skip_unchanged_runs": False})
        return full.stored()


def reads(result: Result, name: str) -> bool:
    return name in result.vertex.read


def writes(result: Result, name: str) -> bool:
    return any(name in record["entityUrn"] for record in result.records)


def again_notes(result: Result) -> List[str]:
    return [
        context
        for info in result.pipeline.source.get_report().infos
        if info.title == LAST_WINDOW_READ_AGAIN_TITLE
        for context in info.context
    ]


def given_up(result: Result) -> List[str]:
    return result.warning_contexts(RECORDS_GIVEN_UP_TITLE)


# Each lies in the window of day 23 only.
RUN = pipeline_run("run-1", dec(22, 10), created=dec(22, 9))
JOB = job(CUSTOM_JOB, "job-1", dec(22, 10))
MAKER = Maker("run-m", dec(22, 8), dec(22, 10), dec(22, 11))
MAKER_STEP = f"urn:li:dataProcessInstance:{PROJECT}.pipeline_task_run.run-m_outer"
MADE = Models({"1": dec(22, 9)})
DAY = {day: dec(day, 6) for day in range(22, 32)}


def world_of(path: Path, **options: Any) -> ReportedWorld:
    return ReportedWorld(path, [], **{"runs": [RUN], "jobs": [JOB], **options})


# --- The rule -------------------------------------------------------------------------


def test_refused_day_is_tried_for_14_days_and_named_when_given_up() -> None:
    # One ingestion every four days, so four of them pass the limit of 14 days.
    day = 4 * 24 * 3_600_000
    limit = 14 * 24 * 3_600_000
    ingestions = list(itertools.product(LastRecords, [False, True]))
    for days in itertools.product(ingestions, repeat=5):
        saved: Optional[SavedWindow] = None
        last = LastRecords.ARRIVED
        pending: Set[int] = set()
        for today, (outcome, reads_all) in enumerate(
            (*days, (LastRecords.ARRIVED, False)), start=10
        ):
            own = (today - 1) * day
            window = SavedWindow(start_millis=own, own_start_millis=own)
            if saved is not None and last is not LastRecords.ARRIVED:
                again = start_again(
                    own_start_millis=own,
                    first_start_millis=own,
                    saved=saved,
                    last=last,
                    now_millis=today * day,
                )
                window = again.window
                if again.given_up:
                    start, end = again.given_up
                    named = pending & set(range(start // day, end // day))
                    assert all((today - lost) * day >= limit for lost in named), days
                    pending -= named
            read = set(range(window.start_millis // day, today))
            assert pending <= read, days
            if outcome is LastRecords.REFUSED:
                pending |= set(range(today)) if reads_all else read
            elif outcome is LastRecords.ARRIVED:
                pending = set()
            saved = window.model_copy(update={"read_all": reads_all})
            last = outcome


# --- Records that DataHub refused -----------------------------------------------------


@pytest.mark.parametrize(
    "refuses",
    [
        about("run-1"),
        about("run-1", aspect="dataProcessInstanceRunEvent"),
        about("job-1"),
        everything,
    ],
    ids=["run", "one aspect", "job", "everything"],
)
def test_refused_records_are_written_by_the_next_ingestion(
    refuses: Refuses, tmp_path: Path
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    result = world.ingest(DAY[23], refuses=refuses)
    assert reads(result, "run-1") and writes(result, "job-1")
    result = world.ingest(DAY[24])
    assert again_notes(result) == ["run-of-12-23, records refused"]
    assert world.stored() == world.full_read(DAY[24])
    # They arrived, so the next ingestion does not go back.
    result = world.ingest(DAY[25])
    assert not reads(result, "run-1") and not writes(result, "job-1")
    assert not again_notes(result) and not result.warning_titles


@pytest.mark.parametrize("name", [version_urn(), "run-m_outer"], ids=["page", "step"])
def test_refused_model_version_gets_its_step_link_back(
    name: str, tmp_path: Path
) -> None:
    world = ReportedWorld(tmp_path, [MAKER], MADE)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=about(name))
    assert world.links() != ([MAKER_STEP], [MAKER_STEP])
    world.ingest(DAY[24])
    assert world.links() == ([MAKER_STEP], [MAKER_STEP])
    assert world.stored() == world.full_read(DAY[24])


@pytest.mark.parametrize("no_result_next", [False, True])
def test_refused_first_ingestion_is_followed_by_a_first_one(
    no_result_next: bool, tmp_path: Path
) -> None:
    # Older than the lookback: only a first ingestion reads its newest run.
    quiet = pipeline_run("quiet", dec(1), pipeline="pipe-quiet")
    world = world_of(tmp_path, runs=[quiet, RUN], saved=None)
    world.ingest(DAY[23], refuses=everything)
    if no_result_next:
        world.ingest(DAY[24], refuses=everything, stores_result=False)
    first = world.ingest(DAY[25])
    assert first.vertex.filters == [""]
    assert world.stored() == world.full_read(DAY[25])
    assert world.ingest(DAY[26]).vertex.filters != [""]


def test_first_ingestion_repeated_after_a_held_one_is_still_a_first_one(
    tmp_path: Path, retries_run_out: None
) -> None:
    quiet = pipeline_run("quiet", dec(1), pipeline="pipe-quiet")
    world = world_of(tmp_path, runs=[quiet, RUN], saved=None)
    world.get_errors = {"run-1": ServiceUnavailable("x")}
    world.ingest(DAY[23], stores_result=False)
    world.get_errors = {}
    world.ingest(DAY[24], refuses=everything)
    assert world.ingest(DAY[25]).vertex.filters == [""]
    assert world.stored() == world.full_read(DAY[25])


def test_longer_lookback_counts_when_a_refused_first_ingestion_is_repeated(
    tmp_path: Path,
) -> None:
    runs = [
        pipeline_run("older", dec(3), pipeline="pipe-quiet"),
        pipeline_run("quiet", dec(5), pipeline="pipe-quiet"),
    ]
    jobs = [job(CUSTOM_JOB, "old-job", dec(3))]
    world = world_of(tmp_path, runs=runs, jobs=jobs, saved=None)
    first = world.ingest(DAY[23], refuses=everything)
    assert not reads(first, "older") and not writes(first, "old-job")
    again = world.ingest(DAY[24], initial_lookback_days=30)
    assert reads(again, "older") and writes(again, "old-job")


def test_refused_window_longer_than_the_limit_is_read_again_in_full(
    tmp_path: Path,
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    pause = DAY[22] + timedelta(days=20)
    world.ingest(pause, refuses=everything)
    result = world.ingest(pause + timedelta(days=1))
    assert reads(result, "run-1") and writes(result, "job-1")
    assert not given_up(result)


def test_window_is_read_again_after_a_pause_when_the_last_result_is_missing(
    tmp_path: Path,
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything)
    world.ingest(DAY[24], refuses=everything, stores_result=False)
    result = world.ingest(DAY[24] + timedelta(days=20))
    assert reads(result, "run-1") and writes(result, "job-1")
    assert not given_up(result)


def test_refused_first_ingestion_is_named_when_a_pause_ends_the_tries(
    tmp_path: Path,
) -> None:
    quiet = pipeline_run("quiet", dec(1), pipeline="pipe-quiet")
    world = world_of(tmp_path, runs=[quiet, RUN], saved=None)
    world.ingest(DAY[23], refuses=everything)
    result = world.ingest(DAY[23] + timedelta(days=15))
    assert not writes(result, "quiet")
    assert given_up(result) == [
        f"{PROJECT}/{REGION}, pipeline runs up to 2026-12-09 06:00, "
        "custom training jobs up to 2026-12-09 06:00 (UTC)"
    ]


def test_refused_every_day_stops_after_14_days_and_warns(tmp_path: Path) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    for days in range(15):
        result = world.ingest(
            DAY[23] + timedelta(days=days), refuses=about("run-1", "job-1")
        )
        assert reads(result, "run-1") and writes(result, "job-1")
        assert not given_up(result)
    result = world.ingest(DAY[23] + timedelta(days=15), refuses=about("newest-7"))
    assert not reads(result, "run-1") and not writes(result, "job-1")
    assert given_up(result) == [
        f"{PROJECT}/{REGION}, pipeline runs from 2026-12-22 05:45 to 2026-12-23 05:45, "
        "custom training jobs from 2026-12-22 05:50 to 2026-12-23 05:50 (UTC)"
    ]
    # It still tries for the days after that.
    result = world.ingest(DAY[23] + timedelta(days=16))
    assert reads(result, "newest-23") is False and reads(result, "newest-25")


@pytest.mark.parametrize("nothing_new", [False, True])
@pytest.mark.parametrize("first", [False, True])
@pytest.mark.parametrize(
    "days, reported, tries",
    [
        pytest.param(range(18), range(18), 15, id="refused every day"),
        pytest.param(range(18), [0], 15, id="refused once, then no result"),
        pytest.param(range(18), [0, 5, 10, 15], 16, id="refused now and then"),
        pytest.param([0, 1, 21, 22], [0], 3, id="refused once, then a pause"),
    ],
)
def test_refused_records_are_given_up_after_14_days(
    days: Sequence[int],
    reported: Sequence[int],
    tries: int,
    first: bool,
    nothing_new: bool,
    tmp_path: Path,
) -> None:
    # A job that runs for long holds the saved time of the jobs, and without a new run
    # that of the runs stays as well.
    long_job = job(CUSTOM_JOB, "long-job", dec(22, 12), state="RUNNING")
    jobs = [JOB, long_job] if nothing_new else [JOB]
    world = world_of(tmp_path, jobs=jobs, **({"saved": None} if first else {}))
    if not first:
        world.ingest(DAY[22])
    last = daily_producers.newest_run(DAY[23])
    results = []
    with (
        patch.object(daily_producers, "newest_run", return_value=last)
        if nothing_new
        else nullcontext()
    ):
        for day in days:
            now = DAY[23] + timedelta(days=day)
            stores = day in reported
            results.append(world.ingest(now, refuses=everything, stores_result=stores))
    expected = [True] * tries + [False] * (len(days) - tries)
    assert [reads(result, "run-1") for result in results] == expected
    assert [writes(result, "job-1") for result in results] == expected
    warned = " ".join(line for result in results for line in given_up(result))
    assert "pipeline runs" in warned and "custom training jobs" in warned


def test_first_ingestion_refused_every_day_stops_after_14_days_and_warns(
    tmp_path: Path,
) -> None:
    oldest = pipeline_run("oldest", dec(9, 12), pipeline="pipe-old")
    newer = pipeline_run("newer", dec(23, 12), pipeline="pipe-old")
    world = world_of(tmp_path, runs=[oldest, newer], saved=None)
    for days in range(15):
        result = world.ingest(DAY[23] + timedelta(days=days), refuses=everything)
        assert reads(result, "oldest") and not given_up(result)
    result = world.ingest(DAY[23] + timedelta(days=15))
    assert not reads(result, "oldest") and reads(result, "newer")
    # A first ingestion lists every run, so it must not go on for good.
    assert result.vertex.filters == ['update_time>="2026-12-23T05:45:00Z"']
    assert given_up(result) == [
        f"{PROJECT}/{REGION}, pipeline runs up to 2026-12-23 05:45, "
        "custom training jobs up to 2026-12-23 05:50 (UTC)"
    ]


def test_refused_first_jobs_are_named_like_those_of_a_first_ingestion(
    tmp_path: Path,
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22], include_training_jobs=False)
    world.ingest(DAY[23], refuses=about("job-1"))
    result = world.ingest(DAY[23] + timedelta(days=15))
    assert "custom training jobs up to" in given_up(result)[0]


def test_refused_full_read_is_tried_again_for_14_days_and_the_rest_is_named(
    tmp_path: Path,
) -> None:
    old, recent = pipeline_run("old", dec(2)), pipeline_run("recent", dec(10))
    world = world_of(tmp_path, runs=[old, recent, RUN])
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything, **SWITCH_OFF)
    result = world.ingest(DAY[24])
    assert not reads(result, "old") and reads(result, "recent")
    assert given_up(result) == [
        f"{PROJECT}/{REGION}, pipeline runs up to 2026-12-09 05:45, "
        "custom training jobs up to 2026-12-09 05:50 (UTC)"
    ]
    result = world.ingest(DAY[25])
    assert not reads(result, "recent") and not given_up(result)


def test_first_window_held_for_long_goes_back_to_its_start_without_giving_up(
    tmp_path: Path,
) -> None:
    held = millis(dec(1))
    pair = VertexAIPairState(
        first_window_start_millis=held,
        pipeline_window=SavedWindow(
            start_millis=held,
            own_start_millis=millis(dec(5)),
            refused_millis=millis(dec(30)),
            first=True,
        ),
    )
    world = world_of(tmp_path, saved=None)
    save_states(tmp_path, pairs={pair_key(PROJECT, REGION): pair})
    world.graph.entity_graph[f"{EXECUTION_REQUEST}prior"] = {
        RESULT: ExecutionRequestResultClass(
            status="FAILURE",
            structuredReport=StructuredExecutionReportClass(
                type="CLI_INGEST",
                serializedValue=json.dumps({"sink": {"report": {"failures": ["x"]}}}),
                contentType="application/json",
            ),
        )
    }
    result = world.ingest(DAY[31])
    window = result.pair().pipeline_window
    assert window is not None and window.start_millis == held
    assert not given_up(result)


# --- A result that cannot be read -----------------------------------------------------


def break_result(world: ReportedWorld, broken: str) -> None:
    if broken == "lost read":
        world.graph.result_error = requests.ConnectionError("lost")
    aspects = world.graph.entity_graph[f"{EXECUTION_REQUEST}run-of-12-23"]
    if broken == "no aspect":
        del aspects[RESULT]
        return
    stored = aspects[RESULT].structuredReport
    if broken == "no report":
        aspects[RESULT].structuredReport = None
    elif broken == "no sink part":
        stored.serializedValue = "{}"


@pytest.mark.parametrize(
    "broken",
    ["no aspect", "lost read", "no report", "no sink part"],
)
def test_unreadable_result_reads_the_last_window_once(
    broken: str, tmp_path: Path
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=about("run-1", "job-1"))
    break_result(world, broken)
    result = world.ingest(DAY[24])
    assert again_notes(result) == ["run-of-12-23, no result"]
    assert world.stored() == world.full_read(DAY[24])
    # Still no result: back to the start of day 24 only.
    world.ingest(DAY[25], stores_result=False)
    result = world.ingest(DAY[26])
    assert not reads(result, "run-1") and not given_up(result)


def test_first_ingestion_without_a_result_is_not_repeated_as_a_first_one(
    tmp_path: Path,
) -> None:
    world = world_of(tmp_path, saved=None)
    world.ingest(DAY[23], refuses=everything, stores_result=False)
    result = world.ingest(DAY[24])
    # From where the first one started, but without a list of every run.
    assert result.vertex.filters == ['update_time>="2026-12-09T06:00:00Z"']
    assert reads(result, "run-1") and writes(result, "job-1")


def assert_reads_two_windows(result: Result, now: datetime) -> None:
    start = now - timedelta(days=2)
    assert isinstance(result.vertex, Vertex)
    assert result.vertex.filters == [f'update_time>="{start:%Y-%m-%d}T05:45:00Z"']
    assert result.vertex.job_filters == [f'create_time>="{start:%Y-%m-%d}T05:50:00Z"']


def test_no_result_on_every_ingestion_does_not_grow_the_reads(tmp_path: Path) -> None:
    world = world_of(tmp_path)
    for day in range(22, 32):
        result = world.ingest(DAY[day], stores_result=False)
        if day > 23:
            assert_reads_two_windows(result, DAY[day])
        assert not given_up(result)


def test_refused_day_without_a_later_result_is_given_up_once(tmp_path: Path) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything)
    warned = []
    for days in range(1, 19):
        now = DAY[23] + timedelta(days=days)
        result = world.ingest(now, stores_result=False)
        warned += [days for _ in given_up(result)]
    assert warned == [15]
    assert_reads_two_windows(result, now)


# --- When nothing changes -------------------------------------------------------------


def test_nothing_refused_reads_no_more_than_today(tmp_path: Path) -> None:
    world = world_of(tmp_path)
    for day in (22, 23, 24):
        result = world.ingest(DAY[day])
    assert result.vertex.filters == ['update_time>="2026-12-23T05:45:00Z"']
    assert result.vertex.read == ["newest-24", "newest-23"]
    assert world.graph.results_asked == [
        f"{EXECUTION_REQUEST}run-of-12-{day}" for day in (22, 23)
    ]


def test_state_without_window_starts_changes_nothing(tmp_path: Path) -> None:
    # As after records that arrived and an ingestion that lost the region.
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    saved = world.ingest(DAY[23], refuses=everything).pair()
    pair = saved.model_copy(
        update={"pipeline_window": None, "job_window": None, "settled_rechecks": None}
    )
    save_states(tmp_path, pairs={pair_key(PROJECT, REGION): pair})
    world.graph.results_asked.clear()
    result = world.ingest(DAY[24])
    assert world.graph.results_asked == [] and not again_notes(result)
    assert not reads(result, "run-1") and not writes(result, "job-1")


def test_switch_off_says_nothing_about_refused_records(tmp_path: Path) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    for days in range(17):
        result = world.ingest(
            DAY[23] + timedelta(days=days), refuses=everything, **SWITCH_OFF
        )
        assert not again_notes(result) and not given_up(result)
    # However many days were refused, 14 days before the last one is the furthest.
    now = DAY[23] + timedelta(days=17)
    result = world.ingest(now)
    start = now - timedelta(days=15)
    assert result.vertex.filters == [f'update_time>="{start:%Y-%m-%d}T05:45:00Z"']
    assert len(given_up(result)) == 1


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
@pytest.mark.parametrize("next_switch", [{}, SWITCH_OFF], ids=["on", "off"])
def test_refused_window_stays_owed_when_the_ingestion_after_it_has_no_result(
    switch: Dict[str, Any], next_switch: Dict[str, Any], tmp_path: Path
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything, **switch)
    world.ingest(DAY[24], refuses=everything, stores_result=False, **next_switch)
    later = world.ingest(DAY[25], refuses=everything, stores_result=False)
    assert not given_up(later) and not given_up(world.ingest(DAY[26]))
    assert world.stored() == world.full_read(DAY[26])


@pytest.mark.parametrize(
    "switch, next_switch, warnings",
    # After a full read, a run that is not the newest of its pipeline can be missing.
    [({}, SWITCH_OFF, 0), (SWITCH_OFF, {}, 1), (SWITCH_OFF, SWITCH_OFF, 0)],
)
def test_refused_first_ingestion_stays_a_first_one_when_the_next_has_no_result(
    switch: Dict[str, Any],
    next_switch: Dict[str, Any],
    warnings: int,
    tmp_path: Path,
) -> None:
    quiet = pipeline_run("quiet", dec(1), pipeline="pipe-quiet")
    world = world_of(tmp_path, saved=None, runs=[RUN, quiet])
    world.ingest(DAY[23], refuses=everything, **switch)
    second = world.ingest(
        DAY[24], refuses=everything, stores_result=False, **next_switch
    )
    assert len(given_up(second)) == warnings
    assert world.ingest(DAY[25]).vertex.filters == [""]
    assert world.stored() == world.full_read(DAY[25])


def ingest_unconnected(world: ReportedWorld, vertex: Vertex, **config: Any) -> Result:
    return ingest(
        world.path,
        vertex,
        listing=world.models,
        lists_jobs=True,
        connected=False,
        include_models=True,
        include_training_jobs=True,
        **config,
    )


@pytest.mark.parametrize("noted", [False, True])
def test_refusal_stays_owed_when_a_project_is_lost_without_a_connection(
    noted: bool, tmp_path: Path
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything)
    if noted:
        world.ingest(DAY[24], refuses=everything)
    found: Dict[str, Any] = {"discover_regions": True, "regions": []}
    no_regions = PermissionDenied("x")
    with patch.object(VertexAISource, "_list_locations", side_effect=no_regions):
        lost = ingest_unconnected(world, world.vertex(DAY[25]), **found)
    # Its own records arrive, but the refused run is not among them.
    world.report_as_datahub_does(lost)
    result = world.ingest(DAY[26])
    assert writes(result, "run-1") and not again_notes(result)


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
def test_without_a_connection_no_window_is_read_again(
    switch: Dict[str, Any], tmp_path: Path
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    for day in range(23, 27):
        ingest_unconnected(world, world.vertex(DAY[day]), **switch)
    assert_reads_two_windows(world.ingest(DAY[27]), DAY[27])


@pytest.mark.parametrize(
    "run_id", ["vertexai-2026_12_23", f"{EXECUTION_REQUEST}0a1b", "a,b (c)"]
)
def test_result_is_asked_for_by_plain_and_urn_run_id(
    run_id: str, tmp_path: Path
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything, run_id=run_id)
    result = world.ingest(DAY[24])
    assert again_notes(result) == [f"{run_id}, records refused"]


# --- The ingestion that reads a window again loses something itself -------------------


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
@pytest.mark.parametrize(
    "lost, first", [("runs", True), ("jobs", False), ("kinds off", True)]
)
def test_window_not_read_again_stays_owed(
    lost: str, first: bool, switch: Dict[str, Any], tmp_path: Path
) -> None:
    world = world_of(tmp_path, **({"saved": None} if first else {}))
    if not first:
        world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything)
    vertex = world.vertex(DAY[24])
    options = dict(switch)
    if lost == "runs":
        vertex.list_errors = {REGION: PermissionDenied("x")}
    elif lost == "jobs":
        vertex.job_list_error = PermissionDenied("x")
    else:
        options.update(include_pipelines=False, include_training_jobs=False)
    # The records of this ingestion arrive, so its result says nothing about day 23.
    again = world.ingest(
        DAY[24], vertex=vertex, loses_a_list=lost != "kinds off", **options
    )
    assert bool(again_notes(again)) is (lost != "kinds off" and not switch)
    result = world.ingest(DAY[25])
    assert reads(result, "run-1") is (lost != "jobs")
    assert writes(result, "job-1") is (lost != "runs")
    assert world.stored() == world.full_read(DAY[25])


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
def test_window_refused_before_the_kinds_go_off_for_long_is_not_given_up(
    switch: Dict[str, Any], tmp_path: Path
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything)
    for days in range(1, 17):
        world.ingest(
            DAY[23] + timedelta(days=days),
            refuses=everything,
            include_pipelines=False,
            include_training_jobs=False,
            **switch,
        )
    result = world.ingest(DAY[23] + timedelta(days=17))
    assert reads(result, "run-1") and writes(result, "job-1")
    assert not given_up(result)


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
def test_run_held_on_the_day_its_window_is_read_again_is_read_once_more(
    switch: Dict[str, Any], tmp_path: Path, retries_run_out: None
) -> None:
    world = world_of(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=about("run-1"))
    world.get_errors = {"run-1": ServiceUnavailable("x")}
    world.ingest(DAY[24], **switch)
    world.get_errors = {}
    assert reads(world.ingest(DAY[25]), "run-1")
    assert world.stored() == world.full_read(DAY[25])


# --- The re-check list ----------------------------------------------------------------


@pytest.mark.parametrize("stores_result", [True, False])
def test_version_settled_on_a_refused_day_is_checked_once_more(
    stores_result: bool, tmp_path: Path
) -> None:
    world = ReportedWorld(tmp_path, [S, T], Models())
    world.ingest(DAY[22])
    world.ingest(DAY[23])
    # S and T fit alike, so the version shows no step any more; DataHub refuses that.
    settled = world.ingest(
        DAY[24], refuses=about(version_urn()), stores_result=stores_result
    )
    assert report(settled).model_producer_may_be_wrong == 0
    assert world.shown() != []
    result = world.ingest(DAY[25], refuses=about("newest-25"))
    assert reads(result, "run-s") and reads(result, "run-t")
    assert world.links() == ([], [])
    # Once: a DataHub that refuses something every day must not make the list grow.
    assert not reads(world.ingest(DAY[26]), "run-s")


def test_entry_open_for_days_is_checked_once_more_when_settled(
    tmp_path: Path, retries_run_out: None
) -> None:
    world = ReportedWorld(tmp_path, [S, T], Models())
    world.ingest(DAY[22])
    world.ingest(DAY[23])
    world.get_errors = {"run-s": ServiceUnavailable("x")}
    world.ingest(DAY[24])
    world.get_errors = {}
    world.ingest(DAY[25], refuses=about(version_urn()))
    world.ingest(DAY[26])
    assert world.links() == ([], [])


def test_open_entry_survives_a_refused_day_that_settles_another(
    tmp_path: Path, retries_run_out: None
) -> None:
    s2, t2 = (
        replace(maker, run_id=f"{maker.run_id}2", version_id="2") for maker in (S, T)
    )
    versions = Models({"1": CREATED, "2": CREATED})
    world = ReportedWorld(tmp_path, [S, T, s2, t2], versions)
    world.ingest(DAY[22])
    world.ingest(DAY[23])
    # Version 1 is settled, and DataHub refuses that. Version 2 stays open.
    world.get_errors = {"run-s2": ServiceUnavailable("x")}
    world.ingest(DAY[24], refuses=about(version_urn()))
    world.get_errors = {}
    world.ingest(DAY[25])
    world.ingest(DAY[26])
    assert (world.shown("1"), world.shown("2")) == ([], [])


def test_version_settled_without_a_refusal_is_not_checked_again(tmp_path: Path) -> None:
    world = ReportedWorld(tmp_path, [S, T], Models())
    world.ingest(DAY[22])
    world.ingest(DAY[23])
    world.ingest(DAY[24])
    assert not reads(world.ingest(DAY[25]), "run-s")


def test_full_read_that_datahub_refused_leaves_the_count_as_it_was(
    tmp_path: Path,
) -> None:
    world = ReportedWorld(tmp_path, [S, T], Models())
    world.ingest(DAY[22])
    world.deleted = {"run-s"}
    world.ingest(DAY[23])
    # Nothing but a full read can tell now, and what that one found did not arrive.
    counted = world.ingest(DAY[24])
    assert report(counted).model_producer_may_be_wrong == 1
    # So late that the runs are no longer in what is read again.
    later = DAY[24] + timedelta(days=20)
    full = world.ingest(later, refuses=everything, **SWITCH_OFF)
    assert report(full).model_producer_may_be_wrong == 0
    result = world.ingest(later + timedelta(days=1))
    assert report(result).model_producer_may_be_wrong == 1

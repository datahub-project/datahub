from collections import Counter
from datetime import timedelta
from pathlib import Path
from typing import Any, Dict, List, Set, Type
from unittest.mock import patch

import pytest
from google.api_core.exceptions import (
    GoogleAPICallError,
    PermissionDenied,
    ServiceUnavailable,
    TooManyRequests,
)
from google.cloud.aiplatform_v1.types import PipelineJob as PipelineJobProto
from google.rpc.error_details_pb2 import ErrorInfo

from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_constants import (
    BACKING_JOBS_SKIPPED_TITLE,
    QUOTA_WAITS_REPEATED,
    QUOTA_WAITS_TITLE,
    RUN_NOT_READ_AGAIN_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_training_extractor import (
    VertexAITrainingExtractor,
)
from tests.unit.vertexai.test_vertexai_changed_settings import (
    OTHER_LIMIT,
    changed,
    new_install,
)
from tests.unit.vertexai.test_vertexai_deleted_pipelines import (
    OTHER_PROJECT,
    region_of,
)
from tests.unit.vertexai.test_vertexai_job_window import (
    BILLING_ID,
    CUSTOM_JOB,
    job,
    run_of_job,
)
from tests.unit.vertexai.test_vertexai_window import (
    OTHER_REGION,
    PROJECT,
    REGION,
    SWITCH_OFF,
    Result,
    older_runs_notes,
    pipeline_run,
    run_name,
)
from tests.unit.vertexai.test_vertexai_window_again import (
    DAY,
    ReportedWorld,
    Vertex,
    about,
    dec,
    everything,
    given_up,
    reads,
    writes,
)

# Runs out of retries, without the sleeps between them.
pytestmark = pytest.mark.usefixtures("retries_run_out")

TEMPORARY = ServiceUnavailable
LASTING = PermissionDenied
API_OFF = PermissionDenied(
    "x",
    error_info=ErrorInfo(
        reason="SERVICE_DISABLED", metadata={"service": "aiplatform.googleapis.com"}
    ),
)
# Neither recent nor the newest of its pipeline, so only a full read finds them.
OLD = ("run-old", "run-older", "job-old", "job-older")


def install(path: Path) -> ReportedWorld:
    world = new_install(path)
    world.runs = [
        *world.runs,
        pipeline_run("run-old", dec(2), pipeline="pipe-quiet"),
        pipeline_run("run-older", dec(1), pipeline="pipe-quiet"),
        run_of_job("run-linked", changed=dec(2)),
    ]
    world.jobs = [
        *world.jobs,
        job(CUSTOM_JOB, "job-old", dec(2)),
        job(CUSTOM_JOB, "job-older", dec(1)),
        job(CUSTOM_JOB, "backing", dec(2), billing_id=BILLING_ID),
    ]
    return world


def failing(
    world: ReportedWorld, day: int, what: str, error: Type[GoogleAPICallError]
) -> Dict[str, Any]:
    """The options of an ingestion in which one read fails."""
    vertex = world.vertex(DAY[day])
    options: Dict[str, Any] = {"vertex": vertex}
    if what == "run list":
        vertex.list_errors = {REGION: error("x")}
        options["loses_a_list"] = error is LASTING
    elif what == "job list":
        vertex.job_list_error = error("x")
        options["loses_a_list"] = error is LASTING
    elif what == "run":
        vertex.get_errors = {run_name("run-old"): error("x")}
    else:
        options["patches"] = [job_fails(error)]
    return options


def job_fails(error: Type[GoogleAPICallError]) -> Any:
    read = VertexAITrainingExtractor._get_job_duration_millis

    def duration(self: VertexAITrainingExtractor, listed: Any) -> Any:
        if listed.display_name == "job-old":
            raise error("x")
        return read(self, listed)

    return patch.object(VertexAITrainingExtractor, "_get_job_duration_millis", duration)


def missing(world: ReportedWorld, day: int) -> Set[str]:
    """The entities that a full read would store otherwise."""
    stored = world.stored()
    full = world.full_read(DAY[day])
    return {
        urn for (urn, name), aspect in full.items() if stored.get((urn, name)) != aspect
    }


def old_ones(result: Result) -> List[str]:
    return [name for name in OLD if writes(result, name)]


@pytest.mark.parametrize(
    "what, error",
    [
        ("run list", TEMPORARY),
        ("run list", LASTING),
        ("run", TEMPORARY),
        ("job list", TEMPORARY),
        ("job", TEMPORARY),
    ],
)
@pytest.mark.parametrize("stores_result", [True, False])
def test_next_ingestion_reads_what_an_unfinished_full_read_left(
    stores_result: bool, what: str, error: Type[GoogleAPICallError], tmp_path: Path
) -> None:
    world = install(tmp_path)
    world.ingest(
        DAY[22],
        skip_unset=True,
        stores_result=stores_result,
        **failing(world, 22, what, error),
    )
    world.ingest(DAY[25])
    assert missing(world, 25) == set()
    assert old_ones(world.ingest(DAY[26])) == []


@pytest.mark.parametrize(
    "what, left", [("run", {"run-old", "run-older"}), ("job", {"job-old"})]
)
def test_unread_ones_come_when_datahub_refused_records_of_the_same_ingestion(
    what: str, left: Set[str], tmp_path: Path
) -> None:
    world = install(tmp_path)
    lost = failing(world, 22, what, TEMPORARY)
    world.ingest(DAY[22], skip_unset=True, refuses=about("newest-22"), **lost)
    assert left <= set(old_ones(world.ingest(DAY[25])))


@pytest.mark.parametrize("second", [{}, SWITCH_OFF], ids=["on", "off"])
def test_every_pipeline_comes_when_datahub_refuses_the_rest_of_the_full_read_twice(
    second: Dict[str, Any], tmp_path: Path
) -> None:
    world = install(tmp_path)
    lost = failing(world, 22, "run list", TEMPORARY)
    world.ingest(DAY[22], skip_unset=True, **lost)
    results = [
        world.ingest(DAY[23], refuses=everything, **second),
        world.ingest(DAY[24], refuses=everything),
        world.ingest(DAY[25]),
        world.ingest(DAY[26]),
    ]
    assert not [urn for urn in missing(world, 26) if "quiet" in urn]
    # Other runs from before the lookback stay away.
    assert any(given_up(result) for result in results)
    assert old_ones(results[-1]) == []


@pytest.mark.parametrize("lost", ["run list", "run", "job list", "job"])
def test_later_full_read_that_is_not_finished_is_repeated(
    lost: str, tmp_path: Path
) -> None:
    world = install(tmp_path)
    # Reads the lookback only.
    world.ingest(DAY[22])
    world.ingest(DAY[23], **SWITCH_OFF, **failing(world, 23, lost, TEMPORARY))
    world.ingest(DAY[25])
    assert missing(world, 25) == set()
    assert old_ones(world.ingest(DAY[26])) == []


@pytest.mark.parametrize(
    "before, full_read",
    [
        ({}, {"refuses": everything}),
        ({"include_models": False}, {}),
        ({"include_pipelines": False}, {}),
    ],
    ids=["records refused", "setting changed", "pipelines turned on"],
)
def test_jobs_come_with_the_runs_when_a_later_full_read_loses_the_run_list(
    before: Dict[str, Any], full_read: Dict[str, Any], tmp_path: Path
) -> None:
    world = install(tmp_path)
    world.ingest(DAY[22], **before)
    lost = failing(world, 23, "run list", TEMPORARY)
    world.ingest(DAY[23], **SWITCH_OFF, **lost, **full_read)
    world.ingest(DAY[25])
    assert missing(world, 25) == set()


@pytest.mark.parametrize(
    "lost, off",
    [("run list", "include_training_jobs"), ("job list", "include_pipelines")],
)
def test_older_refusal_does_not_repeat_the_full_read_that_follows_it(
    lost: str, off: str, tmp_path: Path
) -> None:
    world = install(tmp_path)
    one_kind: Dict[str, Any] = {off: False}
    world.ingest(DAY[22], refuses=everything, **SWITCH_OFF, **one_kind)
    options = {**failing(world, 23, lost, TEMPORARY), **SWITCH_OFF, **one_kind}
    options["loses_a_list"] = True
    world.ingest(DAY[23], stores_result=False, **options)
    # Without a result, the last window is read once more.
    days = [
        world.ingest(DAY[day], stores_result=False, **one_kind) for day in (24, 25, 26)
    ]
    assert [bool(old_ones(day)) for day in days] == [True, True, False]
    if lost == "run list":
        assert days[1].vertex.filters == [""]


def test_only_the_project_that_lost_a_read_starts_from_the_beginning(
    tmp_path: Path,
) -> None:
    world = install(tmp_path)
    world.runs = [
        *world.runs,
        pipeline_run("there-new", dec(4), project=OTHER_PROJECT),
        pipeline_run("there-old", dec(2), project=OTHER_PROJECT),
    ]
    projects: Dict[str, Any] = {"project_ids": [PROJECT, OTHER_PROJECT]}
    lost = failing(world, 22, "run list", TEMPORARY)
    lost["vertex"].list_errors = {region_of(OTHER_PROJECT): TEMPORARY("x")}
    world.ingest(DAY[22], skip_unset=True, **lost, **projects)
    result = world.ingest(DAY[23], **projects)
    assert reads(result, "there-old") and old_ones(result) == []


@pytest.mark.parametrize(
    "error, listed",
    [(TEMPORARY("x"), [REGION]), (API_OFF, [])],
    ids=["temporary, one listed", "off, none listed"],
)
def test_known_regions_are_read_in_full_after_a_lost_list_of_regions(
    error: GoogleAPICallError, listed: List[str], tmp_path: Path
) -> None:
    world = install(tmp_path)
    world.runs = [
        *world.runs,
        pipeline_run("there-new", dec(3), region=OTHER_REGION),
        pipeline_run("there-old", dec(2), region=OTHER_REGION),
    ]
    options: Dict[str, Any] = {"discover_regions": True, "regions": listed}

    def ingest(day: int, **more: Any) -> Result:
        return world.ingest(DAY[day], **options, **more)

    found = patch.object(
        VertexAISource, "_list_locations", return_value=[REGION, OTHER_REGION]
    )
    with found:
        assert not reads(ingest(22), "there-old")
    with patch.object(VertexAISource, "_list_locations", side_effect=error):
        ingest(23, loses_a_list=not listed or error is API_OFF, **SWITCH_OFF)
    with found:
        assert reads(ingest(24), "there-old")
        assert not reads(ingest(25), "there-old")


def test_empty_region_is_listed_without_a_date_once(tmp_path: Path) -> None:
    world = new_install(tmp_path)
    lost = Vertex([], runs=[], now=DAY[22])
    lost.list_errors = {REGION: TEMPORARY("x")}
    lost.job_list_error = TEMPORARY("x")
    world.ingest(DAY[22], skip_unset=True, vertex=lost, loses_a_list=True)
    vertex = Vertex([], runs=[], now=DAY[23])
    world.ingest(DAY[23], vertex=vertex)
    assert vertex.filters == [""] and vertex.job_filters == [""]
    vertex = Vertex([], runs=[], now=DAY[24])
    world.ingest(DAY[24], vertex=vertex)
    assert vertex.filters[0].startswith('update_time>="2026-12-23T05:')
    assert vertex.job_filters[0].startswith('create_time>="2026-12-23T05:')


# --- An error that repeats ------------------------------------------------------------


def test_run_that_is_refused_for_good_is_named_and_not_read_every_day(
    tmp_path: Path,
) -> None:
    world = install(tmp_path)
    world.ingest(DAY[22], skip_unset=True, **failing(world, 22, "run list", TEMPORARY))
    first = world.ingest(DAY[23], **failing(world, 23, "run", LASTING))
    assert len(first.warning_contexts(RUN_NOT_READ_AGAIN_TITLE)) == 1
    second = world.ingest(DAY[24], **failing(world, 24, "run", LASTING))
    assert old_ones(first) != [] and old_ones(second) == []
    assert not reads(second, "run-old")


@pytest.mark.parametrize(
    "what, never_come",
    [
        ("run list", set()),
        # Known limit: the run was read without its job, and is not read again for it.
        ("job list", {f"urn:li:dataProcessInstance:{PROJECT}.job.backing"}),
    ],
)
def test_list_refused_for_days_is_read_in_full_once_it_answers(
    what: str, never_come: Set[str], tmp_path: Path
) -> None:
    world = install(tmp_path)
    world.ingest(DAY[22], skip_unset=True, **failing(world, 22, what, LASTING))
    for day in (23, 24):
        world.ingest(DAY[day], **failing(world, day, what, LASTING))
    result = world.ingest(DAY[25])
    assert missing(world, 25) == never_come
    assert (BACKING_JOBS_SKIPPED_TITLE in result.warning_titles) == bool(never_come)
    assert old_ones(world.ingest(DAY[26])) == []


# --- What must not become a full read -------------------------------------------------


@pytest.mark.parametrize(
    "what, error",
    [
        ("nothing", TEMPORARY),
        ("run list", TEMPORARY),
        ("run list", LASTING),
        ("job list", TEMPORARY),
    ],
)
def test_first_ingestion_with_the_switch_on_never_leads_to_a_full_read(
    what: str, error: Type[GoogleAPICallError], tmp_path: Path
) -> None:
    world = install(tmp_path)
    world.ingest(DAY[22], **failing(world, 22, what, error))
    assert old_ones(world.ingest(DAY[23])) == []


def test_region_added_with_the_switch_on_is_not_read_in_full(tmp_path: Path) -> None:
    world = install(tmp_path)
    world.runs = [
        *world.runs,
        pipeline_run("there-new", dec(3), region=OTHER_REGION),
        pipeline_run("there-old", dec(2), region=OTHER_REGION),
    ]
    world.ingest(DAY[22], skip_unset=True)
    vertex = world.vertex(DAY[23])
    result = world.ingest(DAY[23], vertex=vertex, regions=[REGION, OTHER_REGION])
    assert reads(result, "there-new") and not reads(result, "there-old")
    lookback = f"{DAY[23] - timedelta(days=14):%Y-%m-%dT%H:%M:%SZ}"
    assert f'create_time>="{lookback}"' in vertex.job_filters


@pytest.mark.parametrize("off", ["include_pipelines", "include_training_jobs"])
def test_kind_added_with_the_switch_on_is_not_read_in_full(
    off: str, tmp_path: Path
) -> None:
    world = install(tmp_path)
    one_kind: Dict[str, Any] = {off: False}
    world.ingest(DAY[22], skip_unset=True, **one_kind)
    assert old_ones(world.ingest(DAY[23])) == []


def test_jobs_added_after_a_lost_run_list_are_not_read_in_full_without_pipelines(
    tmp_path: Path,
) -> None:
    world = install(tmp_path)
    lost = {**failing(world, 22, "run list", TEMPORARY), "loses_a_list": True}
    world.ingest(DAY[22], skip_unset=True, include_training_jobs=False, **lost)
    assert old_ones(world.ingest(DAY[23], include_pipelines=False)) == []


# --- Other regions, and the report ----------------------------------------------------


def test_region_that_a_project_wide_error_left_unread_is_read_in_full(
    tmp_path: Path,
) -> None:
    world = install(tmp_path)
    regions = [OTHER_REGION, REGION]
    vertex = world.vertex(DAY[22])
    vertex.list_errors = {OTHER_REGION: API_OFF}
    vertex.job_list_error = API_OFF
    world.ingest(
        DAY[22], skip_unset=True, vertex=vertex, regions=regions, loses_a_list=True
    )
    assert vertex.read == []
    result = world.ingest(DAY[25], regions=regions)
    assert old_ones(result) == list(OLD)


@pytest.mark.parametrize(
    "what, off",
    [
        ("run list", "include_training_jobs"),
        ("run", "include_training_jobs"),
        ("job list", "include_pipelines"),
    ],
)
def test_older_runs_note_comes_with_the_first_ingestion_that_skips_them(
    what: str, off: str, tmp_path: Path
) -> None:
    world = install(tmp_path)
    one_kind: Dict[str, Any] = {off: False}
    lost = failing(world, 22, what, TEMPORARY)
    # With its only list lost, the project fails.
    lost["loses_a_list"] = what.endswith("list")
    world.ingest(DAY[22], skip_unset=True, **lost, **one_kind)
    days = [world.ingest(DAY[day], **one_kind) for day in (23, 24, 25)]
    assert [len(older_runs_notes(day)) for day in days] == [0, 1, 0]


@pytest.mark.parametrize(
    "lost, kinds, read",
    [
        ("run list", {}, list(OLD)),
        ("job list", {"include_pipelines": False}, ["job-old", "job-older"]),
    ],
    ids=["runs", "jobs only"],
)
def test_changed_setting_is_not_said_to_skip_what_the_same_ingestion_reads(
    lost: str, kinds: Dict[str, Any], read: List[str], tmp_path: Path
) -> None:
    world = install(tmp_path)
    options = {**failing(world, 22, lost, TEMPORARY), "loses_a_list": bool(kinds)}
    world.ingest(DAY[22], skip_unset=True, **options, **kinds)
    days = [world.ingest(DAY[day], **OTHER_LIMIT, **kinds) for day in (23, 24)]
    assert old_ones(days[0]) == read
    assert [changed(day) for day in days] == [[], []]
    assert [len(older_runs_notes(day)) for day in days] == [0, 1]


def test_changed_setting_is_named_when_one_region_skips_older_runs(
    tmp_path: Path,
) -> None:
    world = install(tmp_path)
    regions = [OTHER_REGION, REGION]
    lost = failing(world, 22, "run list", TEMPORARY)
    world.ingest(DAY[22], skip_unset=True, regions=regions, **lost)
    result = world.ingest(DAY[23], regions=regions, **OTHER_LIMIT)
    assert changed(result) == ["max_models"]


class QuotaVertex(Vertex):
    """Answers so many reads of single runs in each quota minute."""

    per_minute: int
    minutes: int
    waits: List[float]

    def get_pipeline_job(self, name: str, **options: Any) -> PipelineJobProto:
        minute = len(self.waits)
        used = self.__dict__.setdefault("used", Counter())
        if minute >= self.minutes or used[minute] >= self.per_minute:
            raise TooManyRequests("quota")
        used[minute] += 1
        return super().get_pipeline_job(name, **options)


def quota_world(path: Path) -> ReportedWorld:
    runs = [
        pipeline_run(f"old-{n}", dec(n), pipeline=f"pipe-{n}") for n in range(1, 13)
    ]
    return ReportedWorld(path, [], runs=runs, saved=None)


def with_quota(
    world: ReportedWorld, day: int, waits: List[float], *, minutes: int = 1_000
) -> Vertex:
    """A quota of three runs a minute, which comes back for so many minutes."""
    plain = world.vertex(DAY[day])
    waits.clear()
    vertex = QuotaVertex(world.jobs, runs=plain.runs.values(), now=DAY[day])
    vertex.per_minute, vertex.minutes, vertex.waits = 3, minutes, waits
    return vertex


def old_runs_written(result: Result) -> Set[str]:
    return {f"old-{n}" for n in range(1, 13) if writes(result, f"old-{n}")}


def test_full_read_that_the_quota_cut_is_finished_with_the_switch_on(
    tmp_path: Path, waits: List[float]
) -> None:
    world = quota_world(tmp_path)
    cut = world.ingest(DAY[22], vertex=with_quota(world, 22, waits), **SWITCH_OFF)
    # With the switch off a quota is waited out once.
    assert waits == [60.0]
    assert len(old_runs_written(cut)) < 12
    assert cut.saved_millis is None
    result = world.ingest(DAY[23], vertex=with_quota(world, 23, waits))
    assert len(old_runs_written(result)) == 12
    assert result.saved_millis is not None
    assert missing(world, 23) == set()
    # The report says so, in the words for a wait that is repeated.
    assert len(waits) > 1
    source = result.pipeline.source.get_report()
    assert isinstance(source, VertexAISourceReport)
    assert source.quota_retry_waits == [
        f"project={PROJECT}, region={REGION}, resource=pipeline_lookup"
    ]
    (entry,) = [info for info in source.infos if info.title == QUOTA_WAITS_TITLE]
    assert entry.message == QUOTA_WAITS_REPEATED


def test_quota_is_waited_out_once_when_the_switch_has_no_effect(
    tmp_path: Path, waits: List[float]
) -> None:
    # Without stateful ingestion every run is read, whatever the recipe says.
    world = quota_world(tmp_path)
    world.config = {"stateful_ingestion": {"enabled": False}}
    vertex = with_quota(world, 22, waits)
    world.day(DAY[22], vertex=vertex, lists_jobs=True, skip_unchanged_runs=True)
    assert waits == [60.0]


def test_quota_that_never_comes_back_stops_the_read_after_ten_minutes(
    tmp_path: Path, waits: List[float]
) -> None:
    world = quota_world(tmp_path)
    world.ingest(DAY[22], **SWITCH_OFF)
    saved = world.ingest(DAY[23]).saved_millis
    world.runs = [
        *world.runs,
        *(pipeline_run(f"new-{n}", dec(23, 8 + n)) for n in range(5)),
    ]
    result = world.ingest(DAY[24], vertex=with_quota(world, 24, waits, minutes=1))
    assert waits == [60.0] * 10
    assert result.saved_millis == saved
    # The newest runs are read first.
    assert [writes(result, f"new-{n}") for n in range(5)] == [False] * 3 + [True] * 2
    everything_again = world.ingest(DAY[25])
    assert all(writes(everything_again, f"new-{n}") for n in range(5))

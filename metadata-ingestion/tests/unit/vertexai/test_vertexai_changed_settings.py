from datetime import timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from unittest.mock import MagicMock

import pytest
from google.api_core.exceptions import PermissionDenied

from datahub.ingestion.source.vertexai.vertexai import VertexAISource
from datahub.ingestion.source.vertexai.vertexai_config import (
    SETTINGS_NOT_COMPARED,
    VertexAIConfig,
)
from datahub.ingestion.source.vertexai.vertexai_constants import (
    BACKING_JOBS_SKIPPED_TITLE,
    SETTINGS_CHANGED_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_state import (
    SavedWindow,
    VertexAICheckpointState,
    VertexAIPairState,
    VertexAIStateHandler,
    pair_key,
)
from tests.unit.vertexai.test_vertexai_checkpoint import committed_stale_urns
from tests.unit.vertexai.test_vertexai_daily_producers import (
    DAYS,
    S,
    T,
    World,
    dec,
    makers_read,
    report,
    version_urn,
)
from tests.unit.vertexai.test_vertexai_deleted_pipelines import (
    OTHER_PROJECT,
    check,
    discovered,
    region_of,
    save_two_projects,
    urns_of,
)
from tests.unit.vertexai.test_vertexai_job_window import (
    AUTOML_KINDS,
    BILLING_ID,
    CUSTOM_JOB,
    CUSTOM_TRAINING_KINDS,
    FakeJobs,
    job,
    only,
    read as read_jobs,
    run_of_job,
)
from tests.unit.vertexai.test_vertexai_window import (
    NOW,
    OTHER_REGION,
    PROJECT,
    REGION,
    SWITCH_OFF,
    FakeVertex,
    Result,
    older_runs_notes,
    pipeline_run,
    removal_off,
    save_states,
)
from tests.unit.vertexai.test_vertexai_window_again import (
    DAY,
    JOB,
    MADE,
    MAKER,
    RUN,
    ReportedWorld,
    everything,
    reads,
    writes,
)

QUIET = pipeline_run("quiet", dec(3), pipeline="pipe-quiet")
# Any compared setting that renames nothing.
OTHER_LIMIT: Dict[str, Any] = {"max_models": 77}
NO_CUSTOM_JOBS: Dict[str, Any] = {
    "training_job_type_pattern": {"deny": [f"^{CUSTOM_JOB}$"]}
}


def new_install(path: Path) -> ReportedWorld:
    return ReportedWorld(path, [MAKER], MADE, saved=None, runs=[RUN, QUIET], jobs=[JOB])


def changed(result: Result) -> List[str]:
    """The contexts of the entries that name changed settings."""
    return [
        context
        for info in result.pipeline.source.get_report().infos
        if info.title == SETTINGS_CHANGED_TITLE
        for context in info.context
    ]


def removed(world: ReportedWorld) -> Set[str]:
    return {
        urn
        for (urn, name), aspect in world.stored().items()
        if name == "status" and aspect["removed"]
    }


def shown(world: ReportedWorld) -> Dict[Tuple[str, str], Any]:
    """What DataHub stores, without the entities that were removed."""
    gone = removed(world)
    return {key: aspect for key, aspect in world.stored().items() if key[0] not in gone}


# --- Against a full read with the new settings ----------------------------------------


@pytest.mark.parametrize(
    "before, after",
    [
        pytest.param({"include_pipelines": False}, {}, id="pipelines on"),
        pytest.param(NO_CUSTOM_JOBS, {}, id="job type allowed"),
        pytest.param({"include_models": False}, {}, id="models on"),
        pytest.param({}, {"env": "DEV"}, id="env"),
        pytest.param({}, {"platform_instance": "other"}, id="platform_instance"),
    ],
)
@pytest.mark.parametrize("upgrade", [False, True])
def test_change_stores_what_a_full_read_stores(
    upgrade: bool, before: Dict[str, Any], after: Dict[str, Any], tmp_path: Path
) -> None:
    world = new_install(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], **before)
    world.ingest(DAY[24], **before)
    if upgrade:
        # An older version saves only the state of stale removal.
        stale_urns = sorted(committed_stale_urns(tmp_path))
        (tmp_path / "state.json").unlink()
        save_states(tmp_path, stale_urns=stale_urns)
    result = world.ingest(DAY[25], **after)
    assert result.vertex.filters == [""]
    # Without a saved hash the change cannot be named.
    assert len(changed(result)) == (not upgrade)
    assert len(older_runs_notes(result)) == upgrade
    assert shown(world) == world.full_read(DAY[25], **after)


def test_pipeline_deleted_after_stale_removal_goes_on_leaves(tmp_path: Path) -> None:
    world = new_install(tmp_path)
    keeps_all: Dict[str, Any] = {"stateful_ingestion": removal_off(tmp_path)}
    world.ingest(DAY[22], **keeps_all)
    world.ingest(DAY[23], **keeps_all)
    world.ingest(DAY[24])
    world.runs = [RUN]
    world.ingest(DAY[25])
    assert removed(world) == urns_of("pipe-quiet")


# --- Where it starts ------------------------------------------------------------------


@pytest.mark.parametrize("refused_before", [False, True])
def test_change_after_a_pause_reads_the_whole_pause(
    refused_before: bool, tmp_path: Path
) -> None:
    world = new_install(tmp_path)
    world.ingest(DAY[22])
    # Vertex AI can list a change some minutes late, here one from before the saved time.
    late = pipeline_run("listed-late", DAY[22] - timedelta(minutes=10))
    in_pause = pipeline_run("in-pause", DAY[22] + timedelta(days=1))
    world.runs = [*world.runs, late, in_pause]
    world.jobs = [job(CUSTOM_JOB, "job-in-pause", DAY[22] + timedelta(days=1))]
    if refused_before:
        world.ingest(DAY[22] + timedelta(days=29), refuses=everything)
    result = world.ingest(DAY[22] + timedelta(days=30), **OTHER_LIMIT)
    assert changed(result) == ["max_models"]
    assert reads(result, "listed-late") and reads(result, "in-pause")
    assert writes(result, "job-in-pause")


def test_change_keeps_following_an_old_job_that_still_runs(tmp_path: Path) -> None:
    world = new_install(tmp_path)
    world.runs = [pipeline_run("old", dec(3))]
    world.jobs = [job(CUSTOM_JOB, "old-job", dec(2), state="RUNNING")]
    world.ingest(DAY[22], initial_lookback_days=30)
    result = world.ingest(DAY[23], **OTHER_LIMIT)
    assert writes(result, "old-job")
    # Following the job does not take the pipeline runs back to its start.
    assert not reads(result, "old")
    world.jobs = [job(CUSTOM_JOB, "old-job", dec(2))]
    assert writes(world.ingest(DAY[24], **OTHER_LIMIT), "old-job")


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
@pytest.mark.parametrize("lost", ["runs", "jobs"])
def test_region_lost_on_the_day_of_the_change_starts_again(
    lost: str, switch: Dict[str, Any], tmp_path: Path
) -> None:
    world = new_install(tmp_path)
    new: Dict[str, Any] = {"platform_instance": "other"}
    world.ingest(DAY[22])
    world.ingest(DAY[23])
    vertex = world.vertex(DAY[24])
    if lost == "runs":
        vertex.list_errors = {REGION: PermissionDenied("x")}
    else:
        vertex.job_list_error = PermissionDenied("x")
    world.ingest(DAY[24], vertex=vertex, loses_a_list=True, **new, **switch)
    result = world.ingest(DAY[25], **new)
    assert changed(result) == []
    assert shown(world) == world.full_read(DAY[25], **new)


@pytest.mark.parametrize("off", ["include_pipelines", "include_training_jobs"])
def test_kind_turned_on_long_after_a_change_goes_back_by_the_lookback(
    off: str, tmp_path: Path
) -> None:
    world = new_install(tmp_path)
    kind_off: Dict[str, Any] = {off: False}
    later = DAY[23] + timedelta(days=60)
    world.runs = [pipeline_run("between", DAY[23] + timedelta(days=10))]
    world.jobs = [job(CUSTOM_JOB, "job-between", DAY[23] + timedelta(days=10))]
    world.ingest(DAY[22], **kind_off)
    assert changed(world.ingest(DAY[23], **kind_off, **OTHER_LIMIT)) == ["max_models"]
    world.ingest(later - timedelta(days=1), **kind_off, **OTHER_LIMIT)
    result = world.ingest(later, **OTHER_LIMIT)
    assert not reads(result, "between") and not writes(result, "job-between")


def test_refused_records_stay_owed_after_a_change(tmp_path: Path) -> None:
    world = new_install(tmp_path)
    world.ingest(DAY[22])
    world.ingest(DAY[23], refuses=everything)
    for day in (24, 25, 26):
        world.ingest(DAY[day], stores_result=False, **OTHER_LIMIT)
    assert reads(world.ingest(DAY[27], **OTHER_LIMIT), "run-1")


@pytest.mark.parametrize("stores_result", [True, False])
def test_change_whose_records_did_not_arrive_goes_back_to_the_same_start(
    stores_result: bool, tmp_path: Path
) -> None:
    # In the lookback of day 24, but not in that of day 25.
    before = dec(10, 12)
    world = new_install(tmp_path)
    world.runs = [*world.runs, pipeline_run("before", before)]
    world.jobs = [*world.jobs, job(CUSTOM_JOB, "job-before", before)]
    world.ingest(DAY[22])
    lost: Dict[str, Any] = {"refuses": everything, "stores_result": stores_result}
    world.ingest(DAY[23], **lost)
    world.ingest(DAY[24], **lost, **OTHER_LIMIT)
    result = world.ingest(DAY[25], **OTHER_LIMIT)
    assert reads(result, "before") and writes(result, "job-before")


@pytest.mark.parametrize(
    "kind, after_raise",
    [
        pytest.param(CUSTOM_JOB, {"first", "recent"}, id="custom job"),
        pytest.param(CUSTOM_TRAINING_KINDS[0], {"first", "recent"}, id="custom kind"),
        pytest.param(AUTOML_KINDS[0], {"first", "recent", "old"}, id="AutoML"),
    ],
)
def test_raised_limit_reads_the_lookback_and_a_full_ingestion_the_older_jobs(
    kind: str, after_raise: Set[str], tmp_path: Path
) -> None:
    jobs = [
        job(kind, "first", dec(21)),
        job(kind, "recent", dec(20)),
        job(kind, "old", dec(1)),
    ]

    def written(day: int, limit: Optional[int], **options: Any) -> Set[str]:
        return read_jobs(
            tmp_path,
            FakeJobs(jobs, now=dec(day)),
            max_training_jobs_per_type=limit,
            **only(kind),
            **options,
        ).written_runs

    assert written(22, 1, **SWITCH_OFF) == {"first"}
    assert written(23, 3) == after_raise
    # A full ingestion needs the higher limit as well.
    assert written(24, 2, **SWITCH_OFF) == {"first", "recent"}
    assert written(25, None, **SWITCH_OFF) == {"first", "recent", "old"}


# --- What it keeps --------------------------------------------------------------------


def test_open_recheck_entries_survive_a_change(tmp_path: Path) -> None:
    world = World(tmp_path, [S, T], config={"initial_lookback_days": 1})
    world.day(DAYS[0])
    world.day(DAYS[1])
    result = world.day(DAYS[2], **OTHER_LIMIT)
    assert changed(result) == ["max_models"]
    assert makers_read(result) == ["run-s", "run-t"]
    assert world.links() == ([], [])
    assert result.pair().rechecks == {}


@pytest.mark.parametrize("new", [{"env": "DEV"}, {"platform_instance": "other"}])
def test_recheck_entry_under_an_old_name_leaves_and_is_not_counted(
    new: Dict[str, Any], tmp_path: Path
) -> None:
    world = World(tmp_path, [S, T])
    world.day(DAYS[0])
    before = world.day(DAYS[1])
    assert before.pair().rechecks == {version_urn(): ["run-s", "run-t"]}
    result = world.day(DAYS[2], **new)
    entries = result.pair().rechecks
    assert entries is not None and version_urn() not in entries
    assert report(result).model_producer_may_be_wrong == len(entries)


def test_region_lost_twice_after_a_change_removes_only_the_deleted_pipeline(
    tmp_path: Path,
) -> None:
    world = new_install(tmp_path)
    gone = pipeline_run("gone", dec(20), pipeline="pipe-gone")
    world.runs = [RUN, QUIET, gone]
    options: Dict[str, Any] = {"regions": [REGION, OTHER_REGION], **OTHER_LIMIT}
    world.ingest(DAY[22], regions=[REGION, OTHER_REGION])
    world.runs = [RUN, QUIET]
    for day in (23, 24):
        vertex = world.vertex(DAY[day])
        vertex.list_errors = {REGION: PermissionDenied("x")}
        world.ingest(DAY[day], vertex=vertex, loses_a_list=True, **options)
        assert removed(world) == set()
    world.ingest(DAY[25], **options)
    assert removed(world) == urns_of("pipe-gone")


def test_pipeline_only_a_refused_project_may_still_run_stays_after_a_change(
    tmp_path: Path,
) -> None:
    both = discovered(PROJECT, OTHER_PROJECT)
    old = pipeline_run("b1", dec(1), project=OTHER_PROJECT)
    save_two_projects(tmp_path)
    check(tmp_path, FakeVertex([old]), **both)
    vertex = FakeVertex([old], now=NOW + timedelta(days=1))
    vertex.list_errors[region_of(OTHER_PROJECT)] = PermissionDenied("x")
    checked = check(tmp_path, vertex, **both, **OTHER_LIMIT)
    assert changed(checked.result) == ["max_models"]
    assert checked.gone == set()


@pytest.mark.parametrize("pipelines", [True, False])
def test_job_list_goes_back_with_the_runs_only_when_they_are_read(
    pipelines: bool, tmp_path: Path
) -> None:
    world = new_install(tmp_path)
    world.ingest(DAY[22])
    now = DAY[22] + timedelta(days=60)
    vertex = world.vertex(now)
    vertex.list_errors = {REGION: PermissionDenied("x")}
    world.ingest(now, vertex=vertex, loses_a_list=True)
    now += timedelta(days=1)
    vertex = world.vertex(now)
    world.ingest(now, vertex=vertex, include_pipelines=pipelines, **OTHER_LIMIT)
    start = dec(22, 5, 45) if pipelines else now - timedelta(days=14)
    assert vertex.job_filters == [f'create_time>="{start:%Y-%m-%dT%H:%M:%SZ}"']


def test_backing_job_linked_before_a_change_is_not_reported_as_skipped(
    tmp_path: Path,
) -> None:
    # The job window goes back to `long`. The run of `backing` is not read again.
    jobs = [
        job(CUSTOM_JOB, "long", dec(1), state="RUNNING"),
        job(CUSTOM_JOB, "backing", dec(2), billing_id=BILLING_ID),
    ]
    runs = [run_of_job(changed=dec(2)), pipeline_run("newer", dec(19))]
    pipelines: Dict[str, Any] = {"include_pipelines": True}
    first = read_jobs(tmp_path, FakeJobs(jobs, runs=runs[:1], now=dec(3)), **pipelines)
    assert report(first).backing_jobs_linked == 1
    read_jobs(tmp_path, FakeJobs(jobs, runs=runs, now=dec(20)), **pipelines)
    vertex = FakeJobs(jobs, runs=runs, now=dec(21))
    result = read_jobs(tmp_path, vertex, **pipelines, **OTHER_LIMIT)
    assert changed(result) == ["max_models"]
    assert report(result).backing_jobs_relisted == 1
    assert BACKING_JOBS_SKIPPED_TITLE not in result.warning_titles


# --- What it says ---------------------------------------------------------------------


def test_changed_settings_are_named_once_and_never_with_the_switch_off(
    tmp_path: Path,
) -> None:
    world = new_install(tmp_path)
    world.ingest(DAY[22], **SWITCH_OFF)
    off = world.ingest(DAY[23], env="DEV", **SWITCH_OFF)
    assert changed(off) == []
    new: Dict[str, Any] = {"env": "DEV", "platform_instance": "other", **OTHER_LIMIT}
    # This is also the first ingestion that skips older runs, which needs no second entry.
    result = world.ingest(DAY[24], regions=[REGION, OTHER_REGION], **new)
    assert changed(result) == ["max_models, platform_instance"]
    assert older_runs_notes(result) == []
    again = world.ingest(DAY[25], **new)
    assert changed(again) == [] and older_runs_notes(again) == []


@pytest.mark.parametrize("off_first", [False, True])
def test_nothing_is_said_when_no_runs_or_jobs_are_or_were_ingested(
    off_first: bool, tmp_path: Path
) -> None:
    world = new_install(tmp_path)
    days: List[Dict[str, Any]] = [
        {},
        {"include_pipelines": False, "include_training_jobs": False},
    ]
    if off_first:
        days.reverse()
    world.ingest(DAY[22], **days[0])
    result = world.ingest(DAY[23], **days[1])
    assert changed(result) == []


def test_changing_back_starts_again(tmp_path: Path) -> None:
    world = new_install(tmp_path)
    world.ingest(DAY[22])
    for day, options in ((23, OTHER_LIMIT), (24, {})):
        result = world.ingest(DAY[day], **options)
        assert changed(result) == ["max_models"]
        assert result.vertex.filters == [""]


# --- Everything first, then the switch ------------------------------------------------


@pytest.mark.parametrize("lookback_days", [1, 90])
def test_switch_turned_on_after_a_first_ingestion_that_never_set_it(
    lookback_days: int, tmp_path: Path
) -> None:
    world = new_install(tmp_path)
    # Neither is recent or the newest of its pipeline, so only a full read finds it.
    world.runs = [*world.runs, pipeline_run("run-old", dec(2), pipeline="pipe-quiet")]
    world.jobs = [*world.jobs, job(CUSTOM_JOB, "job-old", dec(2))]
    names = ("run-old", "quiet", "job-old", "run-1", "run-m", "job-1")
    first = world.ingest(DAY[22], skip_unset=True)
    assert [n for n in names if writes(first, n)] == ["run-old", "quiet", "job-old"]

    result = world.ingest(DAY[25], initial_lookback_days=lookback_days)
    assert [n for n in names if writes(result, n)] == ["run-1", "run-m", "job-1"]
    assert not reads(result, "run-old")
    assert changed(result) == []
    assert world.stored() == world.full_read(DAY[25])


# --- The hashes -----------------------------------------------------------------------

BASE = {"project_ids": [PROJECT], "regions": [REGION]}
# Each compared setting with a value other than its default.
COMPARED: Dict[str, Any] = {
    "env": "DEV",
    "extract_execution_metrics": False,
    "include_models": False,
    "include_pipelines": False,
    "include_training_jobs": False,
    "max_models": 77,
    "max_training_jobs_per_type": 77,
    "ml_metadata_max_execution_search_limit": 77,
    "model_name_pattern": {"deny": ["secret-name"]},
    "normalize_external_dataset_paths": True,
    "partition_pattern_rules": ["secret-rule"],
    "platform_instance": "secret-instance",
    "platform_instance_map": {"gcs": {"env": "DEV"}},
    "stateful_ingestion": {"enabled": True},
    "training_job_type_pattern": {"deny": ["CustomJob"]},
    "use_ml_metadata_for_lineage": False,
    "vertexai_url": "https://secret-host",
}


def hashes(**config: Any) -> Dict[str, str]:
    return VertexAIConfig.model_validate({**BASE, **config}).setting_hashes()


def test_every_setting_is_compared_or_named_as_not_compared() -> None:
    assert COMPARED.keys().isdisjoint(SETTINGS_NOT_COMPARED)
    assert VertexAIConfig.model_fields.keys() == COMPARED.keys() | SETTINGS_NOT_COMPARED
    default = hashes()
    for name, value in COMPARED.items():
        new = hashes(**{name: value})
        assert {n for n in default if default[n] != new[n]} == {name}


def test_what_changes_nothing_for_the_ingestion_does_not_count(tmp_path: Path) -> None:
    removes = {**removal_off(tmp_path), "remove_stale_metadata": True}
    assert hashes(stateful_ingestion={"enabled": True}) == hashes(
        stateful_ingestion=removes
    )
    assert hashes() == hashes(stateful_ingestion=removal_off(tmp_path))
    gcs, s3 = ("gcs", {"env": "DEV"}), ("s3", {"env": "DEV"})
    assert hashes(platform_instance_map=dict([gcs, s3])) == hashes(
        platform_instance_map=dict([s3, gcs])
    )


def test_saved_state_holds_no_setting_value(tmp_path: Path) -> None:
    key = "secret-key"
    credential = {
        "project_id": PROJECT,
        "private_key_id": key,
        "private_key": key,
        "client_email": "secret@example.com",
        "client_id": "secret-id",
    }
    saved = hashes(credential=credential, **COMPARED)
    assert saved.keys() == COMPARED.keys()
    assert all(len(h) == 64 and int(h, 16) for h in saved.values())
    result = new_install(tmp_path).ingest(DAY[22])
    source = result.pipeline.source
    assert result.state is not None and isinstance(source, VertexAISource)
    assert result.state.setting_hashes == source.config.setting_hashes()


def test_setting_that_only_one_version_knows_changes_nothing() -> None:
    window = SavedWindow(start_millis=5, own_start_millis=5)
    pair = VertexAIPairState(pipeline_time_millis=9, job_window=window)
    saved = {**hashes(), "setting_of_an_earlier_version": "x"}
    del saved["env"]
    state = VertexAICheckpointState(
        pairs={pair_key("p", "r"): pair.model_copy()}, setting_hashes=saved
    )
    config = VertexAIConfig.model_validate({**BASE, "env": "DEV"})
    provider = MagicMock()
    provider.get_last_checkpoint.return_value = MagicMock(state=state)
    handler = VertexAIStateHandler(
        MagicMock(state_provider=provider, config=config),
        stateful_ingestion_config=None,
    )
    assert handler.pair_prior("p", "r") == pair
    checkpoint = handler.create_checkpoint()
    assert checkpoint is not None
    assert checkpoint.state.setting_hashes == config.setting_hashes()

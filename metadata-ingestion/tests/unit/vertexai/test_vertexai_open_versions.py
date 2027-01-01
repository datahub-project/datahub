from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Type

import pytest
from google.api_core.exceptions import (
    GoogleAPICallError,
    PermissionDenied,
    ServiceUnavailable,
)

from datahub.ingestion.source.vertexai.vertexai_constants import (
    OPEN_VERSION_LIMIT,
    WINDOW_OVERLAP,
)
from tests.integration.vertexai.mock_vertexai import OnePagePager
from tests.unit.vertexai.test_vertexai_daily_producers import (
    Maker,
    Models,
    dec,
    task_run_urn,
)
from tests.unit.vertexai.test_vertexai_window import (
    SWITCH_OFF,
    Result,
    millis,
    pipeline_run,
)
from tests.unit.vertexai.test_vertexai_window_again import (
    ReportedWorld,
    everything,
)

# Every ingestion runs at 06:00.
UPLOAD = dec(22, 5, 30)
ONE = Maker("one", dec(22, 5), dec(22, 6, 30), dec(22, 6, 40))
GUESS = Maker("guess", dec(22, 5), dec(22, 5, 40), dec(22, 5, 50), typed=False)
TYPED = replace(GUESS, run_id="typed", typed=True)


def world_of(path: Path, *makers: Maker, **options: Any) -> ReportedWorld:
    return ReportedWorld(path, makers, models=Models({"1": UPLOAD}), **options)


def links(world: ReportedWorld) -> List[List[str]]:
    return [world.shown(), world.outputs()]


def both(*run_ids: str) -> List[List[str]]:
    """The same steps on the page of the version and as the pages that name it."""
    return [[task_run_urn(run_id) for run_id in run_ids]] * 2


def assert_like_a_full_read(world: ReportedWorld, now: datetime) -> None:
    stored, full = world.stored(), world.full_read(now)
    assert stored.keys() == full.keys()
    assert {k for k in full if stored[k] != full[k]} == set()


@pytest.mark.parametrize(
    "maker, day",
    [
        pytest.param(ONE, 23, id="the next ingestion"),
        pytest.param(replace(ONE, ended=dec(23, 7)), 23, id="run ends a day later"),
        pytest.param(
            replace(ONE, step_ended=dec(24, 7), ended=dec(24, 8)),
            25,
            id="step ends two days later",
        ),
        pytest.param(replace(ONE, started=dec(18)), 23, id="run started days before"),
        pytest.param(replace(ONE, quiet=True), 23, id="update time does not change"),
    ],
)
def test_version_gets_the_step_that_ends_after_the_ingestion(
    maker: Maker, day: int, tmp_path: Path
) -> None:
    world = world_of(tmp_path, maker)
    for ingestion in range(22, 27):
        world.ingest(dec(ingestion, 6))
        assert links(world) == (both() if ingestion < day else both("one"))
    assert_like_a_full_read(world, dec(26, 6))


@pytest.mark.parametrize("first_off", [True, False])
@pytest.mark.parametrize("ends", [dec(22, 8), dec(23, 8), dec(24, 8)])
def test_typed_step_that_ends_later_replaces_an_untyped_one(
    ends: datetime, first_off: bool, tmp_path: Path
) -> None:
    typed = replace(TYPED, step_ended=ends, ended=ends + timedelta(minutes=10))
    world = world_of(tmp_path, GUESS, typed)
    world.ingest(dec(22, 6), **(SWITCH_OFF if first_off else {}))
    assert links(world) == both("guess")
    for day in range(23, 27):
        world.ingest(dec(day, 6))
    assert links(world) == both("typed")
    assert_like_a_full_read(world, dec(26, 6))


@pytest.mark.parametrize("ends", [dec(22, 8), dec(23, 8), dec(24, 8)])
def test_untyped_step_that_ends_later_does_not_replace_a_typed_one(
    ends: datetime, tmp_path: Path
) -> None:
    late = replace(GUESS, step_ended=ends, ended=ends + timedelta(minutes=10))
    world = world_of(tmp_path, TYPED, late)
    for day in range(22, 27):
        world.ingest(dec(day, 6))
        assert links(world) == both("typed")
    assert_like_a_full_read(world, dec(26, 6))


# Its run goes on for more than a day after the upload.
LATE = replace(ONE, step_ended=dec(23, 12), ended=dec(23, 12))


def model_list_refused(path: Path, *makers: Maker) -> ReportedWorld:
    world = world_of(path, *makers)
    world.models.error = PermissionDenied("x")
    world.ingest(dec(22, 6), loses_a_list=True)
    world.models.error = None
    return world


def saved_after_the_upload(path: Path, *makers: Maker) -> ReportedWorld:
    return world_of(path, *makers, saved=dec(22, 5, 55))


def short_lookback(path: Path, *makers: Maker) -> ReportedWorld:
    lookback = {"initial_lookback_days": 1}
    world = world_of(path, *makers, saved=None, config=lookback)
    # It starts a day before, fifteen minutes after the upload.
    world.ingest(dec(23, 5, 45))
    return world


NEXT_WINDOW = UPLOAD - WINDOW_OVERLAP - timedelta(milliseconds=1)


@pytest.mark.parametrize("makers", [[LATE], [GUESS, LATE]], ids=["alone", "guess"])
@pytest.mark.parametrize(
    "before", [model_list_refused, saved_after_the_upload, short_lookback]
)
def test_full_read_holds_a_version_from_before_its_window(
    before: Callable[..., ReportedWorld], makers: List[Maker], tmp_path: Path
) -> None:
    world = before(tmp_path, *makers)
    world.ingest(dec(23, 6), **SWITCH_OFF)
    result = world.ingest(dec(24, 6))
    assert window_start(result) == NEXT_WINDOW
    assert links(world) == both("one")
    assert_like_a_full_read(world, dec(24, 6))


def test_full_read_that_datahub_refused_goes_back_to_the_open_version(
    tmp_path: Path,
) -> None:
    world = saved_after_the_upload(tmp_path, GUESS, LATE)
    world.ingest(dec(23, 6), refuses=everything, **SWITCH_OFF)
    result = world.ingest(dec(24, 6))
    assert window_start(result) <= NEXT_WINDOW
    assert links(world) == both("one")


@pytest.mark.parametrize("error", [ServiceUnavailable, PermissionDenied])
def test_running_run_that_cannot_be_read_still_counts_as_running(
    error: Type[GoogleAPICallError], tmp_path: Path, retries_run_out: None
) -> None:
    ends = dec(23, 8)
    # Only read by its name, because its update time does not change.
    world = world_of(tmp_path, replace(ONE, step_ended=ends, ended=ends, quiet=True))
    world.ingest(dec(22, 6))
    world.get_errors = {"one": error("x")}
    world.ingest(dec(23, 6))
    world.get_errors = {}
    world.ingest(dec(24, 6))
    assert links(world) == both("one")


class DailyModels(Models):
    """A version of the one model for each day."""

    def __call__(self, region: str, cls: type) -> List[Any]:
        protos = []
        for version_id, created in self.created.items():
            for model in Models({"1": created})(region, cls):
                client = model.versioning_registry.client
                (proto,) = client.list_model_versions.return_value
                proto.version_id = version_id
                protos.append(proto)
        if not protos:
            return []
        client.list_model_versions.return_value = OnePagePager(protos)
        return [model]


def window_start(result: Result) -> datetime:
    bound = result.vertex.list_requests[0].filter.split(">=")[1].strip('"')
    return datetime.fromisoformat(bound.replace("Z", "+00:00"))


def test_run_that_goes_on_for_weeks_moves_no_window_back_more_than_three_days(
    tmp_path: Path,
) -> None:
    start = dec(1, 6)
    days = [start + timedelta(days=n) for n in range(40)]
    makers = [
        Maker(f"day-{n}", day - timedelta(hours=1), day, day, version_id=str(n + 1))
        for n, day in enumerate(days)
    ]
    weeks = pipeline_run(
        "weeks",
        start,
        created=start - timedelta(days=2),
        state="PIPELINE_STATE_RUNNING",
    )
    models = DailyModels({})
    world = ReportedWorld(
        tmp_path, makers, models=models, runs=[weeks], saved=start - timedelta(days=1)
    )
    for n, day in enumerate(days):
        now = day + timedelta(minutes=30)
        models.created[str(n + 1)] = day - timedelta(minutes=10)
        result = world.ingest(now)
        # The last ingestion, a day ago, saved the time.
        last = now - timedelta(days=1)
        assert window_start(result) >= last - OPEN_VERSION_LIMIT - WINDOW_OVERLAP
        assert world.shown(str(n + 1)) == [task_run_urn(f"day-{n}")]
        assert world.outputs(str(n + 1)) == [task_run_urn(f"day-{n}")]


LONG_RUN = Maker("long", dec(18), dec(25), dec(25))


@pytest.mark.parametrize(
    "maker, billing_ids, saved",
    [
        pytest.param(
            replace(LONG_RUN, billing_id="77"), {"1": "77"}, dec(21), id="labelled"
        ),
        pytest.param(
            replace(LONG_RUN, started=UPLOAD + timedelta(minutes=5)),
            {},
            dec(21),
            id="run started after the upload",
        ),
        pytest.param(LONG_RUN, {}, dec(22, 5, 50), id="before the window"),
    ],
)
def test_version_that_holds_no_time(
    maker: Maker, billing_ids: Dict[str, str], saved: datetime, tmp_path: Path
) -> None:
    models = Models({"1": UPLOAD}, billing_ids=billing_ids)
    world = ReportedWorld(tmp_path, [maker], models=models, saved=saved)
    for day in (22, 23):
        # The run of the day changed five minutes ago.
        newest = millis(dec(day, 5, 55))
        assert world.ingest(dec(day, 6)).saved_millis == newest


EARLIER = UPLOAD - timedelta(hours=9)


@pytest.mark.parametrize("uploads", [[EARLIER, UPLOAD], [UPLOAD, EARLIER]])
@pytest.mark.parametrize(
    "saved, options", [(dec(21), {}), (dec(22, 5, 55), SWITCH_OFF)], ids=["on", "off"]
)
def test_oldest_open_version_holds_the_time(
    saved: datetime, options: Dict[str, Any], uploads: List[datetime], tmp_path: Path
) -> None:
    models = Models({"1": uploads[0], "2": uploads[1]})
    world = ReportedWorld(tmp_path, [LONG_RUN], models=models, saved=saved)
    result = world.ingest(dec(22, 6), **options)
    assert result.saved_millis == millis(EARLIER) - 1


@pytest.mark.parametrize("minutes, holds", [(-1, True), (1, False)])
def test_version_holds_the_time_for_three_days(
    minutes: int, holds: bool, tmp_path: Path
) -> None:
    running = replace(LONG_RUN, started=dec(10), step_ended=dec(28), ended=dec(28))
    now = UPLOAD + timedelta(days=3, minutes=minutes)
    models = Models({"1": UPLOAD})
    world = ReportedWorld(tmp_path, [running], models=models)
    saved = world.ingest(now).saved_millis
    assert (saved == millis(UPLOAD) - 1) is holds

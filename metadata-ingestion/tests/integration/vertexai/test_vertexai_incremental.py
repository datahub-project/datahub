import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from google.cloud.aiplatform_v1.types import PipelineJob as PipelineJobProto

from tests.integration.vertexai.mock_vertexai import (
    PIPELINE_TASKS_FIXTURE_DIR,
    gen_custom_job_from_fixture,
)
from tests.unit.vertexai.test_vertexai_job_window import CUSTOM_JOB, job
from tests.unit.vertexai.test_vertexai_window import PROJECT
from tests.unit.vertexai.test_vertexai_window_again import ReportedWorld, reads

FIRST_DAY = datetime(2026, 11, 24, 6, tzinfo=timezone.utc)
SECOND_DAY = datetime(2026, 12, 12, 6, tzinfo=timezone.utc)
DELETED = "nested_run"
KEPT = [
    "loop_run",
    "running_run",
    "failure_run",
    "cancel_run",
    "refused_run",
    "cache_first_run",
    "cache_hit_run",
    # Created between the two days.
    "model_upload_run_a",
    "model_upload_run_b",
]


def recorded(name: str) -> Any:
    text = (PIPELINE_TASKS_FIXTURE_DIR / f"{name}.json").read_text()
    return json.loads(text.replace("projects/123456789012/", f"projects/{PROJECT}/"))


def recorded_run(name: str) -> PipelineJobProto:
    return PipelineJobProto.from_json(
        json.dumps(recorded(name)), ignore_unknown_fields=True
    )


def world_of_recorded_runs(path: Path) -> ReportedWorld:
    return ReportedWorld(
        path,
        makers=[],
        saved=None,
        runs=[recorded_run(name) for name in [DELETED, *KEPT]],
        jobs=[
            *(
                gen_custom_job_from_fixture(fixture).gca_resource
                for fixture in recorded("custom_jobs")
            ),
            # The recorded ones are all older than the first day.
            job(CUSTOM_JOB, "job-between", datetime(2026, 12, 5, tzinfo=timezone.utc)),
        ],
    )


def test_two_ingestions_store_same_as_full_reads(tmp_path: Path) -> None:
    windowed = world_of_recorded_runs(tmp_path / "windowed")
    full = world_of_recorded_runs(tmp_path / "full")
    for world in (windowed, full):
        skips = world is windowed
        world.ingest(FIRST_DAY, skip_unchanged_runs=skips)
        world.runs = [recorded_run(name) for name in KEPT]
        second = world.ingest(SECOND_DAY, skip_unchanged_runs=skips)
        # An unchanged run that is not the newest of its pipeline.
        assert reads(second, "loop-pipe-20261103171359") is not skips

    assert windowed.stored() == full.stored()

import json
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, Sequence
from unittest.mock import patch

from google.cloud.aiplatform_v1.types import PipelineJob as PipelineJobProto

from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import ProposalOutcome, RestliBatchResult
from datahub.ingestion.sink.datahub_rest import DatahubRestSink
from datahub.metadata.schema_classes import ExecutionRequestResultClass
from datahub.utilities.server_config_util import RestServiceConfig
from tests.integration.vertexai.mock_vertexai import (
    PIPELINE_TASKS_FIXTURE_DIR,
    gen_custom_job_from_fixture,
)
from tests.unit.vertexai.test_vertexai_job_window import CUSTOM_JOB, job
from tests.unit.vertexai.test_vertexai_window import PROJECT
from tests.unit.vertexai.test_vertexai_window_again import (
    DAY,
    ReportedWorld,
    ReportingGraph,
    again_notes,
    reads,
    world_of,
)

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


class LateDataHub(ReportingGraph):
    """Takes what the REST sink sends. It answers a request that it refuses only after
    the result of the ingestion is stored, or after a while when that waits for it."""

    server_config = RestServiceConfig()

    def __init__(self) -> None:
        super().__init__()
        self.refuses = False
        self.result_stored = threading.Event()

    def __repr__(self) -> str:
        return "DataHub that answers late"

    def to_graph(self) -> "LateDataHub":
        return self

    def _emit_mcps_with_rejections(
        self,
        mcps: Sequence[Any],
        emit_mode: Optional[Any] = None,
        wait_timeout: Optional[timedelta] = None,
    ) -> RestliBatchResult:
        if self.refuses and any("run-1" in mcp.entityUrn for mcp in mcps):
            self.result_stored.wait(timeout=1)
            raise OperationalError("refused", {})
        for mcp in mcps:
            if isinstance(mcp, MetadataChangeProposalWrapper) and mcp.aspect:
                aspects = self.entity_graph.setdefault(str(mcp.entityUrn), {})
                aspects[mcp.aspect.ASPECT_NAME] = mcp.aspect
                if isinstance(mcp.aspect, ExecutionRequestResultClass):
                    self.result_stored.set()
        return RestliBatchResult(
            trace_data=[], outcomes=[ProposalOutcome.WRITTEN] * len(mcps)
        )


def test_late_refusal_of_the_rest_sink_is_read_again(tmp_path: Path) -> None:
    datahub = LateDataHub()
    world = world_of(tmp_path, graph=datahub)
    rest = {"type": "datahub-rest", "config": {"server": "http://datahub"}}

    def ingest(day: int, refuses: bool = False) -> Any:
        datahub.refuses = refuses
        datahub.result_stored.clear()
        with patch.object(DatahubRestSink, "_make_emitter", return_value=datahub):
            # The pipeline stores the result itself.
            return world.ingest(DAY[day], sink=rest, stores_result=False)

    ingest(22)
    assert reads(ingest(23, refuses=True), "run-1")
    again = ingest(24)
    assert again_notes(again) == ["run-of-12-23, records refused"]
    assert reads(again, "run-1")
    assert world.stored() == world.full_read(DAY[24])

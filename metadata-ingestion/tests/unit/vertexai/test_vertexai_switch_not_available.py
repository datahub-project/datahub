from pathlib import Path
from typing import Any, Dict, List

import pytest

from datahub.ingestion.source.vertexai.vertexai_constants import (
    INCREMENTAL_READS_NO_CONNECTION_TITLE,
    SKIP_UNCHANGED_NOT_AVAILABLE_TITLE,
    WINDOW_SWITCH_IGNORED_TITLE,
)
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAIPairState,
    VertexAIStateHandler,
    pair_key,
)
from tests.unit.vertexai.test_vertexai_checkpoint import (
    STALE_REMOVAL_JOB_ID,
    jobs_to_commit,
    save_states,
)
from tests.unit.vertexai.test_vertexai_job_window import (
    CUSTOM_JOB,
    NOT_HELD,
    FakeJobs,
    job,
    read,
    report,
)
from tests.unit.vertexai.test_vertexai_window import (
    PROJECT,
    REGION,
    SWITCH_OFF,
    ago,
    pipeline_run,
)


@pytest.mark.parametrize("switch", [{}, SWITCH_OFF], ids=["on", "off"])
@pytest.mark.parametrize(
    "setup, saved",
    [
        pytest.param({}, [STALE_REMOVAL_JOB_ID], id="ready"),
        pytest.param({"connected": False}, [STALE_REMOVAL_JOB_ID], id="no connection"),
        pytest.param({"stateful_ingestion": {"enabled": False}}, [], id="not stateful"),
    ],
)
def test_switch_reads_everything_and_saves_nothing_until_it_is_available(
    setup: Dict[str, Any],
    saved: List[str],
    switch: Dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(VertexAIStateHandler, "AVAILABLE", False)
    # As a version saves it in which the switch works.
    pair = VertexAIPairState(
        pipeline_time_millis=NOT_HELD, job_window_start_millis=NOT_HELD
    )
    save_states(tmp_path, pairs={pair_key(PROJECT, REGION): pair}, stale_urns=[])
    for _ in range(2):
        vertex = FakeJobs(
            [job(CUSTOM_JOB, "old-job", ago(days=40))],
            runs=[pipeline_run("old-run", ago(days=40))],
        )
        result = read(tmp_path, vertex, include_pipelines=True, **setup, **switch)
        assert vertex.filters == [""] and vertex.job_filters == [""]
        assert {"old-job", "old-run"} <= result.written_runs
        assert jobs_to_commit(result.pipeline) == saved
        notes = [info.title for info in report(result).infos]
        assert notes.count(SKIP_UNCHANGED_NOT_AVAILABLE_TITLE) == (not switch)
        assert not {
            WINDOW_SWITCH_IGNORED_TITLE,
            INCREMENTAL_READS_NO_CONNECTION_TITLE,
        } & set(notes)

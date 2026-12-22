"""A waited file whose records the server stored but whose search index it did not
confirm in time: the loader reads the records back instead of failing the load."""

import json
import pathlib
from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from datahub.cli.datapack.loader import (
    _DatapackSinkConfig,
    _payload_contains,
    _run_pipeline_for_file,
    _stored_but_search_unconfirmed,
    confirm_records_written,
)
from datahub.configuration.common import PipelineExecutionError
from datahub.emitter.rest_emitter import TRACE_SEARCH_PROCESSED_PAST_MESSAGE
from datahub.utilities.lossy_collections import LossyList

DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,db.events,PROD)"
SINK: _DatapackSinkConfig = {
    "server": "http://localhost:8080",
    "endpoint": "openapi",
    "mode": "async_batch",
}

JsonDict = Dict[str, object]


def _failure(
    primary: str, search: str, message: str = TRACE_SEARCH_PROCESSED_PAST_MESSAGE
) -> JsonDict:
    return {
        "error": "Unable to validate async write",
        "info": {
            "success": False,
            "primaryStorage": {"writeStatus": primary},
            "searchStorage": {"writeStatus": search, "writeMessage": f"{message} 42"},
            "urn": DATASET,
        },
    }


def _record(aspect: str, body: JsonDict) -> JsonDict:
    return {
        "entityType": "dataset",
        "entityUrn": DATASET,
        "changeType": "UPSERT",
        "aspectName": aspect,
        "aspect": {"json": body},
    }


class _Graph:
    """get_entity_raw answering from a dict, after `misses` empty answers."""

    def __init__(self, stored: Dict[str, JsonDict], misses: int = 0) -> None:
        self.stored = stored
        self.misses = misses
        self.calls = 0

    def get_entity_raw(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> JsonDict:
        self.calls += 1
        if self.calls <= self.misses:
            return {"aspects": {}}
        return {
            "aspects": {
                a: {"value": self.stored[a]} for a in aspects or [] if a in self.stored
            }
        }


class _ClockedGraph(_Graph):
    """A graph that stores nothing, where each read takes read_seconds."""

    def __init__(self, read_seconds: float) -> None:
        super().__init__({})
        self.read_seconds = read_seconds
        self.now = 0.0

    def get_entity_raw(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> JsonDict:
        self.now += self.read_seconds
        return super().get_entity_raw(entity_urn, aspects)


def test_stored_but_search_unconfirmed() -> None:
    assert _stored_but_search_unconfirmed(_failure("ACTIVE_STATE", "ERROR"))
    assert _stored_but_search_unconfirmed(_failure("HISTORIC_STATE", "ERROR"))
    assert not _stored_but_search_unconfirmed(_failure("ERROR", "ERROR"))
    assert not _stored_but_search_unconfirmed(_failure("ACTIVE_STATE", "PENDING"))
    # A search error other than index lag is a real failure.
    assert not _stored_but_search_unconfirmed(
        _failure("ACTIVE_STATE", "ERROR", message="mapping rejected")
    )
    assert not _stored_but_search_unconfirmed({"error": "rejected"})


def test_payload_contains_allows_server_additions_only() -> None:
    sent = {"name": "events", "tags": [{"tag": "a"}, {"tag": "b"}], "n": 1}
    assert _payload_contains(sent, {**sent, "serverField": True, "n": 1.0})
    assert _payload_contains(sent, {**sent, "tags": [{"tag": "b"}, {"tag": "a"}]})
    assert not _payload_contains(sent, {**sent, "name": "other"})
    assert not _payload_contains(sent, {"name": "events", "n": 1})
    assert not _payload_contains({"flag": True}, {"flag": 1})


def test_confirm_records_written_retries_until_stored(tmp_path: pathlib.Path) -> None:
    path = tmp_path / "f.json"
    path.write_text(json.dumps([_record("datasetProperties", {"name": "events"})]))
    graph = _Graph({"datasetProperties": {"name": "events", "extra": 1}}, misses=1)
    with patch("datahub.cli.datapack.loader.time.sleep"):
        assert confirm_records_written(path, graph, timeout_s=5) == []
    assert graph.calls == 2


def test_confirm_records_written_reports_missing_and_timeseries(
    tmp_path: pathlib.Path,
) -> None:
    path = tmp_path / "f.json"
    path.write_text(
        json.dumps(
            [
                _record("datasetProperties", {"name": "events"}),
                _record("datasetProfile", {"timestampMillis": 1, "rowCount": 2}),
            ]
        )
    )
    graph = _Graph({"datasetProperties": {"name": "other"}})
    missing = confirm_records_written(path, graph, timeout_s=0)
    assert missing == [
        f"{DATASET} datasetProfile (timeseries)",
        f"{DATASET} datasetProperties",
    ]


def test_confirm_records_written_stops_a_round_at_the_deadline(
    tmp_path: pathlib.Path,
) -> None:
    path = tmp_path / "f.json"
    path.write_text(
        json.dumps(
            [_record("datasetProperties", {"name": "events"}), _record("status", {})]
        )
    )
    graph = _ClockedGraph(read_seconds=4.0)
    with (
        patch("datahub.cli.datapack.loader.time.sleep"),
        patch("datahub.cli.datapack.loader.time.monotonic", lambda: graph.now),
    ):
        missing = confirm_records_written(path, graph, timeout_s=10)
    # Round one reads both records (8s); round two stops after one more read
    # takes it past the 10s deadline.
    assert graph.calls == 3
    assert missing == [f"{DATASET} datasetProperties", f"{DATASET} status"]


def _pipeline(failures: List[JsonDict], max_kept: int = 10) -> MagicMock:
    pipeline = MagicMock()
    report: LossyList[JsonDict] = LossyList(max_elements=max_kept)
    report.extend(failures)
    pipeline.sink.get_report.return_value.failures = report
    pipeline.source.get_report.return_value.failures = []
    pipeline.raise_from_status.side_effect = (
        PipelineExecutionError("Sink reported errors", failures) if failures else None
    )
    return pipeline


@patch("datahub.cli.datapack.loader.Pipeline")
def test_waited_file_continues_when_records_are_confirmed(
    mock_pipeline_cls: MagicMock, tmp_path: pathlib.Path
) -> None:
    data = tmp_path / "f.json"
    data.write_text("[]")
    mock_pipeline_cls.create.return_value = _pipeline(
        [_failure("ACTIVE_STATE", "ERROR")]
    )
    confirm = MagicMock(return_value=[])
    _run_pipeline_for_file(
        data, "run-1", SINK, wait_for_completion=True, confirm_written=confirm
    )
    confirm.assert_called_once_with(data)


@pytest.mark.parametrize(
    "failures, confirmed",
    [
        ([_failure("ACTIVE_STATE", "ERROR")], ["urn aspect"]),  # not on the server
        ([_failure("ERROR", "ERROR")], []),  # primary store did not persist
        ([_failure("ACTIVE_STATE", "ERROR", message="mapping rejected")], []),
    ],
)
@patch("datahub.cli.datapack.loader.Pipeline")
def test_waited_file_still_fails_when_not_stored(
    mock_pipeline_cls: MagicMock,
    tmp_path: pathlib.Path,
    failures: List[JsonDict],
    confirmed: List[str],
) -> None:
    data = tmp_path / "f.json"
    data.write_text("[]")
    mock_pipeline_cls.create.return_value = _pipeline(failures)
    with pytest.raises(PipelineExecutionError):
        _run_pipeline_for_file(
            data,
            "run-1",
            SINK,
            wait_for_completion=True,
            confirm_written=MagicMock(return_value=confirmed),
        )


@patch("datahub.cli.datapack.loader.Pipeline")
def test_waited_file_fails_when_failures_were_sampled(
    mock_pipeline_cls: MagicMock, tmp_path: pathlib.Path
) -> None:
    """A sampled report may have dropped a real search error, so no read-back."""
    data = tmp_path / "f.json"
    data.write_text("[]")
    mock_pipeline_cls.create.return_value = _pipeline(
        [_failure("ACTIVE_STATE", "ERROR")] * 3, max_kept=2
    )
    confirm = MagicMock(return_value=[])
    with pytest.raises(PipelineExecutionError):
        _run_pipeline_for_file(
            data, "run-1", SINK, wait_for_completion=True, confirm_written=confirm
        )
    confirm.assert_not_called()


def test_confirm_records_written_does_not_confirm_a_non_list_file(
    tmp_path: pathlib.Path,
) -> None:
    path = tmp_path / "f.json"
    path.write_text(json.dumps(_record("datasetProperties", {"name": "events"})))
    graph = _Graph({"datasetProperties": {"name": "events"}})
    assert confirm_records_written(path, graph, timeout_s=0) == [
        "f.json (not a list of records)"
    ]
    assert graph.calls == 0

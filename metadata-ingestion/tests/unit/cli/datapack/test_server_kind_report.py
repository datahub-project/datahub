"""The load and the dry run name the target server's kind when it matters: the pack has
Cloud-only files, or the server would drop some of its records."""

import json
import pathlib
from unittest.mock import MagicMock, patch

import pytest

from datahub.cli.datapack.loader import (
    IndexFileEntry,
    ServerKind,
    _check_referential_integrity,
    _files_for_server,
    server_kind_line,
)
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs

DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,db.events,PROD)"
SPECS = EntityAspectSpecs(entity_aspects={"dataset": {"datasetProperties", "status"}})


def _file(tmp_path: pathlib.Path, aspect: str) -> IndexFileEntry:
    path = tmp_path / f"{aspect}.json"
    path.write_text(
        json.dumps(
            [
                {
                    "entityType": "dataset",
                    "entityUrn": DATASET,
                    "changeType": "UPSERT",
                    "aspectName": aspect,
                    "aspect": {
                        "json": {"removed": False} if aspect == "status" else {}
                    },
                }
            ]
        )
    )
    return IndexFileEntry(path)


def test_server_kind_line() -> None:
    line = server_kind_line(ServerKind.OPEN_SOURCE, "http://gms")
    assert "open source" in line and "http://gms" in line


@pytest.mark.parametrize(
    "aspect, expect_called", [("exampleNewAspect", True), ("status", False)]
)
def test_preflight_reports_kind_only_when_records_are_dropped(
    tmp_path: pathlib.Path, aspect: str, expect_called: bool
) -> None:
    callback = MagicMock()
    _check_referential_integrity(
        [_file(tmp_path, aspect)], specs=SPECS, on_records_dropped=callback
    )
    assert callback.called == expect_called


def test_cloud_files_name_the_server_kind(
    tmp_path: pathlib.Path, capsys: pytest.CaptureFixture
) -> None:
    base = _file(tmp_path, "status")
    cloud = IndexFileEntry(tmp_path / "c.json", requires_cloud=True)
    with patch(
        "datahub.cli.datapack.loader.detect_server_kind",
        return_value=ServerKind.OPEN_SOURCE,
    ):
        kept = _files_for_server(
            [base, cloud], DatahubClientConfig(server="http://gms")
        )
    assert kept == [base]
    out = capsys.readouterr().out
    assert "open source" in out and "http://gms" in out

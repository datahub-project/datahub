"""The loader applies the extra timestamp paths a pack's index declares."""

import json
import pathlib
from unittest.mock import patch

from datahub.cli.datapack.loader import (
    IndexFileEntry,
    _FilePreparation,
    _prepare_data,
    index_time_shift_paths,
)
from datahub.cli.datapack.models import DataPackInfo, TrustTier
from tests.unit.json_test_helpers import json_at

PACK = DataPackInfo(
    name="pk",
    description="d",
    url="https://example.com/pk/index.json",
    trust=TrustTier.CUSTOM,
)


def test_index_paths_are_read_and_applied(tmp_path: pathlib.Path) -> None:
    index = tmp_path / "index.json"
    index.write_text(
        json.dumps(
            {
                "files": ["data.json"],
                "time_shift_paths": {
                    "exampleRunEvent": ["result.example.atMs", "not a path"]
                },
            }
        )
    )
    entries = [IndexFileEntry(tmp_path / "data.json")]
    with patch("datahub.cli.datapack.loader._cached_path", return_value=index):
        parsed = index_time_shift_paths(PACK, entries)
    assert parsed.paths == {"exampleRunEvent": frozenset({"result.example.atMs"})}
    assert parsed.problems == ["exampleRunEvent: invalid path 'not a path'"]

    record = {
        "entityUrn": "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)",
        "aspectName": "exampleRunEvent",
        "aspect": {"json": {"timestampMillis": 1, "result": {"example": {"atMs": 2}}}},
    }
    prepared = _prepare_data(
        [record],
        _FilePreparation(
            specs=None, delta_ms=100, writer=None, aspect_paths=parsed.paths
        ),
    ).data
    assert json_at(prepared, 0, "aspect", "json") == {
        "timestampMillis": 101,
        "result": {"example": {"atMs": 102}},
    }


def test_no_index_means_no_extra_paths(tmp_path: pathlib.Path) -> None:
    data = tmp_path / "data.json"
    data.write_text("[]")
    with patch("datahub.cli.datapack.loader._cached_path", return_value=data):
        assert index_time_shift_paths(PACK, [IndexFileEntry(data)]).paths == {}

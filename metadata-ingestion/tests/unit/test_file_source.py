import pathlib

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.file import FileSourceConfig, GenericFileSource


def _filenames(tmp_path: pathlib.Path, file_extension: str) -> list:
    for name in ["a.json", "b.txt", "c"]:
        (tmp_path / name).write_text("[]")
    source = GenericFileSource(
        ctx=PipelineContext(run_id="test"),
        config=FileSourceConfig(path=str(tmp_path), file_extension=file_extension),
    )
    return sorted(pathlib.Path(f.path).name for f in source.get_filenames())


@pytest.mark.parametrize("file_extension", ["*", ".*"])
def test_file_extension_star_processes_every_file(
    tmp_path: pathlib.Path, file_extension: str
) -> None:
    assert _filenames(tmp_path, file_extension) == ["a.json", "b.txt", "c"]


@pytest.mark.parametrize("file_extension", [".json", "json"])
def test_file_extension_filters_by_extension(
    tmp_path: pathlib.Path, file_extension: str
) -> None:
    assert _filenames(tmp_path, file_extension) == ["a.json"]

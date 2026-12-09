from datetime import datetime, timedelta, timezone
from typing import List

import pytest

from datahub.ingestion.source.data_lake_common.unstructured.config import (
    UnstructuredConfig,
)
from datahub.ingestion.source.data_lake_common.unstructured.corpus import scan_corpus
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    ListedEntry,
    StoredFolder,
    StoredObject,
)

_START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _file(key: str, size: int = 10, minutes: int = 0) -> StoredObject:
    return StoredObject(
        uri=f"s3://bucket/{key}",
        key=key,
        size=size,
        last_modified=_START + timedelta(minutes=minutes),
    )


def _config(**kwargs: object) -> UnstructuredConfig:
    return UnstructuredConfig.model_validate({"enabled": True, **kwargs})


def test_depth_limits_files_and_folders() -> None:
    entries: List[ListedEntry] = [_file("corpus/top.pdf")]
    path = "corpus"
    for depth in range(1, 12):
        path += f"/level{depth}"
        entries.append(_file(f"{path}/doc_depth{depth}.pdf"))

    scan = scan_corpus("corpus", entries, _config(max_depth=9))

    assert {obj.name for obj in scan.selected} == {"top.pdf"} | {
        f"doc_depth{depth}.pdf" for depth in range(1, 10)
    }
    assert scan.stats.number_of_files == 10
    assert scan.stats.files_beyond_max_depth == 2
    assert scan.stats.number_of_subfolders == 9
    assert scan.sampled is False


def test_stats_count_patterns_sizes_and_standalone_folders() -> None:
    entries: List[ListedEntry] = [
        _file("corpus/2025/10-K_acme.pdf", size=100),
        _file("corpus/2025/10-Q_acme.pdf", size=50),
        _file("corpus/readme.md", size=5),
        # ADLS Gen2 lists directories as their own entries, empty ones included.
        StoredFolder(uri="s3://bucket/corpus/2025", key="corpus/2025"),
        StoredFolder(uri="s3://bucket/corpus/empty", key="corpus/empty"),
        # Outside the corpus: ignored.
        _file("other/x.pdf"),
    ]

    scan = scan_corpus("corpus/", entries, _config(stats_patterns=["*10-K*", "*.docx"]))

    assert scan.stats.as_custom_properties() == {
        "number_of_files": "3",
        "number_of_subfolders": "2",
        "total_size_in_bytes": "155",
        "files_beyond_max_depth": "0",
        "files_matching[*10-K*]": "1",
        "files_matching[*.docx]": "0",
    }


def _many(count: int) -> List[ListedEntry]:
    # Listed out of key order, with modification times rising with the index.
    return [
        _file(f"corpus/note_{i:04d}.pdf", minutes=i) for i in reversed(range(count))
    ]


@pytest.mark.parametrize(
    "sampling, expected",
    [
        ({"strategy": "first_n"}, ["note_0000.pdf", "note_0001.pdf", "note_0002.pdf"]),
        (
            {"strategy": "most_recent"},
            ["note_0007.pdf", "note_0008.pdf", "note_0009.pdf"],
        ),
        (
            {"strategy": "pattern", "patterns": ["note_000[5-6].pdf"]},
            ["note_0005.pdf", "note_0006.pdf"],
        ),
    ],
)
def test_sampling_over_the_cap(sampling: dict, expected: List[str]) -> None:
    scan = scan_corpus("corpus", _many(10), _config(max_objects=3, sampling=sampling))

    assert [obj.name for obj in scan.selected] == expected
    assert scan.sampled is True
    assert scan.stats.number_of_files == 10


def test_at_the_cap_every_file_is_selected_whatever_the_strategy() -> None:
    scan = scan_corpus(
        "corpus",
        _many(3),
        _config(max_objects=3, sampling={"strategy": "pattern", "patterns": ["x"]}),
    )

    assert len(scan.selected) == 3
    assert scan.sampled is False


def test_most_recent_breaks_ties_by_path() -> None:
    entries: List[ListedEntry] = [_file(f"corpus/{name}.pdf") for name in "dcba"]

    scan = scan_corpus(
        "corpus", entries, _config(max_objects=2, sampling={"strategy": "most_recent"})
    )

    assert [obj.name for obj in scan.selected] == ["a.pdf", "b.pdf"]


def test_empty_folder() -> None:
    scan = scan_corpus("corpus", [], _config(stats_patterns=["*.pdf"]))

    assert scan.selected == []
    assert scan.stats.number_of_files == 0
    assert scan.stats.files_matching == {"*.pdf": 0}


@pytest.mark.parametrize(
    "config",
    [
        {"max_objects": 501},
        {"max_objects": 0},
        {"max_depth": -1},
        {"sampling": {"strategy": "pattern"}},
        {"sampling": {"strategy": "first_n", "patterns": ["*.pdf"]}},
        {"sampling": {"strategy": "newest"}},
    ],
)
def test_invalid_config_is_rejected(config: dict) -> None:
    with pytest.raises(ValueError):
        _config(**config)

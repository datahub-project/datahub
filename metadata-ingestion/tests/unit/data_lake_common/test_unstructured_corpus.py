from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import pytest

from datahub.ingestion.source.data_lake_common.unstructured.config import (
    UnstructuredConfig,
    UnstructuredWorkersConfigMixin,
)
from datahub.ingestion.source.data_lake_common.unstructured.corpus import scan_corpus
from datahub.ingestion.source.data_lake_common.unstructured.models import (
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


def _folder(key: str) -> StoredFolder:
    return StoredFolder(uri=f"s3://bucket/{key}/", key=key)


def _config(**fields: Any) -> UnstructuredConfig:
    return UnstructuredConfig.model_validate({"enabled": True, **fields})


def _chain(depth: int) -> List[ListedEntry]:
    entries: List[ListedEntry] = [_file("corpus/top.pdf")]
    path = "corpus"
    for level in range(1, depth + 1):
        path += f"/level{level}"
        entries.append(_file(f"{path}/doc_depth{level}.pdf"))
    return entries


@pytest.mark.parametrize(
    "max_depth, cataloged, beyond, subfolders",
    [(0, 1, 11, 0), (1, 2, 10, 1), (9, 10, 2, 9), (11, 12, 0, 11), (50, 12, 0, 11)],
)
def test_depth_limits_files_and_folders(
    max_depth: int, cataloged: int, beyond: int, subfolders: int
) -> None:
    scan = scan_corpus("corpus", _chain(11), _config(max_depth=max_depth))

    assert len(scan.selection.selected) == cataloged
    assert scan.stats.files_beyond_max_depth == beyond
    assert scan.stats.number_of_subfolders == subfolders


@pytest.mark.parametrize("root_key", ["corpus", "corpus/", "/corpus/"])
def test_root_key_forms_are_equivalent(root_key: str) -> None:
    scan = scan_corpus(root_key, [_file("corpus/a.pdf")], _config())

    assert [obj.name for obj in scan.selection.selected] == ["a.pdf"]


def test_a_bucket_level_corpus_has_an_empty_root_key() -> None:
    scan = scan_corpus("", [_file("a.pdf"), _file("x/b.pdf")], _config())

    assert scan.stats.number_of_files == 2
    assert scan.stats.number_of_subfolders == 1


def test_stats_count_patterns_sizes_folders_and_exclusions() -> None:
    entries: List[ListedEntry] = [
        _file("corpus/2025/10-K_acme.pdf", size=100),
        _file("corpus/2025/10-Q_acme.pdf", size=50),
        _file("corpus/readme.md", size=0),
        _file("corpus/.hidden.pdf", size=7),
        _folder("corpus/2025"),
        _folder("corpus/empty"),
        # Prefix match only: corpus2 is a different folder.
        _file("corpus2/x.pdf"),
    ]

    scan = scan_corpus(
        "corpus",
        entries,
        _config(stats_patterns=["*10-K*", "*.docx"]),
        allowed=lambda uri: "/." not in uri,
    )

    assert scan.stats.as_custom_properties() == {
        "number_of_files": "3",
        "number_of_subfolders": "2",
        "total_size_in_bytes": "150",
        "files_beyond_max_depth": "0",
        "files_matching[*10-K*]": "1",
        "files_matching[*.docx]": "0",
    }
    assert scan.stats.paths_excluded == 1


def _notes(count: int) -> List[ListedEntry]:
    # Listed out of key order; modification time rises with the index.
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
        ({"strategy": "pattern", "patterns": ["*.docx"]}, []),
    ],
)
def test_sampling_over_the_cap(sampling: Dict[str, Any], expected: List[str]) -> None:
    scan = scan_corpus("corpus", _notes(10), _config(max_objects=3, sampling=sampling))

    assert [obj.name for obj in scan.selection.selected] == expected
    assert scan.selection.sampled is True
    assert scan.stats.number_of_files == 10


@pytest.mark.parametrize("count, sampled", [(3, False), (4, True)])
def test_cap_boundary(count: int, sampled: bool) -> None:
    scan = scan_corpus(
        "corpus",
        _notes(count),
        _config(max_objects=3, sampling={"strategy": "pattern", "patterns": ["x"]}),
    )

    assert scan.selection.sampled is sampled
    assert len(scan.selection.selected) == (0 if sampled else count)


def test_most_recent_ties_and_missing_times_are_stable() -> None:
    entries: List[ListedEntry] = [
        StoredObject(
            uri="s3://bucket/corpus/untimed.pdf", key="corpus/untimed.pdf", size=1
        ),
        *[_file(f"corpus/{name}.pdf") for name in "dcba"],
    ]

    scan = scan_corpus(
        "corpus", entries, _config(max_objects=2, sampling={"strategy": "most_recent"})
    )

    assert [obj.name for obj in scan.selection.selected] == ["a.pdf", "b.pdf"]


def test_naive_times_are_read_as_utc() -> None:
    naive = StoredObject(
        uri="s3://b/k", key="k", size=1, last_modified=datetime(2026, 1, 1)
    )

    assert naive.last_modified == datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_selection_memory_is_bounded_on_a_large_folder() -> None:
    entries = (_file(f"corpus/f_{i:07d}.pdf", minutes=i) for i in range(20_000))

    scan = scan_corpus(
        "corpus", entries, _config(max_objects=5, sampling={"strategy": "most_recent"})
    )

    assert scan.stats.number_of_files == 20_000
    assert [obj.name for obj in scan.selection.selected] == [
        f"f_{i:07d}.pdf" for i in range(19_995, 20_000)
    ]


def test_empty_folder() -> None:
    scan = scan_corpus("corpus", [], _config(stats_patterns=["*.pdf"]))

    assert scan.selection.selected == []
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
        {"unknown_field": True},
    ],
)
def test_invalid_config_is_rejected(config: Dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        _config(**config)


def test_sampled_out_files_an_earlier_run_cataloged_are_kept() -> None:
    earlier = {"s3://bucket/corpus/note_0001.pdf", "s3://bucket/corpus/note_0009.pdf"}

    scan = scan_corpus(
        "corpus",
        _notes(10),
        _config(max_objects=3),
        cataloged_urn=lambda obj: obj.uri if obj.uri in earlier else None,
    )

    # note_0001 is still selected by first_n; note_0009 was left out but kept.
    assert scan.kept_urns == ["s3://bucket/corpus/note_0009.pdf"]


def test_nothing_is_kept_when_the_folder_is_within_the_cap() -> None:
    scan = scan_corpus(
        "corpus",
        _notes(3),
        _config(max_objects=3, sampling={"strategy": "pattern", "patterns": ["x"]}),
        cataloged_urn=lambda obj: obj.uri,
    )

    assert scan.kept_urns == []


@pytest.mark.parametrize("max_workers", [0, 65])
def test_invalid_worker_counts_are_rejected(max_workers: int) -> None:
    with pytest.raises(ValueError):
        UnstructuredWorkersConfigMixin.model_validate({"max_workers": max_workers})

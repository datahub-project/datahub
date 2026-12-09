import threading
import time
from typing import List

import pytest

from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    resolve_corpus_paths,
    segment_matches,
    validate_corpus_include,
)
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import PathKind
from datahub.ingestion.source.data_lake_common.unstructured.parallel import (
    ordered_parallel_map,
)
from tests.unit.data_lake_common.unstructured_fakes import FakeLister


def _raise(error: StoreAccessError) -> None:
    raise error


_KEYS = [
    "filings/2024/a.pdf",
    "filings/2025/report.pdf",
    "filings/archive/old.pdf",
    "research/2025/note.pdf",
    "research/2025/q1/deep.pdf",
    "top.pdf",
    "data[2024]/x.pdf",
    "data2/z.pdf",
    "why?/y.pdf",
]


@pytest.mark.parametrize(
    "include, expected",
    [
        (
            "s3://bucket/*/20*/",
            [
                "s3://bucket/filings/2024/",
                "s3://bucket/filings/2025/",
                "s3://bucket/research/2025/",
            ],
        ),
        # A literal segment after a wildcard only matches folders that exist.
        ("s3://bucket/*/2025/q1/", ["s3://bucket/research/2025/q1/"]),
        ("s3://bucket/*/missing/", []),
        # A file name after a wildcard stays a file path under each match.
        (
            "s3://bucket/*/2025/report.pdf",
            [
                "s3://bucket/filings/2025/report.pdf",
                "s3://bucket/research/2025/report.pdf",
            ],
        ),
        ("s3://bucket/filings/", ["s3://bucket/filings/"]),
        ("s3://bucket/top.pdf", ["s3://bucket/top.pdf"]),
        ("s3://bucket/", ["s3://bucket/"]),
        # Paths are globs, as in table path specs: [2024] is a character class,
        # and [[] matches a literal bracket.
        ("s3://bucket/data[2024]/", ["s3://bucket/data2/"]),
        ("s3://bucket/data[[]2024]/", ["s3://bucket/data[2024]/"]),
        ("s3://bucket/why[?]/", ["s3://bucket/why?/"]),
        (
            "s3://bucket/*/",
            [
                "s3://bucket/data2/",
                "s3://bucket/data[2024]/",
                "s3://bucket/filings/",
                "s3://bucket/research/",
                "s3://bucket/why?/",
            ],
        ),
    ],
)
def test_resolve_corpus_paths(include: str, expected: List[str]) -> None:
    paths = list(resolve_corpus_paths(include, FakeLister(_KEYS), _raise))

    assert [path.uri for path in paths] == expected


@pytest.mark.parametrize(
    "include, kind",
    [
        ("s3://bucket/filings/", PathKind.FOLDER),
        ("s3://bucket/top.pdf", PathKind.FILE_OR_FOLDER),
        ("s3://bucket/*/", PathKind.FOLDER),
        ("s3://bucket/*/2025/report.pdf", PathKind.FILE),
    ],
)
def test_resolved_path_kinds(include: str, kind: PathKind) -> None:
    paths = list(resolve_corpus_paths(include, FakeLister(_KEYS), _raise))

    assert {path.kind for path in paths} == {kind}


@pytest.mark.parametrize(
    "include",
    [
        "s3://bucket/{table}/",
        "s3://bucket/filings/**",
        "s3://bucket/filings/*.pdf",
        "s3://bucket-*/filings/",
        "ftp://host/filings/",
        "/local/filings/",
    ],
)
def test_invalid_includes_are_rejected(include: str) -> None:
    with pytest.raises(ValueError):
        validate_corpus_include(include)


@pytest.mark.parametrize(
    "include",
    [
        "s3://bucket/filings/*/",
        "gs://bucket/filings/report (1).pdf",
        "https://acct.blob.core.windows.net/raw/filings/",
        "abfss://raw@acct.dfs.core.windows.net/filings/*/",
    ],
)
def test_valid_includes(include: str) -> None:
    validate_corpus_include(include)


@pytest.mark.parametrize("max_workers", [1, 4])
def test_ordered_parallel_map_keeps_input_order(max_workers: int) -> None:
    def slow_square(value: int) -> int:
        time.sleep(0.001 * (10 - value % 10))
        return value * value

    results = list(ordered_parallel_map(slow_square, range(50), max_workers))

    assert results == [value * value for value in range(50)]


def test_ordered_parallel_map_bounds_work_in_flight() -> None:
    started: List[int] = []
    lock = threading.Lock()

    def record(value: int) -> int:
        with lock:
            started.append(value)
        return value

    results = ordered_parallel_map(record, range(1000), max_workers=2)
    next(results)

    # Only about 2 * max_workers items are submitted before the first is consumed.
    assert len(started) <= 5
    results.close()


@pytest.mark.parametrize(
    "name, segment, matches",
    [
        ("data[2024]", "data[[]2024]", True),
        ("data2", "data[2]", True),
        ("why?", "why[?]", True),
        ("whyx", "why?", True),
        ("2025", "20*", True),
        ("2025", "19*", False),
    ],
)
def test_segments_match_as_globs(name: str, segment: str, matches: bool) -> None:
    assert segment_matches(name, segment) is matches


def test_an_unreadable_folder_does_not_stop_its_siblings() -> None:
    errors: List[StoreAccessError] = []
    lister = FakeLister(_KEYS, denied_prefixes={"filings/"})

    paths = list(resolve_corpus_paths("s3://bucket/*/20*/", lister, errors.append))

    assert [path.uri for path in paths] == ["s3://bucket/research/2025/"]
    assert [error.uri for error in errors] == ["s3://bucket/filings/"]


@pytest.mark.parametrize(
    "exclude, path, excluded",
    [
        ("s3://bucket/docs/file[[]1].pdf", "s3://bucket/docs/file[1].pdf", True),
        ("s3://bucket/docs/file[[]1].pdf", "s3://bucket/docs/file1.pdf", False),
        ("s3://bucket/docs/file[1].pdf", "s3://bucket/docs/file1.pdf", True),
        ("s3://bucket/docs/why?.pdf", "s3://bucket/docs/whyx.pdf", True),
        ("s3://bucket/docs/*/x.pdf", "s3://bucket/docs/a/x.pdf", True),
        ("s3://bucket/docs/**", "s3://bucket/docs/a/b/c.pdf", True),
    ],
)
def test_excludes_are_globs(exclude: str, path: str, excluded: bool) -> None:
    spec = PathSpec.model_validate(
        {
            "include": "s3://bucket/docs/",
            "exclude": [exclude],
            "unstructured": {"enabled": True},
        }
    )

    assert spec.folder_allowed(path) is not excluded

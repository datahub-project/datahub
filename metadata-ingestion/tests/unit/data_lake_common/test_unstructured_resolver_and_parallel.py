import threading
import time
from typing import List

import pytest

from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    resolve_corpus_paths,
    validate_corpus_include,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import PathKind
from datahub.ingestion.source.data_lake_common.unstructured.parallel import (
    ordered_parallel_map,
)
from tests.unit.data_lake_common.unstructured_fakes import FakeLister

_KEYS = [
    "filings/2024/a.pdf",
    "filings/2025/report.pdf",
    "filings/archive/old.pdf",
    "research/2025/note.pdf",
    "research/2025/q1/deep.pdf",
    "top.pdf",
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
    ],
)
def test_resolve_corpus_paths(include: str, expected: List[str]) -> None:
    paths = list(resolve_corpus_paths(include, FakeLister(_KEYS)))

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
    paths = list(resolve_corpus_paths(include, FakeLister(_KEYS)))

    assert {path.kind for path in paths} == {kind}


@pytest.mark.parametrize(
    "include",
    [
        "s3://bucket/{table}/",
        "s3://bucket/filings/**",
        "s3://bucket/filings/*.pdf",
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

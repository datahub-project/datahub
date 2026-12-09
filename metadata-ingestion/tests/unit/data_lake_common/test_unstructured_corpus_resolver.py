from typing import Dict, Iterator, List, Optional

import pytest

from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    resolve_corpus_uris,
    validate_corpus_include,
)
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    ListedEntry,
    StoredObject,
)


class _FakeLister:
    def __init__(self, children: Dict[str, List[str]]) -> None:
        self.children = children

    def list_entries(self, folder_uri: str) -> Iterator[ListedEntry]:
        return iter([])

    def list_child_folders(self, folder_uri: str) -> Iterator[str]:
        return iter(self.children.get(folder_uri, []))

    def get_object(self, uri: str) -> Optional[StoredObject]:
        return None

    def with_details(self, obj: StoredObject) -> StoredObject:
        return obj


def test_wildcards_expand_one_folder_level_at_a_time() -> None:
    lister = _FakeLister(
        {
            "s3://bucket/": ["s3://bucket/research/", "s3://bucket/filings/"],
            "s3://bucket/filings/": [
                "s3://bucket/filings/2025/",
                "s3://bucket/filings/2024/",
                "s3://bucket/filings/archive/",
            ],
            "s3://bucket/research/": ["s3://bucket/research/2025/"],
        }
    )

    assert list(resolve_corpus_uris("s3://bucket/*/20*/", lister)) == [
        "s3://bucket/filings/2024/",
        "s3://bucket/filings/2025/",
        "s3://bucket/research/2025/",
    ]


def test_path_without_wildcards_is_returned_as_is() -> None:
    lister = _FakeLister({})
    uri = "abfss://raw@account.dfs.core.windows.net/filings/report.pdf"

    assert list(resolve_corpus_uris(uri, lister)) == [uri]


@pytest.mark.parametrize(
    "include",
    [
        "s3://bucket/{table}/",
        "s3://bucket/filings/**",
        "s3://bucket/filings/*.pdf",
        "ftp://host/filings/",
    ],
)
def test_invalid_includes_are_rejected(include: str) -> None:
    with pytest.raises(ValueError):
        validate_corpus_include(include)


def test_valid_include() -> None:
    validate_corpus_include("abfss://raw@account.dfs.core.windows.net/filings/*/")

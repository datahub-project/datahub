from typing import Dict, Iterable, List
from unittest.mock import patch

import pytest
from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    NoCredentialsError,
    ParamValidationError,
)

from datahub.ingestion.source.aws.s3_listing import (
    S3FolderLister,
    simple_listing_roots,
)
from datahub.ingestion.source.data_lake_common.path_listing import (
    FolderLister,
    ListingPrefix,
    listing_prefix,
    resolve_templated_folders,
    table_marker_prefix,
)


@pytest.mark.parametrize(
    "include,expected",
    [
        ("s3://my-bucket/data/{table}/**", "s3://my-bucket/data/"),
        ("s3://my-bucket/{dept}/data/{table}/*.parquet", "s3://my-bucket/*/data/"),
        (
            "s3://my-bucket/*/logs/{table}/{partition[0]}/*.json",
            "s3://my-bucket/*/logs/",
        ),
    ],
)
def test_table_marker_prefix_is_what_gets_resolved_by_listing(
    include: str, expected: str
) -> None:
    assert table_marker_prefix(include) == expected


def test_listing_prefix_splits_at_the_first_wildcard() -> None:
    assert listing_prefix("s3://my-bucket/data/ev*/*.csv") == ListingPrefix(
        prefix="s3://my-bucket/data/", startswith="ev"
    )


@pytest.mark.parametrize(
    "error, skippable",
    [
        (ClientError({"Error": {"Code": "AccessDenied"}}, "ListObjectsV2"), True),
        (ConnectionClosedError(endpoint_url="https://bkt.example"), True),
        (
            ClientError({"Error": {"Code": "InvalidAccessKeyId"}}, "ListObjectsV2"),
            False,
        ),
        (ClientError({"Error": {"Code": "AccessDenied"}}, "AssumeRole"), False),
        (NoCredentialsError(), False),
        (ParamValidationError(report="bad bucket name"), False),
    ],
)
def test_only_one_requests_own_errors_are_skippable(
    error: Exception, skippable: bool
) -> None:
    assert S3FolderLister(None).is_listing_error(error) is skippable


class _TreeLister(FolderLister):
    def __init__(self, tree: Dict[str, List[str]]) -> None:
        self.tree = tree

    def list_folders(self, dirname: str, startswith: str) -> Iterable[str]:
        return [
            f
            for f in self.tree.get(dirname, [])
            if f.rsplit("/", 1)[-1].startswith(startswith)
        ]

    def is_listing_error(self, exc: Exception) -> bool:
        return False


def test_double_star_resolves_two_folder_levels() -> None:
    lister = _TreeLister(
        {
            "s3://b/": ["s3://b/a", "s3://b/c"],
            "s3://b/a/": ["s3://b/a/x", "s3://b/a/y"],
            "s3://b/c/": ["s3://b/c/z"],
        }
    )
    assert list(resolve_templated_folders("s3://b/**/", lister)) == [
        "s3://b/a/x/",
        "s3://b/a/y/",
        "s3://b/c/z/",
    ]


def test_a_listed_folder_with_a_trailing_slash_is_not_doubled() -> None:
    lister = _TreeLister({"s3://b/": ["s3://b/a/"], "s3://b/a/": ["s3://b/a/x"]})

    assert list(resolve_templated_folders("s3://b/*/*/", lister)) == ["s3://b/a/x/"]


def test_a_wildcard_inside_a_folder_name_matches_whole_folder_names() -> None:
    lister = _TreeLister(
        {
            "s3://b/data/": [
                "s3://b/data/events_raw",
                "s3://b/data/events_clean",
                "s3://b/data/orders_raw",
            ],
        }
    )

    assert list(resolve_templated_folders("s3://b/data/*_raw/", lister)) == [
        "s3://b/data/events_raw/",
        "s3://b/data/orders_raw/",
    ]


def test_a_wildcard_inside_a_bucket_name_matches_whole_bucket_names() -> None:
    lister = _TreeLister(
        {
            "s3://": ["s3://data-a-prod", "s3://data-b-dev", "s3://data-c-prod"],
            "s3://data-a-prod/": ["s3://data-a-prod/t1"],
            "s3://data-c-prod/": ["s3://data-c-prod/t2"],
        }
    )

    assert list(resolve_templated_folders("s3://data-*-prod/*/", lister)) == [
        "s3://data-a-prod/t1/",
        "s3://data-c-prod/t2/",
    ]


def test_an_error_the_lister_does_not_own_is_raised() -> None:
    class _Failing(_TreeLister):
        def list_folders(self, dirname: str, startswith: str) -> Iterable[str]:
            raise ValueError("bug")

    errors: List[str] = []
    with pytest.raises(ValueError):
        list(
            resolve_templated_folders(
                "s3://b/*/",
                _Failing({}),
                on_listing_error=lambda dirname, e: errors.append(dirname),
            )
        )
    assert errors == []


def test_a_bucket_wildcard_lists_only_the_buckets_it_matches() -> None:
    with patch(
        "datahub.ingestion.source.aws.s3_listing.list_buckets",
        return_value=["data-a-dev", "data-a-prod", "data-b-prod"],
    ):
        roots = list(simple_listing_roots("s3://data-*-prod/x/*.csv", None))

    assert [r.prefix for r in roots] == ["s3://data-a-prod/", "s3://data-b-prod/"]


def test_a_templated_bucket_name_matches_like_a_wildcard() -> None:
    with patch(
        "datahub.ingestion.source.aws.s3_listing.list_buckets",
        return_value=["dev-data", "prod-data", "prod-logs"],
    ):
        roots = list(simple_listing_roots("s3://{env}-data/x/*.csv", None))

    assert [r.prefix for r in roots] == ["s3://dev-data/", "s3://prod-data/"]

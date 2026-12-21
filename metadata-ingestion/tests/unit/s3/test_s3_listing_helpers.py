from unittest.mock import patch

import pytest

from datahub.ingestion.source.data_lake_common.path_listing import (
    ListingPrefix,
    listing_prefix,
    simple_listing_roots,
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


def test_a_bucket_wildcard_lists_only_the_buckets_it_matches() -> None:
    with patch(
        "datahub.ingestion.source.data_lake_common.path_listing.list_buckets",
        return_value=["data-a-dev", "data-a-prod", "data-b-prod"],
    ):
        roots = list(simple_listing_roots("s3://data-*-prod/x/*.csv", None))

    assert [r.prefix for r in roots] == ["s3://data-a-prod/", "s3://data-b-prod/"]


def test_a_templated_bucket_name_matches_like_a_wildcard() -> None:
    with patch(
        "datahub.ingestion.source.data_lake_common.path_listing.list_buckets",
        return_value=["dev-data", "prod-data", "prod-logs"],
    ):
        roots = list(simple_listing_roots("s3://{env}-data/x/*.csv", None))

    assert [r.prefix for r in roots] == ["s3://dev-data/", "s3://prod-data/"]

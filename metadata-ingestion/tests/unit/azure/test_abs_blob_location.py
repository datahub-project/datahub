import pytest

from datahub.ingestion.source.abs.config import DataLakeSourceConfig
from datahub.ingestion.source.azure.abs_blob_location import (
    decoded_blob_https_uri,
    parse_blob_location,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.ingest import (
    with_literal_excludes,
)

BASE = "https://acct.blob.core.windows.net/raw/"


@pytest.mark.parametrize(
    "uri, expected",
    [
        (BASE + "my%20docs/", BASE + "my docs/"),
        (BASE + "why?/a#1.pdf", BASE + "why?/a#1.pdf"),
        (BASE + "*/report?.pdf", BASE + "*/report?.pdf"),
        ("abfss://raw@acct.dfs.core.windows.net/my%20docs/*/", BASE + "my docs/*/"),
        ("abfss://raw@acct.dfs.core.windows.net/", BASE),
        (BASE, BASE),
        ("**/*.tmp", "**/*.tmp"),
    ],
)
def test_decoded_blob_https_uri(uri: str, expected: str) -> None:
    assert decoded_blob_https_uri(uri) == expected


def test_parse_keeps_the_stored_name() -> None:
    location = parse_blob_location(BASE + "100%25/q?x#y")

    assert (location.account, location.container, location.path) == (
        "acct",
        "raw",
        "100%25/q?x#y",
    )


@pytest.mark.parametrize(
    "uri",
    ["s3://bucket/x", "az://raw/x", "https://acct.dfs.core.windows.net/raw/x"],
)
def test_other_uris_are_rejected(uri: str) -> None:
    with pytest.raises(ValueError):
        parse_blob_location(uri)


@pytest.mark.parametrize(
    "uri, allowed",
    [
        (BASE + "a/x.tmp", False),
        (BASE + "a/file[1].pdf", False),
        (BASE + "a/file1.pdf", True),
    ],
)
def test_excludes_as_unstructured_ingestion_applies_them(
    uri: str, allowed: bool
) -> None:
    spec = PathSpec.model_validate(
        {
            "include": "abfss://raw@acct.dfs.core.windows.net/",
            "exclude": [
                "**/*.tmp",
                "abfss://raw@acct.dfs.core.windows.net/a/file[1].pdf",
            ],
            "unstructured": {"enabled": True},
        }
    )

    assert (
        with_literal_excludes(spec, decoded_blob_https_uri).folder_allowed(uri)
        is allowed
    )


@pytest.mark.parametrize(
    "include",
    [
        "/data/docs/",
        "s3://bucket/docs/",
        "https://acct.dfs.core.windows.net/raw/",
        "abfss://raw@acct.dfs.core.windows.net/finance/{table}/*.*",
    ],
)
def test_unstructured_path_specs_need_a_blob_path(include: str) -> None:
    with pytest.raises(ValueError):
        DataLakeSourceConfig.model_validate(
            {"path_specs": [{"include": include, "unstructured": {"enabled": True}}]}
        )

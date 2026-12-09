import pytest

from datahub.ingestion.source.azure.abs_blob_location import (
    decoded_blob_https_uri,
    parse_blob_location,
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

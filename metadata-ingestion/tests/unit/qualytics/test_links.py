"""Tests for the deep links back into the Qualytics UI."""

import pytest

from datahub.ingestion.source.qualytics.links import derive_ui_base_url


@pytest.mark.parametrize(
    ("api_base_url", "expected"),
    [
        ("https://acme.qualytics.io/api", "https://acme.qualytics.io"),
        ("https://acme.qualytics.io:8443/api", "https://acme.qualytics.io:8443"),
        # Credentials in base_url must not end up in the links DataHub stores and
        # shows to anyone who can see the assertion.
        ("https://user:pass@acme.qualytics.io/api", "https://acme.qualytics.io"),
        ("https://p@ss:w@rd@acme.qualytics.io/api", "https://acme.qualytics.io"),
    ],
)
def test_ui_base_url_is_the_api_origin_without_credentials(
    api_base_url: str, expected: str
) -> None:
    assert derive_ui_base_url(api_base_url) == expected

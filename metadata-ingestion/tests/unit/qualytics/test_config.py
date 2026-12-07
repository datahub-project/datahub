"""Tests for QualyticsSourceConfig validation logic.

Only the validators we wrote are tested here. Pydantic's own behaviour -- defaults,
SecretStr masking, nested model parsing -- belongs to pydantic's test suite, and
DataHub treats connector tests that assert it as an automatic PR rejection.
"""

import re

import pytest
from pydantic import ValidationError

from datahub.ingestion.source.qualytics.config import QualyticsSourceConfig


def _minimal(**overrides: object) -> dict[str, object]:
    return {
        "base_url": "https://acme.qualytics.io/api",
        "token": "not-a-real-token",
        **overrides,
    }


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        ("https://acme.qualytics.io/api/", "https://acme.qualytics.io/api"),
        ("  https://acme.qualytics.io/api  ", "https://acme.qualytics.io/api"),
        ("https://acme.qualytics.io/api///", "https://acme.qualytics.io/api"),
    ],
)
def test_base_url_trailing_slash_and_whitespace_are_stripped(
    given: str, expected: str
) -> None:
    # Paths are joined onto base_url directly, so a trailing slash would produce
    # `//datastores` and a pasted-in space would produce an unusable URL.
    assert (
        QualyticsSourceConfig.model_validate(_minimal(base_url=given)).base_url
        == expected
    )


def test_base_url_without_a_scheme_is_rejected_with_an_example() -> None:
    with pytest.raises(ValidationError) as exc:
        QualyticsSourceConfig.model_validate(_minimal(base_url="acme.qualytics.io/api"))

    message = str(exc.value)
    assert "must include a scheme" in message
    # The error has to show the fix, not just name the problem.
    assert "https://acme.qualytics.io/api" in message


@pytest.mark.parametrize(
    "base_url",
    ["http://acme.qualytics.io/api", "http://10.0.0.5:8000/api"],
)
def test_plain_http_base_url_is_rejected(base_url: str) -> None:
    # The bearer token rides on every request to base_url.
    with pytest.raises(ValidationError, match="must use https://"):
        QualyticsSourceConfig.model_validate(_minimal(base_url=base_url))


@pytest.mark.parametrize(
    "base_url",
    ["http://localhost:8000/api", "http://127.0.0.1:8000/api", "http://[::1]:8000/api"],
)
def test_plain_http_base_url_is_allowed_on_loopback(base_url: str) -> None:
    assert (
        QualyticsSourceConfig.model_validate(_minimal(base_url=base_url)).base_url
        == base_url
    )


@pytest.mark.parametrize(
    "base_url",
    [
        "http://user:s3cret@acme.qualytics.io/api",
        "user:s3cret@acme.qualytics.io/api",
    ],
)
def test_url_errors_do_not_echo_credentials(base_url: str) -> None:
    # Validation errors end up in logs and the ingestion UI.
    with pytest.raises(ValidationError) as exc:
        QualyticsSourceConfig.model_validate(_minimal(base_url=base_url))

    message = str(exc.value)
    assert "s3cret" not in message
    assert "***@acme.qualytics.io/api" in message


def test_the_schema_accepts_the_relative_start_time_the_docs_promise() -> None:
    # Schema-driven validation (the ingestion UI, IDEs) reads the JSON schema, not the
    # runtime validator; a bare datetime field advertised date-time only.
    schema = QualyticsSourceConfig.model_json_schema()
    start_time = schema["$defs"]["QualyticsAssertionResultsConfig"]["properties"][
        "start_time"
    ]

    patterns = [s.get("pattern", "") for s in start_time.get("anyOf", [])]
    assert any(re.match(p, "-7 days") for p in patterns if p)

import os
from unittest import mock

import pytest

from datahub.cli import cli_utils
from datahub.cli.config_utils import _get_config_from_env


def test_first_non_null():
    assert cli_utils.first_non_null([]) is None
    assert cli_utils.first_non_null([None]) is None
    assert cli_utils.first_non_null([None, "1"]) == "1"
    assert cli_utils.first_non_null([None, "1", "2"]) == "1"
    assert cli_utils.first_non_null(["3", "1", "2"]) == "3"
    assert cli_utils.first_non_null(["", "1", "2"]) == "1"
    assert cli_utils.first_non_null([" ", "1", "2"]) == "1"


@mock.patch.dict(os.environ, {"DATAHUB_GMS_HOST": "http://localhost:9092"}, clear=True)
def test_correct_url_when_gms_host_in_old_format():
    assert _get_config_from_env() == ("http://localhost:9092", None)


@mock.patch.dict(
    os.environ,
    {"DATAHUB_GMS_HOST": "localhost", "DATAHUB_GMS_PORT": "8080"},
    clear=True,
)
def test_correct_url_when_gms_host_and_port_set():
    assert _get_config_from_env() == ("http://localhost:8080", None)


@mock.patch.dict(
    os.environ,
    {
        "DATAHUB_GMS_URL": "https://example.com",
        "DATAHUB_GMS_HOST": "localhost",
        "DATAHUB_GMS_PORT": "8080",
    },
    clear=True,
)
def test_correct_url_when_gms_host_port_url_set():
    assert _get_config_from_env() == ("http://localhost:8080", None)


@mock.patch.dict(
    os.environ,
    {
        "DATAHUB_GMS_URL": "https://example.com",
        "DATAHUB_GMS_HOST": "localhost",
        "DATAHUB_GMS_PORT": "8080",
        "DATAHUB_GMS_PROTOCOL": "https",
    },
    clear=True,
)
def test_correct_url_when_gms_host_port_url_protocol_set():
    assert _get_config_from_env() == ("https://localhost:8080", None)


@mock.patch.dict(
    os.environ,
    {
        "DATAHUB_GMS_URL": "https://example.com",
    },
    clear=True,
)
def test_correct_url_when_url_set():
    assert _get_config_from_env() == ("https://example.com", None)


def test_fixup_gms_url():
    assert cli_utils.fixup_gms_url("http://localhost:8080") == "http://localhost:8080"
    assert cli_utils.fixup_gms_url("http://localhost:8080/") == "http://localhost:8080"
    assert cli_utils.fixup_gms_url("http://abc.acryl.io") == "https://abc.acryl.io/gms"
    assert (
        cli_utils.fixup_gms_url("http://abc.acryl.io/api/gms")
        == "https://abc.acryl.io/gms"
    )
    assert (
        cli_utils.fixup_gms_url("http://abcd.acryl.io:8080")
        == "https://abcd.acryl.io/gms"
    )


@pytest.mark.parametrize(
    "gms_url, frontend_url",
    [
        ("http://localhost:8080", "http://localhost:9002"),
        ("http://localhost:8080/", "http://localhost:9002"),
        ("http://127.0.0.1:8080", "http://127.0.0.1:9002"),
        ("https://abc.acryl.io/gms", "https://abc.acryl.io"),
        # The frontend's own GMS proxy path maps to the frontend root.
        ("http://localhost:14002/api/gms", "http://localhost:14002"),
        ("http://localhost:9002/api/gms/", "http://localhost:9002"),
        # Only the /gms suffix is removed, not trailing g/m/s characters of the host.
        ("https://forms.example.com/gms", "https://forms.example.com"),
        # A non-default GMS port cannot be mapped; it is left for --frontend-url.
        ("http://localhost:13080", "http://localhost:13080"),
    ],
)
def test_guess_frontend_url_from_gms_url(gms_url: str, frontend_url: str) -> None:
    assert cli_utils.guess_frontend_url_from_gms_url(gms_url) == frontend_url


@pytest.mark.parametrize(
    "frontend_url, expected_login_url",
    [
        (None, "http://localhost:9002/logIn"),
        ("http://localhost:14002/", "http://localhost:14002/logIn"),
    ],
)
def test_generate_access_token_frontend_url(
    frontend_url: str, expected_login_url: str
) -> None:
    session = mock.MagicMock()
    session.post.return_value.json.return_value = {
        "data": {"createAccessToken": {"accessToken": "token-123"}}
    }
    with mock.patch("datahub.cli.cli_utils.requests.Session", return_value=session):
        _, token = cli_utils.generate_access_token(
            username="datahub",
            password="datahub",
            gms_url="http://localhost:8080",
            frontend_url=frontend_url,
        )
    assert token == "token-123"
    posted = [call.args[0] for call in session.post.call_args_list]
    assert posted == [
        expected_login_url,
        expected_login_url.replace("/logIn", "/api/v2/graphql"),
    ]


@pytest.mark.parametrize(
    "configured, server, same",
    [
        ("http://gms:8080", "http://gms:8080", True),
        ("http://gms:8080", "http://gms:8080/", True),
        ("http://gms:8080", "http://GMS:8080/api/path", True),
        ("http://gms", "http://gms:80", True),
        ("http://gms", "https://gms", True),
        ("http://gms:8080", "https://gms:8080", False),
        ("http://gms:8080", "http://gms:9090", False),
        ("http://gms:8080", "http://other:8080", False),
        ("https://gms", "http://gms", False),
        ("http://gms:8080", "http://gms:8080@other.example", False),
        ("http://localhost:8080", "http://127.0.0.1:8080", False),
    ],
)
def test_is_same_gms_origin(configured: str, server: str, same: bool) -> None:
    assert cli_utils.is_same_gms_origin(configured, server) is same

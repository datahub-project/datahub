import os
from unittest import mock

import pytest

from datahub.cli import cli_utils
from datahub.cli.config_utils import _get_config_from_env
from datahub.configuration.common import GraphQLQueryError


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


def test_guess_frontend_url_from_gms_url():
    assert (
        cli_utils.guess_frontend_url_from_gms_url("http://localhost:8080")
        == "http://localhost:9002"
    )
    assert (
        cli_utils.guess_frontend_url_from_gms_url("http://localhost:8080/")
        == "http://localhost:9002"
    )
    assert (
        cli_utils.guess_frontend_url_from_gms_url("https://abc.acryl.io/gms")
        == "https://abc.acryl.io"
    )
    # Only the "/gms" suffix is removed, not the characters before it.
    assert (
        cli_utils.guess_frontend_url_from_gms_url("https://datahub.example.com/gms")
        == "https://datahub.example.com"
    )
    assert (
        cli_utils.guess_frontend_url_from_gms_url("https://sgm.example.org/gms")
        == "https://sgm.example.org"
    )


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


def test_graphql_error_message_is_none_when_no_error_could_be_read() -> None:
    error = GraphQLQueryError("Error executing graphql query: failed")

    assert cli_utils.graphql_error_message(error) is None

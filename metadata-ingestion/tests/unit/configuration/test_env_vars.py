import logging
import os
from typing import Optional
from unittest.mock import patch

import pytest

from datahub.configuration.env_vars import (
    LookupVersion,
    _warn_unrecognized_lookup_version,
    get_configured_lookup_version,
    get_debug,
    get_rest_sink_default_tcp_keepalive,
    get_sql_agg_max_queries_per_downstream,
    is_ci,
)


def test_is_ci_with_ci_true():
    """Test that is_ci() returns True when CI=true"""
    with patch.dict(os.environ, {"CI": "true"}, clear=False):
        assert is_ci() is True


def test_is_ci_with_ci_1():
    """Test that is_ci() returns True when CI=1"""
    with patch.dict(os.environ, {"CI": "1"}, clear=False):
        assert is_ci() is True


def test_is_ci_with_ci_yes():
    """Test that is_ci() returns True when CI=yes"""
    with patch.dict(os.environ, {"CI": "yes"}, clear=False):
        assert is_ci() is True


def test_is_ci_with_ci_mixed_case():
    """Test that is_ci() handles mixed case (CI=True, CI=YES)"""
    with patch.dict(os.environ, {"CI": "True"}, clear=False):
        assert is_ci() is True

    with patch.dict(os.environ, {"CI": "YES"}, clear=False):
        assert is_ci() is True


def test_is_ci_with_github_actions():
    """Test that is_ci() returns True when GITHUB_ACTIONS=true"""
    with patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}, clear=True):
        assert is_ci() is True


def test_is_ci_with_github_actions_fallback():
    """Test that is_ci() falls back to GITHUB_ACTIONS when CI is not truthy"""
    with patch.dict(os.environ, {"CI": "false", "GITHUB_ACTIONS": "true"}, clear=True):
        assert is_ci() is True


def test_is_ci_false_when_no_indicators():
    """Test that is_ci() returns False when no CI indicators are present"""
    with patch.dict(os.environ, {}, clear=True):
        assert is_ci() is False


def test_is_ci_false_with_invalid_ci_value():
    """Test that is_ci() returns False when CI has non-truthy value"""
    with patch.dict(os.environ, {"CI": "false"}, clear=True):
        assert is_ci() is False

    with patch.dict(os.environ, {"CI": "0"}, clear=True):
        assert is_ci() is False

    with patch.dict(os.environ, {"CI": "no"}, clear=True):
        assert is_ci() is False


def test_is_ci_false_with_github_actions_not_true():
    """Test that is_ci() returns False when GITHUB_ACTIONS is set but not 'true'"""
    with patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}, clear=True):
        assert is_ci() is False

    with patch.dict(os.environ, {"GITHUB_ACTIONS": "1"}, clear=True):
        assert is_ci() is False


def test_is_ci_with_empty_ci_value():
    """Test that is_ci() returns False when CI is empty string"""
    with patch.dict(os.environ, {"CI": ""}, clear=True):
        assert is_ci() is False


def test_is_ci_with_ci_and_github_actions_both_true():
    """Test that is_ci() returns True when both CI and GITHUB_ACTIONS are true"""
    with patch.dict(os.environ, {"CI": "true", "GITHUB_ACTIONS": "true"}, clear=True):
        assert is_ci() is True


def test_get_rest_sink_default_tcp_keepalive() -> None:
    """Only the literal string 'true' (case-insensitive) enables the default."""
    with patch.dict(
        os.environ, {"DATAHUB_REST_SINK_DEFAULT_TCP_KEEPALIVE": "true"}, clear=True
    ):
        assert get_rest_sink_default_tcp_keepalive() is True
    with patch.dict(
        os.environ, {"DATAHUB_REST_SINK_DEFAULT_TCP_KEEPALIVE": "1"}, clear=True
    ):
        assert get_rest_sink_default_tcp_keepalive() is False
    with patch.dict(os.environ, {}, clear=True):
        assert get_rest_sink_default_tcp_keepalive() is False


def test_get_sql_agg_max_queries_per_downstream() -> None:
    var = "DATAHUB_SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM"
    with patch.dict(os.environ, {}, clear=True):
        assert get_sql_agg_max_queries_per_downstream() == 0
    with patch.dict(os.environ, {var: "5000"}, clear=True):
        assert get_sql_agg_max_queries_per_downstream() == 5000
    with patch.dict(os.environ, {var: "-1"}, clear=True), pytest.raises(ValueError):
        get_sql_agg_max_queries_per_downstream()


@pytest.mark.parametrize(
    "value, expected",
    [("true", True), ("1", True), ("TRUE", True), ("false", False), ("0", False)],
)
def test_get_debug(value: str, expected: bool) -> None:
    with patch.dict(os.environ, {"DATAHUB_DEBUG": value}, clear=True):
        assert get_debug() is expected
    with patch.dict(os.environ, {}, clear=True):
        assert get_debug() is False


@pytest.mark.parametrize(
    "value, version",
    [
        (None, "v1"),
        ("", "v1"),
        ("false", "v1"),
        ("TRUE", "v2"),
        ("Shadow", "shadow"),
    ],
)
def test_get_configured_lookup_version(
    value: Optional[str], version: LookupVersion
) -> None:
    env = {} if value is None else {"DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2": value}
    with patch.dict(os.environ, env, clear=True):
        assert get_configured_lookup_version() == version


@pytest.mark.parametrize("value", ["on", "1", "shadoww"])
def test_get_configured_lookup_version_warns_and_runs_v1_on_other_values(
    value: str, caplog: pytest.LogCaptureFixture
) -> None:
    _warn_unrecognized_lookup_version.cache_clear()
    with (
        patch.dict(
            os.environ, {"DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2": value}, clear=True
        ),
        caplog.at_level(logging.WARNING),
    ):
        for _ in range(3):
            assert get_configured_lookup_version() == "v1"
    assert caplog.text.count("DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2") == 1

import logging
from typing import Dict, Optional

import pytest

from datahub.executor.common.env_config import (
    RecordedSetting,
    env_to_bool,
    env_to_float,
    env_to_int,
    recorded_bool,
    recorded_float,
    recorded_int,
)

VAR = "DATAHUB_TEST_ENV_CONFIG_VAR"
LOGGER = "datahub.executor.common.env_config"


@pytest.fixture(autouse=True)
def _unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(VAR, raising=False)


@pytest.mark.parametrize("raw", [None, "", "  "])
@pytest.mark.parametrize("default", [True, False])
def test_env_to_bool_falls_back_quietly_when_unset_or_empty(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    raw: Optional[str],
    default: bool,
) -> None:
    if raw is not None:
        monkeypatch.setenv(VAR, raw)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert env_to_bool(VAR, default) is default
    assert not caplog.records


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("true", True),
        (" TRUE ", True),
        ("1", True),
        ("false", False),
        ("False", False),
        ("0", False),
    ],
)
def test_env_to_bool_reads_true_and_false(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    raw: str,
    expected: bool,
) -> None:
    monkeypatch.setenv(VAR, raw)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert env_to_bool(VAR, not expected) is expected
    assert not caplog.records


@pytest.mark.parametrize("raw", ["yes", "no", "on", "off", "ture"])
@pytest.mark.parametrize("default", [True, False])
def test_env_to_bool_warns_and_falls_back_on_other_values(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    raw: str,
    default: bool,
) -> None:
    monkeypatch.setenv(VAR, raw)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert env_to_bool(VAR, default) is default
    assert VAR in caplog.text


@pytest.mark.parametrize("raw, expected", [("25", 25), (" 5 ", 5), ("0", 0)])
def test_env_to_int_parses_digits(
    monkeypatch: pytest.MonkeyPatch, raw: str, expected: int
) -> None:
    monkeypatch.setenv(VAR, raw)
    assert env_to_int(VAR, 4) == expected


@pytest.mark.parametrize("raw", [None, "", "  "])
def test_env_to_int_falls_back_quietly_when_unset_or_empty(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    raw: Optional[str],
) -> None:
    if raw is not None:
        monkeypatch.setenv(VAR, raw)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert env_to_int(VAR, 4) == 4
    assert not caplog.records


@pytest.mark.parametrize(
    "raw", ["-1", "+5", "5_000", "abc", "5.0", "1e3", "²", "٥", "9" * 5000]
)
def test_env_to_int_warns_and_falls_back_on_other_values(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, raw: str
) -> None:
    monkeypatch.setenv(VAR, raw)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert env_to_int(VAR, 4) == 4
    assert VAR in caplog.text


@pytest.mark.parametrize(
    "raw, expected",
    [(" 0.3 ", 0.3), ("-1.5", -1.5), ("1e-3", 0.001), ("1_000.5", 1000.5), (".5", 0.5)],
)
def test_env_to_float_parses_floats(
    monkeypatch: pytest.MonkeyPatch, raw: str, expected: float
) -> None:
    monkeypatch.setenv(VAR, raw)
    assert env_to_float(VAR, 0.0) == expected


@pytest.mark.parametrize("raw", [None, "", "  "])
def test_env_to_float_falls_back_quietly_when_unset_or_empty(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    raw: Optional[str],
) -> None:
    if raw is not None:
        monkeypatch.setenv(VAR, raw)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert env_to_float(VAR, 0.5) == 0.5
    assert not caplog.records


@pytest.mark.parametrize("raw", ["not-a-number", "1,5", "nan", "inf", "-inf"])
def test_env_to_float_warns_and_falls_back_on_other_values(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, raw: str
) -> None:
    monkeypatch.setenv(VAR, raw)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert env_to_float(VAR, 0.25) == 0.25
    assert VAR in caplog.text


def test_recorded_helpers_record_the_parsed_value_into_the_given_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first: Dict[str, RecordedSetting] = {}
    second: Dict[str, RecordedSetting] = {}
    monkeypatch.setenv("DATAHUB_TEST_RECORDED_INT", "-1")
    monkeypatch.setenv("DATAHUB_TEST_RECORDED_BOOL", "false")
    monkeypatch.setenv("DATAHUB_TEST_RECORDED_FLOAT", "not-a-number")

    assert recorded_int(first, "DATAHUB_TEST_RECORDED_INT", 4) == 4
    assert recorded_bool(first, "DATAHUB_TEST_RECORDED_BOOL", True) is False
    assert recorded_float(second, "DATAHUB_TEST_RECORDED_FLOAT", 1800.0) == 1800.0

    assert first == {
        "DATAHUB_TEST_RECORDED_INT": RecordedSetting(
            env_name="DATAHUB_TEST_RECORDED_INT", value=4, default=4
        ),
        "DATAHUB_TEST_RECORDED_BOOL": RecordedSetting(
            env_name="DATAHUB_TEST_RECORDED_BOOL", value=False, default=True
        ),
    }
    assert second == {
        "DATAHUB_TEST_RECORDED_FLOAT": RecordedSetting(
            env_name="DATAHUB_TEST_RECORDED_FLOAT", value=1800.0, default=1800.0
        ),
    }

"""Tests for the connector-registry platform loader and validator.

The loader must fail open: every way the registry can be missing or reshaped has to
yield None (validation skipped), never an exception or an empty set, either of which
would break every recipe that configures a platform.
"""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from datahub.ingestion.source.common import data_platforms


@pytest.fixture(autouse=True)
def _clear_cache() -> Iterator[None]:
    data_platforms.get_known_data_platforms.cache_clear()
    yield
    data_platforms.get_known_data_platforms.cache_clear()


def _use_registry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, content: Any
) -> None:
    (tmp_path / "datahub.json").write_text(
        content if isinstance(content, str) else json.dumps(content)
    )
    monkeypatch.setattr(data_platforms.resources, "files", lambda _pkg: tmp_path)


def test_platform_ids_are_read_from_the_registry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _use_registry(
        monkeypatch,
        tmp_path,
        {
            "plugin_details": {
                "snowflake": {"platform_id": "snowflake"},
                "snowflake-queries": {"platform_id": "snowflake"},
                "s3": {"platform_id": "s3"},
                "no-platform": {"classname": "x"},
            }
        },
    )

    assert data_platforms.get_known_data_platforms() == frozenset({"snowflake", "s3"})


def test_an_unreadable_registry_skips_validation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # No datahub.json written: the read fails, as on installs that omit the file.
    monkeypatch.setattr(data_platforms.resources, "files", lambda _pkg: tmp_path)

    assert data_platforms.get_known_data_platforms() is None


@pytest.mark.parametrize(
    "content",
    [
        "not json",
        {},
        {"plugin_details": {}},
        [],
        {"plugin_details": []},
        {"plugin_details": {"snowflake": "snowflake"}},
        {"plugin_details": {"snowflake": {"platform_id": ["snowflake"]}}},
    ],
)
def test_an_empty_or_reshaped_registry_skips_validation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, content: Any
) -> None:
    _use_registry(monkeypatch, tmp_path, content)

    assert data_platforms.get_known_data_platforms() is None


def test_an_unknown_platform_is_rejected_with_suggestions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        data_platforms, "get_known_data_platforms", lambda: frozenset({"snowflake"})
    )

    with pytest.raises(ValueError, match="Unknown DataHub platform.*snowflake"):
        data_platforms.validate_known_data_platform("snowflke")
    assert data_platforms.validate_known_data_platform("snowflake") == "snowflake"


def test_any_platform_passes_when_the_registry_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(data_platforms, "get_known_data_platforms", lambda: None)

    assert data_platforms.validate_known_data_platform("anything") == "anything"

from typing import Any, Mapping

import pytest

from datahub_core_mcp_tools.gms_server_info import (
    GmsServerInfo,
    GmsServerInfoCache,
    GmsServerInfoUnavailableError,
)


def _config(version: str | None, server_env: str | None = "core") -> dict[str, Any]:
    return {
        "versions": {"acryldata/datahub": {"version": version}},
        "datahub": {"serverEnv": server_env},
    }


@pytest.mark.parametrize(
    ("version", "server_env", "parsed", "is_cloud"),
    [
        ("v1.7.0", "core", (1, 7, 0, 0), False),
        ("v1.8.0rc2", "core", (1, 8, 0, 0), False),
        ("v0.3.16.1", "cloud", (0, 3, 16, 1), True),
        # Local and unreleased builds report a placeholder instead of a release.
        ("v0.0.0-dev", "core", None, False),
        (None, None, None, False),
        ("not-a-version", "core", None, False),
    ],
)
def test_from_config(
    version: str | None,
    server_env: str | None,
    parsed: tuple[int, int, int, int] | None,
    is_cloud: bool,
) -> None:
    info = GmsServerInfo.from_config(_config(version, server_env))

    assert info.parsed_version == parsed
    assert info.is_cloud == is_cloud


def test_server_type() -> None:
    config = {
        **_config("v1.9.0"),
        "datahub": {"serverEnv": "core", "serverType": "quickstart"},
    }

    assert GmsServerInfo.from_config(config).server_type == "quickstart"
    assert GmsServerInfo.from_config(_config("v1.9.0")).server_type is None


def test_from_empty_config() -> None:
    info = GmsServerInfo.from_config({})

    assert info == GmsServerInfo(version=None, server_env=None, auth_enabled=None)


@pytest.mark.parametrize(
    ("authentication", "expected"),
    [({"enabled": True}, True), ({"enabled": False}, False), ({}, None), (None, None)],
)
def test_auth_enabled(authentication: object, expected: bool | None) -> None:
    config = {**_config("v1.9.0"), "authentication": authentication}

    assert GmsServerInfo.from_config(config).auth_enabled is expected


@pytest.mark.parametrize(
    ("mcp_server", "expected"),
    [({"enabled": True}, True), ({"enabled": False}, False), ({}, None), (None, None)],
)
def test_mcp_server_enabled(mcp_server: object, expected: bool | None) -> None:
    config = {**_config("v1.9.0"), "mcpServer": mcp_server}

    assert GmsServerInfo.from_config(config).mcp_server_enabled is expected


@pytest.mark.parametrize(
    ("entity_versioning", "expected"),
    [({"enabled": True}, True), ({"enabled": False}, False), ({}, None), (None, None)],
)
def test_entity_versioning_enabled(
    entity_versioning: object, expected: bool | None
) -> None:
    config = {**_config("v1.9.0"), "entityVersioning": entity_versioning}

    assert GmsServerInfo.from_config(config).entity_versioning_enabled is expected


class _FakeGms:
    def __init__(self) -> None:
        self.now = 0.0
        self.calls: list[str] = []
        self.version = "v1.7.0"
        self.error: Exception | None = None

    def fetch(self, url: str) -> Mapping[str, Any]:
        self.calls.append(url)
        if self.error:
            raise self.error
        return _config(self.version)


@pytest.fixture
def gms() -> _FakeGms:
    return _FakeGms()


@pytest.fixture
def cache(gms: _FakeGms) -> GmsServerInfoCache:
    return GmsServerInfoCache(
        ttl_seconds=60, fetch_config=gms.fetch, clock=lambda: gms.now
    )


def test_cached_per_url_for_the_ttl(gms: _FakeGms, cache: GmsServerInfoCache) -> None:
    assert cache.get("http://gms:8080/").version == "v1.7.0"
    gms.version = "v1.8.0"
    gms.now = 59

    assert cache.get("http://gms:8080").version == "v1.7.0"
    assert cache.get("http://other:8080").version == "v1.8.0"
    assert gms.calls == ["http://gms:8080", "http://other:8080"]

    gms.now = 61
    assert cache.get("http://gms:8080").version == "v1.8.0"


def test_failures_propagate_and_are_retried_after_a_short_window(
    gms: _FakeGms, cache: GmsServerInfoCache
) -> None:
    gms.error = ConnectionError("GMS is down")
    with pytest.raises(ConnectionError):
        cache.get("http://gms:8080")

    # Within the window, callers fail at once without asking GMS again.
    gms.error = None
    gms.now = 4
    with pytest.raises(GmsServerInfoUnavailableError):
        cache.get("http://gms:8080")
    assert len(gms.calls) == 1

    gms.now = 6
    assert cache.get("http://gms:8080").version == "v1.7.0"
    assert len(gms.calls) == 2


def test_caches_are_independent(gms: _FakeGms) -> None:
    first = GmsServerInfoCache(fetch_config=gms.fetch, clock=lambda: gms.now)
    second = GmsServerInfoCache(fetch_config=gms.fetch, clock=lambda: gms.now)

    first.get("http://gms:8080")
    second.get("http://gms:8080")

    assert len(gms.calls) == 2

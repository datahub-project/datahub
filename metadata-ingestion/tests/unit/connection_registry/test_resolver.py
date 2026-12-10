from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    make_connection_key,
)
from datahub.ingestion.connection_registry.resolver import (
    NOT_SHOWN,
    PlatformInstanceRegistryReport,
    PlatformInstanceResolver,
)


def _entry(
    platform: str,
    connection: str,
    instance: Optional[str],
    env: Optional[str] = "PROD",
) -> Dict[str, Any]:
    key = make_connection_key(connection, platform=platform)
    assert key is not None
    return {"platform": platform, "key": key.id, "instance": instance, "env": env}


def _resolver(
    entries: List[Dict[str, Any]], registry_overrides_config: bool = False
) -> PlatformInstanceResolver:
    return PlatformInstanceResolver.from_snapshot(
        {"normalizerVersion": 1, "entries": entries},
        registry_overrides_config=registry_overrides_config,
    )


def test_tableau_host_resolves_to_snowflake_connector_claim() -> None:
    # The Snowflake connector claimed the account it connects to by account id; Tableau
    # only sees the URL host.
    resolver = _resolver([_entry("snowflake", "ACME_PROD", "prod_a")])

    res = resolver.resolve("snowflake", "acme-prod.snowflakecomputing.com")

    assert res.resolved and res.instance == "prod_a"
    assert resolver.report.resolved_from_registry == 1


def test_a_connection_not_shown_resolves_but_reports_a_placeholder() -> None:
    resolver = _resolver([_entry("postgres", "db.example.com", "pg_a")])

    found = resolver.resolve("postgres", "db.example.com", shown=False)
    resolver.resolve("postgres", "db.example.com", configured_instance="x", shown=False)
    resolver.resolve("postgres", "other.example.com", shown=False)

    assert found.resolved and found.instance == "pg_a"
    reported = repr((resolver.report.drift, resolver.report.unresolved_namespaces))
    assert "example.com" not in reported
    assert list(resolver.report.unresolved_namespaces) == [NOT_SHOWN]
    assert len(resolver.report.drift) == 1


def test_claim_without_instance_is_a_hit() -> None:
    resolver = _resolver([_entry("snowflake", "acme-prod", None)])

    res = resolver.resolve("snowflake", "acme-prod.snowflakecomputing.com")

    assert res.resolved and res.instance is None


def test_configured_instance_wins_and_disagreement_is_drift() -> None:
    resolver = _resolver([_entry("snowflake", "acme-prod", "prod_a")])

    res = resolver.resolve("snowflake", "acme-prod", configured_instance="legacy")

    assert res.instance == "legacy"
    assert len(resolver.report.drift) == 1
    assert resolver.report.resolved_from_registry == 0


def test_registry_overrides_config_when_opted_in() -> None:
    resolver = _resolver(
        [_entry("snowflake", "acme-prod", "prod_a")], registry_overrides_config=True
    )

    assert resolver.resolve(
        "snowflake", "acme-prod", configured_instance="legacy"
    ).instance == ("prod_a")


def test_miss_is_reported_and_unresolved() -> None:
    resolver = _resolver([])

    res = resolver.resolve("postgres", "pg-replica.internal:5432")

    assert not res.resolved
    assert resolver.report.unresolved == 1
    assert (
        "postgres://pg-replica.internal:5432" in resolver.report.unresolved_namespaces
    )


def test_env_from_claim_only_replaces_a_default_env() -> None:
    resolver = _resolver([_entry("snowflake", "acme-prod", "prod_a", env="DEV")])
    res = resolver.resolve("snowflake", "acme-prod")

    assert res.env_or("PROD", env_is_default=True) == "DEV"
    assert res.env_or("PROD", env_is_default=False) == "PROD"


def test_from_graph_fails_open() -> None:
    graph = MagicMock()
    graph.get_platform_instance_snapshot.side_effect = RuntimeError("boom")
    report = PlatformInstanceRegistryReport()

    resolver = PlatformInstanceResolver.from_graph(graph, report=report)

    assert not resolver.resolve("snowflake", "acme-prod").resolved
    assert report.snapshot_error == "boom"


def test_from_graph_handles_server_without_registry() -> None:
    graph = MagicMock()
    graph.get_platform_instance_snapshot.return_value = None

    resolver = PlatformInstanceResolver.from_graph(graph)

    assert not resolver.report.snapshot_loaded
    assert not resolver.resolve("snowflake", "acme-prod").resolved


def test_normalizer_version_mismatch_is_reported() -> None:
    report = PlatformInstanceRegistryReport()

    PlatformInstanceResolver.from_snapshot(
        {"normalizerVersion": NORMALIZER_VERSION + 1, "entries": []}, report
    )

    assert report.normalizer_version_mismatch is not None


def test_snapshot_with_hidden_claims_is_reported() -> None:
    resolver = PlatformInstanceResolver.from_snapshot(
        {"normalizerVersion": NORMALIZER_VERSION, "entries": [], "complete": False}
    )

    assert not resolver.report.snapshot_complete

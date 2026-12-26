import json
import logging
from pathlib import Path
from typing import List, Optional, Tuple
from unittest.mock import MagicMock

import pytest

from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.connection_registry.config import (
    PlatformInstanceRegistryConsumerConfigMixin,
)
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    make_connection_key,
)
from datahub.ingestion.connection_registry.resolver import (
    NOT_DATABASE_SERVERS,
    PlatformInstanceRegistryReport,
    PlatformInstanceResolver,
)
from datahub.ingestion.graph.client import (
    PlatformInstanceSnapshotConflicted,
    PlatformInstanceSnapshotEntry,
)


def _entry(
    platform: str,
    connection: str,
    instance: Optional[str],
    env: Optional[str] = "PROD",
) -> PlatformInstanceSnapshotEntry:
    key = make_connection_key(connection, platform=platform)
    assert key is not None
    return {"platform": platform, "key": key.id, "instance": instance, "env": env}


def _resolver(
    entries: List[PlatformInstanceSnapshotEntry],
    registry_overrides_config: bool = False,
) -> PlatformInstanceResolver:
    return PlatformInstanceResolver.from_snapshot(
        {"normalizerVersion": 1, "entries": entries},
        registry_overrides_config=registry_overrides_config,
    )


def test_tableau_host_resolves_to_snowflake_connector_claim() -> None:
    # The Snowflake connector claimed the account it connects to by account id; Tableau
    # only sees the URL host.
    resolver = _resolver([_entry("snowflake", "ACME_PROD", "prod_a")])

    res = resolver.resolve("snowflake", "acme-prod.snowflakecomputing.com", label="c")

    assert res.resolved and res.instance == "prod_a"
    assert resolver.report.resolved_from_registry == 1


def test_reports_name_a_connection_by_its_label_alone() -> None:
    resolver = _resolver([_entry("postgres", "db.example.com", "pg_a")])

    found = resolver.resolve("postgres", "db.example.com", label="server a")
    resolver.resolve(
        "postgres", "db.example.com", configured_instance="x", label="server a"
    )
    resolver.resolve("postgres", "other.example.com", label="server b")

    assert found.resolved and found.instance == "pg_a"
    reported = repr((resolver.report.drift, resolver.report.unresolved_connections))
    assert "example.com" not in reported
    assert list(resolver.report.unresolved_connections) == ["server b"]
    assert [m.split(":", 1)[0] for m in resolver.report.drift] == ["server a"]


def test_claim_without_instance_is_a_hit() -> None:
    resolver = _resolver([_entry("snowflake", "acme-prod", None)])

    res = resolver.resolve("snowflake", "acme-prod.snowflakecomputing.com", label="c")

    assert res.resolved and res.instance is None


def test_configured_instance_wins_and_disagreement_is_drift() -> None:
    resolver = _resolver([_entry("snowflake", "acme-prod", "prod_a")])

    res = resolver.resolve(
        "snowflake", "acme-prod", configured_instance="legacy", label="c"
    )

    assert res.instance == "legacy"
    assert len(resolver.report.drift) == 1
    assert resolver.report.resolved_from_registry == 0


def test_a_conflicted_connection_is_raised_once_as_a_warning() -> None:
    key = make_connection_key("pg.internal:5432", platform="postgres")
    assert key is not None
    source_report = SourceReport()
    resolver = PlatformInstanceResolver.from_snapshot(
        {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [],
            "conflicted": [
                {
                    "platform": "postgres",
                    "key": key.id,
                    "dispute": "analytics uses pg_c; reporting uses no instance",
                }
            ],
        },
        source_report=source_report,
    )

    # Tableau and LookML skip the registry when nothing can resolve; a claim that is
    # off must still be looked up so the run can say why.
    assert resolver.has_claims
    for label in ("orders view", "invoices view"):
        resolver.resolve("postgres", "pg.internal:5432", label=label)

    # Whoever owns this lineage sees why, once per server.
    [warning] = list(source_report.warnings)
    assert warning.title == "Platform instance not resolved: recipes disagree"
    assert resolver.report.conflicted == 2


def test_a_disputed_connection_is_noted_once_as_info_and_still_resolves(
    caplog: pytest.LogCaptureFixture,
) -> None:
    key = make_connection_key("pg.internal:5432", platform="postgres")
    assert key is not None
    source_report = SourceReport()
    resolver = PlatformInstanceResolver.from_snapshot(
        {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [
                {
                    "platform": "postgres",
                    "key": key.id,
                    "instance": "billing_prod",
                    "state": "ACTIVE",
                    "dispute": "finance uses finance_prod",
                }
            ],
        },
        source_report=source_report,
    )

    caplog.set_level(logging.INFO)
    results = [
        resolver.resolve("postgres", "pg.internal:5432", label=label)
        for label in ("orders view", "invoices view")
    ]

    assert all(r.instance == "billing_prod" for r in results)
    # Not a warning: lineage resolved. Noted once per server for whoever owns it.
    assert list(source_report.warnings) == []
    [note] = list(source_report.infos)
    assert note.title == "Platform instance resolved while recipes disagree"
    assert resolver.report.resolved_disputed == 2
    # Kept in the report, not logged: a run can note many servers.
    assert note.title not in caplog.text


def test_drift_is_raised_once_as_a_warning_on_the_source_report() -> None:
    source_report = SourceReport()
    resolver = PlatformInstanceResolver.from_snapshot(
        {"entries": [_entry("snowflake", "acme-prod", "prod_a")]},
        source_report=source_report,
    )

    for _ in range(2):
        resolver.resolve(
            "snowflake", "acme-prod", configured_instance="legacy", label="c"
        )

    [warning] = list(source_report.warnings)
    assert len(warning.context) == 1


def test_registry_overrides_config_when_opted_in() -> None:
    resolver = _resolver(
        [_entry("snowflake", "acme-prod", "prod_a")], registry_overrides_config=True
    )

    assert resolver.resolve(
        "snowflake", "acme-prod", configured_instance="legacy", label="c"
    ).instance == ("prod_a")


def test_miss_is_reported_and_unresolved() -> None:
    resolver = _resolver([])

    res = resolver.resolve("postgres", "pg-replica.internal:5432", label="c")

    assert not res.resolved
    assert resolver.report.unresolved == 1
    assert list(resolver.report.unresolved_connections) == ["c"]


def test_a_conflicted_claim_is_reported_with_who_uses_which_instance() -> None:
    key = make_connection_key("pg.internal:5432", platform="postgres")
    assert key is not None
    resolver = PlatformInstanceResolver.from_snapshot(
        {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [],
            "conflicted": [
                {
                    "platform": "postgres",
                    "key": key.id,
                    "dispute": "analytics uses pg_c; reporting uses no instance",
                }
            ],
        }
    )

    res = resolver.resolve("postgres", "pg.internal:5432", label="orders view")

    assert not res.resolved
    # Told apart from a plain miss, and named, so the lineage owner can find the cause.
    assert resolver.report.unresolved == 0
    assert resolver.report.conflicted == 1
    (reported,) = list(resolver.report.conflicted_connections)
    assert reported == "orders view: analytics uses pg_c; reporting uses no instance"


def test_a_disputed_claim_that_still_resolves_says_so() -> None:
    key = make_connection_key("pg.internal:5432", platform="postgres")
    assert key is not None
    resolver = PlatformInstanceResolver.from_snapshot(
        {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [
                {
                    "platform": "postgres",
                    "key": key.id,
                    "instance": "billing_prod",
                    "state": "ACTIVE",
                    "dispute": "finance uses finance_prod",
                }
            ],
        }
    )

    res = resolver.resolve("postgres", "pg.internal:5432", label="orders view")

    assert res.resolved and res.instance == "billing_prod"
    assert res.disputed is not None
    # Lineage keeps resolving, but its owner can see the other recipe's tables may not.
    assert resolver.report.resolved_disputed == 1
    (reported,) = list(resolver.report.disputed_connections)
    assert reported == "orders view: finance uses finance_prod"


def test_a_disputed_claim_that_overrides_config_still_says_so() -> None:
    key = make_connection_key("pg.internal:5432", platform="postgres")
    assert key is not None
    source_report = SourceReport()
    resolver = PlatformInstanceResolver.from_snapshot(
        {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [
                {
                    "platform": "postgres",
                    "key": key.id,
                    "instance": "billing_prod",
                    "state": "ACTIVE",
                    "dispute": "finance uses finance_prod",
                }
            ],
        },
        registry_overrides_config=True,
        source_report=source_report,
    )

    res = resolver.resolve(
        "postgres", "pg.internal:5432", "old_name", label="orders view"
    )

    assert res.instance == "billing_prod"
    assert resolver.report.resolved_disputed == 1
    assert [n.title for n in source_report.infos] == [
        "Platform instance resolved while recipes disagree"
    ]


def test_a_platform_that_has_no_keys_is_not_a_miss() -> None:
    # No BigQuery address names a server, so nothing ever claims one.
    resolver = _resolver([])

    assert not resolver.resolve("bigquery", "my-project", label="c").resolved
    assert resolver.report.unresolved == 0
    assert not resolver.report.unresolved_connections


def test_env_from_claim_only_replaces_a_default_env() -> None:
    resolver = _resolver([_entry("snowflake", "acme-prod", "prod_a", env="DEV")])
    res = resolver.resolve("snowflake", "acme-prod", label="c")

    assert res.env_or("PROD", env_is_default=True) == "DEV"
    assert res.env_or("PROD", env_is_default=False) == "PROD"


def test_from_graph_fails_open() -> None:
    graph = MagicMock()
    graph.get_platform_instance_snapshot.side_effect = RuntimeError("boom")
    report = PlatformInstanceRegistryReport()
    source_report = SourceReport()

    resolver = PlatformInstanceResolver.from_graph(
        graph, report=report, source_report=source_report
    )

    assert not resolver.resolve("snowflake", "acme-prod", label="c").resolved
    assert report.snapshot_error == "boom"
    # The run still succeeds, but says why no upstream URN carries a claimed instance.
    assert [w.title for w in source_report.warnings] == [
        "Platform instance registry unavailable"
    ]


def test_from_graph_handles_server_without_registry() -> None:
    graph = MagicMock()
    graph.get_platform_instance_snapshot.return_value = None

    resolver = PlatformInstanceResolver.from_graph(graph)

    assert not resolver.report.snapshot_loaded
    assert not resolver.resolve("snowflake", "acme-prod", label="c").resolved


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


def test_drift_on_one_server_is_reported_once_whatever_the_label() -> None:
    resolver = _resolver([_entry("postgres", "db.example.com", "pg_a")])

    for label in ("table lineage", "initial sql"):
        resolver.resolve(
            "postgres", "db.example.com", configured_instance="x", label=label
        )

    assert [m.split(":", 1)[0] for m in resolver.report.drift] == ["table lineage"]


def test_claims_keyed_by_another_normalizer_are_counted() -> None:
    entry = _entry("postgres", "db.example.com", "pg_a")
    resolver = PlatformInstanceResolver.from_snapshot(
        {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [
                {**entry, "normalizerVersion": NORMALIZER_VERSION},
                {**entry, "key": "other", "normalizerVersion": NORMALIZER_VERSION + 1},
            ],
        }
    )

    assert resolver.report.claims_from_other_normalizer == 1


def _counts(report: PlatformInstanceRegistryReport) -> Tuple[int, int, int, int]:
    return (
        len(report.drift),
        report.conflicted,
        report.resolved_disputed,
        report.resolved_from_registry,
    )


def _outcome(
    before: Tuple[int, int, int, int], after: Tuple[int, int, int, int]
) -> str:
    """What the resolver reported, in the vectors' terms."""
    changed = [a > b for a, b in zip(after, before, strict=True)]
    for name, grew in zip(
        ["drift", "conflicted", "registryDisputed", "registry"], changed, strict=True
    ):
        if grew:
            return name
    return "miss"


def test_resolution_ladder_matches_the_shared_vectors() -> None:
    # The Java resolver (Spark, the OpenLineage endpoint) reads the same cases, so both
    # build the same URN for a dataset. Claims are keyed under the platform postgres.
    vectors = json.loads(
        (Path(__file__).parent / "namespace_test_vectors.json").read_text()
    )
    for case in vectors["resolutionLadder"]:
        key = make_connection_key("pg.internal:5432", platform="postgres")
        assert key is not None
        claim = case["claim"]
        entries: List[PlatformInstanceSnapshotEntry] = []
        conflicted: List[PlatformInstanceSnapshotConflicted] = []
        if claim is not None:
            entry: PlatformInstanceSnapshotEntry = {
                "platform": "postgres",
                "key": key.id,
                "instance": claim["instance"],
                "env": claim["env"],
            }
            if claim["disputed"]:
                entry["dispute"] = "other uses pg_other"
            entries.append(entry)
        if case["conflicted"]:
            conflicted.append(
                {
                    "platform": "postgres",
                    "key": key.id,
                    "dispute": "one uses pg_a; other uses pg_other",
                }
            )
        resolver = PlatformInstanceResolver.from_snapshot(
            {
                "normalizerVersion": NORMALIZER_VERSION,
                "entries": entries,
                "conflicted": conflicted,
            }
        )
        before = _counts(resolver.report)

        res = resolver.resolve(
            case["platform"],
            case["namespace"],
            case["configuredInstance"],
            label="dataset",
        )

        expect = case["expect"]
        instance = res.instance if res.resolved else case["configuredInstance"]
        env = res.env_or(case["env"], env_is_default=not case["envExplicit"])
        outcome = _outcome(before, _counts(resolver.report))
        if outcome == "miss" and case["configuredInstance"] is not None:
            outcome = "configured"
        assert (instance, env, outcome) == (
            expect["instance"],
            expect["env"],
            expect["outcome"],
        ), case["name"]


def test_server_lists_resolve_as_the_shared_vectors_say() -> None:
    # PlatformInstanceRegistryTest in the OpenLineage converter reads these cases too.
    cases = json.loads(
        (Path(__file__).parent / "namespace_test_vectors.json").read_text()
    )["serverLists"]
    assert cases
    for case in cases:
        entries: List[PlatformInstanceSnapshotEntry] = []
        for namespace, claim in case["claims"].items():
            entry = _entry("kafka", namespace, claim["instance"], claim["env"])
            if claim["dispute"]:
                entry["dispute"] = claim["dispute"]
            entries.append(entry)
        conflicted: List[PlatformInstanceSnapshotConflicted] = []
        for namespace in case["conflicted"]:
            off = make_connection_key(namespace, platform="kafka")
            assert off is not None
            conflicted.append(
                {"platform": "kafka", "key": off.id, "dispute": "recipes disagree"}
            )
        resolver = PlatformInstanceResolver.from_snapshot(
            {
                "normalizerVersion": NORMALIZER_VERSION,
                "entries": entries,
                "conflicted": conflicted,
                "complete": case.get("complete", True),
            }
        )

        found = resolver.resolve("kafka", case["list"], label="orders topic")

        expect = case["expect"]
        assert found.resolved == (expect is not None), case["name"]
        if expect is not None:
            assert (found.instance, found.env) == (
                expect["instance"],
                expect["env"],
            ), case["name"]
        assert bool(resolver.report.conflicted) == bool(case["conflicted"]), case[
            "name"
        ]


def test_the_golden_snapshot_parses_as_the_java_client_parses_it() -> None:
    # The same block pins SnapshotPlatformInstanceRegistry in the OpenLineage converter.
    vectors = json.loads(
        (Path(__file__).parent / "namespace_test_vectors.json").read_text()
    )["snapshotParsing"]
    snapshot = vectors["snapshot"]
    for raw in snapshot["entries"] + snapshot["conflicted"]:
        if "namespace" in raw:
            raw_key = make_connection_key(raw.pop("namespace"))
            assert raw_key is not None
            raw["key"] = raw_key.id
    resolver = PlatformInstanceResolver.from_snapshot(snapshot)

    for case in vectors["expect"]:
        key = make_connection_key(case["namespace"])
        assert key is not None, case
        found = resolver.lookup(key)
        assert found.resolved == case["resolves"], case
        if case["resolves"]:
            assert (found.instance, found.env) == (case["instance"], case["env"]), case
            assert (found.disputed is not None) == case["disputed"], case
        else:
            before = resolver.report.conflicted
            resolver.resolve(key.platform, case["namespace"], label="golden")
            assert (resolver.report.conflicted > before) == case["conflicted"], case


def test_a_broker_list_resolves_through_the_brokers_its_cluster_claimed() -> None:
    # The Kafka source claims each broker it bootstraps from, not the list a client
    # names; the Java client resolves the same way.
    resolver = _resolver(
        [
            _entry("kafka", "kafka://b1.internal:9092", "kafka_core"),
            _entry("kafka", "kafka://b2.internal:9092", "kafka_core"),
        ]
    )
    key = make_connection_key("kafka://b2.internal:9092,b3.internal:9092")
    assert key is not None

    found = resolver.lookup(key)

    assert (found.resolved, found.instance) == (True, "kafka_core")


def test_a_broker_list_whose_brokers_disagree_does_not_resolve() -> None:
    resolver = _resolver(
        [
            _entry("kafka", "kafka://b1.internal:9092", "kafka_core"),
            _entry("kafka", "kafka://b2.internal:9092", "kafka_edge"),
        ]
    )
    key = make_connection_key("kafka://b1.internal:9092,b2.internal:9092")
    assert key is not None

    assert not resolver.lookup(key).resolved


@pytest.mark.parametrize("conflicted", ["kafka://b2.internal:9092", "list"])
def test_a_broker_list_with_a_conflicted_broker_does_not_resolve(
    conflicted: str,
) -> None:
    # Recipes disagree on one broker, or on the list itself, so the cluster's
    # instance is not settled; the Java client resolves the same way.
    namespace = "kafka://b1.internal:9092,b2.internal:9092"
    conflicted_key = make_connection_key(
        namespace if conflicted == "list" else conflicted, platform="kafka"
    )
    assert conflicted_key is not None
    source_report = SourceReport()
    resolver = PlatformInstanceResolver.from_snapshot(
        {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [_entry("kafka", "kafka://b1.internal:9092", "kafka_core")],
            "conflicted": [
                {
                    "platform": "kafka",
                    "key": conflicted_key.id,
                    "dispute": "events uses kafka_core; audit uses kafka_audit",
                }
            ],
        },
        source_report=source_report,
    )

    found = resolver.resolve("kafka", namespace, label="orders topic")

    assert not found.resolved
    assert resolver.report.conflicted == 1


class _ConsumerConfig(PlatformInstanceRegistryConsumerConfigMixin):
    pass


def _graph_serving(*entries: PlatformInstanceSnapshotEntry) -> MagicMock:
    graph = MagicMock()
    graph.get_platform_instance_snapshot.return_value = {
        "normalizerVersion": NORMALIZER_VERSION,
        "entries": list(entries),
    }
    return graph


def test_a_consumer_with_only_streaming_or_storage_claims_skips_the_registry() -> None:
    # Tableau and LookML resolve database servers. A Kafka claim alone must not make
    # Tableau run the extra Metadata API query that resolution needs.
    graph = _graph_serving(_entry("kafka", "kafka://b1.internal:9092", "kafka_core"))

    resolver = PlatformInstanceResolver.for_consumer(
        graph,
        _ConsumerConfig(),
        PlatformInstanceRegistryReport(),
        ignore_platforms=NOT_DATABASE_SERVERS,
    )

    assert resolver is None


def test_a_consumer_sees_every_claim_unless_it_ignores_the_platform() -> None:
    # A consumer that reads topics or files, unlike Tableau and LookML, needs these.
    graph = _graph_serving(_entry("kafka", "kafka://b1.internal:9092", "kafka_core"))

    resolver = PlatformInstanceResolver.for_consumer(
        graph, _ConsumerConfig(), PlatformInstanceRegistryReport()
    )

    assert resolver is not None
    assert (
        resolver.resolve("kafka", "kafka://b1.internal:9092", label="topic").instance
        == "kafka_core"
    )


def test_a_consumer_with_a_database_claim_resolves() -> None:
    graph = _graph_serving(
        _entry("kafka", "kafka://b1.internal:9092", "kafka_core"),
        _entry("postgres", "pg.internal:5432", "pg_core"),
    )

    resolver = PlatformInstanceResolver.for_consumer(
        graph,
        _ConsumerConfig(),
        PlatformInstanceRegistryReport(),
        ignore_platforms=NOT_DATABASE_SERVERS,
    )

    assert resolver is not None
    assert (
        resolver.resolve("postgres", "pg.internal:5432", label="c").instance
        == "pg_core"
    )

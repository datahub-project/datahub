import json
from typing import Any, Dict, List, Optional, Sequence, Tuple
from unittest.mock import patch

import pytest
import requests
from click.testing import CliRunner

from datahub.cli.platform_instance_cli import platform_instance
from datahub.ingestion.connection_registry.admin import (
    RegistryAdminError,
    list_claims,
    release_pipeline,
    resolve_address,
)
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimListing,
    PlatformInstanceListedClaim,
    PlatformInstanceRunResult,
    PlatformInstanceSnapshot,
)


def _key(address: str) -> ConnectionKey:
    key = make_connection_key(address, platform="postgres")
    assert key is not None
    return key


def _claim(
    address: str,
    instance: Optional[str],
    state: str = "ACTIVE",
    claimed_by: Optional[List[str]] = None,
    resolution: str = "RESOLVES",
    conflicts: Optional[Dict[str, Optional[str]]] = None,
) -> PlatformInstanceListedClaim:
    """A claim as GMS lists it: GMS, not the CLI, decides its resolution."""
    key = _key(address)
    return {
        "urn": key.urn,
        "platform": "postgres",
        "namespace": key.namespace,
        "instance": instance,
        "env": "PROD",
        "state": state,
        "origin": "CONNECTOR",
        "resolution": resolution,
        "claimedBy": claimed_by if claimed_by is not None else ["pipeline-a"],
        "conflicts": [
            {"pipeline": pipeline, "instance": other}
            for pipeline, other in (conflicts or {}).items()
        ],
        "server": ["postgres:sysid:1"],
        "normalizerVersion": NORMALIZER_VERSION,
        "removed": False,
    }


class _FakeGraph:
    """The claim listing and snapshot GMS serves."""

    def __init__(self) -> None:
        self.listed: Dict[str, PlatformInstanceListedClaim] = {}
        self.complete = True
        self.release_error: Optional[requests.HTTPError] = None
        self.snapshot: Optional[PlatformInstanceSnapshot] = {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [],
        }
        # GMS decides a release; a test says what it decided and lists afterwards.
        self.releases: List[Tuple[str, Optional[List[str]]]] = []
        self.release_result: Optional[PlatformInstanceRunResult] = None
        self.after_release: Dict[str, PlatformInstanceListedClaim] = {}

    def add(
        self,
        claim: PlatformInstanceListedClaim,
        removed: bool = False,
        in_snapshot: bool = True,
    ) -> None:
        claim["removed"] = removed
        self.listed[claim["urn"]] = claim
        if in_snapshot and not removed and self.snapshot is not None:
            self.snapshot["entries"].append(
                {
                    "platform": "postgres",
                    "key": _key(claim["namespace"] or "").id,
                    "instance": claim["instance"],
                    "env": claim["env"],
                }
            )

    def list_platform_instance_claims(
        self,
        pipeline: Optional[str] = None,
        platforms: Optional[Sequence[str]] = None,
        include_removed: bool = False,
    ) -> Optional[PlatformInstanceClaimListing]:
        if self.snapshot is None:
            return None
        claims = [
            claim
            for claim in self.listed.values()
            if (include_removed or not claim["removed"])
            and (not platforms or claim["platform"] in platforms)
            and (
                pipeline is None
                or pipeline in claim["claimedBy"]
                or pipeline in [c["pipeline"] for c in claim["conflicts"]]
            )
        ]
        return {
            "claims": claims,
            "normalizerVersion": NORMALIZER_VERSION,
            "complete": self.complete,
        }

    def release_platform_instance_pipeline(
        self,
        pipeline: str,
        connections: Optional[List[str]] = None,
        dry_run: bool = False,
    ) -> Optional[PlatformInstanceRunResult]:
        self.releases.append((pipeline, connections))
        if self.release_error is not None:
            raise self.release_error
        self.listed.update(self.after_release)
        return self.release_result

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]:
        return self.snapshot


def _run(graph: _FakeGraph, *args: str) -> Any:
    with patch(
        "datahub.cli.platform_instance_cli.get_default_graph", return_value=graph
    ):
        return CliRunner().invoke(platform_instance, list(args))


def test_resolve_normalizes_a_jdbc_url_and_reports_the_claimed_instance() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"))

    result = _run(
        graph,
        "resolve",
        "jdbc:postgresql://PG.internal/app?user=etl&password=secret",
        "--format",
        "json",
    )

    assert result.exit_code == 0, result.output
    resolution = json.loads(result.output)
    assert resolution["namespace"] == "postgres://pg.internal:5432"
    assert resolution["key"] == _key("pg.internal:5432").id
    assert resolution["resolved_instance"] == "orders_prod"
    assert "secret" not in result.output


def test_resolve_explains_a_claim_the_snapshot_does_not_have_yet() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"), in_snapshot=False)

    resolution = json.loads(
        _run(
            graph,
            "resolve",
            "pg.internal",
            "--platform",
            "postgres",
            "--format",
            "json",
        ).output
    )

    assert resolution["claim"]["instance"] == "orders_prod"
    assert not resolution["in_snapshot"]
    assert "not in the snapshot yet" in resolution["verdict"]


def test_resolve_reports_a_soft_deleted_claim() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"), removed=True)

    resolution = json.loads(
        _run(
            graph,
            "resolve",
            "pg.internal",
            "--platform",
            "postgres",
            "--format",
            "json",
        ).output
    )

    assert resolution["claim"]["deleted"]
    assert resolution["resolved_instance"] is None
    assert "soft-deleted" in resolution["verdict"]


def test_resolve_without_a_key_fails() -> None:
    result = _run(_FakeGraph(), "resolve", "my-project", "--platform", "bigquery")

    assert result.exit_code == 1


def test_resolve_warns_when_the_server_normalizes_differently() -> None:
    graph = _FakeGraph()
    assert graph.snapshot is not None
    graph.snapshot["normalizerVersion"] = NORMALIZER_VERSION + 1

    result = _run(graph, "resolve", "pg.internal", "--platform", "postgres")

    assert "may not match" in result.output


def test_list_filters_by_state_and_pipeline() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg-a.internal:5432", "a_prod", claimed_by=["pipeline-a"]))
    graph.add(_claim("pg-b.internal:5432", "b_prod", claimed_by=["pipeline-b"]))
    graph.add(
        _claim(
            "pg-old.internal:5432",
            "a_prod",
            state="RETIRED",
            claimed_by=[],
        )
    )

    def namespaces(*args: str) -> List[str]:
        result = _run(graph, "list", "--format", "json", *args)
        assert result.exit_code == 0, result.output
        return [row["namespace"] for row in json.loads(result.output)]

    assert namespaces() == [
        "postgres://pg-a.internal:5432",
        "postgres://pg-b.internal:5432",
        "postgres://pg-old.internal:5432",
    ]
    assert namespaces("--claimed-by", "pipeline-b") == ["postgres://pg-b.internal:5432"]
    assert namespaces("--state", "retired") == ["postgres://pg-old.internal:5432"]
    assert namespaces("--platform", "snowflake") == []


def _conflicted(
    address: str, resolution: str = "CONFLICTED"
) -> PlatformInstanceListedClaim:
    return _claim(
        address,
        "orders_prod",
        claimed_by=["pipeline-a"],
        resolution=resolution,
        conflicts={"pipeline-adhoc": None},
    )


def test_list_shows_and_filters_servers_recipes_disagree_on() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg-a.internal:5432", "a_prod"))
    graph.add(_conflicted("pg-b.internal:5432"), in_snapshot=False)

    [row] = json.loads(_run(graph, "list", "--conflicted", "--format", "json").output)
    by_pipeline = json.loads(
        _run(graph, "list", "--claimed-by", "pipeline-adhoc", "--format", "json").output
    )
    text = _run(graph, "list", "--conflicted").output

    assert row["namespace"] == "postgres://pg-b.internal:5432"
    assert row["conflicted"]
    assert row["conflicts"] == {"pipeline-adhoc": None}
    assert [r["namespace"] for r in by_pipeline] == ["postgres://pg-b.internal:5432"]
    assert "pipeline-adhoc uses no instance" in text


def test_list_shows_a_disputed_claim_that_still_resolves() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432", resolution="RESOLVES_DISPUTED"))

    [row] = json.loads(_run(graph, "list", "--conflicted", "--format", "json").output)
    text = _run(graph, "list", "--conflicted").output

    assert row["disputed"] and not row["conflicted"]
    assert "keeps resolving to orders_prod" in text


def test_resolve_explains_a_server_recipes_disagree_on() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)

    resolution = json.loads(
        _run(
            graph,
            "resolve",
            "pg.internal",
            "--platform",
            "postgres",
            "--format",
            "json",
        ).output
    )

    assert not resolution["in_snapshot"]
    assert "different platform instances" in resolution["verdict"]


def test_resolve_explains_a_withdrawn_claim() -> None:
    graph = _FakeGraph()
    graph.add(
        _claim("pg.internal:5432", None, "WITHDRAWN", resolution="WITHDRAWN"),
        in_snapshot=False,
    )

    resolution = json.loads(
        _run(
            graph,
            "resolve",
            "pg.internal",
            "--platform",
            "postgres",
            "--format",
            "json",
        ).output
    )

    assert resolution["claim"]["resolution"] == "WITHDRAWN"
    assert "dropped its platform instance" in resolution["verdict"]


def _release(graph: _FakeGraph, pipeline: str) -> Any:
    return _run(
        graph,
        "release",
        "pg.internal",
        "--platform",
        "postgres",
        "--pipeline",
        pipeline,
    )


def _server_releases(
    graph: _FakeGraph,
    address: str,
    after: PlatformInstanceListedClaim,
    retired: bool = False,
) -> str:
    """Makes the fake GMS take the pipeline off the claim at ADDRESS, listing AFTER."""
    key = _key(address)
    graph.after_release = {key.urn: after}
    graph.release_result = {
        "claims": [],
        "released": [] if retired else [{"urn": key.urn, "namespace": key.namespace}],
        "retired": [{"urn": key.urn, "namespace": key.namespace}] if retired else [],
        "failed": [],
        "unauthorized": [],
    }
    return key.urn


def test_release_of_a_deleted_recipe_lets_the_server_resolve_again() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    urn = _server_releases(
        graph, "pg.internal:5432", _claim("pg.internal:5432", "orders_prod")
    )

    result = _release(graph, "pipeline-adhoc")

    assert result.exit_code == 0, result.output
    assert graph.releases == [("pipeline-adhoc", [urn])]
    assert "resolve the server again" in result.output


def test_release_of_the_last_claimant_reports_recipes_that_still_disagree() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    after = _claim(
        "pg.internal:5432",
        "orders_prod",
        "RETIRED",
        claimed_by=[],
        resolution="CONFLICTED",
        conflicts={"pipeline-adhoc": None},
    )
    _server_releases(graph, "pg.internal:5432", after, retired=True)

    result = _release(graph, "pipeline-a")

    assert result.exit_code == 0, result.output
    assert "still disagree" in result.output


def test_release_of_a_pipeline_not_on_the_claim_asks_nothing_of_the_server() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"))

    result = _release(graph, "pipeline-other")

    assert result.exit_code == 1
    assert graph.releases == []
    assert "pipeline-a" in result.output


def test_a_release_the_server_refuses_is_an_error() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    urn = _server_releases(graph, "pg.internal:5432", _conflicted("pg.internal:5432"))
    assert graph.release_result is not None
    graph.release_result["released"] = []
    graph.release_result["unauthorized"] = [{"urn": urn, "namespace": None}]

    result = _release(graph, "pipeline-adhoc")

    assert result.exit_code == 1
    assert "not allowed" in result.output


def test_release_without_the_privilege_names_it() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    forbidden = requests.Response()
    forbidden.status_code = 403
    graph.release_error = requests.HTTPError(response=forbidden)

    with pytest.raises(RegistryAdminError, match="Manage Metadata Ingestion"):
        release_pipeline(graph, "pg.internal", "pipeline-adhoc", "postgres")


def test_release_needs_a_server_with_the_registry() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)

    with pytest.raises(RegistryAdminError, match="registry"):
        release_pipeline(graph, "pg.internal", "pipeline-adhoc", "postgres")


def test_list_hides_soft_deleted_claims_unless_asked() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"), removed=True)

    assert json.loads(_run(graph, "list", "--format", "json").output) == []
    [row] = json.loads(
        _run(graph, "list", "--include-deleted", "--format", "json").output
    )
    assert row["deleted"]


def test_list_says_when_the_token_may_not_read_every_claim() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"))
    graph.complete = False

    result = _run(graph, "list", "--format", "json")

    assert result.exit_code == 0, result.output
    assert "may not read every claim" in result.stderr
    assert len(json.loads(result.stdout)) == 1


def test_list_fails_on_a_server_without_the_registry() -> None:
    graph = _FakeGraph()
    graph.snapshot = None

    assert _run(graph, "list").exit_code == 1


# The admin actions called directly, without the CLI.


def test_release_returns_the_claim_before_and_after() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    after = _claim(
        "pg.internal:5432",
        "orders_prod",
        "RETIRED",
        claimed_by=[],
        resolution="CONFLICTED",
        conflicts={"pipeline-adhoc": None},
    )
    _server_releases(graph, "pg.internal:5432", after, retired=True)

    result = release_pipeline(graph, "pg.internal", "pipeline-a", "postgres")

    assert result.before.claimed_by == ["pipeline-a"]
    assert result.before.conflicted
    assert result.after.claimed_by == []
    assert result.after.state == "RETIRED"
    assert result.after.conflicts == {"pipeline-adhoc": None}


def test_admin_errors_write_nothing() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"))

    with pytest.raises(RegistryAdminError, match="pipeline-a"):
        release_pipeline(graph, "pg.internal", "pipeline-other", "postgres")
    with pytest.raises(RegistryAdminError, match="--platform"):
        release_pipeline(graph, "pg.internal", "pipeline-a", None)
    assert graph.releases == []

    graph.snapshot = None
    with pytest.raises(RegistryAdminError):
        list_claims(graph)


def test_an_address_without_a_key_is_a_result_not_an_error() -> None:
    resolution = resolve_address(_FakeGraph(), "my-project", "bigquery")

    assert resolution.key is None
    assert "bigquery" in resolution.verdict

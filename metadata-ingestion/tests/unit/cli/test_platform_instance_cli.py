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
    PlatformInstanceClaimParticipant,
    PlatformInstanceListedClaim,
    PlatformInstanceRunResult,
    PlatformInstanceSnapshot,
)


def _key(address: str) -> ConnectionKey:
    key = make_connection_key(address, platform="postgres")
    assert key is not None
    return key


def _participant(
    pipeline: str, instance: Optional[str], holds: bool
) -> PlatformInstanceClaimParticipant:
    return {
        "pipeline": pipeline,
        "instance": instance,
        "env": "PROD",
        "fingerprints": [],
        "reportedBy": "urn:li:corpuser:ingestion",
        "lastReportedAt": 1767312000000,
        "holds": holds,
    }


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
        "participants": [
            _participant(pipeline, instance, holds=True)
            for pipeline in (claimed_by if claimed_by is not None else ["pipeline-a"])
        ]
        + [
            _participant(pipeline, other, holds=False)
            for pipeline, other in (conflicts or {}).items()
        ],
        "normalizerVersion": NORMALIZER_VERSION,
        "removed": False,
    }


class _FakeGraph:
    """The claim listing and snapshot GMS serves."""

    def __init__(self) -> None:
        self.listed: Dict[str, PlatformInstanceListedClaim] = {}
        self.complete = True
        # What GMS answers a caller without Manage Metadata Ingestion.
        self.forbidden: Optional[Exception] = None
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
        connection: Optional[str] = None,
        include_removed: bool = False,
    ) -> Optional[PlatformInstanceClaimListing]:
        if self.snapshot is None:
            return None
        if include_removed and self.forbidden is not None:
            raise self.forbidden
        claims = [
            claim
            for claim in self.listed.values()
            if (include_removed or not claim["removed"])
            and connection in (None, claim["urn"])
            and (not platforms or claim["platform"] in platforms)
            and (
                pipeline is None
                or pipeline in [p["pipeline"] for p in claim["participants"]]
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
        if self.forbidden is not None:
            raise self.forbidden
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
    assert resolution["resolved"]["instance"] == "orders_prod"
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
    assert resolution["resolved"] is None
    assert "not in the snapshot" in resolution["verdict"]


def test_resolve_says_how_to_find_a_soft_deleted_claim() -> None:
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

    # Reading soft-deleted claims needs a privilege `resolve` does not ask for.
    assert resolution["claim"] is None
    assert resolution["resolved"] is None
    assert "--include-deleted" in resolution["verdict"]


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
    assert row["resolution"] == "CONFLICTED"
    assert [(p["pipeline"], p["holds"]) for p in row["participants"]] == [
        ("pipeline-a", True),
        ("pipeline-adhoc", False),
    ]
    assert [r["namespace"] for r in by_pipeline] == ["postgres://pg-b.internal:5432"]
    assert "pipeline-adhoc uses no instance" in text


def test_list_shows_a_disputed_claim_that_still_resolves() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432", resolution="RESOLVES_DISPUTED"))

    [row] = json.loads(_run(graph, "list", "--conflicted", "--format", "json").output)
    text = _run(graph, "list", "--conflicted").output

    assert row["resolution"] == "RESOLVES_DISPUTED"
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

    assert resolution["resolved"] is None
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
    assert "sets a platform instance" in resolution["verdict"]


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


def test_release_shows_the_claim_as_it_is_afterwards() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    # The last claimant left, so GMS handed the claim to the recipe that disagreed.
    after = _claim("pg.internal:5432", "orders_new", claimed_by=["pipeline-new"])
    urn = _server_releases(graph, "pg.internal:5432", after)

    result = _release(graph, "pipeline-a")

    assert result.exit_code == 0, result.output
    assert graph.releases == [("pipeline-a", [urn])]
    assert "orders_new" in result.output
    assert "pipeline-new" in result.output


def test_release_of_a_pipeline_not_on_the_claim_says_who_is() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    graph.release_result = {"claims": [], "released": [], "retired": []}

    result = _release(graph, "pipeline-other")

    assert result.exit_code == 1
    assert "pipeline-a" in result.output
    assert "pipeline-adhoc" in result.output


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


def _http_403() -> requests.HTTPError:
    forbidden = requests.Response()
    forbidden.status_code = 403
    return requests.HTTPError(response=forbidden)


def test_commands_that_need_the_privilege_name_it() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    graph.forbidden = _http_403()

    with pytest.raises(RegistryAdminError, match="Manage Metadata Ingestion"):
        release_pipeline(graph, "pg.internal", "pipeline-adhoc", "postgres")
    with pytest.raises(RegistryAdminError, match="Manage Metadata Ingestion"):
        list_claims(graph, include_deleted=True)


def test_a_refusal_without_a_json_body_still_names_the_privilege() -> None:
    # A proxy's 403 has no JSON body: the client raises a decode error while handling the
    # HTTPError, so the status sits on the wrapped error.
    graph = _FakeGraph()
    wrapped = ValueError("Expecting value: line 1 column 1 (char 0)")
    wrapped.__context__ = _http_403()
    graph.forbidden = wrapped

    with pytest.raises(RegistryAdminError, match="Manage Metadata Ingestion"):
        release_pipeline(graph, "pg.internal", "pipeline-adhoc", "postgres")


def test_list_shows_when_each_pipeline_last_reported() -> None:
    graph = _FakeGraph()
    claim = _conflicted("pg.internal:5432")
    # 2026-01-02 and 2026-03-04, midnight UTC.
    holder, other = claim["participants"]
    holder["lastReportedAt"] = 1767312000000
    other["lastReportedAt"] = 1772582400000
    graph.add(claim, in_snapshot=False)

    text = _run(graph, "list").output

    assert "2026-01-02" in text
    assert "2026-03-04" in text


def test_list_shows_which_server_each_recipe_read() -> None:
    # Two recipes that read different servers are a likely reason for a dispute.
    graph = _FakeGraph()
    claim = _conflicted("pg.internal:5432")
    holder, other = claim["participants"]
    holder["fingerprints"] = ["postgres:sysid:1"]
    other["fingerprints"] = ["postgres:sysid:2"]
    graph.add(claim, in_snapshot=False)

    lines = _run(graph, "list").output.splitlines()

    [holder_line] = [line for line in lines if "postgres:sysid:1" in line]
    [other_line] = [line for line in lines if "postgres:sysid:2" in line]
    assert "pipeline-a" in holder_line
    assert "pipeline-adhoc" in other_line


def test_list_explains_a_claim_only_recipes_without_an_instance_reach() -> None:
    graph = _FakeGraph()
    graph.add(
        _claim(
            "pg.internal:5432",
            None,
            "WITHDRAWN",
            claimed_by=["pipeline-a"],
            resolution="WITHDRAWN",
        ),
        in_snapshot=False,
    )

    text = _run(graph, "list").output

    # The recipe reaches the server but claimed nothing.
    assert "reached by    pipeline-a" in text
    assert "claimed by" not in text
    assert "not resolved" in text


def test_a_refused_release_says_why() -> None:
    graph = _FakeGraph()
    claim = _conflicted("pg.internal:5432")
    graph.add(claim, in_snapshot=False)
    graph.release_result = {
        "unauthorized": [
            {
                "urn": claim["urn"],
                "namespace": claim["namespace"],
                "reason": "another token last reported it",
            }
        ]
    }

    with pytest.raises(RegistryAdminError, match="another token last reported it"):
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
    assert row["removed"]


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


def test_admin_errors_write_nothing() -> None:
    graph = _FakeGraph()
    graph.add(_claim("pg.internal:5432", "orders_prod"))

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

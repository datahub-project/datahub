import json
from typing import Any, Dict, List, Optional, Sequence, Tuple, Type, TypeVar
from unittest.mock import MagicMock, patch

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
from datahub.ingestion.connection_registry.claims import ConnectionClaim
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import (
    ClaimedConnectionUrns,
    DataHubGraph,
    PlatformInstanceClaimOutcome,
    PlatformInstanceRunResult,
    PlatformInstanceSnapshot,
    StoredConnectionClaim,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
    DataPlatformConnectionParticipantClass,
    StatusClass,
)

T = TypeVar("T")


def _key(address: str) -> ConnectionKey:
    key = make_connection_key(address, platform="postgres")
    assert key is not None
    return key


def _info(
    address: str,
    instance: str,
    state: str = DataPlatformConnectionClaimStateClass.ACTIVE,
    claimed_by: Optional[List[str]] = None,
) -> DataPlatformConnectionInfoClass:
    instance_urn = (
        f"urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,{instance})"
    )
    return DataPlatformConnectionInfoClass(
        platform="urn:li:dataPlatform:postgres",
        connectionNamespace=_key(address).namespace,
        instance=instance_urn,
        env="PROD",
        participants=[
            DataPlatformConnectionParticipantClass(
                pipeline=pipeline,
                instance=instance_urn,
                env="PROD",
                fingerprints=["postgres:sysid:1"],
            )
            for pipeline in (claimed_by if claimed_by is not None else ["pipeline-a"])
        ],
        origin=DataPlatformConnectionClaimOriginClass.CONNECTOR,
        state=state,
    )


class _FakeGraph:
    """Claims as stored, and the snapshot consumers download."""

    def __init__(self) -> None:
        self.stored: Dict[str, DataPlatformConnectionInfoClass] = {}
        self.removed: Dict[str, bool] = {}
        self.release_error: Optional[requests.HTTPError] = None
        self.snapshot: Optional[PlatformInstanceSnapshot] = {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [],
        }
        # GMS decides a release; a test says what it decided and stored.
        self.releases: List[Tuple[str, Optional[List[str]]]] = []
        self.release_result: Optional[PlatformInstanceRunResult] = None
        self.after_release: Dict[str, DataPlatformConnectionInfoClass] = {}
        # Manual claims and aliases: the calls made, what GMS answers per action (a
        # write by default) and the claims it stores.
        self.calls: List[Tuple[str, Any]] = []
        self.outcomes: Dict[str, PlatformInstanceClaimOutcome] = {}
        self.after: Dict[str, DataPlatformConnectionInfoClass] = {}

    def add(
        self,
        info: DataPlatformConnectionInfoClass,
        removed: bool = False,
        in_snapshot: bool = True,
    ) -> None:
        key = _key(info.connectionNamespace)
        self.stored[key.urn] = info
        self.removed[key.urn] = removed
        if in_snapshot and not removed and self.snapshot is not None:
            instance = (
                info.instance.rsplit(",", 1)[1].rstrip(")") if info.instance else None
            )
            self.snapshot["entries"].append(
                {
                    "platform": "postgres",
                    "key": key.id,
                    "instance": instance,
                    "env": info.env,
                }
            )

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[T], version: int = 0
    ) -> Optional[T]:
        if aspect_type is DataPlatformConnectionInfoClass:
            return self.stored.get(entity_urn)  # type: ignore[return-value]
        if aspect_type is StatusClass and entity_urn in self.stored:
            return StatusClass(removed=self.removed[entity_urn])  # type: ignore[return-value]
        return None

    def _decide(self, action: str, request: Any) -> PlatformInstanceClaimOutcome:
        self.calls.append((action, request))
        self.stored.update(self.after)
        return self.outcomes.get(action, {"outcome": "CREATE", "written": True})

    def claim_platform_instance_manually(
        self, claim: ConnectionClaim
    ) -> Optional[PlatformInstanceClaimOutcome]:
        return self._decide("claim", claim)

    def unclaim_platform_instance(
        self, connection_urn: str
    ) -> Optional[PlatformInstanceClaimOutcome]:
        return self._decide("unclaim", connection_urn)

    def add_platform_instance_alias(
        self, platform: str, namespace: str, alias_of: str
    ) -> Optional[PlatformInstanceClaimOutcome]:
        return self._decide("alias", (platform, namespace, alias_of))

    def remove_platform_instance_alias(
        self, connection_urn: str
    ) -> Optional[PlatformInstanceClaimOutcome]:
        return self._decide("remove_alias", connection_urn)

    def release_platform_instance_pipeline(
        self, pipeline: str, connections: Optional[List[str]] = None
    ) -> Optional[PlatformInstanceRunResult]:
        self.releases.append((pipeline, connections))
        if self.release_error is not None:
            raise self.release_error
        self.stored.update(self.after_release)
        return self.release_result

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]:
        return self.snapshot

    def get_claims_listing(
        self, pipeline_name: str, platforms: Optional[Sequence[str]] = None
    ) -> Optional[ClaimedConnectionUrns]:
        return None

    def get_platform_instance_claims(
        self, include_soft_deleted: bool = False
    ) -> Optional[List[StoredConnectionClaim]]:
        if self.snapshot is None:
            return None
        return [
            StoredConnectionClaim(urn=urn, info=info, removed=self.removed[urn])
            for urn, info in self.stored.items()
            if include_soft_deleted or not self.removed[urn]
        ]


def _run(graph: _FakeGraph, *args: str) -> Any:
    with patch(
        "datahub.cli.platform_instance_cli.get_default_graph", return_value=graph
    ):
        return CliRunner().invoke(platform_instance, list(args))


def test_resolve_normalizes_a_jdbc_url_and_reports_the_claimed_instance() -> None:
    graph = _FakeGraph()
    graph.add(_info("pg.internal:5432", "orders_prod"))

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
    graph.add(_info("pg.internal:5432", "orders_prod"), in_snapshot=False)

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
    graph.add(_info("pg.internal:5432", "orders_prod"), removed=True)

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
    graph.add(_info("pg-a.internal:5432", "a_prod", claimed_by=["pipeline-a"]))
    graph.add(_info("pg-b.internal:5432", "b_prod", claimed_by=["pipeline-b"]))
    graph.add(
        _info(
            "pg-old.internal:5432",
            "a_prod",
            state=DataPlatformConnectionClaimStateClass.RETIRED,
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


def _conflicted(address: str) -> DataPlatformConnectionInfoClass:
    info = _info(address, "orders_prod", claimed_by=["pipeline-a"])
    info.participants.append(
        DataPlatformConnectionParticipantClass(
            pipeline="pipeline-adhoc", env="PROD", fingerprints=["postgres:sysid:1"]
        )
    )
    return info


def test_list_shows_and_filters_servers_recipes_disagree_on() -> None:
    graph = _FakeGraph()
    graph.add(_info("pg-a.internal:5432", "a_prod"))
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
    disputed = _conflicted("pg.internal:5432")
    disputed.established = True
    graph.add(disputed)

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
    withdrawn = _info(
        "pg.internal:5432", "orders_prod", DataPlatformConnectionClaimStateClass.RETIRED
    )
    withdrawn.instance = None
    withdrawn.participants[0].instance = None
    graph.add(withdrawn, in_snapshot=False)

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
    after: DataPlatformConnectionInfoClass,
    retired: bool = False,
) -> str:
    """Makes the fake GMS take the pipeline off the claim at ADDRESS, storing AFTER."""
    key = _key(address)
    graph.after_release = {key.urn: after}
    graph.release_result = {
        "claims": [],
        "released": [] if retired else [key.namespace],
        "retired": [key.namespace] if retired else [],
        "failed": [],
        "unauthorized": [],
    }
    return key.urn


def test_release_of_a_deleted_recipe_lets_the_server_resolve_again() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    urn = _server_releases(
        graph, "pg.internal:5432", _info("pg.internal:5432", "orders_prod")
    )

    result = _release(graph, "pipeline-adhoc")

    assert result.exit_code == 0, result.output
    assert graph.releases == [("pipeline-adhoc", [urn])]
    assert "resolve the server again" in result.output


def test_release_of_the_last_claimant_reports_recipes_that_still_disagree() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    after = _conflicted("pg.internal:5432")
    after.participants = [p for p in after.participants if p.pipeline != "pipeline-a"]
    after.state = DataPlatformConnectionClaimStateClass.RETIRED
    _server_releases(graph, "pg.internal:5432", after, retired=True)

    result = _release(graph, "pipeline-a")

    assert result.exit_code == 0, result.output
    assert "still disagree" in result.output


def test_release_of_a_pipeline_not_on_the_claim_asks_nothing_of_the_server() -> None:
    graph = _FakeGraph()
    graph.add(_info("pg.internal:5432", "orders_prod"))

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
    graph.release_result["unauthorized"] = [urn]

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
    graph.add(_info("pg.internal:5432", "orders_prod"), removed=True)

    assert json.loads(_run(graph, "list", "--format", "json").output) == []
    [row] = json.loads(
        _run(graph, "list", "--include-deleted", "--format", "json").output
    )
    assert row["deleted"]


def test_list_fails_on_a_server_without_the_registry() -> None:
    graph = _FakeGraph()
    graph.snapshot = None

    assert _run(graph, "list").exit_code == 1


def _response(status: int, body: Optional[Dict[str, Any]] = None) -> MagicMock:
    response = MagicMock()
    response.status_code = status
    response.json.return_value = body
    return response


def test_graph_scrolls_every_claim_page_and_reads_soft_deletion() -> None:
    active = _info("pg-a.internal:5432", "a_prod").to_obj()
    deleted = _info("pg-b.internal:5432", "b_prod").to_obj()
    graph = MagicMock()
    graph._gms_server = "http://gms:8080"
    graph._session.get.side_effect = [
        _response(
            200,
            {
                "entities": [
                    {"urn": "urn:a", "dataPlatformConnectionInfo": {"value": active}}
                ],
                "scrollId": "next",
            },
        ),
        _response(
            200,
            {
                "entities": [
                    {
                        "urn": "urn:b",
                        "dataPlatformConnectionInfo": {"value": deleted},
                        "status": {"value": {"removed": True}},
                    },
                    {"urn": "urn:no-info"},
                ]
            },
        ),
    ]

    claims = DataHubGraph.get_platform_instance_claims(graph, include_soft_deleted=True)

    assert claims is not None
    assert [(c.urn, c.removed) for c in claims] == [("urn:a", False), ("urn:b", True)]
    assert claims[0].info.connectionNamespace == "postgres://pg-a.internal:5432"
    assert graph._session.get.call_args_list[1].kwargs["params"]["scrollId"] == "next"


@pytest.mark.parametrize(
    "status, text",
    [
        (404, ""),
        (
            400,
            '{"error":"Failed to find entity with name dataplatformconnection'
            ' in EntityRegistry"}',
        ),
    ],
)
def test_graph_returns_none_on_a_server_without_the_registry(
    status: int, text: str
) -> None:
    graph = MagicMock()
    graph._gms_server = "http://gms:8080"
    response = _response(status)
    response.text = text
    graph._session.get.return_value = response

    assert DataHubGraph.get_platform_instance_claims(graph) is None


def test_graph_raises_on_another_bad_request() -> None:
    graph = MagicMock()
    graph._gms_server = "http://gms:8080"
    response = _response(400)
    response.text = '{"error":"Invalid scrollId"}'
    response.raise_for_status.side_effect = requests.HTTPError("400")
    graph._session.get.return_value = response

    with pytest.raises(requests.HTTPError):
        DataHubGraph.get_platform_instance_claims(graph)


_SERVER = "pg.internal:5432"
_BALANCER = "pg-lb.prod:5432"


def _alias(graph: _FakeGraph, *args: str) -> Any:
    return _run(graph, "alias", *args, "--platform", "postgres")


def _alias_info(address: str, target: str) -> DataPlatformConnectionInfoClass:
    return DataPlatformConnectionInfoClass(
        platform="urn:li:dataPlatform:postgres",
        connectionNamespace=_key(address).namespace,
        participants=[],
        origin=DataPlatformConnectionClaimOriginClass.MANUAL,
        state=DataPlatformConnectionClaimStateClass.ACTIVE,
        aliasOf=_key(target).urn,
    )


def test_alias_add_asks_gms_with_both_addresses_normalized() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))
    graph.after = {_key(_BALANCER).urn: _alias_info(_BALANCER, _SERVER)}

    result = _alias(graph, "add", _BALANCER, "--to", f"jdbc:postgresql://{_SERVER}/app")

    assert result.exit_code == 0, result.output
    assert graph.calls == [
        ("alias", ("postgres", f"postgres://{_BALANCER}", _key(_SERVER).urn))
    ]


def test_alias_refuses_one_address_named_twice_without_asking_gms() -> None:
    graph = _FakeGraph()

    assert _alias(graph, "add", _SERVER, "--to", "PG.internal").exit_code == 1
    assert graph.calls == []


def test_alias_reports_why_gms_refused_it() -> None:
    graph = _FakeGraph()
    graph.outcomes["alias"] = {
        "outcome": "REJECTED",
        "rejected": "postgres://pg-lb.prod:5432 is itself an alias of another server",
    }
    refused = _alias(graph, "add", "pg-ro.prod", "--to", _BALANCER)
    graph.outcomes["alias"] = {"outcome": "UNAUTHORIZED"}
    unauthorized = _alias(graph, "add", "pg-ro.prod", "--to", _SERVER)

    assert refused.exit_code == 1
    assert "itself an alias" in refused.output
    assert unauthorized.exit_code == 1
    assert "not allowed" in unauthorized.output


def test_list_shows_what_an_alias_points_at() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))
    graph.add(_alias_info(_BALANCER, _SERVER), in_snapshot=False)

    [row] = [
        r
        for r in json.loads(_run(graph, "list", "--format", "json").output)
        if r["namespace"] == f"postgres://{_BALANCER}"
    ]

    assert row["alias_of"] == _key(_SERVER).urn


def test_remove_removes_aliases_only() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))
    graph.add(_alias_info(_BALANCER, _SERVER), in_snapshot=False)

    assert _alias(graph, "remove", _SERVER).exit_code == 1
    assert graph.calls == []
    assert _alias(graph, "remove", _BALANCER).exit_code == 0
    assert graph.calls == [("remove_alias", _key(_BALANCER).urn)]


def test_resolve_explains_an_alias_whose_server_resolves_to_nothing() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"), in_snapshot=False)
    graph.add(_alias_info(_BALANCER, _SERVER), in_snapshot=False)

    resolution = json.loads(
        _run(
            graph, "resolve", _BALANCER, "--platform", "postgres", "--format", "json"
        ).output
    )

    assert resolution["claim"]["alias_of"] == _key(_SERVER).urn
    assert "alias of" in resolution["verdict"]


def test_list_shows_an_alias_of_a_conflicted_server_as_conflicted() -> None:
    graph = _FakeGraph()
    server = _info(_SERVER, "orders_prod")
    server.participants.append(
        DataPlatformConnectionParticipantClass(pipeline="pipeline-b", env="PROD")
    )
    graph.add(server)
    graph.add(_alias_info(_BALANCER, _SERVER), in_snapshot=False)

    rows = json.loads(_run(graph, "list", "--conflicted", "--format", "json").output)

    assert {r["namespace"] for r in rows} == {
        f"postgres://{_SERVER}",
        f"postgres://{_BALANCER}",
    }
    assert all(r["disputed"] and r["conflicted"] for r in rows)


def _claim(graph: _FakeGraph, *args: str) -> Any:
    return _run(graph, *args, "--platform", "postgres")


def _manual(info: DataPlatformConnectionInfoClass) -> DataPlatformConnectionInfoClass:
    manual = DataPlatformConnectionInfoClass.from_obj(info.to_obj())
    manual.origin = DataPlatformConnectionClaimOriginClass.MANUAL
    return manual


def test_claim_asks_gms_for_a_manual_claim() -> None:
    graph = _FakeGraph()
    graph.after = {
        _key(_SERVER).urn: _manual(_info(_SERVER, "orders_prod", claimed_by=[]))
    }

    result = _claim(
        graph, "claim", _SERVER, "--instance", "orders_prod", "--env", "prod"
    )

    assert result.exit_code == 0, result.output
    [(action, claim)] = graph.calls
    assert action == "claim"
    assert claim == ConnectionClaim(
        key=_key(_SERVER), instance="orders_prod", env="PROD"
    )


def test_claim_says_how_to_clear_a_manual_claim_in_the_way() -> None:
    graph = _FakeGraph()
    graph.add(_manual(_info(_SERVER, "orders_prod")))
    graph.outcomes["claim"] = {
        "outcome": "REJECTED",
        "rejected": "postgres://pg.internal:5432: already claimed manually for orders_prod",
    }

    result = _claim(graph, "claim", _SERVER, "--instance", "other")

    assert result.exit_code == 1
    assert "already claimed manually" in result.output
    assert "unclaim" in result.output
    assert (
        _run(graph, "claim", _SERVER, "--no-instance", "--instance", "x").exit_code == 2
    )


def test_unclaim_reports_the_recipes_the_claim_goes_back_to() -> None:
    graph = _FakeGraph()
    graph.add(_manual(_conflicted(_SERVER)))
    graph.after = {_key(_SERVER).urn: _conflicted(_SERVER)}

    result = _claim(graph, "unclaim", _SERVER)

    assert result.exit_code == 0, result.output
    assert graph.calls == [("unclaim", _key(_SERVER).urn)]
    assert "disagree" in result.output


def test_unclaim_takes_only_manual_claims_to_gms() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))
    graph.add(_alias_info(_BALANCER, _SERVER), in_snapshot=False)

    assert _claim(graph, "unclaim", _SERVER).exit_code == 1
    assert _claim(graph, "unclaim", _BALANCER).exit_code == 1
    assert graph.calls == []


# The admin actions called directly, without the CLI.


def test_release_returns_the_claim_before_and_after() -> None:
    graph = _FakeGraph()
    graph.add(_conflicted("pg.internal:5432"), in_snapshot=False)
    after = _conflicted("pg.internal:5432")
    after.participants = [p for p in after.participants if p.pipeline != "pipeline-a"]
    after.state = DataPlatformConnectionClaimStateClass.RETIRED
    _server_releases(graph, "pg.internal:5432", after, retired=True)

    result = release_pipeline(graph, "pg.internal", "pipeline-a", "postgres")

    assert result.before.claimed_by == ["pipeline-a"]
    assert result.before.conflicted
    assert result.after.claimed_by == []
    assert result.after.state == DataPlatformConnectionClaimStateClass.RETIRED
    assert result.after.conflicts == {"pipeline-adhoc": None}


def test_admin_errors_write_nothing() -> None:
    graph = _FakeGraph()
    graph.add(_info("pg.internal:5432", "orders_prod"))

    with pytest.raises(RegistryAdminError, match="pipeline-a"):
        release_pipeline(graph, "pg.internal", "pipeline-other", "postgres")
    with pytest.raises(RegistryAdminError, match="--platform"):
        release_pipeline(graph, "pg.internal", "pipeline-a", None)
    assert graph.releases == []

    graph.snapshot = None
    with pytest.raises(RegistryAdminError):
        list_claims(graph)


def test_an_address_without_a_key_is_a_result_not_an_error() -> None:
    result = resolve_address(_FakeGraph(), "my-project", "bigquery")

    assert result.key is None
    assert "bigquery" in result.verdict

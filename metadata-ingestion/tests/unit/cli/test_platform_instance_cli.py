import json
from typing import Any, Dict, List, Optional, Tuple, Type, TypeVar
from unittest.mock import MagicMock, patch

from click.testing import CliRunner

from datahub.cli.platform_instance_cli import platform_instance
from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    make_connection_key,
)
from datahub.ingestion.graph.client import DataHubGraph, StoredConnectionClaim
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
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
    return DataPlatformConnectionInfoClass(
        platform="urn:li:dataPlatform:postgres",
        connectionNamespace=_key(address).namespace,
        instance=f"urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,{instance})",
        env="PROD",
        claimedBy=claimed_by if claimed_by is not None else ["pipeline-a"],
        origin=DataPlatformConnectionClaimOriginClass.CONNECTOR,
        state=state,
        fingerprints=["postgres:sysid:1"],
    )


class _FakeGraph:
    """Claims as stored, and the snapshot consumers download."""

    def __init__(self) -> None:
        self.stored: Dict[str, DataPlatformConnectionInfoClass] = {}
        self.removed: Dict[str, bool] = {}
        self.refuse_writes = False
        self.snapshot: Optional[Dict[str, Any]] = {
            "normalizerVersion": NORMALIZER_VERSION,
            "entries": [],
        }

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

    def get_aspect(self, entity_urn: str, aspect_type: Type[T]) -> Optional[T]:
        if aspect_type is DataPlatformConnectionInfoClass:
            return self.stored.get(entity_urn)  # type: ignore[return-value]
        if aspect_type is StatusClass and entity_urn in self.stored:
            return StatusClass(removed=self.removed[entity_urn])  # type: ignore[return-value]
        return None

    def get_aspect_with_version(
        self, entity_urn: str, aspect_type: Type[DataPlatformConnectionInfoClass]
    ) -> Tuple[Optional[DataPlatformConnectionInfoClass], str]:
        info = self.stored.get(entity_urn)
        return info, "1" if info is not None else "-1"

    def emit_mcp(self, mcp: MetadataChangeProposalWrapper, **kwargs: Any) -> None:
        assert mcp.entityUrn is not None
        if self.refuse_writes:
            raise OperationalError("refused", {"status": 422})
        if isinstance(mcp.aspect, StatusClass):
            self.removed[mcp.entityUrn] = mcp.aspect.removed
            return
        assert isinstance(mcp.aspect, DataPlatformConnectionInfoClass)
        self.stored[mcp.entityUrn] = mcp.aspect
        self.removed.setdefault(mcp.entityUrn, False)

    def hard_delete_entity(self, urn: str) -> None:
        del self.stored[urn]
        del self.removed[urn]

    def get_platform_instance_snapshot(
        self, platforms: Optional[List[str]] = None
    ) -> Optional[Dict[str, Any]]:
        return self.snapshot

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


def test_graph_returns_none_on_a_server_without_the_registry() -> None:
    graph = MagicMock()
    graph._gms_server = "http://gms:8080"
    graph._session.get.return_value = _response(404)

    assert DataHubGraph.get_platform_instance_claims(graph) is None


_SERVER = "pg.internal:5432"
_BALANCER = "pg-lb.prod:5432"


def _alias(graph: _FakeGraph, *args: str) -> Any:
    return _run(graph, "alias", *args, "--platform", "postgres")


def test_alias_points_every_extra_address_at_the_claimed_server() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))

    for address in (_BALANCER, "pg-ro.prod:5432"):
        result = _alias(
            graph, "add", address, "--to", f"jdbc:postgresql://{_SERVER}/app"
        )
        assert result.exit_code == 0, result.output
        stored = graph.stored[_key(address).urn]
        assert stored.aliasOf == _key(_SERVER).urn
        assert stored.instance is None
        assert stored.origin == DataPlatformConnectionClaimOriginClass.MANUAL

    [row] = [
        r
        for r in json.loads(_run(graph, "list", "--format", "json").output)
        if r["namespace"] == f"postgres://{_BALANCER}"
    ]
    assert row["alias_of"] == _key(_SERVER).urn


def test_alias_needs_a_claimed_server_that_is_not_an_alias() -> None:
    graph = _FakeGraph()
    assert _alias(graph, "add", _BALANCER, "--to", _SERVER).exit_code == 1

    graph.add(_info(_SERVER, "orders_prod"))
    assert _alias(graph, "add", _BALANCER, "--to", _SERVER).exit_code == 0
    assert _alias(graph, "add", "pg-ro.prod", "--to", _BALANCER).exit_code == 1
    assert _alias(graph, "add", _SERVER, "--to", "PG.internal").exit_code == 1


def test_alias_never_replaces_a_connector_claim() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))
    graph.add(_info(_BALANCER, "other_prod"))

    assert _alias(graph, "add", _BALANCER, "--to", _SERVER).exit_code == 1
    assert graph.stored[_key(_BALANCER).urn].aliasOf is None


def test_alias_reports_a_write_datahub_refuses() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))
    graph.refuse_writes = True

    result = _alias(graph, "add", _BALANCER, "--to", _SERVER)

    assert result.exit_code == 1
    assert "refused" in result.output


def test_remove_deletes_aliases_only() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"))
    _alias(graph, "add", _BALANCER, "--to", _SERVER)

    assert _alias(graph, "remove", _SERVER).exit_code == 1
    assert _alias(graph, "remove", _BALANCER).exit_code == 0
    assert _key(_BALANCER).urn not in graph.stored
    assert _key(_SERVER).urn in graph.stored


def test_resolve_explains_an_alias_whose_server_resolves_to_nothing() -> None:
    graph = _FakeGraph()
    graph.add(_info(_SERVER, "orders_prod"), in_snapshot=False)
    _alias(graph, "add", _BALANCER, "--to", _SERVER)

    resolution = json.loads(
        _run(
            graph, "resolve", _BALANCER, "--platform", "postgres", "--format", "json"
        ).output
    )

    assert resolution["claim"]["alias_of"] == _key(_SERVER).urn
    assert "alias of" in resolution["verdict"]

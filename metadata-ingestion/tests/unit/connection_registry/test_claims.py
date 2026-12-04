from typing import Dict, List, Optional, Tuple, Type

from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
    claim_connections,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
)


class _FakeGraph:
    """Stores claims and enforces If-Version-Match the way GMS does."""

    def __init__(self) -> None:
        self.store: Dict[str, Tuple[DataPlatformConnectionInfoClass, int]] = {}
        self.writes: List[MetadataChangeProposalWrapper] = []
        self.conflict_once = False

    def get_aspect_with_version(
        self, urn: str, aspect_type: Type[DataPlatformConnectionInfoClass]
    ) -> Tuple[Optional[DataPlatformConnectionInfoClass], str]:
        if urn not in self.store:
            return None, "-1"
        aspect, version = self.store[urn]
        return aspect, str(version)

    def emit_mcp(self, mcp: MetadataChangeProposalWrapper, emit_mode: object) -> None:
        assert mcp.entityUrn is not None and mcp.headers is not None
        if self.conflict_once:
            self.conflict_once = False
            raise OperationalError("conflict", {"status": 412})
        current = self.store.get(mcp.entityUrn)
        expected = mcp.headers["If-Version-Match"]
        actual = str(current[1]) if current else "-1"
        if expected != actual:
            raise OperationalError("conflict", {"status": 412})
        assert isinstance(mcp.aspect, DataPlatformConnectionInfoClass)
        self.store[mcp.entityUrn] = (mcp.aspect, (current[1] if current else 0) + 1)
        self.writes.append(mcp)

    is_version_conflict = staticmethod(DataHubGraph.is_version_conflict)


def _claim(
    instance: Optional[str], fingerprints: Tuple[str, ...] = ()
) -> ConnectionClaim:
    key = make_connection_key("acme-prod.snowflakecomputing.com", platform="snowflake")
    assert key is not None
    return ConnectionClaim(
        key=key, instance=instance, env="PROD", fingerprints=fingerprints
    )


def _run(
    graph: _FakeGraph, claim: ConnectionClaim, pipeline: str = "sf-prod"
) -> ConnectionClaimReport:
    report = ConnectionClaimReport()
    claim_connections(graph, [claim], report, pipeline_name=pipeline)  # type: ignore[arg-type]
    return report


def test_first_claim_is_written_with_the_key_hash_as_id() -> None:
    graph = _FakeGraph()
    claim = _claim("prod_a", ("snowflake:account:acme.prod",))

    report = _run(graph, claim)

    assert len(report.claims_written) == 1
    info, _ = graph.store[claim.key.urn]
    assert info.connectionNamespace == "snowflake://acme-prod"
    assert (
        info.instance
        == "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)"
    )
    assert info.claimedBy == ["sf-prod"]
    assert info.origin == DataPlatformConnectionClaimOriginClass.CONNECTOR
    assert info.state == DataPlatformConnectionClaimStateClass.ACTIVE


def test_unchanged_claim_writes_nothing() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))

    report = _run(graph, _claim("prod_a"))

    assert report.claims_unchanged == 1
    assert len(graph.writes) == 1


def test_second_pipeline_joins_claimed_by() -> None:
    graph = _FakeGraph()
    claim = _claim("prod_a")
    _run(graph, claim, pipeline="sf-prod")

    _run(graph, claim, pipeline="sf-prod-usage")

    assert graph.store[claim.key.urn][0].claimedBy == ["sf-prod", "sf-prod-usage"]


def test_conflicting_claim_of_equal_precedence_is_rejected() -> None:
    graph = _FakeGraph()
    _run(graph, _claim("prod_a"))

    report = _run(graph, _claim("prod_b"), pipeline="other")

    assert len(report.claims_rejected) == 1
    assert len(graph.writes) == 1


def test_version_conflict_is_retried() -> None:
    graph = _FakeGraph()
    graph.conflict_once = True

    report = _run(graph, _claim(None))

    assert len(report.claims_written) == 1
    assert graph.store[_claim(None).key.urn][0].instance is None


def test_without_graph_nothing_is_claimed() -> None:
    report = ConnectionClaimReport()

    claim_connections(None, [_claim("prod_a")], report, pipeline_name="p")

    assert report.claims_skipped is not None

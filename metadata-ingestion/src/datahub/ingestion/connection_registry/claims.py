"""Write connection claims: "this connection belongs to this platform instance".

Only the connector that ingests a platform (or an operator) claims. A claim is always a
synchronous, version-checked write through the connector's own DataHub client, never
through the recipe's sink: the connector has to know whether it won before consumers
rely on it, and a Kafka or file sink would hide a rejection.
"""

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Dict, List, Optional, Sequence, Set, Union

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.api.report import Report
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.connection_registry.namespace import (
    ConnectionKey,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
)
from datahub.utilities.lossy_collections import LossyList

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)

ClaimOrigin = Union[str, DataPlatformConnectionClaimOriginClass]

_MAX_ATTEMPTS = 3

# Mirrors DataPlatformConnectionClaimValidator.precedence on the server.
_PRECEDENCE: Dict[ClaimOrigin, int] = {
    DataPlatformConnectionClaimOriginClass.OPERATOR: 3,
    DataPlatformConnectionClaimOriginClass.CONNECTOR: 2,
    DataPlatformConnectionClaimOriginClass.FINGERPRINT_MATCH: 2,
    DataPlatformConnectionClaimOriginClass.LEGACY_MAP_IMPORT: 1,
}


@dataclass(frozen=True)
class ConnectionClaim:
    key: ConnectionKey
    # None claims the connection with no instance: consumers emit instance-less URNs.
    instance: Optional[str]
    env: Optional[str]
    fingerprints: Sequence[str] = ()


@dataclass
class ConnectionClaimReport(Report):
    claims_written: LossyList[str] = field(default_factory=LossyList)
    claims_unchanged: int = 0
    claims_rejected: LossyList[str] = field(default_factory=LossyList)
    claims_failed: LossyList[str] = field(default_factory=LossyList)
    claims_skipped: Optional[str] = None
    # Why the server's own identity could not be read. The claim is still made, without
    # the fingerprint that would let a renamed server be recognized later.
    fingerprint_unavailable: Optional[str] = None
    # Claims this pipeline no longer presents: released while another pipeline still
    # presents them, retired once none does.
    claims_released: LossyList[str] = field(default_factory=LossyList)
    claims_retired: LossyList[str] = field(default_factory=LossyList)


def _precedence(origin: ClaimOrigin) -> int:
    return _PRECEDENCE.get(origin, 0)


def _desired_claim(
    claim: ConnectionClaim,
    existing: Optional[DataPlatformConnectionInfoClass],
    pipeline_name: Optional[str],
    origin: ClaimOrigin,
) -> DataPlatformConnectionInfoClass:
    instance_urn = (
        make_dataplatform_instance_urn(claim.key.platform, claim.instance)
        if claim.instance
        else None
    )
    same_instance = existing is not None and existing.instance == instance_urn
    claimed_by = set(existing.claimedBy) if existing and same_instance else set()
    if pipeline_name:
        claimed_by.add(pipeline_name)
    fingerprints = set(existing.fingerprints) if existing and same_instance else set()
    fingerprints.update(claim.fingerprints)
    if existing is not None and same_instance:
        # Re-confirming a claim never lowers its precedence: an operator's claim that a
        # connector agrees with stays an operator claim.
        if _precedence(existing.origin) > _precedence(origin):
            origin = existing.origin
    return DataPlatformConnectionInfoClass(
        platform=claim.key.platform_urn,
        connectionNamespace=claim.key.namespace,
        scope=claim.key.scope,
        instance=instance_urn,
        env=claim.env,
        claimedBy=sorted(claimed_by),
        origin=origin,
        state=DataPlatformConnectionClaimStateClass.ACTIVE,
        fingerprints=sorted(fingerprints),
    )


def claim_connections(
    graph: Optional["DataHubGraph"],
    claims: Sequence[ConnectionClaim],
    report: ConnectionClaimReport,
    pipeline_name: Optional[str],
    origin: ClaimOrigin = DataPlatformConnectionClaimOriginClass.CONNECTOR,
) -> None:
    """Writes each claim that changed. Never raises: a claim that cannot be written is
    reported, and ingestion carries on exactly as it would without the registry."""
    if graph is None:
        report.claims_skipped = (
            "No DataHub connection (datahub-rest sink or datahub_api config): "
            "connections were not claimed. Consumers will not resolve this "
            "connector's platform instance automatically."
        )
        return
    unique = _dedupe(claims)
    if not unique or not _server_has_registry(graph, unique, report):
        return
    for claim in unique:
        try:
            _claim_one(graph, claim, report, pipeline_name, origin)
        except Exception as e:
            logger.warning(f"Failed to claim {claim.key.namespace}: {e}")
            report.claims_failed.append(f"{claim.key.namespace}: {e}")

    # Retiring is only safe when this run's claim set is complete: without a pipeline
    # name nothing identifies this run's claims, and after a failed write a claim the
    # run still presents could look abandoned.
    if pipeline_name and not report.claims_failed:
        try:
            _release_unpresented(graph, unique, report, pipeline_name)
        except Exception as e:
            logger.warning(f"Failed to retire connection claims: {e}")
            report.claims_failed.append(f"retiring claims: {e}")


def claim_connections_and_report(
    source_report: SourceReport,
    claims_report: ConnectionClaimReport,
    graph: Optional["DataHubGraph"],
    claims: Sequence[ConnectionClaim],
    pipeline_name: Optional[str],
    platform_name: str,
) -> None:
    """``claim_connections``, plus the run-report warning a source shows when another
    recipe holds one of its connections for a different instance."""
    claim_connections(graph, claims, claims_report, pipeline_name=pipeline_name)
    if claims_report.claims_rejected:
        source_report.warning(
            title="Platform instance claim rejected",
            message=f"Another recipe already claimed this {platform_name} connection "
            "for a different platform instance. Consumers keep resolving to that claim.",
            context=str(list(claims_report.claims_rejected)),
        )


def _server_has_registry(
    graph: "DataHubGraph",
    claims: Sequence[ConnectionClaim],
    report: ConnectionClaimReport,
) -> bool:
    # A newer CLI against an older server would otherwise fail every claim on every
    # run. The snapshot endpoint ships with the connection entity, and asking for this
    # run's platforms only keeps the probe small.
    try:
        snapshot = graph.get_platform_instance_snapshot(
            sorted({claim.key.platform for claim in claims})
        )
    except Exception as e:
        report.claims_skipped = f"Could not reach the platform instance registry: {e}"
        return False
    if snapshot is None:
        report.claims_skipped = (
            "This DataHub server has no platform instance registry: connections "
            "were not claimed."
        )
        return False
    return True


def _dedupe(claims: Sequence[ConnectionClaim]) -> List[ConnectionClaim]:
    seen = set()
    unique = []
    for claim in claims:
        if claim.key.id not in seen:
            seen.add(claim.key.id)
            unique.append(claim)
    return unique


def _claim_one(
    graph: "DataHubGraph",
    claim: ConnectionClaim,
    report: ConnectionClaimReport,
    pipeline_name: Optional[str],
    origin: ClaimOrigin,
) -> None:
    for attempt in range(_MAX_ATTEMPTS):
        existing, version = graph.get_aspect_with_version(
            claim.key.urn, DataPlatformConnectionInfoClass
        )
        desired = _desired_claim(claim, existing, pipeline_name, origin)

        if (
            existing is not None
            and existing.instance != desired.instance
            and existing.state == DataPlatformConnectionClaimStateClass.ACTIVE
            and _precedence(existing.origin) >= _precedence(origin)
        ):
            # The server would reject it too; checking first gives a clearer report.
            report.claims_rejected.append(
                f"{claim.key.namespace}: already claimed for "
                f"{existing.instance or 'no instance'} ({existing.origin}); this recipe "
                f"claims {desired.instance or 'no instance'}"
            )
            return

        if existing == desired:
            report.claims_unchanged += 1
            return

        mcp = MetadataChangeProposalWrapper(entityUrn=claim.key.urn, aspect=desired)
        mcp.headers = {"If-Version-Match": version}
        try:
            graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
        except OperationalError as e:
            if graph.is_version_conflict(e) and attempt < _MAX_ATTEMPTS - 1:
                continue
            report.claims_failed.append(f"{claim.key.namespace}: {e}")
            return
        report.claims_written.append(
            f"{claim.key.namespace} -> {claim.instance or 'no instance'}"
        )
        return


def _release_unpresented(
    graph: "DataHubGraph",
    presented: Sequence[ConnectionClaim],
    report: ConnectionClaimReport,
    pipeline_name: str,
) -> None:
    """Removes this pipeline from the claims it no longer presents. A claim no pipeline
    presents becomes RETIRED: it still resolves, and an active claim for another
    instance may take it over. Never on a timer, so a paused pipeline keeps its claims.
    Only the platforms this run claimed for are touched."""
    presented_urns = {claim.key.urn for claim in presented}
    platforms = {claim.key.platform_urn for claim in presented}
    # GMS answers from its registry cache, not the search index: the connection
    # entity has no GraphQL type to search by.
    candidates = graph.get_connections_claimed_by(
        pipeline_name, sorted({claim.key.platform for claim in presented})
    )
    if candidates is None:
        return
    for urn in candidates:
        if urn not in presented_urns:
            _release_one(graph, urn, platforms, report, pipeline_name)


def _release_one(
    graph: "DataHubGraph",
    urn: str,
    platforms: Set[str],
    report: ConnectionClaimReport,
    pipeline_name: str,
) -> None:
    for attempt in range(_MAX_ATTEMPTS):
        existing, version = graph.get_aspect_with_version(
            urn, DataPlatformConnectionInfoClass
        )
        # The registry cache can lag behind the claim, so re-check what it says.
        if (
            existing is None
            or existing.platform not in platforms
            or pipeline_name not in existing.claimedBy
        ):
            return
        released = DataPlatformConnectionInfoClass.from_obj(existing.to_obj())
        released.claimedBy = [p for p in existing.claimedBy if p != pipeline_name]
        if not released.claimedBy:
            released.state = DataPlatformConnectionClaimStateClass.RETIRED

        mcp = MetadataChangeProposalWrapper(entityUrn=urn, aspect=released)
        mcp.headers = {"If-Version-Match": version}
        try:
            graph.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
        except OperationalError as e:
            if graph.is_version_conflict(e) and attempt < _MAX_ATTEMPTS - 1:
                continue
            report.claims_failed.append(f"{existing.connectionNamespace}: {e}")
            return
        if released.claimedBy:
            report.claims_released.append(existing.connectionNamespace)
        else:
            report.claims_retired.append(existing.connectionNamespace)
        return

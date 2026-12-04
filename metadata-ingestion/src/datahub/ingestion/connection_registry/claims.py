"""Write connection claims: "this connection belongs to this platform instance".

Only the connector that ingests a platform (or an operator) claims. A claim is always a
synchronous, version-checked write through the connector's own DataHub client, never
through the recipe's sink: the connector has to know whether it won before consumers
rely on it, and a Kafka or file sink would hide a rejection.
"""

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Dict, List, Optional, Sequence, Union

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.api.report import Report
from datahub.ingestion.connection_registry.namespace import ConnectionKey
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
    for claim in _dedupe(claims):
        try:
            _claim_one(graph, claim, report, pipeline_name, origin)
        except Exception as e:
            logger.warning(f"Failed to claim {claim.key.namespace}: {e}")
            report.claims_failed.append(f"{claim.key.namespace}: {e}")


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

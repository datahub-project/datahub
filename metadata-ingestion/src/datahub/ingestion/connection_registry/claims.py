"""Claim connections: "this connection belongs to this platform instance".

Only the connector that ingests a platform claims, or someone by hand. A run reports
what it read to GMS (``POST /openapi/v3/platform-instances/runs``) and GMS decides and
writes every claim: the rules (who may move a claim, when it resolves, manual
precedence) live in ``ClaimPlanner`` on the server, so a client never writes the claim
aspect itself. The report goes through the connector's own DataHub client, never the
recipe's sink: the connector has to know what the server decided, and a Kafka or file
sink would hide it.
"""

import ipaddress
import logging
from dataclasses import dataclass
from typing import Callable, List, Optional, Protocol, Sequence, Tuple
from urllib.parse import urlsplit

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.connection_registry.claim_report import (
    ClaimingSourceReport,
    ConnectionClaimReport,
    raise_notices,
    record_failure,
    record_result,
)
from datahub.ingestion.connection_registry.namespace import ConnectionKey, key_platform
from datahub.ingestion.graph.client import (
    PlatformInstanceRunResult,
)
from datahub.ingestion.source_report.ingestion_stage import (
    PLATFORM_INSTANCE_CLAIMS,
)

logger = logging.getLogger(__name__)


class ClaimsGraph(Protocol):
    """The part of ``DataHubGraph`` that claiming uses."""

    def report_platform_instance_claims(
        self,
        pipeline: str,
        claims: Sequence["ConnectionClaim"],
        complete: bool,
        platforms: Optional[Sequence[str]] = None,
    ) -> Optional[PlatformInstanceRunResult]: ...


@dataclass(frozen=True)
class ConnectionClaim:
    key: ConnectionKey
    # None claims the connection with no instance: consumers emit instance-less URNs.
    instance: Optional[str]
    env: Optional[str]
    fingerprints: Sequence[str] = ()


def claim_connections(
    graph: Optional[ClaimsGraph],
    claims: Sequence[ConnectionClaim],
    report: ConnectionClaimReport,
    pipeline_name: Optional[str],
    complete: bool = True,
    platforms: Optional[Sequence[str]] = None,
) -> None:
    """Reports this run's claims to GMS, which decides and writes them, and records what
    it did. Never raises: a report that fails is recorded, and ingestion carries on
    exactly as it would without the registry. ``complete`` is false when the run could
    not read every connection; GMS then releases nothing. ``platforms`` bounds what a
    complete run releases; None lets GMS take the platforms of the claims sent, or
    every platform when none are."""
    if graph is None:
        report.claims_skipped = (
            "No DataHub connection (datahub-rest sink or datahub_api config): "
            "connections were not claimed. Consumers will not resolve this "
            "connector's platform instance automatically."
        )
        return
    if pipeline_name is None:
        # Being a participant is what lets a recipe move its own claim, and what
        # releases the claim once no recipe presents it. Without a pipeline name a
        # claim could be neither.
        report.claims_skipped = (
            "The recipe sets no pipeline_name, so connections were not claimed. Set "
            "pipeline_name to let consumers resolve this connector's platform instance."
        )
        return
    unique = _dedupe(claims)
    for claim in unique:
        if claim.instance is None:
            report.addresses_without_instance.append(claim.key.namespace)
    try:
        result = graph.report_platform_instance_claims(
            pipeline_name,
            unique,
            complete=complete and not report.claims_incomplete,
            platforms=platforms,
        )
    except Exception as e:
        logger.warning(f"Failed to report the connection claims: {e}")
        record_failure(report, f"Could not report the connection claims: {e}", e)
        return
    if result is None:
        report.claims_skipped = (
            "This DataHub server has no platform instance registry: connections "
            "were not claimed."
        )
        return
    try:
        record_result(
            report, result, {claim.key.namespace: claim.instance for claim in unique}
        )
    except (AttributeError, KeyError, TypeError) as e:
        # A proxy or a mismatched server can answer with something else; ingestion
        # must carry on either way.
        logger.warning(f"Unexpected answer to the claim report: {e}")
        report.claims_failed.append(f"The server's answer to the claim report: {e}")


def _key_platforms(platform: str, claims: Sequence[ConnectionClaim]) -> List[str]:
    """The platforms a source's run may release claims on: its own, and those of the
    claims it built. Without them GMS falls back to the claims' platforms, so a run of a
    source that found nothing would release this pipeline's claims on every platform."""
    return sorted({key_platform(platform)} | {c.key.platform for c in claims})


def claim_platform_instance_connections(
    ctx: PipelineContext,
    report: ClaimingSourceReport,
    build_claims: Callable[[], Sequence[ConnectionClaim]],
    platform: str,
    *,
    enabled: bool,
) -> None:
    """What a source calls to claim its connections. ``enabled`` is the source's
    ``claim_platform_instance_connections`` option. ``build_claims`` may query the
    source system (e.g. for a fingerprint); it is not called without a DataHub
    connection, and a claim it cannot build is reported, never raised. A source with
    claiming turned off still releases the claims an earlier run of its pipeline made.
    ``platform`` is the DataHub platform id its keys are built under, not a display
    name: GMS releases only claims on that platform."""
    if ctx.dry_run_mode or ctx.preview_mode:
        report.platform_instance_claims.claims_skipped = (
            "Dry run or preview: connections were not claimed or released."
        )
        return
    if not enabled and (ctx.graph is None or ctx.pipeline_name is None):
        return
    with report.new_stage(PLATFORM_INSTANCE_CLAIMS):
        if enabled:
            _claim_and_report(ctx, report, build_claims, platform)
        else:
            _release_when_disabled(ctx, report, platform)


def _release_when_disabled(
    ctx: PipelineContext, report: ClaimingSourceReport, platform: str
) -> None:
    """Releases the claims an earlier run of this pipeline made. Claiming is often
    turned off because the registry fails, so a failure here is only noted: the
    option must not leave the run with warnings."""
    claims_report = report.platform_instance_claims
    claim_connections(
        ctx.graph,
        [],
        claims_report,
        pipeline_name=ctx.pipeline_name,
        platforms=_key_platforms(platform, []),
    )
    if claims_report.claims_failed:
        report.info(
            title="Platform instance claims not released",
            message="Claiming is turned off, and the claims an earlier run of this "
            "pipeline made could not be released. They stay until a run releases them "
            "or they are edited by hand.",
            context=str(list(claims_report.claims_failed)),
        )


def _claim_and_report(
    ctx: PipelineContext,
    report: ClaimingSourceReport,
    build_claims: Callable[[], Sequence[ConnectionClaim]],
    platform: str,
) -> None:
    claims_report = report.platform_instance_claims
    claims: Sequence[ConnectionClaim] = []
    complete = True
    if ctx.graph is not None:
        try:
            claims = build_claims()
        except Exception as e:
            logger.info(f"Could not build the {platform} connection claims: {e}")
            record_failure(claims_report, str(e), e)
            # An incomplete run releases nothing: claiming nothing here would otherwise
            # release every claim this pipeline holds.
            complete = False
    claim_connections(
        ctx.graph,
        claims,
        claims_report,
        pipeline_name=ctx.pipeline_name,
        complete=complete,
        platforms=_key_platforms(platform, claims),
    )
    raise_notices(report)


def is_local_address(namespace: str) -> bool:
    """Whether an address only ever means the machine the client runs on: ``localhost``,
    a loopback IP, or Docker's name for the host of a container. Every local setup uses
    these, so claiming one would point unrelated jobs at this recipe's instance. A single-label host (``SQLPROD01``) is
    claimed: on a corporate network it names one server, and a docker-compose service
    name that two recipes share shows up as a conflict."""
    host = urlsplit(namespace).hostname
    if not host:
        return False
    # A SQL Server named instance (host\\instance) is on the host before the backslash.
    host = host.partition("\\")[0]
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return host == "localhost" or host.endswith((".localhost", ".docker.internal"))
    # Python 3.10 does not look at the IPv4 address inside ::ffff:127.0.0.1.
    ip = getattr(ip, "ipv4_mapped", None) or ip
    return ip.is_loopback or ip.is_unspecified


def drop_local_addresses(
    claims: Sequence[ConnectionClaim], report: ConnectionClaimReport
) -> List[ConnectionClaim]:
    """The claims for a host-based platform minus local addresses, which are
    reported. Not for platforms keyed on something other than a host."""
    kept: List[ConnectionClaim] = []
    for claim in claims:
        if is_local_address(claim.key.namespace):
            report.addresses_not_claimed.append(claim.key.namespace)
        else:
            kept.append(claim)
    return kept


def make_fingerprint(kind: str, value: object, *, keep_case: bool = False) -> str:
    """A claim fingerprint: the kind of identity and its value, lowercased so the same
    server read twice gives the same string. ``keep_case`` is for identities that are
    case-sensitive, such as a Kafka cluster id."""
    fingerprint = f"{kind}:{value}"
    return fingerprint if keep_case else fingerprint.lower()


def read_fingerprint_or_report(
    report: ConnectionClaimReport,
    kind: str,
    read: Callable[[], Optional[str]],
    hint: str = "",
) -> Tuple[str, ...]:
    """The server's own identity as claim fingerprints. A claim is still made when the
    identity cannot be read; the report says why it has no fingerprint."""
    try:
        fingerprint = read()
    except Exception as e:
        logger.info(f"Could not read the {kind} fingerprint: {e}")
        report.fingerprint_unavailable = " ".join(
            part
            for part in (
                f"Could not read {kind}, so the claim has no fingerprint.",
                hint,
                f"Error: {e}",
            )
            if part
        )
        return ()
    return (fingerprint,) if fingerprint else ()


def _dedupe(claims: Sequence[ConnectionClaim]) -> List[ConnectionClaim]:
    seen = set()
    unique = []
    for claim in claims:
        if claim.key.id not in seen:
            seen.add(claim.key.id)
            unique.append(claim)
    return unique

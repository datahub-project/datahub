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
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Protocol, Sequence, Set, Tuple
from urllib.parse import urlsplit

from requests import HTTPError
from typing_extensions import LiteralString

from datahub.configuration.common import OperationalError
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.report import Report
from datahub.ingestion.connection_registry.namespace import ConnectionKey, key_platform
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimOutcome,
    PlatformInstanceClaimRelease,
    PlatformInstanceRunResult,
)
from datahub.ingestion.source_report.ingestion_stage import (
    PLATFORM_INSTANCE_CLAIMS,
    IngestionHighStage,
    IngestionStageContext,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
    DataPlatformConnectionParticipantClass,
)
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)

_AUTHORIZATION_STATUSES = (401, 403)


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


@dataclass
class ConnectionClaimReport(Report):
    claims_written: LossyList[str] = field(default_factory=LossyList)
    claims_unchanged: int = 0
    # Claims a manual (higher-precedence) claim for another instance kept from changing.
    claims_rejected: LossyList[str] = field(default_factory=LossyList)
    # Connections that recipes reach with different platform instances (no instance
    # counts as one). Each entry says whether the claim still resolves: an established
    # claim keeps its instance, one that never resolved stays off until they agree.
    claims_conflicted: LossyList[str] = field(default_factory=LossyList)
    # Claims for the right instance whose recipes disagree on env. The claim's env is
    # cleared, so consumers keep their own env instead of whichever recipe ran first.
    claims_env_conflicts: LossyList[str] = field(default_factory=LossyList)
    # Claims this recipe joined for the same instance although its server fingerprints
    # share none of the claim's: two servers behind one address use one platform
    # instance, so their tables already collide under it.
    claims_shared_instance: LossyList[str] = field(default_factory=LossyList)
    # Addresses this recipe reaches without a platform_instance. A connector never holds
    # a claim with no instance. A claim this pipeline alone held is withdrawn (retired, no
    # instance); on a claim other recipes make, the recipe is listed as a conflict.
    addresses_without_instance: LossyList[str] = field(default_factory=LossyList)
    # Connections an operator soft-deleted. They no longer resolve, and the connector
    # does not claim them again: undoing an operator's removal is the operator's call.
    claims_deleted: LossyList[str] = field(default_factory=LossyList)
    # Claims a higher-precedence origin (usually a person) made for this instance with
    # another env, or retired. This run leaves them as they are: a connector must not
    # undo a decision made by hand.
    claims_outranked: LossyList[str] = field(default_factory=LossyList)
    claims_failed: LossyList[str] = field(default_factory=LossyList)
    # The subset of claims_failed that DataHub refused with 401 or 403.
    claims_unauthorized: LossyList[str] = field(default_factory=LossyList)
    # Why nothing was claimed when that is expected: no DataHub connection, a dry run,
    # a recipe without a pipeline name, a server without the registry.
    claims_skipped: Optional[str] = None
    # Why the claim set may be missing addresses it would normally hold. Nothing is
    # retired on such a run, so a transient read failure cannot retire an alias.
    claims_incomplete: Optional[str] = None
    # Addresses that were not claimed: local ones (localhost, loopback IPs), because
    # every local setup uses them, and ones that are not a host and port to key a claim
    # on. The source's other addresses are still claimed.
    addresses_not_claimed: LossyList[str] = field(default_factory=LossyList)
    # Why the server's own identity could not be read. The claim is still made, without
    # the fingerprint that would let a renamed server be recognized later.
    fingerprint_unavailable: Optional[str] = None
    # Claims this pipeline no longer presents: released while another pipeline still
    # presents them or they were made by hand, retired otherwise.
    claims_released: LossyList[str] = field(default_factory=LossyList)
    claims_retired: LossyList[str] = field(default_factory=LossyList)


@dataclass
class ConnectionClaimsReportMixin:
    """For the report of a source that claims its connections."""

    platform_instance_claims: ConnectionClaimReport = field(
        default_factory=ConnectionClaimReport
    )


class _ClaimingSourceReport(Protocol):
    platform_instance_claims: ConnectionClaimReport

    def warning(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
    ) -> None: ...

    def info(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
    ) -> None: ...

    def new_stage(
        self, stage: str, high_stage: IngestionHighStage = ...
    ) -> IngestionStageContext: ...


def _is_authorization_error(error: Exception) -> bool:
    # The status can sit on a wrapped error: a refusal without a JSON body (from a proxy,
    # say) reaches us as a decode error raised while handling the HTTPError.
    seen: Set[int] = set()
    current: Optional[BaseException] = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        status: object = None
        if isinstance(current, OperationalError):
            status = current.info.get("status")
        elif isinstance(current, HTTPError) and current.response is not None:
            status = current.response.status_code
        if status in _AUTHORIZATION_STATUSES:
            return True
        current = current.__cause__ or current.__context__
    return False


def _record_failure(
    report: ConnectionClaimReport, entry: str, error: Exception
) -> None:
    report.claims_failed.append(entry)
    if _is_authorization_error(error):
        report.claims_unauthorized.append(entry)


def claimants(info: DataPlatformConnectionInfoClass) -> List[str]:
    """The pipelines that hold the claim: the participants on its instance."""
    return [p.pipeline for p in info.participants if p.instance == info.instance]


def disagreeing(
    info: DataPlatformConnectionInfoClass,
) -> List[DataPlatformConnectionParticipantClass]:
    """The participants that reach the connection with another instance, or with none."""
    return [p for p in info.participants if p.instance != info.instance]


def is_disputed(info: DataPlatformConnectionInfoClass) -> bool:
    """Whether recipes reach this connector claim's connection with a different
    platform instance (no instance counts as one). Every run of those recipes warns;
    whether the claim still resolves is ``is_conflicted``. A manual claim is never
    disputed: it is how an operator pins a server the recipes disagree on."""
    return info.origin != DataPlatformConnectionClaimOriginClass.MANUAL and bool(
        disagreeing(info)
    )


def is_conflicted(info: DataPlatformConnectionInfoClass) -> bool:
    """Whether this claim does not resolve because recipes disagree on its instance.
    An established active claim keeps resolving when a newcomer disagrees: consumers
    already use its instance, and taking it away would turn working lineage into
    ghosts. Mirrors PlatformInstanceRegistryCache on the server, which leaves such a
    claim out of the snapshot and lists it as conflicted instead."""
    return is_disputed(info) and not (
        info.established and info.state == DataPlatformConnectionClaimStateClass.ACTIVE
    )


class Resolution(Enum):
    """What consumers do with a claim. Computed here and by PlatformInstanceRegistryCache
    on the server, both checked against the conflictRule block of
    namespace_test_vectors.json, so every reader agrees."""

    # Consumers use its instance (or no instance) and env.
    RESOLVES = "RESOLVES"
    # As RESOLVES, but a recipe disagrees; consumers say so when they use it.
    RESOLVES_DISPUTED = "RESOLVES_DISPUTED"
    # Recipes disagree and the claim does not resolve: consumers build URNs as with no
    # claim, and can say why.
    CONFLICTED = "CONFLICTED"
    # Nobody holds an instance on it (state WITHDRAWN): it resolves like no claim.
    WITHDRAWN = "WITHDRAWN"


def resolution(info: DataPlatformConnectionInfoClass) -> Resolution:
    if is_conflicted(info):
        return Resolution.CONFLICTED
    if info.state == DataPlatformConnectionClaimStateClass.WITHDRAWN:
        return Resolution.WITHDRAWN
    if is_disputed(info):
        return Resolution.RESOLVES_DISPUTED
    return Resolution.RESOLVES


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
        _record_failure(report, f"Could not report the connection claims: {e}", e)
        return
    if result is None:
        report.claims_skipped = (
            "This DataHub server has no platform instance registry: connections "
            "were not claimed."
        )
        return
    try:
        _record_result(report, result, unique)
    except (AttributeError, KeyError, TypeError) as e:
        # A proxy or a mismatched server can answer with something else; ingestion
        # must carry on either way.
        logger.warning(f"Unexpected answer to the claim report: {e}")
        report.claims_failed.append(f"The server's answer to the claim report: {e}")


def _record_result(
    report: ConnectionClaimReport,
    result: PlatformInstanceRunResult,
    claims: Sequence[ConnectionClaim],
) -> None:
    if not isinstance(result, dict):
        raise TypeError(f"expected an object, got {type(result).__name__}")
    instances = {claim.key.namespace: claim.instance for claim in claims}
    for outcome in result.get("claims", []):
        _record_outcome(report, outcome, instances)
    for entry in result.get("released", []):
        report.claims_released.append(_release_name(entry))
    for entry in result.get("retired", []):
        report.claims_retired.append(_release_name(entry))
    for entry in result.get("failed", []):
        report.claims_failed.append(f"{_release_name(entry)}: {entry.get('reason')}")
    for entry in result.get("unauthorized", []):
        report.claims_unauthorized.append(_release_name(entry))
    not_released = result.get("notReleased")
    if not_released and not report.claims_incomplete:
        report.claims_incomplete = not_released


def _key_platforms(platform_name: str, claims: Sequence[ConnectionClaim]) -> List[str]:
    """The platforms a source's run may release claims on: its own, and those of the
    claims it built. Without them GMS falls back to the claims' platforms, so a run of a
    source that found nothing would release this pipeline's claims on every platform."""
    return sorted({key_platform(platform_name)} | {c.key.platform for c in claims})


def _release_name(entry: PlatformInstanceClaimRelease) -> str:
    return entry.get("namespace") or entry["urn"]


_WRITTEN = ("CREATE", "JOIN", "MOVE")

# The notices a run report lists, by kind.
_NOTICE_FIELDS = {
    "REJECTED": "claims_rejected",
    "OUTRANKED": "claims_outranked",
    "ENV_CONFLICT": "claims_env_conflicts",
    "SHARED_INSTANCE": "claims_shared_instance",
    "CONFLICTED": "claims_conflicted",
}


def _record_outcome(
    report: ConnectionClaimReport,
    outcome: PlatformInstanceClaimOutcome,
    instances: Dict[str, Optional[str]],
) -> None:
    namespace = outcome.get("namespace", "")
    status = outcome.get("status")
    transition = outcome.get("transition")
    instance = instances.get(namespace)
    error = None
    for notice in outcome.get("notices", []):
        field_name = _NOTICE_FIELDS.get(notice["kind"])
        if field_name is not None:
            getattr(report, field_name).append(notice["text"])
        elif notice["kind"] == "ERROR":
            error = notice["text"]
    # A run without an instance never counts as an unchanged claim: it holds none.
    if status == "UNCHANGED" and instance is not None:
        report.claims_unchanged += 1
    if status == "DELETED":
        report.claims_deleted.append(namespace)
    elif status == "UNAUTHORIZED":
        report.claims_unauthorized.append(namespace)
    elif status in ("REJECTED_KEY", "FAILED"):
        report.claims_failed.append(f"{namespace}: {error}")
    elif status == "WRITTEN" and transition == "WITHDRAW":
        report.claims_retired.append(namespace)
    elif status == "WRITTEN" and transition in _WRITTEN:
        report.claims_written.append(f"{namespace} -> {instance or 'no instance'}")


def claim_platform_instance_connections(
    ctx: PipelineContext,
    report: _ClaimingSourceReport,
    build_claims: Callable[[], Sequence[ConnectionClaim]],
    platform_name: str,
    *,
    enabled: bool,
) -> None:
    """What a source calls to claim its connections. ``enabled`` is the source's
    ``claim_platform_instance_connections`` option. ``build_claims`` may query the
    source system (e.g. for a fingerprint); it is not called without a DataHub
    connection, and a claim it cannot build is reported, never raised. A source with
    claiming turned off still releases the claims an earlier run of its pipeline made."""
    if ctx.dry_run_mode or ctx.preview_mode:
        report.platform_instance_claims.claims_skipped = (
            "Dry run or preview: connections were not claimed or released."
        )
        return
    if not enabled and (ctx.graph is None or ctx.pipeline_name is None):
        return
    with report.new_stage(PLATFORM_INSTANCE_CLAIMS):
        if enabled:
            _claim_and_report(ctx, report, build_claims, platform_name)
        else:
            _release_when_disabled(ctx, report, platform_name)


def _release_when_disabled(
    ctx: PipelineContext, report: _ClaimingSourceReport, platform_name: str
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
        platforms=_key_platforms(platform_name, []),
    )
    if claims_report.claims_failed:
        report.info(
            title="Platform instance claims not released",
            message="Claiming is turned off, and the claims an earlier run of this "
            "pipeline made could not be released. They stay until a run releases them "
            "or they are edited by hand.",
            context=str(list(claims_report.claims_failed)),
        )


@dataclass(frozen=True)
class _Notice:
    """One report entry a claiming run raises when a ConnectionClaimReport field is set."""

    field: str
    warning: bool
    title: LiteralString
    message: LiteralString


# In the order the run reports them. Only a claim someone has to fix warns: a failed or
# refused claim, a recipe a higher claim rejects, and two servers sharing one instance, whose
# tables overwrite each other. The rest are expected outcomes and stay informational.
_NOTICES: Tuple[_Notice, ...] = (
    _Notice(
        "claims_failed",
        warning=True,
        title="Platform instance claim failed",
        message=(
            "A connection claim could not be built, written or released, so "
            "consumers may not resolve this connector's platform instance. The context "
            "has the error for each claim."
        ),
    ),
    _Notice(
        "claims_unauthorized",
        warning=True,
        title="Platform instance claim not authorized",
        message=(
            "DataHub refused a connection claim for lack of permission. Check "
            "that the ingestion token may create and edit dataPlatformConnection "
            "entities."
        ),
    ),
    _Notice(
        "claims_incomplete",
        warning=False,
        title="Platform instance claims incomplete",
        message=(
            "Some addresses could not be read, or a claim could not be written, "
            "so this run claimed what it could and released nothing."
        ),
    ),
    _Notice(
        "addresses_without_instance",
        warning=False,
        title="Platform instance not claimed without an instance",
        message=(
            "This recipe sets no platform_instance, so its connections were "
            "not claimed: consumers keep building URNs without one. Where another "
            "recipe claims the same server with an instance, this recipe is listed as "
            "disagreeing with that claim."
        ),
    ),
    _Notice(
        "claims_skipped",
        warning=False,
        title="Platform instance claims skipped",
        message=("This run did not claim its connections."),
    ),
    _Notice(
        "claims_conflicted",
        warning=False,
        title="Platform instance differs between recipes",
        message=(
            "Recipes ingest this server with different platform instances (no "
            "instance counts as one). A server should have one platform instance: give "
            "every recipe that ingests it the same one, or pin it with a manual claim. "
            "Until then the claim keeps the instance consumers already resolve it to, "
            "so the other recipe's tables are not matched. If the recipe that claimed "
            "first is the wrong one, fix or remove it; a claim that never resolved "
            "stays off and consumers build URNs as they would without the registry. See "
            "https://docs.datahub.com/docs/platform-instances/"
        ),
    ),
    _Notice(
        "claims_rejected",
        warning=True,
        title="Platform instance claim rejected",
        message=(
            "This connection is claimed by hand for a different platform "
            "instance. Consumers keep resolving to that claim."
        ),
    ),
    _Notice(
        "claims_outranked",
        warning=False,
        title="Platform instance claim left as made by hand",
        message=(
            "This connection is claimed for the same platform instance by hand "
            "(or by a higher-precedence origin) with a different env, or that claim is "
            "retired. This run left its env and state as they are; edit the claim to "
            "change them."
        ),
    ),
    _Notice(
        "claims_env_conflicts",
        warning=False,
        title="Platform instance claim env differs",
        message=(
            "This connection is claimed for the same platform instance by "
            "recipes with different envs, so the claim carries no env and consumers "
            "keep their own."
        ),
    ),
    _Notice(
        "claims_shared_instance",
        warning=True,
        title="Two servers use the same platform instance",
        message=(
            "This connection's claim is held by another recipe whose server has "
            "a different identity, for the same platform instance. Both servers' tables "
            "share that instance, so tables with the same name and env overwrite each "
            "other. "
            "Give each server its own platform_instance. See "
            "https://docs.datahub.com/docs/platform-instances/"
        ),
    ),
    _Notice(
        "claims_deleted",
        warning=False,
        title="Platform instance claim deleted",
        message=(
            "This connection's claim was soft-deleted, so consumers no longer "
            "resolve its platform instance. The connector does not claim it again: "
            "restore it, or hard-delete it so the next run claims it anew."
        ),
    ),
    _Notice(
        "addresses_not_claimed",
        warning=False,
        title="Platform instance claim skipped for an address",
        message=(
            "This connection was not claimed, so consumers do not resolve its "
            "platform instance. A localhost or loopback address means a different "
            "server on every machine; connect through the server's network name to "
            "claim it. Any other address listed could not be read as a host and port."
        ),
    ),
)


def _claim_and_report(
    ctx: PipelineContext,
    report: _ClaimingSourceReport,
    build_claims: Callable[[], Sequence[ConnectionClaim]],
    platform_name: str,
) -> None:
    claims_report = report.platform_instance_claims
    claims: Sequence[ConnectionClaim] = []
    complete = True
    if ctx.graph is not None:
        try:
            claims = build_claims()
        except Exception as e:
            logger.info(f"Could not build the {platform_name} connection claims: {e}")
            _record_failure(claims_report, str(e), e)
            # An incomplete run releases nothing: claiming nothing here would otherwise
            # release every claim this pipeline holds.
            complete = False
    claim_connections(
        ctx.graph,
        claims,
        claims_report,
        pipeline_name=ctx.pipeline_name,
        complete=complete,
        platforms=_key_platforms(platform_name, claims),
    )
    for notice in _NOTICES:
        value = getattr(claims_report, notice.field)
        if not value:
            continue
        context = value if isinstance(value, str) else str(list(value))
        raise_notice = report.warning if notice.warning else report.info
        raise_notice(title=notice.title, message=notice.message, context=context)


def is_local_address(namespace: str) -> bool:
    """Whether an address only ever means the machine the client runs on: ``localhost``
    or a loopback IP. Every local setup uses these, so claiming one would point
    unrelated jobs at this recipe's instance. A single-label host (``SQLPROD01``) is
    claimed: on a corporate network it names one server, and a docker-compose service
    name that two recipes share shows up as a conflict."""
    host = urlsplit(namespace).hostname
    if not host:
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return host == "localhost" or host.endswith(".localhost")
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

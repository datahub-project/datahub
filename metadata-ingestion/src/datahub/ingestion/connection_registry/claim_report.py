"""What a claiming run records, and the warnings and infos it raises from it.

``claims`` reports a run to GMS; this module turns GMS's answer into the source's report,
so the rules for which outcome warns live in one place.
"""

import logging
from dataclasses import dataclass, field
from typing import Mapping, Optional, Protocol, Set, Tuple

from requests import HTTPError
from typing_extensions import LiteralString

from datahub.configuration.common import OperationalError
from datahub.ingestion.api.report import Report
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimOutcome,
    PlatformInstanceClaimRelease,
    PlatformInstanceRunResult,
)
from datahub.ingestion.source_report.ingestion_stage import (
    IngestionHighStage,
    IngestionStageContext,
)
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)


_AUTHORIZATION_STATUSES = (401, 403)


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
    # a claim with no instance. A claim this pipeline alone held is withdrawn; on a claim
    # other recipes make, the recipe is listed as a conflict; on an address nobody
    # claimed, it is listed on a claim that resolves to nothing.
    addresses_without_instance: LossyList[str] = field(default_factory=LossyList)
    # Connections an operator soft-deleted. They no longer resolve, and the connector
    # does not claim them again: undoing an operator's removal is the operator's call.
    claims_deleted: LossyList[str] = field(default_factory=LossyList)
    # Manual claims for this instance with another env. The recipe joins them, but their
    # env stays: a connector must not undo a decision made by hand.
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


class ClaimingSourceReport(Protocol):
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


def is_authorization_error(error: Exception) -> bool:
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


def record_failure(report: ConnectionClaimReport, entry: str, error: Exception) -> None:
    report.claims_failed.append(entry)
    if is_authorization_error(error):
        report.claims_unauthorized.append(entry)


def record_result(
    report: ConnectionClaimReport,
    result: PlatformInstanceRunResult,
    instances: Mapping[str, Optional[str]],
) -> None:
    """Records GMS's answer; ``instances`` maps each namespace the run claimed to the
    instance it claimed it for."""
    if not isinstance(result, dict):
        raise TypeError(f"expected an object, got {type(result).__name__}")
    for outcome in result.get("claims", []):
        _record_outcome(report, outcome, instances)
    for entry in result.get("released", []):
        report.claims_released.append(_release_name(entry))
    for entry in result.get("retired", []):
        report.claims_retired.append(_release_name(entry))
    for entry in result.get("failed", []):
        report.claims_failed.append(f"{_release_name(entry)}: {entry.get('reason')}")
    for entry in result.get("unauthorized", []):
        reason = entry.get("reason")
        report.claims_unauthorized.append(
            f"{_release_name(entry)}: {reason}" if reason else _release_name(entry)
        )
    not_released = result.get("notReleased")
    if not_released and not report.claims_incomplete:
        report.claims_incomplete = not_released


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
    instances: Mapping[str, Optional[str]],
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
    # A run without an instance never counts as an unchanged claim: it holds none. Nor
    # does one a manual claim outranks: it is only listed on that claim.
    if status == "UNCHANGED" and instance is not None and transition != "REJECTED":
        report.claims_unchanged += 1
    if status == "DELETED":
        report.claims_deleted.append(namespace)
    elif status == "UNAUTHORIZED":
        report.claims_unauthorized.append(
            f"{namespace}: {error}" if error else namespace
        )
    elif status in ("REJECTED_KEY", "FAILED"):
        report.claims_failed.append(f"{namespace}: {error}")
    elif status == "WRITTEN" and transition == "WITHDRAW":
        report.claims_retired.append(namespace)
    elif status == "WRITTEN" and transition in _WRITTEN:
        report.claims_written.append(f"{namespace} -> {instance or 'no instance'}")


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
            "DataHub refused a connection claim for lack of permission. The context "
            "gives the reason when the recipe was last run by another user or token; "
            "otherwise check that the ingestion token may create and edit "
            "dataPlatformConnection entities."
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
            "not claimed for one: consumers keep building URNs without one. DataHub "
            "records that the recipe reaches them, so a recipe that claims the same "
            "server with an instance is reported as disagreeing."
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
            "so the other recipe's tables are not matched; a claim that never resolved "
            "stays off and consumers build URNs as they would without the registry. "
            "The context names each recipe's pipeline and the instance it uses. If the "
            "recipe that claimed first is the wrong one, or a recipe is no longer used, "
            "remove it with `datahub platform-instance release <address> --pipeline "
            "<name>`. To fix a wrong instance, change it in the recipe that set it rather "
            "than creating a new recipe: a recipe that keeps its pipeline_name moves the "
            "claim on its next run. See "
            "https://docs.datahub.com/docs/platform-instances/"
        ),
    ),
    _Notice(
        "claims_rejected",
        warning=True,
        title="Platform instance claim rejected",
        message=(
            "DataHub kept this connection's claim as it is: it is claimed by hand for "
            "a different platform instance, or it is an alias of another address. "
            "Consumers keep resolving to that claim."
        ),
    ),
    _Notice(
        "claims_outranked",
        warning=False,
        title="Platform instance claim left as made by hand",
        message=(
            "This connection is claimed for the same platform instance by hand "
            "with a different env. The claim keeps its env; edit the claim to change it."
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
            "claim it. Any other address listed could not be read as a host and port, "
            "or the source's settings mean its client may not connect to it as written."
        ),
    ),
)


def raise_notices(report: ClaimingSourceReport) -> None:
    """Turns what the claims report recorded into the run's warnings and infos."""
    claims_report = report.platform_instance_claims
    for notice in _NOTICES:
        value = getattr(claims_report, notice.field)
        if not value:
            continue
        context = value if isinstance(value, str) else str(list(value))
        raise_notice = report.warning if notice.warning else report.info
        raise_notice(title=notice.title, message=notice.message, context=context)

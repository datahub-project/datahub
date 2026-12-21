import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Protocol, Set

from pydantic import Field

from datahub.configuration.common import ConfigModel
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.connection_registry.admin import DISPUTED
from datahub.ingestion.connection_registry.claim_report import is_authorization_error
from datahub.ingestion.graph.client import (
    PlatformInstanceClaimListing,
    PlatformInstanceListedClaim,
    PlatformInstanceRunResult,
)
from datahub.metadata.urns import DataHubIngestionSourceUrn
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)


class ClaimsCleanupGraph(Protocol):
    """The part of ``DataHubGraph`` the cleanup uses."""

    def list_platform_instance_claims(
        self,
    ) -> Optional[PlatformInstanceClaimListing]: ...

    def exists(self, entity_urn: str) -> bool: ...

    def release_platform_instance_pipeline(
        self,
        pipeline: str,
        connections: Optional[List[str]] = None,
        dry_run: bool = False,
    ) -> Optional[PlatformInstanceRunResult]: ...


class _NotAllowed(Exception):
    """GMS refused the cleanup's token a release: it lacks the privilege."""


class PlatformInstanceClaimsCleanupConfig(ConfigModel):
    enabled: bool = Field(
        default=True,
        description="Remove ingestion sources that were deleted from the platform "
        "instance claims they made. A recipe deleted without a last run never releases "
        "its claims, and a disagreement it is part of never ends. Only "
        "pipelines named after an ingestion source (the default for recipes run from "
        "the UI) are checked: for any other pipeline name DataHub cannot tell a deleted "
        "recipe from one that has not run yet, so those are only reported.",
    )


@dataclass
class PlatformInstanceClaimsCleanupReport(SourceReport):
    # "<pipeline> from <claim urn>" for each deleted ingestion source taken off a claim.
    platform_instance_claims_released: LossyList[str] = field(default_factory=LossyList)
    # Claims whose recipes still disagree on the instance after the cleanup.
    platform_instance_claims_disputed: LossyList[str] = field(default_factory=LossyList)
    # Those of them that do not resolve: they never resolved with every recipe agreeing.
    platform_instance_claims_conflicted: LossyList[str] = field(
        default_factory=LossyList
    )
    # Pipelines on a disputed claim that are not ingestion sources, so whether their
    # recipe still exists is unknown. Release them by hand if it does not.
    platform_instance_claims_unverified_pipelines: LossyList[str] = field(
        default_factory=LossyList
    )


class PlatformInstanceClaimsCleanup:
    """Takes deleted ingestion sources off platform instance claims, as their own run
    would have if they had run once more without the server. GMS decides every release,
    a dry run included, with the planner a run uses."""

    def __init__(
        self,
        graph: ClaimsCleanupGraph,
        config: PlatformInstanceClaimsCleanupConfig,
        report: PlatformInstanceClaimsCleanupReport,
        dry_run: bool = False,
    ):
        self.graph = graph
        self.config = config
        self.report = report
        self.dry_run = dry_run
        self._source_exists: Dict[str, bool] = {}

    def run(self) -> None:
        listing = self.graph.list_platform_instance_claims()
        if listing is None:
            logger.info("The server has no platform instance registry; skipping.")
            return
        if not listing.get("complete", False):
            self.report.warning(
                title="Platform instance claims partly checked",
                message="The garbage collection token may not read every platform "
                "instance claim, so deleted ingestion sources on the others stay. Grant "
                "it READ on every dataPlatformConnection.",
            )
        claims = listing.get("claims", [])
        if not claims:
            return
        try:
            deleted = self._deleted_sources(claims)
        except Exception as e:
            self.report.warning(
                title="Platform instance claims not cleaned up",
                message="Could not tell which ingestion sources were deleted, so no "
                "claim was changed. The next run tries again.",
                exc=e,
            )
            return
        released_any = False
        for pipeline in deleted:
            try:
                released_any |= self._release(pipeline)
            except _NotAllowed as e:
                self.report.warning(
                    title="Platform instance claims not cleaned up",
                    message="DataHub refused to take deleted ingestion sources off "
                    "platform instance claims. The garbage collection token needs the "
                    "Manage Metadata Ingestion privilege.",
                    exc=e,
                )
                return
            except Exception as e:
                self.report.warning(
                    title="Platform instance claim not cleaned up",
                    message="Could not take a deleted ingestion source off its platform "
                    "instance claims. The next run tries again.",
                    context=pipeline,
                    exc=e,
                )
        if released_any and not self.dry_run:
            # Report what GMS holds now, not what it held before the releases.
            claims = (self.graph.list_platform_instance_claims() or {}).get(
                "claims", claims
            )
        self._report_disputed(claims)

    def _deleted_sources(self, claims: List[PlatformInstanceListedClaim]) -> List[str]:
        """The pipelines on these claims named after an ingestion source that no longer
        exists. Raises when a lookup fails, so a source that cannot be read is never taken
        for a deleted one."""
        candidates: Set[str] = set()
        for claim in claims:
            candidates.update(p for p in _pipelines(claim) if _source_urn(p))
        if not candidates:
            return []
        # A server that answers every lookup with not-found, such as one behind a
        # misrouted gateway, would make every ingestion source look deleted: check that a
        # claim it just listed is found first.
        listed = claims[0]["urn"]
        if not self.graph.exists(listed):
            self.report.warning(
                title="Platform instance claims not cleaned up",
                message="DataHub reported a platform instance claim it had just listed "
                "as missing, so lookups cannot tell a deleted ingestion source from a "
                "live one. No claim was changed.",
                context=listed,
            )
            return []
        return sorted(p for p in candidates if not self._exists(p))

    def _exists(self, pipeline: str) -> bool:
        if pipeline not in self._source_exists:
            self._source_exists[pipeline] = self.graph.exists(pipeline)
        return self._source_exists[pipeline]

    def _release(self, pipeline: str) -> bool:
        """Takes the pipeline off every claim GMS lets this token update; whether any
        claim changed (or, in a dry run, would)."""
        try:
            result = self.graph.release_platform_instance_pipeline(
                pipeline, dry_run=self.dry_run
            )
        except Exception as e:
            if is_authorization_error(e):
                raise _NotAllowed(str(e)) from e
            raise
        if result is None:
            return False
        released = [*result.get("released", []), *result.get("retired", [])]
        for release in released:
            entry = f"{pipeline} from {release['urn']}"
            if self.dry_run:
                logger.info(f"Dry run: would release {entry}")
            self.report.platform_instance_claims_released.append(entry)
        refused = [*result.get("unauthorized", []), *result.get("failed", [])]
        if refused:
            self.report.warning(
                title="Platform instance claim not cleaned up",
                message="DataHub did not take a deleted ingestion source off some "
                "platform instance claims. The next run tries again.",
                context=f"{pipeline} on {', '.join(r['urn'] for r in refused)}",
            )
        return bool(released)

    def _report_disputed(self, claims: List[PlatformInstanceListedClaim]) -> None:
        for claim in claims:
            if claim.get("resolution") not in DISPUTED:
                continue
            urn = claim["urn"]
            self.report.platform_instance_claims_disputed.append(urn)
            if claim.get("resolution") == "CONFLICTED":
                self.report.platform_instance_claims_conflicted.append(urn)
            for pipeline in _pipelines(claim):
                if _source_urn(pipeline) is None:
                    self.report.platform_instance_claims_unverified_pipelines.append(
                        f"{pipeline} on {urn}"
                    )


def _pipelines(claim: PlatformInstanceListedClaim) -> List[str]:
    """Every pipeline on a claim: those that hold it and those that disagree."""
    return [
        *claim.get("claimedBy", []),
        *(c["pipeline"] for c in claim.get("conflicts", [])),
    ]


def _source_urn(pipeline: str) -> Optional[DataHubIngestionSourceUrn]:
    """The ingestion source a pipeline is named after. A recipe run from the UI gets its
    source's URN as pipeline_name unless the recipe sets one."""
    if not pipeline.startswith(f"urn:li:{DataHubIngestionSourceUrn.ENTITY_TYPE}:"):
        return None
    try:
        return DataHubIngestionSourceUrn.from_string(pipeline)
    except Exception:
        return None

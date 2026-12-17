import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Protocol

from pydantic import Field

from datahub.configuration.common import ConfigModel
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.connection_registry.claims import (
    ClaimsGraph,
    is_conflicted,
    is_disputed,
    release_pipeline_claim,
    without_pipeline,
)
from datahub.ingestion.graph.client import StoredConnectionClaim
from datahub.metadata.schema_classes import DataPlatformConnectionInfoClass
from datahub.metadata.urns import DataHubIngestionSourceUrn
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)


class ClaimsCleanupGraph(ClaimsGraph, Protocol):
    """The part of ``DataHubGraph`` the cleanup uses."""

    def get_platform_instance_claims(
        self, include_soft_deleted: bool = False
    ) -> Optional[List[StoredConnectionClaim]]: ...

    def exists(self, entity_urn: str) -> bool: ...


class PlatformInstanceClaimsCleanupConfig(ConfigModel):
    enabled: bool = Field(
        default=True,
        description="Remove ingestion sources that were deleted from the platform "
        "instance claims they made. A recipe deleted without a last run never releases "
        "its claims, and a conflict it is part of keeps the server from resolving. Only "
        "pipelines named after an ingestion source (the default for recipes run from "
        "the UI) are checked: for any other pipeline name DataHub cannot tell a deleted "
        "recipe from one that has not run yet, so those are only reported.",
    )


@dataclass
class PlatformInstanceClaimsCleanupReport(SourceReport):
    # "<pipeline> from <claim urn>" for each deleted ingestion source taken off a claim.
    platform_instance_claims_released: LossyList[str] = field(default_factory=LossyList)
    # Claims whose recipes still disagree on the instance after the cleanup.
    platform_instance_claims_disputed: LossyList[str] = field(
        default_factory=LossyList
    )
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
    would have if they had run once more without the server."""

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
        self._lookups_work: Optional[bool] = None

    def run(self) -> None:
        claims = self.graph.get_platform_instance_claims()
        if claims is None:
            logger.info("The server has no platform instance registry; skipping.")
            return
        for claim in claims:
            if claim.removed:
                continue
            try:
                self._clean(claim)
            except Exception as e:
                self.report.warning(
                    title="Platform instance claim not cleaned up",
                    message="Could not take deleted ingestion sources off a platform "
                    "instance claim. The next run tries again.",
                    context=claim.urn,
                    exc=e,
                )

    def _clean(self, claim: StoredConnectionClaim) -> None:
        info: DataPlatformConnectionInfoClass = claim.info
        for pipeline in _pipelines(info):
            if not self._is_deleted_source(pipeline) or not self._lookups_confirmed(
                claim.urn
            ):
                continue
            entry = f"{pipeline} from {claim.urn}"
            if self.dry_run:
                logger.info(f"Dry run: would release {entry}")
                self.report.platform_instance_claims_released.append(entry)
                info = without_pipeline(info, pipeline) or info
                continue
            written = release_pipeline_claim(self.graph, claim.urn, pipeline)
            if written is not None:
                info = written
                self.report.platform_instance_claims_released.append(entry)
        if is_disputed(info):
            self.report.platform_instance_claims_disputed.append(claim.urn)
            if is_conflicted(info):
                self.report.platform_instance_claims_conflicted.append(claim.urn)
            for pipeline in _pipelines(info):
                if _source_urn(pipeline) is None:
                    self.report.platform_instance_claims_unverified_pipelines.append(
                        f"{pipeline} on {claim.urn}"
                    )

    def _is_deleted_source(self, pipeline: str) -> bool:
        if _source_urn(pipeline) is None:
            return False
        if pipeline not in self._source_exists:
            # Raises when the lookup fails, so a source that cannot be read is never
            # taken for a deleted one.
            self._source_exists[pipeline] = self.graph.exists(pipeline)
        return not self._source_exists[pipeline]

    def _lookups_confirmed(self, claim_urn: str) -> bool:
        """Whether a lookup finds an entity that exists: the claim just listed. A server
        that answers every lookup with not-found, such as one behind a misrouted gateway,
        would otherwise make every ingestion source look deleted."""
        if self._lookups_work is None:
            self._lookups_work = self.graph.exists(claim_urn)
            if not self._lookups_work:
                self.report.warning(
                    title="Platform instance claims not cleaned up",
                    message="DataHub reported a platform instance claim it had just "
                    "listed as missing, so lookups cannot tell a deleted ingestion "
                    "source from a live one. No claim was changed.",
                    context=claim_urn,
                )
        return self._lookups_work


def _pipelines(info: DataPlatformConnectionInfoClass) -> List[str]:
    # A pipeline listed both ways is handled, and reported, once.
    return list(
        dict.fromkeys(list(info.claimedBy) + [c.pipeline for c in info.conflicts])
    )


def _source_urn(pipeline: str) -> Optional[DataHubIngestionSourceUrn]:
    """The ingestion source a pipeline is named after. A recipe run from the UI gets its
    source's URN as pipeline_name unless the recipe sets one."""
    if not pipeline.startswith(f"urn:li:{DataHubIngestionSourceUrn.ENTITY_TYPE}:"):
        return None
    try:
        return DataHubIngestionSourceUrn.from_string(pipeline)
    except Exception:
        return None

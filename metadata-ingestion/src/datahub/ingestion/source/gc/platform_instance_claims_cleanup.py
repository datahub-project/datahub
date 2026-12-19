import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Protocol, Type

import requests
from pydantic import Field

from datahub.configuration.common import ConfigModel
from datahub.emitter.mce_builder import Aspect
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.connection_registry.claims import (
    Resolution,
    resolution,
)
from datahub.ingestion.graph.client import (
    PlatformInstanceRunResult,
    StoredConnectionClaim,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionInfoClass,
    DataPlatformConnectionParticipantClass,
)
from datahub.metadata.urns import DataHubIngestionSourceUrn
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)


class ClaimsCleanupGraph(Protocol):
    """The part of ``DataHubGraph`` the cleanup uses."""

    def get_platform_instance_claims(
        self, include_soft_deleted: bool = False
    ) -> Optional[List[StoredConnectionClaim]]: ...

    def exists(self, entity_urn: str) -> bool: ...

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[Aspect], version: int = 0
    ) -> Optional[Aspect]: ...

    def release_platform_instance_pipeline(
        self, pipeline: str, connections: Optional[List[str]] = None
    ) -> Optional[PlatformInstanceRunResult]: ...


class _NotAllowed(Exception):
    """GMS refused the cleanup's token every release: it lacks the privilege."""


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
                info = _without(info, pipeline)
                continue
            result = self._release(pipeline, claim.urn)
            if result is None:
                return
            if result.get("unauthorized") or result.get("failed"):
                self.report.warning(
                    title="Platform instance claim not cleaned up",
                    message="DataHub refused to take a deleted ingestion source off a "
                    "platform instance claim. The next run tries again.",
                    context=f"{entry}: {result.get('failed') or 'not allowed'}",
                )
                continue
            if result.get("released") or result.get("retired"):
                self.report.platform_instance_claims_released.append(entry)
                info = (
                    self.graph.get_aspect(claim.urn, DataPlatformConnectionInfoClass)
                    or info
                )
        state = resolution(info)
        if state in (Resolution.RESOLVES_DISPUTED, Resolution.CONFLICTED):
            self.report.platform_instance_claims_disputed.append(claim.urn)
            if state == Resolution.CONFLICTED:
                self.report.platform_instance_claims_conflicted.append(claim.urn)
            for pipeline in _pipelines(info):
                if _source_urn(pipeline) is None:
                    self.report.platform_instance_claims_unverified_pipelines.append(
                        f"{pipeline} on {claim.urn}"
                    )

    def _release(
        self, pipeline: str, claim_urn: str
    ) -> Optional[PlatformInstanceRunResult]:
        """GMS decides the release with the planner a run uses; None when it has no
        endpoint for it."""
        try:
            return self.graph.release_platform_instance_pipeline(pipeline, [claim_urn])
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 403:
                raise _NotAllowed(str(e)) from e
            raise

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


def _without(
    info: DataPlatformConnectionInfoClass, pipeline: str
) -> DataPlatformConnectionInfoClass:
    """The claim as a dry run reports it: without the pipeline's record. GMS may also
    retire it, which only this approximation leaves out."""
    kept: List[DataPlatformConnectionParticipantClass] = [
        p for p in info.participants if p.pipeline != pipeline
    ]
    copy = DataPlatformConnectionInfoClass.from_obj(info.to_obj())
    copy.participants = kept
    return copy


def _pipelines(info: DataPlatformConnectionInfoClass) -> List[str]:
    return [p.pipeline for p in info.participants]


def _source_urn(pipeline: str) -> Optional[DataHubIngestionSourceUrn]:
    """The ingestion source a pipeline is named after. A recipe run from the UI gets its
    source's URN as pipeline_name unless the recipe sets one."""
    if not pipeline.startswith(f"urn:li:{DataHubIngestionSourceUrn.ENTITY_TYPE}:"):
        return None
    try:
        return DataHubIngestionSourceUrn.from_string(pipeline)
    except Exception:
        return None

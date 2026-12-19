from typing import Dict, List, Optional, Sequence, Set, Tuple, Type

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.connection_registry.claims import (
    Resolution,
    claimants,
    disagreeing,
    resolution,
)
from datahub.ingestion.graph.client import (
    ClaimedConnectionUrns,
    PlatformInstanceSnapshot,
    StoredConnectionClaim,
)
from datahub.ingestion.source.gc.platform_instance_claims_cleanup import (
    PlatformInstanceClaimsCleanup,
    PlatformInstanceClaimsCleanupConfig,
    PlatformInstanceClaimsCleanupReport,
)
from datahub.metadata.schema_classes import (
    DataPlatformConnectionClaimOriginClass,
    DataPlatformConnectionClaimStateClass,
    DataPlatformConnectionInfoClass,
    DataPlatformConnectionParticipantClass,
    StatusClass,
)

CLAIM = "urn:li:dataPlatformConnection:(urn:li:dataPlatform:postgres,abc)"
OLD_SOURCE = "urn:li:dataHubIngestionSource:old-postgres"
NEW_SOURCE = "urn:li:dataHubIngestionSource:new-postgres"


def _instance(name: str) -> str:
    return f"urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,{name})"


def _claim(
    claimed_by: List[str], conflicts: Dict[str, Optional[str]]
) -> DataPlatformConnectionInfoClass:
    return DataPlatformConnectionInfoClass(
        platform="urn:li:dataPlatform:postgres",
        connectionNamespace="db.example.com:5432",
        instance=_instance("wrong_name"),
        participants=[
            DataPlatformConnectionParticipantClass(
                pipeline=p, instance=_instance("wrong_name")
            )
            for p in claimed_by
        ]
        + [
            DataPlatformConnectionParticipantClass(
                pipeline=p, instance=_instance(i) if i else None
            )
            for p, i in conflicts.items()
        ],
        origin=DataPlatformConnectionClaimOriginClass.CONNECTOR,
        state=DataPlatformConnectionClaimStateClass.ACTIVE,
    )


class _FakeGraph:
    def __init__(self, claim: DataPlatformConnectionInfoClass, sources: Set[str]):
        self.stored = {CLAIM: claim}
        self.sources = sources
        self.written: List[MetadataChangeProposalWrapper] = []
        self.lookup_fails = False
        self.misrouted = False

    def get_platform_instance_claims(
        self, include_soft_deleted: bool = False
    ) -> Optional[List[StoredConnectionClaim]]:
        return [StoredConnectionClaim(u, i, False) for u, i in self.stored.items()]

    def exists(self, entity_urn: str) -> bool:
        if self.lookup_fails:
            raise RuntimeError("GMS unavailable")
        if self.misrouted:
            return False
        return entity_urn in self.sources or entity_urn in self.stored

    def get_aspect_with_version(
        self, entity_urn: str, aspect_type: Type[DataPlatformConnectionInfoClass]
    ) -> Tuple[Optional[DataPlatformConnectionInfoClass], str]:
        return self.stored.get(entity_urn), "1"

    def emit_mcp(
        self,
        mcp: MetadataChangeProposalWrapper,
        *,
        emit_mode: Optional[EmitMode] = None,
    ) -> object:
        assert mcp.entityUrn is not None
        assert isinstance(mcp.aspect, DataPlatformConnectionInfoClass)
        self.written.append(mcp)
        self.stored[mcp.entityUrn] = mcp.aspect
        return None

    def is_version_conflict(self, error: Exception) -> bool:
        return False

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[StatusClass]
    ) -> Optional[StatusClass]:
        return None

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]:
        return None

    def get_claims_listing(
        self, pipeline_name: str, platforms: Optional[Sequence[str]] = None
    ) -> Optional[ClaimedConnectionUrns]:
        return None


def _clean(
    graph: _FakeGraph, dry_run: bool = False
) -> PlatformInstanceClaimsCleanupReport:
    report = PlatformInstanceClaimsCleanupReport()
    PlatformInstanceClaimsCleanup(
        graph,
        PlatformInstanceClaimsCleanupConfig(),
        report,
        dry_run=dry_run,
    ).run()
    return report


def test_a_deleted_source_listed_as_a_conflict_is_released() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )

    report = _clean(graph)

    stored = graph.stored[CLAIM]
    assert disagreeing(stored) == []
    assert resolution(stored) == Resolution.RESOLVES
    assert list(report.platform_instance_claims_released) == [
        f"{OLD_SOURCE} from {CLAIM}"
    ]
    assert list(report.platform_instance_claims_conflicted) == []


def test_a_deleted_claimant_retires_the_claim_until_the_new_source_takes_it_over() -> (
    None
):
    # A source set up with the wrong instance, then replaced by a new source.
    graph = _FakeGraph(
        _claim([OLD_SOURCE], {NEW_SOURCE: "right_name"}), sources={NEW_SOURCE}
    )

    report = _clean(graph)

    stored = graph.stored[CLAIM]
    assert claimants(stored) == []
    assert stored.state == DataPlatformConnectionClaimStateClass.RETIRED
    # Still unresolved: the new source's next run takes the claim over.
    assert resolution(stored) == Resolution.CONFLICTED
    assert list(report.platform_instance_claims_conflicted) == [CLAIM]


def test_existing_sources_and_other_pipeline_names_are_left_alone() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {"cli_postgres_recipe": None}), sources={NEW_SOURCE}
    )

    report = _clean(graph)

    assert graph.written == []
    assert list(report.platform_instance_claims_disputed) == [CLAIM]
    assert list(report.platform_instance_claims_conflicted) == [CLAIM]
    assert list(report.platform_instance_claims_unverified_pipelines) == [
        f"cli_postgres_recipe on {CLAIM}"
    ]


def test_dry_run_reports_without_writing() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )

    report = _clean(graph, dry_run=True)

    assert graph.written == []
    assert len(report.platform_instance_claims_released) == 1
    # Reported as the claim would be after the release, which no longer disagrees.
    assert list(report.platform_instance_claims_conflicted) == []


def test_nothing_is_released_when_lookups_miss_a_claim_just_listed() -> None:
    # A misrouted server answers every lookup with not-found: every source would look
    # deleted.
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )
    graph.misrouted = True

    report = _clean(graph)

    assert graph.written == []
    assert list(report.platform_instance_claims_released) == []
    assert len(report.warnings) == 1


def test_a_source_that_cannot_be_looked_up_is_not_taken_for_deleted() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )
    graph.lookup_fails = True

    report = _clean(graph)

    assert graph.written == []
    assert len(report.warnings) == 1

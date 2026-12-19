from typing import Dict, List, Optional, Set, Tuple, Type, TypeVar
from unittest.mock import MagicMock

import requests

from datahub.ingestion.graph.client import (
    PlatformInstanceRunResult,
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
)

T = TypeVar("T")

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
    """Claims as listed; GMS decides each release, and a test says what it stored."""

    def __init__(self, claim: DataPlatformConnectionInfoClass, sources: Set[str]):
        self.stored = {CLAIM: claim}
        self.sources = sources
        self.lookup_fails = False
        self.misrouted = False
        self.releases: List[Tuple[str, Optional[List[str]]]] = []
        self.release_result: PlatformInstanceRunResult = {"released": [CLAIM]}
        self.after: Dict[str, DataPlatformConnectionInfoClass] = {}
        self.release_error: Optional[Exception] = None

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

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[T], version: int = 0
    ) -> Optional[T]:
        found = self.stored.get(entity_urn)
        return found if isinstance(found, aspect_type) else None

    def release_platform_instance_pipeline(
        self, pipeline: str, connections: Optional[List[str]] = None
    ) -> Optional[PlatformInstanceRunResult]:
        self.releases.append((pipeline, connections))
        if self.release_error is not None:
            raise self.release_error
        self.stored.update(self.after)
        return self.release_result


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
    graph.after = {CLAIM: _claim([NEW_SOURCE], {})}

    report = _clean(graph)

    assert graph.releases == [(OLD_SOURCE, [CLAIM])]
    assert list(report.platform_instance_claims_released) == [
        f"{OLD_SOURCE} from {CLAIM}"
    ]
    assert list(report.platform_instance_claims_conflicted) == []


def test_a_claim_still_disputed_after_the_release_is_reported() -> None:
    # A source set up with the wrong instance, then replaced by a new source: GMS
    # retires the claim, which stays unresolved until the new source's next run.
    graph = _FakeGraph(
        _claim([OLD_SOURCE], {NEW_SOURCE: "right_name"}), sources={NEW_SOURCE}
    )
    retired = _claim([], {NEW_SOURCE: "right_name"})
    retired.state = DataPlatformConnectionClaimStateClass.RETIRED
    graph.after = {CLAIM: retired}
    graph.release_result = {"retired": [CLAIM]}

    report = _clean(graph)

    assert graph.releases == [(OLD_SOURCE, [CLAIM])]
    assert list(report.platform_instance_claims_conflicted) == [CLAIM]


def test_existing_sources_and_other_pipeline_names_are_left_alone() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {"cli_postgres_recipe": None}), sources={NEW_SOURCE}
    )

    report = _clean(graph)

    assert graph.releases == []
    assert list(report.platform_instance_claims_disputed) == [CLAIM]
    assert list(report.platform_instance_claims_conflicted) == [CLAIM]
    assert list(report.platform_instance_claims_unverified_pipelines) == [
        f"cli_postgres_recipe on {CLAIM}"
    ]


def test_dry_run_reports_without_asking_gms() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )

    report = _clean(graph, dry_run=True)

    assert graph.releases == []
    assert len(report.platform_instance_claims_released) == 1
    # Reported as the claim would be without the deleted source, which no longer
    # disagrees.
    assert list(report.platform_instance_claims_conflicted) == []


def test_a_release_gms_refuses_is_reported_not_raised() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )
    graph.release_result = {"unauthorized": [CLAIM]}

    report = _clean(graph)

    assert list(report.platform_instance_claims_released) == []
    assert len(report.warnings) == 1


def test_a_token_without_the_privilege_stops_the_cleanup_with_one_warning() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )
    graph.stored["urn:li:dataPlatformConnection:(urn:li:dataPlatform:postgres,def)"] = (
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"})
    )
    response = MagicMock()
    response.status_code = 403
    graph.release_error = requests.HTTPError(response=response)

    report = _clean(graph)

    assert len(graph.releases) == 1
    assert len(report.warnings) == 1
    assert "Manage Metadata Ingestion" in str(report.warnings)


def test_nothing_is_released_when_lookups_miss_a_claim_just_listed() -> None:
    # A misrouted server answers every lookup with not-found: every source would look
    # deleted.
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )
    graph.misrouted = True

    report = _clean(graph)

    assert graph.releases == []
    assert list(report.platform_instance_claims_released) == []
    assert len(report.warnings) == 1


def test_a_source_that_cannot_be_looked_up_is_not_taken_for_deleted() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: "other_name"}), sources={NEW_SOURCE}
    )
    graph.lookup_fails = True

    report = _clean(graph)

    assert graph.releases == []
    assert len(report.warnings) == 1

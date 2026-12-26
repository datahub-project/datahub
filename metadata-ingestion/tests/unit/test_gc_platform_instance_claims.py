from typing import Dict, List, Optional, Set, Tuple

import requests

from datahub.ingestion.graph.client import (
    PlatformInstanceClaimListing,
    PlatformInstanceClaimParticipant,
    PlatformInstanceListedClaim,
    PlatformInstanceRunResult,
)
from datahub.ingestion.source.gc.platform_instance_claims_cleanup import (
    PlatformInstanceClaimsCleanup,
    PlatformInstanceClaimsCleanupConfig,
    PlatformInstanceClaimsCleanupReport,
)

CLAIM = "urn:li:dataPlatformConnection:(urn:li:dataPlatform:postgres,abc)"
OLD_SOURCE = "urn:li:dataHubIngestionSource:old-postgres"
NEW_SOURCE = "urn:li:dataHubIngestionSource:new-postgres"


def _participant(
    pipeline: str, instance: Optional[str], holds: bool
) -> PlatformInstanceClaimParticipant:
    return {
        "pipeline": pipeline,
        "instance": instance,
        "env": None,
        "fingerprints": [],
        "reportedBy": "urn:li:corpuser:ingestion",
        "lastReportedAt": 0,
        "holds": holds,
    }


def _claim(
    claimed_by: List[str],
    conflicts: Dict[str, Optional[str]],
    resolution: str = "RESOLVES",
) -> PlatformInstanceListedClaim:
    return {
        "urn": CLAIM,
        "platform": "postgres",
        "namespace": "db.example.com:5432",
        "instance": "wrong_name",
        "env": None,
        "state": "ACTIVE",
        "origin": "CONNECTOR",
        "resolution": resolution,
        "participants": [_participant(p, "wrong_name", True) for p in claimed_by]
        + [_participant(p, i, False) for p, i in conflicts.items()],
        "removed": False,
    }


class _FakeGraph:
    """Claims as GMS lists them; GMS decides each release, and a test says what the
    listing shows afterwards."""

    def __init__(self, claim: PlatformInstanceListedClaim, sources: Set[str]):
        self.listed: List[PlatformInstanceListedClaim] = [claim]
        self.complete = True
        self.sources = sources
        self.lookup_fails = False
        self.misrouted = False
        self.releases: List[Tuple[str, Optional[List[str]], bool]] = []
        self.release_result: PlatformInstanceRunResult = {
            "released": [{"urn": CLAIM, "namespace": "db.example.com:5432"}]
        }
        self.after: Optional[PlatformInstanceListedClaim] = None
        self.release_error: Optional[Exception] = None

    def list_platform_instance_claims(
        self,
    ) -> Optional[PlatformInstanceClaimListing]:
        return {"claims": list(self.listed), "complete": self.complete}

    def exists(self, entity_urn: str) -> bool:
        if self.lookup_fails:
            raise RuntimeError("GMS unavailable")
        if self.misrouted:
            return False
        return entity_urn in self.sources or any(
            c["urn"] == entity_urn for c in self.listed
        )

    def release_platform_instance_pipeline(
        self,
        pipeline: str,
        connections: Optional[List[str]] = None,
        dry_run: bool = False,
    ) -> Optional[PlatformInstanceRunResult]:
        self.releases.append((pipeline, connections, dry_run))
        if self.release_error is not None:
            raise self.release_error
        if not dry_run and self.after is not None:
            self.listed = [self.after]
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
        _claim([NEW_SOURCE], {OLD_SOURCE: None}, "CONFLICTED"), {NEW_SOURCE}
    )
    graph.after = _claim([NEW_SOURCE], {})

    report = _clean(graph)

    assert graph.releases == [(OLD_SOURCE, None, False)]
    assert list(report.platform_instance_claims_released) == [
        f"{OLD_SOURCE} from {CLAIM}"
    ]
    assert not report.platform_instance_claims_disputed


def test_a_claim_still_disputed_after_the_release_is_reported() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: None, "adhoc": "other"}, "CONFLICTED"),
        {NEW_SOURCE},
    )
    graph.after = _claim([NEW_SOURCE], {"adhoc": "other"}, "CONFLICTED")

    report = _clean(graph)

    assert list(report.platform_instance_claims_disputed) == [CLAIM]
    assert list(report.platform_instance_claims_conflicted) == [CLAIM]
    assert list(report.platform_instance_claims_unverified_pipelines) == [
        f"adhoc on {CLAIM}"
    ]


def test_existing_sources_and_other_pipeline_names_are_left_alone() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {"adhoc": "other"}, "RESOLVES_DISPUTED"), {NEW_SOURCE}
    )

    report = _clean(graph)

    assert graph.releases == []
    assert list(report.platform_instance_claims_disputed) == [CLAIM]
    assert not report.platform_instance_claims_conflicted


def test_dry_run_asks_gms_what_it_would_release() -> None:
    graph = _FakeGraph(
        _claim([NEW_SOURCE], {OLD_SOURCE: None}, "CONFLICTED"), {NEW_SOURCE}
    )
    graph.after = _claim([NEW_SOURCE], {})

    report = _clean(graph, dry_run=True)

    assert graph.releases == [(OLD_SOURCE, None, True)]
    assert list(report.platform_instance_claims_released) == [
        f"{OLD_SOURCE} from {CLAIM}"
    ]


def test_a_release_gms_refuses_is_reported_not_raised() -> None:
    graph = _FakeGraph(_claim([NEW_SOURCE], {OLD_SOURCE: None}), {NEW_SOURCE})
    graph.release_result = {"released": [], "unauthorized": [{"urn": CLAIM}]}

    report = _clean(graph)

    assert not report.platform_instance_claims_released
    assert len(report.warnings) == 1


def test_a_token_without_the_privilege_stops_the_cleanup_with_one_warning() -> None:
    forbidden = requests.Response()
    forbidden.status_code = 403
    refused = requests.HTTPError(response=forbidden)
    # A proxy's refusal has no JSON body, so the client raises a decode error around it.
    wrapped = ValueError("Expecting value: line 1 column 1 (char 0)")
    wrapped.__context__ = refused

    for error in (refused, wrapped):
        graph = _FakeGraph(
            _claim([], {OLD_SOURCE: None, NEW_SOURCE + "x": None}), set()
        )
        graph.release_error = error

        report = _clean(graph)

        assert len(graph.releases) == 1
        assert len(report.warnings) == 1


def test_nothing_is_released_when_lookups_miss_a_claim_just_listed() -> None:
    graph = _FakeGraph(_claim([NEW_SOURCE], {OLD_SOURCE: None}), {NEW_SOURCE})
    graph.misrouted = True

    report = _clean(graph)

    assert graph.releases == []
    assert len(report.warnings) == 1


def test_a_source_that_cannot_be_looked_up_is_not_taken_for_deleted() -> None:
    graph = _FakeGraph(_claim([NEW_SOURCE], {OLD_SOURCE: None}), {NEW_SOURCE})
    graph.lookup_fails = True

    report = _clean(graph)

    assert graph.releases == []
    assert len(report.warnings) == 1


def test_a_token_that_may_not_read_every_claim_is_warned() -> None:
    graph = _FakeGraph(_claim([NEW_SOURCE], {}), {NEW_SOURCE})
    graph.complete = False

    report = _clean(graph)

    assert len(report.warnings) == 1

"""
End-to-end checks of the latest rule on classic version sets (sets without a HEAD).

The rule: a set's latest is its newest visible version (not soft-deleted, not in a
lifecycle stage hidden from search). That version alone has isLatest=True; every other
version has an explicit isLatest=False, never a missing flag. If no version is visible,
the set names its newest version and no version is marked latest.

Every test checks the set's pointer, the flag on every member, and default GraphQL
search (which shows only the latest version of a set).

Scenarios (design doc section 3.2) and where they are covered:
  S1  test_link_below_latest_is_hidden
  S2  test_resend_unchanged_versions_keeps_older_hidden (dataset and ML model); the
      glossary term variant is test_effective_latest_versioning.py::
      test_resend_of_every_version_shows_only_the_latest
  S3  test_lowering_latest_sort_id_demotes_it
  S4  test_versions_in_one_batch_decide_once
  S5  test_moving_version_repairs_both_sets
  S6  test_soft_delete_latest_then_restore (un-delete and status aspect delete)
  S7  test_soft_delete_every_version_pins_first
  S8  test_hard_delete_latest_openapi_and_restli
  S9  test_hard_delete_skips_hidden_member
  S10 test_dataset_in_hide_in_search_stage
  S11 test_link_and_unlink_through_graphql
  S12 test_versioning.py::test_link_after_latest_hard_deleted
  S13 test_set_with_more_than_one_page
  S15 test_direct_latest_write_validation
Glossary term soft and hard deletes of the latest are in
test_effective_latest_versioning.py (test_glossary_term_soft_and_hard_delete_latest,
test_hard_delete_latest_repairs, test_unlink_latest_no_error); rollback in
test_version_set_rollback.py.

Flag parity (P2). These tests and the other modules marked classic_versioning must
pass with entity snapshotting on and off. CI runs with it on (smoke-test/env/gms.env).
The off run is a local run on a fresh stack, because the flag cannot be turned off
once snapshots exist:

    # quickstart / local stack started with ENTITY_SNAPSHOTTING_ENABLED=false
    cd smoke-test && pytest -m classic_versioning

Compare it with the same command on a stack with snapshotting on: the same tests must
pass, and none may be skipped in only one mode. The session fixture in
entity_versioning/conftest.py logs the server's flag and records it on each test's
JUnit result.
"""

from __future__ import annotations

import copy
import logging
import urllib.parse
from dataclasses import dataclass
from typing import Any, Callable, Iterator, List, Optional, Sequence

import pytest

from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    DatasetPropertiesClass,
    MLModelPropertiesClass,
    StatusClass,
    VersioningSchemeClass,
    VersionPropertiesClass,
    VersionSetPropertiesClass,
    VersionTagClass,
)
from datahub.metadata.urns import VersionSetUrn
from tests.e2e.entity_versioning.test_effective_latest_versioning import (
    _openapi_hard_delete,
    _search_default,
    _set_removed,
)
from tests.e2e.status.test_lifecycle_state import _ingest_lifecycle_stage
from tests.e2e.utils import TestSessionWrapper, unique_suffix, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = [pytest.mark.domain(Domain.CATALOG), pytest.mark.classic_versioning]


# ── Entity kinds ──────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Kind:
    entity_type: str
    search_type: str
    urn_of: Callable[[str], str]
    properties_of: Callable[[str], Any]


DATASET = Kind(
    "dataset",
    "DATASET",
    lambda name: f"urn:li:dataset:(urn:li:dataPlatform:hive,{name},PROD)",
    lambda name: DatasetPropertiesClass(name=name, description=name),
)
ML_MODEL = Kind(
    "mlModel",
    "MLMODEL",
    lambda name: f"urn:li:mlModel:(urn:li:dataPlatform:mlflow,{name},PROD)",
    lambda name: MLModelPropertiesClass(name=name, description=name),
)


@dataclass
class VersionSet:
    """A classic version set and its versions, named uniquely for one test."""

    kind: Kind
    urn: str
    prefix: str

    def name(self, i: int) -> str:
        return f"{self.prefix}_v{i}"

    def member(self, i: int) -> str:
        return self.kind.urn_of(self.name(i))

    def version_mcp(
        self, i: int, sort_id: Optional[str] = None, version_set: Optional[str] = None
    ) -> MetadataChangeProposalWrapper:
        return MetadataChangeProposalWrapper(
            entityUrn=self.member(i),
            aspect=VersionPropertiesClass(
                versionSet=version_set or self.urn,
                version=VersionTagClass(versionTag=f"v{i}"),
                sortId=sort_id if sort_id is not None else _sort_id(i),
                versioningScheme=VersioningSchemeClass.LEXICOGRAPHIC_STRING,
            ),
        )

    def create_mcps(
        self, i: int, removed: bool = False
    ) -> List[MetadataChangeProposalWrapper]:
        """The properties, optionally a soft delete, then the version: one new version."""
        mcps = [
            MetadataChangeProposalWrapper(
                entityUrn=self.member(i), aspect=self.kind.properties_of(self.name(i))
            )
        ]
        if removed:
            mcps.append(
                MetadataChangeProposalWrapper(
                    entityUrn=self.member(i), aspect=StatusClass(removed=True)
                )
            )
        mcps.append(self.version_mcp(i))
        return mcps


def _sort_id(i: int) -> str:
    return str(i).zfill(4)


class Created:
    """Entities a test made. Teardown hard-deletes the sets first, then the members."""

    def __init__(self) -> None:
        self.sets: List[str] = []
        self.members: List[str] = []

    def version_set(self, kind: Kind, label: str, count: int) -> VersionSet:
        prefix = f"smoke_inv_{label}_{unique_suffix()}"
        vs = VersionSet(
            kind,
            VersionSetUrn(prefix.replace("_", "-"), kind.entity_type).urn(),
            prefix,
        )
        self.sets.append(vs.urn)
        self.members += [vs.member(i) for i in range(1, count + 1)]
        return vs


@pytest.fixture
def created(graph_client: DataHubGraph) -> Iterator[Created]:
    registry = Created()
    yield registry
    for urn in [*registry.sets, *registry.members]:
        try:
            graph_client.hard_delete_entity(urn)
        except Exception as exc:
            logger.warning("Cleanup failed for %s: %s", urn, exc)


# ── Writes and checks ─────────────────────────────────────────────────────────


def _emit(graph_client: DataHubGraph, mcps: List[MetadataChangeProposalWrapper]):
    """One request, then wait for the index to catch up."""
    graph_client.emit_mcps(mcps)
    wait_for_writes_to_sync()


def _create(graph_client: DataHubGraph, vs: VersionSet, *indexes: int) -> None:
    """Each version in its own request, oldest first."""
    for i in indexes:
        _emit(graph_client, vs.create_mcps(i))


def _assert_set(
    graph_client: DataHubGraph,
    vs: VersionSet,
    members: Sequence[int],
    latest: int,
    flagged: Optional[int],
    searched: Optional[Sequence[int]] = None,
) -> None:
    """
    The pointer names version `latest`; version `flagged` alone has isLatest=True and
    every other member has an explicit False; default search shows only `flagged`.
    Search is checked for `searched` (default: every member).
    """
    vsp = graph_client.get_aspect(vs.urn, VersionSetPropertiesClass)
    assert vsp is not None, f"{vs.urn} has no versionSetProperties"
    assert vsp.latest == vs.member(latest), (vsp.latest, vs.member(latest))
    for i in members:
        props = graph_client.get_aspect(vs.member(i), VersionPropertiesClass)
        assert props is not None, f"v{i} has no versionProperties"
        assert props.isLatest is not None, f"v{i} has no isLatest flag"
        assert props.isLatest is (i == flagged), (i, props.isLatest)
    for i in members if searched is None else searched:
        shown = vs.member(i) in _search_default(
            graph_client, vs.name(i), vs.kind.search_type
        )
        assert shown is (i == flagged), (i, "shown" if shown else "not shown")


def _eventually(check: Callable[[], None]) -> None:
    with_test_retry(max_attempts=12)(check)()


# ── S1 – S5: link, re-send, re-rank, batches, moves ───────────────────────────


def test_link_below_latest_is_hidden(graph_client: DataHubGraph, created: Created):
    """S1: link v2, then v1 with a lower sort id. v2 stays latest; v1 is hidden."""
    vs = created.version_set(DATASET, "s1", 2)
    _create(graph_client, vs, 2, 1)

    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2))


@pytest.mark.parametrize("kind", [DATASET, ML_MODEL], ids=["dataset", "mlModel"])
def test_resend_unchanged_versions_keeps_older_hidden(
    graph_client: DataHubGraph, created: Created, kind: Kind
):
    """S2: v1, v2, then both re-sent unchanged in one request, as a connector re-run."""
    vs = created.version_set(kind, "s2", 2)
    _create(graph_client, vs, 1, 2)
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2))

    _emit(graph_client, [*vs.create_mcps(1), *vs.create_mcps(2)])

    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2))


def test_lowering_latest_sort_id_demotes_it(
    graph_client: DataHubGraph, created: Created
):
    """S3: re-send v2 with a sort id below v1's. v1 becomes latest."""
    vs = created.version_set(DATASET, "s3", 2)
    _create(graph_client, vs, 1, 2)
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2))

    _emit(graph_client, [vs.version_mcp(2, sort_id=_sort_id(0))])

    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=1, flagged=1))


def test_versions_in_one_batch_decide_once(
    graph_client: DataHubGraph, created: Created
):
    """
    S4: v1..v3 sent into a new set in one request: only v3 is latest. Then v4 is sent
    already soft-deleted in one request: v3 stays latest and v4 is not latest.
    """
    vs = created.version_set(DATASET, "s4", 4)
    _emit(graph_client, [m for i in (1, 2, 3) for m in vs.create_mcps(i)])
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2, 3], latest=3, flagged=3))

    _emit(graph_client, vs.create_mcps(4, removed=True))

    _eventually(
        lambda: _assert_set(graph_client, vs, [1, 2, 3, 4], latest=3, flagged=3)
    )


def test_moving_version_repairs_both_sets(graph_client: DataHubGraph, created: Created):
    """S5: move v2 from set A to set B. A's latest is v1; B ranks v2 above its v1."""
    a = created.version_set(DATASET, "s5a", 2)
    b = created.version_set(DATASET, "s5b", 1)
    _create(graph_client, a, 1, 2)
    _create(graph_client, b, 1)
    _eventually(lambda: _assert_set(graph_client, a, [1, 2], latest=2, flagged=2))

    _emit(graph_client, [a.version_mcp(2, version_set=b.urn)])

    def _both_repaired() -> None:
        _assert_set(graph_client, a, [1], latest=1, flagged=1)
        vsp = graph_client.get_aspect(b.urn, VersionSetPropertiesClass)
        assert vsp is not None and vsp.latest == a.member(2), vsp
        moved = graph_client.get_aspect(a.member(2), VersionPropertiesClass)
        assert moved is not None and moved.versionSet == b.urn, moved
        assert moved.isLatest is True, moved
        b1 = graph_client.get_aspect(b.member(1), VersionPropertiesClass)
        assert b1 is not None and b1.isLatest is False, b1
        assert a.member(2) in _search_default(graph_client, a.name(2), "DATASET")
        assert b.member(1) not in _search_default(graph_client, b.name(1), "DATASET")

    _eventually(_both_repaired)


# ── S6 – S10: soft delete, hard delete, hidden stages ─────────────────────────


def _restore_by_status_delete(auth_session: TestSessionWrapper, urn: str) -> None:
    response = auth_session.delete(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset/"
        f"{urllib.parse.quote(urn, safe='')}/status"
    )
    assert response.status_code < 300, response.text


@pytest.mark.parametrize("restore", ["undelete", "status_delete"])
def test_soft_delete_latest_then_restore(
    graph_client: DataHubGraph,
    auth_session: TestSessionWrapper,
    created: Created,
    restore: str,
):
    """
    S6: soft-delete v2 (v1 becomes latest), then restore it, by un-deleting
    (status removed=false) or by deleting the status aspect: v2 is latest again.
    """
    vs = created.version_set(DATASET, "s6", 2)
    _create(graph_client, vs, 1, 2)

    _set_removed(graph_client, vs.member(2), True)
    wait_for_writes_to_sync()
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=1, flagged=1))

    if restore == "undelete":
        _set_removed(graph_client, vs.member(2), False)
    else:
        _restore_by_status_delete(auth_session, vs.member(2))
    wait_for_writes_to_sync()

    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2))


def test_soft_delete_every_version_pins_first(
    graph_client: DataHubGraph, created: Created
):
    """
    S7: soft-delete v2, then v1. With nothing visible the set names exactly v2 (its
    newest version) and nothing is marked latest. Restoring v1 makes it latest.
    """
    vs = created.version_set(DATASET, "s7", 2)
    _create(graph_client, vs, 1, 2)

    _set_removed(graph_client, vs.member(2), True)
    wait_for_writes_to_sync()
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=1, flagged=1))

    _set_removed(graph_client, vs.member(1), True)
    wait_for_writes_to_sync()
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=None))

    _set_removed(graph_client, vs.member(1), False)
    wait_for_writes_to_sync()
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=1, flagged=1))


def test_hard_delete_latest_openapi_and_restli(
    graph_client: DataHubGraph, auth_session: TestSessionWrapper, created: Created
):
    """
    S8: two sets of v1..v3. Hard-delete v3 through OpenAPI in one and through Rest.li
    (?action=delete, what the SDK and `datahub delete --hard` call) in the other.
    Latest moves to v2 in both.
    """
    via_openapi = created.version_set(DATASET, "s8openapi", 3)
    via_restli = created.version_set(DATASET, "s8restli", 3)
    for vs in (via_openapi, via_restli):
        _create(graph_client, vs, 1, 2, 3)

    _openapi_hard_delete(auth_session, "dataset", via_openapi.member(3))
    graph_client.hard_delete_entity(via_restli.member(3))
    wait_for_writes_to_sync()

    def _v2_latest_in_both() -> None:
        for vs in (via_openapi, via_restli):
            assert graph_client.get_aspect(vs.member(3), VersionPropertiesClass) is None
            _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2)

    _eventually(_v2_latest_in_both)


def test_hard_delete_skips_hidden_member(graph_client: DataHubGraph, created: Created):
    """S9: v1, v2 (soft-deleted), v3. Hard-deleting v3 makes v1 latest, not v2."""
    vs = created.version_set(DATASET, "s9", 3)
    _create(graph_client, vs, 1)
    _emit(graph_client, vs.create_mcps(2, removed=True))
    _create(graph_client, vs, 3)
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2, 3], latest=3, flagged=3))

    graph_client.hard_delete_entity(vs.member(3))
    wait_for_writes_to_sync()

    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=1, flagged=1))


def test_dataset_in_hide_in_search_stage(
    graph_client: DataHubGraph, auth_session: TestSessionWrapper, created: Created
):
    """
    S10: v2 (latest) moves into a stage hidden from search for datasets: v2 is not
    latest and v1 is. Leaving the stage makes v2 latest again.
    """
    stage = _ingest_lifecycle_stage(
        auth_session,
        f"smoke_inv_hidden_{unique_suffix()}",
        "Smoke hidden dataset stage",
        hide_in_search=True,
        entity_types=["dataset"],
    )
    created.members.append(stage)
    vs = created.version_set(DATASET, "s10", 2)
    _create(graph_client, vs, 1, 2)

    _emit(
        graph_client,
        [
            MetadataChangeProposalWrapper(
                entityUrn=vs.member(2),
                aspect=StatusClass(removed=False, lifecycleStage=stage),
            )
        ],
    )
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=1, flagged=1))

    _emit(
        graph_client,
        [
            MetadataChangeProposalWrapper(
                entityUrn=vs.member(2),
                aspect=StatusClass(removed=False, lifecycleStage=None),
            )
        ],
    )
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2))


# ── S11: GraphQL link and unlink ──────────────────────────────────────────────


def test_link_and_unlink_through_graphql(graph_client: DataHubGraph, created: Created):
    """
    S11: link v1..v3 through GraphQL. Unlink v2 (v3 stays latest), then v3 (v1
    becomes latest), then v1: the empty set is deleted.
    """
    vs = created.version_set(DATASET, "s11", 3)
    for i in (1, 2, 3):
        graph_client.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=vs.member(i), aspect=DATASET.properties_of(vs.name(i))
            )
        )
        linked = graph_client.link_asset_to_version_set(vs.member(i), vs.urn, f"v{i}")
        assert linked == vs.urn
        wait_for_writes_to_sync()
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2, 3], latest=3, flagged=3))

    def _unlink(i: int) -> None:
        assert graph_client.unlink_asset_from_version_set(vs.member(i)) == vs.urn
        wait_for_writes_to_sync()
        assert graph_client.get_aspect(vs.member(i), VersionPropertiesClass) is None

    _unlink(2)
    _eventually(lambda: _assert_set(graph_client, vs, [1, 3], latest=3, flagged=3))

    _unlink(3)
    _eventually(lambda: _assert_set(graph_client, vs, [1], latest=1, flagged=1))

    _unlink(1)

    def _set_deleted() -> None:
        assert graph_client.get_aspect(vs.urn, VersionSetPropertiesClass) is None

    _eventually(_set_deleted)


# ── S13: a set larger than one page of the latest search ──────────────────────

PAGED_SET_SIZE = 120
PAGED_HIDDEN = 105


def test_set_with_more_than_one_page(graph_client: DataHubGraph, created: Created):
    """
    S13: 120 versions; the newest 105 are soft-deleted in one request. Finding the
    newest visible version walks past more than one page (100) of hidden versions:
    latest is the 106th newest (v15).
    """
    vs = created.version_set(DATASET, "s13", PAGED_SET_SIZE)
    everyone = list(range(1, PAGED_SET_SIZE + 1))
    _emit(graph_client, [m for i in everyone for m in vs.create_mcps(i)])
    _eventually(
        lambda: _assert_set(
            graph_client,
            vs,
            everyone,
            latest=PAGED_SET_SIZE,
            flagged=PAGED_SET_SIZE,
            searched=[1, PAGED_SET_SIZE],
        )
    )

    first_hidden = PAGED_SET_SIZE - PAGED_HIDDEN + 1
    _emit(
        graph_client,
        [
            MetadataChangeProposalWrapper(
                entityUrn=vs.member(i), aspect=StatusClass(removed=True)
            )
            for i in range(first_hidden, PAGED_SET_SIZE + 1)
        ],
    )

    expected = first_hidden - 1
    _eventually(
        lambda: _assert_set(
            graph_client,
            vs,
            everyone,
            latest=expected,
            flagged=expected,
            searched=[expected - 1, expected, PAGED_SET_SIZE],
        )
    )


# ── S15: a direct write of latest must name a version of the set ──────────────


def test_direct_latest_write_validation(graph_client: DataHubGraph, created: Created):
    """
    S15: writing the set's latest directly to an entity that is not one of its
    versions is refused with "is not linked to it", and nothing changes.
    """
    vs = created.version_set(DATASET, "s15", 3)
    _create(graph_client, vs, 1, 2)
    outsider = vs.member(3)
    _emit(
        graph_client,
        [
            MetadataChangeProposalWrapper(
                entityUrn=outsider, aspect=DATASET.properties_of(vs.name(3))
            )
        ],
    )
    _eventually(lambda: _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2))

    vsp = graph_client.get_aspect(vs.urn, VersionSetPropertiesClass)
    assert vsp is not None
    forged = copy.deepcopy(vsp)
    forged.latest = outsider

    with pytest.raises(OperationalError, match="is not linked to it"):
        graph_client.emit_mcp(
            MetadataChangeProposalWrapper(entityUrn=vs.urn, aspect=forged)
        )
    wait_for_writes_to_sync()

    _assert_set(graph_client, vs, [1, 2], latest=2, flagged=2)
    assert graph_client.get_aspect(outsider, VersionPropertiesClass) is None

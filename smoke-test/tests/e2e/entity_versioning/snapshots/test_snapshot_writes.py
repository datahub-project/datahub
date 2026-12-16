"""
Smoke tests for write protection around version snapshots.

Snapshots and their column copies are immutable; HEAD stays writable; and a
snapshot's status can still change (soft delete). Soft-deleting, hard-deleting
or restoring the latest snapshot moves the set's latest by the latest rule; a
caller still cannot move it to another snapshot.
"""

from __future__ import annotations

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.CATALOG)


@pytest.fixture
def snapshotted(auth_session: TestSessionWrapper, orders: str) -> dict:
    return sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")


def test_writes_to_a_snapshot_are_rejected(
    auth_session: TestSessionWrapper, snapshotted: dict
) -> None:
    snapshot_urn = snapshotted["urn"]

    changed = sh.upsert(
        auth_session,
        "dataset",
        snapshot_urn,
        {"datasetProperties": {"description": "changed"}},
    )
    assert changed.status_code >= 400, changed.text

    added = sh.upsert(
        auth_session,
        "dataset",
        snapshot_urn,
        {"globalTags": {"tags": [{"tag": "urn:li:tag:extra"}]}},
    )
    assert added.status_code >= 400, added.text

    copy = sh.get_entity(auth_session, "dataset", snapshot_urn)
    assert sh.aspect_value(copy, "datasetProperties")["description"] == "orders v1"


def test_writes_to_a_column_copy_are_rejected(
    auth_session: TestSessionWrapper, snapshotted: dict
) -> None:
    column_copy = f"urn:li:schemaField:({snapshotted['urn']},id)"
    response = sh.upsert(
        auth_session,
        "schemaField",
        column_copy,
        {"globalTags": {"tags": [{"tag": "urn:li:tag:extra"}]}},
    )
    assert response.status_code >= 400, response.text


def test_head_stays_writable_after_a_snapshot(
    auth_session: TestSessionWrapper, orders: str, snapshotted: dict
) -> None:
    response = sh.upsert(
        auth_session,
        "dataset",
        orders,
        {"globalTags": {"tags": [{"tag": "urn:li:tag:silver"}]}},
    )
    assert response.status_code == 200, response.text


def test_snapshot_status_is_writable(
    auth_session: TestSessionWrapper, snapshotted: dict
) -> None:
    response = sh.upsert(
        auth_session,
        "dataset",
        snapshotted["urn"],
        {"status": {"removed": True}},
    )
    assert response.status_code == 200, response.text


def test_caller_cannot_move_latest_of_a_snapshot_set(
    auth_session: TestSessionWrapper, orders: str, snapshotted: dict
) -> None:
    version_set = snapshotted["versionSet"]
    before = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set),
        "versionSetProperties",
    )

    forged = dict(before)
    forged["latest"] = orders
    response = sh.upsert(
        auth_session, "versionSet", version_set, {"versionSetProperties": forged}
    )
    assert response.status_code >= 400, response.text

    after = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set),
        "versionSetProperties",
    )
    assert after["latest"] == before["latest"]


@pytest.fixture
def two_snapshots(auth_session: TestSessionWrapper, orders: str) -> dict:
    first = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    second = sh.snapshot_ok(auth_session, orders, expected_latest="1")
    assert first["versionSet"] == second["versionSet"]
    # The latest rule finds a set's other snapshots through search: wait until S1 is
    # indexed before a test deletes S2.
    wait_for_writes_to_sync()
    return {"s1": first["urn"], "s2": second["urn"], "versionSet": first["versionSet"]}


def _set_latest(auth_session: TestSessionWrapper, version_set: str) -> str:
    latest = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set), "versionSetProperties"
    ).get("latest")
    assert latest is not None
    return latest


def _is_latest(auth_session: TestSessionWrapper, snapshot: str):
    entity = sh.get_entity(
        auth_session, "dataset", snapshot, aspects=["versionProperties"]
    )
    return sh.aspect_value(entity, "versionProperties").get("isLatest")


def test_soft_delete_latest_snapshot(
    auth_session: TestSessionWrapper, two_snapshots: dict
) -> None:
    assert _set_latest(auth_session, two_snapshots["versionSet"]) == two_snapshots["s2"]

    response = sh.upsert(
        auth_session, "dataset", two_snapshots["s2"], {"status": {"removed": True}}
    )
    assert response.status_code == 200, response.text

    @with_test_retry(max_attempts=12)
    def _s1_latest() -> None:
        assert (
            _set_latest(auth_session, two_snapshots["versionSet"])
            == two_snapshots["s1"]
        )
        assert _is_latest(auth_session, two_snapshots["s1"]) is True
        assert _is_latest(auth_session, two_snapshots["s2"]) is False

    _s1_latest()


def test_prune_latest_snapshot_as_system(
    auth_session: TestSessionWrapper, two_snapshots: dict
) -> None:
    """
    Pruning is an ordinary hard delete of a snapshot. The delete succeeds and the
    previous snapshot becomes latest once the background repair lands. (Run as
    the admin user: the smoke harness has no system client.)
    """
    code, text = sh.hard_delete(auth_session, "dataset", two_snapshots["s2"])
    assert code < 300, text

    @with_test_retry(max_attempts=12)
    def _s1_latest() -> None:
        assert (
            _set_latest(auth_session, two_snapshots["versionSet"])
            == two_snapshots["s1"]
        )
        assert _is_latest(auth_session, two_snapshots["s1"]) is True

    _s1_latest()


def test_restore_snapshot_by_status_delete(
    auth_session: TestSessionWrapper, two_snapshots: dict
) -> None:
    """
    Soft-delete both snapshots: latest moves to S1, then stays there (nothing is
    visible). Deleting S2's status restores it, and the background repair moves
    latest off the hidden S1 to S2.
    """
    for snapshot in ("s2", "s1"):
        response = sh.upsert(
            auth_session,
            "dataset",
            two_snapshots[snapshot],
            {"status": {"removed": True}},
        )
        assert response.status_code == 200, response.text
        wait_for_writes_to_sync()

    @with_test_retry(max_attempts=12)
    def _s1_latest() -> None:
        assert (
            _set_latest(auth_session, two_snapshots["versionSet"])
            == two_snapshots["s1"]
        )

    _s1_latest()

    deleted = auth_session.delete(
        f"{auth_session.gms_url()}/openapi/v3/entity/dataset/"
        f"{sh.quote(two_snapshots['s2'])}/status"
    )
    assert deleted.status_code < 300, deleted.text

    @with_test_retry(max_attempts=12)
    def _s2_latest_again() -> None:
        assert (
            _set_latest(auth_session, two_snapshots["versionSet"])
            == two_snapshots["s2"]
        )
        assert _is_latest(auth_session, two_snapshots["s2"]) is True
        assert _is_latest(auth_session, two_snapshots["s1"]) is False

    _s2_latest_again()


def test_user_cannot_move_latest_to_older_snapshot(
    auth_session: TestSessionWrapper, two_snapshots: dict
) -> None:
    version_set = two_snapshots["versionSet"]
    before = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set),
        "versionSetProperties",
    )
    assert before["latest"] == two_snapshots["s2"]

    forged = dict(before)
    forged["latest"] = two_snapshots["s1"]
    response = sh.upsert(
        auth_session, "versionSet", version_set, {"versionSetProperties": forged}
    )
    assert response.status_code >= 400, response.text
    assert _set_latest(auth_session, version_set) == two_snapshots["s2"]


_UNLINK = """
    mutation Unlink($input: UnlinkVersionInput!) {
        unlinkAssetVersion(input: $input) { urn }
    }
"""


def test_unlink_head_and_snapshot_refused(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    """Unlinking HEAD or a snapshot is refused, and the set is unchanged."""
    version_set = two_snapshots["versionSet"]
    before = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set),
        "versionSetProperties",
    )
    for member in [orders, two_snapshots["s1"]]:
        body = sh.graphql(
            auth_session,
            _UNLINK,
            {"input": {"versionSet": version_set, "unlinkedEntity": member}},
        )
        assert body.get("errors"), (member, body)
        props = sh.aspect_value(
            sh.get_entity(
                auth_session, "dataset", member, aspects=["versionProperties"]
            ),
            "versionProperties",
        )
        assert props.get("versionSet") == version_set, (member, props)
    after = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set),
        "versionSetProperties",
    )
    assert after == before

"""
The latest rule on a set with a HEAD (a snapshot set) must not regress.

One sequence on HEAD plus snapshots s1, s2 (design doc section 3.3, H4 and H5):
  (a) re-sending HEAD's versionProperties leaves HEAD unflagged and latest on s2
  (b) soft-deleting s2 makes s1 latest and flagged; soft-deleting s1 too leaves the
      pointer on s1 (a HEAD set keeps its pointer when no snapshot is visible);
      restoring s1 flags it again
  (c) restoring s2 makes it latest again
  H5: a direct write of latest is refused
  (d) hard-deleting s1, then s2, one at a time: the pointer never names a
      hard-deleted snapshot
HEAD is never flagged latest.

Single steps are also covered in test_snapshot_writes.py
(test_soft_delete_latest_snapshot, test_restore_snapshot_by_status_delete,
test_prune_latest_snapshot_as_system, test_user_cannot_move_latest_to_older_snapshot,
test_caller_cannot_move_latest_of_a_snapshot_set); this test checks them in one
sequence together with the HEAD flag. It is skipped when snapshotting is off
(snapshots/conftest.py).
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.CATALOG)


def _set_properties(session: TestSessionWrapper, version_set: str) -> Dict[str, Any]:
    return sh.aspect_value(
        sh.get_entity(session, "versionSet", version_set), "versionSetProperties"
    )


def _version_properties(session: TestSessionWrapper, urn: str) -> Dict[str, Any]:
    return sh.aspect_value(
        sh.get_entity(session, "dataset", urn, aspects=["versionProperties"]),
        "versionProperties",
    )


def _set_removed(session: TestSessionWrapper, urn: str, removed: bool) -> None:
    response = sh.upsert(session, "dataset", urn, {"status": {"removed": removed}})
    assert response.status_code == 200, response.text
    wait_for_writes_to_sync()


def _eventually(check) -> None:
    with_test_retry(max_attempts=12)(check)()


def test_head_set_latest_regressions(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    head = orders
    s1 = sh.snapshot_ok(auth_session, head, expected_latest="HEAD")
    s2 = sh.snapshot_ok(auth_session, head, expected_latest="1")
    version_set = s1["versionSet"]
    assert s2["versionSet"] == version_set
    s1_urn, s2_urn = s1["urn"], s2["urn"]
    # The latest rule finds the set's other snapshots through search: wait until s1 is
    # indexed before s2 is deleted.
    wait_for_writes_to_sync()

    def _state(
        latest: str, flagged: Optional[str], snapshots: Tuple[str, ...] = ()
    ) -> None:
        assert _set_properties(auth_session, version_set).get("latest") == latest
        assert not _version_properties(auth_session, head).get("isLatest"), (
            "HEAD must never be flagged latest"
        )
        for snapshot in snapshots or (s1_urn, s2_urn):
            assert _version_properties(auth_session, snapshot).get("isLatest") is (
                snapshot == flagged
            ), snapshot

    _state(latest=s2_urn, flagged=s2_urn)

    # (a) Re-send HEAD's versionProperties unchanged.
    head_props = _version_properties(auth_session, head)
    response = sh.upsert(
        auth_session, "dataset", head, {"versionProperties": head_props}
    )
    assert response.status_code == 200, response.text
    _eventually(lambda: _state(latest=s2_urn, flagged=s2_urn))

    # (b) Soft-delete s2: s1 becomes latest.
    _set_removed(auth_session, s2_urn, True)
    _eventually(lambda: _state(latest=s1_urn, flagged=s1_urn))

    # No visible snapshot left: a HEAD set keeps its pointer.
    _set_removed(auth_session, s1_urn, True)

    def _pointer_stays_on_s1() -> None:
        assert _set_properties(auth_session, version_set).get("latest") == s1_urn
        assert not _version_properties(auth_session, head).get("isLatest")

    _eventually(_pointer_stays_on_s1)
    _set_removed(auth_session, s1_urn, False)
    _eventually(lambda: _state(latest=s1_urn, flagged=s1_urn))

    # (c) Restore s2: it is latest again.
    _set_removed(auth_session, s2_urn, False)
    _eventually(lambda: _state(latest=s2_urn, flagged=s2_urn))

    # H5: a user cannot change the latest of a HEAD set directly.
    before = _set_properties(auth_session, version_set)
    forged = dict(before)
    forged["latest"] = s1_urn
    response = sh.upsert(
        auth_session, "versionSet", version_set, {"versionSetProperties": forged}
    )
    assert response.status_code >= 400, response.text
    _state(latest=s2_urn, flagged=s2_urn)

    # (d) Hard-delete s1, then s2, one at a time.
    code, text = sh.hard_delete(auth_session, "dataset", s1_urn)
    assert code < 300, text
    _eventually(lambda: _state(latest=s2_urn, flagged=s2_urn, snapshots=(s2_urn,)))

    code, text = sh.hard_delete(auth_session, "dataset", s2_urn)
    assert code < 300, text

    def _pointer_left_deleted_snapshots() -> None:
        latest = _set_properties(auth_session, version_set).get("latest")
        assert latest not in (s1_urn, s2_urn), latest
        assert not _version_properties(auth_session, head).get("isLatest")

    _eventually(_pointer_left_deleted_snapshots)

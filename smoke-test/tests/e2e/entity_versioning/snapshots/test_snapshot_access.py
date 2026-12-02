"""
Smoke tests for who may create, resolve and list version snapshots.

Uses real native users: the admin and a plain reader with the default policies.
"""

from __future__ import annotations

import logging
from typing import Iterator, Tuple

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper, get_frontend_session
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain
from utilities.multi_user import cleanup_step_actor_user, make_step_actor_user

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.CATALOG)


@pytest.fixture(scope="module")
def admin_ui() -> Iterator[TestSessionWrapper]:
    session = TestSessionWrapper(get_frontend_session())
    yield session
    session.destroy()


@pytest.fixture(scope="module")
def reader(admin_ui: TestSessionWrapper) -> Iterator[Tuple[str, TestSessionWrapper]]:
    urn, session = make_step_actor_user(admin_ui, "snap-reader")
    yield urn, session
    session.destroy()
    cleanup_step_actor_user(admin_ui, urn)


def test_reader_cannot_create_but_can_read(
    auth_session: TestSessionWrapper,
    reader: Tuple[str, TestSessionWrapper],
    orders: str,
) -> None:
    _, reader_session = reader
    snapshot = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")

    code, _ = sh.create_snapshot(reader_session, orders, expected_latest="1")
    assert code == 403

    denied = sh.graphql(
        reader_session,
        """mutation($i: CreateVersionSnapshotInput!){
          createVersionSnapshot(input:$i){ version } }""",
        {"i": {"urn": orders, "expectedLatest": "1"}},
    )
    assert denied.get("errors"), denied

    code, _, resolved = sh.resolve(reader_session, orders, "1")
    assert code == 200 and resolved["urn"] == snapshot["urn"], (code, resolved)

    code, results = sh.batch_resolve(reader_session, [{"urn": orders, "version": "1"}])
    assert code == 200 and results[0]["resolved"]["entityUrn"] == snapshot["urn"], (
        results
    )

    # The listing is search-backed and lags the writes above.
    wait_for_writes_to_sync()
    assert orders in sh.list_all_current(reader_session, "dataset")

"""
Smoke tests for who may create, resolve, list and delete version snapshots.

Uses real native users: the admin, an editor with EDIT_ENTITY on the live
entity only, a plain reader with the default policies, and, when view
authorization is on, a user with no view access at all.

The module is marked ``global_policy_mutator`` because the view-denied test
switches off the default view policies while it runs.
"""

from __future__ import annotations

import logging
from typing import Callable, Iterator, Tuple

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.privileges.utils import create_metadata_policy, remove_policy
from tests.e2e.utils import (
    TestSessionWrapper,
    get_frontend_session,
    unique_suffix,
    with_test_retry,
)
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain
from utilities.multi_user import cleanup_step_actor_user, make_step_actor_user

logger = logging.getLogger(__name__)

pytestmark = [
    pytest.mark.domain(Domain.CATALOG),
    pytest.mark.global_policy_mutator,
]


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


@pytest.fixture(scope="module")
def editor(admin_ui: TestSessionWrapper) -> Iterator[Tuple[str, TestSessionWrapper]]:
    urn, session = make_step_actor_user(admin_ui, "snap-editor")
    yield urn, session
    session.destroy()
    cleanup_step_actor_user(admin_ui, urn)


@pytest.fixture
def grant(
    admin_ui: TestSessionWrapper,
) -> Iterator[Callable[[str, str, list], str]]:
    """Grant a metadata policy on one URN to one user; revoked at teardown."""
    policies = []

    def _grant(user_urn: str, resource_urn: str, privileges: list) -> str:
        policy_urn = create_metadata_policy(
            admin_ui,
            name=f"snapshot access {unique_suffix()}",
            description="version snapshot access smoke test",
            privileges=privileges,
            user_urn=user_urn,
            resource_urn=resource_urn,
        )
        policies.append(policy_urn)
        return policy_urn

    yield _grant
    for policy_urn in policies:
        try:
            remove_policy(policy_urn, admin_ui)
        except Exception:
            logger.warning("Failed to remove policy %s", policy_urn, exc_info=True)


@with_test_retry(max_attempts=10)
def _expect_create(
    session: TestSessionWrapper, urn: str, expected_status: int, **kwargs
) -> dict:
    code, body = sh.create_snapshot(session, urn, **kwargs)
    assert code == expected_status, (code, body)
    return body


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

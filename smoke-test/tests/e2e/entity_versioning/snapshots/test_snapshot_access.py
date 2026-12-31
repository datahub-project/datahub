"""
Smoke tests for who may create, resolve, list and delete version snapshots.

Uses real native users: the admin, an editor with EDIT_ENTITY on the live
entity only, a plain reader with the default policies, and, when view
authorization is on, a user with no view access at all.

The module is marked ``global_policy_mutator`` because the view-denied test
switches off the default view policies while it runs.
"""

from __future__ import annotations

import json
import logging
from typing import Callable, Iterator, Tuple

import pytest
import tenacity

from tests.e2e.authorization.utils import is_view_authorization_enabled
from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.privileges.utils import (
    create_metadata_policy,
    remove_policy,
    set_base_platform_privileges_policy_status,
    set_view_dataset_sensitive_info_policy_status,
    set_view_entity_profile_privileges_policy_status,
)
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


class _PolicyNotYetApplied(Exception):
    """A create was refused while a newly granted policy may still be propagating."""


# Create is not idempotent: retry only a 403 (the grant not applied yet). Any other answer, such as
# a 412 after an earlier attempt succeeded, fails at once.
@with_test_retry(
    max_attempts=10, retry=tenacity.retry_if_exception_type(_PolicyNotYetApplied)
)
def _expect_create(
    session: TestSessionWrapper, urn: str, expected_status: int, **kwargs
) -> dict:
    code, body = sh.create_snapshot(session, urn, **kwargs)
    if code == 403 and expected_status != 403:
        raise _PolicyNotYetApplied(body)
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


def test_editor_of_the_live_entity_can_create_and_extend_the_set(
    editor: Tuple[str, TestSessionWrapper],
    grant: Callable[[str, str, list], str],
    orders: str,
) -> None:
    editor_urn, editor_session = editor
    grant(
        editor_urn, orders, ["EDIT_ENTITY", "VIEW_ENTITY_PAGE", "GET_ENTITY_PRIVILEGE"]
    )

    first = _expect_create(editor_session, orders, 200, expected_latest="HEAD")
    assert first["version"] == "1"
    second = _expect_create(editor_session, orders, 200, expected_latest="1")
    assert second["version"] == "2"


def test_deleting_a_set_needs_delete_on_the_set_and_its_head(
    auth_session: TestSessionWrapper,
    editor: Tuple[str, TestSessionWrapper],
    grant: Callable[[str, str, list], str],
    orders: str,
) -> None:
    editor_urn, editor_session = editor
    snapshot = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    grant(
        editor_urn, orders, ["EDIT_ENTITY", "VIEW_ENTITY_PAGE", "GET_ENTITY_PRIVILEGE"]
    )

    @with_test_retry(max_attempts=10)
    def delete_denied() -> None:
        code, body = sh.delete_set(editor_session, snapshot["versionSet"])
        assert code == 403, (code, body)

    delete_denied()
    assert sh.get_entity(auth_session, "dataset", snapshot["urn"]) is not None

    grant(editor_urn, orders, ["DELETE_ENTITY"])

    @with_test_retry(max_attempts=10)
    def delete_allowed() -> None:
        code, body = sh.delete_set(editor_session, snapshot["versionSet"])
        assert code == 200, (code, body)

    delete_allowed()
    assert sh.get_entity(auth_session, "dataset", snapshot["urn"]) is None
    head = sh.get_entity(auth_session, "dataset", orders)
    assert head is not None and "versionProperties" not in head


def test_user_without_view_access_sees_nothing_and_a_head_policy_covers_snapshots(
    auth_session: TestSessionWrapper,
    admin_ui: TestSessionWrapper,
    reader: Tuple[str, TestSessionWrapper],
    grant: Callable[[str, str, list], str],
    orders: str,
) -> None:
    if not is_view_authorization_enabled(auth_session):
        pytest.skip("VIEW_AUTHORIZATION_ENABLED is false")
    reader_urn, reader_session = reader
    snapshot = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    missing = sh.dataset_urn("never_created")

    def graphql_resolve(urn: str) -> dict:
        return sh.graphql(
            reader_session,
            'query($u:String!){ resolveVersion(urn:$u, version:"1"){ urn } }',
            {"u": urn},
        )

    def graphql_batch(urn: str) -> dict:
        body = sh.graphql(
            reader_session,
            """query($i:[BatchResolveVersionInput!]!){
              batchResolveVersions(items:$i){ errorCode resolved { version entity { urn } } } }""",
            {"i": [{"urn": urn, "version": "1"}]},
        )
        return body["data"]["batchResolveVersions"][0]

    try:
        set_base_platform_privileges_policy_status("INACTIVE", admin_ui)
        set_view_dataset_sensitive_info_policy_status("INACTIVE", admin_ui)
        set_view_entity_profile_privileges_policy_status("INACTIVE", admin_ui)
        wait_for_writes_to_sync(mae_only=True)

        @with_test_retry(max_attempts=10)
        def hidden() -> None:
            # Every probe must match what a URN that does not exist returns.
            resolved = graphql_resolve(orders)
            assert resolved == graphql_resolve(missing), resolved
            assert resolved["data"]["resolveVersion"] is None
            assert graphql_batch(orders) == graphql_batch(missing)

            code, _, _ = sh.resolve(reader_session, orders, "1")
            assert code == sh.resolve(reader_session, missing, "1")[0] == 404

            _, rest_batch = sh.batch_resolve(
                reader_session,
                [{"urn": orders, "version": "1"}, {"urn": missing, "version": "1"}],
            )
            assert [r["resolved"].get("entityUrn") for r in rest_batch] == [None, None]
            assert [r["resolved"].get("version") for r in rest_batch] == [None, None]

            assert orders not in sh.list_all_current(reader_session, "dataset")

        hidden()

        # A policy on HEAD also covers its snapshots.
        grant(
            reader_urn,
            orders,
            ["VIEW_ENTITY_PAGE", "GET_ENTITY_PRIVILEGE", "VIEW_ENTITY"],
        )

        @with_test_retry(max_attempts=10)
        def visible() -> None:
            resolved = graphql_resolve(orders)
            assert resolved["data"]["resolveVersion"]["urn"] == snapshot["urn"], (
                json.dumps(resolved)
            )
            code, _, body = sh.resolve(reader_session, orders, "1")
            assert code == 200 and body["urn"] == snapshot["urn"], (code, body)
            assert orders in sh.list_all_current(reader_session, "dataset")

        visible()
    finally:
        set_base_platform_privileges_policy_status("ACTIVE", admin_ui)
        set_view_dataset_sensitive_info_policy_status("ACTIVE", admin_ui)
        set_view_entity_profile_privileges_policy_status("ACTIVE", admin_ui)
        wait_for_writes_to_sync(mae_only=True)

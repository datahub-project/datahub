"""
Smoke tests for deleting version snapshots and version sets.

A snapshot can be deleted on its own, with its column copies. Deleting a version
set removes the set, its snapshots, their column copies and the assertion
snapshots taken of them; the set can't be hard-deleted without that cascade.
Column copies go only with DATAHUB_HARD_DELETE_DELETE_COLUMNS_ENABLED on, which
smoke-test/env/gms.env sets.
"""

from __future__ import annotations

from typing import Callable

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper, unique_suffix
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.CATALOG)


def _id_column(dataset_urn: str) -> str:
    return f"urn:li:schemaField:({dataset_urn},id)"


@pytest.fixture
def documented_orders(auth_session: TestSessionWrapper, orders: str) -> str:
    """``orders`` with metadata on its id column; a column without any gets no copy."""
    response = sh.upsert(
        auth_session,
        "schemaField",
        _id_column(orders),
        {"documentation": {"documentations": [{"documentation": "order id"}]}},
    )
    assert response.status_code == 200, response.text
    return orders


def test_snapshot_soft_delete_keeps_the_row(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    snapshot = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")

    response = sh.upsert(
        auth_session, "dataset", snapshot["urn"], {"status": {"removed": True}}
    )
    assert response.status_code == 200, response.text

    assert sh.get_entity(auth_session, "dataset", snapshot["urn"]) is not None


def test_snapshot_hard_delete_removes_its_column_copies(
    auth_session: TestSessionWrapper, documented_orders: str
) -> None:
    snapshot = sh.snapshot_ok(auth_session, documented_orders, expected_latest="HEAD")
    column_copy = _id_column(snapshot["urn"])
    assert sh.get_entity(auth_session, "schemaField", column_copy) is not None

    code, text = sh.hard_delete(auth_session, "dataset", snapshot["urn"])
    assert code == 200, (code, text)

    assert sh.get_entity(auth_session, "dataset", snapshot["urn"]) is None
    assert sh.get_entity(auth_session, "schemaField", column_copy) is None
    assert sh.get_entity(auth_session, "dataset", documented_orders) is not None


@pytest.mark.parametrize("use_graphql", [False, True], ids=["openapi", "graphql"])
def test_delete_version_set_cascades(
    auth_session: TestSessionWrapper,
    documented_orders: str,
    use_graphql: bool,
) -> None:
    first = sh.snapshot_ok(auth_session, documented_orders, expected_latest="HEAD")
    second = sh.snapshot_ok(auth_session, documented_orders, expected_latest="1")
    version_set = first["versionSet"]
    for snapshot in (first, second):
        column_copy = _id_column(snapshot["urn"])
        assert sh.get_entity(auth_session, "schemaField", column_copy) is not None
    # The cascade finds members through VersionOf graph edges, written asynchronously.
    wait_for_writes_to_sync()

    if use_graphql:
        body = sh.graphql(
            auth_session,
            """mutation($i: DeleteVersionSetInput!){
              deleteVersionSet(input:$i){ versionSet head deletedSnapshots
                deletedColumnCopies headDeleted } }""",
            {"i": {"versionSet": version_set}},
        )
        result = body["data"]["deleteVersionSet"]
        deleted = result["deletedSnapshots"]
    else:
        code, result = sh.delete_set(auth_session, version_set)
        assert code == 200, (code, result)
        deleted = result.get("deletedSnapshots")
    assert sorted(deleted) == sorted([first["urn"], second["urn"]]), result
    assert result["deletedColumnCopies"] == 2, result

    assert sh.get_entity(auth_session, "versionSet", version_set) is None
    for snapshot in (first, second):
        assert sh.get_entity(auth_session, "dataset", snapshot["urn"]) is None
        assert (
            sh.get_entity(auth_session, "schemaField", _id_column(snapshot["urn"]))
            is None
        )

    # HEAD stays as an ordinary entity: no versionProperties, hard-deletable.
    head = sh.get_entity(auth_session, "dataset", documented_orders)
    assert head is not None
    assert not sh.aspect_value(head, "versionProperties")
    code, text = sh.hard_delete(auth_session, "dataset", documented_orders)
    assert code == 200, (code, text)


def test_delete_version_set_with_delete_head_removes_head(
    auth_session: TestSessionWrapper, documented_orders: str
) -> None:
    first = sh.snapshot_ok(auth_session, documented_orders, expected_latest="HEAD")

    code, result = sh.delete_set(auth_session, first["versionSet"], delete_head=True)
    assert code == 200, (code, result)

    assert sh.get_entity(auth_session, "dataset", documented_orders) is None
    live_column = _id_column(documented_orders)
    assert sh.get_entity(auth_session, "schemaField", live_column) is None
    assert sh.get_entity(auth_session, "dataset", first["urn"]) is None


def test_delete_version_set_deletes_assertion_snapshots_of_its_snapshots(
    auth_session: TestSessionWrapper,
    live_entities: Callable[[str, str], str],
    orders: str,
) -> None:
    snapshot = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    assertion = live_entities(
        "assertion", f"urn:li:assertion:snap-delete-{unique_suffix()}"
    )
    response = sh.upsert(
        auth_session,
        "assertion",
        assertion,
        {
            "assertionInfo": {
                "type": "CUSTOM",
                "entityUrn": orders,
                "customAssertion": {"type": "smoke", "entity": orders},
            }
        },
    )
    assert response.status_code == 200, response.text
    # Its snapshot targets the dataset's latest snapshot instead of the live dataset.
    assertion_snapshot = sh.snapshot_ok(auth_session, assertion, expected_latest="HEAD")
    # The cascade finds assertion snapshots through search.
    wait_for_writes_to_sync()

    code, result = sh.delete_set(auth_session, snapshot["versionSet"])
    assert code == 200, (code, result)

    assert sh.get_entity(auth_session, "assertion", assertion_snapshot["urn"]) is None
    assert sh.get_entity(auth_session, "assertion", assertion) is not None


def test_hard_deleting_a_version_set_with_a_head_is_refused(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    first = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")

    code, text = sh.hard_delete(auth_session, "versionSet", first["versionSet"])
    assert code >= 400, (code, text)
    assert "deleteVersionSet" in text, text

    assert sh.get_entity(auth_session, "versionSet", first["versionSet"]) is not None
    assert sh.get_entity(auth_session, "dataset", first["urn"]) is not None

"""
Smoke tests for write protection around version snapshots.

Snapshots and their column copies are immutable; HEAD stays writable; and a
snapshot's status can still change (soft delete).
"""

from __future__ import annotations

from typing import Iterator

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper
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
def structured_property(auth_session: TestSessionWrapper) -> Iterator[str]:
    # No dot in the name: search checks filters on such a property against its status.
    name = f"snapretention{sh.unique_suffix()}"
    urn = f"urn:li:structuredProperty:{name}"
    response = sh.upsert(
        auth_session,
        "structuredProperty",
        urn,
        {
            "propertyDefinition": {
                "qualifiedName": name,
                "valueType": "urn:li:dataType:datahub.string",
                "entityTypes": ["urn:li:entityType:datahub.dataset"],
            }
        },
    )
    assert response.status_code == 200, response.text
    # A value indexed before the property's search mapping exists can't be found by search.
    wait_for_writes_to_sync()
    yield urn
    sh.hard_delete(auth_session, "structuredProperty", urn)


def _soft_delete_property(auth_session: TestSessionWrapper, urn: str) -> None:
    response = sh.upsert(
        auth_session, "structuredProperty", urn, {"status": {"removed": True}}
    )
    assert response.status_code == 200, response.text


def test_property_held_by_a_snapshot_can_only_be_soft_deleted(
    auth_session: TestSessionWrapper, orders: str, structured_property: str
) -> None:
    assigned = sh.upsert(
        auth_session,
        "dataset",
        orders,
        {
            "structuredProperties": {
                "properties": [
                    {
                        "propertyUrn": structured_property,
                        "values": [{"string": "30d"}],
                    }
                ]
            }
        },
    )
    assert assigned.status_code == 200, assigned.text
    sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    wait_for_writes_to_sync()

    _soft_delete_property(auth_session, structured_property)
    code, text = sh.hard_delete(auth_session, "structuredProperty", structured_property)

    assert code >= 400, text
    assert "version snapshots hold values" in text


def test_property_no_snapshot_holds_can_be_hard_deleted(
    auth_session: TestSessionWrapper, structured_property: str
) -> None:
    _soft_delete_property(auth_session, structured_property)
    code, text = sh.hard_delete(auth_session, "structuredProperty", structured_property)

    assert code < 300, text
    assert (
        sh.get_entity(auth_session, "structuredProperty", structured_property) is None
    )

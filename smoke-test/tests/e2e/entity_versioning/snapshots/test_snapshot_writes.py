"""
Smoke tests for write protection around version snapshots.

Snapshots and their column copies are immutable; HEAD stays writable; and a
snapshot's status can still change (soft delete).
"""

from __future__ import annotations

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper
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


def test_server_managed_set_fields_cannot_be_changed(
    auth_session: TestSessionWrapper, orders: str, snapshotted: dict
) -> None:
    version_set = snapshotted["versionSet"]
    before = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set),
        "versionSetProperties",
    )

    forged = dict(before)
    forged["head"] = snapshotted["urn"]
    forged["lastServerLabel"] = 99
    response = sh.upsert(
        auth_session, "versionSet", version_set, {"versionSetProperties": forged}
    )
    assert response.status_code >= 400, response.text

    after = sh.aspect_value(
        sh.get_entity(auth_session, "versionSet", version_set),
        "versionSetProperties",
    )
    assert after["head"] == orders
    assert after["lastServerLabel"] == before["lastServerLabel"]

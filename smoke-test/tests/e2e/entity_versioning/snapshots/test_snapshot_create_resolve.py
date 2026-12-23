"""
Smoke tests for creating and resolving version snapshots.

Covers server-assigned and caller-supplied labels, the conflict codes, column
copies, the markers that keep snapshots inert, resolve (OpenAPI and GraphQL),
batch resolve and the HEAD and snapshot flags.
"""

from __future__ import annotations

import json
import logging
import urllib.parse
from typing import Any, Callable

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.CATALOG)


def _snapshot_urn(live_urn: str, label: str) -> str:
    return live_urn.replace(",PROD)", f"~{label},PROD)")


def test_server_assigned_labels(auth_session: TestSessionWrapper, orders: str) -> None:
    first = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    assert first["version"] == "1"
    assert first["urn"] == _snapshot_urn(orders, "1")

    head = sh.get_entity(auth_session, "dataset", orders)
    head_props = sh.aspect_value(head, "versionProperties")
    assert head_props["version"]["versionTag"] == "HEAD"
    assert not head_props.get("isLatest")

    version_set = sh.get_entity(auth_session, "versionSet", first["versionSet"])
    set_props = sh.aspect_value(version_set, "versionSetProperties")
    assert set_props["latest"] == first["urn"]
    assert set_props["head"] == orders
    assert set_props["lastServerLabel"] == 1

    sh.upsert(
        auth_session,
        "dataset",
        orders,
        {"datasetProperties": {"description": "orders v2"}},
    )
    # expectedLatest is optional; without it a retry would make another snapshot.
    second = sh.snapshot_ok(auth_session, orders)
    assert second["version"] == "2"

    code, body = sh.create_snapshot(auth_session, orders, expected_latest="1")
    assert code == 409 and "STALE_LATEST" in json.dumps(body), body

    code, body = sh.create_snapshot(
        auth_session, orders, expected_latest="2", if_unmodified_since=1
    )
    assert code == 409 and "HEAD_MODIFIED" in json.dumps(body), body

    previous = sh.get_entity(
        auth_session, "dataset", first["urn"], system_metadata=True
    )
    previous_props = (previous or {}).get("versionProperties", {})
    assert previous_props["value"]["isLatest"] is False
    assert (
        previous_props["systemMetadata"]["properties"]["versionSnapshot"]
        == first["urn"]
    )


def test_snapshot_copies_aspects_and_stays_inert(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    snapshot = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    snap_urn = snapshot["urn"]
    copy = sh.get_entity(auth_session, "dataset", snap_urn, system_metadata=True) or {}
    live = sh.get_entity(auth_session, "dataset", orders) or {}
    upstream = live["upstreamLineage"]["value"]["upstreams"][0]["dataset"]

    assert sh.aspect_value(copy, "datasetProperties")["description"] == "orders v1"
    assert "status" not in copy
    # The default dataset policy excludes deprecation: it describes HEAD, not its content.
    assert "deprecation" not in copy
    props = sh.aspect_value(copy, "versionProperties")
    assert props["isLatest"] is True and props["isSnapshot"] is True

    # Free-text URNs are left alone and an unversioned upstream stays a live reference.
    custom = sh.aspect_value(copy, "datasetProperties")["customProperties"]
    assert custom["note"] == orders
    assert copy["upstreamLineage"]["value"]["upstreams"][0]["dataset"] == upstream

    markers = copy["datasetProperties"]["systemMetadata"]["properties"]
    assert markers["versionSnapshot"] == snap_urn
    key_markers = sh.key_row_markers(auth_session, "dataset", snap_urn, "datasetKey")
    assert key_markers["versionSnapshotHead"] == orders


def test_column_copies_carry_snapshot_flags(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    # Only a column with schemaField metadata gets a copy, so document one first.
    live_column = f"urn:li:schemaField:({orders},id)"
    response = sh.upsert(
        auth_session,
        "schemaField",
        live_column,
        {"documentation": {"documentations": [{"documentation": "order id"}]}},
    )
    assert response.status_code == 200, response.text
    try:
        snapshot = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
        column_copy = f"urn:li:schemaField:({snapshot['urn']},id)"
        entity = sh.get_entity(auth_session, "schemaField", column_copy)
        assert entity is not None, column_copy
        flags = sh.aspect_value(entity, "snapshotProperties")
        assert flags["isSnapshot"] is True and flags["isLatest"] is False
        assert flags["head"] == live_column
        # A column without copyable schemaField aspects gets no copy. Checked only when the
        # live column has no entity at all (the schemaField side effect is off), since
        # side-effect aspects count as metadata.
        if (
            sh.get_entity(
                auth_session, "schemaField", f"urn:li:schemaField:({orders},amount)"
            )
            is None
        ):
            uncopied = f"urn:li:schemaField:({snapshot['urn']},amount)"
            assert sh.get_entity(auth_session, "schemaField", uncopied) is None, (
                uncopied
            )
    finally:
        sh.hard_delete(auth_session, "schemaField", live_column)


def test_resolve_labels(auth_session: TestSessionWrapper, orders: str) -> None:
    first = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    second = sh.snapshot_ok(auth_session, orders, expected_latest="1")

    for label, expected in [
        ("HEAD", orders),
        ("latest", second["urn"]),
        ("1", first["urn"]),
        ("2", second["urn"]),
    ]:
        code, _, body = sh.resolve(auth_session, orders, label)
        assert code == 200 and body["urn"] == expected, (label, code, body)

    code, _, _ = sh.resolve(auth_session, orders, "99")
    assert code == 404

    graphql = sh.graphql(
        auth_session,
        # Selecting more than urn loads the entity through its data loader.
        """query($u:String!){ resolveVersion(urn:$u, version:"1"){
          urn ... on Dataset { versionProperties { isSnapshot } } } }""",
        {"u": orders},
    )
    resolved = graphql["data"]["resolveVersion"]
    assert resolved["urn"] == first["urn"], graphql
    assert resolved["versionProperties"]["isSnapshot"] is True, graphql


def test_resolve_unversioned_entity_returns_itself(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    code, _, body = sh.resolve(auth_session, orders, "latest")
    assert code == 200 and body["urn"] == orders, (code, body)


def test_batch_resolve_reports_bad_items_per_item(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    first = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")

    code, results = sh.batch_resolve(
        auth_session,
        [{"urn": "garbage"}, {"urn": orders, "version": "1"}],
    )
    assert code == 200, results
    assert results[0]["errorCode"] == "INVALID_URN"
    assert results[1]["resolved"]["entityUrn"] == first["urn"]

    body = sh.graphql(
        auth_session,
        """query($i:[BatchResolveVersionInput!]!){
          batchResolveVersions(items:$i){ urn errorCode resolved { version entity { urn } } }
        }""",
        {"i": [{"urn": "garbage"}, {"urn": orders, "version": "1"}]},
    )
    items = body["data"]["batchResolveVersions"]
    assert items[0]["errorCode"] == "INVALID_URN"
    assert items[1]["resolved"]["entity"]["urn"] == first["urn"], body


def test_caller_supplied_labels(
    auth_session: TestSessionWrapper, live_entities: Callable[[str, str], str]
) -> None:
    pricing = live_entities("dataset", sh.dataset_urn("pricing"))
    sh.upsert(
        auth_session, "dataset", pricing, {"datasetProperties": {"description": "p1"}}
    )

    created = sh.snapshot_ok(auth_session, pricing, version="1.2.0", sort_id="0001")
    assert created["urn"] == _snapshot_urn(pricing, "1_2_0")

    repeat = sh.snapshot_ok(auth_session, pricing, version="1.2.0", sort_id="0001")
    assert repeat["alreadyExisted"] is True

    refusals: list[tuple[dict[str, Any], int, str]] = [
        ({"version": "1.2.0", "sort_id": "0002"}, 409, "LABEL_EXISTS"),
        ({"version": "1.1.0", "sort_id": "0000"}, 409, "SORT_ID_NOT_ABOVE_LATEST"),
        ({"version": "head", "sort_id": "0005"}, 400, "RESERVED_LABEL"),
        ({"expected_latest": "1.2.0"}, 400, "LABEL_MODE_MISMATCH"),
    ]
    for kwargs, status, code_name in refusals:
        code, body = sh.create_snapshot(auth_session, pricing, **kwargs)
        assert code == status and code_name in json.dumps(body), (kwargs, code, body)

    code, _, resolved = sh.resolve(auth_session, pricing, "1.2.0")
    assert code == 200 and resolved["urn"] == created["urn"], resolved


def test_urn_too_long_is_refused(
    auth_session: TestSessionWrapper, live_entities: Callable[[str, str], str]
) -> None:
    # HEAD fits in 512 encoded bytes; the "~1" suffix pushes the snapshot URN over.
    prefix = sh.dataset_urn("")
    padding = 511 - len(urllib.parse.quote(prefix, safe=""))
    long_urn = live_entities("dataset", prefix.replace(".,", f".{'x' * padding},"))
    assert len(urllib.parse.quote(long_urn, safe="")) == 511
    response = sh.upsert(
        auth_session,
        "dataset",
        long_urn,
        {"datasetProperties": {"description": "long"}},
    )
    assert response.status_code == 200, response.text

    code, body = sh.create_snapshot(auth_session, long_urn, expected_latest="HEAD")
    assert code == 400 and "URN_TOO_LONG" in json.dumps(body), (code, body)


def test_graphql_create_and_head_flags(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    body = sh.graphql(
        auth_session,
        """mutation($i: CreateVersionSnapshotInput!){
          createVersionSnapshot(input:$i){ snapshot { urn } version alreadyExisted
            versionSet { latestVersion { urn } } } }""",
        {"i": {"urn": orders, "expectedLatest": "HEAD"}},
    )
    created = body["data"]["createVersionSnapshot"]
    assert created["snapshot"]["urn"] == _snapshot_urn(orders, "1"), body
    assert (
        created["versionSet"]["latestVersion"]["urn"] == created["snapshot"]["urn"]
    ), body
    sh.record_snapshot(orders, created["snapshot"]["urn"])

    flags = sh.graphql(
        auth_session,
        """query($h:String!,$s:String!){
          head: dataset(urn:$h){ versionProperties { isHead isSnapshot } }
          snap: dataset(urn:$s){ versionProperties { isHead isSnapshot } } }""",
        {"h": orders, "s": created["snapshot"]["urn"]},
    )["data"]
    assert flags["head"]["versionProperties"] == {"isHead": True, "isSnapshot": False}
    assert flags["snap"]["versionProperties"] == {"isHead": False, "isSnapshot": True}


def test_server_snapshot_after_soft_deleted_top_snapshot(
    auth_session: TestSessionWrapper, orders: str
) -> None:
    """
    ~1 and ~2; soft-delete ~2, create ~3, restore ~2: ~3 sorts above ~2, so it
    stays latest. HEAD stays HEAD.
    """
    sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    second = sh.snapshot_ok(auth_session, orders, expected_latest="1")
    # The latest rule finds ~1 through search: wait until it is indexed.
    wait_for_writes_to_sync()
    response = sh.upsert(
        auth_session, "dataset", second["urn"], {"status": {"removed": True}}
    )
    assert response.status_code == 200, response.text

    @with_test_retry(max_attempts=12)
    def _latest_is_first() -> None:
        code, _, body = sh.resolve(auth_session, orders, "latest")
        assert code == 200 and body["urn"] == _snapshot_urn(orders, "1"), body

    _latest_is_first()

    third = sh.snapshot_ok(auth_session, orders)
    assert third["version"] == "3"
    wait_for_writes_to_sync()
    response = sh.upsert(
        auth_session, "dataset", second["urn"], {"status": {"removed": False}}
    )
    assert response.status_code == 200, response.text

    @with_test_retry(max_attempts=12)
    def _latest_is_third() -> None:
        code, _, body = sh.resolve(auth_session, orders, "latest")
        assert code == 200 and body["urn"] == third["urn"], body
        code, _, body = sh.resolve(auth_session, orders, "HEAD")
        assert code == 200 and body["urn"] == orders, body

    _latest_is_third()

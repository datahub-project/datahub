"""
Smoke tests for how version snapshots show up in search.

Search, scroll, autocomplete and browse return live entities only. A snapshot
named explicitly by URN is still found, and naming HEAD does not bring its
snapshots back.
"""

from __future__ import annotations

import logging
from typing import List, Optional, Tuple

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import (
    TestSessionWrapper,
    reads_search_v3,
    wait_for_browse_path_entity,
    with_test_retry,
)
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.CATALOG)


def _search(
    session: TestSessionWrapper,
    query: str,
    urn_filter: Optional[List[str]] = None,
) -> Tuple[int, List[str]]:
    search_input: dict = {
        "type": "DATASET",
        "query": query,
        "start": 0,
        "count": 50,
        "searchFlags": {"skipCache": True},
    }
    if urn_filter:
        search_input["orFilters"] = _urn_or_filters(urn_filter)
    body = sh.graphql(
        session,
        "query($i: SearchInput!){ search(input:$i){ total searchResults { entity { urn } } } }",
        {"i": search_input},
    )
    result = body["data"]["search"]
    return result["total"], [r["entity"]["urn"] for r in result["searchResults"]]


def _urn_or_filters(urns: List[str]) -> List[dict]:
    return [{"and": [{"field": "urn", "values": urns, "condition": "EQUAL"}]}]


def _scroll(session: TestSessionWrapper, query: str) -> List[str]:
    body = sh.graphql(
        session,
        "query($i: ScrollAcrossEntitiesInput!){ scrollAcrossEntities(input:$i)"
        "{ searchResults { entity { urn } } } }",
        {
            "i": {
                "types": ["DATASET"],
                "query": query,
                "count": 50,
                "searchFlags": {"skipCache": True},
            }
        },
    )
    results = body["data"]["scrollAcrossEntities"]["searchResults"]
    return [r["entity"]["urn"] for r in results]


def _autocomplete(session: TestSessionWrapper, query: str) -> List[str]:
    body = sh.graphql(
        session,
        "query($i: AutoCompleteInput!){ autoComplete(input:$i){ entities { urn } } }",
        {"i": {"type": "DATASET", "query": query, "limit": 50}},
    )
    return [e["urn"] for e in body["data"]["autoComplete"]["entities"]]


def _browse(session: TestSessionWrapper, path: List[str]) -> List[str]:
    body = sh.graphql(
        session,
        "query($i: BrowseInput!){ browse(input:$i){ entities { urn } } }",
        {"i": {"type": "DATASET", "path": path, "start": 0, "count": 50}},
    )
    return [e["urn"] for e in body["data"]["browse"]["entities"]]


@pytest.fixture
def two_snapshots(auth_session: TestSessionWrapper, orders: str) -> dict:
    first = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    sh.upsert(
        auth_session,
        "dataset",
        orders,
        {
            "datasetProperties": {
                **sh.dataset_names(orders),
                "description": "orders v2",
            }
        },
    )
    second = sh.snapshot_ok(auth_session, orders, expected_latest="1")
    return {"first": first["urn"], "second": second["urn"]}


@pytest.fixture
def browse_folder(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> List[str]:
    """A browse folder that holds orders, set before one more snapshot is taken.

    The upserted dataset has no browse path of its own, so the test gives it one.
    Legacy browse returns nothing once reads use Search V3 (browseV2 replaces it).
    """
    if reads_search_v3(auth_session):
        pytest.skip("Legacy browse returns no entities once reads use Search V3")
    folder = _name(orders)
    response = sh.upsert(
        auth_session, "dataset", orders, {"browsePaths": {"paths": [f"/{folder}"]}}
    )
    assert response.status_code == 200, response.text
    sh.snapshot_ok(auth_session, orders, expected_latest="2")
    wait_for_browse_path_entity(auth_session, path=[folder], expected_urn=orders)
    return [folder]


def _name(orders: str) -> str:
    # The run-unique schema part keeps other datasets out of the results.
    return orders.split(",")[1].split(".")[0]


def _mine(urns: List[str], orders: str) -> List[str]:
    """The results that belong to this test's orders dataset and its snapshots."""
    stem = orders.replace(",PROD)", "")
    return [u for u in urns if u.startswith(stem)]


@with_test_retry()
def test_default_search_returns_head_only(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    total, urns = _search(auth_session, _name(orders))
    assert _mine(urns, orders) == [orders]
    assert total == len(urns)


@with_test_retry()
def test_scroll_returns_head_only(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    assert _mine(_scroll(auth_session, _name(orders)), orders) == [orders]


@with_test_retry()
def test_autocomplete_returns_head_only(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    assert _mine(_autocomplete(auth_session, "orders"), orders) == [orders]


@with_test_retry()
def test_browse_lists_head_only(
    auth_session: TestSessionWrapper, orders: str, browse_folder: List[str]
) -> None:
    assert _mine(_browse(auth_session, browse_folder), orders) == [orders]


@with_test_retry()
def test_explicit_urn_filter_admits_an_older_snapshot(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    _, urns = _search(auth_session, "*", urn_filter=[two_snapshots["first"]])
    assert urns == [two_snapshots["first"]]


@with_test_retry()
def test_urn_filter_naming_head_does_not_return_its_snapshots(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    _, urns = _search(auth_session, "*", urn_filter=[orders])
    assert urns == [orders]

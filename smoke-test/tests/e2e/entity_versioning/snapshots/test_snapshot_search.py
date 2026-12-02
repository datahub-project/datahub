"""
Smoke tests for how version snapshots show up in search.

By default search returns live entities only. With
``useHeadInsteadOfLatestSnapshot=false`` it returns HEAD and the latest
snapshot of each set. A snapshot named explicitly by URN is always found.
"""

from __future__ import annotations

import logging
from typing import List, Optional, Tuple

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper, with_test_retry
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.CATALOG)


def _search(
    session: TestSessionWrapper,
    query: str,
    use_head: Optional[bool] = None,
    urn_filter: Optional[List[str]] = None,
) -> Tuple[int, List[str]]:
    flags: dict = {"skipCache": True}
    if use_head is not None:
        flags["useHeadInsteadOfLatestSnapshot"] = use_head
    search_input: dict = {
        "type": "DATASET",
        "query": query,
        "start": 0,
        "count": 50,
        "searchFlags": flags,
    }
    if urn_filter:
        search_input["orFilters"] = [
            {"and": [{"field": "urn", "values": urn_filter, "condition": "EQUAL"}]}
        ]
    body = sh.graphql(
        session,
        "query($i: SearchInput!){ search(input:$i){ total searchResults { entity { urn } } } }",
        {"i": search_input},
    )
    result = body["data"]["search"]
    return result["total"], [r["entity"]["urn"] for r in result["searchResults"]]


@pytest.fixture
def two_snapshots(auth_session: TestSessionWrapper, orders: str) -> dict:
    first = sh.snapshot_ok(auth_session, orders, expected_latest="HEAD")
    sh.upsert(
        auth_session,
        "dataset",
        orders,
        {"datasetProperties": {"description": "orders v2"}},
    )
    second = sh.snapshot_ok(auth_session, orders, expected_latest="1")
    return {"first": first["urn"], "second": second["urn"]}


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
def test_search_with_flag_off_returns_head_and_latest_snapshot(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    _, urns = _search(auth_session, _name(orders), use_head=False)
    assert sorted(_mine(urns, orders)) == sorted([orders, two_snapshots["second"]])


@with_test_retry()
def test_explicit_urn_filter_admits_an_older_snapshot(
    auth_session: TestSessionWrapper, orders: str, two_snapshots: dict
) -> None:
    _, urns = _search(auth_session, "*", urn_filter=[two_snapshots["first"]])
    assert urns == [two_snapshots["first"]]

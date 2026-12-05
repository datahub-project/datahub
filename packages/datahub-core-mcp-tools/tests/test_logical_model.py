"""get_entities shows logical model links."""

import copy
from typing import Any, Iterable, Optional, cast
from unittest.mock import MagicMock, patch

import pytest
from fastmcp.exceptions import ToolError

from datahub_core_mcp_tools.graphql_helpers import with_datahub_client
from datahub_core_mcp_tools.read_backend import (
    JsonObject,
    ReadBackend,
    ReadBackendBinding,
)
from datahub_core_mcp_tools.tool_context import ToolContext
from datahub_core_mcp_tools.tools.entities import get_entities
from datahub_core_mcp_tools.view_preference import CustomView, NoView, ViewPreference

VIEW = "urn:li:dataHubView:scoped"
CONTRACT = "urn:li:dataset:(urn:li:dataPlatform:odcs,shipping.orders,PROD)"
TABLE = "urn:li:dataset:(urn:li:dataPlatform:databricks,prod.orders,PROD)"
OTHER_TABLE = "urn:li:dataset:(urn:li:dataPlatform:snowflake,prod.orders,PROD)"
COPY = "urn:li:dataset:(urn:li:dataPlatform:databricks,sandbox.orders,PROD)"
CHART = "urn:li:chart:(looker,orders)"
PARENT: JsonObject = {
    "urn": CONTRACT,
    "name": "orders",
    "platform": {"name": "odcs"},
}

# Raw GetEntity results, as GMS returns them.
ENTITIES: dict[str, JsonObject] = {
    CONTRACT: {"urn": CONTRACT, "name": "orders"},
    TABLE: {"urn": TABLE, "name": "orders", "logicalParent": PARENT},
    COPY: {"urn": COPY, "name": "orders"},
    CHART: {"urn": CHART, "name": "orders"},
}
# In URN order, as the search sorts them.
CHILDREN = {CONTRACT: [TABLE, OTHER_TABLE]}


class Backend:
    """Serves ENTITIES and CHILDREN. Its View keeps only ``inside``."""

    def __init__(
        self,
        inside: Iterable[str] = (),
        fail: bool = False,
        children: Optional[dict[str, list[str]]] = None,
        stale: Iterable[JsonObject] = (),
        page_cap: Optional[int] = None,
        reports_requested_count: bool = False,
    ) -> None:
        self.inside = set(inside)
        self.fail = fail
        self.children = CHILDREN if children is None else children
        # Hits the index still matches but whose aspect no longer links them.
        self.stale = list(stale)
        # A page size GMS enforces whatever the request asks for.
        self.page_cap = page_cap
        # GMS reports the page size that was requested, not what it served.
        self.reports_requested_count = reports_requested_count
        self.searches: list[JsonObject] = []
        self.starts: list[int] = []

    def exists(self, urn: str) -> bool:
        return urn in ENTITIES

    def entity(self, urn: str, **_: object) -> Optional[JsonObject]:
        return copy.deepcopy(ENTITIES.get(urn))

    def search_entities(self, variables: JsonObject) -> JsonObject:
        self.searches.append(variables)
        if self.fail:
            raise RuntimeError("search timed out")
        filters = cast(list[Any], variables["orFilters"])
        parents = filters[0]["and"][0]["values"]
        hits = [
            {"entity": {"urn": child, "name": "orders", "logicalParent": {"urn": p}}}
            for p in parents
            for child in self.children.get(p, [])
            if not variables.get("viewUrn") or child in self.inside
        ] + [{"entity": entity} for entity in self.stale]
        count = min(cast(int, variables["count"]), self.page_cap or len(hits))
        self.starts.append(cast(int, variables.get("start") or 0))
        start = cast(int, variables.get("start") or 0)
        page = hits[start : start + count]
        return {
            "total": len(hits),
            "count": cast(int, variables["count"])
            if self.reports_requested_count
            else len(page),
            "searchResults": cast(Any, page),
        }


def _context(backend: Backend, view: Optional[ViewPreference]) -> ToolContext:
    return ToolContext(
        [view or NoView(), ReadBackendBinding(cast(ReadBackend, backend))]
    )


def _read(urns: list[str], backend: Backend, view: Optional[ViewPreference] = None):
    with with_datahub_client(MagicMock(), tool_context=_context(backend, view)):
        result = get_entities(urns)
    assert isinstance(result, list)
    return result


def _urns(children: dict) -> list[str]:
    return [child["urn"] for child in children["entities"]]


def test_contract_lists_its_tables() -> None:
    [contract] = _read([CONTRACT], Backend())

    assert contract["physicalChildren"] == {
        "total": 2,
        "entities": [
            {"urn": TABLE, "name": "orders", "platform": "databricks"},
            {"urn": OTHER_TABLE, "name": "orders", "platform": "snowflake"},
        ],
    }


def test_table_names_its_contract_and_copy_has_no_links() -> None:
    table, copy_ = _read([TABLE, COPY], Backend())

    assert table["logicalParent"] == {
        "urn": CONTRACT,
        "name": "orders",
        "platform": "odcs",
    }
    assert "physicalChildren" not in table
    assert "logicalParent" not in copy_
    assert "physicalChildren" not in copy_


def test_one_search_in_the_view_for_all_datasets() -> None:
    backend = Backend(inside=[TABLE])
    contract, _, _ = _read([CONTRACT, TABLE, COPY], backend, CustomView(VIEW))

    [search] = backend.searches
    filters = cast(list[Any], search["orFilters"])
    assert filters[0]["and"][0]["values"] == [CONTRACT, TABLE, COPY]
    assert search["viewUrn"] == VIEW
    assert contract["physicalChildren"]["total"] == 1
    assert _urns(contract["physicalChildren"]) == [TABLE]


def test_hits_no_longer_linked_are_skipped() -> None:
    other = "urn:li:dataset:(urn:li:dataPlatform:logical,other,PROD)"
    stale: list[JsonObject] = [
        {"urn": COPY, "logicalParent": None},
        {"urn": COPY, "logicalParent": {"urn": other}},
    ]
    contract, copy_ = _read([CONTRACT, COPY], Backend(stale=stale))

    assert _urns(contract["physicalChildren"]) == [TABLE, OTHER_TABLE]
    assert "physicalChildren" not in copy_


def test_a_page_the_server_cut_short_is_searched_again_per_dataset() -> None:
    many = [
        f"urn:li:dataset:(urn:li:dataPlatform:hive,t{i:02d},PROD)" for i in range(12)
    ]
    # 13 hits fit the 20 asked for, but GMS serves 12 whatever the request says.
    backend = Backend(children={CONTRACT: many, TABLE: [COPY]}, page_cap=12)
    contract, table = _read([CONTRACT, TABLE], backend)

    assert contract["physicalChildren"]["total"] == 12
    assert table["physicalChildren"]["total"] == 1


def test_a_malformed_child_urn_is_skipped_not_fatal() -> None:
    backend = Backend(children={CONTRACT: ["urn:li:dataset:(oops", TABLE]})
    [contract] = _read([CONTRACT], backend)

    assert "error" not in contract
    assert _urns(contract["physicalChildren"]) == [TABLE]
    # The dropped hit is not counted as a child.
    assert contract["physicalChildren"]["total"] == 1


def test_a_dropped_hit_is_replaced_from_the_next_page() -> None:
    valid = [
        f"urn:li:dataset:(urn:li:dataPlatform:hive,t{i:02d},PROD)" for i in range(11)
    ]
    backend = Backend(children={CONTRACT: ["urn:li:dataset:(oops", *valid]})
    [contract] = _read([CONTRACT], backend)

    assert len(contract["physicalChildren"]["entities"]) == 10
    assert contract["physicalChildren"]["total"] == 11
    assert backend.starts == [0, 10]


def test_a_capped_single_model_search_keeps_paging_to_ten_children() -> None:
    many = [
        f"urn:li:dataset:(urn:li:dataPlatform:hive,t{i:02d},PROD)" for i in range(12)
    ]
    backend = Backend(children={CONTRACT: many}, page_cap=5)
    [contract] = _read([CONTRACT], backend)

    assert _urns(contract["physicalChildren"]) == many[:10]
    assert contract["physicalChildren"]["total"] == 12
    assert backend.starts == [0, 5]


def test_paging_steps_by_the_hits_served_not_the_page_size_reported() -> None:
    many = [
        f"urn:li:dataset:(urn:li:dataPlatform:hive,t{i:02d},PROD)" for i in range(12)
    ]
    backend = Backend(
        children={CONTRACT: many}, page_cap=5, reports_requested_count=True
    )
    [contract] = _read([CONTRACT], backend)

    assert _urns(contract["physicalChildren"]) == many[:10]
    assert backend.starts == [0, 5]


def test_a_first_page_of_only_dropped_hits_does_not_end_the_search() -> None:
    valid = [f"urn:li:dataset:(urn:li:dataPlatform:hive,t{i}0,PROD)" for i in range(2)]
    broken = [f"urn:li:dataset:(oops{i}" for i in range(10)]
    backend = Backend(children={CONTRACT: [*broken, *valid]})
    [contract] = _read([CONTRACT], backend)

    assert _urns(contract["physicalChildren"]) == valid
    assert contract["physicalChildren"]["total"] == 2


def test_a_view_that_cannot_be_resolved_fails_the_call() -> None:
    with (
        patch(
            "datahub_core_mcp_tools.logical_model.resolve_view_urn",
            side_effect=RuntimeError("view lookup failed"),
        ),
        with_datahub_client(MagicMock(), tool_context=_context(Backend(), None)),
        pytest.raises(ToolError),
    ):
        get_entities(CONTRACT)


def test_crowded_page_searches_each_urn_for_exact_totals() -> None:
    many = [f"urn:li:dataset:(urn:li:dataPlatform:hive,t{i},PROD)" for i in range(25)]
    backend = Backend(children={CONTRACT: many, TABLE: [COPY]})
    contract, table = _read([CONTRACT, TABLE], backend)

    assert contract["physicalChildren"]["total"] == 25
    assert len(contract["physicalChildren"]["entities"]) == 10
    assert table["physicalChildren"] == {
        "total": 1,
        "entities": [{"urn": COPY, "name": "orders", "platform": "databricks"}],
    }
    assert len(backend.searches) == 3


def test_a_failed_child_search_keeps_the_dataset_details_and_says_so() -> None:
    backend = Backend(fail=True)
    contract, copy_, chart = _read([CONTRACT, COPY, CHART], backend)

    for dataset in (contract, copy_):
        assert dataset["name"] == "orders"
        assert "physicalChildrenUnavailable" in dataset
        # The cause goes to the log, not to the caller.
        assert "search timed out" not in dataset["physicalChildrenUnavailable"]
        assert "physicalChildren" not in dataset
        assert "error" not in dataset
    assert "physicalChildrenUnavailable" not in chart

    single = get_entities_single(backend)
    assert single["name"] == "orders"


def get_entities_single(backend: Backend) -> dict:
    with with_datahub_client(MagicMock(), tool_context=_context(backend, None)):
        result = get_entities(CONTRACT)
    assert isinstance(result, dict)
    return result

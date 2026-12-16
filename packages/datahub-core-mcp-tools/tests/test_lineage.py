"""get_lineage: the existence guard, server-side paging, fields and search flags.

The guard keeps a nonexistent URN (an error) distinguishable from a real entity
with no lineage (an empty result). The paging tests cover the contract the tool
advertises: `offset` reaches the backend, `hasMore`/`nextOffset` describe the whole
result set rather than the page, and following `nextOffset` cannot skip rows.
"""

import copy
from typing import Any, Dict, List, Optional, cast
from unittest.mock import MagicMock, patch

import pytest
from fastmcp.exceptions import ToolError, ValidationError
from fastmcp.tools import Tool

from datahub_core_mcp_tools.graphql_helpers import with_datahub_client
from datahub_core_mcp_tools.openapi_client import RawVersionedBatch, VersionedAspectPair
from datahub_core_mcp_tools.read_backend import JsonObject, ReadBackendBinding
from datahub_core_mcp_tools.search_flags import SearchFlagsOverride
from datahub_core_mcp_tools.tool_context import ToolContext
from datahub_core_mcp_tools.tools.lineage import (
    _extract_lineage_via_from_paths,
    get_lineage,
)
from datahub_core_mcp_tools.view_preference import CustomView

DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.orders,PROD)"
SCHEMA_FIELD_URN = f"urn:li:schemaField:({DATASET_URN},customer_id)"
DEFAULT_FLAGS = {"skipHighlighting": True, "maxAggValues": 3}

# Facets are computed over the whole lineage graph, so the backend returns them
# fully populated even on a page with no rows.
FACETS = [
    {
        "field": "platform",
        "displayName": "Platform",
        "aggregations": [{"value": "snowflake", "count": 41}],
    }
]

# "The backend did not send this field at all", as opposed to sending zero.
OMITTED = object()


def lineage_page(returned: int, total: Any, *, facets: bool = True) -> Dict[str, Any]:
    """A searchAcrossLineage result with `returned` rows out of `total` matches."""
    page: Dict[str, Any] = {
        "searchResults": [
            {
                "entity": {
                    "urn": f"urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.t{i},PROD)",
                    "type": "DATASET",
                    "properties": {"name": f"t{i}", "description": "A table"},
                    "ownership": {
                        "owners": [{"owner": {"urn": "urn:li:corpuser:jdoe"}}]
                    },
                },
                "degree": 1,
            }
            for i in range(returned)
        ]
    }
    if total is not OMITTED:
        page["total"] = total
    if facets:
        page["facets"] = FACETS
    return page


class FakeBackend:
    """A ReadBackend serving one fixed lineage page; records what was asked."""

    def __init__(self, page: Optional[Dict[str, Any]] = None, exists: bool = True):
        self.page = page if page is not None else lineage_page(0, 0, facets=False)
        self._exists = exists
        self.exists_calls: List[str] = []
        self.sent: List[Dict[str, Any]] = []

    def exists(self, urn: str) -> bool:
        self.exists_calls.append(urn)
        return self._exists

    def search_lineage(self, variables: JsonObject) -> JsonObject:
        self.sent.append(dict(variables))
        return cast(JsonObject, copy.deepcopy(self.page))

    def dataset_usage(self, urn: str, time_range: str) -> JsonObject | None:
        return None

    def aspect_versions(self, pairs: list[VersionedAspectPair]) -> RawVersionedBatch:
        return RawVersionedBatch(aspects={}, errors={}, http_calls=0)

    def glossary_term_version(self, urn: str) -> JsonObject | None:
        return None

    def version_set_history(
        self, urn: str, start: int, count: int
    ) -> JsonObject | None:
        return None

    def glossary_terms(self, urns: list[str]) -> list[JsonObject | None]:
        return []

    def tags_named(self, name: str, count: int) -> list[JsonObject]:
        return []

    def structured_property_definitions(self, urns: list[str]) -> dict[str, JsonObject]:
        return {}

    def structured_property(self, urn: str) -> dict | None:
        return None

    def ingestion_source(self, urn: str) -> dict | None:
        return None

    def ingestion_sources(self, variables: dict) -> dict:
        return {}

    def ingestion_executions(self, urn: str, start: int, count: int) -> dict | None:
        return None

    def execution_request(self, urn: str, *, report: bool = True) -> dict | None:
        return None

    def ingestion_run_rows(self, run_id: str, start: int, count: int) -> list:
        return []

    def lifecycle_stages(self, entity_type: str) -> list | None:
        return None

    def description_sources(self, urn: str) -> dict | None:
        return None

    def ownership_types_named(self, name: str, count: int) -> list[JsonObject]:
        return []

    def domains_named(
        self, name: str, parent_domain: str | None, count: int
    ) -> list[JsonObject]:
        return []

    def list_queries(self, variables: JsonObject) -> JsonObject:
        return {}

    def lineage_paths(self, variables: JsonObject) -> JsonObject:
        return {}

    def entity(self, urn: str, *, include_contract: bool = False) -> None:
        return None

    def related_documents(self, urn: str, start: int, count: int) -> JsonObject:
        return {}

    def aspects(self, urn: str) -> dict[str, JsonObject] | None:
        return None

    def search_entities(self, variables: JsonObject) -> JsonObject:
        return {}

    def search_documents(self, variables: JsonObject, *, semantic: bool) -> JsonObject:
        return {}

    def document_contents(self, urns: list[str]) -> list[JsonObject | None]:
        return []


def _run(backend: FakeBackend, *items: object, **kwargs: Any) -> dict:
    context = ToolContext([ReadBackendBinding(backend), *items])
    with with_datahub_client(MagicMock(), tool_context=context):
        return get_lineage(**kwargs)


def test_nonexistent_urn_raises_before_any_lineage_query() -> None:
    backend = FakeBackend(exists=False)

    with pytest.raises(ToolError, match="not found"):
        _run(backend, urn=DATASET_URN)

    assert backend.sent == []


def test_existing_urn_with_no_lineage_returns_empty() -> None:
    result = _run(FakeBackend(), urn=DATASET_URN)

    assert result["upstreams"]["searchResults"] == []
    assert result["upstreams"]["hasMore"] is False


def test_bare_name_is_rejected_with_how_to_get_a_urn() -> None:
    with pytest.raises(ToolError, match="search"):
        _run(FakeBackend(), urn="orders")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"urn": DATASET_URN, "column": "customer_id"},
        {"urn": SCHEMA_FIELD_URN},
    ],
    ids=["column", "schema_field_urn"],
)
def test_column_lineage_checks_the_parent_dataset(kwargs: Dict[str, Any]) -> None:
    # A schemaField has no key aspect of its own: exists() would be false for it.
    backend = FakeBackend()

    _run(backend, **kwargs)

    assert backend.exists_calls == [DATASET_URN]
    assert backend.sent[0]["urn"] == SCHEMA_FIELD_URN


def test_column_on_a_non_dataset_is_a_tool_error() -> None:
    with pytest.raises(ToolError, match="dataset"):
        _run(
            FakeBackend(),
            urn="urn:li:dashboard:(looker,dashboards.1)",
            column="revenue",
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"urn": DATASET_URN, "column": "order_status"},
        {"urn": SCHEMA_FIELD_URN},
    ],
    ids=["column", "schema_field_urn"],
)
def test_column_with_dashboard_filter_is_rejected(kwargs: Dict[str, Any]) -> None:
    # Column lineage only resolves to datasets, so this filter always returns 0.
    backend = FakeBackend()

    with pytest.raises(ToolError, match="without an entity_type filter"):
        _run(
            backend,
            **kwargs,
            upstream=False,
            filter="entity_type IN (dashboard, chart)",
        )

    assert backend.sent == []


def test_column_with_dataset_filter_runs() -> None:
    result = _run(
        FakeBackend(),
        urn=DATASET_URN,
        column="order_status",
        upstream=False,
        filter="entity_type = dataset",
    )

    assert result["metadata"]["queryType"] == "column-level-lineage"


def test_invalid_filter_is_a_tool_error() -> None:
    with pytest.raises(ToolError, match="Invalid filter"):
        _run(FakeBackend(), urn=DATASET_URN, filter="platform = ")


async def _run_through_mcp(backend: FakeBackend, arguments: Dict[str, Any]) -> Any:
    # Aliases and the direction coercion are applied by pydantic, as FastMCP runs it.
    context = ToolContext([ReadBackendBinding(backend)])
    with with_datahub_client(MagicMock(), tool_context=context):
        return await Tool.from_function(get_lineage).run(
            {"urn": DATASET_URN, **arguments}
        )


async def test_direction_string_selects_downstream() -> None:
    backend = FakeBackend()

    result = await _run_through_mcp(backend, {"direction": "downstream", "depth": 2})

    assert backend.sent[0]["direction"] == "DOWNSTREAM"
    assert "downstreams" in result.structured_content


async def test_direction_both_is_a_tool_error() -> None:
    with pytest.raises(ToolError, match="twice"):
        await _run_through_mcp(FakeBackend(), {"direction": "both"})


@pytest.mark.parametrize(
    ("max_hops", "degrees"),
    [(1, ["1"]), (2, ["1", "2"]), (3, ["1", "2", "3+"]), (7, ["1", "2", "3+"])],
)
def test_max_hops_becomes_a_degree_filter(max_hops: int, degrees: List[str]) -> None:
    backend = FakeBackend()

    _run(backend, urn=DATASET_URN, max_hops=max_hops)

    (clause,) = backend.sent[0]["orFilters"]
    assert {"field": "degree", "values": degrees} in [
        {"field": rule["field"], "values": rule["values"]} for rule in clause["and"]
    ]


def test_offset_is_sent_as_backend_start() -> None:
    # Slicing a fetched page by offset only discards rows the backend already picked,
    # so any offset >= max_results came back empty while `start` was always 0.
    backend = FakeBackend(lineage_page(returned=5, total=56))

    _run(backend, urn=DATASET_URN, max_results=30, offset=30)

    assert backend.sent[0]["start"] == 30
    assert backend.sent[0]["count"] == 30


def test_lineage_is_searched_within_the_callers_view() -> None:
    backend = FakeBackend(lineage_page(returned=1, total=1))

    _run(backend, CustomView("urn:li:dataHubView:prod-only"), urn=DATASET_URN)

    assert backend.sent[0]["viewUrn"] == "urn:li:dataHubView:prod-only"


def test_has_more_is_measured_against_total_not_page() -> None:
    result = _run(
        FakeBackend(lineage_page(returned=30, total=56)),
        urn=DATASET_URN,
        max_results=30,
    )

    upstreams = result["upstreams"]
    assert upstreams["returned"] == 30
    assert upstreams["hasMore"] is True
    assert upstreams["nextOffset"] == 30


def test_last_page_reports_no_more() -> None:
    result = _run(
        FakeBackend(lineage_page(returned=26, total=56)),
        urn=DATASET_URN,
        max_results=30,
        offset=30,
    )

    upstreams = result["upstreams"]
    assert upstreams["hasMore"] is False
    assert "nextOffset" not in upstreams


def test_missing_total_is_derived_from_the_page() -> None:
    # Defaulting a missing total to 0 gave "returned 10 of 0" and hasMore=False.
    result = _run(
        FakeBackend(lineage_page(returned=10, total=OMITTED)),
        urn=DATASET_URN,
        max_results=30,
        offset=20,
    )

    upstreams = result["upstreams"]
    assert upstreams["returned"] == 10
    assert upstreams["total"] == 30
    assert upstreams["hasMore"] is False


def test_budget_truncation_without_total_still_pages() -> None:
    # Rows the budget dropped must stay reachable through nextOffset.
    with patch("datahub_core_mcp_tools.graphql_helpers.TOOL_RESPONSE_TOKEN_LIMIT", 120):
        result = _run(
            FakeBackend(lineage_page(returned=10, total=OMITTED)),
            urn=DATASET_URN,
            max_results=30,
        )

    upstreams = result["upstreams"]
    assert upstreams["truncatedDueToTokenBudget"] is True
    assert 0 < upstreams["returned"] < 10
    assert upstreams["hasMore"] is True
    assert upstreams["nextOffset"] == upstreams["returned"]


def test_facets_only_on_the_first_non_empty_page() -> None:
    first = _run(FakeBackend(lineage_page(returned=5, total=56)), urn=DATASET_URN)[
        "upstreams"
    ]
    continuation = _run(
        FakeBackend(lineage_page(returned=26, total=56)), urn=DATASET_URN, offset=30
    )["upstreams"]
    past_end = _run(
        FakeBackend(lineage_page(returned=0, total=56)), urn=DATASET_URN, offset=90
    )["upstreams"]

    assert first["facets"] == FACETS
    assert "facets" not in continuation
    assert continuation["returned"] == 26
    assert "facets" not in past_end
    assert past_end["searchResults"] == []
    assert past_end["hasMore"] is False


def test_fields_is_an_allowlist_per_node() -> None:
    page = lineage_page(returned=1, total=1)

    default = _run(FakeBackend(page), urn=DATASET_URN)["upstreams"]["searchResults"]
    owners = _run(FakeBackend(page), urn=DATASET_URN, fields=["ownership"])[
        "upstreams"
    ]["searchResults"]

    assert "ownership" not in default[0]["entity"]
    assert "ownership" in default[0]["entity"]["omittedFields"]
    assert "ownership" in owners[0]["entity"]
    assert default[0]["degree"] == 1


def test_downstream_metric_and_semantic_model_are_named() -> None:
    # Their names live under `info`; the projection lifts them to the top.
    backend = FakeBackend(
        {
            "total": 2,
            "searchResults": [
                {
                    "entity": {
                        "urn": "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,net_revenue)",
                        "type": "METRIC",
                        "info": {
                            "name": "Net Revenue",
                            "description": "Recognized revenue net of returns",
                        },
                    },
                    "degree": 1,
                },
                {
                    "entity": {
                        "urn": "urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,revenue)",
                        "type": "SEMANTIC_MODEL",
                        "info": {
                            "name": "Revenue",
                            "description": "Orders joined to customers",
                        },
                    },
                    "degree": 1,
                },
            ],
        }
    )

    result = _run(backend, urn=DATASET_URN, upstream=False)

    entities = [item["entity"] for item in result["downstreams"]["searchResults"]]
    assert [entity["name"] for entity in entities] == ["Net Revenue", "Revenue"]
    assert all(
        any(entry.startswith("description (") for entry in entity["omittedFields"])
        for entity in entities
    )


@pytest.mark.parametrize(
    ("urn", "column"),
    [(DATASET_URN, "customer_id"), (SCHEMA_FIELD_URN, None)],
    ids=["column", "schema_field_urn"],
)
def test_column_lineage_returns_lineage_columns_not_via(
    urn: str, column: Optional[str]
) -> None:
    target = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.customers,PROD)"
    backend = FakeBackend(
        {
            "total": 1,
            "searchResults": [
                {
                    "entity": {"urn": target, "type": "DATASET"},
                    "paths": [
                        {
                            "path": [
                                {"type": "SCHEMA_FIELD", "fieldPath": "customer_id"},
                                {"type": "SCHEMA_FIELD", "fieldPath": "id"},
                            ]
                        }
                    ],
                    "degree": 1,
                }
            ],
        }
    )

    result = _run(backend, urn=urn, column=column, upstream=False)

    (node,) = result["downstreams"]["searchResults"]
    assert node["lineageColumns"] == ["id"]
    assert "paths" not in node
    assert "via" not in node
    if column is not None:
        assert result["metadata"]["groupedBy"] == "dataset"


def _ds(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:s3,bucket/{name},PROD)"


def _path(*names: str) -> Dict[str, Any]:
    return {"path": [{"urn": _ds(n), "type": "DATASET"} for n in names]}


def test_dataset_lineage_keeps_the_edge_each_node_hangs_off() -> None:
    # Two landings at the same degree, whose names match neither pipeline step. Only
    # the edge says which one feeds which.
    target = _ds("target")
    steps = [
        ("step_a", _path("target", "step_a")),
        ("step_b", _path("target", "step_b")),
        ("landing_1", _path("target", "step_a", "landing_1")),
        ("landing_2", _path("target", "step_b", "landing_2")),
    ]
    backend = FakeBackend(
        {
            "total": 4,
            "searchResults": [
                {
                    "entity": {"urn": _ds(name), "type": "DATASET"},
                    "degree": len(path["path"]) - 1,
                    "paths": [path],
                }
                for name, path in steps
            ],
        }
    )

    result = _run(backend, urn=target, max_hops=3)

    nodes = result["upstreams"]["searchResults"]
    assert {n["entity"]["urn"]: n["via"] for n in nodes} == {
        _ds("step_a"): [target],
        _ds("step_b"): [target],
        _ds("landing_1"): [_ds("step_a")],
        _ds("landing_2"): [_ds("step_b")],
    }
    assert all("paths" not in n for n in nodes)


def test_via_skips_query_nodes_and_lists_each_neighbour_once() -> None:
    query = {"urn": "urn:li:query:abc", "type": "QUERY"}
    (node,) = _extract_lineage_via_from_paths(
        [
            {
                "entity": {"urn": _ds("leaf")},
                "degree": 2,
                "paths": [
                    {
                        "path": [
                            *_path("root", "mid")["path"],
                            query,
                            *_path("leaf")["path"],
                        ]
                    },
                    _path("root", "mid", "leaf"),
                    _path("root", "other", "leaf"),
                ],
            }
        ]
    )

    assert node["via"] == [_ds("mid"), _ds("other")]


def test_a_node_without_paths_gets_no_via() -> None:
    (node,) = _extract_lineage_via_from_paths(
        [{"entity": {"urn": _ds("leaf")}, "degree": 1, "paths": []}]
    )

    assert "via" not in node and "paths" not in node


def test_search_flags_default_and_override() -> None:
    plain, overridden = FakeBackend(), FakeBackend()

    _run(plain, urn=DATASET_URN)
    _run(
        overridden,
        SearchFlagsOverride({"skipCache": True, "maxAggValues": 10}),
        urn=DATASET_URN,
    )

    assert plain.sent[0]["searchFlags"] == DEFAULT_FLAGS
    assert overridden.sent[0]["searchFlags"] == {
        "skipHighlighting": True,
        "maxAggValues": 10,
        "skipCache": True,
    }


def test_graphql_backend_sends_get_entity_lineage() -> None:
    client = MagicMock()
    client._graph.exists.return_value = True

    with patch(
        "datahub_core_mcp_tools.graphql_helpers.execute_graphql",
        return_value={"searchAcrossLineage": lineage_page(returned=2, total=2)},
    ) as execute:
        with with_datahub_client(client):
            result = get_lineage(urn=DATASET_URN, upstream=False)

    assert execute.call_args.kwargs["operation_name"] == "GetEntityLineage"
    assert "query GetEntityLineage" in execute.call_args.kwargs["query"]
    sent = execute.call_args.kwargs["variables"]["input"]
    assert sent["direction"] == "DOWNSTREAM"
    assert sent["searchFlags"] == DEFAULT_FLAGS
    assert result["downstreams"]["returned"] == 2


@pytest.mark.parametrize("invalid", [{"offset": -1}, {"max_results": 0}])
async def test_out_of_range_paging_is_rejected(invalid: dict) -> None:
    with pytest.raises(ValidationError):
        await Tool.from_function(get_lineage).run(
            {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:hive,db.events,PROD)",
                **invalid,
            }
        )

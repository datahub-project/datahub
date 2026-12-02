"""get_dataset_assertions: a dataset's assertions with their latest runs."""

import os
from typing import Any, Iterator, cast
from unittest.mock import MagicMock, patch

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from datahub_core_mcp_tools.gms_server_info import GmsServerInfo
from datahub_core_mcp_tools.graphql_helpers import with_datahub_client
from datahub_core_mcp_tools.mcp_server import register_tools
from datahub_core_mcp_tools.read_backend import (
    JsonObject,
    ReadBackend,
    ReadBackendBinding,
)
from datahub_core_mcp_tools.tool_context import ToolContext
from datahub_core_mcp_tools.tool_groups import groups_for_tags
from datahub_core_mcp_tools.tools.assertions import (
    _build_assertion_summary,
    _build_search_filters,
    _extract_definition,
    _extract_run_history,
    _extract_tags,
    _get_column_path,
    get_dataset_assertions,
)
from datahub_core_mcp_tools.version_filter import is_tool_available
from datahub_core_mcp_tools.version_requirements import get_version_requirement

DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.users,PROD)"


def _make_assertion(
    urn: str = "urn:li:assertion:test-1",
    assertion_type: str = "FRESHNESS",
    description: str = "Check freshness",
    result_type: str = "SUCCESS",
    platform_name: str = "snowflake",
    **info_overrides: Any,
) -> dict:
    info = {
        "type": assertion_type,
        "description": description,
        "note": None,
        "externalUrl": None,
        "entityUrn": DATASET_URN,
        "source": {"type": "NATIVE"},
        "datasetAssertion": None,
        "freshnessAssertion": {
            "entityUrn": DATASET_URN,
            "type": "DATASET_CHANGE",
            "schedule": None,
            "filter": None,
        }
        if assertion_type == "FRESHNESS"
        else None,
        "volumeAssertion": None,
        "sqlAssertion": None,
        "fieldAssertion": None,
        "schemaAssertion": None,
        "customAssertion": None,
        **info_overrides,
    }
    return {
        "urn": urn,
        "platform": {
            "urn": "urn:li:dataPlatform:snowflake",
            "name": platform_name,
            "properties": None,
        },
        "info": info,
        "runEvents": {
            "total": 1,
            "failed": 0,
            "succeeded": 1,
            "runEvents": [
                {
                    "timestampMillis": 1700000000000,
                    "status": "COMPLETE",
                    "result": {
                        "type": result_type,
                        "rowCount": None,
                        "missingCount": None,
                        "unexpectedCount": None,
                        "actualAggValue": None,
                        "externalUrl": None,
                        "nativeResults": None,
                        "error": None,
                    },
                }
            ],
        },
        "tags": {
            "tags": [
                {"tag": {"urn": "urn:li:tag:prod", "properties": {"name": "prod"}}}
            ]
        },
    }


def _make_field_assertion(field_path: str = "user_id") -> dict:
    return _make_assertion(
        urn="urn:li:assertion:field-1",
        assertion_type="FIELD",
        description="Check field values",
        freshnessAssertion=None,
        fieldAssertion={
            "type": "FIELD_METRIC",
            "entityUrn": DATASET_URN,
            "filter": None,
            "fieldValuesAssertion": None,
            "fieldMetricAssertion": {
                "field": {
                    "path": field_path,
                    "type": "NUMBER",
                    "nativeType": "INT",
                },
                "metric": "NULL_COUNT",
                "operator": "LESS_THAN",
                "parameters": {
                    "value": {"value": "10", "type": "NUMBER"},
                    "minValue": None,
                    "maxValue": None,
                },
            },
        },
    )


def _make_search_response(assertions: list[dict], total: int | None = None) -> dict:
    return {
        "searchAcrossEntities": {
            "start": 0,
            "count": len(assertions),
            "total": total if total is not None else len(assertions),
            "searchResults": [{"entity": a} for a in assertions],
        }
    }


# --- Helpers ---


class TestBuildSearchFilters:
    def test_dataset_only(self) -> None:
        filters = _build_search_filters(DATASET_URN)
        assert filters == [
            {
                "and": [
                    {"field": "entity", "values": [DATASET_URN], "condition": "EQUAL"}
                ]
            }
        ]

    @pytest.mark.parametrize(
        ("kwargs", "field", "value"),
        [
            ({"column": "user_id"}, "fieldPath", "user_id"),
            ({"assertion_type": "FRESHNESS"}, "assertionType", "FRESHNESS"),
            ({"status": "FAILING"}, "assertionStatus", "FAILING"),
        ],
    )
    def test_one_filter(self, kwargs: dict, field: str, value: str) -> None:
        and_clause = _build_search_filters(DATASET_URN, **kwargs)[0]["and"]
        assert len(and_clause) == 2
        assert and_clause[1]["field"] == field
        assert and_clause[1]["values"] == [value]

    def test_all_filters(self) -> None:
        filters = _build_search_filters(
            DATASET_URN,
            column="email",
            assertion_type="FIELD",
            status="PASSING",
        )
        fields = {f["field"] for f in filters[0]["and"]}
        assert fields == {"entity", "fieldPath", "assertionType", "assertionStatus"}


class TestGetColumnPath:
    def test_field_metric_assertion(self) -> None:
        assert _get_column_path(_make_field_assertion("email")) == "email"

    def test_field_values_assertion(self) -> None:
        assertion = _make_assertion(
            assertion_type="FIELD",
            freshnessAssertion=None,
            fieldAssertion={
                "type": "FIELD_VALUES",
                "entityUrn": DATASET_URN,
                "filter": None,
                "fieldMetricAssertion": None,
                "fieldValuesAssertion": {
                    "field": {
                        "path": "status",
                        "type": "STRING",
                        "nativeType": "VARCHAR",
                    },
                    "operator": "IN",
                    "parameters": None,
                    "failThreshold": {"type": "COUNT", "value": 0},
                    "excludeNulls": True,
                    "transform": None,
                },
            },
        )
        assert _get_column_path(assertion) == "status"

    def test_dataset_assertion_single_field(self) -> None:
        assertion = _make_assertion(
            assertion_type="DATASET",
            freshnessAssertion=None,
            datasetAssertion={
                "datasetUrn": DATASET_URN,
                "scope": "DATASET_COLUMN",
                "fields": [{"urn": "urn:li:schemaField:1", "path": "age"}],
                "aggregation": "MAX",
                "operator": "LESS_THAN",
                "parameters": None,
                "nativeType": None,
                "logic": None,
            },
        )
        assert _get_column_path(assertion) == "age"

    def test_custom_assertion_with_field(self) -> None:
        assertion = _make_assertion(
            assertion_type="CUSTOM",
            freshnessAssertion=None,
            customAssertion={
                "type": "custom_check",
                "entityUrn": DATASET_URN,
                "field": {"urn": "urn:li:schemaField:1", "path": "name"},
                "logic": "SELECT 1",
            },
        )
        assert _get_column_path(assertion) == "name"

    def test_custom_assertion_with_fields(self) -> None:
        assertion = _make_assertion(
            assertion_type="CUSTOM",
            freshnessAssertion=None,
            customAssertion={
                "type": "custom_check",
                "entityUrn": DATASET_URN,
                "field": None,
                "fields": [{"urn": "urn:li:schemaField:1", "path": "name"}],
                "logic": "SELECT 1",
            },
        )
        assert _get_column_path(assertion) == "name"

    def test_freshness_assertion_no_column(self) -> None:
        assert _get_column_path(_make_assertion(assertion_type="FRESHNESS")) is None

    def test_no_info(self) -> None:
        assert _get_column_path({}) is None


class TestBuildAssertionSummary:
    def test_basic_summary(self) -> None:
        summary = _build_assertion_summary(_make_assertion())

        assert summary["urn"] == "urn:li:assertion:test-1"
        assert summary["type"] == "FRESHNESS"
        assert summary["description"] == "Check freshness"
        assert summary["latestResultType"] == "SUCCESS"
        assert summary["runSummary"]["succeeded"] == 1
        assert summary["tags"] == ["prod"]

    def test_no_run_events(self) -> None:
        assertion = _make_assertion()
        assertion["runEvents"] = {
            "total": 0,
            "failed": 0,
            "succeeded": 0,
            "runEvents": [],
        }
        summary = _build_assertion_summary(assertion)

        assert summary["latestResultType"] is None
        assert summary["runHistory"] == []

    def test_errored_runs_are_counted_apart_from_failed(self) -> None:
        assertion = _make_assertion(result_type="ERROR")
        assertion["runEvents"].update(
            {"total": 2, "failed": 1, "succeeded": 0, "errored": 1}
        )
        summary = _build_assertion_summary(assertion)

        assert summary["runSummary"] == {
            "total": 2,
            "succeeded": 0,
            "failed": 1,
            "errored": 1,
        }

    def test_external_custom_assertion_keeps_structured_definition(self) -> None:
        # The shape dbt ingests for a not_null test: the check lives on the
        # structured fields, not on logic.
        custom = {
            "type": "dbt",
            "entityUrn": DATASET_URN,
            "field": {"urn": "urn:li:schemaField:1", "path": "user_id"},
            "fields": [{"urn": "urn:li:schemaField:1", "path": "user_id"}],
            "scope": "DATASET_COLUMN",
            "aggregation": "IDENTITY",
            "operator": "NOT_NULL",
            "parameters": None,
            "nativeType": "not_null",
            "nativeParameters": [{"key": "column_name", "value": "user_id"}],
            "logic": None,
        }
        assertion = _make_assertion(
            assertion_type="CUSTOM",
            freshnessAssertion=None,
            customAssertion=dict(custom),
            customProperties=[{"key": "severity", "value": "error"}],
        )
        summary = _build_assertion_summary(assertion)

        assert summary["definition"] == custom
        assert summary["customProperties"] == {"severity": "error"}
        assert summary["column"] == "user_id"

    def test_custom_properties_and_native_parameters_are_capped(self) -> None:
        entries = [{"key": f"k{i}", "value": "x" * 500} for i in range(15)]
        custom = {"type": "dbt", "entityUrn": DATASET_URN, "nativeParameters": entries}
        assertion = _make_assertion(
            assertion_type="CUSTOM",
            freshnessAssertion=None,
            customAssertion=custom,
            customProperties=entries,
        )
        summary = _build_assertion_summary(assertion)

        assert len(summary["customProperties"]) == 10
        assert summary["customPropertiesTotal"] == 15
        assert all(len(v) < 300 for v in summary["customProperties"].values())
        assert len(summary["definition"]["nativeParameters"]) == 10
        assert summary["definition"]["nativeParametersTotal"] == 15


class TestExtractDefinition:
    def test_freshness(self) -> None:
        info = {
            "freshnessAssertion": {"type": "DATASET_CHANGE"},
            "datasetAssertion": None,
        }
        assert _extract_definition(info) == {"type": "DATASET_CHANGE"}

    def test_empty_dict_not_skipped(self) -> None:
        assert _extract_definition({"datasetAssertion": {}}) == {}

    def test_no_definition(self) -> None:
        assert _extract_definition({}) is None


def _history(events: list[dict]) -> list[dict]:
    """The run history of an assertion with ``events``, capped as the tool does."""
    assertion = _make_assertion()
    assertion["runEvents"]["runEvents"] = events
    return _build_assertion_summary(assertion)["runHistory"]


class TestExtractRunHistory:
    def test_with_events(self) -> None:
        events = [
            {"timestampMillis": 1000, "result": {"type": "SUCCESS", "error": None}},
            {
                "timestampMillis": 900,
                "result": {
                    "type": "FAILURE",
                    "error": {
                        "displayMessage": "Bad data",
                        "type": "CUSTOM_SQL_ERROR",
                    },
                },
            },
        ]
        history = _extract_run_history(events)
        assert len(history) == 2
        assert history[0] == {"timestampMillis": 1000, "resultType": "SUCCESS"}
        assert history[1]["error"] == "Bad data"

    def test_core_error_keeps_its_properties(self) -> None:
        # DataHub Core has no displayMessage: the details are in properties.
        events = [
            {
                "timestampMillis": 1000,
                "result": {
                    "type": "ERROR",
                    "error": {
                        "type": "SOURCE_QUERY_FAILED",
                        "properties": [{"key": "message", "value": "timeout"}],
                    },
                },
            }
        ]
        entry = _history(events)[0]
        assert entry["error"] == "SOURCE_QUERY_FAILED"
        assert entry["errorProperties"] == {"message": "timeout"}

    def test_keeps_observed_values(self) -> None:
        events = [
            {
                "timestampMillis": 1000,
                "result": {
                    "type": "FAILURE",
                    "actualAggValue": 42.0,
                    "rowCount": 1000,
                    "missingCount": None,
                    "unexpectedCount": 7,
                    "externalUrl": "https://example.com/run/1",
                    "nativeResults": [
                        {"key": "compiled_sql", "value": "SELECT 1"},
                        {"key": "failures", "value": "7"},
                    ],
                    "error": None,
                },
            }
        ]
        assert _history(events)[0] == {
            "timestampMillis": 1000,
            "resultType": "FAILURE",
            "actualAggValue": 42.0,
            "rowCount": 1000,
            "unexpectedCount": 7,
            "externalUrl": "https://example.com/run/1",
            "nativeResults": {"compiled_sql": "SELECT 1", "failures": "7"},
        }

    def test_native_results_are_capped(self) -> None:
        native = [{"key": f"k{i}", "value": "x" * 500} for i in range(15)]
        events = [
            {
                "timestampMillis": 1000,
                "result": {"type": "SUCCESS", "nativeResults": native},
            }
        ]
        entry = _history(events)[0]
        assert len(entry["nativeResults"]) == 10
        assert entry["nativeResultsTotal"] == 15
        assert all(len(v) < 300 for v in entry["nativeResults"].values())

    def test_native_results_skip_nulls_and_repeated_keys_before_capping(
        self,
    ) -> None:
        native = [{"key": "empty", "value": None}] * 5
        native += [{"key": "dup", "value": "1"}, {"key": "dup", "value": "2"}]
        native += [{"key": f"k{i}", "value": str(i)} for i in range(9)]
        events = [
            {
                "timestampMillis": 1000,
                "result": {"type": "FAILURE", "nativeResults": native},
            }
        ]
        entry = _history(events)[0]
        assert entry["nativeResults"]["dup"] == "1"
        assert len(entry["nativeResults"]) == 10
        assert "empty" not in entry["nativeResults"]
        assert "nativeResultsTotal" not in entry

    def test_zero_values_and_severity_are_kept(self) -> None:
        events = [
            {
                "timestampMillis": 1000,
                "result": {
                    "type": "FAILURE",
                    "rowCount": 0,
                    "actualAggValue": 0.0,
                    "severity": "HIGH",
                    "metric": {"value": 0.0},
                },
            }
        ]
        entry = _extract_run_history(events)[0]
        assert entry["rowCount"] == 0
        assert entry["actualAggValue"] == 0.0
        assert entry["severity"] == "HIGH"
        assert entry["metric"] == {"value": 0.0}

    def test_empty(self) -> None:
        assert _extract_run_history([]) == []


class TestExtractTags:
    def test_with_tags(self) -> None:
        assertion = {
            "tags": {
                "tags": [
                    {
                        "tag": {
                            "urn": "urn:li:tag:a",
                            "properties": {"name": "alpha"},
                        }
                    }
                ]
            }
        }
        assert _extract_tags(assertion) == ["alpha"]

    def test_no_tags(self) -> None:
        assert _extract_tags({}) == []


# --- The tool, through the default GraphQLReadBackend ---


@pytest.fixture
def graph() -> Iterator[MagicMock]:
    client = MagicMock()
    client._graph.exists.return_value = True
    with with_datahub_client(client):
        yield client._graph


def _variables(graph: MagicMock) -> dict:
    return graph.execute_graphql.call_args.kwargs["variables"]


def test_get_dataset_assertions_basic(graph: MagicMock) -> None:
    graph.execute_graphql.return_value = _make_search_response(
        [_make_assertion(), _make_field_assertion()]
    )

    result = get_dataset_assertions(urn=DATASET_URN)

    assert result["success"] is True
    assert result["data"]["total"] == 2
    assert [a["type"] for a in result["data"]["assertions"]] == ["FRESHNESS", "FIELD"]
    call = graph.execute_graphql.call_args.kwargs
    assert call["operation_name"] == "SearchDatasetAssertions"
    assert "searchAcrossEntities" in call["query"]
    assert _variables(graph)["orFilters"][0]["and"][0] == {
        "field": "entity",
        "values": [DATASET_URN],
        "condition": "EQUAL",
    }


def test_get_dataset_assertions_column_filter(graph: MagicMock) -> None:
    graph.execute_graphql.return_value = _make_search_response(
        [_make_field_assertion("user_id")]
    )

    result = get_dataset_assertions(urn=DATASET_URN, column="user_id")

    assert len(result["data"]["assertions"]) == 1
    fields = {f["field"] for f in _variables(graph)["orFilters"][0]["and"]}
    assert "fieldPath" in fields


def test_get_dataset_assertions_type_and_status_filters(graph: MagicMock) -> None:
    graph.execute_graphql.return_value = _make_search_response([_make_assertion()])

    get_dataset_assertions(
        urn=DATASET_URN, assertion_type="FRESHNESS", status="PASSING"
    )

    fields = {f["field"] for f in _variables(graph)["orFilters"][0]["and"]}
    assert fields == {"entity", "assertionType", "assertionStatus"}


@pytest.mark.parametrize(
    "response",
    [_make_search_response([]), {"searchAcrossEntities": None}],
    ids=["no-results", "no-search-result"],
)
def test_get_dataset_assertions_none_found(graph: MagicMock, response: dict) -> None:
    graph.execute_graphql.return_value = response

    result = get_dataset_assertions(urn=DATASET_URN)

    assert result["success"] is True
    assert result["data"]["total"] == 0
    assert result["data"]["assertions"] == []


def test_get_dataset_assertions_graphql_error_is_a_tool_error(
    graph: MagicMock,
) -> None:
    graph.execute_graphql.side_effect = Exception("Connection failed")

    with pytest.raises(ToolError, match="Connection failed"):
        get_dataset_assertions(urn=DATASET_URN)


@pytest.mark.parametrize(
    ("kwargs", "variable", "expected"),
    [
        ({}, "runEventsLimit", 1),
        ({"run_events_count": 5}, "runEventsLimit", 5),
        ({"run_events_count": 100}, "runEventsLimit", 10),
        ({"count": 100}, "count", 20),
        ({"count": -1}, "count", 1),
        ({"start": -5}, "start", 0),
        ({"start": 2, "count": 1}, "start", 2),
    ],
)
def test_get_dataset_assertions_paging_arguments_are_clamped(
    graph: MagicMock, kwargs: dict, variable: str, expected: int
) -> None:
    graph.execute_graphql.return_value = _make_search_response([], total=5)

    get_dataset_assertions(urn=DATASET_URN, **kwargs)

    assert _variables(graph)[variable] == expected


def test_get_dataset_assertions_failing_assertion(graph: MagicMock) -> None:
    assertion = _make_assertion(result_type="FAILURE")
    assertion["runEvents"]["failed"] = 1
    assertion["runEvents"]["succeeded"] = 0
    graph.execute_graphql.return_value = _make_search_response([assertion])

    a = get_dataset_assertions(urn=DATASET_URN)["data"]["assertions"][0]

    assert a["latestResultType"] == "FAILURE"
    assert a["runSummary"]["failed"] == 1


def test_get_dataset_assertions_with_error_in_history(graph: MagicMock) -> None:
    assertion = _make_assertion(result_type="ERROR")
    assertion["runEvents"]["runEvents"][0]["result"]["error"] = {
        "type": "SOURCE_CONNECTION_ERROR",
        "displayMessage": "Cannot connect to Snowflake",
    }
    graph.execute_graphql.return_value = _make_search_response([assertion])

    a = get_dataset_assertions(urn=DATASET_URN)["data"]["assertions"][0]

    assert a["runHistory"][0]["error"] == "Cannot connect to Snowflake"


def test_get_dataset_assertions_token_budget_truncation(graph: MagicMock) -> None:
    assertions = [_make_assertion(urn=f"urn:li:assertion:test-{i}") for i in range(10)]
    graph.execute_graphql.return_value = _make_search_response(assertions, total=10)

    def fake_budget(results, fetch_entity, max_results):  # type: ignore[no-untyped-def]
        for i, r in enumerate(results):
            if i >= 3:
                break
            yield r

    with patch(
        "datahub_core_mcp_tools.graphql_helpers.select_results_within_budget",
        side_effect=fake_budget,
    ):
        result = get_dataset_assertions(urn=DATASET_URN)

    assert result["data"]["total"] == 10
    assert len(result["data"]["assertions"]) == 3
    assert result["data"]["truncatedDueToTokenBudget"] is True


def test_get_dataset_assertions_no_truncation_flag_within_budget(
    graph: MagicMock,
) -> None:
    graph.execute_graphql.return_value = _make_search_response([_make_assertion()])

    result = get_dataset_assertions(urn=DATASET_URN)

    assert "truncatedDueToTokenBudget" not in result["data"]


@pytest.mark.parametrize(
    ("urn", "exists", "message"),
    [
        (DATASET_URN, False, "not found"),
        ("users", True, "search"),
        (
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD),col_a)",
            True,
            "dataset URN",
        ),
        ("urn:li:dashboard:(looker,dashboards.1)", True, "dataset URN"),
    ],
    ids=["missing", "a-name", "a-column", "a-dashboard"],
)
def test_bad_urns_are_tool_errors_before_any_search(
    graph: MagicMock, urn: str, exists: bool, message: str
) -> None:
    graph.exists.return_value = exists

    with pytest.raises(ToolError, match=message):
        get_dataset_assertions(urn=urn)

    graph.execute_graphql.assert_not_called()


# --- A host-bound ReadBackend ---


class _Assertions:
    """A ReadBackend serving one page of assertions; records what it was asked."""

    def __init__(self, page: JsonObject | None) -> None:
        self.page = page
        self.asked: list[JsonObject] = []

    def exists(self, urn: str) -> bool:
        return True

    def dataset_assertions(self, variables: JsonObject) -> JsonObject | None:
        self.asked.append(variables)
        return self.page


def test_reads_through_a_bound_read_backend() -> None:
    page = cast(
        JsonObject,
        _make_search_response([_make_field_assertion("email")], total=4)[
            "searchAcrossEntities"
        ],
    )
    backend = _Assertions(page)
    client = MagicMock()
    context = ToolContext([ReadBackendBinding(cast(ReadBackend, backend))])

    with with_datahub_client(client, tool_context=context):
        result = get_dataset_assertions(urn=DATASET_URN, status="FAILING")

    assert result["data"]["total"] == 4
    assert result["data"]["assertions"][0]["column"] == "email"
    assert backend.asked == [
        {
            "query": "*",
            "orFilters": _build_search_filters(DATASET_URN, status="FAILING"),
            "start": 0,
            "count": 5,
            "runEventsLimit": 1,
        }
    ]
    client._graph.execute_graphql.assert_not_called()


# --- Registration ---


async def _tools(mcp: FastMCP) -> dict:
    async with Client(mcp) as client:
        return {tool.name: tool for tool in await client.list_tools()}


@pytest.mark.parametrize("enabled", [True, False])
async def test_registered_only_when_enabled(enabled: bool) -> None:
    mcp = FastMCP("t")
    with patch.dict(os.environ, {"DATA_QUALITY_TOOLS_ENABLED": str(enabled).lower()}):
        register_tools(mcp, is_oss=True)

    tools = await _tools(mcp)
    assert ("get_dataset_assertions" in tools) is enabled
    if enabled:
        tool = tools["get_dataset_assertions"]
        assert tool.annotations.read_only_hint is True
        assert groups_for_tags(set(tool.meta["fastmcp"]["tags"])) == ["read_metadata"]
        assert tool.input_schema["properties"]["status"]["anyOf"][0]["enum"] == [
            "PASSING",
            "FAILING",
            "ERROR",
            "INIT",
        ]


def test_off_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATA_QUALITY_TOOLS_ENABLED", raising=False)
    assert "get_dataset_assertions" not in register_tools(FastMCP("t"), is_oss=True)


@pytest.mark.parametrize(
    ("version", "server_env", "available"),
    [
        ("v0.3.16", "cloud", True),
        ("v2.4.0-cloud", "cloud", True),
        ("v0.3.15", "cloud", False),
        ("v1.8.0", "core", False),
        (None, "core", False),
    ],
)
def test_served_only_by_datahub_cloud(
    version: str | None, server_env: str, available: bool
) -> None:
    info = GmsServerInfo(version=version, server_env=server_env)
    requirement = get_version_requirement(get_dataset_assertions)
    assert is_tool_available(requirement, info) is available


def test_the_status_filter_needs_cloud_0_3_17() -> None:
    client = MagicMock()
    client._graph.exists.return_value = True
    context = ToolContext([GmsServerInfo(version="v0.3.16.2", server_env="cloud")])

    with with_datahub_client(client, context):
        with pytest.raises(ToolError, match="0.3.17"):
            get_dataset_assertions(urn=DATASET_URN, status="FAILING")

    client._graph.execute_graphql.assert_not_called()

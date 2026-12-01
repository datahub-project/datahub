"""Data quality: get_dataset_assertions."""

from typing import Annotated, Any, Literal, Optional, cast

from fastmcp.exceptions import ToolError
from pydantic import Field

from .. import arg_validation, entity_cleaning, graphql_helpers
from ..gms_server_info import GmsServerInfo
from ..read_backend import JsonObject, get_read_backend, require_existing
from ..version_requirements import min_version, read_only

DEFAULT_PAGE_SIZE = 5
MAX_PAGE_SIZE = 20
MIN_RUN_EVENTS = 1
MAX_RUN_EVENTS = 10

# Observed values and severity kept per run when the server returns them. They are
# what a caller needs to compare a failing run against the ones before it.
_RUN_RESULT_VALUE_KEYS = (
    "actualAggValue",
    "rowCount",
    "missingCount",
    "unexpectedCount",
    "externalUrl",
    "severity",
    "metric",
)

# Literal is required for FastMCP/pydantic JSON Schema generation so the LLM
# sees valid enum values.  Values sourced from AssertionTypeClass and
# AssertionStatusClass in datahub.metadata.schema_classes.
AssertionType = Literal[
    "DATASET", "FRESHNESS", "VOLUME", "SQL", "FIELD", "DATA_SCHEMA", "CUSTOM"
]
AssertionStatus = Literal["PASSING", "FAILING", "ERROR", "INIT"]


def _build_search_filters(
    urn: str,
    column: Optional[str] = None,
    assertion_type: Optional[AssertionType] = None,
    status: Optional[AssertionStatus] = None,
) -> list[dict[str, Any]]:
    """Build orFilters for the searchAcrossEntities query."""
    filters: list[dict[str, Any]] = [
        {"field": "entity", "values": [urn], "condition": "EQUAL"},
    ]
    if column:
        filters.append({"field": "fieldPath", "values": [column], "condition": "EQUAL"})
    if assertion_type:
        filters.append(
            {
                "field": "assertionType",
                "values": [assertion_type],
                "condition": "EQUAL",
            }
        )
    if status:
        filters.append(
            {"field": "assertionStatus", "values": [status], "condition": "EQUAL"}
        )
    return [{"and": filters}]


# DataHub Cloud indexed assertionStatus from 0.3.17; before it, the filter fails.
_STATUS_FILTER_MIN_CLOUD = (0, 3, 17, 0)


def _status_filter_unsupported() -> bool:
    info = graphql_helpers.get_mcp_context().tool_context.get(GmsServerInfo)
    version = info.parsed_version if info is not None else None
    return (
        info is not None
        and info.is_cloud
        and version is not None
        and version < _STATUS_FILTER_MIN_CLOUD
    )


def _get_column_path(assertion: dict[str, Any]) -> str | None:
    """Extract the column/field path from an assertion, if applicable.

    Returns None for multi-field DATASET assertions since a single column
    path would be ambiguous.
    """
    info = assertion.get("info") or {}
    assertion_type = info.get("type")

    if assertion_type == "FIELD":
        field_assertion = info.get("fieldAssertion") or {}
        for key in ("fieldMetricAssertion", "fieldValuesAssertion"):
            sub = field_assertion.get(key) or {}
            field = sub.get("field") or {}
            if field.get("path"):
                return field["path"]

    if assertion_type == "DATASET":
        dataset_assertion = info.get("datasetAssertion") or {}
        fields = dataset_assertion.get("fields") or []
        if len(fields) == 1:
            return fields[0].get("path")

    if assertion_type == "CUSTOM":
        custom = info.get("customAssertion") or {}
        field = custom.get("field") or {}
        if field.get("path"):
            return field["path"]
        # `field` is deprecated in favour of `fields`; one field is one column.
        fields = custom.get("fields") or []
        if len(fields) == 1:
            return fields[0].get("path")

    return None


def _build_assertion_summary(assertion: dict[str, Any]) -> dict[str, Any]:
    """Extract a concise summary from a raw assertion.

    Its source-defined key/value lists (customProperties, nativeParameters, run
    nativeResults and error properties) are capped first: they have no size
    limit of their own.
    """
    entity_cleaning.cap_assertion_key_values(assertion)
    info = assertion.get("info") or {}
    run_events = assertion.get("runEvents") or {}

    events = run_events.get("runEvents") or []
    latest_result = events[0].get("result") if events else None

    summary: dict[str, Any] = {
        "urn": assertion.get("urn"),
        "type": info.get("type"),
        "description": info.get("description"),
        "note": info.get("note"),
        "externalUrl": info.get("externalUrl"),
        "platform": _extract_platform(assertion),
        "sourceType": _extract_source_type(info),
        "column": _get_column_path(assertion),
        "definition": _extract_definition(info),
        "customProperties": _key_value_dict(info.get("customProperties")) or None,
        "latestResultType": latest_result.get("type") if latest_result else None,
        # GMS computes these counts over the runs it returned, so they cover the
        # run_events_count window only, not the assertion's whole history.
        "runSummary": {
            "total": run_events.get("total", 0),
            "succeeded": run_events.get("succeeded", 0),
            "failed": run_events.get("failed", 0),
            "errored": run_events.get("errored", 0),
        },
        "runHistory": _extract_run_history(events),
        "tags": _extract_tags(assertion),
    }
    if "customPropertiesTotal" in info:
        summary["customPropertiesTotal"] = info["customPropertiesTotal"]
    return summary


def _extract_platform(assertion: dict[str, Any]) -> str | None:
    platform = assertion.get("platform") or {}
    props = platform.get("properties") or {}
    return props.get("displayName") or platform.get("name")


def _extract_source_type(info: dict[str, Any]) -> str | None:
    source = info.get("source") or {}
    return source.get("type")


def _extract_definition(info: dict[str, Any]) -> dict[str, Any] | None:
    """Return the type-specific assertion definition, whichever is populated."""
    for key in (
        "datasetAssertion",
        "freshnessAssertion",
        "volumeAssertion",
        "sqlAssertion",
        "fieldAssertion",
        "schemaAssertion",
        "customAssertion",
    ):
        value = info.get(key)
        if value is not None:
            return value
    return None


def _key_value_dict(entries: object) -> dict[str, str]:
    """An already capped ``[{key, value}]`` list as a dict."""
    if not isinstance(entries, list):
        return {}
    return {
        e["key"]: e["value"]
        for e in entries
        if isinstance(e, dict) and e.get("key") and e.get("value") is not None
    }


def _extract_run_history(
    events: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return a slim run-event history list with each run's observed values."""
    history: list[dict[str, Any]] = []
    for event in events:
        result = event.get("result") or {}
        entry: dict[str, Any] = {
            "timestampMillis": event.get("timestampMillis"),
            "resultType": result.get("type"),
        }
        for key in _RUN_RESULT_VALUE_KEYS:
            value = result.get(key)
            if value is not None:
                entry[key] = value
        native = _key_value_dict(result.get("nativeResults"))
        if native:
            entry["nativeResults"] = native
            if "nativeResultsTotal" in result:
                entry["nativeResultsTotal"] = result["nativeResultsTotal"]
        error = result.get("error")
        if error:
            entry["error"] = error.get("displayMessage") or error.get("type")
            # DataHub Core has no displayMessage: an errored run's details are
            # in its properties.
            properties = _key_value_dict(error.get("properties"))
            if properties:
                entry["errorProperties"] = properties
        history.append(entry)
    return history


def _extract_tags(assertion: dict[str, Any]) -> list[str]:
    tags_wrapper = assertion.get("tags") or {}
    tag_list = tags_wrapper.get("tags") or []
    result: list[str] = []
    for t in tag_list:
        tag = t.get("tag") or {}
        props = tag.get("properties") or {}
        name = props.get("name") or tag.get("urn")
        if name:
            result.append(name)
    return result


@read_only
@min_version(cloud="0.3.16")
def get_dataset_assertions(
    urn: Annotated[str, Field(validation_alias=arg_validation.URN_ALIASES)],
    start: int = 0,
    count: int = DEFAULT_PAGE_SIZE,
    column: Optional[str] = None,
    assertion_type: Optional[AssertionType] = None,
    status: Optional[AssertionStatus] = None,
    run_events_count: int = 1,
) -> dict[str, Any]:
    """Get data quality assertions for a dataset, with their latest run results.

    Fetches assertions associated with a dataset including their type, definition,
    and recent run results (pass/fail). Use this to understand the data quality
    checks configured for a dataset and whether they are currently passing or failing.

    All filters are pushed down to the server for efficient pagination.

    Args:
        urn: The URN of the dataset (e.g. urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD))
        start: Pagination offset (default 0)
        count: Number of assertions to return per page (default 5, max 20)
        column: Optional column/field path to filter assertions by (e.g. "user_id").
            It matches column (FIELD) assertions, the ones search indexes by column.
            Dataset and custom assertions on a column are not matched: list them
            with assertion_type="DATASET" or "CUSTOM" and read their `column`.
        assertion_type: Optional type filter (DATASET, FRESHNESS, VOLUME, SQL, FIELD, DATA_SCHEMA, CUSTOM)
        status: Optional status filter (PASSING, FAILING, ERROR, INIT)
        run_events_count: Number of recent run events per assertion (default 1, min 1, max 10).
            Set to 1 for just the latest result, or higher to see recent pass/fail history.

    RESPONSE FIELDS (per assertion):
    - urn: Unique assertion identifier
    - type: Assertion category (FRESHNESS, VOLUME, FIELD, SQL, DATASET, DATA_SCHEMA, CUSTOM)
    - description: Human-readable summary of what the assertion checks
    - note: Optional user-provided context or instructions about this assertion
    - platform: Source platform that manages this assertion (e.g. "Acryl", "Great Expectations")
    - sourceType: How the assertion was created (NATIVE, EXTERNAL, INFERRED)
    - column: The column/field this assertion targets, if applicable (null for table-level assertions)
    - definition: Type-specific configuration (thresholds, operators, schedules, SQL statements, etc.)
    - customProperties: Source-specific key/values not in definition (e.g. dbt
      freshness thresholds), as a dict. It, nativeParameters and nativeResults are
      capped in keys and value length; one with keys cut has `<name>Total` beside it
    - latestResultType: Most recent evaluation outcome (SUCCESS, FAILURE, ERROR, INIT)
    - runSummary: total/succeeded/failed/errored counts over the returned runs only
      (at most run_events_count), not all-time
    - runHistory: Recent evaluation results, newest first, with timestamps and, when
      reported, observed values (actualAggValue, rowCount, missingCount,
      unexpectedCount, externalUrl, nativeResults, severity, metric.value) and, for
      an errored run, its error and errorProperties
    - tags: Tag names applied to this assertion

    Example:
        # Get all assertions for a dataset
        get_dataset_assertions(urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)")

        # Get assertions for a specific column
        get_dataset_assertions(urn="urn:li:dataset:...", column="user_id")

        # Get only failing freshness assertions
        get_dataset_assertions(urn="urn:li:dataset:...", assertion_type="FRESHNESS", status="FAILING")

        # Get assertions with recent run history
        get_dataset_assertions(urn="urn:li:dataset:...", run_events_count=5)
    """
    urn = arg_validation.require_urn(urn, tool="get_dataset_assertions")
    if not urn.startswith("urn:li:dataset:"):
        # Assertions are indexed on their dataset, so any other URN, a column's
        # included, matches none and would read as "no data quality checks".
        raise ToolError(
            "get_dataset_assertions: `urn` must be a dataset URN "
            "(urn:li:dataset:...). For a column, pass its dataset's URN and name "
            "the column in `column`."
        )
    if status and _status_filter_unsupported():
        raise ToolError(
            "get_dataset_assertions: filtering by `status` needs DataHub Cloud "
            "0.3.17 or later. Leave it out and read each assertion's latest result."
        )
    start = max(0, start)
    count = max(1, min(count, MAX_PAGE_SIZE))
    run_limit = max(MIN_RUN_EVENTS, min(run_events_count, MAX_RUN_EVENTS))

    backend = get_read_backend()
    # Search finds no assertions for a URN that does not exist, which would read
    # as "this dataset has no data quality checks".
    require_existing(backend, urn)
    variables = {
        "query": "*",
        "orFilters": _build_search_filters(urn, column, assertion_type, status),
        "start": start,
        "count": count,
        "runEventsLimit": run_limit,
    }
    search_result = backend.dataset_assertions(cast(JsonObject, variables))
    if not search_result:
        return _empty_response(start)

    search_results = search_result.get("searchResults")
    assertions = [
        cast(dict[str, Any], sr["entity"])
        for sr in (search_results if isinstance(search_results, list) else [])
        if isinstance(sr, dict) and isinstance(sr.get("entity"), dict)
    ]
    summaries = [_build_assertion_summary(a) for a in assertions if a.get("urn")]
    summaries = [graphql_helpers.clean_gql_response(s) for s in summaries]
    entity_cleaning.truncate_descriptions(summaries)

    selected = list(
        graphql_helpers.select_results_within_budget(
            results=iter(summaries),
            fetch_entity=lambda s: s,
            max_results=len(summaries),
        )
    )

    total = search_result.get("total", 0)
    response: dict[str, Any] = {
        "success": True,
        "data": {
            "start": search_result.get("start", start),
            "count": len(selected),
            "total": total,
            "assertions": selected,
        },
        "message": f"Found {total} assertions for dataset",
    }
    if len(selected) < len(summaries):
        response["data"]["truncatedDueToTokenBudget"] = True
    return response


def _empty_response(start: int = 0) -> dict[str, Any]:
    return {
        "success": True,
        "data": {
            "start": start,
            "count": 0,
            "total": 0,
            "assertions": [],
        },
        "message": "No assertions found for this dataset",
    }

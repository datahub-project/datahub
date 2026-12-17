"""Lineage: get_lineage and get_lineage_paths_between."""

import copy
import inspect
import string
from dataclasses import dataclass
from typing import Annotated, Any, Dict, List, Literal, Optional, cast

from datahub.metadata.urns import DatasetUrn
from datahub.sdk.search_client import compile_filters
from datahub.sdk.search_filters import Filter, FilterDsl
from datahub.utilities.urns.error import InvalidUrnError
from fastmcp.exceptions import ToolError
from loguru import logger
from pydantic import BeforeValidator, Field

from .. import arg_validation, entity_cleaning, graphql_helpers
from ..read_backend import (
    JsonObject,
    ReadBackend,
    get_read_backend,
    require_existing,
)
from ..result_policy import (
    apply_decision,
    attach_header,
    current_decisions,
    label_entity_results,
    trust_labeled,
)
from ..search_filter_parser import FILTER_DOCS
from ..search_flags import request_search_flags
from ..version_requirements import read_only
from ..view_preference import resolve_view_urn
from .entities import EntityField, project_entity

DEFAULT_LINEAGE_SEARCH_FLAGS: JsonObject = {
    "skipHighlighting": True,
    "maxAggValues": 3,
}

# Bounds of the upstream search behind get_lineage_paths_between. When the result
# cap cuts the search short, a "no path" answer says so instead of claiming the
# entities are unconnected. searchAcrossLineage bounds a walk only at 1 or 2 hops or,
# with degree "3+", at GMS's own configured maximum, so the search asks for every
# degree and the hop limit is GMS's.
PATH_SEARCH_ALL_DEGREES = 3
PATH_SEARCH_MAX_RESULTS = 100

# Kept on a column-lineage node when its paths are folded into lineageColumns.
_LINEAGE_RESULT_KEYS = ("explored", "truncatedChildren", "ignoredAsHop")


@dataclass(frozen=True)
class LineageQuery:
    """One searchAcrossLineage request, before the direction is chosen."""

    urn: str
    max_hops: int
    max_results: int
    extra_filters: Optional[Filter] = None
    query: Optional[str] = None
    # Page start, sent straight to searchAcrossLineage. Paging has to happen
    # server-side: slicing a fetched page by offset only discards rows already
    # fetched, so any offset >= max_results would return nothing.
    offset: int = 0
    # The caller's View, so the nodes returned are those search would show. None
    # when an explicitly named entity is being looked for (paths between two URNs).
    view_urn: Optional[str] = None


def degree_filter(max_hops: int) -> Filter:
    """The `degree` filter for up to ``max_hops`` hops; 3 or more means unlimited."""
    if max_hops < 1:
        raise ToolError(f"max_hops must be at least 1, got {max_hops}")
    degrees = (
        [str(i) for i in range(1, max_hops + 1)] if max_hops < 3 else ["1", "2", "3+"]
    )
    return FilterDsl.custom_filter(field="degree", condition="EQUAL", values=degrees)


def lineage_variables(request: LineageQuery, *, upstream: bool) -> JsonObject:
    """The ``SearchAcrossLineageInput`` for one direction of ``request``.

    The request's SearchFlagsOverride, if any, is merged over the default flags.
    """
    filter = degree_filter(request.max_hops)
    if request.extra_filters is not None:
        filter = FilterDsl.and_(filter, request.extra_filters)
    types, compiled_filters = compile_filters(filter)
    return {
        "urn": request.urn,
        "query": request.query or "*",
        "start": request.offset,
        "count": request.max_results,
        "types": list(types) if types else None,
        "orFilters": compiled_filters,  # type: ignore[dict-item]
        "searchFlags": request_search_flags(DEFAULT_LINEAGE_SEARCH_FLAGS),
        "direction": "UPSTREAM" if upstream else "DOWNSTREAM",
        "viewUrn": request.view_urn,
    }


def _extract_lineage_columns_from_paths(search_results: List[dict]) -> List[dict]:
    """Fold column-lineage paths into each dataset's `lineageColumns`.

    Column lineage (a schemaField input) returns datasets, each with `paths`: the
    column chains from the input column to that dataset, e.g.
    ``source.user_id -> staging.uid -> target.customer_id``. The last node of each
    chain is the column in this dataset; those columns, deduplicated in order,
    become `lineageColumns` and the paths are dropped (get_lineage_paths_between
    returns them in full). Results without paths are returned unchanged.
    """
    if not any(result.get("paths") for result in search_results):
        return search_results

    processed: List[dict] = []
    for result in search_results:
        paths = result.get("paths") or []
        if not paths:
            processed.append(result)
            continue
        columns: List[str] = []
        for path_obj in paths:
            path = (path_obj or {}).get("path") or []
            last = path[-1] if path else None
            if isinstance(last, dict) and last.get("type") == "SCHEMA_FIELD":
                field_path = last.get("fieldPath")
                if field_path and field_path not in columns:
                    columns.append(field_path)
        new_result = {"entity": result["entity"], "degree": result.get("degree", 0)}
        if columns:
            new_result["lineageColumns"] = columns
        for key in _LINEAGE_RESULT_KEYS:
            if key in result:
                new_result[key] = result[key]
        processed.append(new_result)
    return processed


def _extract_lineage_via_from_paths(search_results: List[dict]) -> List[dict]:
    """Replace each dataset-level result's `paths` with `via`.

    Each GMS path runs from the queried entity to the result node, so the entry just
    before the node is its neighbour one hop closer to the queried entity. Without
    it the agent gets a flat node list and can only guess, from names, which node
    feeds which. Full paths would cost up to `degree` URNs per path per node; one
    neighbour per path is enough to rebuild every chain.
    """
    processed: List[dict] = []
    for result in search_results:
        paths = result.pop("paths", None) or []
        via: List[str] = []
        for path_obj in paths:
            # Query entities on a path are transformations, not lineage nodes.
            hops = [
                node
                for node in (path_obj or {}).get("path") or []
                if node and node.get("type") != "QUERY" and node.get("urn")
            ]
            if len(hops) >= 2 and hops[-2]["urn"] not in via:
                via.append(hops[-2]["urn"])
        if via:
            result["via"] = via
        processed.append(result)
    return processed


def _filter_restricts_to_non_datasets(parsed_filter: Optional[Filter]) -> bool:
    """True if the filter pins entity_type to a set that excludes datasets.

    Column lineage only resolves to datasets, so such a filter always returns 0.
    """
    if parsed_filter is None:
        return False
    try:
        types, _ = compile_filters(parsed_filter)
    except Exception:
        return False
    if not types:
        return False
    return not any(t.lower() == "dataset" for t in types)


def _page_direction(
    direction_results: dict,
    *,
    offset: int,
    max_results: int,
    fields: Optional[List[str]],
    is_column_lineage: bool,
) -> None:
    """Clean, budget and label one direction's page in place, with paging metadata.

    GMS returns paths for dataset lineage too, so whether they hold column chains
    or dataset edges is decided by the request, not by whether paths are present.
    """
    search_results = direction_results.get("searchResults") or []

    # `total` counts the whole result set, not the page: hasMore is measured against
    # it. Without it, nobody knows whether more pages exist; treat the page as all
    # of it rather than report 0, which would claim "returned N of 0".
    total_available = direction_results.get("total")
    if total_available is None:
        logger.warning(
            "get_lineage: backend omitted `total`; deriving it from the page, so "
            "hasMore only reflects the token budget"
        )
        total_available = offset + len(search_results)
        direction_results["total"] = total_available

    # Facets cover the whole graph, so every page would repeat the same ~1.4K-token
    # block. Page 1 carries it; continuation and empty pages don't.
    if offset > 0 or not search_results:
        direction_results.pop("facets", None)

    if not search_results:
        direction_results.update(
            searchResults=[], offset=offset, returned=0, hasMore=False
        )
        return

    if is_column_lineage:
        search_results = _extract_lineage_columns_from_paths(search_results)
    else:
        search_results = _extract_lineage_via_from_paths(search_results)

    # Projected before the budget measures each node, so leaving out unrequested
    # fields lets more nodes fit. The whole node is measured, so `via` and
    # `lineageColumns` count too.
    def cleaned_node(item: dict) -> dict:
        item["entity"] = project_entity(
            entity_cleaning.clean_get_entities_response(item.get("entity") or {}),
            fields,
        )
        return item

    selected = list(
        graphql_helpers.select_results_within_budget(
            results=iter(search_results),
            fetch_entity=cleaned_node,
            max_results=max_results,
        )
    )
    label_entity_results(selected)

    direction_results["searchResults"] = selected
    direction_results["offset"] = offset
    direction_results["returned"] = len(selected)
    direction_results["hasMore"] = offset + len(selected) < total_available
    # The next page starts after what was returned, not after max_results: the
    # token budget can cut a page short, and stepping by max_results skips the gap.
    if direction_results["hasMore"]:
        direction_results["nextOffset"] = offset + len(selected)
    if len(selected) < len(search_results):
        direction_results["truncatedDueToTokenBudget"] = True


_COLUMN_LINEAGE_METADATA = {
    "queryType": "column-level-lineage",
    "groupedBy": "dataset",
    "fields": {
        "lineageColumns": {
            "description": "Columns in each dataset that have a lineage relationship with the source column",
            "semantics": {
                "downstream": "Columns derived from the source column",
                "upstream": "Columns that the source column depends on",
            },
        }
    },
}


# TODO: sort_by / sort_order like search: SearchAcrossLineageInput takes sortInput.
@read_only
@trust_labeled
def get_lineage(
    urn: Annotated[str, Field(validation_alias=arg_validation.URN_ALIASES)],
    column: Optional[str] = None,
    query: Optional[str] = None,
    filter: Annotated[
        Optional[str], Field(validation_alias=arg_validation.FILTER_ALIASES)
    ] = None,
    upstream: Annotated[
        bool,
        BeforeValidator(arg_validation.coerce_lineage_direction),
        Field(validation_alias=arg_validation.UPSTREAM_ALIASES),
    ] = True,
    max_hops: Annotated[
        int, Field(validation_alias=arg_validation.MAX_HOPS_ALIASES)
    ] = 1,
    max_results: Annotated[
        int, Field(validation_alias=arg_validation.SIZE_ALIASES, ge=1)
    ] = 30,
    offset: Annotated[
        int, Field(validation_alias=arg_validation.OFFSET_ALIASES, ge=0)
    ] = 0,
    fields: Annotated[
        Optional[List[EntityField]],
        BeforeValidator(arg_validation.coerce_str_list),
        Field(validation_alias=arg_validation.FIELDS_ALIASES),
    ] = None,
) -> dict:
    """Get upstream or downstream lineage for any entity, including datasets, schemaFields, dashboards, charts, etc.

    Use this first for questions like "what is upstream or downstream of X". It is the
    fast path. Use get_lineage_paths_between only when you need the exact transformation
    chain between two specific assets or columns you already know, or how they are
    connected. If the user asks whether or how two specific assets are connected,
    follow up with get_lineage_paths_between to show the path.

    Set upstream to True for upstream lineage, False for downstream lineage.
    Set `column: null` to get lineage for entire dataset or for entity type other than dataset.
    When column is set, results are always datasets (only datasets have schema fields).
    Setting max_hops to 3 is equivalent to unlimited hops.

    EDGES (`via`):
    For dataset lineage (no `column`, `urn` not a schemaField), each node lists
    `via`: the node(s) one hop closer to `urn`.
    Upstream, that is what the node feeds; downstream, what it reads from. Follow
    `via` back to `urn` to get the full chain behind any node, e.g. which source
    feeds which pipeline. Use the edges, not names, to say how nodes connect.

    $FILTER_DOCS

    PAGINATION:
    Pass the response's `nextOffset` back as `offset` to get the next page, and stop
    when `hasMore` is false. Do not step by max_results — the token budget can return
    fewer entities than requested, and stepping by max_results would skip the
    difference.

    QUERY PARAMETER - Search within lineage results:
    Use search's /q syntax.
    - /q my_schema -> find tables in specific schema
    - /q customer+transactions -> find entities with both terms
    - /q looker OR tableau -> find dashboards on either platform

    Examples:
    - Find a specific table in a large downstream set: query="my_db.my_schema.events"
    - Find Looker assets in lineage: filter="platform = looker"
    - Get all results: query="*" or omit parameter

    FIELDS - Control response size:
    Each node returns identity and description only. `fields` is an allowlist — name
    what the question needs, e.g. fields=["ownership"] for "who owns the downstream
    tables". Anything withheld is listed per node in `omittedFields`. Fewer fields per
    node also means more nodes fit within the token budget.
    """
    # Some models send the string "null" for JSON null, so a column literally named
    # "null" cannot be asked for.
    if column in ("null", ""):
        column = None

    urn = arg_validation.require_urn(urn, tool="get_lineage")
    backend = get_read_backend()
    require_existing(backend, urn)

    try:
        parsed_filter = graphql_helpers.parse_filter_input(filter)
    except ValueError as e:
        raise ToolError(f"Invalid filter {filter!r}: {e}") from e

    # Column lineage (column= or a schemaField urn) only resolves to datasets, so
    # filtered to charts/dashboards it always returns 0. Reject it with the two-hop
    # recipe rather than return a misleading empty result.
    is_column_lineage = column is not None or urn.startswith("urn:li:schemaField:")
    if is_column_lineage and _filter_restricts_to_non_datasets(parsed_filter):
        raise ToolError(
            "Column lineage only resolves to datasets, so filtered to charts/dashboards "
            "it always returns 0. Call get_lineage for the column without an "
            "entity_type filter to get the downstream datasets, then follow those to the "
            "charts/dashboards."
        )

    request = LineageQuery(
        urn=arg_validation.schema_field_urn(urn, column, tool="get_lineage"),
        max_hops=max_hops,
        max_results=max_results,
        extra_filters=parsed_filter,
        query=query,
        offset=offset,
        view_urn=resolve_view_urn(graphql_helpers.get_datahub_client()._graph),
    )
    direction = "upstreams" if upstream else "downstreams"
    direction_results = graphql_helpers.clean_gql_response(
        backend.search_lineage(lineage_variables(request, upstream=upstream))
    )
    lineage: dict = {direction: direction_results}
    entity_cleaning.truncate_descriptions(lineage)
    _page_direction(
        direction_results,
        offset=offset,
        max_results=max_results,
        fields=fields,
        is_column_lineage=is_column_lineage,
    )
    logger.info(
        f"get_lineage {direction}: returned {direction_results['returned']}/"
        f"{direction_results['total']} (offset={offset}, "
        f"hasMore={direction_results['hasMore']})"
    )

    if column is not None:
        lineage["metadata"] = copy.deepcopy(_COLUMN_LINEAGE_METADATA)

    returned_urns = [
        item["entity"]["urn"]
        for item in direction_results["searchResults"]
        if (item.get("entity") or {}).get("urn")
    ]
    attach_header(
        lineage, current_decisions(returned_urns), returned_urns, reader_only=True
    )
    return lineage


assert get_lineage.__doc__ is not None
# Dedent before substituting: FILTER_DOCS is flush-left, so interpolating it into an
# indented placeholder would leave its first line indented and the rest at column 0.
get_lineage.__doc__ = string.Template(inspect.cleandoc(get_lineage.__doc__)).substitute(
    FILTER_DOCS=FILTER_DOCS
)


def _path_ends_at(path_obj: Optional[dict], urn: str) -> bool:
    path = (path_obj or {}).get("path") or []
    return bool(path) and (path[-1] or {}).get("urn") == urn


def _find_result_with_target_urn(
    search_results: List[dict], target_urn: str, is_column_level: bool
) -> Optional[dict]:
    """The search result that reaches ``target_urn``.

    Column level: a result with a path ending at the target column. Dataset level:
    the result whose entity is the target.
    """
    for result in search_results:
        if is_column_level:
            if any(_path_ends_at(p, target_urn) for p in result.get("paths") or []):
                return result
        elif (result.get("entity") or {}).get("urn") == target_urn:
            return result
    return None


def _path_trace_response(
    *,
    source_urn: str,
    target_urn: str,
    source_column: Optional[str],
    target_column: Optional[str],
    semantic_direction: str,
    paths: List[dict],
    metadata_extra: Dict[str, Any],
) -> Dict[str, Any]:
    return {
        "metadata": {
            "queryType": "lineage-path-trace",
            "direction": semantic_direction,
            "pathType": "column-level" if source_column else "dataset-level",
            **metadata_extra,
        },
        "source": {
            "urn": source_urn,
            **({"column": source_column} if source_column else {}),
        },
        "target": {
            "urn": target_urn,
            **({"column": target_column} if target_column else {}),
        },
        "pathCount": len(paths),
        "paths": paths,
    }


def _no_path_reason(upstreams: dict, queried: str, sought: str) -> Dict[str, Any]:
    """Why the upstream search of ``queried`` did not reach ``sought``, and whether
    that search was complete enough to prove there is no path."""
    searched = len(upstreams.get("searchResults") or [])
    total = upstreams.get("total", searched)
    # isPartial: GMS stopped the traversal early (timeout or relation limit), so
    # `total` counts only what it reached and a miss proves nothing.
    partial = bool(upstreams.get("isPartial"))
    if partial:
        reason = (
            f"The search of the {queried}'s upstream lineage stopped early "
            "(timeout or traversal limit), so a path may still exist."
        )
    elif total > searched:
        reason = (
            f"The search returned {searched} of {total} entities upstream of "
            f"the {queried} and the {sought} is not among them, so a path may "
            "still exist."
        )
    elif searched == 0:
        reason = f"The {queried} has no upstream lineage."
    else:
        reason = f"The {sought} is not upstream of the {queried}."
    return {"reason": reason, "searchComplete": not partial and total <= searched}


def _label_path_nodes(response: Dict[str, Any], cleaned_paths: List[dict]) -> None:
    """Apply reader decisions to the path nodes already returned.

    Label-only policies keep the paths-only contract: no further metadata read.
    """
    nodes = [
        node
        for path in cleaned_paths
        if path
        for node in (path.get("path") or [])
        if node and node.get("urn")
    ]
    urns = [node["urn"] for node in nodes]
    decisions = current_decisions(urns)
    header = decisions.header(urns) if decisions is not None else None
    if (
        decisions is None
        or not header
        or ("reader" not in header and "reader_policy_state" not in header)
    ):
        return
    for path in cleaned_paths:
        if path and path.get("path"):
            path["path"] = [
                apply_decision(node, node["urn"], decisions)
                if node and node.get("urn")
                else node
                for node in path["path"]
            ]
    attach_header(response, decisions, urns, reader_only=True)


def _find_upstream_lineage_path(
    backend: ReadBackend,
    query_urn: str,
    search_for_urn: str,
    source_urn: str,
    target_urn: str,
    source_column: Optional[str],
    target_column: Optional[str],
    semantic_direction: Literal["upstream", "downstream"],
) -> dict:
    """Look for ``search_for_urn`` in the upstream lineage of ``query_urn``.

    Lineage is symmetric (B downstream of A is A upstream of B), so a downstream
    question is answered by searching the target's upstreams and reversing the
    path. Upstream is the bounded side: tens of sources rather than thousands of
    consumers.
    """
    upstreams = graphql_helpers.clean_gql_response(
        backend.lineage_paths(
            lineage_variables(
                LineageQuery(
                    urn=query_urn,
                    max_hops=PATH_SEARCH_ALL_DEGREES,
                    max_results=PATH_SEARCH_MAX_RESULTS,
                ),
                upstream=True,
            )
        )
    )
    search_results = upstreams.get("searchResults") or []

    # Finding no path is an answer, not a failed call: reported as a normal result
    # so clients and tool-call metrics don't count it as an error.
    queried, sought = (
        ("target", "source")
        if semantic_direction == "downstream"
        else ("source", "target")
    )
    response_args: Dict[str, Any] = {
        "source_urn": source_urn,
        "target_urn": target_urn,
        "source_column": source_column,
        "target_column": target_column,
        "semantic_direction": semantic_direction,
    }

    target_result = _find_result_with_target_urn(
        search_results, search_for_urn, is_column_level=target_column is not None
    )
    if not target_result:
        return _path_trace_response(
            **response_args,
            paths=[],
            metadata_extra={"noPath": _no_path_reason(upstreams, queried, sought)},
        )

    paths = target_result.get("paths") or []
    if target_column is not None:
        # GMS groups column results by dataset, so the result also carries paths to
        # its other columns: keep only those that end at the requested one.
        paths = [p for p in paths if _path_ends_at(p, search_for_urn)]
    if not paths:
        degree = target_result.get("degree")
        return _path_trace_response(
            **response_args,
            paths=[],
            metadata_extra={
                "pathsUnavailable": (
                    f"The {sought} is upstream of the {queried}"
                    + (f" (degree {degree})" if degree else "")
                    + ", but DataHub returned no path details for it."
                )
            },
        )

    has_queries = any(
        (node or {}).get("type") == "QUERY"
        for path_obj in paths
        if path_obj
        for node in (path_obj.get("path") or [])
    )
    paths_metadata: Dict[str, str] = {
        "description": "Array of lineage paths showing transformation chains from source to target",
        "structure": "Each path contains alternating entities (SCHEMA_FIELD or DATASET) and optional transformation QUERY entities",
    }
    if has_queries:
        paths_metadata["queryEntities"] = (
            "QUERY entities are returned as URNs only. "
            "Use get_entities(query_urn) to fetch SQL statement and other query details."
        )

    response = _path_trace_response(
        **response_args,
        paths=paths,
        metadata_extra={"fields": {"paths": paths_metadata}},
    )
    _label_path_nodes(response, paths)
    return response


def _find_lineage_path(
    backend: ReadBackend,
    query_urn: str,
    target_full_urn: str,
    source_urn: str,
    target_urn: str,
    source_column: Optional[str],
    target_column: Optional[str],
    direction: Literal["upstream", "downstream"],
) -> dict:
    """The path in one semantic direction, always found by an upstream search.

    Downstream (source flows to target): search the target's upstreams for the
    source, then reverse each path to read source to target. Upstream (source
    depends on target): search the source's upstreams; the path already reads
    target to source.
    """
    common: Dict[str, Any] = {
        "source_urn": source_urn,
        "target_urn": target_urn,
        "source_column": source_column,
        "target_column": target_column,
        "semantic_direction": direction,
    }
    if direction == "upstream":
        return _find_upstream_lineage_path(
            backend, query_urn=query_urn, search_for_urn=target_full_urn, **common
        )
    result = _find_upstream_lineage_path(
        backend, query_urn=target_full_urn, search_for_urn=query_urn, **common
    )
    for path_obj in result.get("paths", []):
        if path_obj and "path" in path_obj:
            path_obj["path"] = list(reversed(path_obj["path"]))
    return result


# One page of a quoted name search. It also returns names that only start with the
# given one, so a page that doesn't hold every hit can't show a name is unique.
_NAME_RESOLUTION_COUNT = 50


def _resolve_dataset_ref(
    backend: ReadBackend, value: str, *, param: str
) -> tuple[str, Optional[str]]:
    """The URN `value` refers to, and the name it was resolved from (None for a URN).

    The tool text asks for URNs. Agents still sometimes pass a table's name, and a
    name that is exactly one dataset's full name is unambiguous, so it is resolved
    instead of failing the call. The name is looked up within the caller's View, as
    search is. Anything else fails with how to get a URN: a partial name, a name
    several datasets share (a dbt model and its warehouse table, one table on two
    platforms), in which case the error lists their URNs, or a name whose search has
    more hits than one page, where another dataset could share it.
    """
    tool = "get_lineage_paths_between"
    name = value.strip().strip("`\"'")
    if not name or name.startswith("urn:"):
        return arg_validation.require_urn(name or value, tool=tool, param=param), None

    search = backend.search_entities(
        {
            "query": f'"{name}"',
            "types": ["DATASET"],
            "orFilters": None,
            "count": _NAME_RESOLUTION_COUNT,
            "start": 0,
            "viewUrn": resolve_view_urn(graphql_helpers.get_datahub_client()._graph),
            "searchFlags": request_search_flags(
                {"skipHighlighting": True, "skipAggregates": True}
            ),
        }
    )
    hits = cast(List[dict], search.get("searchResults") or [])
    total = search.get("total")
    every_hit = not isinstance(total, int) or total <= len(hits)
    matches: List[str] = []
    for item in hits:
        urn = (item.get("entity") or {}).get("urn") or ""
        try:
            dataset_name = DatasetUrn.from_string(urn).name
        except InvalidUrnError:
            continue
        if dataset_name.lower() == name.lower() and urn not in matches:
            matches.append(urn)

    if len(matches) == 1 and every_hit:
        return matches[0], name
    if len(matches) == 1:
        raise ToolError(
            f"{tool}: `{param}` {name!r} matches more datasets by name than one "
            "search page holds, so another may share the name. Pass the URN of the "
            f"one you mean; {matches[0]} is one."
        )
    if matches:
        how_many = str(len(matches)) if every_hit else f"at least {len(matches)}"
        raise ToolError(
            f"{tool}: `{param}` {name!r} is the name of {how_many} datasets. "
            f"Pass the URN of the one you mean: {', '.join(matches)}."
        )
    problem = arg_validation.urn_error_message(value, tool=tool, param=param)
    raise ToolError(problem or f"{tool}: `{param}` must be a DataHub URN.")


def _with_resolved_names(result: dict, resolved: Dict[str, Dict[str, str]]) -> dict:
    """Record in the result which arguments were names, and the URN each became."""
    if resolved:
        result.setdefault("metadata", {})["resolvedNames"] = resolved
    return result


@read_only
def get_lineage_paths_between(
    source_urn: str,
    target_urn: str,
    source_column: Optional[str] = None,
    target_column: Optional[str] = None,
    direction: Optional[Literal["upstream", "downstream"]] = None,
) -> dict:
    """Get detailed lineage path(s) between two specific entities or columns.

    Only use this when you need the exact transformation chain between two specific
    assets or columns you already know, or to show how two such assets are connected.
    It is much slower than get_lineage, so do not use it to discover what is upstream
    or downstream of an asset.

    Returns the paths array from searchAcrossLineage, showing the exact transformation
    chain(s) including intermediate entities, columns, and transformation query URNs.

    Unlike get_lineage() which returns all lineage targets with compact lineageColumns,
    this tool focuses on ONE specific target and returns detailed path information.

    Args:
        source_urn: URN of the source dataset
        target_urn: URN of the target dataset
        source_column: Optional column name in source dataset
        target_column: Optional column name in target dataset (required if source_column provided)
        direction: Optional direction to search. If None (default), automatically discovers
                  the path by trying downstream first, then upstream. Specify "downstream" or
                  "upstream" explicitly for better performance if you know the direction.

    Returns:
        Dictionary with:
        - source: Source entity/column info
        - target: Target entity/column info
        - paths: Array of path objects from GraphQL (with QUERY URNs)
        - pathCount: Number of paths found. 0 with metadata.noPath means no path
          was found; metadata.noPath.searchComplete is false when the search hit
          its result cap or DataHub stopped it early, so a path may still exist. 0 with
          metadata.pathsUnavailable means the entities are connected but no path
          details came back.

    Examples:
        # Column-level paths
        paths_result = get_lineage_paths_between(
            source_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.base_table,PROD)",
            target_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.final_table,PROD)",
            source_column="user_id",
            target_column="customer_id"
        )
        # Returns paths with QUERY URNs showing transformation chain

        # Fetch SQL for specific query of interest
        query_details = get_entities(paths_result["paths"][0]["path"][1]["urn"])

        # Dataset-level paths (auto-discover direction)
        get_lineage_paths_between(
            source_urn="urn:li:dataset:(...):base_table",
            target_urn="urn:li:dataset:(...):final_table"
        )

        # Explicit direction for better performance
        get_lineage_paths_between(
            source_urn="urn:li:dataset:(...):base_table",
            target_urn="urn:li:dataset:(...):final_table",
            direction="downstream"
        )
    """
    if source_column in ("null", ""):
        source_column = None
    if target_column in ("null", ""):
        target_column = None
    if (source_column is None) != (target_column is None):
        raise ToolError(
            "Both source_column and target_column must be provided for column-level "
            "lineage, or both must be None for dataset-level lineage"
        )

    tool = "get_lineage_paths_between"
    backend = get_read_backend()
    resolved: Dict[str, Dict[str, str]] = {}
    source_urn, source_name = _resolve_dataset_ref(
        backend, source_urn, param="source_urn"
    )
    if source_name is not None:
        resolved["source_urn"] = {"name": source_name, "urn": source_urn}
    target_urn, target_name = _resolve_dataset_ref(
        backend, target_urn, param="target_urn"
    )
    if target_name is not None:
        resolved["target_urn"] = {"name": target_name, "urn": target_urn}
    # A URN that does not exist has no lineage, which would read as "no path".
    require_existing(backend, source_urn)
    require_existing(backend, target_urn)

    query_urn = arg_validation.schema_field_urn(source_urn, source_column, tool=tool)
    target_full_urn = arg_validation.schema_field_urn(
        target_urn, target_column, tool=tool
    )
    args: Dict[str, Any] = {
        "query_urn": query_urn,
        "target_full_urn": target_full_urn,
        "source_urn": source_urn,
        "target_urn": target_urn,
        "source_column": source_column,
        "target_column": target_column,
    }
    if direction is not None:
        return _with_resolved_names(
            _find_lineage_path(backend, direction=direction, **args), resolved
        )

    # Downstream first: the more common question.
    no_path: Dict[str, Dict[str, Any]] = {}
    attempts: tuple[Literal["downstream", "upstream"], ...] = ("downstream", "upstream")
    for attempt in attempts:
        result = _find_lineage_path(backend, direction=attempt, **args)
        if "noPath" in result["metadata"]:
            no_path[attempt] = result["metadata"]["noPath"]
            continue
        result["metadata"]["direction"] = f"auto-discovered-{attempt}"
        result["metadata"]["note"] = (
            "Direction was automatically discovered. Specify direction='downstream' "
            "or 'upstream' explicitly for better performance."
        )
        return _with_resolved_names(result, resolved)

    result["metadata"]["direction"] = "searched-both"
    result["metadata"]["noPath"] = {
        "reason": (
            "No lineage path found in either direction. "
            f"Downstream: {no_path['downstream']['reason']} "
            f"Upstream: {no_path['upstream']['reason']}"
        ),
        "searchComplete": all(n["searchComplete"] for n in no_path.values()),
    }
    return _with_resolved_names(result, resolved)

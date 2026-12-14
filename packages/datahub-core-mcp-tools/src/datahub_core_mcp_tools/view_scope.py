"""Keep what a View excludes out of reads that do not go through search.

Search applies the caller's View through ``viewUrn``. A tool can also reach entities on
its own: a table's related documents, a document's links, text copied from a document
onto a table. Each of those reads asks here which of its entities the View keeps, so a
View narrows every tool, not only search. An entity the caller names by URN is read as
asked: a View narrows what tools surface, it does not control access.
"""

from typing import Iterable, Optional, Sequence

from fastmcp.exceptions import ToolError
from pydantic import JsonValue

from . import graphql_helpers
from .gms_server_info import GmsServerInfo
from .read_backend import JsonObject, ReadBackend, get_read_backend
from .view_preference import resolve_view_urn

DOCUMENT_URN_PREFIX = "urn:li:document:"

# URNs per membership search. One read rarely holds more; a larger set takes a few.
_MEMBERSHIP_BATCH = 100

# SearchFlags.includeHiddenLifecycleStages: DataHub Core 1.7.0.
_HIDDEN_STAGES_MIN_VERSION = (1, 7, 0, 0)


class ViewCheckError(ToolError):
    """Checking entities against the caller's View failed.

    It fails the tool call. Code that catches errors to carry on with a partial
    result must let this one through: carrying on would either hand out unchecked
    entities or drop them without saying so.
    """


def urns_outside_view(
    urns: Iterable[str], *, entity_types: Optional[Sequence[str]] = None
) -> frozenset[str]:
    """The URNs among ``urns`` that the caller's View excludes.

    The View is resolved the way search resolves it, from the request's tool context
    (the caller's own, else their default, else the organization's). Nothing is read
    when ``urns`` is empty or no View applies. ``entity_types`` are GraphQL EntityType
    names; without them GMS checks its default search types, and an entity of any
    other type counts as outside. A failed check raises ``ViewCheckError``: returning
    the entities unchecked would hand out what the View withholds.
    """
    candidates = list(dict.fromkeys(urns))
    if not candidates:
        return frozenset()
    try:
        view_urn = resolve_view_urn(graphql_helpers.get_datahub_client()._graph)
    except Exception as e:
        raise ViewCheckError(f"Could not resolve the View to check against: {e}") from e
    if view_urn is None:
        return frozenset()
    return urns_outside(
        view_urn, candidates, get_read_backend(), entity_types=entity_types
    )


def urns_outside(
    view_urn: str,
    urns: Iterable[str],
    backend: ReadBackend,
    *,
    entity_types: Optional[Sequence[str]] = None,
) -> frozenset[str]:
    """The URNs among ``urns`` that ``view_urn`` excludes, asked of ``backend``.

    Membership is a keyword search for exactly these URNs within the View. It asks
    about the View alone: entities in hidden lifecycle stages are included, so
    publication rules stay with the reads that already apply them. The search cache is
    skipped because it keeps empty results, which would hide an entity for minutes
    after it joins the View.
    """
    candidates = list(dict.fromkeys(urns))
    flags: JsonObject = {"skipAggregates": True, "skipCache": True}
    if _supports_hidden_lifecycle_stages():
        flags["includeHiddenLifecycleStages"] = True
    inside: set[str] = set()
    for start in range(0, len(candidates), _MEMBERSHIP_BATCH):
        batch = candidates[start : start + _MEMBERSHIP_BATCH]
        variables: JsonObject = {
            "query": "*",
            "orFilters": [
                {"and": [{"field": "urn", "condition": "EQUAL", "values": list(batch)}]}
            ],
            "start": 0,
            "count": len(batch),
            "viewUrn": view_urn,
            "searchFlags": flags,
        }
        if entity_types:
            variables["types"] = list(entity_types)
        try:
            response = backend.search_entities(variables)
        except Exception as e:
            raise ViewCheckError(
                f"Could not check which entities the View {view_urn} includes: {e}"
            ) from e
        rows = response.get("searchResults")
        # Read as no matches, a malformed response would drop every entity unsaid.
        if not isinstance(rows, list):
            raise ViewCheckError(
                f"Could not check which entities the View {view_urn} includes: "
                "the search returned no result list."
            )
        inside.update(_result_urns(rows))
    return frozenset(candidates) - inside


def documents_outside_view(urns: Iterable[str]) -> frozenset[str]:
    """The document URNs among ``urns`` that the caller's View excludes."""
    documents = [
        urn
        for urn in urns
        if isinstance(urn, str) and urn.startswith(DOCUMENT_URN_PREFIX)
    ]
    return urns_outside_view(documents, entity_types=["DOCUMENT"])


def _supports_hidden_lifecycle_stages() -> bool:
    # The flag is an input field, which no query marker can drop, and an unknown one
    # fails the whole search. So it is sent only to a GMS known to have it. A GMS
    # without it has no default hiding of lifecycle stages to override either.
    info = graphql_helpers.get_mcp_context().tool_context.get(GmsServerInfo)
    if info is None or info.parsed_version is None:
        return False
    return info.parsed_version >= _HIDDEN_STAGES_MIN_VERSION


def _result_urns(rows: list[JsonValue]) -> list[str]:
    urns: list[str] = []
    for row in rows:
        entity = row.get("entity") if isinstance(row, dict) else None
        urn = entity.get("urn") if isinstance(entity, dict) else None
        if isinstance(urn, str):
            urns.append(urn)
    return urns

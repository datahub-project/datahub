"""Logical model links on a dataset.

A table names the logical model or ODCS contract it implements in its logicalParent
aspect. This is not lineage, so get_lineage does not return it.
"""

from dataclasses import dataclass
from typing import Dict, List, NamedTuple, Optional, TypedDict, cast

from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.urns import DatasetUrn
from loguru import logger
from pydantic import JsonValue

from .read_backend import JsonObject, get_read_backend
from .view_preference import resolve_view_urn
from .view_scope import ViewCheckError

LOGICAL_PARENT_KEY = "logicalParent"
PHYSICAL_CHILDREN_KEY = "physicalChildren"
PHYSICAL_CHILDREN_UNAVAILABLE_KEY = "physicalChildrenUnavailable"
MAX_PHYSICAL_CHILDREN = 10
DATASET_URN_PREFIX = "urn:li:dataset:"


class Link(TypedDict):
    urn: str
    name: str
    platform: str


class PhysicalChildren(TypedDict):
    total: int
    entities: List[Link]


class ChildSearch(NamedTuple):
    children: Dict[str, PhysicalChildren]
    # True when the page left out some hits, so per-parent totals are not exact.
    cut: bool


@dataclass(frozen=True)
class PhysicalChildrenLookup:
    """The children of the datasets in one call, or why they could not be found."""

    children: Dict[str, PhysicalChildren]
    error: Optional[Exception] = None

    def of(self, urn: str) -> Optional[PhysicalChildren]:
        return self.children.get(urn)

    def unavailable(self, urn: str) -> Optional[str]:
        """Why ``urn``'s children are unknown, when the lookup failed. The read of the
        dataset itself still stands; this says its tables could not be listed, so a
        model with none is not mistaken for one with no tables."""
        if self.error is not None and urn.startswith(DATASET_URN_PREFIX):
            return "Physical children could not be looked up."
        return None


def _dict(value: Optional[JsonValue]) -> JsonObject:
    return value if isinstance(value, dict) else {}


def _str(value: Optional[JsonValue]) -> str:
    return value if isinstance(value, str) else ""


def shape_logical_parent(entity: JsonObject) -> None:
    """Replace the raw GraphQL logicalParent with a Link, in place."""
    parent = _dict(entity.pop(LOGICAL_PARENT_KEY, None))
    if parent.get("urn"):
        link = Link(
            urn=_str(parent["urn"]),
            name=_str(parent.get("name")),
            platform=_str(_dict(parent.get("platform")).get("name")),
        )
        entity[LOGICAL_PARENT_KEY] = cast(JsonObject, link)


def lookup_physical_children(
    graph: DataHubGraph, urns: List[str]
) -> PhysicalChildrenLookup:
    """``find_physical_children``, with a failure kept for the datasets it concerns.

    A View that cannot be resolved is not kept: it fails the call, as every other
    View check does.
    """
    try:
        return PhysicalChildrenLookup(find_physical_children(graph, urns))
    except ViewCheckError:
        raise
    except Exception as e:
        logger.warning(f"Physical children search failed: {e}")
        return PhysicalChildrenLookup({}, error=e)


def find_physical_children(
    graph: DataHubGraph, urns: List[str]
) -> Dict[str, PhysicalChildren]:
    """The tables whose logicalParent is each URN, in the caller's View.

    Up to 10 per URN, sorted by URN, with the total. URNs with none are left out.
    """
    if not urns:
        return {}
    try:
        view_urn = resolve_view_urn(graph)
    except Exception as e:
        raise ViewCheckError(f"Could not resolve the View to check against: {e}") from e
    found = _search_children(urns, view_urn)
    if not found.cut or len(urns) == 1:
        return found.children
    # One parent filled the shared page, so search each URN alone.
    children: Dict[str, PhysicalChildren] = {}
    for urn in urns:
        children.update(_search_children([urn], view_urn).children)
    return children


# Pages read for one URN until it has ten children, since GMS can serve fewer than
# asked for and hits can be dropped. More than this is a model with a great many
# tables.
_MAX_CHILD_PAGES = 4


def _search_children(urns: List[str], view_urn: Optional[str]) -> ChildSearch:
    count = MAX_PHYSICAL_CHILDREN * len(urns)
    grouped: Dict[str, List[Link]] = {}
    dropped = 0
    start = 0
    seen: set[str] = set()
    total: object = None
    for _ in range(_MAX_CHILD_PAGES):
        variables: JsonObject = {
            "query": "*",
            "types": ["DATASET"],
            "orFilters": [
                {"and": [{"field": LOGICAL_PARENT_KEY, "values": list(urns)}]}
            ],
            "start": start,
            "count": count,
            "viewUrn": view_urn,
            "sortInput": {"sortCriteria": [{"field": "urn", "sortOrder": "ASCENDING"}]},
            "searchFlags": {"skipAggregates": True},
        }
        response = get_read_backend().search_entities(variables)
        hits = response.get("searchResults")
        hits = hits if isinstance(hits, list) else []
        total = response.get("total")
        dropped_here = 0
        for hit in hits:
            child = _dict(_dict(hit).get("entity"))
            parent = _str(_dict(child.get(LOGICAL_PARENT_KEY)).get("urn"))
            # The index can lag the aspect: a table just unlinked still matches.
            if parent not in urns or not _str(child.get("urn")):
                dropped_here += 1
                continue
            urn = _str(child["urn"])
            if urn in seen:
                continue
            try:
                platform = (
                    DatasetUrn.from_string(urn).get_data_platform_urn().platform_name
                )
            except Exception as e:
                logger.warning(
                    f"Skipping a physical child with an unparseable URN: {e}"
                )
                dropped_here += 1
                continue
            name = _str(_dict(child.get("properties")).get("name")) or _str(
                child.get("name")
            )
            seen.add(urn)
            grouped.setdefault(parent, []).append(
                Link(urn=urn, name=name, platform=platform)
            )
        dropped += dropped_here
        # GMS can serve a smaller page than asked for, and its reported page size is
        # the one requested. Step by the hits received; a hit seen twice is kept once.
        start += len(hits)
        more = isinstance(total, int) and total > start and bool(hits)
        enough = bool(grouped) and all(
            len(links) >= MAX_PHYSICAL_CHILDREN for links in grouped.values()
        )
        if not more or len(urns) != 1 or enough:
            break
    cut = isinstance(total, int) and total > start
    children = {
        parent: PhysicalChildren(
            # A one-URN search counts that URN's children exactly, less the hits that
            # are not children.
            total=total - dropped
            if len(urns) == 1 and isinstance(total, int)
            else len(links),
            entities=links[:MAX_PHYSICAL_CHILDREN],
        )
        for parent, links in grouped.items()
    }
    return ChildSearch(children=children, cut=cut)

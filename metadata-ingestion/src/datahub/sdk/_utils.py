from typing import (
    Any,
    Callable,
    Collection,
    Iterable,
    List,
    Optional,
    Protocol,
    TypeVar,
)

from datahub.errors import ItemNotFoundError
from datahub.metadata.schema_classes import EdgeClass
from datahub.metadata.urns import CorpUserUrn, DatasetUrn
from datahub.utilities.urns.error import InvalidUrnError

# TODO: Change __ingestion to _ingestion.
DEFAULT_ACTOR_URN = CorpUserUrn("__ingestion").urn()


class _SupportsEq(Protocol):
    def __eq__(self, other: Any) -> bool: ...


T = TypeVar("T")
K = TypeVar("K", bound=_SupportsEq)


def add_list_unique(lst: List[T], key: Callable[[T], K], item: T) -> None:
    item_key = key(item)
    for i, existing in enumerate(lst):
        if key(existing) == item_key:
            lst[i] = item
            return
    lst.append(item)


def remove_list_unique(
    lst: List[T], key: Callable[[T], K], item: T, *, missing_ok: bool = True
) -> None:
    # Poor man's patch implementation.
    item_key = key(item)
    # Filter in place rather than popping while enumerating, which skips the
    # element after each removal and so can leave an adjacent duplicate behind.
    kept = [existing for existing in lst if key(existing) != item_key]
    removed = len(kept) != len(lst)
    lst[:] = kept
    if not removed and not missing_ok:
        raise ItemNotFoundError(f"Cannot remove item {item} from list: not found")


class _HasDestinationUrn(Protocol):
    @property
    def destinationUrn(self) -> str: ...


_EdgeT = TypeVar("_EdgeT", bound=_HasDestinationUrn)


def replace_edges_with(
    current: Optional[Iterable[_EdgeT]],
    urns: Iterable[str],
    make_edge: Callable[[str], _EdgeT],
) -> List[_EdgeT]:
    """Build the edge list for ``urns``, de-duplicated in order.

    The existing edge for a URN that stays is reused, so a graph-hydrated
    entity does not lose the edge's created stamp or properties on re-emit.
    ``make_edge`` builds the edge for a URN that is not there yet, for edge
    records that include ``Edge`` without being ``EdgeClass``.
    """
    existing = {edge.destinationUrn: edge for edge in current or []}
    return [existing.get(urn) or make_edge(urn) for urn in dict.fromkeys(urns)]


def replace_edges(
    current: Optional[Iterable[EdgeClass]], urns: Iterable[str]
) -> List[EdgeClass]:
    """:func:`replace_edges_with` for ``EdgeClass`` lists."""
    return replace_edges_with(current, urns, lambda urn: EdgeClass(destinationUrn=urn))


def edges_within(
    current: Optional[List[EdgeClass]], urns: Collection[str]
) -> Optional[List[EdgeClass]]:
    """The edges whose destination is in ``urns``, or None when there are no edges."""
    if current is None:
        return None
    return [edge for edge in current if edge.destinationUrn in urns]


def edges_without(
    current: Optional[List[EdgeClass]], urns: Collection[str]
) -> Optional[List[EdgeClass]]:
    """The edges whose destination is not in ``urns``, or None when there are no edges."""
    if current is None:
        return None
    return [edge for edge in current if edge.destinationUrn not in urns]


def is_dataset_urn(urn: str) -> bool:
    """Whether ``urn`` parses as a dataset URN. Never raises.

    A stored URN that does not parse counts as "not a dataset", so writes keep
    its edge untouched and reads skip it instead of failing.
    """
    try:
        DatasetUrn.from_string(urn)
    except InvalidUrnError:
        return False
    return True

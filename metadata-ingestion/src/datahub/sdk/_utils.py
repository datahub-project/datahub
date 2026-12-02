from typing import Any, Callable, Iterable, List, Optional, Protocol, TypeVar

from datahub.errors import ItemNotFoundError
from datahub.metadata.schema_classes import EdgeClass
from datahub.metadata.urns import CorpUserUrn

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


def replace_edges(
    current: Optional[Iterable[EdgeClass]], urns: Iterable[str]
) -> List[EdgeClass]:
    """Build the edge list for ``urns``, de-duplicated in order.

    The existing edge for a URN that stays is reused, so a graph-hydrated
    entity does not lose the edge's created stamp or properties on re-emit.
    """
    existing = {edge.destinationUrn: edge for edge in current or []}
    return [
        existing.get(urn) or EdgeClass(destinationUrn=urn)
        for urn in dict.fromkeys(urns)
    ]

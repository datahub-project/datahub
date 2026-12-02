from typing import Any, Callable, List, Protocol, TypeVar

from datahub.errors import ItemNotFoundError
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

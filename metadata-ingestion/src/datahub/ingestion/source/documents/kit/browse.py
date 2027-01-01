from dataclasses import asdict, dataclass
from typing import Dict, List, Optional, Protocol, runtime_checkable

BROWSE_DEFAULT_LIMIT = 200


@dataclass(frozen=True)
class BrowseItem:
    """One place a document source can be pointed at, as a recipe form lists it."""

    # What the recipe field takes.
    id: str
    name: str
    # The connector's own word for what this is. A form needs it when a
    # connector's types go into different recipe fields.
    type: str
    # Whether the recipe already names this item.
    configured: bool
    # The listed item this one is inside, for a form to show a tree. None at the
    # top. An item always comes after its parent, so a cut-off list has no orphans.
    parent_id: Optional[str] = None

    def to_dict(self) -> Dict[str, object]:
        return asdict(self)


@runtime_checkable
class BrowsableRoots(Protocol):
    """A probe provider a recipe form can list starting points from.

    On the provider rather than the source: a form asks before the recipe is
    complete, when no source can be built. Implement it as a `@probe_method`
    named `browse_roots` with `row_limit_param="limit"`, and name the fields the
    form has not filled in yet in `stand_in_config`.
    """

    def browse_roots(
        self, limit: int = BROWSE_DEFAULT_LIMIT
    ) -> List[Dict[str, object]]:
        """BrowseItem records, only those the account can reach."""
        ...

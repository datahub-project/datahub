from dataclasses import dataclass, field
from typing import Callable, Iterable, List, Optional


@dataclass(frozen=True)
class KeptScope:
    """A part of the source a run skipped, and which URNs belong to it."""

    scope: str
    matches: Callable[[str], bool]


@dataclass(frozen=True)
class BrokenKeep:
    scope: str
    urn: str
    error: Exception


@dataclass
class KeepSelection:
    urns: List[str] = field(default_factory=list)
    # Set when a matcher raised. The selection stops there: a matcher that fails
    # cannot be trusted for the URNs it already rejected either.
    broken: Optional[BrokenKeep] = None


class StaleRemovalKeeps:
    """Scopes a run skipped, whose entities from the previous run stale-entity
    removal must keep instead of soft-deleting.

    This only records scopes and selects URNs. `StaleEntityRemovalHandler` applies
    the selection to the checkpoint and reports it.
    """

    def __init__(self) -> None:
        self._scopes: List[KeptScope] = []

    def add(self, scope: str, matches: Callable[[str], bool]) -> None:
        self._scopes.append(KeptScope(scope=scope, matches=matches))

    def extend(self, other: "StaleRemovalKeeps") -> None:
        self._scopes.extend(other._scopes)

    @property
    def scopes(self) -> List[str]:
        """Distinct scopes, in the order they were first added."""
        return list(dict.fromkeys(kept.scope for kept in self._scopes))

    def __bool__(self) -> bool:
        return bool(self._scopes)

    def covers(self, urn: str) -> bool:
        """Whether stale removal would keep `urn`. A broken matcher keeps
        everything, because the handler then copies the whole previous state."""
        selection = self.select([urn])
        return bool(selection.urns) or selection.broken is not None

    def select(self, urns: Iterable[str]) -> KeepSelection:
        """Select the URNs that any kept scope matches, stopping at the first
        matcher that raises."""
        selection = KeepSelection()
        for urn in urns:
            for kept in self._scopes:
                try:
                    matched = kept.matches(urn)
                except Exception as e:
                    selection.broken = BrokenKeep(scope=kept.scope, urn=urn, error=e)
                    return selection
                if matched:
                    selection.urns.append(urn)
                    break
        return selection

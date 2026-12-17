from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Set


@dataclass(frozen=True)
class KeptScope:
    """A part of the source a run skipped, and which URNs belong to it."""

    scope: str
    matches: Callable[[str], bool]


class KeepMatcherError(Exception):
    """A keep's matcher raised. Stale removal must then delete nothing: a matcher
    that fails cannot be trusted for the URNs it already rejected either."""

    def __init__(self, scope: str, urn: str) -> None:
        super().__init__(f"Keep matcher for {scope!r} raised on {urn}")
        self.scope = scope
        self.urn = urn


class StaleRemovalKeeps:
    """Scopes a run skipped, whose entities from the previous run stale-entity
    removal must keep instead of soft-deleting.

    This only records scopes and selects URNs. `StaleEntityRemovalHandler` applies
    the selection to the checkpoint and reports it.
    """

    def __init__(self) -> None:
        self._scopes: List[KeptScope] = []
        # Exact URNs, checked before any matcher: a keep of known URNs costs one
        # lookup per stale URN.
        self._urns: Set[str] = set()
        self._scope_order: Dict[str, None] = {}

    def add(self, scope: str, matches: Callable[[str], bool]) -> None:
        self._scope_order.setdefault(scope)
        # A source that folds many scopes into one matcher passes it again for
        # each scope; it is still asked about each URN once.
        if not any(kept.matches is matches for kept in self._scopes):
            self._scopes.append(KeptScope(scope=scope, matches=matches))

    def add_urns(self, scope: str, urns: Iterable[str]) -> None:
        listed = set(urns)
        if listed:
            self._urns |= listed
            self._scope_order.setdefault(scope)

    def extend(self, other: "StaleRemovalKeeps") -> None:
        for kept in other._scopes:
            self.add(kept.scope, kept.matches)
        self._urns |= other._urns
        for scope in other._scope_order:
            self._scope_order.setdefault(scope)

    @property
    def scopes(self) -> List[str]:
        """Distinct scopes, in the order they were first added."""
        return list(self._scope_order)

    def __bool__(self) -> bool:
        return bool(self._scopes or self._urns)

    def covers(self, urn: str) -> bool:
        """Whether stale removal would keep `urn`. A broken matcher keeps
        everything, because the handler then copies the whole previous state."""
        try:
            return bool(self.select([urn]))
        except KeepMatcherError:
            return True

    def select(self, urns: Iterable[str]) -> List[str]:
        """The URNs that any kept scope matches.

        Raises `KeepMatcherError`, caused by the matcher's own error, at the first
        matcher that raises.
        """
        selected: List[str] = []
        for urn in urns:
            if urn in self._urns:
                selected.append(urn)
                continue
            for kept in self._scopes:
                try:
                    matched = kept.matches(urn)
                except Exception as e:
                    raise KeepMatcherError(kept.scope, urn) from e
                if matched:
                    selected.append(urn)
                    break
        return selected

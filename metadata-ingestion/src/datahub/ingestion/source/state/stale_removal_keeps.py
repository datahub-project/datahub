from dataclasses import dataclass
from typing import Callable, Iterable, List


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
            for kept in self._scopes:
                try:
                    matched = kept.matches(urn)
                except Exception as e:
                    raise KeepMatcherError(kept.scope, urn) from e
                if matched:
                    selected.append(urn)
                    break
        return selected

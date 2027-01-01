import functools
import re
from collections import deque
from dataclasses import dataclass
from itertools import groupby
from typing import (
    Callable,
    Deque,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    TypeVar,
    Union,
)

from datahub.ingestion.api.common import WorkUnit
from datahub.ingestion.api.workunit import MetadataWorkUnit

# Not the full URN rules: DataHub may hold entities whose URN the parser rejects,
# such as one with a parenthesis, and they can be kept like any other.
_URN = re.compile(r"urn:li:\w+:.")


@dataclass(kw_only=True)
class ControlWorkUnit(WorkUnit):
    """Tells the framework something about the run.

    It carries no metadata and never leaves the source: no transformer or sink
    sees it. Only processors marked with `consumes_control` for its family do.
    """

    id: str = ""

    def get_metadata(self) -> dict:
        return {}


@dataclass(kw_only=True)
class StaleRemovalControl(ControlWorkUnit):
    """Acts on stale-removal state. Only the stale-removal stage receives it."""


@dataclass(kw_only=True)
class StaleRemovalKeepPrevious(StaleRemovalControl):
    """Keep the URNs of the last run that `where` selects.

    For parts the source skipped because they have not changed. `where` is called
    once the stream ends, so it can read what the source learned after yielding
    this. It gets the URNs as they were stored, so lowercased if the recipe asks
    for that, and among them the tags and glossary terms the framework added. If
    it raises, the run fails and nothing is deleted.

    Because it runs late, a keep made in a loop must bind its values with
    `functools.partial`: a lambda would only see the loop's last item.
    """

    where: Callable[[str], bool]
    reason: Optional[str] = None


@dataclass(kw_only=True)
class StaleRemovalForceKeep(StaleRemovalControl):
    """Keep exactly these URNs, as if the run had emitted them.

    For entities the source knows exist but did not emit. Unlike
    `StaleRemovalKeepPrevious`, URNs the last run did not have are recorded too,
    and it does not show that the source was read: a run with no metadata and
    nothing but these fails, so that an empty listing can't delete the rest.
    """

    urns: Sequence[str]
    reason: Optional[str] = None

    def __post_init__(self) -> None:
        # Once saved, what isn't a URN makes every later run fail on its state. A
        # lone string type-checks, as a sequence of its characters.
        if isinstance(self.urns, str):
            raise ValueError("urns must be a list of URNs, not a single string")
        self.urns = tuple(self.urns)
        for urn in self.urns:
            if not isinstance(urn, str) or not _URN.match(urn):
                raise ValueError(f"Not a URN string: {urn!r}")


SourceWorkUnit = Union[MetadataWorkUnit, ControlWorkUnit]
ControlFamilies = Tuple[Type[ControlWorkUnit], ...]
_Processor = Callable[[Iterable[MetadataWorkUnit]], Iterable[MetadataWorkUnit]]
_F = TypeVar("_F", bound=Callable)

_CONSUMES_ATTR = "_consumes_control_families"


def consumes_control(*families: Type[ControlWorkUnit]) -> Callable[[_F], _F]:
    """Marks a work-unit processor as receiving these control work units."""

    def mark(processor: _F) -> _F:
        setattr(processor, _CONSUMES_ATTR, families)
        return processor

    return mark


def consumed_families(processor: Callable) -> ControlFamilies:
    # Sources wire the stale-removal stage by hand as a partial over the handler.
    while isinstance(processor, functools.partial):
        processor = processor.func
    return getattr(processor, _CONSUMES_ATTR, ())


def apply_processors(
    processors: Sequence[Optional[_Processor]], stream: Iterable[SourceWorkUnit]
) -> Iterable[SourceWorkUnit]:
    """Chains processors, giving each only the control work units it consumes."""
    active = [p for p in processors if p is not None]
    # Neighbours that consume the same families share one pass, so a chain
    # without control work units pays for a few passes, not one per processor.
    for families, group in groupby(active, key=consumed_families):
        stream = _route_around(list(group), families, stream)
    return stream


def _route_around(
    processors: List[_Processor],
    families: ControlFamilies,
    stream: Iterable[SourceWorkUnit],
) -> Iterable[SourceWorkUnit]:
    held: Deque[ControlWorkUnit] = deque()

    def visible() -> Iterable[SourceWorkUnit]:
        for wu in stream:
            if isinstance(wu, ControlWorkUnit) and not isinstance(wu, families):
                held.append(wu)
            else:
                yield wu

    def rejoin(processed: Iterable[SourceWorkUnit]) -> Iterable[SourceWorkUnit]:
        for wu in processed:
            while held:
                yield held.popleft()
            yield wu
        while held:
            yield held.popleft()

    processed: Iterable = visible()
    for processor in processors:
        processed = processor(processed)
    return rejoin(processed)

import bisect
import fnmatch
import math
from functools import total_ordering
from typing import Callable, List, Sequence

from pydantic import BaseModel

from datahub.ingestion.source.data_lake_common.unstructured.config import (
    SamplingStrategy,
    UnstructuredConfig,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    Selection,
    StoredObject,
)


def matches_any(name: str, patterns: Sequence[str]) -> bool:
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in patterns)


@total_ordering
class SelectionRank(BaseModel):
    """Lower ranks are kept. Newest first for most_recent (files without a time
    last), then by key; the URI makes every rank unique."""

    newest_first: float
    key: str
    uri: str

    @classmethod
    def of(cls, obj: StoredObject, strategy: SamplingStrategy) -> "SelectionRank":
        by_time = strategy == SamplingStrategy.MOST_RECENT
        newest_first = (
            -obj.last_modified.timestamp()
            if by_time and obj.last_modified
            else (math.inf if by_time else 0.0)
        )
        return cls(newest_first=newest_first, key=obj.key, uri=obj.uri)

    def _order(self) -> List[object]:
        return [self.newest_first, self.key, self.uri]

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, SelectionRank):
            return NotImplemented
        return self._order() < other._order()


def _no_op(_obj: StoredObject) -> None:
    return None


class BoundedSelector:
    """Keeps the files a sampling strategy would pick, never more than the cap,
    so a folder with millions of files is scanned in constant memory. Listings
    arrive in key order, so for first_n every file past the cap is rejected
    with one comparison. `on_dropped` sees every file not kept."""

    def __init__(
        self,
        config: UnstructuredConfig,
        on_dropped: Callable[[StoredObject], None] = _no_op,
    ) -> None:
        self.limit = config.max_objects
        self.strategy = config.sampling.strategy
        self.patterns = config.sampling.patterns
        self.on_dropped = on_dropped
        # Every file is cataloged when the folder is within the cap, whatever
        # the strategy, so the first limit + 1 files are kept to decide that.
        self.first_files: List[StoredObject] = []
        self.ranks: List[SelectionRank] = []
        self.kept: List[StoredObject] = []

    def offer(self, obj: StoredObject) -> None:
        if len(self.first_files) <= self.limit:
            self.first_files.append(obj)
        if self.strategy == SamplingStrategy.PATTERN and not matches_any(
            obj.name, self.patterns
        ):
            self.on_dropped(obj)
            return
        rank = SelectionRank.of(obj, self.strategy)
        if len(self.ranks) == self.limit and not rank < self.ranks[-1]:
            self.on_dropped(obj)
            return
        position = bisect.bisect(self.ranks, rank)
        self.ranks.insert(position, rank)
        self.kept.insert(position, obj)
        if len(self.ranks) > self.limit:
            self.ranks.pop()
            self.on_dropped(self.kept.pop())

    def selection(self, total: int) -> Selection:
        if total <= self.limit:
            return Selection(
                selected=sorted(self.first_files, key=lambda o: o.key), sampled=False
            )
        return Selection(selected=sorted(self.kept, key=lambda o: o.key), sampled=True)

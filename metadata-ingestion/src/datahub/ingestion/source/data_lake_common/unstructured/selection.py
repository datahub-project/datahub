import bisect
import fnmatch
import math
from typing import List, Sequence, Tuple, Union

from datahub.ingestion.source.data_lake_common.unstructured.config import (
    SamplingStrategy,
    UnstructuredConfig,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    StoredObject,
)

# Smaller ranks are kept; the URI makes every rank unique.
_Rank = Tuple[Union[float, str], ...]


def matches_any(name: str, patterns: Sequence[str]) -> bool:
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in patterns)


def _rank(obj: StoredObject, strategy: SamplingStrategy) -> _Rank:
    if strategy == SamplingStrategy.MOST_RECENT:
        # Newest first; files with no time sort last.
        newest_first = -obj.last_modified.timestamp() if obj.last_modified else math.inf
        return (newest_first, obj.key, obj.uri)
    return (obj.key, obj.uri)


class BoundedSelector:
    """Keeps the files a sampling strategy would pick, never more than the cap,
    so a folder with millions of files is scanned in constant memory. Listings
    arrive in key order, so for first_n every file past the cap is rejected
    with one comparison."""

    def __init__(self, config: UnstructuredConfig) -> None:
        self.limit = config.max_objects
        self.strategy = config.sampling.strategy
        self.patterns = config.sampling.patterns
        # Every file is cataloged when the folder is within the cap, whatever
        # the strategy, so the first limit + 1 files are kept to decide that.
        self.first_files: List[StoredObject] = []
        self.ranks: List[_Rank] = []
        self.kept: List[StoredObject] = []

    def offer(self, obj: StoredObject) -> None:
        if len(self.first_files) <= self.limit:
            self.first_files.append(obj)
        if self.strategy == SamplingStrategy.PATTERN and not matches_any(
            obj.name, self.patterns
        ):
            return
        rank = _rank(obj, self.strategy)
        if len(self.ranks) == self.limit and rank >= self.ranks[-1]:
            return
        position = bisect.bisect(self.ranks, rank)
        self.ranks.insert(position, rank)
        self.kept.insert(position, obj)
        if len(self.ranks) > self.limit:
            self.ranks.pop()
            self.kept.pop()

    def selected(self, total: int) -> Tuple[List[StoredObject], bool]:
        if total <= self.limit:
            return sorted(self.first_files, key=lambda o: o.key), False
        return sorted(self.kept, key=lambda o: o.key), True

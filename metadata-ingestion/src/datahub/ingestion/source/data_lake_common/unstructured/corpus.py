import fnmatch
import heapq
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Set, Tuple

from pydantic import BaseModel

from datahub.ingestion.source.data_lake_common.unstructured.config import (
    SamplingStrategy,
    UnstructuredConfig,
)
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    ListedEntry,
    StoredFolder,
    StoredObject,
)

_EPOCH = datetime.min.replace(tzinfo=timezone.utc)


class CorpusStats(BaseModel):
    number_of_files: int = 0
    number_of_subfolders: int = 0
    total_size_in_bytes: int = 0
    files_beyond_max_depth: int = 0
    files_matching: Dict[str, int] = {}

    def as_custom_properties(self) -> Dict[str, str]:
        properties = {
            "number_of_files": str(self.number_of_files),
            "number_of_subfolders": str(self.number_of_subfolders),
            "total_size_in_bytes": str(self.total_size_in_bytes),
            "files_beyond_max_depth": str(self.files_beyond_max_depth),
        }
        for pattern, count in self.files_matching.items():
            properties[f"files_matching[{pattern}]"] = str(count)
        return properties


class CorpusScan(BaseModel):
    stats: CorpusStats
    # Files to catalog, ordered by key.
    selected: List[StoredObject]
    sampled: bool


def _matches_any(name: str, patterns: List[str]) -> bool:
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in patterns)


class _Selector:
    """Keeps the files a strategy would pick, at most `limit` of them, so a folder
    with millions of files never sits in memory."""

    def __init__(self, config: UnstructuredConfig) -> None:
        self.limit = config.max_objects
        self.strategy = config.sampling.strategy
        self.patterns = config.sampling.patterns
        self.all_files: List[StoredObject] = []
        # Min-heap on the sort key, holding the `limit` best candidates; the
        # counter breaks ties so objects are never compared.
        self.heap: List[Tuple[Tuple, int, StoredObject]] = []
        self.counter = 0

    def _rank(self, obj: StoredObject) -> Tuple:
        if self.strategy == SamplingStrategy.MOST_RECENT:
            # Newest first, then by key so equal times are stable across runs.
            last_modified = obj.last_modified or _EPOCH
            if last_modified.tzinfo is None:
                last_modified = last_modified.replace(tzinfo=timezone.utc)
            return (last_modified, _ReverseStr(obj.key))
        # first_n and pattern keep the smallest keys.
        return (_ReverseStr(obj.key),)

    def offer(self, obj: StoredObject) -> None:
        if len(self.all_files) <= self.limit:
            self.all_files.append(obj)
        if self.strategy == SamplingStrategy.PATTERN and not _matches_any(
            obj.name, self.patterns
        ):
            return
        entry = (self._rank(obj), self.counter, obj)
        self.counter += 1
        if len(self.heap) < self.limit:
            heapq.heappush(self.heap, entry)
        elif entry[0] > self.heap[0][0]:
            heapq.heapreplace(self.heap, entry)

    def result(self, total: int) -> Tuple[List[StoredObject], bool]:
        if total <= self.limit:
            return sorted(self.all_files, key=lambda o: o.key), False
        return sorted((obj for _, _, obj in self.heap), key=lambda o: o.key), True


class _ReverseStr(str):
    """Orders strings backwards, so a min-heap keeps the smallest keys."""

    def __lt__(self, other: str) -> bool:
        return str.__gt__(self, other)

    def __gt__(self, other: str) -> bool:
        return str.__lt__(self, other)

    def __le__(self, other: str) -> bool:
        return str.__ge__(self, other)

    def __ge__(self, other: str) -> bool:
        return str.__le__(self, other)


def _relative_parts(root_key: str, key: str) -> List[str]:
    relative = key[len(root_key) :] if root_key else key
    return [part for part in relative.strip("/").split("/") if part]


def scan_corpus(
    root_key: str, entries: Iterable[ListedEntry], config: UnstructuredConfig
) -> CorpusScan:
    """Folder statistics and the files to catalog for the folder at `root_key`.

    A file directly in the folder is at depth 0 and one in a direct subfolder at
    depth 1; files deeper than `max_depth` are counted separately and never
    selected. Subfolders are counted down to `max_depth`.
    """
    root_key = root_key.strip("/")
    if root_key:
        root_key += "/"
    stats = CorpusStats(
        files_matching={pattern: 0 for pattern in config.stats_patterns}
    )
    folders: Set[str] = set()
    selector = _Selector(config)

    def note_folders(parts: List[str]) -> None:
        for depth in range(1, min(len(parts), config.max_depth) + 1):
            folders.add("/".join(parts[:depth]))

    for entry in entries:
        if not entry.key.startswith(root_key):
            continue
        parts = _relative_parts(root_key, entry.key)
        if isinstance(entry, StoredFolder):
            note_folders(parts)
            continue
        if not parts:
            continue
        note_folders(parts[:-1])
        if len(parts) - 1 > config.max_depth:
            stats.files_beyond_max_depth += 1
            continue
        stats.number_of_files += 1
        stats.total_size_in_bytes += entry.size
        for pattern in config.stats_patterns:
            if fnmatch.fnmatchcase(entry.name, pattern):
                stats.files_matching[pattern] += 1
        selector.offer(entry)

    stats.number_of_subfolders = len(folders)
    selected, sampled = selector.result(stats.number_of_files)
    return CorpusScan(stats=stats, selected=selected, sampled=sampled)

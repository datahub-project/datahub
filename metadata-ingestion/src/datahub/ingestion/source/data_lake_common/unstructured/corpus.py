import fnmatch
from typing import Callable, Iterable, List, Optional, Set

from datahub.ingestion.source.data_lake_common.unstructured.config import (
    UnstructuredConfig,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    CorpusScan,
    CorpusStats,
    ListedEntry,
    StoredFolder,
    StoredObject,
)
from datahub.ingestion.source.data_lake_common.unstructured.selection import (
    BoundedSelector,
)


def _relative_parts(root_key: str, key: str) -> List[str]:
    return [part for part in key[len(root_key) :].strip("/").split("/") if part]


def _folder_prefix(root_key: str) -> str:
    root_key = root_key.strip("/")
    return f"{root_key}/" if root_key else ""


def scan_corpus(
    root_key: str,
    entries: Iterable[ListedEntry],
    config: UnstructuredConfig,
    allowed: Callable[[str], bool] = lambda _uri: True,
    cataloged_urn: Callable[[StoredObject], Optional[str]] = lambda _obj: None,
) -> CorpusScan:
    """Folder statistics and the files to catalog for the folder at `root_key`.

    A file directly in the folder is at depth 0 and one in a direct subfolder at
    depth 1; files deeper than `max_depth` are counted separately and never
    selected, and subfolders are counted down to `max_depth`. Entries `allowed`
    rejects (excludes, hidden paths) are counted and otherwise ignored.
    `cataloged_urn` returns the URN of a file an earlier run cataloged; such files
    that sampling leaves out are returned in `kept_urns`.
    """
    prefix = _folder_prefix(root_key)
    stats = CorpusStats(
        files_matching={pattern: 0 for pattern in config.stats_patterns}
    )
    folders: Set[str] = set()
    dropped_urns: List[str] = []

    def on_dropped(obj: StoredObject) -> None:
        urn = cataloged_urn(obj)
        if urn is not None:
            dropped_urns.append(urn)

    selector = BoundedSelector(config, on_dropped)

    def note_folders(parts: List[str]) -> None:
        for depth in range(1, min(len(parts), config.max_depth) + 1):
            folders.add("/".join(parts[:depth]))

    for entry in entries:
        if not entry.key.startswith(prefix):
            continue
        if not allowed(entry.uri):
            stats.paths_excluded += 1
            continue
        parts = _relative_parts(prefix, entry.key)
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
    selection = selector.selection(stats.number_of_files)
    return CorpusScan(
        stats=stats,
        selection=selection,
        kept_urns=dropped_urns if selection.sampled else [],
    )

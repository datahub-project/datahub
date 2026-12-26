from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Dict, Iterable, Optional, Set

from datahub.ingestion.source.repository_documents.okf_bundles import (
    RESERVED_FILENAMES,
    enclosing_bundle,
)
from datahub.ingestion.source.repository_documents.paths import INDEX_FILENAME
from datahub.metadata.schema_classes import OkfBundleClass

# Why an index.md in a bundle does not become a folder's content.
INDEX_SHADOWED_BY_NOTE = "its folder is represented by a sibling <folder>.md"
INDEX_WITHOUT_NODE = "no document represents its folder"


@dataclass
class OkfHierarchy:
    """How the documents of the OKF bundles in an import nest.

    Outside a bundle, every directory is a folder document and every file a
    child document, as before. Inside a bundle:

    - ``folder_notes``: a directory ``name/`` with a sibling ``name.md`` has no
      folder document of its own. ``name.md`` stands for it, so the
      directory's contents become children of ``name.md``.
    - ``folder_indexes``: a directory's ``index.md`` is the title and body of
      its folder document, not a document of its own (OKF reserves it).
    - ``root_index``: the ``index.md`` at the import root (the repository root,
      or ``path_prefix``) fills the repository-root document.
    - ``unused_indexes``: index files that have no document to fill, with the
      reason. They are not imported.
    """

    folder_notes: Dict[str, str] = field(default_factory=dict)
    folder_indexes: Dict[str, str] = field(default_factory=dict)
    root_index: Optional[str] = None
    unused_indexes: Dict[str, str] = field(default_factory=dict)

    def index_paths(self) -> Set[str]:
        """Index files that are not imported as documents of their own."""
        paths = set(self.folder_indexes.values()) | set(self.unused_indexes)
        if self.root_index:
            paths.add(self.root_index)
        return paths


def plan_okf_hierarchy(
    *,
    file_paths: Iterable[str],
    dir_paths: Iterable[str],
    bundles: Dict[str, OkfBundleClass],
    path_prefix: str,
    has_root_document: bool,
) -> OkfHierarchy:
    """Plan the bundle hierarchy from the import's file and folder paths.

    ``dir_paths`` are the directories that would get a folder document
    (``collect_intermediate_directories``). ``has_root_document`` says whether
    a repository-root document exists to take the import root's ``index.md``.
    """
    hierarchy = OkfHierarchy()
    if not bundles:
        return hierarchy
    files = set(file_paths)
    dirs = set(dir_paths)
    import_root = path_prefix.strip("/")

    for directory in sorted(dirs):
        note = f"{directory}.md"
        # A bundle root keeps its folder: its index.md holds the bundle metadata.
        if (
            note in files
            and PurePosixPath(note).name not in RESERVED_FILENAMES
            and directory not in bundles
            and enclosing_bundle(note, bundles) is not None
        ):
            hierarchy.folder_notes[directory] = note

    for path in sorted(files):
        posix = PurePosixPath(path)
        if posix.name != INDEX_FILENAME or enclosing_bundle(path, bundles) is None:
            continue
        directory = "" if str(posix.parent) == "." else str(posix.parent)
        if directory in hierarchy.folder_notes:
            hierarchy.unused_indexes[path] = INDEX_SHADOWED_BY_NOTE
        elif directory in dirs:
            hierarchy.folder_indexes[directory] = path
        elif directory == import_root and has_root_document:
            hierarchy.root_index = path
        else:
            hierarchy.unused_indexes[path] = INDEX_WITHOUT_NODE
    return hierarchy

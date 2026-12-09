import fnmatch
from typing import Callable, Iterator, List

from datahub.ingestion.source.data_lake_common.object_store import (
    get_object_store_for_uri,
)
from datahub.ingestion.source.data_lake_common.unstructured.constants import (
    WILDCARD,
)
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    ObjectLister,
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    CorpusPath,
    PathKind,
)


def _has_glob(segment: str) -> bool:
    return WILDCARD in segment


def segment_matches(name: str, segment: str) -> bool:
    """Whether a folder or file name matches one path segment, where only `*` is
    a wildcard."""
    literal = segment.replace("[", "[[]").replace("?", "[?]")
    return fnmatch.fnmatchcase(name, literal)


def _folder_name(folder_uri: str) -> str:
    return folder_uri.rstrip("/").rsplit("/", 1)[-1]


def _is_table_segment(segment: str) -> bool:
    return "{" in segment or segment == "**"


def names_tables(include: str) -> bool:
    """Whether an include also names table files: a `{table}`-style variable,
    `**`, or a file pattern such as `*.*` as its last segment."""
    if include.endswith("/"):
        return False
    segments = include.split("/")
    return any(_is_table_segment(s) for s in segments) or _has_glob(segments[-1])


def documents_include(include: str) -> str:
    """The folder path an unstructured path_spec lists documents under. A table
    include is cut at its first `{table}`-style or `**` segment, or else at its
    file pattern: `s3://lake/finance/{table}/*.*` gives `s3://lake/finance/`."""
    if not names_tables(include):
        return include
    segments = include.split("/")
    cut = next(
        (i for i, s in enumerate(segments) if _is_table_segment(s)),
        len(segments) - 1,
    )
    return "/".join(segments[:cut]) + "/"


def validate_corpus_include(include: str) -> None:
    """Unstructured paths name folders or one file; `*` may stand for a folder
    name, and each folder it matches is its own corpus."""
    if "{" in include or "**" in include:
        raise ValueError(
            "unstructured path_specs take a folder or file path, optionally with * "
            f"in folder names; {{table}}-style variables and ** are not used: {include}"
        )
    object_store = get_object_store_for_uri(include)
    if object_store is None:
        raise ValueError(f"Not an object store URI: {include}")
    if _has_glob(object_store.get_bucket_name(include)):
        raise ValueError(
            "unstructured path_specs name one bucket or container; wildcards are "
            f"only allowed in folder names: {include}"
        )
    key = object_store.get_object_key(include)
    if _has_glob(key.rstrip("/").rsplit("/", 1)[-1]) and not include.endswith("/"):
        raise ValueError(
            "A wildcard in the last segment must name folders, so end the path "
            f"with /: {include}"
        )


def literal_except_wildcards(pattern: str) -> str:
    """An exclude glob in which only `*` and `**` are wildcards, matching how
    unstructured includes read: `[`, `]` and `?` in names match literally."""
    return "".join(f"\\{char}" if char in "[]?" else char for char in pattern)


def _child_folders(
    folder: str, lister: ObjectLister, on_error: Callable[[StoreAccessError], None]
) -> List[str]:
    try:
        return list(lister.list_child_folders(folder))
    except StoreAccessError as e:
        on_error(e)
        return []


def resolve_corpus_paths(
    include: str,
    lister: ObjectLister,
    on_error: Callable[[StoreAccessError], None],
) -> Iterator[CorpusPath]:
    """Paths `include` names: itself when it has no wildcard, otherwise each
    matching folder or, when the path ends in a file name, that file under each
    matching folder. Every segment from the first wildcard on is checked against
    a listing, so only folders that exist are returned. A folder that cannot be
    listed goes to `on_error` and its siblings are still resolved."""
    object_store = get_object_store_for_uri(include)
    if object_store is None:
        raise ValueError(f"Not an object store URI: {include}")
    key = object_store.get_object_key(include)
    base = include[: len(include) - len(key)]
    if not base.endswith("/"):
        base += "/"
    segments = [segment for segment in key.split("/") if segment]
    first_glob = next(
        (index for index, segment in enumerate(segments) if _has_glob(segment)),
        None,
    )
    if first_glob is None:
        kind = PathKind.FOLDER if include.endswith("/") else PathKind.FILE_OR_FOLDER
        yield CorpusPath(uri=include, kind=kind)
        return

    ends_in_file = not include.endswith("/")
    folders: List[str] = [base + "".join(f"{s}/" for s in segments[:first_glob])]
    for index in range(first_glob, len(segments)):
        segment = segments[index]
        if ends_in_file and index == len(segments) - 1:
            for folder in sorted(folders):
                yield CorpusPath(uri=folder + segment, kind=PathKind.FILE)
            return
        folders = [
            child
            for folder in folders
            for child in _child_folders(folder, lister, on_error)
            if segment_matches(_folder_name(child), segment)
        ]
    for folder in sorted(folders):
        yield CorpusPath(uri=folder, kind=PathKind.FOLDER)

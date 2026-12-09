import fnmatch
from typing import Iterator, List

from datahub.ingestion.source.data_lake_common.object_store import (
    get_object_store_for_uri,
)
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    ObjectLister,
)

_GLOB_CHARS = set("*?[")


def _has_glob(segment: str) -> bool:
    return any(char in segment for char in _GLOB_CHARS)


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
    key = object_store.get_object_key(include)
    if _has_glob(key.rstrip("/").rsplit("/", 1)[-1]) and not include.endswith("/"):
        raise ValueError(
            f"A wildcard in the last segment must name folders, so end the path with /: {include}"
        )


def resolve_corpus_uris(include: str, lister: ObjectLister) -> Iterator[str]:
    """Folder URIs (ending in "/") matched by `include`, or `include` itself when it
    has no wildcard. Wildcards are expanded one folder level at a time."""
    object_store = get_object_store_for_uri(include)
    assert object_store is not None
    key = object_store.get_object_key(include)
    base = include[: len(include) - len(key)]
    segments = [segment for segment in key.split("/") if segment]
    if not any(_has_glob(segment) for segment in segments):
        yield include
        return

    folders: List[str] = [base if base.endswith("/") else base + "/"]
    for segment in segments:
        if _has_glob(segment):
            folders = [
                child
                for folder in folders
                for child in lister.list_child_folders(folder)
                if fnmatch.fnmatchcase(child.rstrip("/").rsplit("/", 1)[-1], segment)
            ]
        else:
            folders = [f"{folder}{segment}/" for folder in folders]
    yield from sorted(folders)

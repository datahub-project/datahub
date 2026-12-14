"""How a path_spec include is turned into the folder listings that walk it.

Shared by S3Source (and GCSSource, which runs it), ABSSource and the object-store
probe, so `probe run` lists exactly the prefixes ingestion lists. Each store lists
through a FolderLister: S3FolderLister in aws/s3_listing.py and ABSFolderLister in
azure/abs_folder_utils.py. Kept apart from the sources so the probe and the
path_spec verdicts do not load an ingestion stack (smart_open, schema inference)
to reach them.
"""

import logging
import re
from abc import ABC, abstractmethod
from typing import Callable, Iterable, List, Optional, Tuple

logger: logging.Logger = logging.getLogger(__name__)


def get_prefix(relative_path: str) -> str:
    index = re.search(r"[\*|\{]", relative_path)
    if index:
        return relative_path[: index.start()]
    else:
        return relative_path


def listing_prefix(include: str) -> Tuple[str, str]:
    """(dirname, basename_startswith) a simple path_spec lists objects under."""
    prefix = get_prefix(include)
    basename_startswith = prefix.split("/")[-1]
    return prefix.removesuffix(basename_startswith), basename_startswith


def table_marker_prefix(include: str) -> str:
    """The part of a templated include before `{table}`, with every placeholder
    before it widened to `*` so resolve_templated_folders can list it."""
    table_marker = "{table}"
    # Replace template placeholders with stars (except {table}) to enable folder
    # resolution.
    matches = re.finditer(r"{\s*\w+\s*}", include, re.MULTILINE)
    matches_list = list(matches)

    if matches_list:
        # Replace all templates with stars except keep {table} as the marker
        max_start: int = -1
        widened: str = include
        max_match: str = ""

        for match in matches_list:
            pos = widened.find(match.group())
            if pos > max_start:
                if max_match:
                    widened = widened.replace(max_match, "*")
                max_start = match.start()
                max_match = match.group()
                # We stop at {table}
                if max_match == "{table}":
                    break

        logger.info(f"Template replacement: {include} -> {widened}")
    else:
        widened = include

    # Split the path at {table} to get the prefix that needs wildcard resolution
    return widened.split(table_marker)[0]


class FolderLister(ABC):
    """One object store's folder listing, for resolve_templated_folders."""

    @abstractmethod
    def list_folders(self, dirname: str, startswith: str) -> Iterable[str]:
        """Paths of the folders directly under dirname whose names start with
        startswith, without a trailing slash."""

    @abstractmethod
    def is_listing_error(self, exc: Exception) -> bool:
        """Whether exc is an error from the store's listing call, which a caller
        may skip, rather than a bug or a configuration error."""


def resolve_templated_folders(
    prefix: str,
    lister: FolderLister,
    on_listing: Optional[Callable[[str], None]] = None,
    on_listing_error: Optional[Callable[[str, Exception], None]] = None,
) -> Iterable[str]:
    """Expand the `*`s in prefix into the folders that exist. `on_listing`, if
    given, is called with each folder about to be listed, so a caller can bound
    the walk: a dead end yields nothing but still costs a listing. It may raise
    to stop the walk. `on_listing_error`, if given, is called when listing one
    folder fails; that folder is skipped and its siblings are still walked.
    Without it the error propagates."""
    yield from _walk("", prefix, lister, on_listing, on_listing_error)


def _walk(
    resolved: str,
    pattern: str,
    lister: FolderLister,
    on_listing: Optional[Callable[[str], None]],
    on_listing_error: Optional[Callable[[str, Exception], None]],
) -> Iterable[str]:
    # `resolved` is kept apart from `pattern` so a listed folder whose name itself
    # contains `*` is never expanded again.
    folder_split: List[str] = pattern.split("*", 1)
    if len(folder_split) == 1:
        yield resolved + pattern
        return

    head = resolved + folder_split[0]
    basename_startswith = head.split("/")[-1]
    dirname = head.removesuffix(basename_startswith)

    if on_listing is not None:
        on_listing(dirname)
    try:
        folders = list(lister.list_folders(dirname, basename_startswith))
    except Exception as e:
        if on_listing_error is None or not lister.is_listing_error(e):
            raise
        on_listing_error(dirname, e)
        return
    rest = folder_split[1]
    if rest.startswith("/") or not rest:
        name_pattern = None
        remaining_pattern = rest.removeprefix("/")
    else:
        # The `*` covers only part of a folder name, as in `data/*_raw/`: match the
        # whole name, then carry on after it.
        name_suffix, _, remaining_pattern = rest.partition("/")
        name_pattern = re.compile(
            re.escape(basename_startswith)
            + ".*"
            + ".*".join(re.escape(part) for part in name_suffix.split("*"))
        )
    for folder in folders:
        if name_pattern and not name_pattern.fullmatch(folder.rsplit("/", 1)[-1]):
            continue
        # Listed folders never end in a slash.
        yield from _walk(
            f"{folder}/", remaining_pattern, lister, on_listing, on_listing_error
        )

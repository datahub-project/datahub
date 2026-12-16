import logging
import re
from abc import ABC, abstractmethod
from typing import Callable, Iterable, List, Optional

from pydantic import BaseModel, ConfigDict

logger: logging.Logger = logging.getLogger(__name__)


def get_prefix(relative_path: str) -> str:
    index = re.search(r"[\*|\{]", relative_path)
    if index:
        return relative_path[: index.start()]
    else:
        return relative_path


class ListingPrefix(BaseModel):
    model_config = ConfigDict(frozen=True)

    prefix: str
    startswith: str


def listing_prefix(include: str) -> ListingPrefix:
    prefix = get_prefix(include)
    basename_startswith = prefix.split("/")[-1]
    return ListingPrefix(
        prefix=prefix.removesuffix(basename_startswith),
        startswith=basename_startswith,
    )


def table_marker_prefix(include: str) -> str:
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
    # Returns folder paths without a trailing slash.
    @abstractmethod
    def list_folders(self, dirname: str, startswith: str) -> Iterable[str]: ...

    # Only errors from the store's own listing call may be skipped; bugs and
    # configuration errors must still raise.
    @abstractmethod
    def is_listing_error(self, exc: Exception) -> bool: ...


def resolve_templated_folders(
    prefix: str,
    lister: FolderLister,
    on_listing: Optional[Callable[[str], None]] = None,
    on_listing_error: Optional[Callable[[str, Exception], None]] = None,
) -> Iterable[str]:
    # on_listing sees each folder before it is listed, so a caller can bound the
    # walk (a dead end still costs a listing). on_listing_error skips the folder
    # whose listing failed and keeps walking its siblings.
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
    # Read in full so an error on a later page lands in this `try`, and not inside the
    # walk of a child folder, whose skip would then hide the real failing listing.
    # The cost is one level's folder names in memory, and a probe budget that can
    # only stop between levels.
    try:
        folders = list(lister.list_folders(dirname, basename_startswith))
    except Exception as e:
        if on_listing_error is None or not lister.is_listing_error(e):
            raise
        on_listing_error(dirname, e)
        return
    rest = folder_split[1]
    # In `**`, the first `*` takes a whole folder and the second is walked next, so
    # `**` still resolves two folder levels as it always has.
    if rest.startswith(("/", "*")) or not rest:
        name_pattern = None
        remaining_pattern = rest.removeprefix("/")
    else:
        # The `*` covers only part of a folder name, as in `data/*_raw/`: match the
        # whole name, then carry on after it.
        name_suffix, _, remaining_pattern = rest.partition("/")
        name_pattern = re.compile(
            re.escape(basename_startswith)
            + ".*"
            + ".*".join(re.escape(part) for part in name_suffix.split("*")),
            re.DOTALL,
        )
    for listed in folders:
        folder = listed.rstrip("/")
        if name_pattern and not name_pattern.fullmatch(folder.rsplit("/", 1)[-1]):
            continue
        yield from _walk(
            f"{folder}/", remaining_pattern, lister, on_listing, on_listing_error
        )

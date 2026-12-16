import fnmatch
import logging
import re
from typing import Callable, Iterable, List, Optional

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import BaseModel

from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.aws.s3_boto_utils import list_buckets, list_folders_path
from datahub.ingestion.source.aws.s3_util import get_bucket_name

logger: logging.Logger = logging.getLogger(__name__)


def get_prefix(relative_path: str) -> str:
    index = re.search(r"[\*|\{]", relative_path)
    if index:
        return relative_path[: index.start()]
    else:
        return relative_path


class ListingPrefix(BaseModel):
    prefix: str
    startswith: str


def listing_prefix(include: str) -> ListingPrefix:
    prefix = get_prefix(include)
    basename_startswith = prefix.split("/")[-1]
    return ListingPrefix(
        prefix=prefix.removesuffix(basename_startswith),
        startswith=basename_startswith,
    )


def simple_listing_roots(
    include: str, aws_config: Optional[AwsConnectionConfig]
) -> Iterable[ListingPrefix]:
    # A wildcard bucket gives one root per bucket, so each bucket's listing can fail
    # on its own.
    root = listing_prefix(include)
    if get_bucket_name(root.prefix):
        yield root
        return
    # Buckets are listed by the name before the first `*`, so `data-*-prod` would
    # also return `data-a-dev`, whose listing could only fail or match nothing.
    bucket_pattern = re.sub(r"\{[^}]*\}", "*", get_bucket_name(include))
    for bucket in list_buckets(root.startswith, aws_config):
        if fnmatch.fnmatchcase(bucket, bucket_pattern):
            yield ListingPrefix(prefix=f"{root.prefix}{bucket}/", startswith="")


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


def resolve_templated_folders(
    prefix: str,
    aws_config: Optional[AwsConnectionConfig],
    on_listing: Optional[Callable[[str], None]] = None,
    on_listing_error: Optional[Callable[[str, Exception], None]] = None,
) -> Iterable[str]:
    # on_listing sees each folder before it is listed, so a caller can bound the
    # walk (a dead end still costs a listing). on_listing_error skips the folder
    # whose listing failed and keeps walking its siblings.
    folder_split: List[str] = prefix.split("*", 1)
    # If the len of split is 1 it means we don't have * in the prefix
    if len(folder_split) == 1:
        yield prefix
        return

    basename_startswith = folder_split[0].split("/")[-1]
    dirname = folder_split[0].removesuffix(basename_startswith)

    if on_listing is not None:
        on_listing(dirname)
    # Read in full so an error on a later page lands in this `try`, and not inside the
    # walk of a child folder, whose skip would then hide the real failing listing.
    # The cost is one level's folder names in memory, and a probe budget that can
    # only stop between levels.
    try:
        folders = list(
            list_folders_path(
                dirname,
                startswith=basename_startswith,
                aws_config=aws_config,
            )
        )
    except (BotoCoreError, ClientError) as e:
        if on_listing_error is None:
            raise
        on_listing_error(dirname, e)
        return
    for folder in folders:
        # Ensure proper path joining - folders from list_folders path never include a
        # trailing slash, but we need to handle the case where folder_split[1] might
        # start with a slash
        remaining_pattern = folder_split[1]
        if remaining_pattern.startswith("/"):
            remaining_pattern = remaining_pattern[1:]

        yield from resolve_templated_folders(
            f"{folder.path}/{remaining_pattern}",
            aws_config,
            on_listing,
            on_listing_error,
        )

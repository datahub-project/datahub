from typing import Iterable, Optional, Tuple

from botocore.exceptions import BotoCoreError, ClientError

from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.aws.s3_boto_utils import list_buckets, list_folders_path
from datahub.ingestion.source.aws.s3_util import get_bucket_name
from datahub.ingestion.source.data_lake_common.path_listing import (
    FolderLister,
    listing_prefix,
)


class S3FolderLister(FolderLister):
    """Folder listing through the S3 API, which GCS also serves. A URI with no
    bucket lists the buckets themselves."""

    def __init__(self, aws_config: Optional[AwsConnectionConfig]) -> None:
        self.aws_config = aws_config

    def list_folders(self, dirname: str, startswith: str) -> Iterable[str]:
        for entry in list_folders_path(
            dirname, startswith=startswith, aws_config=self.aws_config
        ):
            yield entry.path

    def is_listing_error(self, exc: Exception) -> bool:
        return isinstance(exc, (BotoCoreError, ClientError))


def simple_listing_roots(
    include: str, aws_config: Optional[AwsConnectionConfig]
) -> Iterable[Tuple[str, str]]:
    """(prefix, basename_startswith) pairs a simple path_spec lists objects under.
    A wildcard bucket gives one pair per bucket, so each bucket's listing can fail
    on its own."""
    dirname, basename_startswith = listing_prefix(include)
    if get_bucket_name(dirname):
        yield dirname, basename_startswith
        return
    for bucket in list_buckets(basename_startswith, aws_config):
        yield f"{dirname}{bucket}/", ""

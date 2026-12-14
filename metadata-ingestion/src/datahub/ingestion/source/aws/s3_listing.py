from typing import Iterable, Optional

from botocore.exceptions import BotoCoreError, ClientError

from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.aws.s3_boto_utils import list_buckets, list_folders_path
from datahub.ingestion.source.aws.s3_util import get_bucket_name
from datahub.ingestion.source.data_lake_common.path_listing import (
    FolderLister,
    ListingPrefix,
    listing_prefix,
)


# GCS serves the same API, so this lister covers it too.
class S3FolderLister(FolderLister):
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
) -> Iterable[ListingPrefix]:
    # A wildcard bucket gives one root per bucket, so each bucket's listing can fail
    # on its own.
    root = listing_prefix(include)
    if get_bucket_name(root.prefix):
        yield root
        return
    for bucket in list_buckets(root.startswith, aws_config):
        yield ListingPrefix(prefix=f"{root.prefix}{bucket}/", startswith="")

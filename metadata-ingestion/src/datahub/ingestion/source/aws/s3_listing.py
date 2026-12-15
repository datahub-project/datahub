import fnmatch
import re
from typing import Iterable, Optional

from datahub.ingestion.source.aws.aws_common import (
    AwsConnectionConfig,
    is_skippable_aws_request_error,
)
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
        return is_skippable_aws_request_error(exc)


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

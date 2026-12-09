import re
from typing import TYPE_CHECKING, Iterator, Optional, Tuple

from botocore.exceptions import ClientError

from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    ListedEntry,
    StoreAccessError,
    StoredFolder,
    StoredObject,
    StoreErrorKind,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

_SCHEME = re.compile(r"^[a-z0-9]+://")
_NOT_FOUND_CODES = {"NoSuchBucket", "NoSuchKey", "404", "NotFound"}
_ACCESS_DENIED_CODES = {"AccessDenied", "403", "Forbidden", "AllAccessDisabled"}


def _store_error(uri: str, error: ClientError) -> StoreAccessError:
    code = str(error.response.get("Error", {}).get("Code", ""))
    if code in _NOT_FOUND_CODES:
        kind = StoreErrorKind.NOT_FOUND
    elif code in _ACCESS_DENIED_CODES:
        kind = StoreErrorKind.ACCESS_DENIED
    else:
        kind = StoreErrorKind.OTHER
    return StoreAccessError(kind, uri, f"{kind.value} for {uri}: {error}")


def _version_id(head: dict) -> Optional[str]:
    # Buckets with versioning suspended report "null" for unversioned objects.
    version_id = head.get("VersionId")
    return None if version_id in (None, "null") else version_id


class S3ObjectLister:
    """Lists S3 and S3-compatible stores (GCS through its interoperability
    endpoint). URIs are built with `scheme`, so GCS objects keep gs:// URIs while
    the S3 API is used underneath. Zero-byte keys ending in "/" are the folder
    markers the consoles create, reported as folders."""

    def __init__(self, client: "S3Client", scheme: str = "s3://") -> None:
        self.client = client
        self.scheme = scheme

    @staticmethod
    def _split(uri: str) -> Tuple[str, str]:
        bucket, _, key = _SCHEME.sub("", uri).partition("/")
        return bucket, key

    def _uri(self, bucket: str, key: str) -> str:
        return f"{self.scheme}{bucket}/{key}"

    def list_entries(self, folder_uri: str) -> Iterator[ListedEntry]:
        bucket, prefix = self._split(folder_uri)
        try:
            pages = self.client.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=prefix
            )
            for page in pages:
                for item in page.get("Contents", []):
                    key = item["Key"]
                    if key.endswith("/"):
                        yield StoredFolder(
                            uri=self._uri(bucket, key), key=key.rstrip("/")
                        )
                        continue
                    yield StoredObject(
                        uri=self._uri(bucket, key),
                        key=key,
                        size=item.get("Size", 0),
                        last_modified=item.get("LastModified"),
                        etag=item.get("ETag"),
                    )
        except ClientError as e:
            raise _store_error(folder_uri, e) from e

    def list_child_folders(self, folder_uri: str) -> Iterator[str]:
        bucket, prefix = self._split(folder_uri)
        try:
            pages = self.client.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=prefix, Delimiter="/"
            )
            for page in pages:
                for common_prefix in page.get("CommonPrefixes", []):
                    yield self._uri(bucket, common_prefix["Prefix"])
        except ClientError as e:
            raise _store_error(folder_uri, e) from e

    def _head(self, uri: str) -> Optional[dict]:
        bucket, key = self._split(uri)
        try:
            return dict(self.client.head_object(Bucket=bucket, Key=key))
        except ClientError as e:
            error = _store_error(uri, e)
            if error.kind == StoreErrorKind.NOT_FOUND:
                return None
            raise error from e

    def get_object(self, uri: str) -> Optional[StoredObject]:
        bucket, key = self._split(uri)
        if not key or key.endswith("/"):
            return None
        head = self._head(uri)
        if head is None:
            return None
        return StoredObject(
            uri=self._uri(bucket, key),
            key=key,
            size=head.get("ContentLength", 0),
            last_modified=head.get("LastModified"),
            etag=head.get("ETag"),
            version_id=_version_id(head),
            content_type=head.get("ContentType"),
            content_language=head.get("ContentLanguage"),
        )

    def with_details(self, obj: StoredObject) -> StoredObject:
        # ListObjectsV2 has no content type, language or version id.
        head = self._head(obj.uri)
        if head is None:
            return obj
        return obj.model_copy(
            update={
                "version_id": _version_id(head),
                "content_type": head.get("ContentType"),
                "content_language": head.get("ContentLanguage"),
            }
        )

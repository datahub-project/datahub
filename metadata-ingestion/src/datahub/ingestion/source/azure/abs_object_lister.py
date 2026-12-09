from typing import Iterator, Optional
from urllib.parse import unquote

from azure.core.exceptions import (
    ClientAuthenticationError,
    HttpResponseError,
    ResourceNotFoundError,
)
from azure.storage.blob import BlobProperties, BlobServiceClient, ContainerClient

from datahub.ingestion.source.azure.abs_listing_constants import (
    ACCESS_DENIED_STATUSES,
    HNS_FOLDER_METADATA_KEY,
    LIST_PAGE_SIZE,
)
from datahub.ingestion.source.azure.abs_utils import parse_azure_path
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    ListedEntry,
    StoredFolder,
    StoredObject,
    StoreErrorKind,
)


def _store_error(uri: str, error: Exception) -> StoreAccessError:
    if isinstance(error, ResourceNotFoundError):
        kind = StoreErrorKind.NOT_FOUND
    elif isinstance(error, ClientAuthenticationError) or (
        isinstance(error, HttpResponseError)
        and error.status_code in ACCESS_DENIED_STATUSES
    ):
        kind = StoreErrorKind.ACCESS_DENIED
    else:
        kind = StoreErrorKind.OTHER
    return StoreAccessError(kind, uri, f"{kind.value} for {uri}: {error}")


def _blob_name(uri: str) -> str:
    # Blob names are stored decoded and the SDK encodes them again, so a
    # percent-encoded path copied from the portal must be decoded first.
    return unquote(parse_azure_path(uri).object_path)


class AbsObjectLister:
    """Lists Azure Blob Storage and ADLS Gen2 through the Blob API. On accounts with
    a hierarchical namespace, directories come back as empty blobs flagged
    `hdi_isfolder`; they are reported as folders, not files."""

    def __init__(self, service_client: BlobServiceClient) -> None:
        self.service_client = service_client

    def _container(self, uri: str) -> ContainerClient:
        return self.service_client.get_container_client(
            parse_azure_path(uri).container_name
        )

    @staticmethod
    def _base_uri(uri: str) -> str:
        """`uri` up to and including the container, e.g. `https://a.blob.core.windows.net/c/`."""
        object_path = parse_azure_path(uri).object_path
        return (
            uri[: len(uri) - len(object_path)] if object_path else uri.rstrip("/") + "/"
        )

    @staticmethod
    def _to_object(base_uri: str, blob: BlobProperties) -> StoredObject:
        content_settings = blob.content_settings
        return StoredObject(
            uri=base_uri + blob.name,
            key=blob.name,
            size=blob.size or 0,
            last_modified=blob.last_modified,
            created=blob.creation_time,
            etag=blob.etag,
            version_id=blob.version_id,
            content_type=content_settings.content_type if content_settings else None,
            content_language=(
                content_settings.content_language if content_settings else None
            ),
        )

    def list_entries(self, folder_uri: str) -> Iterator[ListedEntry]:
        prefix = _blob_name(folder_uri)
        base_uri = self._base_uri(folder_uri)
        try:
            for blob in self._container(folder_uri).list_blobs(
                name_starts_with=prefix or None,
                include=["metadata"],
                results_per_page=LIST_PAGE_SIZE,
            ):
                if (blob.metadata or {}).get(HNS_FOLDER_METADATA_KEY) == "true":
                    yield StoredFolder(uri=base_uri + blob.name, key=blob.name)
                else:
                    yield self._to_object(base_uri, blob)
        except (HttpResponseError, ClientAuthenticationError) as e:
            raise _store_error(folder_uri, e) from e

    def list_child_folders(self, folder_uri: str) -> Iterator[str]:
        prefix = _blob_name(folder_uri)
        base_uri = self._base_uri(folder_uri)
        try:
            for item in self._container(folder_uri).walk_blobs(
                name_starts_with=prefix or None, delimiter="/"
            ):
                if item.name.endswith("/"):
                    yield base_uri + item.name
        except (HttpResponseError, ClientAuthenticationError) as e:
            raise _store_error(folder_uri, e) from e

    def get_object(self, uri: str) -> Optional[StoredObject]:
        try:
            blob = self._container(uri).get_blob_client(_blob_name(uri))
            properties = blob.get_blob_properties()
        except ResourceNotFoundError:
            return None
        except (HttpResponseError, ClientAuthenticationError) as e:
            raise _store_error(uri, e) from e
        if (properties.metadata or {}).get(HNS_FOLDER_METADATA_KEY) == "true":
            return None
        return self._to_object(self._base_uri(uri), properties)

    def with_details(self, obj: StoredObject) -> StoredObject:
        # The Blob listing already carries every field.
        return obj

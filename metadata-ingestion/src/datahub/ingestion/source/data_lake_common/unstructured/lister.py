from typing import Iterator, Optional, Protocol, runtime_checkable

from datahub.ingestion.source.data_lake_common.unstructured.models import (
    ListedEntry,
    StoredObject,
    StoreErrorKind,
)


class StoreAccessError(Exception):
    def __init__(self, kind: StoreErrorKind, uri: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.uri = uri


@runtime_checkable
class ObjectLister(Protocol):
    """One object store. Implementations must be safe to call from several
    threads, and raise StoreAccessError for a missing or unreadable path rather
    than returning nothing."""

    def list_entries(self, folder_uri: str) -> Iterator[ListedEntry]:
        """Every object and standalone folder under the folder, recursively."""
        ...

    def list_child_folders(self, folder_uri: str) -> Iterator[str]:
        """URIs of the folder's direct subfolders, each ending in "/"."""
        ...

    def get_object(self, uri: str) -> Optional[StoredObject]:
        """The object at exactly this URI, or None when there is none."""
        ...

    def with_details(self, obj: StoredObject) -> StoredObject:
        """`obj` with the fields its listing lacked, such as content type on S3,
        which costs one request per file. Called only for files being cataloged."""
        ...

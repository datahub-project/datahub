from datetime import datetime
from typing import Iterator, Optional, Protocol, Union

from pydantic import BaseModel

from datahub.utilities.str_enum import StrEnum


class StoredObject(BaseModel):
    """A file in an object store, as one listing call reports it."""

    uri: str
    # Path inside the bucket or container, without a leading slash.
    key: str
    size: int
    last_modified: Optional[datetime] = None
    created: Optional[datetime] = None
    etag: Optional[str] = None
    version_id: Optional[str] = None
    content_type: Optional[str] = None
    content_language: Optional[str] = None

    @property
    def name(self) -> str:
        return self.key.rsplit("/", 1)[-1]


class StoredFolder(BaseModel):
    """A folder that exists on its own, such as an ADLS Gen2 directory. Folders
    on flat stores only show up as prefixes of object keys."""

    uri: str
    key: str


ListedEntry = Union[StoredObject, StoredFolder]


class StoreErrorKind(StrEnum):
    NOT_FOUND = "not_found"
    ACCESS_DENIED = "access_denied"
    OTHER = "other"


class StoreAccessError(Exception):
    def __init__(self, kind: StoreErrorKind, uri: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.uri = uri


class ObjectLister(Protocol):
    """Lists one object store. Implementations raise StoreAccessError for a
    missing or unreadable path rather than returning nothing."""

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

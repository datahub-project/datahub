from datetime import datetime, timezone
from typing import Dict, List, Optional, Union

from pydantic import BaseModel, field_validator

from datahub.utilities.str_enum import StrEnum


class ObjectType(StrEnum):
    """File categories; office formats (Word, PowerPoint, Excel) are documents."""

    STRUCTURED_TEXT = "Structured Text"
    DOCUMENT = "Document"
    EMAIL = "Email"
    IMAGE = "Image"
    AUDIO = "Audio"
    VIDEO = "Video"
    WEB = "Web Document"
    ARCHIVE = "Archive"
    LOG = "Log"
    SOURCE_CODE = "Source Code"
    OTHER = "Other"


class StoreErrorKind(StrEnum):
    NOT_FOUND = "not_found"
    ACCESS_DENIED = "access_denied"
    OTHER = "other"


class PathKind(StrEnum):
    FOLDER = "folder"
    FILE = "file"
    # Named without a trailing "/": a file if one exists, otherwise a folder.
    FILE_OR_FOLDER = "file_or_folder"


class CorpusPath(BaseModel):
    uri: str
    kind: PathKind


class FileType(BaseModel):
    object_type: ObjectType
    mime_type: Optional[str] = None


class ModifiedBy(BaseModel):
    """Who last wrote a file, as a store's access logs record it."""

    # A user principal name, an application or object id, or the credential
    # kind (e.g. "AccountKey") when the writer had no identity.
    actor: str
    # A DataHub user when the writer was a person.
    actor_urn: Optional[str] = None
    modified_at: Optional[datetime] = None


class StoredObject(BaseModel):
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
    modified_by: Optional[ModifiedBy] = None

    @field_validator("last_modified", "created")
    @classmethod
    def _assume_utc(cls, value: Optional[datetime]) -> Optional[datetime]:
        # Stores report UTC; a naive value would otherwise be read as host time.
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value

    @property
    def name(self) -> str:
        return self.key.rsplit("/", 1)[-1]


class StoredFolder(BaseModel):
    """A folder that exists on its own, such as an ADLS Gen2 directory or a
    console folder marker. On flat stores most folders are only key prefixes."""

    uri: str
    key: str


ListedEntry = Union[StoredObject, StoredFolder]


class CorpusStats(BaseModel):
    number_of_files: int = 0
    number_of_subfolders: int = 0
    total_size_in_bytes: int = 0
    files_beyond_max_depth: int = 0
    paths_excluded: int = 0
    files_matching: Dict[str, int] = {}

    def as_custom_properties(self) -> Dict[str, str]:
        properties = {
            "number_of_files": str(self.number_of_files),
            "number_of_subfolders": str(self.number_of_subfolders),
            "total_size_in_bytes": str(self.total_size_in_bytes),
            "files_beyond_max_depth": str(self.files_beyond_max_depth),
        }
        for pattern, count in self.files_matching.items():
            properties[f"files_matching[{pattern}]"] = str(count)
        return properties


class Selection(BaseModel):
    # Files to catalog, ordered by key.
    selected: List[StoredObject]
    sampled: bool


class CorpusScan(BaseModel):
    stats: CorpusStats
    selection: Selection
    # Files sampling left out that an earlier run cataloged; kept so stale
    # removal does not delete files that still exist.
    kept_urns: List[str] = []


class DetailFailure(BaseModel):
    uri: str
    message: str


class DetailedObjects(BaseModel):
    objects: List[StoredObject]
    failures: List[DetailFailure]


class CorpusResult(BaseModel):
    """What one worker learned about one path: a folder scan, a single file, or
    the error that stopped it."""

    uri: str
    scan: Optional[CorpusScan] = None
    single_file: Optional[StoredObject] = None
    missing_file: bool = False
    error_kind: Optional[StoreErrorKind] = None
    error_message: Optional[str] = None
    detail_failures: List[DetailFailure] = []
    # Why last-modified-by could not be looked up for this path, if it failed.
    modified_by_error: Optional[str] = None


class FilePaths(BaseModel):
    """The table_path/full_path shape object store adapters build console URLs
    from; for a file both are its URI."""

    table_path: str
    full_path: str

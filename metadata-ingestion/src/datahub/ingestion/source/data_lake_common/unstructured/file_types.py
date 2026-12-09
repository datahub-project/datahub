import posixpath
from typing import Optional

from datahub.ingestion.source.data_lake_common.unstructured.constants import (
    EXTENSION_TYPES,
    GENERIC_CONTENT_TYPES,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    FileType,
    ObjectType,
)


def file_extension(name: str) -> str:
    return posixpath.splitext(name)[1][1:].lower()


def classify_file(name: str, content_type: Optional[str] = None) -> FileType:
    """Object type from the extension; MIME type from the store when it set a
    specific one, otherwise from the extension."""
    object_type, mime_type = EXTENSION_TYPES.get(
        file_extension(name), (ObjectType.OTHER, None)
    )
    if content_type and content_type.strip().lower() not in GENERIC_CONTENT_TYPES:
        mime_type = content_type.strip()
    return FileType(object_type=object_type, mime_type=mime_type)

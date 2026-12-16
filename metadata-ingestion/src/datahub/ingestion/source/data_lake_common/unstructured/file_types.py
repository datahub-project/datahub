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
    file_type = EXTENSION_TYPES.get(
        file_extension(name), FileType(object_type=ObjectType.OTHER)
    )
    if content_type and content_type.strip().lower() not in GENERIC_CONTENT_TYPES:
        return file_type.model_copy(update={"mime_type": content_type.strip()})
    return file_type

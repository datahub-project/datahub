from typing import Dict, FrozenSet

from datahub.ingestion.source.data_lake_common.unstructured.models import (
    FileType,
    ObjectType,
)

# Introspecting more files than this per folder floods search and governance;
# files beyond it stay discoverable through the platforms that process them.
MAX_OBJECTS_PER_CORPUS = 500
DEFAULT_MAX_DEPTH = 9
DEFAULT_MAX_WORKERS = 8
MAX_WORKERS_LIMIT = 64

# Stores default a file's content type to one of these when the uploader set
# none, so it says nothing about the file.
GENERIC_CONTENT_TYPES: FrozenSet[str] = frozenset(
    {"", "application/octet-stream", "binary/octet-stream"}
)

# A fixed table rather than the mimetypes module, whose answers depend on the
# host's mime.types files and so differ between machines.
EXTENSION_TYPES: Dict[str, FileType] = {
    "csv": FileType(object_type=ObjectType.STRUCTURED_TEXT, mime_type="text/csv"),
    "tsv": FileType(
        object_type=ObjectType.STRUCTURED_TEXT, mime_type="text/tab-separated-values"
    ),
    "json": FileType(
        object_type=ObjectType.STRUCTURED_TEXT, mime_type="application/json"
    ),
    "jsonl": FileType(
        object_type=ObjectType.STRUCTURED_TEXT, mime_type="application/jsonl"
    ),
    "xml": FileType(
        object_type=ObjectType.STRUCTURED_TEXT, mime_type="application/xml"
    ),
    "yaml": FileType(
        object_type=ObjectType.STRUCTURED_TEXT, mime_type="application/yaml"
    ),
    "yml": FileType(
        object_type=ObjectType.STRUCTURED_TEXT, mime_type="application/yaml"
    ),
    "parquet": FileType(
        object_type=ObjectType.STRUCTURED_TEXT,
        mime_type="application/vnd.apache.parquet",
    ),
    "avro": FileType(
        object_type=ObjectType.STRUCTURED_TEXT, mime_type="application/avro"
    ),
    "pdf": FileType(object_type=ObjectType.DOCUMENT, mime_type="application/pdf"),
    "doc": FileType(object_type=ObjectType.DOCUMENT, mime_type="application/msword"),
    "docx": FileType(
        object_type=ObjectType.DOCUMENT,
        mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ),
    "txt": FileType(object_type=ObjectType.DOCUMENT, mime_type="text/plain"),
    "rtf": FileType(object_type=ObjectType.DOCUMENT, mime_type="application/rtf"),
    "md": FileType(object_type=ObjectType.DOCUMENT, mime_type="text/markdown"),
    "ppt": FileType(
        object_type=ObjectType.DOCUMENT, mime_type="application/vnd.ms-powerpoint"
    ),
    "pptx": FileType(
        object_type=ObjectType.DOCUMENT,
        mime_type="application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ),
    "xls": FileType(
        object_type=ObjectType.DOCUMENT, mime_type="application/vnd.ms-excel"
    ),
    "xlsx": FileType(
        object_type=ObjectType.DOCUMENT,
        mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ),
    "eml": FileType(object_type=ObjectType.EMAIL, mime_type="message/rfc822"),
    "msg": FileType(
        object_type=ObjectType.EMAIL, mime_type="application/vnd.ms-outlook"
    ),
    "jpg": FileType(object_type=ObjectType.IMAGE, mime_type="image/jpeg"),
    "jpeg": FileType(object_type=ObjectType.IMAGE, mime_type="image/jpeg"),
    "png": FileType(object_type=ObjectType.IMAGE, mime_type="image/png"),
    "tif": FileType(object_type=ObjectType.IMAGE, mime_type="image/tiff"),
    "tiff": FileType(object_type=ObjectType.IMAGE, mime_type="image/tiff"),
    "bmp": FileType(object_type=ObjectType.IMAGE, mime_type="image/bmp"),
    "gif": FileType(object_type=ObjectType.IMAGE, mime_type="image/gif"),
    "svg": FileType(object_type=ObjectType.IMAGE, mime_type="image/svg+xml"),
    "mp3": FileType(object_type=ObjectType.AUDIO, mime_type="audio/mpeg"),
    "wav": FileType(object_type=ObjectType.AUDIO, mime_type="audio/wav"),
    "m4a": FileType(object_type=ObjectType.AUDIO, mime_type="audio/mp4"),
    "aac": FileType(object_type=ObjectType.AUDIO, mime_type="audio/aac"),
    "flac": FileType(object_type=ObjectType.AUDIO, mime_type="audio/flac"),
    "mp4": FileType(object_type=ObjectType.VIDEO, mime_type="video/mp4"),
    "mov": FileType(object_type=ObjectType.VIDEO, mime_type="video/quicktime"),
    "avi": FileType(object_type=ObjectType.VIDEO, mime_type="video/x-msvideo"),
    "wmv": FileType(object_type=ObjectType.VIDEO, mime_type="video/x-ms-wmv"),
    "mkv": FileType(object_type=ObjectType.VIDEO, mime_type="video/x-matroska"),
    "html": FileType(object_type=ObjectType.WEB, mime_type="text/html"),
    "htm": FileType(object_type=ObjectType.WEB, mime_type="text/html"),
    "zip": FileType(object_type=ObjectType.ARCHIVE, mime_type="application/zip"),
    "tar": FileType(object_type=ObjectType.ARCHIVE, mime_type="application/x-tar"),
    "gz": FileType(object_type=ObjectType.ARCHIVE, mime_type="application/gzip"),
    "gzip": FileType(object_type=ObjectType.ARCHIVE, mime_type="application/gzip"),
    "tgz": FileType(object_type=ObjectType.ARCHIVE, mime_type="application/gzip"),
    "log": FileType(object_type=ObjectType.LOG, mime_type="text/plain"),
    "sql": FileType(object_type=ObjectType.SOURCE_CODE, mime_type="application/sql"),
    "py": FileType(object_type=ObjectType.SOURCE_CODE, mime_type="text/x-python"),
    "java": FileType(
        object_type=ObjectType.SOURCE_CODE, mime_type="text/x-java-source"
    ),
    "js": FileType(object_type=ObjectType.SOURCE_CODE, mime_type="text/javascript"),
}

# Only `*` is a wildcard in unstructured paths, so `?`, `[` and `]` in real
# folder and file names are matched literally.
GLOB_CHARACTERS = "*?["

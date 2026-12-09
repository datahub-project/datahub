from typing import Dict, FrozenSet, Tuple

from datahub.ingestion.source.data_lake_common.unstructured.models import ObjectType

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
EXTENSION_TYPES: Dict[str, Tuple[ObjectType, str]] = {
    "csv": (ObjectType.STRUCTURED_TEXT, "text/csv"),
    "tsv": (ObjectType.STRUCTURED_TEXT, "text/tab-separated-values"),
    "json": (ObjectType.STRUCTURED_TEXT, "application/json"),
    "jsonl": (ObjectType.STRUCTURED_TEXT, "application/jsonl"),
    "xml": (ObjectType.STRUCTURED_TEXT, "application/xml"),
    "yaml": (ObjectType.STRUCTURED_TEXT, "application/yaml"),
    "yml": (ObjectType.STRUCTURED_TEXT, "application/yaml"),
    "parquet": (ObjectType.STRUCTURED_TEXT, "application/vnd.apache.parquet"),
    "avro": (ObjectType.STRUCTURED_TEXT, "application/avro"),
    "pdf": (ObjectType.DOCUMENT, "application/pdf"),
    "doc": (ObjectType.DOCUMENT, "application/msword"),
    "docx": (
        ObjectType.DOCUMENT,
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ),
    "txt": (ObjectType.DOCUMENT, "text/plain"),
    "rtf": (ObjectType.DOCUMENT, "application/rtf"),
    "md": (ObjectType.DOCUMENT, "text/markdown"),
    "ppt": (ObjectType.DOCUMENT, "application/vnd.ms-powerpoint"),
    "pptx": (
        ObjectType.DOCUMENT,
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ),
    "xls": (ObjectType.DOCUMENT, "application/vnd.ms-excel"),
    "xlsx": (
        ObjectType.DOCUMENT,
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ),
    "eml": (ObjectType.EMAIL, "message/rfc822"),
    "msg": (ObjectType.EMAIL, "application/vnd.ms-outlook"),
    "jpg": (ObjectType.IMAGE, "image/jpeg"),
    "jpeg": (ObjectType.IMAGE, "image/jpeg"),
    "png": (ObjectType.IMAGE, "image/png"),
    "tif": (ObjectType.IMAGE, "image/tiff"),
    "tiff": (ObjectType.IMAGE, "image/tiff"),
    "bmp": (ObjectType.IMAGE, "image/bmp"),
    "gif": (ObjectType.IMAGE, "image/gif"),
    "svg": (ObjectType.IMAGE, "image/svg+xml"),
    "mp3": (ObjectType.AUDIO, "audio/mpeg"),
    "wav": (ObjectType.AUDIO, "audio/wav"),
    "m4a": (ObjectType.AUDIO, "audio/mp4"),
    "aac": (ObjectType.AUDIO, "audio/aac"),
    "flac": (ObjectType.AUDIO, "audio/flac"),
    "mp4": (ObjectType.VIDEO, "video/mp4"),
    "mov": (ObjectType.VIDEO, "video/quicktime"),
    "avi": (ObjectType.VIDEO, "video/x-msvideo"),
    "wmv": (ObjectType.VIDEO, "video/x-ms-wmv"),
    "mkv": (ObjectType.VIDEO, "video/x-matroska"),
    "html": (ObjectType.WEB, "text/html"),
    "htm": (ObjectType.WEB, "text/html"),
    "zip": (ObjectType.ARCHIVE, "application/zip"),
    "tar": (ObjectType.ARCHIVE, "application/x-tar"),
    "gz": (ObjectType.ARCHIVE, "application/gzip"),
    "gzip": (ObjectType.ARCHIVE, "application/gzip"),
    "tgz": (ObjectType.ARCHIVE, "application/gzip"),
    "log": (ObjectType.LOG, "text/plain"),
    "sql": (ObjectType.SOURCE_CODE, "application/sql"),
    "py": (ObjectType.SOURCE_CODE, "text/x-python"),
    "java": (ObjectType.SOURCE_CODE, "text/x-java-source"),
    "js": (ObjectType.SOURCE_CODE, "text/javascript"),
}

GLOB_CHARS: FrozenSet[str] = frozenset("*?[")

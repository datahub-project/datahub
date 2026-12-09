from typing import List, Optional

from wcmatch import pathlib

from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.constants import (
    GLOB_CHARS,
)

SAMPLING_WARNING = (
    "an unstructured path_spec catalogs at most max_objects files per folder; "
    "when a folder holds more, sampling decides which, so an included file can "
    "still be left out. Run `probe run datasets` to see the files it picks."
)
UNSTRUCTURED_CONTAINER_WARNING = (
    "the bucket and folders above an unstructured path_spec's folder are emitted "
    "only as the containers of files cataloged beneath them"
)


def _parts(uri: str) -> List[str]:
    return uri.rstrip("/").split("/")


def _segment_matches(path_parts: List[str], glob_parts: List[str]) -> bool:
    # `*` stands for a folder name and may match a hidden one; the hidden-path
    # rule is applied separately, as ingestion does.
    return pathlib.PurePath("/".join(path_parts)).globmatch(
        "/".join(glob_parts), flags=pathlib.DOTGLOB
    )


def _names_one_file_per_folder(spec: PathSpec) -> bool:
    # e.g. s3://bucket/*/report.pdf: ingestion only looks that file up.
    return not spec.include.endswith("/") and any(
        char in spec.include for char in GLOB_CHARS
    )


def unstructured_file_reason(spec: PathSpec, uri: str) -> Optional[str]:
    """None: ingestion catalogs this file, subject to sampling. "": the spec does
    not reach it. Otherwise the field that drops it."""
    glob_parts = _parts(spec.include)
    path_parts = _parts(uri)
    if not spec.include.endswith("/") and _segment_matches(path_parts, glob_parts):
        return spec.folder_rejection_reason(uri)
    if _names_one_file_per_folder(spec):
        return ""
    if len(path_parts) <= len(glob_parts) or not _segment_matches(
        path_parts[: len(glob_parts)], glob_parts
    ):
        return ""
    if len(path_parts) - len(glob_parts) - 1 > spec.unstructured.max_depth:
        return "unstructured.max_depth"
    return spec.folder_rejection_reason(uri)


def unstructured_folder_reason(spec: PathSpec, folder: str) -> Optional[str]:
    """None: the folder is emitted as a container. "": the spec does not reach it.
    Otherwise the field that drops it."""
    glob_parts = _parts(spec.include)
    if _names_one_file_per_folder(spec):
        glob_parts = glob_parts[:-1]
    path_parts = _parts(folder)
    if len(path_parts) < len(glob_parts):
        return (
            ""
            if not _segment_matches(path_parts, glob_parts[: len(path_parts)])
            else None
        )
    if not _segment_matches(path_parts[: len(glob_parts)], glob_parts):
        return ""
    if len(path_parts) - len(glob_parts) > spec.unstructured.max_depth:
        return "unstructured.max_depth"
    return spec.folder_rejection_reason(folder)

from typing import List, Optional

from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.constants import (
    WILDCARD,
)
from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    segment_matches,
)
from datahub.ingestion.source.data_lake_common.unstructured.ingest import (
    with_literal_excludes,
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
    # Segment by segment, as ingestion resolves wildcards; a hidden folder can
    # match `*` here and is judged by the hidden-path rule afterwards.
    return len(path_parts) == len(glob_parts) and all(
        segment_matches(part, glob)
        for part, glob in zip(path_parts, glob_parts, strict=True)
    )


def is_named_file(spec: PathSpec, uri: str) -> bool:
    """Whether the include names this file itself, so ingestion catalogs it
    without listing or sampling its folder."""
    return not spec.unstructured_include.endswith("/") and _segment_matches(
        _parts(uri), _parts(spec.unstructured_include)
    )


def _hidden_reason(spec: PathSpec, folder: str) -> Optional[str]:
    # Every file beneath a hidden folder fails the hidden-path rule, so the
    # folder is never emitted as a container.
    if spec.is_path_hidden(folder) and not spec.include_hidden_folders:
        return "include_hidden_folders"
    return None


def _names_one_file_per_folder(spec: PathSpec) -> bool:
    # e.g. s3://bucket/*/report.pdf: ingestion only looks that file up.
    return (
        not spec.unstructured_include.endswith("/")
        and WILDCARD in spec.unstructured_include
    )


def unstructured_file_reason(spec: PathSpec, uri: str) -> Optional[str]:
    """None: ingestion catalogs this file, subject to sampling. "": the spec does
    not reach it. Otherwise the field that drops it."""
    glob_parts = _parts(spec.unstructured_include)
    path_parts = _parts(uri)
    if is_named_file(spec, uri):
        return with_literal_excludes(spec).folder_rejection_reason(uri)
    if _names_one_file_per_folder(spec):
        return ""
    if len(path_parts) <= len(glob_parts) or not _segment_matches(
        path_parts[: len(glob_parts)], glob_parts
    ):
        return ""
    if len(path_parts) - len(glob_parts) - 1 > spec.unstructured.max_depth:
        return "unstructured.max_depth"
    return with_literal_excludes(spec).folder_rejection_reason(uri)


def unstructured_folder_reason(spec: PathSpec, folder: str) -> Optional[str]:
    """None: the folder is emitted as a container. "": the spec does not reach it.
    Otherwise the field that drops it."""
    glob_parts = _parts(spec.unstructured_include)
    path_parts = _parts(folder)
    if _names_one_file_per_folder(spec):
        # Only the named file is cataloged, so only its parent folders are
        # emitted, never folders beneath them.
        parents = glob_parts[:-1]
        if len(path_parts) > len(parents):
            return ""
        if not _segment_matches(path_parts, parents[: len(path_parts)]):
            return ""
        return _hidden_reason(spec, folder)
    if len(path_parts) < len(glob_parts):
        if not _segment_matches(path_parts, glob_parts[: len(path_parts)]):
            return ""
        return _hidden_reason(spec, folder)
    if not _segment_matches(path_parts[: len(glob_parts)], glob_parts):
        return ""
    if len(path_parts) - len(glob_parts) > spec.unstructured.max_depth:
        return "unstructured.max_depth"
    return with_literal_excludes(spec).folder_rejection_reason(folder)

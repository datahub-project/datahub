import fnmatch
import io
import re
from datetime import datetime
from typing import List, Optional

from pydantic import BaseModel, ConfigDict

from datahub.ingestion.source.common.object_store_files import has_glob_characters
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.schema_inference.base import SchemaInferenceBase
from datahub.ingestion.source.unity.proxy_types import VolumeFile
from datahub.metadata.schema_classes import SchemaFieldClass
from datahub.utilities.str_enum import StrEnum

_COMPRESSION_SUFFIXES = (".gz", ".bz2", ".zst", ".snappy", ".lz4", ".zip")


def spec_may_hold(spec: PathSpec, directory: str) -> bool:
    """Whether files this spec admits can sit at or under `directory`.

    PathSpec.dir_allowed is not used: it rejects a volume root when the
    include ends in `{table}` or when tables_filter_pattern rejects its
    placeholder table name, which would skip the whole volume."""
    globs = re.sub(r"\{[^}]+\}", "*", spec.include).split("/")
    # An include ending in {table} or ** admits files at any depth below it.
    open_ended = spec.include.endswith(("{table}", "**"))
    parts = directory.rstrip("/").split("/")
    for i, part in enumerate(parts):
        if i >= len(globs):
            return open_ended
        if globs[i] == "**":
            return True
        if i == len(globs) - 1 and not open_ended:
            # The last segment names files, not directories.
            return False
        if not fnmatch.fnmatchcase(part, globs[i]):
            return False
    return True


# A child name no exclude glob names on purpose, so an exclude that matches it
# matches whatever file sits there.
_EXCLUDE_PROBE = "\x00"


def is_glob_path(path: str) -> bool:
    """Spark reads may name globs, which the Files API takes literally. Brace
    alternation counts too: one segment of it names several folders."""
    return has_glob_characters(path) or "{" in path


def lineage_path_is_file(path: str) -> bool:
    """Best guess at whether a lineage path names a file, for when the Files
    API cannot say. Errs towards a file, which drops the upstream, over a
    folder, which could point it at a dataset that was never emitted: a last
    segment with a non-numeric extension is a file, so `2025.01` stays a
    folder. Depth adds nothing: spec_may_hold already rejects paths at a
    fixed-depth include's file level."""
    stem, dot, extension = path.rstrip("/").rsplit("/", 1)[-1].rpartition(".")
    return bool(dot and stem) and not extension.isdigit()


def spec_skips_folder(spec: PathSpec, directory: str) -> bool:
    """Whether the spec rejects every file at or below `directory`, so listing it
    is wasted. `exclude` globs match whole file paths, so a glob that matches the
    folder alone (`/Volumes/c/s/v/*`) still admits the files inside it."""
    if spec.folder_rejection_reason(directory) == "include_hidden_folders":
        # Hidden-ness is checked on every path component, files included.
        return True
    base = directory.rstrip("/")
    return all(
        spec.folder_rejection_reason(f"{base}/{child}") == "exclude"
        for child in (_EXCLUDE_PROBE, f"{_EXCLUDE_PROBE}/{_EXCLUDE_PROBE}")
    )


class VolumeFileFormat(StrEnum):
    PARQUET = "parquet"
    CSV = "csv"
    TSV = "tsv"
    JSON = "json"
    JSONL = "jsonl"
    AVRO = "avro"


def volume_file_format(path: str) -> Optional[VolumeFileFormat]:
    """The format named by the file's extension. Compressed files return None:
    the inferrers read raw bytes and would misread them."""
    name = path.rsplit("/", 1)[-1].lower()
    if name.endswith(_COMPRESSION_SUFFIXES) or "." not in name:
        return None
    extension = name.rsplit(".", 1)[-1]
    try:
        return VolumeFileFormat(extension)
    except ValueError:
        return None


def volume_schema_inferrer(
    file_format: VolumeFileFormat, max_rows: int
) -> SchemaInferenceBase:
    # Imported here because each inferrer needs the databricks-volume-schemas
    # extra; an ImportError tells the caller that extra is missing.
    if file_format == VolumeFileFormat.PARQUET:
        from datahub.ingestion.source.schema_inference.parquet import ParquetInferrer

        return ParquetInferrer()
    if file_format == VolumeFileFormat.CSV:
        from datahub.ingestion.source.schema_inference.csv_tsv import CsvInferrer

        return CsvInferrer(max_rows=max_rows)
    if file_format == VolumeFileFormat.TSV:
        from datahub.ingestion.source.schema_inference.csv_tsv import TsvInferrer

        return TsvInferrer(max_rows=max_rows)
    if file_format == VolumeFileFormat.AVRO:
        from datahub.ingestion.source.schema_inference.avro import AvroInferrer

        return AvroInferrer()
    from datahub.ingestion.source.schema_inference.json import JsonInferrer

    return JsonInferrer(max_rows=max_rows, format=str(file_format))


def infer_volume_file_schema(
    inferrer: SchemaInferenceBase, contents: bytes
) -> List[SchemaFieldClass]:
    return inferrer.infer_schema(io.BytesIO(contents))


class VolumeDataset(BaseModel):
    """The files under one `{table}` folder of a volume path spec."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    path: str
    num_files: int = 0
    total_size: int = 0
    last_modified: Optional[datetime] = None
    # The most recently modified file in a format the schema inferrers read.
    sample_file: Optional[VolumeFile] = None
    sample_format: Optional[VolumeFileFormat] = None

    def add(self, volume_file: VolumeFile) -> None:
        self.num_files += 1
        self.total_size += volume_file.size or 0
        modified = volume_file.last_modified
        if modified is not None and (
            self.last_modified is None or modified > self.last_modified
        ):
            self.last_modified = modified
        file_format = volume_file_format(volume_file.path)
        if file_format is not None and _newer(volume_file, self.sample_file):
            self.sample_file = volume_file
            self.sample_format = file_format


def _newer(candidate: VolumeFile, current: Optional[VolumeFile]) -> bool:
    if current is None:
        return True
    if candidate.last_modified is None:
        return False
    return (
        current.last_modified is None or candidate.last_modified > current.last_modified
    )


def _glob_names_uningested_files(spec: PathSpec, name: str) -> bool:
    """Whether a last segment such as `*.txt` or `*.{txt,log}` names only
    files the spec skips, by its extension and the include's."""
    if not lineage_path_is_file(name):
        return False
    extension = name.rpartition(".")[2].lower()
    include_name = spec.include.rstrip("/").rsplit("/", 1)[-1]
    include_extension = (
        re.sub(r"\{[^}]+\}", "*", include_name.rpartition(".")[2])
        if "." in include_name
        else "*"
    )
    if not is_glob_path(extension):
        file_type = spec.resolve_format_extension(name).lstrip(".")
        return file_type not in spec.file_types or not fnmatch.fnmatchcase(
            extension, include_extension
        )
    braces = re.fullmatch(r"\{([^{}]*)\}", extension)
    alternatives = braces.group(1).split(",") if braces else [extension]
    return not any(
        fnmatch.fnmatchcase(file_type, alternative)
        and fnmatch.fnmatchcase(file_type, include_extension)
        for file_type in spec.file_types
        for alternative in alternatives
    )


def glob_table_path(spec: PathSpec, path: str) -> Optional[str]:
    """The table a glob read covers: that of the folder above its first glob
    segment, which must sit at or below the table folder. A glob naming only
    files the spec does not ingest (`*.txt`) covers none."""
    parts = path.split("/")
    first_glob = next(
        (i for i, part in enumerate(parts) if is_glob_path(part)), len(parts)
    )
    if _glob_names_uningested_files(spec, parts[-1]):
        return None
    folder = "/".join(parts[:first_glob])
    # Written as read, the glob's own folders still meet excludes and the
    # hidden-folder rule: a wildcard in a pattern matches one in the path.
    globbed_folder = "/".join(parts[:-1] if lineage_path_is_file(parts[-1]) else parts)
    if (
        not spec_may_hold(spec, folder)
        or spec_skips_folder(spec, folder)
        or spec_skips_folder(spec, globbed_folder)
    ):
        return None
    table_path = spec.fold_dir_to_table(folder).table_path
    if table_path is None or len(table_path.split("/")) > first_glob:
        return None
    return table_path

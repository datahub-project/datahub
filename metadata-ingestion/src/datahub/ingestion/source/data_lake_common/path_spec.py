import datetime
import functools
import logging
import os
import re
from enum import Enum
from typing import Dict, List, NamedTuple, Optional, Tuple, Union

import parse
from cached_property import cached_property
from pydantic import ConfigDict, field_validator, model_validator
from pydantic.fields import Field
from wcmatch import glob, pathlib

from datahub.configuration.common import AllowDenyPattern, ConfigModel, HiddenFromDocs
from datahub.ingestion.source.aws.s3_util import is_s3_uri
from datahub.ingestion.source.azure.abs_utils import is_abs_uri
from datahub.ingestion.source.data_lake_common.unstructured.config import (
    UnstructuredConfig,
)
from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    documents_include,
    names_tables,
    validate_corpus_include,
)
from datahub.ingestion.source.data_lake_common.zip_utils import (
    DEFAULT_MAX_ZIP_ENTRY_SIZE,
)
from datahub.ingestion.source.gcs.gcs_utils import is_gcs_uri

# hide annoying debug errors from py4j
logging.getLogger("py4j").setLevel(logging.ERROR)
logger: logging.Logger = logging.getLogger(__name__)

SUPPORTED_FILE_TYPES: List[str] = [
    "csv",
    "tsv",
    "json",
    "jsonl",
    "parquet",
    "avro",
]

# gz and bz2 come from the smart_open library (streamed, transparent decompression).
# zip is read with zipfile; only the archive's first supported member is used.
SUPPORTED_COMPRESSIONS: List[str] = [
    "gz",
    "bz2",
    # We have a monkeypatch on smart_open that aliases .gzip to .gz.
    "gzip",
    "zip",
]

java_to_python_mapping = {
    "yyyy": "Y",
    "MM": "m",
    "dd": "d",
    "HH": "H",
    "mm": "M",
    "ss": "S",
}


class DirFoldResult(NamedTuple):
    """Outcome of folding a directory prefix to a spec's ``{table}`` boundary.

    ``table_path`` is the folded dataset path, or ``None`` when this spec does not
    cover the prefix at all. ``denied`` means the prefix *does* lie under the spec
    but the user's ``exclude`` or ``tables_filter_pattern`` rejects it — callers
    must then emit nothing rather than trying another spec or falling back to the
    raw path, otherwise an explicit denial gets silently overridden.
    """

    table_path: Optional[str] = None
    denied: bool = False


_NO_FOLD = DirFoldResult()
_FOLD_DENIED = DirFoldResult(denied=True)


class SortKeyType(Enum):
    STRING = "STRING"
    INTEGER = "INTEGER"
    FLOAT = "FLOAT"
    DATETIME = "DATETIME"
    DATE = "DATE"

    def __str__(self):
        return self.value


class SortKey(ConfigModel):
    key: str = Field(
        description="The key to sort on. This can be a compound key based on the path_spec variables."
    )
    type: SortKeyType = Field(
        default=SortKeyType.STRING,
        description="The date format to use when sorting. This is used to parse the date from the key. The format should follow the java [SimpleDateFormat](https://docs.oracle.com/javase/8/docs/api/java/text/SimpleDateFormat.html) format.",
    )

    date_format: Optional[str] = Field(
        default=None,
        description="The date format to use when sorting. This is used to parse the date from the key. The format should follow the java [SimpleDateFormat](https://docs.oracle.com/javase/8/docs/api/java/text/SimpleDateFormat.html) format.",
    )

    @field_validator("date_format", mode="before")
    @classmethod
    def convert_date_format_to_python_format(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        else:
            for java_format, python_format in java_to_python_mapping.items():
                v = v.replace(java_format, f"%{python_format}")
        return v


class FolderTraversalMethod(Enum):
    ALL = "ALL"
    MIN_MAX = "MIN_MAX"
    MAX = "MAX"


# glob.compile(...) uses the same wcmatch internals as PurePath.globmatch, so results
# match as long as the subject path is normalized the same way (see
# PathSpec._globmatch).
@functools.lru_cache(maxsize=1024)
def _compile_globs(patterns: Tuple[str, ...]) -> "glob.WcMatcher":
    return glob.compile(list(patterns), flags=glob.GLOBSTAR)


class PathSpec(ConfigModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    include: str = Field(
        description="Path to table. Name variable `{table}` is used to mark the folder with dataset. In absence of `{table}`, file level dataset will be created. Check below examples for more details.",
    )
    exclude: Optional[List[str]] = Field(
        [],
        description="list of paths in glob pattern which will be excluded while scanning for the datasets",
    )
    file_types: List[str] = Field(
        SUPPORTED_FILE_TYPES,
        description="Files with extenstions specified here (subset of default value) only will be scanned to create dataset. Other files will be omitted.",
    )

    default_extension: Optional[str] = Field(
        None,
        description="Assume this file type for files where the format cannot be inferred from the file name. This includes files with no extension and files whose apparent extension (the part after the last dot) is not a recognised format (which can happen for file names whose stem contains dots, e.g. ``foo.bar.baz-<hash>.gz``). If unset, such files are skipped.",
    )

    table_name: Optional[str] = Field(
        None,
        description="Display name of the dataset.Combination of named variables from include path and strings",
    )

    # This is not used yet, but will be used in the future to sort the partitions
    sort_key: HiddenFromDocs[Optional[SortKey]] = Field(
        None,
        description="Sort key to use when sorting the partitions. This is useful when the partitions are not sorted in the order of the data. The key can be a compound key based on the path_spec variables.",
    )

    extension_map: Dict[str, str] = Field(
        default={},
        description="Map non-standard file extensions to a supported type. Keys are the custom "
        "extensions (without leading dot, e.g. 'js'), values must be one of "
        f'{SUPPORTED_FILE_TYPES} (e.g. \'json\'). Example: {{"js": "json"}} treats .js files as JSON, '
        "including inside .gz, .bz2 and .zip archives.",
    )

    enable_compression: bool = Field(
        True,
        description="Enable or disable processing compressed files. Supported formats: .gz, .bz2, and .zip. "
        "For .zip archives, only the first file with a supported extension is read; archives containing "
        "multiple files will emit a warning and process only the first matching entry.",
    )

    max_zip_entry_size: int = Field(
        DEFAULT_MAX_ZIP_ENTRY_SIZE,
        ge=1,
        description="Maximum uncompressed size (in bytes) of a single entry read from a .zip archive. "
        "Protects against zip-bomb archives that expand to far more than their compressed size and "
        "could exhaust worker memory. Entries larger than this are skipped with a warning. "
        "Defaults to 512 MiB.",
    )

    sample_files: bool = Field(
        True,
        description="Not listing all the files but only taking a handful amount of sample file to infer the schema. File count and file size calculation will be disabled. This can affect performance significantly if enabled",
    )

    allow_double_stars: bool = Field(
        False,
        description="Allow double stars in the include path. This can affect performance significantly if enabled",
    )

    autodetect_partitions: bool = Field(
        True,
        description="Autodetect partition(s) from the path. If set to true, it will autodetect partition key/value if the folder format is {partition_key}={partition_value} for example `year=2024`",
    )

    traversal_method: FolderTraversalMethod = Field(
        FolderTraversalMethod.MAX,
        description="Method to traverse the folder. ALL: Traverse all the folders, MIN_MAX: Traverse the folders by finding min and max value, MAX: Traverse the folder with max value",
    )

    include_hidden_folders: bool = Field(
        False,
        description="Include hidden folders in the traversal (folders starting with . or _",
    )

    tables_filter_pattern: AllowDenyPattern = Field(
        AllowDenyPattern.allow_all(),
        description="The tables_filter_pattern configuration field uses regular expressions to filter the tables part of the Pathspec for ingestion, allowing fine-grained control over which tables are included or excluded based on specified patterns. The default setting allows all tables.",
    )

    unstructured: UnstructuredConfig = Field(
        default_factory=UnstructuredConfig,
        description="Also catalog documents (PDFs, Word files, images and other files "
        "that are not tables) as File datasets, inside folder containers that carry "
        "folder statistics. When `include` names tables (e.g. `{table}/*.*`), files of a "
        "`file_types` format stay tables and every other file under the folder before "
        "`{table}` becomes a File dataset. When `include` names a folder (ending in `/`) "
        "or one file, every file there is a File dataset.",
    )
    emit_folders_only: bool = Field(
        False,
        description="If set, this path_spec emits each matching storage folder as a DataHub "
        "Container and creates no dataset entities. Folder depth is set by the number of "
        "wildcard levels in `include` (e.g. `.../*/` one level deep, `.../*/*/` two levels). "
        "`exclude` and `include_hidden_folders` still apply to the folder walk; file/dataset "
        "fields (`file_types`, `default_extension`, `table_name`, `tables_filter_pattern`, "
        "`extension_map`) are "
        "rejected since no datasets are produced. `include` must end at a folder and must not "
        "contain `{table}` or `**`.",
    )

    def is_path_hidden(self, path: str) -> bool:
        # Split the path into directories and filename
        dirs, filename = os.path.split(path)

        # Check the filename
        if filename.startswith(".") or filename.startswith("_"):
            return True

        # Check each directory in the path
        for dir in dirs.split(os.sep):
            if dir.startswith(".") or dir.startswith("_"):
                return True

        return False

    def rejection_reason(self, path: str, ignore_ext: bool = False) -> Optional[str]:
        """The field of this path_spec that drops `path`, or None when it is kept.

        `allowed` is defined as this returning None, so the probe's explanation of
        a verdict and ingestion's verdict cannot disagree.
        """
        if self.is_path_hidden(path) and not self.include_hidden_folders:
            return "include_hidden_folders"

        if not self._globmatch(self._include_matcher, path):
            return "include"

        if self._exclude_matcher is not None and self._globmatch(
            self._exclude_matcher, path
        ):
            return "exclude"

        table_name, _ = self.extract_table_name_and_path(path)
        if not self.tables_filter_pattern.allowed(table_name):
            return "tables_filter_pattern"

        if ignore_ext:
            return None

        # A glob like ``*`` with no explicit extension matches any file type.
        if os.path.splitext(path)[1].strip(".").lower() == "*":
            return None

        return self._format_rejection_reason(path)

    def _format_rejection_reason(self, path: str) -> Optional[str]:
        """The field that rejects `path` by its format, or None for a table file."""
        fmt = self._recognised_format(path)
        if fmt is not None:
            # A recognised format: keep it only if this path_spec wants it.
            return "file_types" if fmt not in self.file_types else None
        if self.default_extension is None:
            # No real format extension (empty, or a fake one from a dotted stem
            # like ``foo.bar.baz-<hash>``) and no default to fall back on.
            return "default_extension"
        if self._is_disabled_compression(path):
            # A compression suffix while ``enable_compression`` is off: the file
            # can't be read as its inner format, so the ``default_extension``
            # fallback must not admit it.
            return "enable_compression"
        return None

    @property
    def ingests_tables(self) -> bool:
        return not self.unstructured.enabled or names_tables(self.include)

    @property
    def unstructured_include(self) -> str:
        return documents_include(self.include)

    def is_table_file(self, path: str) -> bool:
        """Whether table ingestion, not unstructured ingestion, owns this file:
        the spec names tables and the file is of a table format."""
        return self.ingests_tables and self._format_rejection_reason(path) is None

    def allowed(self, path: str, ignore_ext: bool = False) -> bool:
        return self.rejection_reason(path, ignore_ext=ignore_ext) is None

    def _is_disabled_compression(self, path: str) -> bool:
        """True if ``path`` ends in a compression suffix but compression is disabled.

        Such a file cannot be decompressed to read its inner format, so it must not
        be admitted via the ``default_extension`` fallback in ``allowed()``.
        """
        if self.enable_compression:
            return False
        return os.path.splitext(path)[1].strip(".").lower() in SUPPORTED_COMPRESSIONS

    def _recognised_format(self, path: str) -> Optional[str]:
        """Return the file's format from its name (compression stripped), or None.

        ``os.path.splitext`` / ``pathlib.suffix`` are purely lexical (everything
        after the last dot), so file names whose stem contains dots (e.g.
        ``foo.bar.baz-<hash>.gz``) produce a fake extension that is not a real file
        format. We only return an extension if it matches one of the supported file
        types; a compression suffix (e.g. ``.gz``) is stripped first so the inner
        format is checked. This is the single rule shared by ``allowed()`` (file
        selection) and ``resolve_format_extension()`` (parser selection), so the two
        cannot drift.
        """
        ext = os.path.splitext(path)[1].strip(".").lower()
        if self.enable_compression and ext in SUPPORTED_COMPRESSIONS:
            ext = os.path.splitext(os.path.splitext(path)[0])[1].strip(".").lower()
        ext = self.extension_map.get(ext, ext)
        return ext if ext in SUPPORTED_FILE_TYPES else None

    def resolve_extension(self, ext: str) -> str:
        """Map a leading-dot suffix through ``extension_map`` (``.js`` -> ``.json``)."""
        mapped = self.extension_map.get(ext.lstrip(".").lower())
        return f".{mapped}" if mapped else ext

    @property
    def zip_member_types(self) -> List[str]:
        """Member suffixes to look for inside a .zip: ``file_types`` plus mapped extensions."""
        return self.file_types + [
            ext
            for ext, target in self.extension_map.items()
            if target in self.file_types
        ]

    def resolve_format_extension(self, path: str) -> str:
        """Resolve the format extension (e.g. ``.json``) for a file name.

        Returns the recognised format from the file name, falling back to
        ``default_extension`` when the name has no recognised format, and ``""``
        when neither is available so no inferrer is selected. Shared with
        ``allowed()`` via ``_recognised_format`` so file selection and schema
        inference agree on the format.

        Behaviour:

        * ``data.json``            -> ``.json``
        * ``data.json.gz``         -> ``.json`` (compression stripped, inner kept)
        * ``data.parquet.gz``      -> ``.parquet``
        * ``data.gz``              -> ``default_extension`` if set, else ``""``
        * ``data`` (no extension)  -> ``default_extension`` if set, else ``""``
        * ``foo.bar.baz-<hash>.gz`` -> ``default_extension`` (was ``.baz-<hash>``)
        * ``foo.bar.baz-<hash>``    -> ``default_extension`` (was ``.baz-<hash>``)
        """
        fmt = self._recognised_format(path) or self.default_extension
        return f".{fmt.lower()}" if fmt else ""

    def dir_allowed(self, path: str) -> bool:
        if not path.endswith("/"):
            path += "/"

        if self.glob_include.endswith("**"):
            return self.allowed(path, ignore_ext=True)

        path_slash = path.count("/")
        glob_slash = self.glob_include.count("/")
        if path_slash > glob_slash:
            return False

        # We need to remove the extra slashes from the glob include other wise it would keep the part after the last slash
        # which wouldn't match to the dir path
        slash_to_remove_from_glob = (glob_slash - path_slash) + 1

        # glob_include = self.glob_include.rsplit("/", 1)[0]
        glob_include = self.glob_include

        for _ in range(slash_to_remove_from_glob):
            glob_include = glob_include.rsplit("/", 1)[0]

        if not pathlib.PurePath(path).globmatch(glob_include, flags=pathlib.GLOBSTAR):
            return False
        if self.exclude:
            for exclude_path in self.exclude:
                if pathlib.PurePath(path.rstrip("/")).globmatch(
                    exclude_path.rstrip("/"), flags=pathlib.GLOBSTAR
                ):
                    return False

        table_name, _ = self.extract_table_name_and_path(
            path + self.get_remaining_glob_include(path)
        )
        if not self.tables_filter_pattern.allowed(table_name):
            return False
        # logger.debug(f"{path} is passed table name check")

        return True

    def folder_rejection_reason(self, path: str) -> Optional[str]:
        """As rejection_reason, for folders-only traversal (see folder_allowed)."""
        if self.is_path_hidden(path) and not self.include_hidden_folders:
            return "include_hidden_folders"
        if self.exclude:
            candidate = path.rstrip("/")
            for exclude_path in self.exclude:
                if pathlib.PurePath(candidate).globmatch(
                    exclude_path.rstrip("/"), flags=pathlib.GLOBSTAR
                ):
                    return "exclude"
        return None

    def folder_allowed(self, path: str) -> bool:
        """Filter for folders-only traversal. Applies the folder-relevant rules —
        hidden-folder skipping and `exclude` — but not the file-extension or table-name
        checks in `allowed`/`dir_allowed`, since folders-only produces no files or datasets.
        `is_path_hidden` inspects every path component and `exclude` globs match the full
        path, so filtering a resolved leaf also drops hidden/excluded ancestors."""
        return self.folder_rejection_reason(path) is None

    def fold_dir_to_table(self, path: str) -> DirFoldResult:
        """Fold a directory prefix up to this spec's ``{table}`` component.

        A directory prefix does not satisfy the file-oriented `allowed()` check, so
        the boundary is first located structurally, then resolved through the same
        parse that `allowed()` and `extract_table_name_and_path()` use. Going through
        that parse is what keeps the folded dataset path and the table name identical
        to the ones file mode produces, even when `{table}` covers only part of a path
        segment (`tbl_{table}`) or `table_name` composes several variables.
        """
        if "{table}" not in self.include:
            return _NO_FOLD
        parts = path.rstrip("/").split("/")
        if len(parts) <= self.table_depth:
            return _NO_FOLD
        table_prefix = "/".join(parts[: self.table_depth + 1])
        table_glob = "/".join(self.glob_include.split("/")[: self.table_depth + 1])
        if not pathlib.PurePath(table_prefix).globmatch(
            table_glob, flags=pathlib.GLOBSTAR
        ):
            return _NO_FOLD
        # Hidden folders never become datasets, matching `allowed`/`folder_allowed`.
        if self.is_path_hidden(table_prefix) and not self.include_hidden_folders:
            return _NO_FOLD
        if self._dir_excluded(path, table_prefix):
            return _FOLD_DENIED

        # Rebuild a synthetic file path that satisfies this spec's glob so the
        # spec's own parse can extract `{table}`. Same trick as `dir_allowed`.
        probe_path = table_prefix + "/" + self.get_remaining_glob_include(table_prefix)
        if self.get_named_vars(probe_path) is None:
            return _NO_FOLD
        table_name, table_path = self.extract_table_name_and_path(probe_path)
        if not self.tables_filter_pattern.allowed(table_name):
            return _FOLD_DENIED
        return DirFoldResult(table_path=table_path)

    def _dir_excluded(self, path: str, table_prefix: str) -> bool:
        """Whether `exclude` rejects this directory prefix.

        Excludes are matched against the original input path, because folding to
        `table_prefix` strips the very segments a `**` suffix needs to match. That
        alone misses the table root itself — `s3://lake/internal` does not glob-match
        `s3://lake/internal/**` — so a `/**` suffix is also tested against the root.
        """
        for exclude_path in self.exclude or []:
            excl = exclude_path.rstrip("/")
            if pathlib.PurePath(path.rstrip("/")).globmatch(
                excl, flags=pathlib.GLOBSTAR
            ):
                return True
            if excl.endswith("/**") and pathlib.PurePath(table_prefix).globmatch(
                excl[: -len("/**")], flags=pathlib.GLOBSTAR
            ):
                return True
        return False

    @classmethod
    def get_parsable_include(cls, include: str) -> str:
        parsable_include = include
        if parsable_include.endswith("/{table}/**"):
            # Remove the last two characters to make it parsable if it ends with {table}/** which marks autodetect partition
            parsable_include = parsable_include[:-2]

        # Replace all * with {folder[i]} to make it parsable
        for i in range(parsable_include.count("*")):
            parsable_include = parsable_include.replace("*", f"{{folder[{i}]}}", 1)
        return parsable_include

    def get_named_vars(self, path: str) -> Union[None, parse.Result, parse.Match]:
        if self.include.endswith("{table}/**"):
            # If we have a partial path with ** at the end, we need to truncate the path to parse correctly
            # parse needs to have exact number of folders to parse correctly and in case of ** we don't know the number of folders
            # so we need to truncate the path to the last folder before ** to parse and get named vars correctly
            splits = len(self.include[: self.include.find("{table}/")].split("/"))
            path = "/".join(path.split("/", splits)[:-1]) + "/"

        return self.compiled_include.parse(path)

    def get_folder_named_vars(
        self, path: str
    ) -> Union[None, parse.Result, parse.Match]:
        return self.compiled_folder_include.parse(path)

    @model_validator(mode="after")
    def validate_path_spec_comprehensive(self):
        """
        Comprehensive model validator that handles multiple interdependent validations.

        Consolidates related validation logic to avoid order dependencies between multiple
        model validators and ensures reliable cross-field validation. This approach is
        preferred over multiple separate validators when:

        1. Validations depend on multiple fields (e.g., sample_files depends on include)
        2. One validation modifies a field that another validation checks
        3. Field validators can't reliably access other field values or defaults
        4. Order of execution between validators is important but undefined

        By combining related validations, we ensure they execute in the correct sequence
        and have access to all field values after Pydantic has processed defaults.
        """
        if self.unstructured.enabled:
            self._validate_unstructured()
            if not self.ingests_tables:
                return self

        # Folders-only path specs catalog storage paths; they have no dataset/table
        # concept, and depth must be explicit wildcard levels (not recursive **).
        if self.emit_folders_only:
            self._validate_folders_only()
            return self

        # Handle autodetect_partitions logic first
        if self.autodetect_partitions:
            include = self.include
            if include.endswith("/"):
                include = include[:-1]
            if include.endswith("{table}"):
                self.include = include + "/**"
                # Allow double stars when we add them for autodetect_partitions
                self.allow_double_stars = True

        # Handle table_name logic
        if self.table_name is None and "{table}" in self.include:
            self.table_name = "{table}"
        elif self.table_name is not None:
            parsable_include = PathSpec.get_parsable_include(self.include)
            compiled_include = parse.compile(parsable_include)
            if not all(
                x in compiled_include.named_fields
                for x in parse.compile(self.table_name).named_fields
            ):
                raise ValueError(
                    f"Not all named variables used in path_spec.table_name {self.table_name} are specified in path_spec.include {self.include}"
                )

        # Handle sample_files logic - turn off sampling for non-cloud URIs
        is_s3 = is_s3_uri(self.include)
        is_gcs = is_gcs_uri(self.include)
        is_abs = is_abs_uri(self.include)
        if not is_s3 and not is_gcs and not is_abs:
            # Sampling only makes sense on s3 and gcs currently
            self.sample_files = False

        # Validate double stars
        if "**" in self.include and not self.allow_double_stars:
            raise ValueError("path_spec.include cannot contain '**'")

        # Validate file extension
        include_ext = os.path.splitext(self.include)[1].strip(".")
        if not include_ext:
            include_ext = (
                "*"  # if no extension is provided, we assume all files are allowed
            )
        if (
            include_ext not in self.file_types
            and include_ext not in ["*", ""]
            and not self.default_extension
            and include_ext not in SUPPORTED_COMPRESSIONS
            and include_ext.lower() not in self.extension_map
        ):
            raise ValueError(
                f"file type specified ({include_ext}) in path_spec.include is not in specified file "
                f'types. Please select one from {self.file_types} or specify ".*" to allow all types'
            )
        mapped_ext = self.extension_map.get(include_ext.lower())
        if mapped_ext is not None and mapped_ext not in self.file_types:
            raise ValueError(
                f"path_spec.include ends in .{include_ext}, which extension_map reads as "
                f"{mapped_ext}, but {mapped_ext} is not in file_types {self.file_types}"
            )

        return self

    def _validate_folders_only(self) -> None:
        if "{table}" in self.include:
            raise ValueError(
                "path_spec.include cannot contain '{table}' when "
                "emit_folders_only is set"
            )
        if "**" in self.include:
            raise ValueError(
                "path_spec.include cannot contain '**' when "
                "emit_folders_only is set; use explicit '*' levels to set depth"
            )
        # File/dataset-selection fields have no effect in folders-only mode. Reject
        # them explicitly rather than silently ignoring a value the user set.
        # (exclude and include_hidden_folders DO apply and are handled in the walk.)
        if self.table_name is not None:
            raise ValueError(
                "path_spec.table_name is not applicable when emit_folders_only is set"
            )
        if self.default_extension is not None:
            raise ValueError(
                "path_spec.default_extension is not applicable when "
                "emit_folders_only is set"
            )
        if self.file_types != SUPPORTED_FILE_TYPES:
            raise ValueError(
                "path_spec.file_types is not applicable when emit_folders_only is set"
            )
        if self.extension_map:
            raise ValueError(
                "path_spec.extension_map is not applicable when emit_folders_only is set"
            )
        if not self.tables_filter_pattern.is_allow_all():
            raise ValueError(
                "path_spec.tables_filter_pattern is not applicable when "
                "emit_folders_only is set; use exclude to skip folders"
            )

    def _validate_unstructured(self) -> None:
        validate_corpus_include(self.unstructured_include)
        if self.emit_folders_only:
            raise ValueError(
                "path_spec.emit_folders_only is not applicable when unstructured is enabled"
            )
        if self.ingests_tables:
            return
        # A folder or single-file include catalogs no tables, so table fields
        # would be silently ignored.
        conflicting = {
            "table_name": self.table_name is not None,
            "default_extension": self.default_extension is not None,
            "file_types": self.file_types != SUPPORTED_FILE_TYPES,
            "tables_filter_pattern": not self.tables_filter_pattern.is_allow_all(),
            "extension_map": bool(self.extension_map),
        }
        for field_name, is_set in conflicting.items():
            if is_set:
                raise ValueError(
                    f"path_spec.{field_name} only applies when include also names "
                    f"tables, e.g. {{table}}/*.*: {self.include}"
                )

    @field_validator("file_types", mode="before")
    @classmethod
    def validate_file_types(cls, v: Optional[List[str]]) -> List[str]:
        if v is None:
            return SUPPORTED_FILE_TYPES
        else:
            for file_type in v:
                if file_type not in SUPPORTED_FILE_TYPES:
                    raise ValueError(
                        f"file type {file_type} not in supported file types. Please specify one from {SUPPORTED_FILE_TYPES}"
                    )
            return v

    @field_validator("default_extension", mode="after")
    @classmethod
    def validate_default_extension(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in SUPPORTED_FILE_TYPES:
            raise ValueError(
                f"default extension {v} not in supported default file extension. Please specify one from {SUPPORTED_FILE_TYPES}"
            )
        return v

    @field_validator("extension_map", mode="after")
    @classmethod
    def validate_extension_map(cls, v: Dict[str, str]) -> Dict[str, str]:
        # Keys are stored bare and lower-cased because lookups use the lower-cased
        # suffix without its dot; a ".js" or "JS" key would otherwise never match.
        normalized: Dict[str, str] = {}
        for ext, target in v.items():
            key = ext.lstrip(".").lower()
            if not key:
                raise ValueError(
                    f"extension_map key '{ext}' is empty; specify a bare extension like 'js'"
                )
            if key in normalized:
                raise ValueError(
                    f"extension_map has more than one key for '{key}'; declare each extension once"
                )
            if target not in SUPPORTED_FILE_TYPES:
                raise ValueError(
                    f"extension_map value '{target}' for key '{ext}' is not a supported file type. "
                    f"Please specify one from {SUPPORTED_FILE_TYPES}"
                )
            normalized[key] = target
        return normalized

    @field_validator("exclude", mode="after")
    @classmethod
    def no_named_fields_in_exclude(cls, v: Optional[List[str]]) -> Optional[List[str]]:
        if v is None:
            return v
        for item in v:
            if len(parse.compile(item).named_fields) != 0:
                raise ValueError(
                    f"path_spec.exclude {item} should not contain any named variables"
                )
        return v

    @cached_property
    def is_s3(self):
        return is_s3_uri(self.include)

    @cached_property
    def is_gcs(self):
        return is_gcs_uri(self.include)

    @cached_property
    def is_abs(self):
        return is_abs_uri(self.include)

    @cached_property
    def compiled_include(self):
        parsable_include = PathSpec.get_parsable_include(self.include)
        compiled_include = parse.compile(parsable_include)
        return compiled_include

    @cached_property
    def compiled_folder_include(self):
        parsable_folder_include = PathSpec.get_parsable_include(self.include).rsplit(
            "/", 1
        )[0]
        compiled_folder_include = parse.compile(parsable_folder_include)

        return compiled_folder_include

    @cached_property
    def extract_variable_names(self):
        # Regular expression to find all substrings enclosed in {}
        pattern = r"\{(.*?)\}"
        # Find all matches
        split_parts = self.include.split("{table}/")
        matches = re.findall(pattern, split_parts[1]) if len(split_parts) > 1 else []
        return matches

    def get_partition_from_path(self, path: str) -> Optional[List[Tuple[str, str]]]:
        # Automatic partition detection supports four methods to get partiton keys and values from path:
        # Let's say we have the following path => year=2024/month=10/day=11 for this example you can specify the following path spec expressions:
        #   1. User can specify partition_key and partition_value in the path like => {partition_key[0]}={partition_value[0]}/{partition_key[1]}={partition_value[1]}/{partition_key[2]}={partition_value[2]}
        #   2. User can specify only partition key and the partition key will be used as partition name like => year={year}/month={month}/day={day}
        #   3. You omit specifying anything and it will detect partiton key and value based on the equal signs (this only works if partitioned are specified in the key=value way.
        #   4. if the path is in the form of /value1/value2/value3 we infer it from the path and assign partition_0, partition_1, partition_2 etc

        partition_keys: List[Tuple[str, str]] = []
        if self.include.find("{table}/"):
            named_vars = self.get_named_vars(path)
            if named_vars:
                # If user has specified partition_key and partition_value in the path_spec then we use it to get partition keys
                if "partition_key" in named_vars.named and (
                    (
                        "partition_value" in named_vars.named
                        and len(named_vars.named["partition_key"])
                        == len(named_vars.named["partition_value"])
                    )
                    or (
                        "partition" in named_vars.named
                        and len(named_vars.named["partition_key"])
                        == len(named_vars.named["partition"])
                    )
                ):
                    for key in named_vars.named["partition_key"]:
                        # We need to support both partition_value and partition as both were in our docs
                        if (
                            "partition_value" in named_vars
                            and key in named_vars.named["partition_value"]
                        ) or (
                            "partition" in named_vars
                            and key in named_vars.named["partition"]
                        ):
                            partition_keys.append(
                                (
                                    named_vars.named["partition_key"][key],
                                    (
                                        named_vars.named["partition_value"][key]
                                        if "partition_value" in named_vars.named
                                        else named_vars.named["partition"][key]
                                    ),
                                )
                            )
                    return partition_keys
                else:
                    # TODO: Fix this message
                    logger.debug(
                        "Partition key or value not found. Fallbacking another mechanism to get partition keys"
                    )

                partition_vars = self.extract_variable_names
                if partition_vars:
                    for partition_key in partition_vars:
                        pkey: str = partition_key
                        index: Optional[int] = None
                        # We need to recreate the key and index from the partition_key
                        if partition_key.find("[") != -1:
                            pkey, index = partition_key.strip("]").split("[")
                        else:
                            pkey = partition_key
                            index = None

                        if pkey in named_vars.named:
                            if index and index in named_vars.named[pkey]:
                                partition_keys.append(
                                    (f"{pkey}_{index}", named_vars.named[pkey][index])
                                )
                            else:
                                partition_keys.append(
                                    (partition_key, named_vars.named[partition_key])
                                )
                    return partition_keys

            # If user did not specified partition_key and partition_value in the path_spec then we use the default mechanism to get partition keys
            if len(self.include.split("{table}/")) == 2:
                num_slash = len(self.include.split("{table}/")[0].split("/"))
                partition = path.split("/", num_slash)[num_slash]
            else:
                return None
            if partition.endswith("/"):
                partition = partition[:-1]

            # If partition is in the form of key=value we infer it from the path
            if partition.find("=") != -1:
                partition = partition.rsplit("/", 1)[0]
                for partition_key in partition.split("/"):
                    if partition_key.find("=") != -1:
                        key_value = partition_key.split(
                            "=", 1
                        )  # Split into at most 2 parts
                        if len(key_value) == 2:
                            partition_keys.append((key_value[0], key_value[1]))
            else:
                partition_split = partition.rsplit("/", 1)
                if len(partition_split) == 1:
                    return None
                partition = partition_split[0]
                # If partition is in the form of /value1/value2/value3 we infer it from the path and assign partition_0, partition_1, partition_2 etc
                for num, partition_value in enumerate(partition.split("/")):
                    partition_keys.append((f"partition_{num}", partition_value))
            return partition_keys

        return None

    @cached_property
    def glob_include(self):
        glob_include = re.sub(r"\{[^}]+\}", "*", self.include)
        logger.debug(f"Setting _glob_include: {glob_include}")
        return glob_include

    @functools.cached_property
    def _include_matcher(self) -> "glob.WcMatcher":
        return _compile_globs((self.glob_include,))

    @functools.cached_property
    def _exclude_matcher(self) -> Optional["glob.WcMatcher"]:
        return _compile_globs(tuple(self.exclude)) if self.exclude else None

    @staticmethod
    def glob_matches(path: str, pattern: str) -> bool:
        """The glob test `allowed` applies to the include and exclude patterns.
        Callers that match other globs the same way (e.g. the path_spec probe)
        use this so the two can't drift apart."""
        return PathSpec._globmatch(_compile_globs((pattern,)), path)

    @staticmethod
    def _globmatch(matcher: "glob.WcMatcher", path: str) -> bool:
        # PurePath.globmatch matches against str(PurePath(path)), which collapses
        # duplicate separators ("s3://" -> "s3:/") and strips trailing slashes;
        # normalize identically so the precompiled matcher stays equivalent.
        return matcher.match(str(pathlib.PurePath(path)))

    @cached_property
    def table_depth(self):
        """Number of ``/`` preceding the ``{table}`` component of ``include``.

        Only meaningful when ``include`` contains ``{table}``; callers check first.
        """
        return self.include.count("/", 0, self.include.find("{table}"))

    def _extract_table_name(self, named_vars: dict) -> str:
        if self.table_name is None:
            raise ValueError("path_spec.table_name is not set")
        return self.table_name.format_map(named_vars)

    # TODO: Add support to sort partition folders by the defined partition key pattern. This is not implemented yet.
    def extract_datetime_partition(
        self, path: str, is_folder: bool = False
    ) -> Optional[datetime.datetime]:
        if self.sort_key is None:
            return None

        if not self.sort_key.date_format and self.sort_key.type not in [
            SortKeyType.DATETIME,
            SortKeyType.DATE,
        ]:
            return None

        if is_folder:
            parsed_vars = self.get_folder_named_vars(path)
        else:
            parsed_vars = self.get_named_vars(path)
        if parsed_vars is None:
            return None

        partition_format = self.sort_key.key
        datetime_format = self.sort_key.date_format
        if datetime_format is None:
            return None

        for var_key in parsed_vars.named:
            var = parsed_vars.named[var_key]
            if isinstance(var, dict):
                for key in var:
                    template_key = var_key + f"[{key}]"
                    partition_format = partition_format.replace(
                        f"{{{template_key}}}", var[key]
                    )
            else:
                partition_format = partition_format.replace(f"{{{var_key}}}", var)
        return datetime.datetime.strptime(partition_format, datetime_format).replace(
            tzinfo=datetime.timezone.utc
        )

    def extract_table_name_and_path(self, path: str) -> Tuple[str, str]:
        parsed_vars = self.get_named_vars(path)
        if parsed_vars is None or "table" not in parsed_vars.named:
            return os.path.basename(path.removesuffix("/")), path
        else:
            table_path = (
                "/".join(path.split("/")[: self.table_depth])
                + "/"
                + parsed_vars.named["table"]
            )
        return self._extract_table_name(parsed_vars.named), table_path

    def has_correct_number_of_directory_components(self, path: str) -> bool:
        """
        Checks that a given path has the same number of components as the path spec
        has directory components. Useful for checking if a path needs to descend further
        into child directories or if the source can switch into file listing mode. If the
        glob form of the path spec ends in "**", this always returns False.
        """
        if self.glob_include.endswith("**"):
            return False

        if not path.endswith("/"):
            path += "/"
        path_slash = path.count("/")
        glob_slash = self.glob_include.count("/")
        if path_slash == glob_slash:
            return True
        return False

    def get_remaining_glob_include(self, path: str) -> str:
        """
        Given a path, return the remaining components of the path spec (if any
        exist) in glob form. If the glob form of the path spec ends in "**", this
        function's return value also always ends in "**", regardless of how
        many components the input path has.
        """
        if not path.endswith("/"):
            path += "/"
        path_slash = path.count("/")
        remainder = "/".join(self.glob_include.split("/")[path_slash:])
        if remainder:
            return remainder
        if self.glob_include.endswith("**"):
            return "**"
        return ""

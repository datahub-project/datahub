import dataclasses
import functools
import io
import logging
import os
import re
import time
from collections import OrderedDict
from datetime import datetime
from pathlib import PurePath
from typing import IO, Dict, Iterable, List, Optional, Tuple

import smart_open.compression as so_compression
from azure.storage.blob import BlobServiceClient
from more_itertools import peekable
from smart_open import open as smart_open

from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.abs.config import DataLakeSourceConfig, PathSpec
from datahub.ingestion.source.abs.report import DataLakeSourceReport
from datahub.ingestion.source.azure.abs_folder_utils import (
    get_abs_properties,
    get_abs_tags,
    list_folders,
)
from datahub.ingestion.source.azure.abs_log_analytics import AbsLogAnalyticsLookup
from datahub.ingestion.source.azure.abs_object_lister import AbsObjectLister
from datahub.ingestion.source.azure.abs_utils import (
    get_container_name,
    get_container_relative_path,
    get_key_prefix,
    strip_abs_prefix,
    to_blob_https_uri,
)
from datahub.ingestion.source.common.subtypes import SourceCapabilityModifier
from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    ContainerWUCreator,
    add_partition_columns_to_schema,
)
from datahub.ingestion.source.data_lake_common.unstructured.emitter import (
    FileObjectEmitter,
)
from datahub.ingestion.source.data_lake_common.unstructured.ingest import (
    unstructured_workunits,
)
from datahub.ingestion.source.data_lake_common.unstructured.state import (
    CatalogedFileKeeper,
)
from datahub.ingestion.source.data_lake_common.zip_utils import (
    ZipEntry,
    is_zip_path,
    read_first_supported_zip_entry,
)
from datahub.ingestion.source.schema_inference import avro, csv_tsv, json, parquet
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    SchemaMetadata,
)
from datahub.metadata.schema_classes import (
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    OperationClass,
    OperationTypeClass,
    OtherSchemaClass,
    _Aspect,
)
from datahub.telemetry import telemetry
from datahub.utilities.perf_timer import PerfTimer

# hide annoying debug errors from py4j
logging.getLogger("py4j").setLevel(logging.ERROR)
logger: logging.Logger = logging.getLogger(__name__)

PAGE_SIZE = 1000

# Hack to support the .gzip extension with smart_open.
so_compression.register_compressor(".gzip", so_compression._COMPRESSOR_REGISTRY[".gz"])


# config flags to emit telemetry for
config_options_to_report = [
    "platform",
    "use_relative_path",
    "ignore_dotfiles",
]


def partitioned_folder_comparator(folder1: str, folder2: str) -> int:
    # Try to convert to number and compare if the folder name is a number
    try:
        # Stripping = from the folder names as it most probably partition name part like year=2021
        if "=" in folder1 and "=" in folder2:
            if folder1.rsplit("=", 1)[0] == folder2.rsplit("=", 1)[0]:
                folder1 = folder1.rsplit("=", 1)[-1]
                folder2 = folder2.rsplit("=", 1)[-1]

        num_folder1 = int(folder1)
        num_folder2 = int(folder2)
        if num_folder1 == num_folder2:
            return 0
        else:
            return 1 if num_folder1 > num_folder2 else -1
    except Exception:
        # If folder name is not a number then do string comparison
        if folder1 == folder2:
            return 0
        else:
            return 1 if folder1 > folder2 else -1


@dataclasses.dataclass
class TableData:
    display_name: str
    is_abs: bool
    full_path: str
    rel_path: str
    partitions: Optional[OrderedDict]
    timestamp: datetime
    table_path: str
    size_in_bytes: int
    number_of_files: int


@platform_name("ABS Data Lake", id="abs")
@config_class(DataLakeSourceConfig)
@support_status(SupportStatus.BETA)
@capability(SourceCapability.DATA_PROFILING, "Optionally enabled via configuration")
@capability(
    SourceCapability.OPERATION_CAPTURE,
    "Enabled by default as UPDATE operations from blob timestamps",
)
@capability(SourceCapability.TAGS, "Can extract ABS object/container tags if enabled")
@capability(
    SourceCapability.CONTAINERS,
    "Extract ABS containers and folders",
    subtype_modifier=[
        SourceCapabilityModifier.FOLDER,
        SourceCapabilityModifier.ABS_CONTAINER,
    ],
)
class ABSSource(StatefulIngestionSourceBase):
    source_config: DataLakeSourceConfig
    report: DataLakeSourceReport
    profiling_times_taken: List[float]
    container_WU_creator: ContainerWUCreator

    def __init__(self, config: DataLakeSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.source_config = config
        self.report = DataLakeSourceReport()
        self.profiling_times_taken = []
        config_report = {
            config_option: config.model_dump().get(config_option)
            for config_option in config_options_to_report
        }
        config_report = {
            **config_report,
            "profiling_enabled": config.is_profiling_enabled(),
        }

        telemetry.telemetry_instance.ping(
            "data_lake_config",
            config_report,
        )

        if config.is_profiling_enabled():
            try:
                from datahub.ingestion.source.data_lake_common.profiling.profiler import (
                    FileProfiler,
                )

                self.profiler = FileProfiler(
                    aws_config=None,
                    verify_ssl=None,
                    report=self.report,
                    profiling_times_taken=self.profiling_times_taken,
                    profiling_config=config.profiling,
                    azure_config=config.azure_config,
                )
            except (ImportError, ModuleNotFoundError) as e:
                raise RuntimeError(
                    "Profiling dependencies are not installed but are required for "
                    "ABS profiling. Please install with profiling support: "
                    "pip install 'acryl-datahub[abs]'"
                ) from e

    @classmethod
    def create(cls, config_dict, ctx):
        config = DataLakeSourceConfig.model_validate(config_dict)

        return cls(config, ctx)

    def _open_zip_entry(
        self,
        table_data: TableData,
        blob_service_client: Optional[BlobServiceClient],
        path_spec: PathSpec,
    ) -> Optional[ZipEntry]:
        # smart_open's Azure reader is seekable, so zipfile fetches only the
        # central directory and the chosen member with ranged downloads. Storage
        # errors propagate so ingest_table drops the schema, as it does for other
        # files.
        with self._smart_open(table_data, blob_service_client) as zip_file:
            return read_first_supported_zip_entry(
                zip_file,
                context=table_data.full_path,
                report=self.report,
                file_types=path_spec.zip_member_types,
                max_entry_size=path_spec.max_zip_entry_size,
            )

    def _smart_open(
        self,
        table_data: TableData,
        blob_service_client: Optional[BlobServiceClient],
    ) -> IO[bytes]:
        if (
            blob_service_client is not None
            and self.source_config.azure_config is not None
        ):
            return smart_open(
                f"azure://{self.source_config.azure_config.container_name}/{table_data.rel_path}",
                "rb",
                transport_params={"client": blob_service_client},
            )
        return smart_open(table_data.full_path, "rb")

    def get_fields(self, table_data: TableData, path_spec: PathSpec) -> List:
        blob_service_client: Optional[BlobServiceClient] = None
        if self.is_abs_platform():
            if self.source_config.azure_config is None:
                raise ValueError("Azure config is required for ABS file sources")
            blob_service_client = (
                self.source_config.azure_config.get_blob_service_client()
            )

        fields = []
        if path_spec.enable_compression and is_zip_path(table_data.full_path):
            entry = self._open_zip_entry(table_data, blob_service_client, path_spec)
            if entry is None:
                return []
            file: IO[bytes] = io.BytesIO(entry.data)
            extension = path_spec.resolve_extension(entry.suffix)
        else:
            # smart_open decompresses .gz / .bz2 transparently
            file = self._smart_open(table_data, blob_service_client)
            extension = path_spec.resolve_format_extension(table_data.full_path)

        try:
            if extension == ".parquet":
                fields = parquet.ParquetInferrer().infer_schema(file)
            elif extension == ".csv":
                fields = csv_tsv.CsvInferrer(
                    max_rows=self.source_config.max_rows
                ).infer_schema(file)
            elif extension == ".tsv":
                fields = csv_tsv.TsvInferrer(
                    max_rows=self.source_config.max_rows
                ).infer_schema(file)
            elif extension == ".json":
                fields = json.JsonInferrer(
                    max_rows=self.source_config.max_rows
                ).infer_schema(file)
            elif extension == ".jsonl":
                fields = json.JsonInferrer(
                    max_rows=self.source_config.max_rows, format="jsonl"
                ).infer_schema(file)
            elif extension == ".avro":
                fields = avro.AvroInferrer().infer_schema(file)
            else:
                self.report.warning(
                    message="File has unsupported extension",
                    context=table_data.full_path,
                    log=False,
                )
            file.close()
        except Exception as e:
            self.report.warning(
                message="Could not infer schema for file",
                context=table_data.full_path,
                exc=e,
                log=False,
            )
            file.close()
        logger.debug(f"Extracted fields in schema: {fields}")
        fields = sorted(fields, key=lambda f: f.fieldPath)

        if self.source_config.add_partition_columns_to_schema:
            add_partition_columns_to_schema(
                fields=fields, path_spec=path_spec, full_path=table_data.full_path
            )

        return fields

    def _create_table_operation_aspect(self, table_data: TableData) -> OperationClass:
        reported_time = int(time.time() * 1000)

        operation = OperationClass(
            timestampMillis=reported_time,
            lastUpdatedTimestamp=int(table_data.timestamp.timestamp() * 1000),
            operationType=OperationTypeClass.UPDATE,
        )

        return operation

    def ingest_table(
        self, table_data: TableData, path_spec: PathSpec
    ) -> Iterable[MetadataWorkUnit]:
        aspects: List[Optional[_Aspect]] = []

        # Schema is only inferred when the flag is on and the file is non-empty
        # (see the schema block below). Keep schema_inferred_from in lockstep so a
        # dataset never names a source file whose schema was not actually emitted.
        schema_will_be_inferred = (
            self.source_config.enable_schema_inference and table_data.size_in_bytes > 0
        )

        if schema_will_be_inferred:
            logger.info(f"Extracting table schema from file: {table_data.full_path}")
        browse_path: str = (
            strip_abs_prefix(table_data.table_path)
            if self.is_abs_platform()
            else table_data.table_path.strip("/")
        )

        data_platform_urn = make_data_platform_urn(self.source_config.platform)
        logger.info(f"Creating dataset urn with name: {browse_path}")
        dataset_urn = make_dataset_urn_with_platform_instance(
            self.source_config.platform,
            browse_path,
            self.source_config.platform_instance,
            self.source_config.env,
        )

        if self.source_config.platform_instance:
            data_platform_instance = DataPlatformInstanceClass(
                platform=data_platform_urn,
                instance=make_dataplatform_instance_urn(
                    self.source_config.platform, self.source_config.platform_instance
                ),
            )
            aspects.append(data_platform_instance)

        container = get_container_name(table_data.table_path)
        key_prefix = (
            get_key_prefix(table_data.table_path)
            if table_data.full_path == table_data.table_path
            else None
        )

        custom_properties = get_abs_properties(
            container,
            key_prefix,
            full_path=str(table_data.full_path),
            number_of_files=table_data.number_of_files,
            size_in_bytes=table_data.size_in_bytes,
            sample_files=path_spec.sample_files,
            azure_config=self.source_config.azure_config,
            use_abs_container_properties=self.source_config.use_abs_container_properties,
            use_abs_blob_properties=self.source_config.use_abs_blob_properties,
            set_schema_inferred_from=schema_will_be_inferred,
        )

        dataset_properties = DatasetPropertiesClass(
            description="",
            name=table_data.display_name,
            customProperties=custom_properties,
        )
        aspects.append(dataset_properties)
        if not self.source_config.enable_schema_inference:
            logger.debug(
                f"Skipping schema inference for {table_data.display_name} "
                "because enable_schema_inference is set to False"
            )
        elif schema_will_be_inferred:
            try:
                fields = self.get_fields(table_data, path_spec)
                schema_metadata = SchemaMetadata(
                    schemaName=table_data.display_name,
                    platform=data_platform_urn,
                    version=0,
                    hash="",
                    fields=fields,
                    platformSchema=OtherSchemaClass(rawSchema=""),
                )
                aspects.append(schema_metadata)
            except Exception as e:
                self.report.warning(
                    title="Failed to extract schema from file",
                    message="Schema may be missed for dataset because of failure when extracting schema from file",
                    context=f"dataset={table_data.display_name}, file={table_data.full_path}",
                    exc=e,
                )
                # Schema was not emitted, so drop the property that names the
                # source file to avoid a dangling schema_inferred_from.
                dataset_properties.customProperties.pop("schema_inferred_from", None)
        else:
            logger.info(
                f"Skipping schema extraction for empty file {table_data.full_path}"
            )

        if (
            self.source_config.use_abs_container_properties
            or self.source_config.use_abs_blob_tags
        ):
            abs_tags = get_abs_tags(
                container,
                key_prefix,
                dataset_urn,
                self.source_config.azure_config,
                self.ctx,
                self.source_config.use_abs_blob_tags,
            )
            if abs_tags:
                aspects.append(abs_tags)

        operation = self._create_table_operation_aspect(table_data)
        aspects.append(operation)
        for mcp in MetadataChangeProposalWrapper.construct_many(
            entityUrn=dataset_urn,
            aspects=aspects,
        ):
            yield mcp.as_workunit()

        yield from self.container_WU_creator.create_container_hierarchy(
            table_data.table_path, dataset_urn
        )

        if self.source_config.is_profiling_enabled():
            yield from self.profiler.get_table_profile(
                table_data, dataset_urn, path_spec
            )

    def get_prefix(self, relative_path: str) -> str:
        index = re.search(r"[\*|\{]", relative_path)
        if index:
            return relative_path[: index.start()]
        else:
            return relative_path

    def extract_table_name(self, path_spec: PathSpec, named_vars: dict) -> str:
        if path_spec.table_name is None:
            raise ValueError("path_spec.table_name is not set")
        return path_spec.table_name.format_map(named_vars)

    def extract_table_data(
        self,
        path_spec: PathSpec,
        path: str,
        rel_path: str,
        timestamp: datetime,
        size: int,
    ) -> TableData:
        logger.debug(f"Getting table data for path: {path}")
        table_name, table_path = path_spec.extract_table_name_and_path(path)
        table_data = TableData(
            display_name=table_name,
            is_abs=self.is_abs_platform(),
            full_path=path,
            rel_path=rel_path,
            partitions=None,
            timestamp=timestamp,
            table_path=table_path,
            number_of_files=1,
            size_in_bytes=size,
        )
        return table_data

    def resolve_templated_folders(
        self, container_name: str, prefix: str
    ) -> Iterable[str]:
        folder_split: List[str] = prefix.split("*", 1)
        # If the len of split is 1 it means we don't have * in the prefix
        if len(folder_split) == 1:
            yield prefix
            return

        folders: Iterable[str] = list_folders(
            container_name, folder_split[0], self.source_config.azure_config
        )
        for folder in folders:
            yield from self.resolve_templated_folders(
                container_name, f"{folder}{folder_split[1]}"
            )

    def _process_folders(self, path_spec: PathSpec) -> Iterable[MetadataWorkUnit]:
        """Emit folder Containers for a folders-only path spec, to the depth defined by
        the wildcards in `include`. Lists only folders — never blobs."""
        if self.source_config.azure_config is None:
            raise ValueError("azure_config not set. Cannot browse Azure Blob Storage")
        container_name = self.source_config.azure_config.container_name
        relative_glob = get_container_relative_path(path_spec.glob_include)
        logger.info(f"Processing folders-only path spec: {path_spec.include}")
        for folder in self.resolve_templated_folders(container_name, relative_glob):
            abs_uri = self.create_abs_path(folder.rstrip("/"))
            if not path_spec.folder_allowed(abs_uri):
                logger.debug(f"Skipping folder excluded by path_spec: {abs_uri}")
                continue
            self.report.report_folder_scanned()
            yield from self.container_WU_creator.create_folder_containers(
                abs_uri.rstrip("/")
            )

    def _blob_https_uri(self, uri: str) -> str:
        assert self.source_config.azure_config is not None
        https_uri = to_blob_https_uri(
            uri, account_name=self.source_config.azure_config.account_name
        )
        return (
            https_uri + "/"
            if uri.endswith("/") and not https_uri.endswith("/")
            else https_uri
        )

    def _process_unstructured(self, path_spec: PathSpec) -> Iterable[MetadataWorkUnit]:
        if self.source_config.azure_config is None:
            raise ValueError("azure_config not set. Cannot browse Azure Blob Storage")
        lister = AbsObjectLister(
            self.source_config.azure_config.get_blob_service_client()
        )
        emitter = FileObjectEmitter(self.container_WU_creator, strip_abs_prefix)
        # Table datasets are named from blob https:// URIs, so abfss:// and the
        # other Azure forms are rewritten to keep one URN per file, and excludes
        # with them so they match the listed URIs.
        if path_spec.exclude:
            path_spec = PathSpec.model_validate(
                {
                    **path_spec.model_dump(),
                    "exclude": [self._blob_https_uri(e) for e in path_spec.exclude],
                }
            )
        yield from unstructured_workunits(
            path_spec,
            self._blob_https_uri(path_spec.include),
            lister,
            emitter,
            self.report,
            CatalogedFileKeeper(self.state_provider, self.source_config.platform),
            self.source_config.max_workers,
            self._modified_by_lookup(),
        )

    def _modified_by_lookup(self) -> Optional[AbsLogAnalyticsLookup]:
        settings = self.source_config.last_modified_by
        if not settings.enabled:
            return None
        assert self.source_config.azure_config is not None
        assert settings.workspace_id is not None
        credential = self.source_config.azure_config.get_credentials()
        # The config validator only enables this with an Entra ID sign-in.
        assert credential is not None and not isinstance(credential, str)
        return AbsLogAnalyticsLookup(
            credential, settings.workspace_id, settings.lookback_days
        )

    def get_dir_to_process(
        self,
        container_name: str,
        folder: str,
        path_spec: PathSpec,
        protocol: str,
    ) -> str:
        iterator = list_folders(
            container_name=container_name,
            prefix=folder,
            azure_config=self.source_config.azure_config,
        )
        iterator = peekable(iterator)
        if iterator:
            sorted_dirs = sorted(
                iterator,
                key=functools.cmp_to_key(partitioned_folder_comparator),
                reverse=True,
            )
            for dir in sorted_dirs:
                if path_spec.dir_allowed(f"{protocol}{container_name}/{dir}/"):
                    return self.get_dir_to_process(
                        container_name=container_name,
                        folder=dir + "/",
                        path_spec=path_spec,
                        protocol=protocol,
                    )
            return folder
        else:
            return folder

    def abs_browser(
        self, path_spec: PathSpec, sample_size: int
    ) -> Iterable[Tuple[str, str, datetime, int]]:
        if self.source_config.azure_config is None:
            raise ValueError("azure_config not set. Cannot browse Azure Blob Storage")
        abs_blob_service_client = (
            self.source_config.azure_config.get_blob_service_client()
        )
        container_client = abs_blob_service_client.get_container_client(
            self.source_config.azure_config.container_name
        )

        container_name = self.source_config.azure_config.container_name
        logger.debug(f"Scanning container: {container_name}")

        prefix = self.get_prefix(get_container_relative_path(path_spec.include))
        logger.debug(f"Scanning objects with prefix:{prefix}")

        matches = re.finditer(r"{\s*\w+\s*}", path_spec.include, re.MULTILINE)
        matches_list = list(matches)
        if matches_list and path_spec.sample_files:
            max_start: int = -1
            include: str = path_spec.include
            max_match: str = ""
            for match in matches_list:
                pos = include.find(match.group())
                if pos > max_start:
                    if max_match:
                        include = include.replace(max_match, "*")
                    max_start = match.start()
                    max_match = match.group()

            table_index = include.find(max_match)

            for folder in self.resolve_templated_folders(
                container_name,
                get_container_relative_path(include[:table_index]),
            ):
                try:
                    for f in list_folders(
                        container_name, f"{folder}", self.source_config.azure_config
                    ):
                        logger.info(f"Processing folder: {f}")
                        protocol = ContainerWUCreator.get_protocol(path_spec.include)
                        dir_to_process = self.get_dir_to_process(
                            container_name=container_name,
                            folder=f + "/",
                            path_spec=path_spec,
                            protocol=protocol,
                        )
                        logger.info(f"Getting files from folder: {dir_to_process}")
                        dir_to_process = dir_to_process.rstrip("\\")
                        for obj in container_client.list_blobs(
                            name_starts_with=f"{dir_to_process}",
                            results_per_page=PAGE_SIZE,
                        ):
                            abs_path = self.create_abs_path(obj.name)
                            logger.debug(f"Sampling file: {abs_path}")
                            yield (
                                abs_path,
                                obj.name,
                                obj.last_modified,
                                obj.size,
                            )
                except Exception as e:
                    # This odd check if being done because boto does not have a proper exception to catch
                    # The exception that appears in stacktrace cannot actually be caught without a lot more work
                    # https://github.com/boto/boto3/issues/1195
                    if "NoSuchBucket" in repr(e):
                        logger.debug(
                            f"Got NoSuchBucket exception for {container_name}", e
                        )
                        self.get_report().warning(
                            "Missing bucket",
                            f"No bucket found {container_name}",
                            log=False,
                        )
                    else:
                        raise e
        else:
            logger.debug(
                "No template in the pathspec can't do sampling, fallbacking to do full scan"
            )
            path_spec.sample_files = False
            for obj in container_client.list_blobs(
                name_starts_with=f"{prefix}", results_per_page=PAGE_SIZE
            ):
                abs_path = self.create_abs_path(obj.name)
                logger.debug(f"Path: {abs_path}")
                # the following line if using the file_system_client
                # yield abs_path, obj.last_modified, obj.content_length,
                yield abs_path, obj.name, obj.last_modified, obj.size

    def create_abs_path(self, key: str) -> str:
        if self.source_config.azure_config:
            account_name = self.source_config.azure_config.account_name
            container_name = self.source_config.azure_config.container_name
            return (
                f"https://{account_name}.blob.core.windows.net/{container_name}/{key}"
            )
        return ""

    def local_browser(
        self, path_spec: PathSpec
    ) -> Iterable[Tuple[str, str, datetime, int]]:
        prefix = self.get_prefix(path_spec.include)
        if os.path.isfile(prefix):
            logger.debug(f"Scanning single local file: {prefix}")
            file_name = prefix
            yield (
                prefix,
                file_name,
                datetime.utcfromtimestamp(os.path.getmtime(prefix)),
                os.path.getsize(prefix),
            )
        else:
            logger.debug(f"Scanning files under local folder: {prefix}")
            for root, dirs, files in os.walk(prefix):
                dirs.sort(key=functools.cmp_to_key(partitioned_folder_comparator))

                for file in sorted(files):
                    # We need to make sure the path is in posix style which is not true on windows
                    full_path = PurePath(
                        os.path.normpath(os.path.join(root, file))
                    ).as_posix()
                    yield (
                        full_path,
                        file,
                        datetime.utcfromtimestamp(os.path.getmtime(full_path)),
                        os.path.getsize(full_path),
                    )

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        self.container_WU_creator = ContainerWUCreator(
            self.source_config.platform,
            self.source_config.platform_instance,
            self.source_config.env,
        )
        with PerfTimer():
            assert self.source_config.path_specs
            for path_spec in self.source_config.path_specs:
                if path_spec.unstructured.enabled:
                    yield from self._process_unstructured(path_spec)
                    continue
                if path_spec.emit_folders_only:
                    yield from self._process_folders(path_spec)
                    continue

                file_browser = (
                    self.abs_browser(
                        path_spec, self.source_config.number_of_files_to_sample
                    )
                    if self.is_abs_platform()
                    else self.local_browser(path_spec)
                )
                table_dict: Dict[str, TableData] = {}
                for file, name, timestamp, size in file_browser:
                    if not path_spec.allowed(file):
                        continue
                    table_data = self.extract_table_data(
                        path_spec, file, name, timestamp, size
                    )
                    if table_data.table_path not in table_dict:
                        table_dict[table_data.table_path] = table_data
                    else:
                        table_dict[table_data.table_path].number_of_files = (
                            table_dict[table_data.table_path].number_of_files + 1
                        )
                        table_dict[table_data.table_path].size_in_bytes = (
                            table_dict[table_data.table_path].size_in_bytes
                            + table_data.size_in_bytes
                        )
                        if (
                            table_dict[table_data.table_path].timestamp
                            < table_data.timestamp
                        ) and (table_data.size_in_bytes > 0):
                            table_dict[
                                table_data.table_path
                            ].full_path = table_data.full_path
                            table_dict[
                                table_data.table_path
                            ].timestamp = table_data.timestamp

                for _, table_data in table_dict.items():
                    yield from self.ingest_table(table_data, path_spec)

    def is_abs_platform(self):
        return self.source_config.platform == "abs"

    def get_report(self):
        return self.report

import contextlib
import dataclasses
import functools
import io
import logging
import os
import posixpath
import re
import time
from datetime import datetime
from enum import Enum
from pathlib import PurePath
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
)
from urllib.parse import urlparse

import smart_open.compression as so_compression
from botocore.exceptions import BotoCoreError, ClientError
from smart_open import open as smart_open

from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import AwsAccountKey, ContainerKey, gen_containers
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
from datahub.ingestion.source.aws.s3_boto_utils import (
    S3TagReadState,
    get_s3_tags,
    list_folders_path,
    list_objects_recursive_path,
)
from datahub.ingestion.source.aws.s3_object_lister import S3ObjectLister
from datahub.ingestion.source.aws.s3_util import (
    get_bucket_name,
    get_key_prefix,
    strip_s3_prefix,
)
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    PLATFORM_GCS,
    ContainerWUCreator,
    add_partition_columns_to_schema,
)
from datahub.ingestion.source.data_lake_common.object_store import (
    create_object_store_adapter,
)
from datahub.ingestion.source.data_lake_common.path_listing import (
    get_prefix,
    listing_prefix,
    resolve_templated_folders,
    table_marker_prefix,
)
from datahub.ingestion.source.data_lake_common.path_spec import (
    FolderTraversalMethod,
    PathSpec,
)
from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    literal_except_wildcards,
)
from datahub.ingestion.source.data_lake_common.unstructured.emitter import (
    FileObjectEmitter,
)
from datahub.ingestion.source.data_lake_common.unstructured.ingest import (
    unstructured_workunits,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import FilePaths
from datahub.ingestion.source.data_lake_common.unstructured.state import (
    CatalogedFileKeeper,
)
from datahub.ingestion.source.data_lake_common.zip_utils import (
    ZipEntry,
    is_zip_path,
    read_first_supported_zip_entry,
)
from datahub.ingestion.source.s3.config import DataLakeSourceConfig, S3AccountConfig
from datahub.ingestion.source.s3.report import DataLakeSourceReport
from datahub.ingestion.source.schema_inference import avro, csv_tsv, json, parquet
from datahub.ingestion.source.schema_inference.base import SchemaInferenceBase
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
    StateProviderWrapper,
)
from datahub.metadata.com.linkedin.pegasus2avro.common import TimeStamp
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    SchemaMetadata,
)
from datahub.metadata.schema_classes import (
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    OperationClass,
    OperationTypeClass,
    OtherSchemaClass,
    PartitionsSummaryClass,
    PartitionSummaryClass,
    _Aspect,
)
from datahub.telemetry import stats, telemetry
from datahub.utilities.perf_timer import PerfTimer

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

# hide annoying debug errors from py4j
logging.getLogger("py4j").setLevel(logging.ERROR)
logger: logging.Logger = logging.getLogger(__name__)

# Hack to support the .gzip extension with smart_open.
so_compression.register_compressor(".gzip", so_compression._COMPRESSOR_REGISTRY[".gz"])

# config flags to emit telemetry for
config_options_to_report = [
    "platform",
    "use_relative_path",
    "ignore_dotfiles",
]

# profiling flags to emit telemetry for
profiling_flags_to_report = [
    "profile_table_level_only",
    "include_field_null_count",
    "include_field_min_value",
    "include_field_max_value",
    "include_field_mean_value",
    "include_field_median_value",
    "include_field_stddev_value",
    "include_field_quantiles",
    "include_field_distinct_value_frequencies",
    "include_field_histogram",
    "include_field_sample_values",
]

URI_SCHEME_REGEX = re.compile(r"^[a-z0-9]+://")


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
class Folder:
    creation_time: datetime
    modification_time: datetime
    size: int
    sample_file: str
    partition_id: Optional[List[Tuple[str, str]]] = None
    is_partition: bool = False

    def partition_id_text(self) -> Optional[str]:
        return (
            "/".join([f"{k}={v}" for k, v in self.partition_id])
            if self.partition_id
            else None
        )


@dataclasses.dataclass
class FolderInfo:
    objects: List[Any]
    total_size: int
    min_time: datetime
    max_time: datetime
    latest_obj: Any


@dataclasses.dataclass
class BrowsePath:
    file: str
    timestamp: datetime
    size: int
    partitions: List[Folder]
    content_type: Optional[str] = None


@dataclasses.dataclass
class TableData:
    display_name: str
    is_s3: bool
    full_path: str
    timestamp: datetime
    table_path: str
    size_in_bytes: int
    number_of_files: int
    partitions: Optional[List[Folder]] = None
    max_partition: Optional[Folder] = None
    min_partition: Optional[Folder] = None
    content_type: Optional[str] = None


class S3EndpointKind(Enum):
    AWS = "aws"
    GCS = "gcs"
    EMULATOR = "emulator"
    OTHER = "other"


def classify_s3_endpoint(endpoint_url: Optional[str]) -> S3EndpointKind:
    """Classify aws_endpoint_url once, by hostname, for region, adapter and console-link choices."""
    if not endpoint_url:
        return S3EndpointKind.AWS
    host = (urlparse(endpoint_url).hostname or "").lower()
    if host.endswith("storage.googleapis.com"):
        return S3EndpointKind.GCS
    if "localstack" in host or host in ("localhost", "127.0.0.1"):
        return S3EndpointKind.EMULATOR
    if host.endswith(".amazonaws.com"):
        return S3EndpointKind.AWS
    return S3EndpointKind.OTHER


@platform_name("S3 / Local Files", id="s3")
@config_class(DataLakeSourceConfig)
@support_status(SupportStatus.GA)
@capability(
    SourceCapability.CONTAINERS,
    "Enabled by default",
    subtype_modifier=[
        SourceCapabilityModifier.FOLDER,
        SourceCapabilityModifier.S3_BUCKET,
    ],
)
@capability(SourceCapability.DATA_PROFILING, "Optionally enabled via configuration")
@capability(
    SourceCapability.OPERATION_CAPTURE,
    "Enabled by default as UPDATE operations from object timestamps",
)
@capability(
    SourceCapability.SCHEMA_METADATA, "Can infer schema from supported file types"
)
@capability(SourceCapability.TAGS, "Can extract S3 object/bucket tags if enabled")
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
class S3Source(StatefulIngestionSourceBase):
    source_config: DataLakeSourceConfig
    report: DataLakeSourceReport
    profiling_times_taken: List[float]
    container_WU_creator: ContainerWUCreator
    # Set by GCSSource, which wraps this source and owns its stale-removal state.
    unstructured_state_provider: Optional[StateProviderWrapper] = None
    object_store_adapter: Any

    def __init__(
        self,
        config: DataLakeSourceConfig,
        ctx: PipelineContext,
        report: Optional[DataLakeSourceReport] = None,
    ):
        super().__init__(config, ctx)
        self.source_config = config
        # GCSSource passes its own report: stale removal and the run summary
        # read that one, so failures here must land in it.
        self.report = report if report is not None else DataLakeSourceReport()
        self.profiling_times_taken = []
        self.container_WU_creator = self._new_container_wu_creator()

        self.tag_read_state = S3TagReadState()
        self.endpoint_kind = classify_s3_endpoint(
            self.source_config.aws_config.aws_endpoint_url
            if self.source_config.aws_config
            else None
        )

        # Create an object store adapter for handling external URLs and paths
        if self.is_s3_platform():
            aws_region = None
            if self.source_config.aws_config:
                aws_region = self.source_config.aws_config.aws_region
                # Emulator and GCS console links use the us-east-1 default region.
                if self.endpoint_kind in (
                    S3EndpointKind.EMULATOR,
                    S3EndpointKind.GCS,
                ):
                    aws_region = "us-east-1"

            self.object_store_adapter = create_object_store_adapter(
                "s3", aws_region=aws_region
            )

            # Special handling for GCS via S3 (via boto compatibility layer)
            if self.endpoint_kind == S3EndpointKind.GCS:
                # We need to preserve the S3-style paths but use GCS external URL generation
                self.object_store_adapter = create_object_store_adapter("gcs")
                # Override create_s3_path to maintain S3 compatibility
                self.object_store_adapter.register_customization(
                    "create_s3_path", lambda bucket, key: f"s3://{bucket}/{key}"
                )
        else:
            # For local files, create a default adapter
            self.object_store_adapter = create_object_store_adapter(
                self.source_config.platform or "file"
            )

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
            telemetry.telemetry_instance.ping(
                "data_lake_profiling_config",
                {
                    config_flag: config.profiling.model_dump().get(config_flag)
                    for config_flag in profiling_flags_to_report
                },
            )

            try:
                from datahub.ingestion.source.data_lake_common.profiling.profiler import (
                    FileProfiler,
                )

                self.profiler = FileProfiler(
                    aws_config=config.aws_config,
                    verify_ssl=config.verify_ssl,
                    report=self.report,
                    profiling_times_taken=self.profiling_times_taken,
                    profiling_config=config.profiling,
                )
            except (ImportError, ModuleNotFoundError) as e:
                raise RuntimeError(
                    "Profiling dependencies are not installed but are required for "
                    "S3/GCS profiling. Please install with profiling support: "
                    "pip install 'acryl-datahub[s3]' or 'acryl-datahub[gcs]'"
                ) from e

    def _new_container_wu_creator(
        self, bucket_parent_key: Optional[ContainerKey] = None
    ) -> ContainerWUCreator:
        return ContainerWUCreator(
            self.source_config.platform,
            self.source_config.platform_instance,
            self.source_config.env,
            bucket_parent_key=bucket_parent_key,
        )

    def _account_key(self, account: S3AccountConfig) -> AwsAccountKey:
        # Keyed like BucketKey, so accounts and their buckets split by env and
        # platform_instance the same way.
        return AwsAccountKey(
            platform=self.source_config.platform,
            instance=self.source_config.platform_instance,
            env=self.source_config.env,
            backcompat_env_as_instance=True,
            account_id=account.account_id,
        )

    def _account_container(
        self, account: S3AccountConfig
    ) -> Iterable[MetadataWorkUnit]:
        yield from gen_containers(
            container_key=self._account_key(account),
            name=account.name or account.account_id,
            sub_types=[DatasetContainerSubTypes.AWS_ACCOUNT],
            extra_properties={"account_id": account.account_id},
        )

    @classmethod
    def create(cls, config_dict, ctx):
        config = DataLakeSourceConfig.model_validate(config_dict)

        return cls(config, ctx)

    def _open_zip_entry(
        self,
        full_path: str,
        s3_client: Optional["S3Client"],
        path_spec: PathSpec,
    ) -> Optional[ZipEntry]:
        # smart_open's S3 reader is seekable, so zipfile fetches only the central
        # directory and the chosen member with range requests. Storage errors
        # propagate so ingest_table drops the schema, as it does for other files.
        with self._smart_open(full_path, s3_client) as zip_file:
            return read_first_supported_zip_entry(
                zip_file,
                context=full_path,
                report=self.report,
                file_types=path_spec.zip_member_types,
                max_entry_size=path_spec.max_zip_entry_size,
            )

    def _smart_open(self, full_path: str, s3_client: Optional["S3Client"]) -> IO[bytes]:
        if s3_client is not None:
            path = re.sub(URI_SCHEME_REGEX, "s3://", full_path)
            return smart_open(path, "rb", transport_params={"client": s3_client})
        return smart_open(full_path, "rb")

    def get_fields(self, table_data: TableData, path_spec: PathSpec) -> List:
        s3_client: Optional["S3Client"] = None
        if self.is_s3_platform():
            if self.source_config.aws_config is None:
                raise ValueError("AWS config is required for S3 file sources")
            s3_client = self.source_config.aws_config.get_s3_client(
                self.source_config.verify_ssl
            )

        content_type = table_data.content_type
        if path_spec.enable_compression and is_zip_path(table_data.full_path):
            entry = self._open_zip_entry(table_data.full_path, s3_client, path_spec)
            if entry is None:
                return []
            file: IO[bytes] = io.BytesIO(entry.data)
            extension = path_spec.resolve_extension(entry.suffix)
            # A zip's content type describes the archive, not the member we
            # just unwrapped, so it must not drive inference of the inner file.
            content_type = None
        else:
            # smart_open decompresses .gz / .bz2 transparently. Their content type
            # describes the inner payload (e.g. application/json for a .json.gz).
            file = self._smart_open(table_data.full_path, s3_client)
            extension = path_spec.resolve_format_extension(table_data.full_path)

        fields = []
        inferrer = self._get_inferrer(extension, content_type)
        if inferrer:
            try:
                fields = inferrer.infer_schema(file)
                logger.debug(f"Extracted fields in schema: {fields}")
            except Exception as e:
                self.report.warning(
                    message="Could not infer schema for file",
                    context=table_data.full_path,
                    exc=e,
                    log=False,
                )
        else:
            self.report.warning(
                message="File has unsupported extension",
                context=table_data.full_path,
                log=False,
            )
        file.close()

        if self.source_config.sort_schema_fields:
            fields = sorted(fields, key=lambda f: f.fieldPath)

        if self.source_config.add_partition_columns_to_schema and table_data.partitions:
            add_partition_columns_to_schema(
                fields=fields, path_spec=path_spec, full_path=table_data.full_path
            )

        return fields

    def _get_inferrer(
        self, extension: str, content_type: Optional[str]
    ) -> Optional[SchemaInferenceBase]:
        if content_type == "application/vnd.apache.parquet":
            return parquet.ParquetInferrer()
        elif content_type == "text/csv":
            return csv_tsv.CsvInferrer(max_rows=self.source_config.max_rows)
        elif content_type == "text/tab-separated-values":
            return csv_tsv.TsvInferrer(max_rows=self.source_config.max_rows)
        elif content_type == "application/json":
            return json.JsonInferrer(max_rows=self.source_config.max_rows)
        elif content_type == "application/avro":
            return avro.AvroInferrer()
        elif extension == ".parquet":
            return parquet.ParquetInferrer()
        elif extension == ".csv":
            return csv_tsv.CsvInferrer(max_rows=self.source_config.max_rows)
        elif extension == ".tsv":
            return csv_tsv.TsvInferrer(max_rows=self.source_config.max_rows)
        elif extension == ".jsonl":
            return json.JsonInferrer(
                max_rows=self.source_config.max_rows, format="jsonl"
            )
        elif extension == ".json":
            return json.JsonInferrer(max_rows=self.source_config.max_rows)
        elif extension == ".avro":
            return avro.AvroInferrer()
        else:
            return None

    def _create_table_operation_aspect(self, table_data: TableData) -> OperationClass:
        reported_time = int(time.time() * 1000)

        operation = OperationClass(
            timestampMillis=reported_time,
            lastUpdatedTimestamp=int(table_data.timestamp.timestamp() * 1000),
            # actor=make_user_urn(table_data.created_by),
            operationType=OperationTypeClass.UPDATE,
        )

        return operation

    def __create_partition_summary_aspect(
        self, partitions: List[Folder]
    ) -> Optional[PartitionsSummaryClass]:
        min_partition = min(partitions, key=lambda x: x.creation_time)
        max_partition = max(partitions, key=lambda x: x.creation_time)

        max_partition_summary: Optional[PartitionSummaryClass] = None

        max_partition_id = max_partition.partition_id_text()
        if max_partition_id is not None:
            max_partition_summary = PartitionSummaryClass(
                partition=max_partition_id,
                createdTime=int(max_partition.creation_time.timestamp() * 1000),
                lastModifiedTime=int(
                    max_partition.modification_time.timestamp() * 1000
                ),
            )

        min_partition_summary: Optional[PartitionSummaryClass] = None
        min_partition_id = min_partition.partition_id_text()
        if min_partition_id is not None:
            min_partition_summary = PartitionSummaryClass(
                partition=min_partition_id,
                createdTime=int(min_partition.creation_time.timestamp() * 1000),
                lastModifiedTime=int(
                    min_partition.modification_time.timestamp() * 1000
                ),
            )

        return PartitionsSummaryClass(
            maxPartition=max_partition_summary, minPartition=min_partition_summary
        )

    def get_external_url(self, table_data: TableData) -> Optional[str]:
        """
        Get the external URL for a table using the configured object store adapter.

        Args:
            table_data: Table data containing path information

        Returns:
            An external URL or None if not applicable
        """
        if self.endpoint_kind == S3EndpointKind.OTHER:
            return None
        # The adapter handles all the URL generation with proper region handling
        return self.object_store_adapter.get_external_url(table_data)

    def ingest_table(
        self, table_data: TableData, path_spec: PathSpec
    ) -> Iterable[MetadataWorkUnit]:
        aspects: List[Optional[_Aspect]] = []

        # remove protocol and any leading or trailing slashes
        browse_path = re.sub(URI_SCHEME_REGEX, "", table_data.table_path).strip("/")

        if self.source_config.convert_urns_to_lowercase:
            browse_path = browse_path.lower()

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

        # Schema is only inferred when the flag is on and the file is non-empty
        # (see the schema block below). Keep schema_inferred_from in lockstep so a
        # dataset never names a source file whose schema was not actually emitted.
        schema_will_be_inferred = (
            self.source_config.enable_schema_inference and table_data.size_in_bytes > 0
        )

        customProperties: Dict[str, str] = {}
        if schema_will_be_inferred:
            logger.info(f"Extracting table schema from file: {table_data.full_path}")
            customProperties["schema_inferred_from"] = str(table_data.full_path)

        min_partition: Optional[Folder] = None
        max_partition: Optional[Folder] = None
        if table_data.partitions:
            min_partition = min(table_data.partitions, key=lambda x: x.creation_time)
            max_partition = max(table_data.partitions, key=lambda x: x.creation_time)

        if not path_spec.sample_files:
            customProperties.update(
                {
                    "number_of_files": str(table_data.number_of_files),
                    "size_in_bytes": str(table_data.size_in_bytes),
                }
            )
        else:
            if table_data.partitions:
                customProperties.update(
                    {
                        "number_of_partitions": str(
                            len(table_data.partitions) if table_data.partitions else 0
                        ),
                    }
                )

        dataset_properties = DatasetPropertiesClass(
            description="",
            name=table_data.display_name,
            customProperties=customProperties,
            created=(
                TimeStamp(time=int(min_partition.creation_time.timestamp() * 1000))
                if min_partition
                else None
            ),
            lastModified=(
                TimeStamp(time=int(max_partition.modification_time.timestamp() * 1000))
                if max_partition
                else None
            ),
            externalUrl=self.get_external_url(table_data),
        )
        aspects.append(dataset_properties)
        if not self.source_config.enable_schema_inference:
            logger.debug(
                f"Skipping schema inference for {table_data.display_name} "
                "because enable_schema_inference is set to False"
            )
        elif schema_will_be_inferred:
            try:
                with PerfTimer() as schema_timer:
                    fields = self.get_fields(table_data, path_spec)
                self.report.schema_inference_time_taken_secs += (
                    schema_timer.elapsed_seconds()
                )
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
                    log=False,
                )
                # Schema was not emitted, so drop the property that names the
                # source file to avoid a dangling schema_inferred_from.
                dataset_properties.customProperties.pop("schema_inferred_from", None)
        else:
            logger.info(
                f"Skipping schema extraction for empty file {table_data.full_path}"
            )

        if (
            self.source_config.use_s3_bucket_tags
            or self.source_config.use_s3_object_tags
        ):
            bucket = get_bucket_name(table_data.table_path)
            key_prefix = (
                get_key_prefix(table_data.table_path)
                if table_data.full_path == table_data.table_path
                else None
            )
            self.report.tables_tagged += 1
            object_tagging_supported = self.tag_read_state.object_tagging_supported
            s3_tags = get_s3_tags(
                bucket,
                key_prefix,
                dataset_urn,
                self.source_config.aws_config,
                self.ctx,
                self.source_config.use_s3_bucket_tags,
                self.source_config.use_s3_object_tags,
                self.source_config.verify_ssl,
                tag_read_state=self.tag_read_state,
            )
            if (
                object_tagging_supported
                and not self.tag_read_state.object_tagging_supported
            ):
                self.report.warning(
                    message="Object storage does not support object tagging; skipping object tags for the rest of this run",
                    context=bucket,
                    log=False,
                )
            if s3_tags:
                aspects.append(s3_tags)

        operation = self._create_table_operation_aspect(table_data)
        aspects.append(operation)

        if table_data.partitions and self.source_config.generate_partition_aspects:
            aspects.append(
                self.__create_partition_summary_aspect(table_data.partitions)
            )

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
        return get_prefix(relative_path)

    def extract_table_name_and_path(
        self, path_spec: PathSpec, path: str
    ) -> Tuple[str, str]:
        # Extract the table name and base path from a path that's been normalized back to the
        # "s3://" scheme that matches the path_spec
        table_name, table_path = path_spec.extract_table_name_and_path(
            self._normalize_uri_for_pattern_matching(path)
        )
        # Then convert the table base path back to the original scheme
        scheme = re.match(URI_SCHEME_REGEX, path)
        if scheme:
            table_path = re.sub(URI_SCHEME_REGEX, scheme[0], table_path)

        return table_name, table_path

    def extract_table_data(
        self,
        path_spec: PathSpec,
        browse_path: BrowsePath,
    ) -> TableData:
        path = browse_path.file
        partitions = browse_path.partitions
        logger.debug(f"Getting table data for path: {path}")
        table_name, table_path = self.extract_table_name_and_path(path_spec, path)
        return TableData(
            display_name=table_name,
            is_s3=self.is_s3_platform(),
            full_path=path,
            partitions=partitions,
            max_partition=partitions[-1] if partitions else None,
            min_partition=partitions[0] if partitions else None,
            timestamp=browse_path.timestamp,
            table_path=table_path,
            number_of_files=1,
            size_in_bytes=(
                browse_path.size
                if browse_path.size
                else sum(
                    [
                        partition.size if partition.size else 0
                        for partition in partitions
                    ]
                )
            ),
            content_type=browse_path.content_type,
        )

    def resolve_templated_folders(self, prefix: str) -> Iterable[str]:
        return resolve_templated_folders(prefix, self.source_config.aws_config)

    def _unstructured_dataset_name(self, uri: str) -> str:
        name = re.sub(URI_SCHEME_REGEX, "", uri).strip("/")
        return name.lower() if self.source_config.convert_urns_to_lowercase else name

    def _unstructured_external_url(self, uri: str) -> Optional[str]:
        if self.endpoint_kind == S3EndpointKind.OTHER:
            return None
        return self.object_store_adapter.get_external_url(
            FilePaths(table_path=uri, full_path=uri)
        )

    def _process_unstructured(self, path_spec: PathSpec) -> Iterable[MetadataWorkUnit]:
        if self.source_config.aws_config is None:
            raise ValueError("AWS config is required for unstructured path specs")
        # A GCS source runs this class with its gs:// includes rewritten to s3://;
        # its files keep gs:// URIs.
        scheme = "gs://" if self.source_config.platform == PLATFORM_GCS else "s3://"
        lister = S3ObjectLister(
            self.source_config.aws_config.get_s3_client(self.source_config.verify_ssl),
            scheme=scheme,
        )
        emitter = FileObjectEmitter(
            self.container_WU_creator,
            dataset_name=self._unstructured_dataset_name,
            external_url=self._unstructured_external_url,
        )
        include = re.sub(URI_SCHEME_REGEX, scheme, path_spec.include)
        if path_spec.exclude:
            # Excludes are matched against the file URIs, which keep their scheme,
            # and only * and ** are wildcards, as in the include.
            # Revalidated rather than copied: PathSpec caches derived values.
            path_spec = PathSpec.model_validate(
                {
                    **path_spec.model_dump(),
                    "exclude": [
                        literal_except_wildcards(
                            re.sub(URI_SCHEME_REGEX, scheme, exclude)
                        )
                        for exclude in path_spec.exclude
                    ],
                }
            )
        keeper = CatalogedFileKeeper(
            self.unstructured_state_provider or self.state_provider,
            self.source_config.platform,
        )
        yield from unstructured_workunits(
            path_spec,
            include,
            lister,
            emitter,
            self.report,
            keeper,
            self.source_config.max_workers,
        )

    def _process_folders(self, path_spec: PathSpec) -> Iterable[MetadataWorkUnit]:
        """Emit folder Containers for a folders-only path spec, to the depth defined by
        the wildcards in `include`. Lists only folders (CommonPrefixes) — never objects."""
        logger.info(f"Processing folders-only path spec: {path_spec.include}")
        for folder_uri in self.resolve_templated_folders(path_spec.glob_include):
            if not path_spec.folder_allowed(
                self._normalize_uri_for_pattern_matching(folder_uri)
            ):
                logger.debug(f"Skipping folder excluded by path_spec: {folder_uri}")
                continue
            self.report.report_folder_scanned()
            yield from self.container_WU_creator.create_folder_containers(
                folder_uri.rstrip("/")
            )

    def get_dir_to_process(
        self,
        uri: str,
        path_spec: PathSpec,
        min: bool = False,
    ) -> List[str]:
        # Add any remaining parts of the path_spec before globs, excluding the
        # final filename component, to the URI and prefix so that we don't
        # unnecessarily list too many objects.
        if not uri.endswith("/"):
            uri += "/"
        remaining = posixpath.dirname(path_spec.get_remaining_glob_include(uri)).split(
            "*"
        )[0]
        uri += posixpath.dirname(remaining)
        prefix = posixpath.basename(remaining)

        # Check if we're at the end of the include path. If so, no need to list sub-folders.
        if path_spec.has_correct_number_of_directory_components(uri):
            return [uri]

        logger.debug(f"get_dir_to_process listing folders {uri=} {prefix=}")
        iterator = list_folders_path(
            s3_uri=uri,
            startswith=prefix,
            aws_config=self.source_config.aws_config,
        )
        sorted_dirs = sorted(
            iterator,
            key=lambda dir: functools.cmp_to_key(partitioned_folder_comparator)(
                dir.name
            ),
            reverse=not min,
        )
        folders = []
        for dir in sorted_dirs:
            if path_spec.dir_allowed(dir.path):
                folders_list = self.get_dir_to_process(
                    uri=dir.path,
                    path_spec=path_spec,
                    min=min,
                )
                folders.extend(folders_list)
                if path_spec.traversal_method != FolderTraversalMethod.ALL:
                    return folders
        if folders:
            return folders
        else:
            return [uri]

    def get_folder_info(
        self,
        path_spec: PathSpec,
        uri: str,
    ) -> Iterable[Folder]:
        """
        Retrieves all the folders in a path by recursively listing all the files under the
        given URI.

        A folder has creation and modification times, size, and a sample file path.
        - Creation time is the earliest creation time of all files in the folder.
        - Modification time is the latest modification time of all files in the folder.
        - Size is the sum of all file sizes in the folder.
        - Sample file path is used for schema inference later. (sample file is the latest created file in the folder)

        Parameters:
        path_spec (PathSpec): The path specification used to determine partitioning.
        uri (str): The path in the S3 bucket to list objects from.

        Returns:
        List[Folder]: A list of Folder objects representing the partitions found.
        """

        def _is_allowed_path(path_spec_: PathSpec, s3_uri: str) -> bool:
            # Normalize URI for pattern matching
            normalized_uri = self._normalize_uri_for_pattern_matching(s3_uri)

            allowed = path_spec_.allowed(normalized_uri)
            if not allowed:
                logger.debug(f"File {s3_uri} not allowed and skipping")
                self.report.report_file_dropped(s3_uri)
            return allowed

        # Add any remaining parts of the path_spec before globs to the URI and prefix,
        # so that we don't unnecessarily list too many objects.
        if not uri.endswith("/"):
            uri += "/"
        remaining = path_spec.get_remaining_glob_include(uri).split("*")[0]
        uri += posixpath.dirname(remaining)
        prefix = posixpath.basename(remaining)

        # Process objects in a memory-efficient streaming fashion
        # Instead of loading all objects into memory, we'll accumulate folder data incrementally
        folder_data: Dict[str, FolderInfo] = {}  # dirname -> FolderInfo

        logger.info(f"Listing objects under {repr(uri)} with {prefix=}")

        with PerfTimer() as listing_timer:
            try:
                for obj in list_objects_recursive_path(
                    uri, startswith=prefix, aws_config=self.source_config.aws_config
                ):
                    self.report.objects_listed += 1
                    s3_path = self.create_s3_path(obj.bucket_name, obj.key)

                    if not _is_allowed_path(path_spec, s3_path):
                        continue

                    # Extract the directory name (folder) from the object key
                    dirname = obj.key.rsplit("/", 1)[0]

                    # Initialize folder data if we haven't seen this directory before
                    if dirname not in folder_data:
                        folder_data[dirname] = FolderInfo(
                            objects=[],
                            total_size=0,
                            min_time=obj.last_modified,
                            max_time=obj.last_modified,
                            latest_obj=obj,
                        )

                    # Update folder statistics incrementally
                    folder_info = folder_data[dirname]
                    folder_info.objects.append(obj)
                    folder_info.total_size += obj.size

                    # Track min/max times and latest object
                    if obj.last_modified < folder_info.min_time:
                        folder_info.min_time = obj.last_modified
                    if obj.last_modified > folder_info.max_time:
                        folder_info.max_time = obj.last_modified
                        folder_info.latest_obj = obj
            finally:
                # Record elapsed even if listing raises mid-stream.
                self.report.listing_time_taken_secs += listing_timer.elapsed_seconds()

        # Yield folders after processing all objects
        for _dirname, folder_info in folder_data.items():
            latest_obj = folder_info.latest_obj
            max_file_s3_path = self.create_s3_path(
                latest_obj.bucket_name, latest_obj.key
            )

            # If partition_id is None, it means the folder is not a partition
            partition_id = path_spec.get_partition_from_path(
                self._normalize_uri_for_pattern_matching(max_file_s3_path)
            )

            yield Folder(
                partition_id=partition_id,
                is_partition=bool(partition_id),
                creation_time=folder_info.min_time,
                modification_time=folder_info.max_time,
                sample_file=max_file_s3_path,
                size=folder_info.total_size,
            )

    def create_s3_path(self, bucket_name: str, key: str) -> str:
        return f"s3://{bucket_name}/{key}"

    def s3_browser(self, path_spec: PathSpec, sample_size: int) -> Iterable[BrowsePath]:
        """
        Main entry point for browsing S3 objects and creating table-level datasets.

        This method determines whether to use templated processing (for paths with {table})
        or simple file-by-file processing (for paths without templates).

        Args:
            path_spec: Configuration specifying the S3 path pattern to scan
            sample_size: Number of files to sample (used in simple processing)

        Returns:
            Iterator of BrowsePath objects representing datasets to be created

        Examples:
            - Templated: s3://bucket/data/*/{table}/** -> Groups files by table
            - Simple: s3://bucket/data/*.csv -> Processes individual files
        """
        if self.source_config.aws_config is None:
            raise ValueError("aws_config not set. Cannot browse s3")

        logger.info(f"Processing path spec: {path_spec.include}")

        # Check if we have {table} template in the path
        has_table_template = "{table}" in path_spec.include

        logger.info(f"Has table template: {has_table_template}")

        if has_table_template:
            logger.info("Using templated path processing")
            # Always use templated processing when {table} is present
            # This groups files under table-level datasets
            yield from self._process_templated_path(path_spec)
        else:
            logger.info("Using simple path processing")
            # Only use simple processing for non-templated paths
            # This creates individual file-level datasets
            yield from self._process_simple_path(path_spec)

    def _process_templated_path(self, path_spec: PathSpec) -> Iterable[BrowsePath]:
        """
        Process S3 paths containing {table} templates to create table-level datasets.

        This method handles complex path patterns with wildcards and templates by:
        1. Replacing template placeholders with stars (except {table})
        2. Resolving wildcards in the path up to the {table} marker
        3. Finding all potential table folders under each resolved path
        4. Applying configurable partition traversal strategy (ALL, MAX, MIN_MAX)
        5. Aggregating files from selected partitions under each table
        6. Creating one dataset per table (not per file)

        Args:
            path_spec: Path specification with {table} template

        Yields:
            BrowsePath: One per table (not per file), containing aggregated metadata
        """

        if self.source_config.aws_config is None:
            raise ValueError("aws_config not set. Cannot browse s3")
        s3 = self.source_config.aws_config.get_s3_resource(
            self.source_config.verify_ssl
        )

        # Find the part before {table}
        table_marker = "{table}"
        if table_marker not in path_spec.include:
            logger.info("No {table} marker found in path")
            return

        prefix_before_table = table_marker_prefix(path_spec.include)
        logger.info(f"Prefix before table: {prefix_before_table}")

        try:
            # STEP 2: Resolve ALL wildcards in the path up to {table}
            # This converts patterns like "s3://data/*/logs/" to actual paths like ["s3://data/2023/logs/", "s3://data/2024/logs/"]
            resolved_prefixes = list(
                self.resolve_templated_folders(prefix_before_table)
            )
            logger.info(f"Resolved prefixes: {resolved_prefixes}")

            # STEP 3: Process each resolved prefix to find table folders
            for resolved_prefix in resolved_prefixes:
                logger.info(f"Processing resolved prefix: {resolved_prefix}")

                # Get all folders that could be tables under this resolved prefix
                # These are the actual table names (e.g., "users", "events", "logs")
                table_folders = list(
                    list_folders_path(
                        resolved_prefix, aws_config=self.source_config.aws_config
                    )
                )
                logger.debug(
                    f"Found table folders under {resolved_prefix}: {[folder.name for folder in table_folders]}"
                )

                # STEP 4: Process each table folder to create a table-level dataset
                for folder in table_folders:
                    logger.info(f"Processing table path: {folder.path}")

                    # Extract table name using the ORIGINAL path spec pattern matching (not the modified one)
                    # This uses the compiled regex pattern to extract the table name from the full path
                    table_name, _ = self.extract_table_name_and_path(
                        path_spec, folder.path
                    )

                    # Apply table name filtering if configured
                    if not path_spec.tables_filter_pattern.allowed(table_name):
                        logger.debug(f"Table '{table_name}' not allowed and skipping")
                        continue

                    # STEP 5: Handle partition traversal based on configuration
                    dirs_to_process = []

                    if path_spec.traversal_method == FolderTraversalMethod.ALL:
                        # Process ALL partitions (original behavior)
                        dirs_to_process = [folder.path]
                        logger.debug(
                            f"Processing ALL partition folders under: {folder.path}"
                        )

                    else:
                        # Use the original get_dir_to_process logic for MIN/MAX
                        if (
                            path_spec.traversal_method == FolderTraversalMethod.MIN_MAX
                            or path_spec.traversal_method == FolderTraversalMethod.MAX
                        ):
                            # Get MAX partition using original logic
                            dirs_to_process_max = self.get_dir_to_process(
                                uri=folder.path,
                                path_spec=path_spec,
                                min=False,
                            )
                            if dirs_to_process_max:
                                dirs_to_process.extend(dirs_to_process_max)
                                logger.debug(
                                    f"Added MAX partition: {dirs_to_process_max}"
                                )

                        if path_spec.traversal_method == FolderTraversalMethod.MIN_MAX:
                            # Get MIN partition using original logic
                            dirs_to_process_min = self.get_dir_to_process(
                                uri=folder.path,
                                path_spec=path_spec,
                                min=True,
                            )
                            if dirs_to_process_min:
                                dirs_to_process.extend(dirs_to_process_min)
                                logger.debug(
                                    f"Added MIN partition: {dirs_to_process_min}"
                                )

                    # Process the selected partitions
                    all_folders = []
                    for partition_path in dirs_to_process:
                        logger.info(f"Scanning files in partition: {partition_path}")
                        partition_files = list(
                            self.get_folder_info(path_spec, partition_path)
                        )
                        all_folders.extend(partition_files)

                    if all_folders:
                        # Use the most recent file across all processed partitions
                        latest_file = max(
                            all_folders, key=lambda x: x.modification_time
                        )

                        # Get partition information
                        partitions = [f for f in all_folders if f.is_partition]

                        # Calculate total size of processed partitions
                        total_size = sum(f.size for f in all_folders)

                        # Create ONE BrowsePath per table
                        # The key insight: we need to provide the sample file for schema inference
                        # but the table path should be extracted correctly by extract_table_name_and_path
                        yield BrowsePath(
                            file=latest_file.sample_file,  # Sample file for schema inference
                            timestamp=latest_file.modification_time,  # Latest timestamp
                            size=total_size,  # Size of processed partitions
                            partitions=partitions,  # Partition metadata
                        )
                    else:
                        logger.warning(
                            f"No files found in processed partitions for table {table_name}"
                        )

        except Exception as e:
            if isinstance(e, s3.meta.client.exceptions.NoSuchBucket):
                self.get_report().warning(
                    "Missing bucket",
                    f"No bucket found {e.response['Error'].get('BucketName')}",
                    log=False,
                )
                return
            logger.error(f"Error in _process_templated_path: {e}")
            raise e

    def _process_simple_path(self, path_spec: PathSpec) -> Iterable[BrowsePath]:
        """
        Process simple S3 paths without {table} templates to create file-level datasets.

        This method handles straightforward file patterns by:
        1. Listing all files matching the pattern
        2. Creating one dataset per file
        3. No aggregation or grouping is performed

        Use Cases:
        - Individual file processing: s3://bucket/data/*.csv
        - Direct file paths: s3://bucket/data/myfile.json
        - Patterns without table grouping: s3://bucket/logs/*.log

        Args:
            path_spec: Path specification without {table} template

        Yields:
            BrowsePath: One per file, containing individual file metadata

        Example Output:
            - BrowsePath(file="data/file1.csv", size=1000, partitions=[])
            - BrowsePath(file="data/file2.csv", size=2000, partitions=[])
        """

        if self.source_config.aws_config is None:
            raise ValueError("aws_config not set")
        s3 = self.source_config.aws_config.get_s3_resource(
            self.source_config.verify_ssl
        )

        path_spec.sample_files = False  # Disable sampling for simple paths

        # Extract the prefix from the path spec (stops at first wildcard)
        dirname, basename_startswith = listing_prefix(path_spec.include)

        # Iterate through all objects in the bucket matching the prefix
        for obj in list_objects_recursive_path(
            dirname,
            startswith=basename_startswith,
            aws_config=self.source_config.aws_config,
        ):
            s3_path = self.create_s3_path(obj.bucket_name, obj.key)

            # Get content type if configured
            content_type = None
            if self.source_config.use_s3_content_type:
                content_type = s3.Object(obj.bucket_name, obj.key).content_type

            # Create one BrowsePath per file
            yield BrowsePath(
                file=s3_path,
                timestamp=obj.last_modified,
                size=obj.size,
                partitions=[],  # No partitions in simple mode
                content_type=content_type,
            )

    def local_browser(self, path_spec: PathSpec) -> Iterable[BrowsePath]:
        prefix = self.get_prefix(path_spec.include)
        if os.path.isfile(prefix):
            logger.debug(f"Scanning single local file: {prefix}")
            yield BrowsePath(
                file=prefix,
                timestamp=datetime.utcfromtimestamp(os.path.getmtime(prefix)),
                size=os.path.getsize(prefix),
                partitions=[],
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
                    yield BrowsePath(
                        file=full_path,
                        timestamp=datetime.utcfromtimestamp(
                            os.path.getmtime(full_path)
                        ),
                        size=os.path.getsize(full_path),
                        partitions=[],
                    )

    @contextlib.contextmanager
    def _account_scope(self, account: S3AccountConfig) -> Iterator[None]:
        """Point the source at one account for the duration of the block.

        The listing, tagging and profiling helpers all read self.source_config,
        so the account's config is swapped in rather than threaded through them.
        """
        recipe_config = self.source_config
        recipe_container_wu_creator = self.container_WU_creator
        profiling = recipe_config.is_profiling_enabled()
        recipe_profiler_aws_config = self.profiler.aws_config if profiling else None
        account_aws_config = recipe_config.aws_config_for_account(account)
        try:
            self.source_config = recipe_config.model_copy(
                update={
                    "aws_config": account_aws_config,
                    "aws_accounts": [],
                }
            )
            self.container_WU_creator = self._new_container_wu_creator(
                bucket_parent_key=self._account_key(account)
            )
            if profiling:
                self.profiler.aws_config = account_aws_config
            yield
        finally:
            account_aws_config.close_cached_s3_clients()
            self.source_config = recipe_config
            self.container_WU_creator = recipe_container_wu_creator
            if profiling:
                self.profiler.aws_config = recipe_profiler_aws_config

    def _ingest_account(self, account: S3AccountConfig) -> Iterable[MetadataWorkUnit]:
        # A failure is reported and the next path spec or account carries on. Any
        # reported failure also keeps stale-entity removal from running, so no
        # account's existing metadata is soft-deleted after a partial run.
        context = f"account={account.account_id}, role={account.aws_role.RoleArn}"
        failed = False
        emitted = 0
        try:
            with self._account_scope(account):
                for path_spec in self.source_config.path_specs:
                    spec_context = f"{context}, path_spec={path_spec.include}"
                    try:
                        for wu in self._ingest_path_spec(path_spec):
                            if not emitted:
                                # Only once the role has worked, so a denied account
                                # does not appear as an empty container.
                                yield from self._account_container(account)
                            emitted += 1
                            yield wu
                    except (BotoCoreError, ClientError) as e:
                        failed = True
                        self.report.failure(
                            title="Failed to read an AWS account",
                            message="Could not assume the account's role or list its "
                            "S3 data. Check the role's trust policy and S3 permissions.",
                            context=spec_context,
                            exc=e,
                        )
                    except Exception as e:
                        failed = True
                        self.report.failure(
                            title="Unexpected error while ingesting an AWS account",
                            message="Ingestion of this path spec stopped for the account.",
                            context=spec_context,
                            exc=e,
                        )
        except Exception as e:
            failed = True
            self.report.failure(
                title="Could not set up AWS account",
                message="The account's AWS configuration could not be built.",
                context=context,
                exc=e,
            )

        if failed:
            self.report.aws_accounts_failed.append(account.account_id)
            stateful = self.source_config.stateful_ingestion
            if stateful and stateful.enabled and stateful.remove_stale_metadata:
                self.report.stale_removal_skipped_due_to_account_failures = True
            return
        self.report.aws_accounts_ingested += 1
        if not emitted:
            self.report.warning(
                title="AWS account produced no metadata",
                message="The account's role worked but nothing matched the path specs. "
                "Check the role belongs to the intended account.",
                context=context,
            )

    def _ingest_path_specs(self) -> Iterable[MetadataWorkUnit]:
        assert self.source_config.path_specs
        for path_spec in self.source_config.path_specs:
            yield from self._ingest_path_spec(path_spec)

    def _ingest_path_spec(self, path_spec: PathSpec) -> Iterable[MetadataWorkUnit]:
        if path_spec.unstructured.enabled:
            yield from self._process_unstructured(path_spec)
            return
        if path_spec.emit_folders_only:
            yield from self._process_folders(path_spec)
            return

        file_browser = (
            self.s3_browser(path_spec, self.source_config.number_of_files_to_sample)
            if self.is_s3_platform()
            else self.local_browser(path_spec)
        )
        table_dict: Dict[str, TableData] = {}
        for browse_path in file_browser:
            # Normalize URI for pattern matching
            normalized_file_path = self._normalize_uri_for_pattern_matching(
                browse_path.file
            )

            if not path_spec.allowed(
                normalized_file_path,
                ignore_ext=self.is_s3_platform()
                and self.source_config.use_s3_content_type,
            ):
                continue
            table_data = self.extract_table_data(path_spec, browse_path)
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
                    table_dict[table_data.table_path].timestamp < table_data.timestamp
                ) and (table_data.size_in_bytes > 0):
                    table_dict[table_data.table_path].full_path = table_data.full_path
                    table_dict[table_data.table_path].timestamp = table_data.timestamp

        for _, table_data in table_dict.items():
            yield from self.ingest_table(table_data, path_spec)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        with PerfTimer() as timer:
            if self.source_config.aws_accounts:
                for account in self.source_config.aws_accounts:
                    yield from self._ingest_account(account)
            else:
                yield from self._ingest_path_specs()

            if not self.source_config.is_profiling_enabled():
                return

            total_time_taken = timer.elapsed_seconds()

            logger.info(
                f"Profiling {len(self.profiling_times_taken)} table(s) finished in {total_time_taken:.3f} seconds"
            )

            time_percentiles: Dict[str, float] = {}

            if len(self.profiling_times_taken) > 0:
                percentiles = [50, 75, 95, 99]
                percentile_values = stats.calculate_percentiles(
                    self.profiling_times_taken, percentiles
                )

                time_percentiles = {
                    f"table_time_taken_p{percentile}": stats.discretize(
                        percentile_values[percentile]
                    )
                    for percentile in percentiles
                }

            telemetry.telemetry_instance.ping(
                "data_lake_profiling_summary",
                # bucket by taking floor of log of time taken
                {
                    "total_time_taken": stats.discretize(total_time_taken),
                    "count": stats.discretize(len(self.profiling_times_taken)),
                    "platform": self.source_config.platform,
                    **time_percentiles,
                },
            )

    def is_s3_platform(self):
        return self.source_config.platform == "s3"

    def strip_s3_prefix(self, s3_uri: str) -> str:
        """Strip S3 prefix from URI. Can be overridden by adapters for other platforms."""
        return strip_s3_prefix(s3_uri)

    def _normalize_uri_for_pattern_matching(self, uri: str) -> str:
        """Normalize URI for pattern matching. Can be overridden by adapters for other platforms."""
        return uri

    def get_report(self):
        return self.report

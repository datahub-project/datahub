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
    Set,
    Tuple,
    TypeVar,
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
from datahub.ingestion.source.aws.aws_common import (
    aws_error_code,
    is_skippable_aws_request_error,
)
from datahub.ingestion.source.aws.s3_boto_utils import (
    DirEntry,
    S3TagReadState,
    get_s3_tags,
    list_folders_path,
    list_objects_recursive_path,
)
from datahub.ingestion.source.aws.s3_listing import (
    S3FolderLister,
    simple_listing_roots,
)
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
    ContainerWUCreator,
    SkippedPaths,
    add_partition_columns_to_schema,
    report_skipped_listing,
)
from datahub.ingestion.source.data_lake_common.object_store import (
    create_object_store_adapter,
)
from datahub.ingestion.source.data_lake_common.path_listing import (
    ListingPrefix,
    get_prefix,
    listing_prefix,
    resolve_templated_folders,
    table_marker_prefix,
)
from datahub.ingestion.source.data_lake_common.path_spec import (
    FolderTraversalMethod,
    PathSpec,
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
    from mypy_boto3_s3 import S3Client, S3ServiceResource

# Botocore errors a listing call can raise; which are skipped is decided per error.
_AWS_LISTING_ERRORS = (BotoCoreError, ClientError)
# A bucket segment with any of these is a pattern (wildcard or named variable), the
# same two the listing walk expands.
_BUCKET_PATTERN_CHARS = ("*", "{")
_T = TypeVar("_T")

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
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
class S3Source(StatefulIngestionSourceBase):
    source_config: DataLakeSourceConfig
    report: DataLakeSourceReport
    profiling_times_taken: List[float]
    container_WU_creator: ContainerWUCreator
    object_store_adapter: Any

    def __init__(
        self,
        config: DataLakeSourceConfig,
        ctx: PipelineContext,
        state_provider: Optional[StateProviderWrapper] = None,
    ):
        super().__init__(config, ctx)
        if state_provider is not None:
            # A source wrapping this one (GCS) runs stale removal on its own state,
            # so skipped listings keep and read from that.
            self.state_provider = state_provider
        self.source_config = config
        self.report = DataLakeSourceReport()
        self.profiling_times_taken = []
        self.container_WU_creator = self._new_container_wu_creator()
        # Set while one AWS account is being read, so listing errors name it.
        self._listing_error_account: Optional[str] = None
        self._bucket_list_failures = 0
        # Buckets that answered NoSuchBucket, buckets with any other failed listing,
        # and buckets a listing returned an entry for or completed on. Only the last
        # shows the endpoint is right: a bucket can be in all three.
        self._missing_buckets: Set[str] = set()
        self._unread_buckets: Set[str] = set()
        self.skipped_paths = SkippedPaths(
            self.source_config.platform,
            self.source_config.platform_instance,
            self.source_config.env,
            # Looked up on each call, so a state provider passed in is the one read.
            lambda: self.state_provider.previous_stale_urns(),
        )
        self._read_buckets: Set[str] = set()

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
                file_types=path_spec.file_types,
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
            extension = entry.suffix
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
        listed: List[str] = []
        failed: Set[str] = set()

        def on_listing_error(uri: str, e: Exception) -> None:
            failed.add(uri)
            self._report_listing_error(uri, e)

        try:
            yield from resolve_templated_folders(
                prefix,
                S3FolderLister(self.source_config.aws_config),
                on_listing=listed.append,
                on_listing_error=on_listing_error,
            )
        finally:
            # A listing of the walk's own that worked shows the store holds the
            # bucket, even when nothing under it matched or every deeper one failed.
            # A prefix without a wildcard is never listed here, so it proves nothing.
            if self.is_s3_platform():
                for uri in listed:
                    if uri not in failed and get_bucket_name(uri):
                        self._read_buckets.add(get_bucket_name(uri))

    def _record_read(self, uri: str, entries: Iterable[_T]) -> Iterator[_T]:
        # An entry that came back, or an empty listing that completed, shows the
        # store holds this bucket, even when a later page then fails.
        bucket = get_bucket_name(uri)
        for entry in entries:
            self._read_buckets.add(bucket)
            yield entry
        self._read_buckets.add(bucket)

    def _report_listing_error(self, uri: str, e: Exception) -> None:
        # A rejected credential or a configuration error fails every path the same
        # way, so it stops the walk and is reported once for the account or path spec.
        if not is_skippable_aws_request_error(e):
            raise e
        account = self._listing_error_account
        context = f"account={account}, path={uri}" if account else uri
        if not get_bucket_name(uri):
            self._bucket_list_failures += 1
            # Listing the buckets themselves failed: nothing of the path spec was read,
            # and the cause (a missing ListAllMyBuckets permission) will not go away.
            self.report.failure(
                title="Failed to list S3 buckets",
                message="Listing the buckets that match this path spec failed, so the "
                "path spec was skipped.",
                context=context,
                exc=e,
            )
            return
        self.report.paths_skipped_on_listing_error += 1
        if isinstance(e, ClientError) and aws_error_code(e) == "NoSuchBucket":
            # Not kept, so stale removal cleans up a bucket that was deleted. An
            # endpoint pointed at the wrong store answers NoSuchBucket for every
            # bucket instead; _no_named_bucket_read turns that into a failure.
            self._missing_buckets.add(get_bucket_name(uri))
            self.report.warning(
                title="Missing bucket",
                message="The bucket does not exist, so it was skipped. Its datasets "
                "from the previous run are left to stale-metadata removal.",
                context=context,
            )
            return
        self._unread_buckets.add(get_bucket_name(uri))
        report_skipped_listing(
            self.report,
            self.state_provider,
            self.skipped_paths,
            title="Failed to list S3 path",
            message="Listing this path failed, so it was skipped and its datasets from "
            "the previous run were kept from stale-metadata removal.",
            scope=context,
            dataset_name_prefix=re.sub(URI_SCHEME_REGEX, "", uri).strip("/"),
            exc=e,
        )

    def _no_named_bucket_read(self) -> bool:
        # Only a named bucket that was read shows the endpoint is the right one: on a
        # wrong store a name someone else owns answers AccessDenied, not NoSuchBucket.
        # A bucket wildcard is taken as read, since the store listed its buckets; that
        # cannot catch credentials for the wrong account, which list their own.
        # aws_accounts requires bucket wildcards, so this never fires per account.
        if not self._missing_buckets or not self.is_s3_platform():
            return False
        named: Set[str] = set()
        for path_spec in self.source_config.path_specs:
            bucket = get_bucket_name(path_spec.include)
            if not bucket or any(char in bucket for char in _BUCKET_PATTERN_CHARS):
                return False
            named.add(bucket)
        if named & self._read_buckets:
            return False
        return bool(named) and named <= self._missing_buckets | self._unread_buckets

    def _report_no_named_bucket_read(self) -> None:
        self.report.failure(
            title="None of the named buckets could be read",
            message="Every bucket the path specs name was missing or could not be "
            "listed, so the endpoint, region, tenant or credentials most likely point "
            "at a different object store. Nothing was soft-deleted.",
            context=f"missing: {', '.join(sorted(self._missing_buckets))}",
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
        iterator = self._record_read(
            uri,
            list_folders_path(
                s3_uri=uri,
                startswith=prefix,
                aws_config=self.source_config.aws_config,
            ),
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
                for obj in self._record_read(
                    uri,
                    list_objects_recursive_path(
                        uri, startswith=prefix, aws_config=self.source_config.aws_config
                    ),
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

        # Find the part before {table}
        table_marker = "{table}"
        if table_marker not in path_spec.include:
            logger.info("No {table} marker found in path")
            return

        prefix_before_table = table_marker_prefix(path_spec.include)
        logger.info(f"Prefix before table: {prefix_before_table}")

        resolved_prefixes = list(self.resolve_templated_folders(prefix_before_table))
        logger.info(f"Resolved prefixes: {resolved_prefixes}")

        # One unreadable bucket or prefix must not stop the rest of the path spec.
        for resolved_prefix in resolved_prefixes:
            try:
                yield from self._templated_prefix_browse_paths(
                    path_spec, resolved_prefix
                )
            except _AWS_LISTING_ERRORS as e:
                self._report_listing_error(resolved_prefix, e)

    def _templated_prefix_browse_paths(
        self, path_spec: PathSpec, resolved_prefix: str
    ) -> Iterable[BrowsePath]:
        logger.info(f"Processing resolved prefix: {resolved_prefix}")

        table_folders = list(
            self._record_read(
                resolved_prefix,
                list_folders_path(
                    resolved_prefix, aws_config=self.source_config.aws_config
                ),
            )
        )
        logger.debug(
            f"Found table folders under {resolved_prefix}: {[folder.name for folder in table_folders]}"
        )

        for folder in table_folders:
            try:
                browse_path = self._table_folder_browse_path(path_spec, folder)
            except _AWS_LISTING_ERRORS as e:
                self._report_listing_error(folder.path, e)
                continue
            if browse_path:
                yield browse_path

    def _table_folder_browse_path(
        self, path_spec: PathSpec, folder: DirEntry
    ) -> Optional[BrowsePath]:
        logger.info(f"Processing table path: {folder.path}")

        # Matched against the original include, not the widened prefix that was listed.
        table_name, _ = self.extract_table_name_and_path(path_spec, folder.path)

        if not path_spec.tables_filter_pattern.allowed(table_name):
            logger.debug(f"Table '{table_name}' not allowed and skipping")
            return None

        traversal = path_spec.traversal_method
        if traversal == FolderTraversalMethod.ALL:
            logger.debug(f"Processing ALL partition folders under: {folder.path}")
            dirs_to_process = [folder.path]
        else:
            dirs_to_process = self.get_dir_to_process(
                uri=folder.path, path_spec=path_spec, min=False
            )
            if traversal == FolderTraversalMethod.MIN_MAX:
                dirs_to_process += self.get_dir_to_process(
                    uri=folder.path, path_spec=path_spec, min=True
                )

        all_folders: List[Folder] = []
        for partition_path in dirs_to_process:
            logger.info(f"Scanning files in partition: {partition_path}")
            all_folders.extend(self.get_folder_info(path_spec, partition_path))

        if not all_folders:
            logger.warning(
                f"No files found in processed partitions for table {table_name}"
            )
            return None

        latest_file = max(all_folders, key=lambda x: x.modification_time)
        # The file is only the schema-inference sample; the table path comes from
        # extract_table_name_and_path.
        return BrowsePath(
            file=latest_file.sample_file,
            timestamp=latest_file.modification_time,
            size=sum(f.size for f in all_folders),
            partitions=[f for f in all_folders if f.is_partition],
        )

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

        try:
            roots = list(
                simple_listing_roots(path_spec.include, self.source_config.aws_config)
            )
        except _AWS_LISTING_ERRORS as e:
            self._report_listing_error(listing_prefix(path_spec.include).prefix, e)
            return
        for root in roots:
            try:
                yield from self._simple_prefix_browse_paths(root, s3)
            except _AWS_LISTING_ERRORS as e:
                self._report_listing_error(root.prefix, e)

    def _simple_prefix_browse_paths(
        self, root: ListingPrefix, s3: "S3ServiceResource"
    ) -> Iterable[BrowsePath]:
        for obj in self._record_read(
            root.prefix,
            list_objects_recursive_path(
                root.prefix,
                startswith=root.startswith,
                aws_config=self.source_config.aws_config,
            ),
        ):
            s3_path = self.create_s3_path(obj.bucket_name, obj.key)

            # Get content type if configured
            content_type = None
            if self.source_config.use_s3_content_type:
                content_type = self._content_type(s3, obj.bucket_name, obj.key)

            # Create one BrowsePath per file
            yield BrowsePath(
                file=s3_path,
                timestamp=obj.last_modified,
                size=obj.size,
                partitions=[],  # No partitions in simple mode
                content_type=content_type,
            )

    def _content_type(
        self, s3: "S3ServiceResource", bucket_name: str, key: str
    ) -> Optional[str]:
        # A denied HeadObject on one object must not stop the listing it is part of.
        try:
            return s3.Object(bucket_name, key).content_type
        except _AWS_LISTING_ERRORS as e:
            if not is_skippable_aws_request_error(e):
                raise
            # Warning contexts are capped, so the counter shows the full scale.
            self.report.num_content_type_lookups_failed += 1
            self.report.warning(
                title="Failed to read S3 object content type",
                message="The object's schema is inferred from its file extension.",
                context=self.create_s3_path(bucket_name, key),
                exc=e,
            )
            return None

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
            self._listing_error_account = account.account_id
            if profiling:
                self.profiler.aws_config = account_aws_config
            yield
        finally:
            account_aws_config.close_cached_s3_clients()
            self.source_config = recipe_config
            self._listing_error_account = None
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
        unreadable_specs = 0
        bucket_list_failures_before = self._bucket_list_failures
        try:
            with self._account_scope(account):
                for path_spec in self.source_config.path_specs:
                    spec_context = f"{context}, path_spec={path_spec.include}"
                    skipped_before = self.report.paths_skipped_on_listing_error
                    spec_emitted = 0
                    try:
                        for wu in self._ingest_path_spec(path_spec):
                            if not emitted:
                                # Only once the role has worked, so a denied account
                                # does not appear as an empty container.
                                yield from self._account_container(account)
                            emitted += 1
                            spec_emitted += 1
                            yield wu
                    except (BotoCoreError, ClientError) as e:
                        failed = True
                        self.report.failure(
                            title="Failed to read an AWS account",
                            message="Could not read the account with its role. Check "
                            "the role's trust policy, its S3 permissions and the "
                            "connection settings.",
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
                    if (
                        not spec_emitted
                        and self.report.paths_skipped_on_listing_error > skipped_before
                    ):
                        unreadable_specs += 1
        except Exception as e:
            failed = True
            self.report.failure(
                title="Could not set up AWS account",
                message="The account's AWS configuration could not be built.",
                context=context,
                exc=e,
            )

        if self._bucket_list_failures > bucket_list_failures_before:
            failed = True
        elif not failed and unreadable_specs == len(self.source_config.path_specs):
            failed = True
            self.report.failure(
                title="Nothing ingested from an AWS account after failed listings",
                message="No path spec ingested anything for the account, and each one "
                "had a failed listing. Check the role's S3 permissions and the "
                "connection settings.",
                context=context,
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
        unreadable_specs = 0
        for path_spec in self.source_config.path_specs:
            skipped_before = self.report.paths_skipped_on_listing_error
            emitted = 0
            for wu in self._ingest_path_spec(path_spec):
                emitted += 1
                yield wu
            # Counts a missing bucket too: it is not kept, so it is as unread as a
            # failed listing, even when an earlier path spec already recorded it.
            if (
                not emitted
                and self.report.paths_skipped_on_listing_error > skipped_before
            ):
                unreadable_specs += 1
        if self._no_named_bucket_read():
            self._report_no_named_bucket_read()
        elif unreadable_specs == len(self.source_config.path_specs):
            # One failed listing is a warning, but when no path spec ingested anything
            # and each had one fail, the cause (endpoint, network, permissions) is
            # almost certainly the setup.
            self.report.failure(
                title="Nothing ingested after failed listings",
                message="No path spec ingested anything, and each one had a failed "
                "listing. Check the S3 permissions and the connection settings.",
            )

    def _ingest_path_spec(self, path_spec: PathSpec) -> Iterable[MetadataWorkUnit]:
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

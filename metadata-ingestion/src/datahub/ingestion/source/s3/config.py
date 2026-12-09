import logging
from collections import Counter
from typing import Any, Dict, List, Optional, Union

from pydantic import ValidationInfo, field_validator, model_validator
from pydantic.fields import Field
from typing_extensions import Annotated

from datahub.configuration.common import AllowDenyPattern, ConfigModel, FiltersByRule
from datahub.configuration.source_common import (
    DatasetSourceConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
)
from datahub.configuration.validate_field_deprecation import pydantic_field_deprecated
from datahub.configuration.validate_field_rename import pydantic_renamed_field
from datahub.ingestion.agent.verdicts import (
    ProbeArgumentError,
    Verdict,
    VerdictContext,
)
from datahub.ingestion.source.aws.aws_common import (
    AwsAssumeRoleConfig,
    AwsConnectionConfig,
    account_id_from_role_arn,
)
from datahub.ingestion.source.aws.s3_util import get_bucket_name
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.data_lake_common.config import PathSpecsConfigMixin
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.s3.datalake_profiler_config import DataLakeProfilerConfig
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.ingestion.source_config.operation_config import is_profiling_enabled

# hide annoying debug errors from py4j
logging.getLogger("py4j").setLevel(logging.ERROR)
logger: logging.Logger = logging.getLogger(__name__)


class S3AccountConfig(ConfigModel):
    aws_role: AwsAssumeRoleConfig = Field(
        description="Role to assume in this account, as a role ARN or an object with "
        "`RoleArn` and optional `ExternalId`. It is assumed after any roles in "
        "`aws_config.aws_role`. The account ID is read from the ARN."
    )
    name: Optional[str] = Field(
        default=None,
        min_length=1,
        description="Display name of the account's container. Defaults to the account ID.",
    )

    @field_validator("aws_role", mode="before")
    @classmethod
    def role_arn_as_role(cls, value: Any) -> Any:
        return {"RoleArn": value} if isinstance(value, str) else value

    @model_validator(mode="after")
    def role_names_an_account(self) -> "S3AccountConfig":
        if not account_id_from_role_arn(self.aws_role.RoleArn):
            raise ValueError(
                f"Cannot read an account ID from role ARN {self.aws_role.RoleArn!r}; "
                "expected arn:<partition>:iam::<account id>:role/<name>."
            )
        return self

    @property
    def account_id(self) -> str:
        account_id = account_id_from_role_arn(self.aws_role.RoleArn)
        assert account_id, "checked by role_names_an_account"
        return account_id


class DataLakeSourceConfig(
    StatefulIngestionConfigBase,
    DatasetSourceConfigMixin,
    PathSpecsConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
):
    # Redeclared from PathSpecsConfigMixin to mark it: path_specs, not an
    # AllowDenyPattern, decide every level this source emits, and the bucket
    # kind differs per source (ABS shares the mixin).
    path_specs: Annotated[
        List[PathSpec],
        FiltersByRule(DatasetContainerSubTypes.S3_BUCKET),
        FiltersByRule(DatasetContainerSubTypes.FOLDER),
        FiltersByRule(DatasetSubTypes.TABLE),
    ] = Field(
        description="List of PathSpec. See [below](#path-spec) the details about PathSpec"
    )

    platform: str = Field(
        default="",
        description="The platform that this source connects to (either 's3' or 'file'). "
        "If not specified, the platform will be inferred from the path_specs.",
    )
    aws_config: Optional[AwsConnectionConfig] = Field(
        default=None, description="AWS configuration"
    )
    aws_accounts: List[S3AccountConfig] = Field(
        default_factory=list,
        description="Assume each account's role and ingest the same path_specs, placing "
        "each account's buckets under an AWS Account container. Bucket names in "
        "path_specs must use a wildcard, and credentials must come from the default "
        "AWS credential chain.",
    )

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None
    # Whether or not to create in datahub from the s3 bucket
    use_s3_bucket_tags: Optional[bool] = Field(
        None, description="Whether or not to create tags in datahub from the s3 bucket"
    )
    # Whether or not to create in datahub from the s3 object
    use_s3_object_tags: Optional[bool] = Field(
        None,
        description="Whether or not to create tags in datahub from the s3 object",
    )
    use_s3_content_type: bool = Field(
        default=False,
        description=(
            "If enabled, use S3 Object metadata to determine content type over file extension, if set."
            " Warning: this requires a separate query to S3 for each object, which can be slow for large datasets."
        ),
    )

    # Whether to update the table schema when schema in files within the partitions are updated
    _update_schema_on_partition_file_updates_deprecation = pydantic_field_deprecated(
        "update_schema_on_partition_file_updates",
        message="update_schema_on_partition_file_updates is deprecated. This behaviour is the default now.",
    )

    profile_patterns: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="regex patterns for tables to profile ",
    )
    profiling: DataLakeProfilerConfig = Field(
        default=DataLakeProfilerConfig(), description="Data profiling configuration"
    )

    spark_driver_memory: str = Field(
        default="4g", description="Max amount of memory to grant Spark."
    )

    spark_config: Dict[str, Any] = Field(
        description='Spark configuration properties to set on the SparkSession. Put config property names into quotes. For example: \'"spark.executor.memory": "2g"\'',
        default={},
    )

    max_rows: int = Field(
        default=100,
        ge=1,
        description="Maximum number of rows to use when inferring schemas for TSV and CSV files. Also caps JSON and JSONL schema inference: at most this many records of a top-level array are read, and arrays inside a single JSON object are truncated to this many elements, so fields that only appear later are not reported.",
    )
    add_partition_columns_to_schema: bool = Field(
        default=False,
        description="Whether to add partition fields to the schema.",
    )
    verify_ssl: Union[bool, str] = Field(
        default=True,
        description="Either a boolean, in which case it controls whether we verify the server's TLS certificate, or a string, in which case it must be a path to a CA bundle to use.",
    )

    number_of_files_to_sample: int = Field(
        default=100,
        description="Number of files to list to sample for schema inference. This will be ignored if sample_files is set to False in the pathspec.",
    )

    enable_schema_inference: bool = Field(
        default=True,
        description=(
            "Whether to infer the schema from sampled files and emit a "
            "`schemaMetadata` aspect. Set to `False` when another pipeline owns the "
            "schema: no `schemaMetadata` is emitted for any dataset in this recipe, "
            "and no files are opened for inference. Schemas already in DataHub are "
            "left as they are and stop updating; new datasets get no schema unless "
            "another pipeline writes one. Partition columns are part of the schema, "
            "so `add_partition_columns_to_schema` can't be combined with this. "
            "Properties, partitions, containers, tags and profiling are still "
            "emitted, and profiling still reads files."
        ),
    )

    _rename_path_spec_to_plural = pydantic_renamed_field(
        "path_spec", "path_specs", lambda path_spec: [path_spec]
    )

    sort_schema_fields: bool = Field(
        default=False,
        description="Whether to sort schema fields by fieldPath when inferring schemas.",
    )

    generate_partition_aspects: bool = Field(
        default=True,
        description="Whether to generate partition aspects for partitioned tables. On older servers for backward compatibility, this should be set to False. This flag will be removed in future versions.",
    )

    def aws_config_for_account(self, account: S3AccountConfig) -> AwsConnectionConfig:
        base = self.aws_config or AwsConnectionConfig()
        return base.with_chained_role(account.aws_role)

    def is_profiling_enabled(self) -> bool:
        return self.profiling.enabled and is_profiling_enabled(
            self.profiling.operation_config
        )

    @classmethod
    def probe_provider_class(cls) -> type:
        # lazy: s3_probe imports this module and the S3 listing stack
        from datahub.ingestion.source.s3.s3_probe import S3MetadataProbe

        return S3MetadataProbe

    def probe_verdict_override(self, ctx: VerdictContext) -> Optional[Verdict]:
        """Judge one name with the PathSpec calls S3Source makes; see path_spec_verdict."""
        # lazy: path_spec_verdict is probe-only, and ingestion never needs it
        from datahub.ingestion.source.data_lake_common.path_spec_verdict import (
            judge_path_spec_name,
        )

        if self.platform != "s3":
            raise ProbeArgumentError(
                f"probe filter judges s3:// path_specs; this recipe reads local "
                f"paths (platform '{self.platform}')"
            )
        if self.aws_config is None:
            ctx.warn(
                "aws_config is not set, so ingesting this recipe fails before it "
                "lists anything; the verdict is what path_specs decide once it is set"
            )
        # s3a:// and s3n:// are refused too: create_s3_path always writes s3://,
        # so ingestion never names a dataset or folder with them. ignore_ext
        # mirrors get_workunits_internal: is_s3_platform() (checked above) and
        # use_s3_content_type.
        return judge_path_spec_name(
            self.path_specs,
            ctx,
            scheme="s3://",
            bucket_kind=str(DatasetContainerSubTypes.S3_BUCKET),
            ignore_ext=self.use_s3_content_type,
        )

    @field_validator("path_specs", mode="before")
    @classmethod
    def check_path_specs(cls, path_specs: Any, info: ValidationInfo) -> Any:
        if len(path_specs) == 0:
            raise ValueError("path_specs must not be empty")

        # Basic validation - path specs consistency and S3 config validation is now handled in model_validator

        return path_specs

    @field_validator("path_specs", mode="after")
    @classmethod
    def reject_unstructured_path_specs(
        cls, path_specs: List[PathSpec]
    ) -> List[PathSpec]:
        if any(path_spec.unstructured.enabled for path_spec in path_specs):
            raise ValueError(
                "path_spec.unstructured is not supported by this source yet; "
                "use the abs source for Azure Blob Storage"
            )
        return path_specs

    @model_validator(mode="after")
    def ensure_profiling_pattern_is_passed_to_profiling(self) -> "DataLakeSourceConfig":
        profiling = self.profiling
        if profiling is not None and profiling.enabled:
            profiling._allow_deny_patterns = self.profile_patterns
        return self

    @model_validator(mode="after")
    def validate_platform_and_config_consistency(self) -> "DataLakeSourceConfig":
        """Infer platform from path_specs and validate config consistency."""
        # Track whether platform was explicitly provided
        platform_was_explicit = bool(self.platform)

        # Infer platform from path_specs if not explicitly set
        if not self.platform and self.path_specs:
            guessed_platforms = set()
            for path_spec in self.path_specs:
                if (
                    hasattr(path_spec, "include")
                    and path_spec.include
                    and path_spec.include.startswith("s3://")
                ):
                    guessed_platforms.add("s3")
                else:
                    guessed_platforms.add("file")

            # Ensure all path specs belong to the same platform
            if len(guessed_platforms) > 1:
                raise ValueError(
                    f"Cannot have multiple platforms in path_specs: {guessed_platforms}"
                )

            if guessed_platforms:
                guessed_platform = guessed_platforms.pop()
                logger.debug(f"Inferred platform: {guessed_platform}")
                self.platform = guessed_platform
            else:
                self.platform = "file"
        elif not self.platform:
            self.platform = "file"

        # Validate platform consistency only when platform was inferred (not explicitly set)
        # This allows sources like GCS to set platform="gcs" with s3:// URIs for correct container subtypes
        if not platform_was_explicit and self.platform and self.path_specs:
            expected_platforms = set()
            for path_spec in self.path_specs:
                if (
                    hasattr(path_spec, "include")
                    and path_spec.include
                    and path_spec.include.startswith("s3://")
                ):
                    expected_platforms.add("s3")
                else:
                    expected_platforms.add("file")

            if len(expected_platforms) == 1:
                expected_platform = expected_platforms.pop()
                if self.platform != expected_platform:
                    raise ValueError(
                        f"All path_specs belong to {expected_platform} platform, but platform was inferred as {self.platform}"
                    )

        # Validate S3-specific configurations
        if self.platform != "s3":
            if self.use_s3_bucket_tags:
                raise ValueError(
                    "Cannot grab s3 bucket tags when platform is not s3. Remove the flag or ingest from s3."
                )
            if self.use_s3_object_tags:
                raise ValueError(
                    "Cannot grab s3 object tags when platform is not s3. Remove the flag or ingest from s3."
                )
            if self.use_s3_content_type:
                raise ValueError(
                    "Cannot grab s3 object content type when platform is not s3. Remove the flag or ingest from s3."
                )

        if self.add_partition_columns_to_schema and not self.enable_schema_inference:
            raise ValueError(
                "add_partition_columns_to_schema has no effect when enable_schema_inference is false, "
                "because partition columns are part of the inferred schema. Remove one of the two settings."
            )

        return self

    @model_validator(mode="after")
    def validate_aws_accounts(self) -> "DataLakeSourceConfig":
        # Runs after validate_platform_and_config_consistency, which infers platform.
        if not self.aws_accounts:
            return self
        if self.platform != "s3":
            raise ValueError("aws_accounts can only be used with s3:// path_specs.")
        if self.aws_config and (
            self.aws_config.aws_access_key_id or self.aws_config.aws_profile
        ):
            # AwsConnectionConfig only assumes roles from the default credential
            # chain. With keys or a profile every account would silently list
            # the base identity's buckets as its own.
            raise ValueError(
                "aws_accounts needs credentials from the default AWS credential "
                "chain (environment variables, instance or pod role), because "
                "roles are not assumed from aws_access_key_id or aws_profile. "
                "Remove them from aws_config."
            )
        # A placeholder such as {table} in the bucket segment lists every bucket,
        # so it counts as a wildcard; glob_include widens placeholders to `*`.
        fixed_buckets = sorted(
            spec.include
            for spec in self.path_specs
            if "*" not in get_bucket_name(spec.glob_include)
        )
        if fixed_buckets:
            # A named bucket belongs to one account. In every other account it is
            # either denied, or listed and filed under that other account.
            raise ValueError(
                "With aws_accounts every path_spec runs in every account, so the bucket "
                f"name must be a wildcard such as s3://*/. Named buckets: {fixed_buckets}"
            )
        counts = Counter(account.account_id for account in self.aws_accounts)
        duplicates = sorted(i for i, n in counts.items() if n > 1)
        if duplicates:
            raise ValueError(
                f"aws_accounts lists an account more than once: {duplicates}"
            )
        return self

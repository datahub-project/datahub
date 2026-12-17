import logging
import time
from typing import (
    TYPE_CHECKING,
    Any,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)

import google.auth
import google.auth.exceptions
from google.auth.credentials import Credentials
from google.auth.transport.requests import Request
from pydantic import Field, PrivateAttr, field_validator, model_validator
from typing_extensions import Annotated

from datahub.configuration.common import AllowDenyPattern, FiltersByRule
from datahub.configuration.source_common import (
    DatasetSourceConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
)
from datahub.ingestion.agent.verdicts import Verdict, VerdictContext
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import SourceCapability
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.common.gcp_wif_config import (
    GCPWIFConfig,
    load_wif_credentials,
)
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.data_lake_common.config import PathSpecsConfigMixin
from datahub.ingestion.source.data_lake_common.data_lake_utils import PLATFORM_GCS
from datahub.ingestion.source.data_lake_common.object_store import (
    create_object_store_adapter,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec, is_gcs_uri
from datahub.ingestion.source.gcs.gcs_utils import GCS_ENDPOINT_URL, HMACKey
from datahub.ingestion.source.s3.config import DataLakeSourceConfig
from datahub.ingestion.source.s3.datalake_profiler_config import DataLakeProfilerConfig
from datahub.ingestion.source.s3.report import DataLakeSourceReport
from datahub.ingestion.source.s3.source import S3Source
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulIngestionSourceBase,
)
from datahub.utilities.str_enum import StrEnum

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client, S3ServiceResource

logger: logging.Logger = logging.getLogger(__name__)

_GCS_OAUTH_S3_OPERATIONS = (
    "ListBuckets",
    "ListObjectsV2",
    "ListObjects",
    "GetObject",
    "HeadObject",
    "GetObjectTagging",
    "GetBucketTagging",
)


def _refresh_if_needed(credentials: Credentials, margin_seconds: float = 0.0) -> None:
    need_refresh = not getattr(credentials, "token", None)
    expiry = getattr(credentials, "expiry", None)
    if not need_refresh and expiry is not None:
        need_refresh = expiry.timestamp() - margin_seconds < time.time()
    if need_refresh:
        credentials.refresh(Request())


def _register_gcs_oauth_before_send(
    client: Any,
    credentials: Credentials,
    project_id: Optional[str],
) -> None:
    # boto3 uses SigV4 by default; GCS XML API accepts Bearer tokens instead.

    def inject_bearer(request: Any, **kwargs: Any) -> None:
        _refresh_if_needed(credentials)
        request.headers["Authorization"] = f"Bearer {credentials.token}"
        if project_id:
            request.headers["x-goog-project-id"] = project_id

    for op in _GCS_OAUTH_S3_OPERATIONS:
        # unique_id makes re-registration a no-op: get_s3_client() memoizes the
        # client, so repeated calls would otherwise stack duplicate handlers.
        # botocore's HierarchicalEmitter keeps the FIRST handler registered under a
        # given unique_id and skips later duplicate registrations, so this closure's
        # captured credentials are frozen at first registration. That is fine here:
        # _gcs_oauth_credentials is set once before the first get_s3_client() call
        # and refreshed in place on the same Credentials object. Reassigning
        # _gcs_oauth_credentials after the client is cached would silently keep using
        # the stale creds; register once at client-creation time if that ever changes.
        client.meta.events.register(
            f"before-send.s3.{op}", inject_bearer, unique_id=f"datahub-gcs-oauth-{op}"
        )


class GCSOAuthAwsConnectionConfig(AwsConnectionConfig):
    # Shared by both OAuth-based GCS auth types: workload_identity_federation (WIF)
    # and workload_identity (Application Default Credentials). Uses dummy AWS-style
    # keys so boto3 creates a session; before-send handlers then replace the
    # Authorization header with Bearer <token> from the GCP credentials.

    _gcs_oauth_credentials: Optional[Credentials] = PrivateAttr(default=None)
    _gcs_oauth_project_id: Optional[str] = PrivateAttr(default=None)

    def _apply_oauth(self, boto3_client: Any) -> None:
        creds = self._gcs_oauth_credentials
        # Explicit raise (not assert) so the fail-fast guarantee survives `python -O`,
        # which strips asserts. Missing creds would otherwise produce opaque 403s.
        if creds is None:
            raise RuntimeError(
                "_gcs_oauth_credentials must be set before calling get_s3_client/get_s3_resource"
            )
        _register_gcs_oauth_before_send(boto3_client, creds, self._gcs_oauth_project_id)

    def refresh_token_if_needed(self, margin_seconds: float = 0.0) -> None:
        """Refresh the OAuth token now, as the before-send hook otherwise
        would on the next request. A caller that must classify a refresh
        failure itself calls this first: raised inside the hook, the failure
        is also logged by botocore with google-auth's full text.
        `margin_seconds` also refreshes a token expiring within that long, so
        the hook does not have to while the caller's requests run."""
        if self._gcs_oauth_credentials is not None:
            _refresh_if_needed(self._gcs_oauth_credentials, margin_seconds)

    def get_s3_client(
        self, verify_ssl: Optional[Union[bool, str]] = None
    ) -> "S3Client":
        client = super().get_s3_client(verify_ssl=verify_ssl)
        self._apply_oauth(client)
        return client

    def get_s3_resource(
        self, verify_ssl: Optional[Union[bool, str]] = None
    ) -> "S3ServiceResource":
        resource = super().get_s3_resource(verify_ssl=verify_ssl)
        self._apply_oauth(resource.meta.client)
        return resource


class GCSAuthType(StrEnum):
    HMAC = "hmac"
    WORKLOAD_IDENTITY_FEDERATION = "workload_identity_federation"
    WORKLOAD_IDENTITY = "workload_identity"


class GCSSourceConfig(
    StatefulIngestionConfigBase,
    DatasetSourceConfigMixin,
    GCPWIFConfig,
    PathSpecsConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
):
    # Redeclared from PathSpecsConfigMixin to mark it: path_specs, not an
    # AllowDenyPattern, decide every level this source emits, and the bucket
    # kind differs per source (ABS shares the mixin).
    path_specs: Annotated[
        List[PathSpec],
        FiltersByRule(DatasetContainerSubTypes.GCS_BUCKET),
        FiltersByRule(DatasetContainerSubTypes.FOLDER),
        FiltersByRule(DatasetSubTypes.TABLE),
    ] = Field(
        description="List of PathSpec. See [below](#path-spec) the details about PathSpec"
    )

    auth_type: GCSAuthType = Field(
        default=GCSAuthType.HMAC,
        description=(
            "Authentication type to use. Defaults to 'hmac'. "
            "Set to 'workload_identity_federation' to authenticate via a WIF configuration file (for external workloads). "
            "Set to 'workload_identity' to use Application Default Credentials — the recommended option when running inside GKE with Workload Identity enabled."
        ),
    )

    credential: Optional[HMACKey] = Field(
        default=None,
        description="Google cloud storage [HMAC keys](https://cloud.google.com/storage/docs/authentication/hmackeys). Required when auth_type is 'hmac'.",
    )

    max_rows: int = Field(
        default=100,
        ge=1,
        description="Maximum number of rows to use when inferring schemas for TSV and CSV files. Also caps JSON and JSONL schema inference: at most this many records of a top-level array are read, and arrays inside a single JSON object are truncated to this many elements, so fields that only appear later are not reported.",
    )

    number_of_files_to_sample: int = Field(
        default=100,
        description="Number of files to list to sample for schema inference. This will be ignored if sample_files is set to False in the pathspec.",
    )

    profile_patterns: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="regex patterns for tables to profile ",
    )
    profiling: DataLakeProfilerConfig = Field(
        default=DataLakeProfilerConfig(), description="Data profiling configuration"
    )

    enable_schema_inference: bool = Field(
        default=True,
        description=(
            "Whether to infer the schema from sampled files and emit a "
            "`schemaMetadata` aspect. Set to `False` when another pipeline owns the "
            "schema: no `schemaMetadata` is emitted for any dataset in this recipe, "
            "and no files are opened for inference. Schemas already in DataHub are "
            "left as they are and stop updating; new datasets get no schema unless "
            "another pipeline writes one. Properties, partitions, containers, tags "
            "and profiling are still emitted, and profiling still reads files."
        ),
    )

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None

    @model_validator(mode="before")
    @classmethod
    def validate_credential(cls, values: Any) -> Any:
        if isinstance(values, dict):
            auth_type = values.get("auth_type", GCSAuthType.HMAC)
            credential = values.get("credential")
            if auth_type == GCSAuthType.HMAC and credential is None:
                raise ValueError("credential is required when auth_type is 'hmac'")
            if auth_type != GCSAuthType.HMAC and credential is not None:
                raise ValueError(
                    f"credential (HMAC key) must not be set when auth_type is '{auth_type}'. "
                    "HMAC credentials are only used with auth_type 'hmac'."
                )
        return values

    @model_validator(mode="before")
    @classmethod
    def validate_gcp_wif_configuration_options(cls, values: Any) -> Any:
        if isinstance(values, dict):
            auth_type = values.get("auth_type", GCSAuthType.HMAC)
            wif_options = [
                values.get("gcp_wif_configuration"),
                values.get("gcp_wif_configuration_json"),
                values.get("gcp_wif_configuration_json_string"),
            ]
            if auth_type == GCSAuthType.WORKLOAD_IDENTITY_FEDERATION:
                if not any(opt is not None for opt in wif_options):
                    raise ValueError(
                        "One of gcp_wif_configuration (file path), gcp_wif_configuration_json (JSON content), "
                        "or gcp_wif_configuration_json_string (JSON string) is required when auth_type is 'workload_identity_federation'"
                    )
            elif auth_type == GCSAuthType.WORKLOAD_IDENTITY:
                if any(opt is not None for opt in wif_options):
                    raise ValueError(
                        "gcp_wif_configuration options must not be set when auth_type is 'workload_identity'. "
                        "Credentials are sourced automatically from Application Default Credentials (e.g. GKE Workload Identity)."
                    )
        return values

    @field_validator("path_specs", mode="after")
    @classmethod
    def check_path_specs_and_infer_platform(
        cls, path_specs: List[PathSpec]
    ) -> List[PathSpec]:
        if len(path_specs) == 0:
            raise ValueError("path_specs must not be empty")

        if any([not is_gcs_uri(path_spec.include) for path_spec in path_specs]):
            raise ValueError("All path_spec.include should start with gs://")

        return path_specs

    @classmethod
    def probe_provider_class(cls) -> type:
        # lazy: gcs_probe imports this module
        from datahub.ingestion.source.gcs.gcs_probe import GCSMetadataProbe

        return GCSMetadataProbe

    def probe_verdict_override(self, ctx: VerdictContext) -> Optional[Verdict]:
        """Judge one name the way GCSSource does: with the s3:// specs
        equivalent_s3_path_specs builds for ingestion, and the name rewritten
        to s3:// to match. The reported target stays the gs:// name given."""
        # lazy: path_spec_verdict is probe-only, and ingestion never needs it
        from datahub.ingestion.source.data_lake_common.path_spec_verdict import (
            judge_path_spec_name,
        )

        # GCSSource never sets use_s3_content_type, so S3Source passes
        # ignore_ext=False for every file.
        return judge_path_spec_name(
            equivalent_s3_path_specs(self.path_specs),
            ctx,
            scheme="gs://",
            bucket_kind=str(DatasetContainerSubTypes.GCS_BUCKET),
        )


def equivalent_s3_path_specs(path_specs: Sequence[PathSpec]) -> List[PathSpec]:
    """The s3:// path_specs GCSSource ingests with: it runs S3Source, which
    matches s3:// URIs, so every gs:// include and exclude is rewritten."""
    s3_path_specs = []
    for path_spec in path_specs:
        # PathSpec modifies the passed-in include to add /** to the end if
        # autodetecting partitions. Remove that, otherwise creating a new
        # PathSpec will complain.
        # TODO: this should be handled inside PathSpec, which probably shouldn't
        # modify its input.
        include = path_spec.include
        if include.endswith("{table}/**") and not path_spec.allow_double_stars:
            include = include.removesuffix("**")

        s3_path_specs.append(
            PathSpec(
                include=include.replace("gs://", "s3://"),
                exclude=(
                    [exc.replace("gs://", "s3://") for exc in path_spec.exclude]
                    if path_spec.exclude
                    else None
                ),
                file_types=path_spec.file_types,
                default_extension=path_spec.default_extension,
                table_name=path_spec.table_name,
                enable_compression=path_spec.enable_compression,
                max_zip_entry_size=path_spec.max_zip_entry_size,
                sample_files=path_spec.sample_files,
                allow_double_stars=path_spec.allow_double_stars,
                autodetect_partitions=path_spec.autodetect_partitions,
                include_hidden_folders=path_spec.include_hidden_folders,
                tables_filter_pattern=path_spec.tables_filter_pattern,
                traversal_method=path_spec.traversal_method,
                emit_folders_only=path_spec.emit_folders_only,
            )
        )

    return s3_path_specs


def load_adc_credentials() -> Tuple[Credentials, Optional[str]]:
    """Application Default Credentials and their project, for workload_identity."""
    try:
        credentials, project_id = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        logger.info(
            "Loaded Application Default Credentials (project: %s)",
            project_id,
        )
        if project_id is None:
            logger.warning(
                "Application Default Credentials did not return a project ID. "
                "If GCS requests fail with permission errors, set the "
                "GCLOUD_PROJECT or GOOGLE_CLOUD_PROJECT environment variable."
            )
        return credentials, project_id
    except google.auth.exceptions.DefaultCredentialsError as e:
        raise ValueError(
            "Failed to load Application Default Credentials for GCS workload_identity auth. "
            "Ensure GKE Workload Identity is enabled and the pod service account is bound. "
            f"Details: {e}"
        ) from e
    except google.auth.exceptions.GoogleAuthError as e:
        raise ValueError(
            "Unexpected Google Auth error while loading Application Default Credentials "
            f"for GCS workload_identity auth: {e}"
        ) from e


def build_gcs_oauth_aws_config(
    credentials: Credentials, project_id: Optional[str]
) -> GCSOAuthAwsConnectionConfig:
    aws_config = GCSOAuthAwsConnectionConfig(
        aws_endpoint_url=GCS_ENDPOINT_URL,
        aws_region="auto",
        aws_access_key_id="gcs-oauth",
        aws_secret_access_key="not-used",
    )
    aws_config._gcs_oauth_credentials = credentials
    aws_config._gcs_oauth_project_id = project_id
    return aws_config


def build_gcs_aws_connection_config(config: GCSSourceConfig) -> AwsConnectionConfig:
    """The S3-API client config for a GCS recipe, from the recipe alone.

    Loads credentials from local configuration and opens no connection: boto
    builds its client on the first request, and OAuth tokens refresh in the
    before-send hook. GCS_ENDPOINT_URL is read here, at call time, so a test
    can point it elsewhere.
    """
    if config.auth_type == GCSAuthType.HMAC:
        if not config.credential:
            raise ValueError("HMAC credentials are required when auth_type is 'hmac'")
        return AwsConnectionConfig(
            aws_endpoint_url=GCS_ENDPOINT_URL,
            aws_access_key_id=config.credential.hmac_access_id,
            aws_secret_access_key=config.credential.hmac_access_secret.get_secret_value(),
            aws_region="auto",
        )
    if config.auth_type == GCSAuthType.WORKLOAD_IDENTITY_FEDERATION:
        return build_gcs_oauth_aws_config(*load_wif_credentials(config))
    if config.auth_type == GCSAuthType.WORKLOAD_IDENTITY:
        return build_gcs_oauth_aws_config(*load_adc_credentials())
    raise ValueError(f"Unsupported auth_type: {config.auth_type!r}")


class GCSSourceReport(DataLakeSourceReport):
    pass


@platform_name("Google Cloud Storage", id=PLATFORM_GCS)
@config_class(GCSSourceConfig)
@support_status(SupportStatus.BETA)
@capability(
    SourceCapability.CONTAINERS,
    "Enabled by default",
    subtype_modifier=[
        SourceCapabilityModifier.GCS_BUCKET,
        SourceCapabilityModifier.FOLDER,
    ],
)
@capability(SourceCapability.SCHEMA_METADATA, "Enabled by default")
@capability(SourceCapability.DATA_PROFILING, "Optionally enabled via configuration")
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
class GCSSource(StatefulIngestionSourceBase):
    def __init__(self, config: GCSSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.config = config
        self.report: GCSSourceReport = GCSSourceReport()
        self.platform: str = PLATFORM_GCS
        self.s3_source = self.create_equivalent_s3_source(ctx)
        # The inner source has no checkpoint of its own: stale removal runs on
        # this source's, so the containers of skipped folders are placed from it.
        self.s3_source.skipped_paths.previous_urns = (
            self.state_provider.previous_stale_urns
        )

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "GCSSource":
        config = GCSSourceConfig.model_validate(config_dict)
        return cls(config, ctx)

    def _build_s3_config(
        self, s3_path_specs: List[PathSpec], aws_config: AwsConnectionConfig
    ) -> DataLakeSourceConfig:
        return DataLakeSourceConfig(
            path_specs=s3_path_specs,
            aws_config=aws_config,
            env=self.config.env,
            convert_urns_to_lowercase=self.config.convert_urns_to_lowercase,
            max_rows=self.config.max_rows,
            number_of_files_to_sample=self.config.number_of_files_to_sample,
            enable_schema_inference=self.config.enable_schema_inference,
            platform=PLATFORM_GCS,
            platform_instance=self.config.platform_instance,
            profile_patterns=self.config.profile_patterns,
            profiling=self.config.profiling,
        )

    def create_equivalent_s3_config(self) -> DataLakeSourceConfig:
        return self._build_s3_config(
            equivalent_s3_path_specs(self.config.path_specs),
            build_gcs_aws_connection_config(self.config),
        )

    def create_equivalent_s3_source(self, ctx: PipelineContext) -> S3Source:
        config = self.create_equivalent_s3_config()
        # Create a new context for S3 source without graph to avoid duplicate checkpointer registration
        s3_ctx = PipelineContext(run_id=ctx.run_id, pipeline_name=ctx.pipeline_name)
        s3_source = S3Source(config, s3_ctx)
        return self.s3_source_overrides(s3_source)

    def s3_source_overrides(self, source: S3Source) -> S3Source:
        adapter = create_object_store_adapter("gcs")
        return adapter.apply_customizations(source)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        try:
            yield from self.s3_source.get_workunits_internal()
        finally:
            self._copy_inner_report()

    def _copy_inner_report(self) -> None:
        # Stale-entity removal reads this source's report and state provider, not
        # the inner S3Source's, so what S3Source reported and kept is copied here;
        # a keep left behind would be soft-deleted.
        # Contexts already carry the exception text, so exc is not passed again.
        inner = self.s3_source.report
        for entry in inner.failures:
            for context in entry.context or [None]:
                self.report.failure(
                    title=entry.title, message=entry.message, context=context, log=False
                )
        for entry in inner.warnings:
            for context in entry.context or [None]:
                self.report.warning(
                    title=entry.title, message=entry.message, context=context, log=False
                )
        for entry in inner.infos:
            for context in entry.context or [None]:
                self.report.info(
                    title=entry.title, message=entry.message, context=context, log=False
                )
        self.report.paths_skipped_on_listing_error += (
            inner.paths_skipped_on_listing_error
        )
        self.state_provider.stale_removal_keeps.extend(
            self.s3_source.state_provider.stale_removal_keeps
        )

    def get_report(self) -> GCSSourceReport:
        return self.report

    def close(self) -> None:
        self.s3_source.close()
        super().close()

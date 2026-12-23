import datetime
from typing import Dict, Optional

from pydantic import Field, SecretStr, field_validator, model_validator

from datahub.configuration.common import AllowDenyPattern, ConfigModel
from datahub.configuration.source_common import (
    DatasetSourceConfigMixin,
    EnvConfigMixin,
    validate_env,
)
from datahub.ingestion.api.incremental_lineage_helper import (
    IncrementalLineageConfigMixin,
)
from datahub.ingestion.source.airbyte.constants import (
    DEFAULT_CLOUD_API_URL,
    DEFAULT_CLOUD_OAUTH_TOKEN_URL,
    DEFAULT_CLOUD_UI_URL,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.utilities.str_enum import StrEnum


class AirbyteDeploymentType(StrEnum):
    OPEN_SOURCE = "oss"
    CLOUD = "cloud"


class OAuth2GrantType(StrEnum):
    REFRESH_TOKEN = "refresh_token"
    CLIENT_CREDENTIALS = "client_credentials"


class PlatformDetail(ConfigModel):
    platform: Optional[str] = Field(
        default=None,
        description="Override the platform type detection (e.g., 'postgres', 'mysql')",
    )
    platform_instance: Optional[str] = Field(
        default=None,
        description="The instance of the platform that all assets belong to",
    )
    env: Optional[str] = Field(
        default=None,
        description="Environment to use for dataset URNs (e.g., PROD, DEV, STAGING)",
    )
    include_schema_in_urn: Optional[bool] = Field(
        default=None,
        description="Include schema in the dataset URN when database is present. "
        "If None (default), automatically detects 2-tier vs 3-tier platforms by checking if schema equals database. "
        "Set to True to force 3-tier (database.schema.table), or False to force 2-tier (database.table).",
    )
    default_schema: Optional[str] = Field(
        default=None,
        description="Schema to use when no per-stream schema is known (e.g. 'dbo' for SQL Server). "
        "Airbyte only exposes per-stream namespaces from version 1.7.0 onwards, "
        "so on older deployments this is the only way to get a schema tier into the dataset URN. "
        "Only a namespace reported by Airbyte, or a per-table schema in the connector configuration, "
        "takes precedence; this deliberately outranks the connector-wide schema key, which sometimes "
        "holds a database name rather than a schema.",
    )
    convert_urns_to_lowercase: bool = Field(
        default=True,
        description=(
            "Whether to convert dataset urns to lowercase. Recommended for case-insensitive platforms to ensure lineage compatibility. "
            "Note: For Snowflake destinations, this also lowercases column names in lineage to match DataHub's native Snowflake connector behavior. "
            "For other platforms (MSSQL, Postgres, BigQuery, etc.), only dataset names are lowercased, not column names."
        ),
    )

    @field_validator("env", mode="after")
    @classmethod
    def env_must_be_one_of(cls, v: Optional[str]) -> Optional[str]:
        return validate_env(v) if v is not None else None


class AirbyteClientConfig(ConfigModel):
    deployment_type: AirbyteDeploymentType = Field(
        default=AirbyteDeploymentType.OPEN_SOURCE,
        description="Type of Airbyte deployment ('oss' or 'cloud')",
    )

    host_port: Optional[str] = Field(
        default=None,
        description="Airbyte API host and port (e.g., http://localhost:8000) - required for OSS deployment",
    )

    username: Optional[str] = Field(
        default=None,
        description="Username for basic authentication (OSS deployment)",
    )
    password: Optional[SecretStr] = Field(
        default=None,
        description="Password for basic authentication (OSS deployment)",
    )

    api_key: Optional[SecretStr] = Field(
        default=None,
        description="API key or Personal Access Token for authentication (OSS deployment)",
    )

    oauth2_client_id: Optional[str] = Field(
        default=None,
        description="OAuth2 client ID for OSS (Airbyte 1.0+) and Cloud deployments",
    )
    oauth2_client_secret: Optional[SecretStr] = Field(
        default=None,
        description="OAuth2 client secret for OSS (Airbyte 1.0+) and Cloud deployments",
    )
    oauth2_refresh_token: Optional[SecretStr] = Field(
        default=None,
        description="OAuth2 refresh token (Cloud only). If provided, uses refresh_token grant; otherwise uses client_credentials",
    )

    verify_ssl: bool = Field(
        default=True,
        description="Whether to verify SSL certificates",
    )
    ssl_ca_cert: Optional[str] = Field(
        default=None,
        description="Path to CA certificate file (.pem) for SSL verification",
    )

    extra_headers: Optional[Dict[str, str]] = Field(
        default=None,
        description="Additional HTTP headers to send with each request",
    )
    request_timeout: int = Field(
        default=30,
        description="Timeout for API requests in seconds",
    )
    max_retries: int = Field(
        default=3,
        description="Maximum number of retries for failed API requests",
    )
    retry_backoff_factor: float = Field(
        default=0.5,
        description="Backoff factor for retries (wait time is {factor} * (2 ^ retry_number))",
    )

    page_size: int = Field(
        default=20,
        description="Number of items to fetch per page in API requests",
    )

    cloud_workspace_id: Optional[str] = Field(
        default=None,
        description="Workspace ID for Airbyte Cloud (required for cloud deployment)",
    )

    cloud_api_url: str = Field(
        default=DEFAULT_CLOUD_API_URL,
        description="Base URL for Airbyte Cloud API (defaults to production URL)",
    )
    cloud_oauth_token_url: str = Field(
        default=DEFAULT_CLOUD_OAUTH_TOKEN_URL,
        description="OAuth token URL for Airbyte Cloud (defaults to production URL)",
    )

    @property
    def oauth2_grant_type(self) -> OAuth2GrantType:
        if self.oauth2_refresh_token:
            return OAuth2GrantType.REFRESH_TOKEN
        return OAuth2GrantType.CLIENT_CREDENTIALS

    @property
    def external_url_base(self) -> str:
        # Base URL used to build `externalUrl` aspects. OSS uses the configured
        # `host_port`; Cloud always points at cloud.airbyte.com (the Cloud API
        # host is a different domain and isn't web-browsable).
        if self.deployment_type == AirbyteDeploymentType.OPEN_SOURCE:
            return self.host_port or ""
        return DEFAULT_CLOUD_UI_URL

    @model_validator(mode="after")
    def validate_deployment_requirements(self) -> "AirbyteClientConfig":
        if (
            self.deployment_type == AirbyteDeploymentType.OPEN_SOURCE
            and not self.host_port
        ):
            raise ValueError("host_port is required for oss deployment")

        if (
            self.deployment_type == AirbyteDeploymentType.CLOUD
            and not self.cloud_workspace_id
        ):
            raise ValueError("cloud_workspace_id is required for cloud deployment")

        if self.oauth2_client_id or self.oauth2_client_secret:
            if not self.oauth2_client_id or not self.oauth2_client_secret:
                raise ValueError(
                    "Both oauth2_client_id and oauth2_client_secret must be provided together"
                )

        # OSS only supports client_credentials; refresh_token is Cloud-only.
        if (
            self.deployment_type == AirbyteDeploymentType.OPEN_SOURCE
            and self.oauth2_refresh_token
        ):
            raise ValueError(
                "oauth2_refresh_token is not supported for OSS deployments. "
                "OSS only supports client_credentials grant type."
            )

        if self.deployment_type == AirbyteDeploymentType.CLOUD:
            if not self.oauth2_client_id or not self.oauth2_client_secret:
                raise ValueError(
                    "oauth2_client_id and oauth2_client_secret are required for cloud deployment"
                )

        return self


class AirbyteSourceConfig(
    AirbyteClientConfig,
    StatefulIngestionConfigBase,
    DatasetSourceConfigMixin,
    EnvConfigMixin,
    IncrementalLineageConfigMixin,
):
    extract_column_level_lineage: bool = Field(
        default=True,
        description="Extract column-level lineage",
    )

    workspace_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter workspaces. Use the pattern format as in other DataHub sources.",
    )

    connection_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter connections. Use the pattern format as in other DataHub sources.",
    )

    source_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter sources. Use the pattern format as in other DataHub sources.",
    )

    destination_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter destinations. Use the pattern format as in other DataHub sources.",
    )

    source_type_mapping: Dict[str, str] = Field(
        default_factory=dict,
        description="Mapping from Airbyte sourceType/destinationType to DataHub platform names. "
        "Use this to normalize Airbyte's source types to DataHub platform names. "
        "Example: {'PostgreSQL': 'postgres', 'MySQL': 'mysql'}. "
        "If not specified, the sourceType/destinationType from Airbyte is sanitized and used directly.",
    )

    sources_to_platform_instance: Dict[str, PlatformDetail] = Field(
        default_factory=dict,
        description="A mapping from Airbyte source ID to its platform/instance/env/database details. "
        "Use this to override platform details for specific sources. "
        "Example: {'11111111-1111-1111-1111-111111111111': {'platform': 'postgres', 'platform_instance': 'prod-postgres', 'env': 'PROD'}}",
    )

    destinations_to_platform_instance: Dict[str, PlatformDetail] = Field(
        default_factory=dict,
        description="A mapping from Airbyte destination ID to its platform/instance/env/database details. "
        "Use this to override platform details for specific destinations.",
    )

    include_inactive_connections: bool = Field(
        default=False,
        description=(
            "Also ingest connections that are disabled in Airbyte. "
            "By default, connections reported as inactive are skipped with no "
            "warning, even if they still appear healthy in the Airbyte UI."
        ),
    )

    include_statuses: bool = Field(
        default=True,
        description="Whether to ingest run statuses",
    )
    job_status_start_date: Optional[str] = Field(
        default=None,
        description="Start date for job status retrieval (format: yyyy-mm-ddTHH:MM:SSZ). Default is 7 days ago.",
    )
    job_status_end_date: Optional[str] = Field(
        default=None,
        description="End date for job status retrieval (format: yyyy-mm-ddTHH:MM:SSZ). Default is current time.",
    )
    job_statuses_limit: int = Field(
        default=100,
        description="Maximum number of job statuses to retrieve per connection",
    )

    extract_tags: bool = Field(
        default=False,
        description="Extract tags from Airbyte metadata",
    )

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None

    @field_validator("job_status_start_date", mode="before")
    @classmethod
    def set_default_start_date(cls, v: Optional[str]) -> str:
        if v is None:
            seven_days_ago = datetime.datetime.now() - datetime.timedelta(days=7)
            return seven_days_ago.strftime("%Y-%m-%dT%H:%M:%SZ")
        return v

    @field_validator("job_status_end_date", mode="before")
    @classmethod
    def set_default_end_date(cls, v: Optional[str]) -> str:
        if v is None:
            return datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%SZ")
        return v

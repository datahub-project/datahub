from typing import Dict, Optional

from pydantic import Field, field_validator, model_validator
from typing_extensions import Self

from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigModel,
    TransparentSecretStr,
)
from datahub.configuration.source_common import (
    EnvConfigMixin,
    PlatformDetail,
    PlatformInstanceConfigMixin,
    validate_env,
)
from datahub.ingestion.source.hubspot.constants import (
    DEFAULT_API_VERSION,
    DEFAULT_BASE_URL,
    DEFAULT_PREVIEW_API_VERSION,
    ERROR_AUTH_CONFIG,
    ERROR_BASE_URL_SCHEME,
    HTTPS_SCHEME,
    URL_PATH_SEPARATOR,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)


def _strip_credential(value: object) -> object:
    # Values pasted from a secret store often carry a trailing newline, which HubSpot
    # rejects as a malformed header; stripping at parse also keeps the masked value
    # identical to the one sent.
    return value.strip() if isinstance(value, str) else value


class HubSpotOAuthConfig(ConfigModel):
    client_id: str = Field(
        description="Client ID of the HubSpot app the refresh token was issued to."
    )
    client_secret: TransparentSecretStr = Field(
        description="Client secret of the HubSpot app."
    )
    refresh_token: TransparentSecretStr = Field(
        description="Refresh token from the app's OAuth install in the HubSpot account. "
        "The source exchanges it for short-lived access tokens and renews them during the run."
    )

    _strip_credentials = field_validator(
        "client_id", "client_secret", "refresh_token", mode="before"
    )(_strip_credential)


class HubSpotProfilingConfig(ConfigModel):
    enabled: bool = Field(
        default=False,
        description="Emit record counts for CRM objects and row counts for HubDB tables. "
        "CRM counts come from one call to HubSpot's limits API, which needs the "
        "`crm.objects.<object>.read` scope for each counted object.",
    )


class HubSpotDataSyncAccountConfig(PlatformDetail):
    platform: str = Field(
        description="DataHub platform of the app the data sync account connects to, "
        "for example `salesforce`. Its datasets are named after the app's object types."
    )
    env: Optional[str] = Field(  # type: ignore[assignment]
        default=None,
        description="Environment of the app's datasets. Defaults to this source's `env`.",
    )

    @field_validator("env", mode="after")
    @classmethod
    def _normalise_env(cls, value: Optional[str]) -> Optional[str]:
        # Normalised like every source's env, so the URN matches the app's own source.
        return validate_env(value) if value is not None else None


class HubSpotSourceConfig(
    StatefulIngestionConfigBase, PlatformInstanceConfigMixin, EnvConfigMixin
):
    access_token: Optional[TransparentSecretStr] = Field(
        default=None,
        description="Access token of a HubSpot service key, private app or static-auth app. "
        "Set this or `oauth`, not both.",
    )
    oauth: Optional[HubSpotOAuthConfig] = Field(
        default=None,
        description="OAuth app credentials, for accounts that connect through a public HubSpot app. "
        "Set this or `access_token`, not both.",
    )
    base_url: str = Field(
        default=DEFAULT_BASE_URL,
        description="Base URL of the HubSpot API. The default routes to the account's data center; "
        "change it only if HubSpot support gives you a regional host.",
    )
    api_version: str = Field(
        default=DEFAULT_API_VERSION,
        description="HubSpot date-based API version for CRM, HubDB, owners, users and teams.",
    )
    preview_api_version: str = Field(
        default=DEFAULT_PREVIEW_API_VERSION,
        description="HubSpot API version for forms, workflows, reporting and data sync, which "
        "HubSpot only publishes in its 2027-03 release. Set to `2027-03` once that version is "
        "generally available.",
    )
    request_timeout_sec: int = Field(
        default=30, gt=0, description="Timeout in seconds for each HubSpot API request."
    )
    max_retries: int = Field(
        default=5,
        ge=0,
        description="Retries for a request that hits HubSpot's 10-second rate limit or a server error.",
    )
    requests_per_ten_seconds: int = Field(
        default=90,
        gt=0,
        description="Most API requests the source starts in any 10-second window. HubSpot allows "
        "100 to 250 per app depending on the account tier, shared with other integrations "
        "that use the same app.",
    )

    object_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="CRM object types to ingest, matched on the API name, "
        "for example `contacts`, `deals` or a custom object name.",
    )
    property_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Properties to ingest, matched on `<object>.<property>`, "
        "for example `contacts.hs_analytics_.*`.",
    )
    include_custom_objects: bool = Field(
        default=True,
        description="Ingest custom objects. Needs the crm.schemas.custom.read scope.",
    )
    include_archived_properties: bool = Field(
        default=False, description="Ingest properties that were archived in HubSpot."
    )
    include_sensitive_properties: bool = Field(
        default=True,
        description="Ingest the definitions of properties marked sensitive or highly sensitive. "
        "Only definitions are read, never values, so no sensitive-data scope is needed.",
    )
    include_associations: bool = Field(
        default=True,
        description="Emit association labels between object types as foreign keys.",
    )
    include_pipelines: bool = Field(
        default=True,
        description="Add pipeline and stage definitions to the pipeline and stage properties "
        "of objects with pipelines, such as deals and tickets.",
    )
    ingest_tags: bool = Field(
        default=True,
        description="Tag properties with their property group and with their data sensitivity level.",
    )

    include_lists: bool = Field(
        default=True,
        description="Ingest segments (lists) with their filters and lineage from the properties, "
        "forms and lists they filter on. Needs the crm.lists.read scope.",
    )
    list_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Segments (lists) to ingest, matched on the segment name.",
    )
    include_forms: bool = Field(
        default=True,
        description="Ingest forms and lineage from form fields to the properties they fill in. "
        "Needs the forms scope.",
    )
    form_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Forms to ingest, matched on the form name.",
    )
    include_workflows: bool = Field(
        default=True,
        description="Ingest workflows, their actions and the properties each one reads and writes. "
        "Needs the automation scope.",
    )
    workflow_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Workflows to ingest, matched on the workflow name.",
    )
    include_hubdb: bool = Field(
        default=True,
        description="Ingest HubDB tables with their columns. Needs the hubdb scope.",
    )
    hubdb_table_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="HubDB tables to ingest, matched on the table name.",
    )
    include_reports: bool = Field(
        default=False,
        description="Ingest dashboards and reports. HubSpot only offers this API in beta: the account "
        "must opt in to the reporting API beta, and the API gives names, owners and dashboard "
        "layout but not report queries, so reports have no lineage. Needs the reporting.full.read scope.",
    )
    dashboard_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Dashboards to ingest, matched on the dashboard name.",
    )
    report_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Reports to ingest, matched on the report name.",
    )
    include_data_sync: bool = Field(
        default=False,
        description="Emit lineage between CRM objects and the objects of apps connected "
        "through HubSpot data sync, at object and property level, in the direction each "
        "connection and field mapping syncs. HubSpot only offers this API in beta: the account "
        "must opt in to it. Needs the data_sync.read scope.",
    )
    data_sync_accounts: Dict[str, HubSpotDataSyncAccountConfig] = Field(
        default_factory=dict,
        description="Map of connected data sync account to the DataHub platform, platform "
        "instance and env of its datasets, keyed by the account id or the account identifier "
        "HubSpot reports for it, such as the org URL. The data sync API does not say which "
        "app an account belongs to, so connections of accounts not listed get no lineage.",
    )
    include_users_and_teams: bool = Field(
        default=False,
        description="Create DataHub users for HubSpot users and groups for HubSpot teams, with "
        "team membership. Leave this off when an identity provider such as Okta or Entra ID "
        "already creates your DataHub users, because this source would replace their profile "
        "and group membership. Ownership is emitted either way. Needs the settings.users.read "
        "and settings.users.teams.read scopes.",
    )
    include_ownership: bool = Field(
        default=True,
        description="Set owners on custom objects, segments, HubDB tables, dashboards and reports "
        "from their HubSpot creator or owner, identified by email. Needs the settings.users.read scope.",
    )

    domain: Dict[str, AllowDenyPattern] = Field(
        default_factory=dict,
        description="Map of DataHub domain URN or name to a pattern of CRM object API names that "
        'belong to it, for example `{"sales": {"allow": ["deals", "quotes"]}}`.',
    )
    profiling: HubSpotProfilingConfig = Field(
        default_factory=HubSpotProfilingConfig,
        description="Record count profiling.",
    )

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None

    @model_validator(mode="after")
    def _validate_auth(self) -> Self:
        if (self.access_token is None) == (self.oauth is None):
            raise ValueError(ERROR_AUTH_CONFIG)
        return self

    _strip_access_token = field_validator("access_token", mode="before")(
        _strip_credential
    )

    @field_validator("data_sync_accounts", mode="before")
    @classmethod
    def _stringify_account_keys(cls, value: object) -> object:
        # YAML reads an unquoted numeric account id as an int.
        if isinstance(value, dict):
            return {str(key): account for key, account in value.items()}
        return value

    @field_validator("base_url")
    @classmethod
    def _validate_base_url(cls, value: str) -> str:
        # The bearer token goes with every request, so it never travels in clear text.
        if not value.startswith(HTTPS_SCHEME):
            raise ValueError(ERROR_BASE_URL_SCHEME)
        return value.rstrip(URL_PATH_SEPARATOR)

from typing import Dict, List, Literal, Optional, Union

from pydantic import Field, SecretStr, field_validator, model_validator

from datahub.configuration.common import AllowDenyPattern, ConfigModel, HiddenFromDocs
from datahub.configuration.source_common import (
    EnvConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
    PlatformDetail,
    PlatformInstanceConfigMixin,
)
from datahub.ingestion.source.azure.azure_auth import AzureCredentialConfig
from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.endpoint import (
    normalize_server,
    parse_endpoint,
)
from datahub.ingestion.source.common.m_query.config import (
    AthenaPlatformOverride,
    BigQueryExternalQueryPlatformDetail,
    DataBricksPlatformDetail,
    DataPlatformPair,
    OraclePlatformDetail,
    reject_case_insensitive_duplicate_dsn_keys,
    reject_case_insensitive_duplicate_server_keys,
    validate_athena_platform_overrides,
    validate_dsn_to_database_schema,
    validate_external_query_requires_flags,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.utilities.str_enum import StrEnum


class AasAuthType(StrEnum):
    SERVICE_PRINCIPAL = "service_principal"
    DEVICE_CODE = "device_code"
    INTERACTIVE = "interactive"
    USERNAME_PASSWORD = "username_password"


# The connector's own sign-in fields, which ``credential`` replaces.
_AUTH_FIELDS = frozenset(
    {"auth_type", "tenant_id", "client_id", "client_secret", "username", "password"}
)


class IngestHiddenMetricsConfig(ConfigModel):
    enabled: bool = Field(
        default=False,
        description=(
            "Ingest measures marked hidden, and measures on a hidden table, as "
            "metrics. Hidden measures are skipped otherwise. They still appear as "
            "schema fields on their table."
        ),
    )
    tag_hidden_metrics: bool = Field(
        default=False,
        description=(
            "Tag metrics created from hidden measures. Ignored when ``enabled`` "
            "is false. The tag name is ``hidden_metric_tag``."
        ),
    )
    hidden_metric_tag: str = Field(
        default="hidden_metric",
        description="Tag applied to hidden metrics when ``tag_hidden_metrics`` is enabled.",
    )

    @field_validator("hidden_metric_tag", mode="after")
    @classmethod
    def _strip_hidden_metric_tag(cls, value: str) -> str:
        # The tag URN is built from this value; padding would mint a second tag.
        return value.strip()

    @model_validator(mode="after")
    def _validate_tagging(self) -> "IngestHiddenMetricsConfig":
        if not self.enabled or not self.tag_hidden_metrics:
            return self
        if not self.hidden_metric_tag:
            raise ValueError(
                "emit_semantic_model.ingest_hidden_metrics.tag_hidden_metrics requires "
                "emit_semantic_model.ingest_hidden_metrics.hidden_metric_tag to be a "
                "non-empty tag name"
            )
        return self


class EmitSemanticModelConfig(ConfigModel):
    enabled: bool = Field(
        default=False,
        description=(
            "Also emit a semantic model for the catalog: tables become semantic "
            "model datasets, visible columns are annotated as dimensions, and "
            "measures are emitted as metrics. The cube dataset and its direct "
            "upstream lineage are always emitted."
        ),
    )
    ingest_hidden_metrics: IngestHiddenMetricsConfig = Field(
        default_factory=IngestHiddenMetricsConfig,
        description=(
            "Hidden measures, and measures on hidden tables, as metrics and as cube "
            "fields. Only applies when ``enabled`` is true."
        ),
    )


class AzureAnalysisServicesConfig(
    StatefulIngestionConfigBase,
    PlatformInstanceConfigMixin,
    EnvConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
):
    server: str = Field(
        description=(
            "Analysis Services connection string. Either an Azure AS endpoint "
            "``asazure://<region>.asazure.windows.net/<server>`` or a Power BI "
            "Premium XMLA endpoint ``powerbi://api.powerbi.com/v1.0/myorg/<workspace>``. "
            "Power BI GCC (``api.powerbigov.us``) is accepted, as is a tenant "
            "domain or id in place of ``myorg`` for guest access."
        ),
    )
    platform: HiddenFromDocs[Literal["azure-analysis-services", "powerbi"]] = Field(
        default=constants.PLATFORM_AAS
    )
    convert_urns_to_lowercase: bool = Field(
        default=False,
        description=(
            "Lowercase model and table dataset URNs. Set this when those URNs must "
            "match another connector that lowercases names, including Power BI "
            "lineage (``convert_lineage_urns_to_lowercase`` defaults to true). This "
            "value is part of each dataset's URN identity. Changing it after "
            "ingestion re-keys every dataset; with stateful ingestion the "
            "old-cased URNs are soft-deleted. Pick one value before the first run "
            "and leave it unchanged. When true, every dataset URN the run emits is "
            "lowercased, upstream lineage included, whatever "
            "``convert_lineage_urns_to_lowercase`` says."
        ),
    )
    include_workspace_name_in_dataset_urn: bool = Field(
        default=False,
        description=(
            "Requires ``platform`` aligned to ``powerbi`` (a Power BI Premium XMLA "
            "endpoint); rejected otherwise. Prefixes table dataset URNs with the workspace "
            "name so they stitch to a Power BI ingestion that also sets "
            "``include_workspace_name_in_dataset_urn``. The workspace GUID variant "
            "(Power BI's ``workspace_id_as_urn_part``) is not derivable from the XMLA "
            "endpoint, so only the workspace name is used."
        ),
    )

    credential: Optional[AzureCredentialConfig] = Field(
        default=None,
        description=(
            "Shared Azure credential, as the Azure Data Factory connector takes: "
            "'default' (DefaultAzureCredential), 'service_principal', "
            "'managed_identity' or 'cli'. Use it for scheduled runs inside Azure, "
            "where managed or workload identity avoids storing a client secret. "
            "When set, leave ``auth_type`` and the top-level ``tenant_id``, "
            "``client_id``, ``client_secret``, ``username`` and ``password`` "
            "unset or blank."
        ),
    )
    auth_type: AasAuthType = Field(
        default=AasAuthType.SERVICE_PRINCIPAL,
        description=(
            "Authentication mode: 'service_principal' (client id/secret), "
            "'device_code', 'interactive', or 'username_password'. "
            "'device_code' and 'interactive' need a person to finish the sign-in "
            "at a terminal or browser, so use them only for local CLI runs. "
            "'username_password' uses the resource owner password flow, which "
            "azure-identity deprecates and which cannot satisfy MFA or "
            "conditional access; it also needs ``tenant_id``. Prefer "
            "'service_principal', or ``credential`` for managed identity, "
            "Azure CLI or DefaultAzureCredential. Ignored when ``credential`` "
            "is set."
        ),
    )
    tenant_id: Optional[str] = Field(
        default=None,
        description=(
            "Azure AD tenant (directory) id. Required for service_principal and "
            "username_password."
        ),
    )
    client_id: Optional[str] = Field(
        default=None, description="Azure AD application (client) id."
    )
    client_secret: Optional[SecretStr] = Field(
        default=None, description="Client secret for the service principal."
    )
    username: Optional[str] = Field(
        default=None,
        description=(
            "Username for the username_password auth mode. The account must not "
            "require MFA."
        ),
    )
    password: Optional[SecretStr] = Field(
        default=None, description="Password for the username_password auth mode."
    )

    verify_ssl: bool = Field(
        default=True,
        description="Whether to verify SSL certificates when calling the XMLA endpoint.",
    )
    request_timeout: int = Field(
        default=60, gt=0, description="Per-request timeout in seconds for XMLA calls."
    )

    database_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for databases (models/catalogs) to include.",
    )
    table_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for tables to include.",
    )

    # Feature toggles.
    extract_lineage: bool = Field(
        default=True,
        description="Extract upstream lineage from partition M/Power Query and native SQL.",
    )
    extract_column_level_lineage: bool = Field(
        default=True,
        description="Extract column-level lineage (upstream CLL and intra-model DAX dependencies).",
    )
    extract_model_definition: bool = Field(
        default=True,
        description=(
            "Attach the full TMSL model definition to the cube dataset, and to "
            "the semantic model when emit_semantic_model.enabled is true."
        ),
    )
    emit_semantic_model: EmitSemanticModelConfig = Field(
        default_factory=EmitSemanticModelConfig,
        description="Semantic model, dimension, and metric output. See ``EmitSemanticModelConfig``.",
    )
    extract_roles: bool = Field(
        default=True, description="Extract security roles as custom properties."
    )

    # Shared M-Query engine surface (MQueryLineageConfig protocol)
    server_to_platform_instance: Dict[
        str, Union[OraclePlatformDetail, DataBricksPlatformDetail, PlatformDetail]
    ] = Field(
        default_factory=dict,
        description=(
            "Map an upstream server named in a partition's M/Power Query to its "
            "DataHub platform instance / env so lineage stitches to the native "
            "connector's URNs."
        ),
    )
    native_query_parsing: bool = Field(
        default=True,
        description="Parse ``Value.NativeQuery`` native SQL found inside M expressions.",
    )
    enable_advance_lineage_sql_construct: bool = Field(
        default=True,
        description="Use the advanced SQL-construct path when resolving native-query lineage.",
    )
    convert_lineage_urns_to_lowercase: bool = Field(
        default=True,
        description="Lowercase upstream dataset URNs to match connectors that lowercase names. Has no effect when ``convert_urns_to_lowercase`` is true, which lowercases every URN.",
    )
    m_query_parse_timeout: int = Field(
        default=30,
        gt=0,
        description="Timeout in seconds for parsing a single M/Power Query expression.",
    )
    dsn_to_platform_name: Dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Map an ODBC DSN to the DataHub platform behind it (e.g. "
            "``{'warehouse': 'databricks'}``). A DSN-only data source connection "
            "string names no product, so SQL partitions on it get lineage only "
            "when their DSN is mapped here. Also used by M ``Odbc.*`` sources."
        ),
    )
    dsn_to_database_schema: HiddenFromDocs[Dict[str, str]] = Field(default_factory=dict)
    athena_table_platform_override: HiddenFromDocs[List[AthenaPlatformOverride]] = (
        Field(default_factory=list)
    )
    bigquery_external_query_connection_to_platform: Dict[
        str, BigQueryExternalQueryPlatformDetail
    ] = Field(
        default_factory=dict,
        description=(
            "Map a BigQuery ``EXTERNAL_QUERY`` connection id "
            "(``project.region.connection``) to the external source it federates to, "
            "so lineage points at the real upstream table. Needs "
            "``native_query_parsing`` and ``enable_advance_lineage_sql_construct``."
        ),
    )

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = Field(
        default=None,
        description="Stateful ingestion / stale-entity removal configuration.",
    )

    @field_validator("server")
    @classmethod
    def _validate_server(cls, value: str) -> str:
        # The same parser the client uses, so a value accepted here is one the
        # client can route, and only to an allowed Azure host.
        parse_endpoint(value)
        return normalize_server(value)

    @field_validator("tenant_id", "client_id", "username", mode="after")
    @classmethod
    def _strip_identifier(cls, value: Optional[str]) -> Optional[str]:
        # A whitespace-only id would pass the presence check and fail at token
        # time with an opaque Azure AD error.
        if value is None:
            return None
        return value.strip() or None

    @field_validator("server_to_platform_instance", mode="after")
    @classmethod
    def _reject_case_insensitive_duplicate_server_keys(cls, value: Dict) -> Dict:
        return reject_case_insensitive_duplicate_server_keys(value)

    @model_validator(mode="after")
    def _lowercase_lineage_with_urns(self) -> "AzureAnalysisServicesConfig":
        # The shared M-Query engine, the DSN key check and this connector's
        # lineage all read convert_lineage_urns_to_lowercase. Forcing it here
        # keeps upstream URNs folded like the datasets whenever
        # convert_urns_to_lowercase is on. Declared before the DSN check, which
        # depends on it.
        if self.convert_urns_to_lowercase:
            self.convert_lineage_urns_to_lowercase = True
        return self

    @model_validator(mode="after")
    def _validate_athena_table_platform_override(
        self,
    ) -> "AzureAnalysisServicesConfig":
        validate_athena_platform_overrides(self.athena_table_platform_override)
        return self

    @model_validator(mode="after")
    def _validate_dsn_mappings(self) -> "AzureAnalysisServicesConfig":
        # The shared engine reads dsn_to_database_schema as already split,
        # stripped and checked, the way Power BI's config leaves it.
        validate_dsn_to_database_schema(self.dsn_to_database_schema)
        reject_case_insensitive_duplicate_dsn_keys(
            self.dsn_to_platform_name,
            self.dsn_to_database_schema,
            self.convert_lineage_urns_to_lowercase,
        )
        return self

    def is_upstream_platform_in_dataset_type_mapping(
        self, platform_pair: DataPlatformPair
    ) -> bool:
        # Power BI gates upstreams on its dataset_type_mapping; Analysis Services
        # has no such filter, so every platform the engine resolves is emitted.
        return True

    @model_validator(mode="after")
    def _validate_external_query_flags(self) -> "AzureAnalysisServicesConfig":
        validate_external_query_requires_flags(
            self.bigquery_external_query_connection_to_platform,
            extract_lineage=self.extract_lineage,
            native_query_parsing=self.native_query_parsing,
            enable_advance_lineage_sql_construct=self.enable_advance_lineage_sql_construct,
        )
        return self

    @model_validator(mode="after")
    def _validate_platform_endpoint(self) -> "AzureAnalysisServicesConfig":
        # platform=powerbi only makes sense against a Power BI Premium XMLA
        # endpoint: the URNs are built to merge with the Power BI connector.
        # Pairing it with an asazure endpoint would silently emit entities that
        # stitch to nothing.
        is_powerbi_endpoint = parse_endpoint(self.server).is_powerbi
        if self.platform == constants.PLATFORM_POWERBI and not is_powerbi_endpoint:
            raise ValueError(
                "platform='powerbi' requires a Power BI Premium XMLA endpoint "
                "('powerbi://api.powerbi.com/v1.0/myorg/<workspace>'); "
                f"got server: {self.server}"
            )
        if (
            self.include_workspace_name_in_dataset_urn
            and self.platform != constants.PLATFORM_POWERBI
        ):
            # Silently ignoring it would leave URNs that never stitch to the
            # Power BI connector the recipe author expected to match.
            raise ValueError(
                "include_workspace_name_in_dataset_urn requires platform='powerbi'"
            )
        return self

    @staticmethod
    def _is_blank(value: object) -> bool:
        # Whitespace-only counts as blank; a SecretStr hides its value, so
        # unwrap it first.
        if isinstance(value, SecretStr):
            value = value.get_secret_value()
        if isinstance(value, str):
            return not value.strip()
        return value is None

    @staticmethod
    def _is_blank_secret(value: Optional[SecretStr]) -> bool:
        # The secret itself is passed on unchanged: a password may legitimately
        # start or end with a space. Only an all-whitespace value is missing.
        return value is None or not value.get_secret_value().strip()

    @model_validator(mode="after")
    def _validate_auth(self) -> "AzureAnalysisServicesConfig":
        if self.credential is not None:
            # Two sources of identity would leave it unclear which one signs in.
            # A key left at null, empty or the default auth_type (as recipe
            # templates and the UI form write it) is not a second identity.
            conflicting = sorted(
                name
                for name in _AUTH_FIELDS & self.model_fields_set
                if not self._is_blank(getattr(self, name))
                and not (
                    name == "auth_type"
                    and self.auth_type == AasAuthType.SERVICE_PRINCIPAL
                )
            )
            if conflicting:
                raise ValueError(
                    "credential cannot be combined with: " + ", ".join(conflicting)
                )
            return self
        if self.auth_type == AasAuthType.SERVICE_PRINCIPAL:
            missing = [
                name
                for name, value in (
                    ("tenant_id", self.tenant_id),
                    ("client_id", self.client_id),
                )
                if not value
            ]
            if self._is_blank_secret(self.client_secret):
                missing.append("client_secret")
            if missing:
                raise ValueError(
                    f"auth_type=service_principal requires: {', '.join(missing)}"
                )
        elif self.auth_type == AasAuthType.USERNAME_PASSWORD:
            # ROPC cannot discover the home tenant the way interactive flows
            # do, and the "organizations" fallback fails for guest accounts.
            missing = [
                name
                for name, value in (
                    ("tenant_id", self.tenant_id),
                    ("client_id", self.client_id),
                    ("username", self.username),
                )
                if not value
            ]
            if self._is_blank_secret(self.password):
                missing.append("password")
            if missing:
                raise ValueError(
                    f"auth_type=username_password requires: {', '.join(missing)}"
                )
        elif self.auth_type in (AasAuthType.DEVICE_CODE, AasAuthType.INTERACTIVE) and (
            not self.client_id
        ):
            raise ValueError(f"auth_type={self.auth_type} requires: client_id")
        return self

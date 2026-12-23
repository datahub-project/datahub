import logging
from dataclasses import dataclass, field as dataclass_field
from typing import Annotated, Dict, Optional

from pydantic import Field, SecretStr, field_validator, model_validator

from datahub.configuration._config_enum import ConfigEnum
from datahub.configuration.common import AllowDenyPattern, ConfigModel, Enables
from datahub.configuration.source_common import (
    DatasetSourceConfigMixin,
    Env,
    validate_env,
)
from datahub.emitter.mce_builder import DEFAULT_ENV
from datahub.ingestion.api.incremental_lineage_helper import (
    IncrementalLineageConfigMixin,
)
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.cube.constants import (
    DEFAULT_REQUEST_TIMEOUT_SEC,
    MAX_REQUEST_TIMEOUT_WARNING_THRESHOLD,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.mapping import Constants
from datahub.utilities.stats_collections import TopKDict, int_top_k_dict

logger = logging.getLogger(__name__)


class CubeDeploymentType(ConfigEnum):
    CORE = "CORE"
    CLOUD = "CLOUD"


class CubeDataSourceWarehouseConfig(ConfigModel):
    platform: Optional[str] = Field(
        default=None,
        description=(
            "DataHub platform of this data source's warehouse. Defaults to the "
            "platform mapped from the data source type reported by Cube Cloud."
        ),
    )
    platform_instance: Optional[str] = Field(
        default=None,
        description="Platform instance of this data source's warehouse.",
    )
    env: Optional[str] = Field(
        default=None,
        description="Environment of this data source's warehouse datasets. Defaults to `warehouse_env`.",
    )
    database: Optional[str] = Field(
        default=None,
        description=(
            "Database to prepend to this data source's table references. "
            "Defaults to the database Cube Cloud reports for the data source."
        ),
    )
    convert_lineage_urns_to_lowercase: Optional[bool] = Field(
        default=None,
        description="Defaults to the top-level `convert_lineage_urns_to_lowercase`.",
    )

    @field_validator("env")
    @classmethod
    def _validate_env(cls, v: Optional[str]) -> Optional[str]:
        # None inherits `warehouse_env`; anything else is normalized like it.
        return validate_env(v) if v is not None else None


class CubeSourceConfig(
    StatefulIngestionConfigBase,
    DatasetSourceConfigMixin,
    IncrementalLineageConfigMixin,
):
    api_url: str = Field(
        description=(
            "Base URL of the Cube REST API, including the base path. "
            "For Cube Core this is typically `http://localhost:4000/cubejs-api`; "
            "for Cube Cloud it looks like `https://<name>.cubecloud.dev/cubejs-api`."
        ),
    )
    api_token: SecretStr = Field(
        description=(
            "API token used to authenticate against Cube. For Cube Core this is a "
            "JWT signed with `CUBEJS_API_SECRET`; for the Cube Cloud Metadata API "
            "use a token obtained from the Control Plane API."
        ),
    )
    deployment_type: CubeDeploymentType = Field(
        default=CubeDeploymentType.CORE,
        description="Whether the target is Cube Core (`CORE`) or Cube Cloud (`CLOUD`).",
    )
    use_metadata_api: bool = Field(
        default=True,
        description=(
            "Cube Cloud only. When enabled, the richer Metadata API "
            "(`/v1/entities`) is used to extract warehouse and column-level "
            "lineage, which is merged with the structural metadata from "
            "`/v1/meta`. When disabled, only the `/v1/meta` endpoint is used. "
            "Has no effect for Cube Core deployments."
        ),
    )
    include_private: bool = Field(
        default=False,
        description=(
            "Cube Cloud only. Request private (`public: false`) cubes, views, and "
            "members from the Metadata API, so lineage from public views through "
            "private cubes reaches warehouse tables. Requires `include_hidden: "
            "true` and `use_metadata_api: true`. The token needs the "
            "`meta-private` scope, which Cube Cloud grants only to admins or "
            "users who can read the data model: a minted token requests it "
            "automatically, a pre-supplied `api_token` must already carry it. If "
            "the Metadata API fails or refuses private entities, the run reports "
            "a failure."
        ),
    )

    cloud_api_key: Optional[SecretStr] = Field(
        default=None,
        description=(
            "Cube Cloud Control Plane API key (Account → API keys). When set "
            "together with `deployment_id` and `environment_id`, the connector "
            "automatically mints a metadata-scoped JWT via the Control Plane "
            "`tokens-for-meta-sync` endpoint to access the Metadata API, instead "
            "of requiring a pre-generated token in `api_token`."
        ),
    )
    cloud_api_url: Optional[str] = Field(
        default=None,
        description=(
            "Base URL of the Cube Cloud Control Plane API (e.g. "
            "`https://<tenant>.cubecloud.dev`). If unset, it is derived from the "
            "scheme and host of `api_url`. Only used when `cloud_api_key` is set."
        ),
    )
    deployment_id: Optional[str] = Field(
        default=None,
        description="Cube Cloud deployment id, used to mint a Metadata API token via the Control Plane API.",
    )
    environment_id: Optional[str] = Field(
        default=None,
        description="Cube Cloud environment id, used to mint a Metadata API token via the Control Plane API.",
    )
    security_context: Dict[str, object] = Field(
        default_factory=dict,
        description=(
            "Security context embedded in the minted Metadata API token. Controls "
            "which parts of the data model are visible, following Cube's "
            "multi-tenancy rules."
        ),
    )
    meta_sync_token_expires_in: int = Field(
        default=86400,
        description="Expiry (in seconds) of the minted Metadata API token. Defaults to 24 hours.",
    )

    request_timeout_sec: int = Field(
        default=DEFAULT_REQUEST_TIMEOUT_SEC,
        description="Per-request timeout, in seconds.",
    )

    include_cubes: Annotated[bool, Enables(DatasetSubTypes.CUBE)] = Field(
        default=True,
        description="Whether to ingest base cubes as datasets.",
    )
    # A view is emitted with subtype Semantic Model, and view_pattern
    # resolves to kind View, so include_views switches off both kinds.
    include_views: Annotated[
        bool,
        Enables(DatasetSubTypes.VIEW),
        Enables(DatasetSubTypes.SEMANTIC_MODEL),
    ] = Field(
        default=True,
        description=(
            "Whether to ingest views. By default each view is a dataset with "
            "subtype `Semantic Model`. When `emit_semantic_model_entities` is "
            "true, views are emitted as `semanticModel` / `metric` entities "
            "instead of a view dataset."
        ),
    )

    include_reports: bool = Field(
        default=True,
        description=(
            "Cube Cloud only. Whether to ingest saved reports as DataHub charts, "
            "with lineage to the cubes/views they query. Requires Platform API "
            "access (`cloud_api_key` + `deployment_id`)."
        ),
    )
    include_workbooks: bool = Field(
        default=True,
        description=(
            "Cube Cloud only. Whether to ingest workbooks as DataHub dashboards "
            "containing their reports' charts. Requires Platform API access "
            "(`cloud_api_key` + `deployment_id`)."
        ),
    )
    cube_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for filtering cubes to ingest (matched on the cube name).",
    )
    view_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for filtering views to ingest (matched on the view name).",
    )
    report_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for filtering reports to ingest (matched on the report name).",
    )
    workbook_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for filtering workbooks to ingest (matched on the workbook name).",
    )

    include_lineage: bool = Field(
        default=True,
        description=(
            "Whether to emit lineage. This includes view->cube lineage and, where "
            "available, lineage from cubes to their upstream warehouse tables."
        ),
    )
    include_column_lineage: bool = Field(
        default=True,
        description=(
            "Whether to emit column-level (fine-grained) lineage, including each "
            "metric's column lineage to its logical dataset. Requires "
            "`include_lineage` to be enabled."
        ),
    )
    parse_sql_for_lineage: bool = Field(
        default=True,
        description=(
            "Cube Core only. When the `/v1/meta?extended` response includes a cube's "
            "SQL definition, parse it to derive upstream warehouse lineage. Requires "
            "`warehouse_platform` to be set. The Cloud Metadata API provides lineage "
            "directly, so this is ignored for Cube Cloud."
        ),
    )

    warehouse_platform: Optional[str] = Field(
        default=None,
        description=(
            "DataHub platform name of the warehouse that backs the Cube data model "
            "(e.g. `snowflake`, `bigquery`, `postgres`). Used to build upstream "
            "lineage URNs. If unset, it is auto-detected from the Cube data source "
            "type when the Metadata API is available."
        ),
    )
    warehouse_platform_instance: Optional[str] = Field(
        default=None,
        description="Platform instance of the upstream warehouse, used when building lineage URNs.",
    )
    warehouse_env: Env = Field(
        default=DEFAULT_ENV,
        description="Environment of the upstream warehouse datasets referenced by lineage.",
    )
    warehouse_database: Optional[str] = Field(
        default=None,
        description=(
            "Database name to prepend to upstream warehouse table references that do "
            "not already include one. If unset and `warehouse_platform` is "
            "auto-detected, it is taken from the Cube data source definition when "
            "available."
        ),
    )
    convert_lineage_urns_to_lowercase: bool = Field(
        default=True,
        description=(
            "Whether to lowercase upstream warehouse table and column names when "
            "building lineage URNs. Must match the `convert_urns_to_lowercase` "
            "setting of the warehouse connector (e.g. Snowflake ingests lowercased "
            "URNs by default) so that the lineage edges resolve."
        ),
    )

    resolve_data_sources: bool = Field(
        default=True,
        description=(
            "Resolve the Cube data source of each cube, so lineage of cubes on a "
            "non-default data source points at that data source's warehouse. "
            "Cube Cloud's Metadata API reports the data source on each reference. "
            "Otherwise, when Cube Cloud lists more than one data source or "
            "`data_source_warehouses` names a non-default one, one `/v1/sql` "
            "request per cube asks Cube which data source the cube uses. When "
            "disabled, all warehouse lineage uses the top-level `warehouse_*` "
            "settings."
        ),
    )
    data_source_warehouses: Dict[str, CubeDataSourceWarehouseConfig] = Field(
        default_factory=dict,
        description=(
            "Warehouse settings per Cube data source name, for deployments whose "
            "cubes use several data sources. The `default` data source uses the "
            "top-level `warehouse_*` settings, overridden by any entry here. "
            "Another data source with no entry gets the platform and database "
            "Cube Cloud reports for it. On the same platform as `default` it "
            "keeps `default`'s platform instance, env and lowercasing and, if "
            "Cube reports no database, its database; on a different platform it gets "
            "`warehouse_env` and no platform instance or default database."
        ),
    )

    deployment_url: Optional[str] = Field(
        default=None,
        description=(
            "Base URL of the Cube deployment UI, used to build an external link on "
            "the deployment container. If unset, it is derived from `api_url` by "
            "stripping the API base path."
        ),
    )

    tag_measures_and_dimensions: bool = Field(
        default=True,
        description=(
            "Whether to tag schema fields with `Measure`/`Dimension` (and `Temporal` "
            "for time dimensions) so the kinds of Cube members can be distinguished "
            "and filtered in DataHub."
        ),
    )

    emit_semantic_model_entities: bool = Field(
        default=False,
        description=(
            "If true, emit Cube views as first-class `semanticModel` entities "
            "(logical datasets with subtype `Semantic Model Dataset`, plus a "
            "`metric` entity per view measure) instead of a view dataset. Cubes "
            "stay datasets with subtype `Cube` and remain the physical upstream "
            "of each logical dataset. Default is false so existing view dataset "
            "URNs stay stable. Requires a DataHub server that registers "
            "semanticModel/metric (Cloud >= 2.1.0, or OSS with "
            "`METRICS_ENABLED=true`). File sinks honor this flag. Re-ingest "
            "with stateful ingestion so the previous view datasets are removed."
        ),
    )

    include_hidden: bool = Field(
        default=False,
        description=(
            "Whether to ingest cubes, views, and members that Cube marks as hidden "
            "(`public: false` / `isVisible: false`). Hidden cubes are typically "
            "excluded from Cube's own API consumers; enable this to surface them in "
            "DataHub anyway."
        ),
    )

    emit_member_details: bool = Field(
        default=True,
        description=(
            "Whether to capture Cube member presentation hints (format, drill-down "
            "members, cumulative flag) as schema-field `jsonProps`, and structural "
            "metadata (joins, hierarchies, folders, pre-aggregations) as dataset "
            "custom properties."
        ),
    )

    enable_meta_mapping: bool = Field(
        default=True,
        description="Whether to process `meta_mapping` and `column_meta_mapping` rules.",
    )
    meta_mapping: Dict[str, Dict[str, object]] = Field(
        default_factory=dict,
        description=(
            "Mapping rules applied to the `meta` of each cube/view to derive tags, "
            "glossary terms, owners, domains, and documentation links. Uses the same "
            "syntax as the dbt connector's `meta_mapping`."
        ),
    )
    column_meta_mapping: Dict[str, Dict[str, object]] = Field(
        default_factory=dict,
        description=(
            "Mapping rules applied to the `meta` of each measure/dimension to derive "
            "schema-field tags and glossary terms."
        ),
    )
    tag_prefix: str = Field(
        default="",
        description="Prefix added to tags created via `meta_mapping`.",
    )
    strip_user_ids_from_email: bool = Field(
        default=False,
        description="Whether to strip the email domain from owners derived via `meta_mapping`.",
    )

    domain: Dict[str, AllowDenyPattern] = Field(
        default_factory=dict,
        description=(
            "Regex patterns matched against a cube/view name to assign it to a "
            "DataHub domain (keyed by domain id or urn)."
        ),
    )

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = Field(
        default=None,
        description="Stateful ingestion configuration.",
    )

    @field_validator("meta_mapping", "column_meta_mapping")
    @classmethod
    def validate_meta_mapping(
        cls, value: Dict[str, Dict[str, object]]
    ) -> Dict[str, Dict[str, object]]:
        for key, mapping in value.items():
            if Constants.OPERATION not in mapping:
                raise ValueError(
                    f"meta_mapping '{key}' is missing an '{Constants.OPERATION}' key"
                )
            if Constants.MATCH not in mapping:
                raise ValueError(
                    f"meta_mapping '{key}' is missing a '{Constants.MATCH}' key"
                )
        return value

    @field_validator("api_url")
    @classmethod
    def validate_api_url(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("api_url cannot be empty")
        if not (v.startswith("http://") or v.startswith("https://")):
            raise ValueError("api_url must start with http:// or https://")
        return v.rstrip("/")

    @model_validator(mode="after")
    def validate_cloud_api_credentials(self) -> "CubeSourceConfig":
        # The Cloud-only credentials are meaningless against a Core deployment
        # (the Platform/Metadata APIs are gated on deployment_type == CLOUD), so
        # reject the combination instead of silently ignoring it.
        if self.deployment_type != CubeDeploymentType.CLOUD and (
            self.cloud_api_key or self.deployment_id or self.environment_id
        ):
            raise ValueError(
                "cloud_api_key, deployment_id, and environment_id are only valid "
                "for deployment_type=CLOUD."
            )
        # cloud_api_key + deployment_id together unlock the Platform API
        # (reports/workbooks) and are the prerequisite for minting a Metadata
        # API token. environment_id is additionally required only for the
        # latter, so it may not be supplied on its own.
        if bool(self.cloud_api_key) != bool(self.deployment_id):
            raise ValueError(
                "cloud_api_key and deployment_id must be set together to access "
                "the Cube Cloud Platform and Metadata APIs."
            )
        if self.environment_id and not (self.cloud_api_key and self.deployment_id):
            raise ValueError(
                "environment_id also requires cloud_api_key and deployment_id to "
                "mint a Metadata API token via the Control Plane API."
            )
        return self

    @model_validator(mode="after")
    def validate_include_private(self) -> "CubeSourceConfig":
        # Private entities come back with public: false, so without
        # include_hidden they would be fetched and then dropped as hidden.
        if self.include_private and not (
            self.deployment_type == CubeDeploymentType.CLOUD
            and self.use_metadata_api
            and self.include_hidden
        ):
            raise ValueError(
                "include_private requires deployment_type=CLOUD, "
                "use_metadata_api: true, and include_hidden: true."
            )
        return self

    @field_validator("request_timeout_sec")
    @classmethod
    def validate_request_timeout_sec(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("request_timeout_sec must be positive")
        if v > MAX_REQUEST_TIMEOUT_WARNING_THRESHOLD:
            logger.warning(
                f"request_timeout_sec is set to {v} seconds, which is quite high. "
                f"Consider a value below {MAX_REQUEST_TIMEOUT_WARNING_THRESHOLD} seconds."
            )
        return v


@dataclass
class CubeSourceReport(StaleEntityRemovalSourceReport):
    cubes_scanned: int = 0
    views_scanned: int = 0
    cubes_emitted: int = 0
    views_emitted: int = 0
    measures_scanned: int = 0
    dimensions_scanned: int = 0
    lineage_edges_emitted: int = 0
    column_lineage_edges_emitted: int = 0
    reports_scanned: int = 0
    reports_emitted: int = 0
    workbooks_scanned: int = 0
    workbooks_emitted: int = 0
    filtered_reports: LossyList[str] = dataclass_field(default_factory=LossyList)
    filtered_workbooks: LossyList[str] = dataclass_field(default_factory=LossyList)
    api_calls_count: int = 0
    data_sources_scanned: int = 0
    sql_parsing_failures: int = 0
    cubes_per_data_source: TopKDict[str, int] = dataclass_field(
        default_factory=int_top_k_dict
    )
    data_source_resolution_failures: int = 0
    data_source_lookups_skipped_private: int = 0
    filtered_cubes: LossyList[str] = dataclass_field(default_factory=LossyList)
    filtered_views: LossyList[str] = dataclass_field(default_factory=LossyList)
    semantic_models_emitted: int = 0
    semantic_model_datasets_emitted: int = 0
    metrics_emitted: int = 0
    metadata_api_references_skipped: int = 0
    metadata_api_entities_skipped: int = 0
    # null items in the Metadata API entity list; they carry no entity to lose.
    metadata_api_null_entities_skipped: int = 0

    def report_entity_scanned(self, name: str, is_view: bool) -> None:
        if is_view:
            self.views_scanned += 1
        else:
            self.cubes_scanned += 1

    def report_entity_emitted(self, is_view: bool) -> None:
        if is_view:
            self.views_emitted += 1
        else:
            self.cubes_emitted += 1

    def report_entity_filtered(self, name: str, is_view: bool) -> None:
        if is_view:
            self.filtered_views.append(name)
        else:
            self.filtered_cubes.append(name)

    def report_api_call(self, count: int = 1) -> None:
        self.api_calls_count += count

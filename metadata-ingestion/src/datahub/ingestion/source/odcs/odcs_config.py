from enum import auto
from typing import Dict, List, Optional, Union

from pydantic import Field, field_validator, model_validator

from datahub.configuration._config_enum import ConfigEnum
from datahub.configuration.common import AllowDenyPattern, ConfigModel
from datahub.configuration.git import GitInfo
from datahub.configuration.source_common import EnvConfigMixin
from datahub.configuration.validate_field_removal import pydantic_removed_field
from datahub.emitter.mce_builder import ALL_ENV_TYPES, DEFAULT_ENV
from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.aws.s3_util import is_s3_uri
from datahub.ingestion.source.common.gcs_connection_config import GCSConnectionConfig
from datahub.ingestion.source.common.http_connection_config import HTTPConnectionConfig
from datahub.ingestion.source.gcs.gcs_utils import is_gcs_uri
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.metadata.urns import GlossaryTermUrn
from datahub.utilities.urns.error import InvalidUrnError

# Display name and platform id for the logical-model platform ODCS contracts are
# materialized under. ODCS v3 describes a producer-published dataset spec, so it
# is modeled as a logical `dataset` on its own platform rather than a
# bilateral `dataContract`.
ODCS_PLATFORM = "odcs"

# ODCS `servers[].type` (required by the spec) -> DataHub data platform id.
# Physical binding is derived from the contract itself via this map;
# `server_overrides` refines env / platform_instance / platform per server.
# Server types without an entry (kafka, s3, api, ...) leave the schema entry
# unbound — the logical dataset and its assertions are unaffected.
SERVER_TYPE_TO_PLATFORM: Dict[str, str] = {
    "postgres": "postgres",
    "postgresql": "postgres",
    "mysql": "mysql",
    "snowflake": "snowflake",
    "bigquery": "bigquery",
    "redshift": "redshift",
    "databricks": "databricks",
    "sqlserver": "mssql",
    "trino": "trino",
    "oracle": "oracle",
    "glue": "glue",
    # Remapped to `glue` when the REST catalog is AWS Glue (see
    # odcs_mapper._platform_for_server).
    "iceberg": "iceberg",
}

# Platforms whose DataHub connectors lowercase dataset names by default; the
# composed physical name follows suit when `lowercase_physical_urns` is on.
LOWERCASE_BY_DEFAULT_PLATFORMS = frozenset(("snowflake", "glue"))


class ServerMapping(ConfigModel):
    """Per-server overrides for physical dataset binding.

    The physical platform is normally derived from the spec-required
    `servers[].type`; an override entry refines that derivation for a named
    `servers[].server` — most commonly to set `env` or `platform_instance`,
    or to force a different platform id.
    """

    server: str = Field(
        description="The value of `servers[].server` in the ODCS contract. "
        "If `match_any` is True, this is treated as a wildcard match for any server."
    )
    contract: Optional[str] = Field(
        default=None,
        description="Optional ODCS contract `id` this mapping applies to. A mapping for the "
        "contract wins over one without `contract`, so one server name can map to a "
        "different env or platform instance in different contracts.",
    )
    platform: Optional[str] = Field(
        default=None,
        description="Optional DataHub data platform identifier (e.g. `postgres`, `snowflake`). "
        "When unset, the platform is derived from the server's `type`.",
    )
    env: str = Field(
        default=DEFAULT_ENV,
        description="The environment / fabric type for the produced physical dataset URNs (e.g. PROD, DEV).",
    )
    platform_instance: Optional[str] = Field(
        default=None,
        description="Optional DataHub platform instance, used when the same platform is "
        "deployed multiple times (e.g. multiple Snowflake accounts).",
    )
    match_any: bool = Field(
        default=False,
        description="If True, this mapping matches any `servers[].server` not matched by a more specific mapping. "
        "Use a single catch-all mapping to apply one override to all contracts, or set "
        "`contract` to apply it to every server of one contract.",
    )

    @field_validator("env")
    @classmethod
    def env_must_be_one_of(cls, v: str) -> str:
        if v.upper() not in ALL_ENV_TYPES:
            raise ValueError(f"env must be one of {ALL_ENV_TYPES}, found {v}")
        return v.upper()


class SchemaAssertionCompatibility(ConfigEnum):
    """Compatibility mode for the emitted DATA_SCHEMA assertion.

    Member names are the DataHub `SchemaAssertionCompatibilityClass` constants,
    so this enum is the single source of truth for the valid set; the mapper
    passes the member value straight onto the assertion aspect.
    """

    EXACT_MATCH = auto()
    SUPERSET = auto()
    SUBSET = auto()


def _glossary_term_urn(value: str) -> str:
    try:
        GlossaryTermUrn.from_string(value)
    except InvalidUrnError as e:
        raise ValueError(f"{value!r} is not a glossary term urn") from e
    return value


class RetentionGlossaryTerm(ConfigModel):
    min_days: int = Field(
        ge=0,
        description="Smallest retention, in days, that maps to `term`.",
    )
    term: str = Field(
        description="Glossary term urn, e.g. `urn:li:glossaryTerm:Retention.13Months`."
    )

    _valid_term = field_validator("term")(_glossary_term_urn)


class DataContractUrnMode(ConfigEnum):
    """How the native `dataContract` urn is keyed."""

    ENTITY = auto()
    ID = auto()


class ODCSSourceConfig(
    StatefulIngestionConfigBase[StatefulStaleMetadataRemovalConfig], EnvConfigMixin
):
    """Config for the ODCS ingestion source.

    Reads Open Data Contract Standard (ODCS) v3.x YAML files from a path (file,
    directory, or glob) and materializes each `schema[]` entry as a **logical
    dataset** on the `odcs` platform: dataset properties, canonical schema
    metadata, ownership, tags, quality + schema-compliance assertions, and a
    link to the source document. When a physical dataset can be resolved from
    the contract's typed `servers[]` (refined via `server_overrides` or
    `physical_urn_overrides`), the source also emits a `logicalParent` link
    from the physical dataset to the logical one.
    """

    path: Union[str, List[str]] = Field(
        description="Location of ODCS YAML files: a local file, directory, or glob pattern; an "
        "`s3://` / `gs://` object-store URI (file or glob); or an `http(s)://` URL to a single "
        "file. May also be a list mixing any of the above. When `git_info` is set, non-URI "
        "entries are interpreted relative to the repository checkout.",
    )
    aws_connection: Optional[AwsConnectionConfig] = Field(
        default=None,
        description="AWS connection details for reading ODCS files from `s3://` URIs in `path`. "
        "Required when any `path` entry is an S3 URI.",
    )
    gcs_connection: Optional[GCSConnectionConfig] = Field(
        default=None,
        description="GCS connection (HMAC credentials via the S3-compatible API) for reading ODCS "
        "files from `gs://` URIs in `path`. Required when any `path` entry is a GCS URI. See "
        "https://cloud.google.com/storage/docs/authentication/hmackeys",
    )
    git_info: Optional[GitInfo] = Field(
        default=None,
        description="Git repository to shallow-clone and scan for ODCS files, authenticated with "
        "an SSH deploy key. When set, each non-URI `path` entry is resolved relative to the "
        "repository checkout (e.g. `path: contracts/` or `path: '**/*.odcs.yaml'`).",
    )
    http_connection: Optional[HTTPConnectionConfig] = Field(
        default=None,
        description="Authentication and TLS options for reading ODCS files from `http(s)://` URLs "
        "in `path`. Supports a bearer token or HTTP basic auth, and a `verify_ssl` toggle. "
        "Omit for public URLs that need no authentication.",
    )
    server_overrides: List[ServerMapping] = Field(
        default_factory=list,
        description="Optional per-server overrides for physical binding. The physical platform "
        "is derived from the contract's spec-required `servers[].type`; an override refines "
        "env / platform_instance / platform for a named `servers[].server` value, optionally "
        "only for one contract (`contract`). Binding only affects the `logicalParent` link, "
        "and which table `bind_to_physical_dataset` targets.",
    )
    # Deliberately NOT named `convert_urns_to_lowercase`: the pipeline-level
    # AutoLowercaseUrnsProcessor duck-types on that attribute name and would
    # blanket-lowercase every dataset URN in the stream — including logical
    # `odcs` URNs (losing the contract's casing) and logicalParent targets
    # AFTER they were existence-verified with their original casing.
    lowercase_physical_urns: bool = Field(
        default=True,
        description="Lowercase composed physical dataset names for platforms whose DataHub "
        "connectors lowercase URNs by default (currently snowflake and glue, including iceberg "
        "servers bound to glue). Set False only if your snowflake ingestion runs with "
        "convert_urns_to_lowercase disabled and your contracts already use Glue's lowercase "
        "names, since it applies to both. Logical `odcs` "
        "dataset URNs always preserve the contract's casing.",
    )
    verify_physical_urns_exist: bool = Field(
        default=True,
        description="When a DataHub graph is available (datahub-rest sink), verify each derived "
        "physical dataset URN exists before emitting its `logicalParent` link; URNs not found "
        "are left unbound with a warning instead of creating stub datasets. With no graph "
        "(file sink), emission proceeds without verification. Set False to emit links "
        "optimistically for tables that do not exist yet.",
    )
    tag_prefix: Optional[str] = Field(
        default=None,
        description="Optional prefix prepended to every tag emitted from ODCS `tags` and "
        "property-level `tags` (e.g. `odcs.`). Useful for distinguishing ODCS-sourced tags.",
    )
    strip_owner_email_domain: bool = Field(
        default=False,
        description="ODCS team usernames may be emails. When true, the domain is stripped "
        "so `alice@acme.com` maps to corpuser `alice` — use this when your identity source "
        "(Okta / Azure AD / …) ingests users by bare username. Mutually exclusive with "
        "`owner_email_domain`.",
    )
    owner_email_domain: Optional[str] = Field(
        default=None,
        description="When set, bare (non-email) team usernames get `@<domain>` appended, so "
        "`alice` maps to corpuser `alice@acme.com` — use this when your identity source "
        "ingests users by email. Mutually exclusive with `strip_owner_email_domain`.",
    )
    strict_validation: bool = Field(
        default=False,
        description=(
            "If True, ODCS files failing JSON-Schema validation are skipped (logged as warnings). "
            "If False (default), schema violations are reported as warnings; the contract is still "
            "ingested. Default False matches real-world ODCS files that use deprecated forms (e.g. "
            "top-level `quality[]`); set True to fail-fast on schema violations."
        ),
    )
    replicate_contract_metadata: bool = Field(
        default=True,
        description=(
            "If True (default), contract-level Ownership and GlobalTags are written to the logical "
            "dataset on every ingest run. Set False to skip emitting contract-level Ownership and "
            "GlobalTags so manual UI edits to those aspects survive subsequent ingest runs (the "
            "contract is then a one-time enricher rather than a source of truth)."
        ),
    )
    odcs_versions: List[str] = Field(
        default_factory=lambda: ["3.0.0", "3.0.1", "3.0.2", "3.1.0", "3.2.0"],
        description="List of supported ODCS `apiVersion` values. Contracts with `apiVersion` "
        "outside this list are skipped with a warning.",
    )
    emit_assertions: bool = Field(
        default=True,
        description="Whether to emit Assertion entities derived from the ODCS `quality[]` rules "
        "and from `latency` SLAs (`slaProperties[]`, as freshness assertions). Assertions "
        "target the logical `odcs` dataset (or the physical table with "
        "`bind_to_physical_dataset`) and are emitted whether or not a physical binding "
        "resolves.",
    )
    emit_schema_assertion: bool = Field(
        default=True,
        description="Whether to emit one DATA_SCHEMA assertion per `schema[]` entry, pinning the "
        "contract's declared schema on the logical dataset (or the physical table with "
        "`bind_to_physical_dataset`) so schema drift is evaluable as a contract violation.",
    )
    schema_assertion_compatibility: SchemaAssertionCompatibility = Field(
        default=SchemaAssertionCompatibility.SUPERSET,
        description="Compatibility mode for the DATA_SCHEMA assertion: `SUPERSET` (an instance "
        "must contain at least the contract's fields; extras allowed), `EXACT_MATCH`, or "
        "`SUBSET`.",
    )

    @field_validator("classification_glossary_term_mapping")
    @classmethod
    def classification_mapping_is_unambiguous(cls, v: Dict[str, str]) -> Dict[str, str]:
        mapping: Dict[str, str] = {}
        for value, term in v.items():
            key = value.strip().casefold()
            if not key:
                raise ValueError("classification values cannot be empty")
            if key in mapping:
                raise ValueError(
                    f"classification {value!r} is listed twice, ignoring case"
                )
            mapping[key] = _glossary_term_urn(term)
        return mapping

    @field_validator("retention_glossary_terms")
    @classmethod
    def retention_thresholds_are_unique(
        cls, v: List[RetentionGlossaryTerm]
    ) -> List[RetentionGlossaryTerm]:
        thresholds = [t.min_days for t in v]
        if len(thresholds) != len(set(thresholds)):
            raise ValueError("each retention_glossary_terms min_days must be unique")
        return v

    @field_validator("owner_email_domain")
    @classmethod
    def owner_email_domain_without_at(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        v = v.strip().lstrip("@")
        return v or None

    @model_validator(mode="after")
    def object_store_connection_required_for_uris(self) -> "ODCSSourceConfig":
        raw_paths = self.path if isinstance(self.path, list) else [self.path]
        if any(is_s3_uri(p) for p in raw_paths) and self.aws_connection is None:
            raise ValueError(
                "aws_connection is required because path contains one or more s3:// URIs."
            )
        if any(is_gcs_uri(p) for p in raw_paths) and self.gcs_connection is None:
            raise ValueError(
                "gcs_connection is required because path contains one or more gs:// URIs."
            )
        return self

    @model_validator(mode="after")
    def owner_normalization_knobs_are_exclusive(self) -> "ODCSSourceConfig":
        if self.strip_owner_email_domain and self.owner_email_domain:
            raise ValueError(
                "strip_owner_email_domain and owner_email_domain are mutually "
                "exclusive: one strips domains from emails, the other appends a "
                "domain to bare usernames."
            )
        return self

    @model_validator(mode="after")
    def physical_data_contract_requires_logical_parent(self) -> "ODCSSourceConfig":
        # emit_logical_parent is the master switch for writing any aspect onto
        # physical datasets; without it the physical contract has nowhere to go
        # and the opt-in would silently do nothing. Fail loud instead.
        if self.emit_physical_data_contract and not self.emit_logical_parent:
            raise ValueError(
                "emit_physical_data_contract requires emit_logical_parent: the "
                "physical contract is written onto the bound physical dataset, and "
                "emit_logical_parent is the master switch for writing any aspect "
                "onto physical datasets. Enable emit_logical_parent or disable "
                "emit_physical_data_contract."
            )
        return self

    @model_validator(mode="after")
    def physical_data_contract_needs_entity_mode(self) -> "ODCSSourceConfig":
        # It moves only the contract, leaving its assertions on the logical
        # dataset; an id-keyed contract stays with its assertions.
        if (
            self.emit_data_contract
            and self.emit_physical_data_contract
            and self.data_contract_urn is DataContractUrnMode.ID
        ):
            raise ValueError(
                "emit_physical_data_contract is not supported with data_contract_urn "
                "ID: it would move the data contract onto the physical table without "
                "its assertions. Drop it, or use bind_to_physical_dataset, which moves both."
            )
        return self

    @model_validator(mode="after")
    def data_contract_urn_prefix_needs_id_mode(self) -> "ODCSSourceConfig":
        if (
            self.data_contract_urn_prefix
            and self.data_contract_urn is not DataContractUrnMode.ID
        ):
            raise ValueError(
                "data_contract_urn_prefix is only used when data_contract_urn is ID."
            )
        return self

    @model_validator(mode="after")
    def physical_binding_needs_id_keyed_contract(self) -> "ODCSSourceConfig":
        # An entity-keyed contract on a physical table shares its urn with a
        # hand-written one, and its term attribution with any other contract
        # bound to that table.
        if self.bind_to_physical_dataset and (
            self.data_contract_urn is not DataContractUrnMode.ID
            or not self.emit_logical_parent
        ):
            raise ValueError(
                "bind_to_physical_dataset needs data_contract_urn set to ID and "
                "emit_logical_parent, the switch for writing onto physical datasets."
            )
        return self

    @field_validator("data_contract_urn_prefix")
    @classmethod
    def data_contract_urn_prefix_without_slashes(
        cls, v: Optional[str]
    ) -> Optional[str]:
        if v is None:
            return None
        prefix = v.strip().strip("/")
        if not prefix:
            raise ValueError("data_contract_urn_prefix needs a non-slash character")
        return prefix

    emit_logical_parent: bool = Field(
        default=True,
        description="Whether to emit a `logicalParent` link from each resolved physical dataset to "
        "its logical ODCS dataset (the `PhysicalInstanceOf` relationship). Disable to keep ODCS "
        "from writing any aspect onto physical datasets.",
    )
    emit_data_contract: bool = Field(
        default=True,
        description="Whether to emit a native DataHub `dataContract` entity for each schema entry, "
        "on the dataset its assertions target: the logical `odcs` dataset (rendered under the "
        "LOGICAL_MODELS_ENABLED flag), or the physical table with `bind_to_physical_dataset`. "
        "The contract references the "
        "schema and data-quality Assertion URNs (no assertions are duplicated). State mirrors the "
        "ODCS `status`: `active` and `deprecated` -> ACTIVE, `proposed` and `draft` -> PENDING, "
        "and a `retired` contract is not emitted. Requires at least one of "
        "`emit_assertions` / `emit_schema_assertion` to have produced an assertion for the entry.",
    )
    emit_physical_data_contract: bool = Field(
        default=False,
        description="Whether to ALSO emit the native `dataContract` onto the bound physical "
        "dataset (in addition to the logical one), so it surfaces on the table consumers browse. "
        "Off by default because the contract URN is keyed on the target entity and matches the "
        "hand-authored SDK convention exactly: enabling this makes ODCS the owner of that "
        "dataset's contract and overwrites any hand-authored contract on it. It is always emitted "
        "non-primary (never stale-removed, so it cannot soft-delete a hand-authored contract) and "
        "requires `emit_logical_parent` (the master switch for writing onto physical datasets). "
        "Note: the referenced assertions target the logical dataset, so the contract may render "
        "with limited detail on the physical table until assertions can target it directly. "
        "Not supported with `data_contract_urn: ID`; use `bind_to_physical_dataset`, which "
        "puts the contract and its assertions on the physical table.",
    )
    bind_to_physical_dataset: bool = Field(
        default=False,
        description="Put each bound schema entry's assertions and data contract on its "
        "physical table instead of the logical `odcs` dataset; a one-server contract then "
        "gets no logical dataset. Requires `data_contract_urn: ID` and `emit_logical_parent`.",
    )
    classification_glossary_term_mapping: Dict[str, str] = Field(
        default_factory=dict,
        description="Map of ODCS property `classification` value (case-insensitive) to a "
        "glossary term urn, used instead of the `classification-<value>` term.",
    )
    retention_glossary_terms: List[RetentionGlossaryTerm] = Field(
        default_factory=list,
        description="Glossary terms for a table's `retention` SLA: the entry with the "
        "largest `min_days` not above the retention is added to the dataset.",
    )
    data_contract_urn: DataContractUrnMode = Field(
        default=DataContractUrnMode.ENTITY,
        description="How data contract urns are keyed. `ENTITY` (default) keys each contract "
        "on the dataset it governs, as the DataHub SDK does. `ID` gives each schema entry "
        "`urn:li:dataContract:[<prefix>/]<odcs id>/<schema entry id or name>`: one contract "
        "that ODCS owns, holding the full ODCS document. The schema entry's `id` (ODCS "
        "v3.1+) is used when it has one, since the spec keeps it stable across versions.",
    )
    data_contract_urn_prefix: Optional[str] = Field(
        default=None,
        description="Prefix for `ID` contract urns, e.g. `<github org>/<repo>`, so ODCS ids "
        "only need to be unique within one repository.",
    )
    emit_data_product_association: bool = Field(
        default=False,
        description="Whether to add the dataset each contract governs to the DataHub Data Product "
        "named by the contract's `dataProduct` field, as an **output port** — under ODPS a data "
        "product lists its contracts under `outputPorts`. The physical dataset is used when the "
        "contract binds to one, otherwise the logical `odcs` dataset. The value is resolved "
        "against existing products (full URN, then `urn:li:dataProduct:<value>`, then an exact "
        "match on product name); see `verify_data_product_exists` for what happens when nothing "
        "matches. The association is an additive patch, so ODCS never clears assets added by hand "
        "or by another source, and the product itself is never stale-removed by ODCS. Off by "
        "default: the ODCS field is free text, so a run only produces the right membership once "
        "those values line up with your products.",
    )
    verify_data_product_exists: bool = Field(
        default=True,
        description="When a DataHub graph is available (datahub-rest sink), require the Data "
        "Product named by `dataProduct` to exist before adding the contract's dataset to it; "
        "values matching no product are reported and skipped instead of creating a stub product. "
        "With no graph (file sink), the association is emitted without verification. Set False for "
        "a contract-first workflow where the products do not exist yet: ODCS then creates the "
        "product at `urn:li:dataProduct:<value>` — the same urn `datahub dataproduct upsert` "
        "derives from a product id — named after the value.",
    )
    emit_domain_association: bool = Field(
        default=False,
        description="Whether to set the DataHub Domain named by the contract's `domain` field "
        "on the contract's logical `odcs` datasets. Physical datasets are never touched. The "
        "value is resolved against existing domains (as a full URN or `urn:li:domain:<value>`, "
        "then by an exact, case-insensitive match on domain name); see `verify_domain_exists` "
        "for what happens when nothing matches. With this on, the contract owns the logical "
        "dataset's domain: a contract without `domain` clears it, while a value that does not "
        "resolve leaves it unchanged. Off by default: the ODCS field is free text.",
    )
    verify_domain_exists: bool = Field(
        default=False,
        description="When a DataHub graph is available (datahub-rest sink), require the Domain "
        "named by `domain` to exist; values matching no domain are reported and skipped. Off "
        "by default (unlike `verify_data_product_exists`): ODCS creates a missing domain at "
        "`urn:li:domain:<value>`, named after the value, with a description noting that the "
        "ODCS connector created it. Only values that form a valid id are created; others "
        "(e.g. containing commas or parentheses) must match an existing domain by name. With "
        "no graph (file sink), the id-derived urn is set unverified and nothing is created.",
    )
    physical_urn_overrides: Dict[str, Dict[str, str]] = Field(
        default_factory=dict,
        description="Map of ODCS contract `id` to a map of `schema[]` entry NAME to an explicit "
        "physical DataHub Dataset URN, bypassing server-based derivation for those entries. An "
        "empty-string URN deliberately leaves the named entry unbound; schema entries absent "
        "from the map fall back to server-based derivation. Keys that match no schema entry "
        "produce a warning (typo guard), and so does a value that is not a dataset URN "
        "with a known env or that contains `${VAR}`, which leaves the entry unbound.",
    )
    logical_dataset_name_template: str = Field(
        default="{contract_id}.{schema_name}",
        description="Template for the logical `odcs` dataset name (the URN name segment). "
        "Available placeholders: `{contract_id}`, `{schema_name}`, `{contract_version}`.",
    )
    dataset_pattern: AllowDenyPattern = Field(
        default_factory=AllowDenyPattern.allow_all,
        description="Regex allow/deny patterns applied to the logical `odcs` dataset name "
        "(as composed by `logical_dataset_name_template`, e.g. `{contract_id}.{schema_name}`). "
        "Schema entries whose logical name does not match are skipped along with their "
        "assertions and `logicalParent` link. Matched case-insensitively by default.",
    )
    file_extensions: List[str] = Field(
        default_factory=lambda: [".yaml", ".yml", ".odcs.yaml", ".odcs.yml"],
        description="File extensions considered ODCS YAML files when scanning a directory.",
    )
    max_input_file_bytes: int = Field(
        default=5 * 1024 * 1024,
        description="Maximum size of an ODCS YAML file to load. Files exceeding this are skipped "
        "with a warning. Defaults to 5 MB. This guards the YAML parser from unbounded inputs.",
    )
    follow_symlinks: bool = Field(
        default=False,
        description="If true, follow symlinks when discovering ODCS files. Off by default to "
        "prevent disclosure via symlink escape in shared/multi-tenant directories. When enabled, "
        "the source still requires that resolved targets stay within the configured root.",
    )

    # Removed when ODCS pivoted from emitting `dataContract` entities to logical
    # datasets; dataset URN overrides became physical_urn_overrides (a list per
    # contract to match the schema[] fan-out).
    _removed_raw_contract_size_limit = pydantic_removed_field(
        "raw_contract_size_limit_bytes", "June", 2026
    )
    _removed_dataset_urn_overrides = pydantic_removed_field(
        "dataset_urn_overrides", "June", 2026
    )

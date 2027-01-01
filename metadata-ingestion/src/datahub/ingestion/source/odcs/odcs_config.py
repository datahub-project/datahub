from enum import auto
from typing import Dict, List, Optional, Union

from pydantic import Field, field_validator, model_validator

from datahub.configuration._config_enum import ConfigEnum
from datahub.configuration.common import AllowDenyPattern, ConfigModel
from datahub.configuration.git import GitInfo
from datahub.configuration.source_common import EnvConfigMixin, validate_env
from datahub.configuration.validate_field_removal import pydantic_removed_field
from datahub.emitter.mce_builder import DEFAULT_ENV
from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.aws.s3_util import is_s3_uri
from datahub.ingestion.source.common.gcs_connection_config import GCSConnectionConfig
from datahub.ingestion.source.common.http_connection_config import HTTPConnectionConfig
from datahub.ingestion.source.common.object_store_files import http_url_secrets
from datahub.ingestion.source.gcs.gcs_utils import is_gcs_uri
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.masking.secret_registry import SecretRegistry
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
        description="Apply this mapping to one contract only, by its ODCS `id`. It wins over mappings for every contract.",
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
        description="Apply this mapping to any server no more specific mapping matches (with `contract`, any server of that contract).",
    )

    @field_validator("env")
    @classmethod
    def env_must_be_one_of(cls, v: str) -> str:
        return validate_env(v)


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
        description="ODCS YAML files to read: a local file, directory or glob, an `s3://` or `gs://` URI, or an `http(s)://` URL, or a list of these. Relative to the repository when `git_info` is set.",
    )
    aws_connection: Optional[AwsConnectionConfig] = Field(
        default=None,
        description="AWS connection details for reading ODCS files from `s3://` URIs in `path`. "
        "Required when any `path` entry is an S3 URI.",
    )
    gcs_connection: Optional[GCSConnectionConfig] = Field(
        default=None,
        description="GCS HMAC credentials for `gs://` paths. Required when any `path` entry is a GCS URI.",
    )
    git_info: Optional[GitInfo] = Field(
        default=None,
        description="Git repository to clone and read contracts from, with an SSH deploy key. Its `repo`, `branch` and `url_template` also build the link each contract gets to its file.",
    )
    http_connection: Optional[HTTPConnectionConfig] = Field(
        default=None,
        description="Bearer token or basic auth, and TLS verification, for `http(s)://` paths.",
    )
    server_overrides: List[ServerMapping] = Field(
        default_factory=list,
        description="Per-server overrides for physical binding: `env`, `platform_instance` or `platform` for a named `servers[].server`, for every contract or one (`contract`).",
    )
    # Deliberately NOT named `convert_urns_to_lowercase`: the pipeline-level
    # AutoLowercaseUrnsProcessor duck-types on that attribute name and would
    # blanket-lowercase every dataset URN in the stream — including logical
    # `odcs` URNs (losing the contract's casing) and logicalParent targets
    # AFTER they were existence-verified with their original casing.
    lowercase_physical_urns: bool = Field(
        default=True,
        description="Lowercase physical dataset names for platforms whose connectors lowercase urns (Snowflake, Glue, and Iceberg servers bound to Glue). Logical `odcs` urns keep the contract's casing.",
    )
    verify_physical_urns_exist: bool = Field(
        default=True,
        description="With a DataHub connection, only bind to physical tables that exist in DataHub, so no stub datasets are created.",
    )
    tag_prefix: Optional[str] = Field(
        default=None,
        description="Optional prefix prepended to every tag emitted from ODCS `tags` and "
        "property-level `tags` (e.g. `odcs.`). Useful for distinguishing ODCS-sourced tags.",
    )
    strip_owner_email_domain: bool = Field(
        default=False,
        description="Map an email owner such as `alice@acme.com` to the user `alice`.",
    )
    owner_email_domain: Optional[str] = Field(
        default=None,
        description="Append `@<domain>` to bare owner usernames.",
    )
    strict_validation: bool = Field(
        default=False,
        description="Skip contracts that fail ODCS JSON Schema validation instead of only reporting them.",
    )
    replicate_contract_metadata: bool = Field(
        default=True,
        description="Write the contract's owners and top-level tags to its logical datasets. Turn off to stop writing both, "
        "which keeps owners edited in DataHub. Schema-entry tags are always written and replace the dataset's tags.",
    )
    odcs_versions: List[str] = Field(
        default_factory=lambda: ["3.0.0", "3.0.1", "3.0.2", "3.1.0", "3.2.0"],
        description="List of supported ODCS `apiVersion` values. Contracts with `apiVersion` "
        "outside this list are skipped with a warning.",
    )
    emit_assertions: bool = Field(
        default=True,
        description="Emit assertions for `quality[]` rules and `latency` SLAs.",
    )
    emit_schema_assertion: bool = Field(
        default=True,
        description="Emit a schema assertion per `schema[]` entry that pins the declared columns.",
    )
    schema_assertion_compatibility: SchemaAssertionCompatibility = Field(
        default=SchemaAssertionCompatibility.SUPERSET,
        description="How the schema assertion compares columns: `SUPERSET`, `EXACT_MATCH` or `SUBSET`.",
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

    @property
    def path_entries(self) -> List[str]:
        """`path` as a list, whether one value or several were configured."""
        return self.path if isinstance(self.path, list) else [self.path]

    @field_validator("owner_email_domain")
    @classmethod
    def owner_email_domain_without_at(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        v = v.strip().lstrip("@")
        return v or None

    @model_validator(mode="after")
    def register_url_secrets(self) -> "ODCSSourceConfig":
        # `path` and git_info's URLs are plain str, so _register_secret_fields
        # never sees credentials in them. Registered by hand so they are masked
        # wherever they surface, such as an HTTP library's error while a
        # contract is read. Defined first so it runs first.
        secrets: Dict[str, str] = {}
        for index, value in enumerate(self.path_entries):
            secrets.update(http_url_secrets(f"path.{index}", value))
        if self.git_info is not None:
            secrets.update(http_url_secrets("git_info.repo", self.git_info.repo))
            if self.git_info.url_template:
                secrets.update(
                    http_url_secrets(
                        "git_info.url_template", self.git_info.url_template
                    )
                )
        if secrets:
            SecretRegistry.get_instance().register_secrets_batch(secrets)
        return self

    @model_validator(mode="after")
    def object_store_connection_required_for_uris(self) -> "ODCSSourceConfig":
        if any(is_s3_uri(p) for p in self.path_entries) and self.aws_connection is None:
            raise ValueError(
                "aws_connection is required because path contains one or more s3:// URIs."
            )
        if (
            any(is_gcs_uri(p) for p in self.path_entries)
            and self.gcs_connection is None
        ):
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
        description="Link each bound physical table to its logical dataset with `logicalParent`. Turn off to keep ODCS from writing onto physical tables.",
    )
    emit_data_contract: bool = Field(
        default=True,
        description="Emit a native data contract per `schema[]` entry, referencing its assertions.",
    )
    emit_physical_data_contract: bool = Field(
        default=False,
        description="With `emit_data_contract`, also put the contract on the bound physical table. With the default `entity` urn this replaces a hand-written contract on that table. Requires `emit_logical_parent`. Not supported with `data_contract_urn: ID`; use `bind_to_physical_dataset`.",
    )
    bind_to_physical_dataset: bool = Field(
        default=False,
        description="Put a bound entry's assertions and contract on its physical table instead of the logical dataset. Requires `data_contract_urn: ID` and `emit_logical_parent`.",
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
        description="How contract urns are keyed: `ENTITY` (default) on the dataset, or `ID` on the ODCS id and the schema entry's `id`, else its name.",
    )
    data_contract_urn_prefix: Optional[str] = Field(
        default=None,
        description="Prefix for `ID` contract urns, e.g. `<github org>/<repo>`, so ODCS ids "
        "only need to be unique within one repository.",
    )
    emit_data_product_association: bool = Field(
        default=False,
        description="Add each contract's dataset to the Data Product its `dataProduct` names, as an output port.",
    )
    verify_data_product_exists: bool = Field(
        default=True,
        description="Only add to Data Products that exist. Turn off to create a product DataHub confirms is missing at "
        "`urn:li:dataProduct:<value>`; with a file sink the id-derived urn is used unverified and nothing is created.",
    )
    emit_domain_association: bool = Field(
        default=False,
        description="Set the Domain the contract's `domain` names on its logical datasets. A contract without `domain` clears it; "
        "a value that doesn't resolve leaves it unchanged.",
    )
    verify_domain_exists: bool = Field(
        default=False,
        description="Only set Domains that exist. Off by default, so a domain DataHub confirms is missing is created at "
        "`urn:li:domain:<value>`; with a file sink the id-derived urn is set unverified and nothing is created.",
    )
    physical_urn_overrides: Dict[str, Dict[str, str]] = Field(
        default_factory=dict,
        description="Explicit physical dataset urns, keyed by contract id and then `schema[]` entry name. An empty string leaves an entry unbound.",
    )
    logical_dataset_name_template: str = Field(
        default="{contract_id}.{schema_name}",
        description="Template for the logical `odcs` dataset name (the URN name segment). "
        "Available placeholders: `{contract_id}`, `{schema_name}`, `{contract_version}`.",
    )
    dataset_pattern: AllowDenyPattern = Field(
        default_factory=AllowDenyPattern.allow_all,
        description="Allow and deny regexes on the logical dataset name, `{contract_id}.{schema_name}` by default.",
    )
    file_extensions: List[str] = Field(
        default_factory=lambda: [".yaml", ".yml", ".odcs.yaml", ".odcs.yml"],
        description="File extensions considered ODCS YAML files when scanning a directory.",
    )
    max_input_file_bytes: int = Field(
        default=5 * 1024 * 1024,
        gt=0,
        description="Maximum size of an ODCS YAML file to load. Files exceeding this are skipped "
        "with a warning. Defaults to 5 MB. This guards the YAML parser from unbounded inputs.",
    )
    follow_symlinks: bool = Field(
        default=False,
        description="Follow symlinks. Those found in a directory or glob must point inside it; a symlink named directly in "
        "`path` is read wherever it points.",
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

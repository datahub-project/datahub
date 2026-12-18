import warnings
from dataclasses import dataclass
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    Final,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypeVar,
)

import pydantic
from pydantic import field_validator, model_validator
from typing_extensions import LiteralString

import datahub.emitter.mce_builder as builder
from datahub.configuration.common import ConfigModel, ConfigurationWarning
from datahub.configuration.source_common import PlatformDetail
from datahub.ingestion.source.common.m_query.odbc import (
    normalize_dsn_key,
    normalize_platform_name,
)

# Literal M-Query value emitted when a source argument resolves to null. Kept as a
# constant because it is compared against parsed argument strings, not Python None.
M_QUERY_NULL = '"null"'

# Marker attached to an upstream URN when native SQL parsing of an M-Query
# NativeQuery expression fails; downstream code surfaces it in the report.
SQL_PARSING_FAILURE: Final[LiteralString] = "SQL Parsing Failure"
EXTERNAL_QUERY_NOT_MAPPED: Final[LiteralString] = (
    "BigQuery EXTERNAL_QUERY connection not mapped"
)
M_QUERY_NAVIGATION_UNRESOLVED: Final[LiteralString] = (
    "M-Query navigation not resolved to a table"
)


@dataclass
class DataPlatformPair:
    datahub_data_platform_name: str
    powerbi_data_platform_name: str


@dataclass
class PowerBIPlatformDetail:
    data_platform_pair: DataPlatformPair
    data_platform_server: str


class SupportedDataPlatform(Enum):
    POSTGRES_SQL = DataPlatformPair(
        powerbi_data_platform_name="PostgreSQL", datahub_data_platform_name="postgres"
    )

    ORACLE = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    SNOWFLAKE = DataPlatformPair(
        powerbi_data_platform_name="Snowflake", datahub_data_platform_name="snowflake"
    )

    MS_SQL = DataPlatformPair(
        powerbi_data_platform_name="Sql", datahub_data_platform_name="mssql"
    )

    GOOGLE_BIGQUERY = DataPlatformPair(
        powerbi_data_platform_name="GoogleBigQuery",
        datahub_data_platform_name="bigquery",
    )

    AMAZON_ATHENA = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    AMAZON_REDSHIFT = DataPlatformPair(
        powerbi_data_platform_name="AmazonRedshift",
        datahub_data_platform_name="redshift",
    )

    DATABRICKS_SQL = DataPlatformPair(
        powerbi_data_platform_name="Databricks", datahub_data_platform_name="databricks"
    )

    DatabricksMultiCloud_SQL = DataPlatformPair(
        powerbi_data_platform_name="DatabricksMultiCloud",
        datahub_data_platform_name="databricks",
    )

    MYSQL = DataPlatformPair(
        powerbi_data_platform_name="MySQL",
        datahub_data_platform_name="mysql",
    )

    HIVE = DataPlatformPair(
        powerbi_data_platform_name="Hive",
        datahub_data_platform_name="hive",
    )

    ODBC = DataPlatformPair(
        powerbi_data_platform_name="Odbc",
        datahub_data_platform_name="odbc",
    )

    # Starburst's Power BI connectors target Trino-protocol clusters, ingested
    # under the "trino" platform (there is no separate "starburst" platform).
    STARBURST_TRINO = DataPlatformPair(
        powerbi_data_platform_name="Starburst",
        datahub_data_platform_name="trino",
    )

    # Fabric OneLake for DirectLake lineage (Lakehouse/Warehouse tables)
    FABRIC_ONELAKE = DataPlatformPair(
        powerbi_data_platform_name="FabricOneLake",
        datahub_data_platform_name="fabric-onelake",
    )


# Platforms Power BI reaches only through a BigQuery EXTERNAL_QUERY federation,
# with no Power BI connector of their own. Each borrows the Power BI datasource
# type of the engine it speaks, so dataset_type_mapping filtering still applies,
# while its lineage lands on the platform its own DataHub source emits on.
EXTERNAL_QUERY_ONLY_PLATFORMS: Dict[str, DataPlatformPair] = {
    "alloydb": DataPlatformPair(
        datahub_data_platform_name="alloydb",
        powerbi_data_platform_name=SupportedDataPlatform.POSTGRES_SQL.value.powerbi_data_platform_name,
    ),
}


def _strip_and_reject_blank(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        raise ValueError("must not be empty or whitespace")
    return stripped


class OraclePlatformDetail(PlatformDetail):
    default_schema: Optional[str] = pydantic.Field(
        default=None,
        description=(
            "Owner/schema applied to unqualified table references inside "
            '``Oracle.Database(…, Query="…")`` inline native SQL, so they resolve '
            "to your ingested Oracle datasets. Also used for ODBC SQL queries "
            "(``Odbc.Query``) when dsn_to_database_schema gives the DSN no schema. "
            "Not used by hierarchical navigation."
        ),
    )
    default_database: Optional[str] = pydantic.Field(
        default=None,
        description=(
            "Database segment prepended to the table name to opt into 3-part "
            "``database.schema.table`` Oracle URNs. Used on three paths: (1) native "
            "``Oracle.Database`` SQL when the connection is a bare TNS alias or "
            "descriptor (which carries no database), (2) ODBC hierarchical "
            "navigation when the navigation does not itself supply a database node, "
            "and (3) ODBC SQL queries (``Odbc.Query``). On the ODBC paths a "
            "navigation database wins, then the database segment of a "
            "dsn_to_database_schema value (including a one-part value), and only "
            "then default_database; without default_database, ODBC URNs carry no "
            "database. Set this to match the "
            "database segment your Oracle ingestion uses, only when that ingestion "
            "emits 3-part ``database.schema.table`` URNs "
            "(``add_database_name_to_urn: true``); leave unset for the default "
            "2-part URNs and for EZ-Connect ``host:port/service`` connections."
        ),
    )

    @field_validator("default_schema", "default_database")
    @classmethod
    def _validate_optional_str(cls, value: Optional[str]) -> Optional[str]:
        return _strip_and_reject_blank(value)

    # Requires at least one knob. This is also relied on to disambiguate
    # OraclePlatformDetail from a plain PlatformDetail in the
    # server_to_platform_instance Union: a plain {platform_instance} entry fails
    # this check, so it is never a valid OraclePlatformDetail candidate —
    # independent of pydantic's union-resolution order.
    @model_validator(mode="after")
    def _require_at_least_one_default(self) -> "OraclePlatformDetail":
        if self.default_schema is None and self.default_database is None:
            raise ValueError(
                "OraclePlatformDetail requires 'default_schema' and/or "
                "'default_database'; use a plain platform-instance mapping if "
                "you need neither."
            )
        return self


class BigQueryExternalQueryPlatformDetail(PlatformDetail):
    """Maps a BigQuery ``EXTERNAL_QUERY`` connection to the external source it federates to.

    BigQuery federation (``EXTERNAL_QUERY(connection, sql)``) runs the inner SQL on an
    external engine such as Cloud SQL or AlloyDB (which expose MySQL/PostgreSQL). The
    connection id (``project.region.connection``) does not reveal the external platform,
    so this mapping supplies it, letting M-Query lineage point at the real upstream table
    on that platform instead of failing to resolve a URN. ``platform`` must be a
    recognized DataHub platform (see ``SupportedDataPlatform`` and
    ``EXTERNAL_QUERY_ONLY_PLATFORMS``).
    """

    platform: str = pydantic.Field(
        min_length=1,
        description="Target DataHub platform of the external source the EXTERNAL_QUERY "
        "federates to (e.g. 'postgres', 'alloydb', 'mysql', 'snowflake').",
    )
    default_database: Optional[str] = pydantic.Field(
        default=None,
        description="Database prepended to unqualified or 2-part table names in the "
        "federated (inner) SQL. The EXTERNAL_QUERY connection id does not carry the "
        "external database name, so set this when your external source's ingestion emits "
        "3-part database.schema.table URNs so the lineage URNs match.",
    )
    default_schema: Optional[str] = pydantic.Field(
        default=None,
        description="Schema applied to unqualified table references in the federated "
        "(inner) SQL.",
    )

    @field_validator("platform")
    @classmethod
    def _validate_known_platform(cls, value: str) -> str:
        known_platforms = {
            item.value.datahub_data_platform_name for item in SupportedDataPlatform
        } | set(EXTERNAL_QUERY_ONLY_PLATFORMS)
        if value not in known_platforms:
            raise ValueError(
                f"platform '{value}' is not a recognized DataHub platform. "
                f"Known platforms: {sorted(known_platforms)}."
            )
        return value

    @field_validator("default_schema", "default_database")
    @classmethod
    def _validate_optional_str(cls, value: Optional[str]) -> Optional[str]:
        return _strip_and_reject_blank(value)


class AthenaPlatformOverride(ConfigModel):
    """
    Configuration for overriding the platform of Athena federated tables.

    Use this when Athena queries data from federated sources (e.g., MySQL) and you
    want the lineage to point to the actual source platform instead of Athena. The
    rewritten URN keeps Athena's database.table name, so it only matches targets whose
    own source plugin emits two-part names.
    """

    database: str = pydantic.Field(
        min_length=1,
        description="The database name in the Athena query (after catalog stripping).",
    )
    table: str = pydantic.Field(
        min_length=1,
        description="The table name in the Athena query.",
    )
    platform: str = pydantic.Field(
        min_length=1,
        description="The target DataHub platform name (e.g., 'mysql'). The URN keeps "
        "Athena's database.table name, so only targets whose source plugin emits "
        "two-part names match; a three-tier target such as 'postgres' (which emits "
        "database.schema.table) never joins.",
    )
    dsn: Optional[str] = pydantic.Field(
        default=None,
        description="Optional DSN to scope this override to a specific data source. "
        "If specified, this override only applies when the query comes from this DSN.",
    )
    platform_instance: Optional[str] = pydantic.Field(
        default=None,
        description="Optional platform_instance of the target platform. Set this when "
        "the federated source (e.g. the MySQL server) is ingested under a "
        "platform_instance, so the overridden lineage URN matches that connector's "
        "entities. The Athena platform_instance is never carried over — it names an "
        "Athena deployment, not the source. Leave unset to target instance-less "
        "entities.",
    )
    env: Optional[str] = pydantic.Field(
        default=None,
        description="Optional environment of the target platform's entities (e.g. "
        "'PROD'). Set this when the federated source is ingested under a different "
        "env than the Athena server. Leave unset to keep the Athena server's env.",
    )

    @field_validator("platform_instance")
    @classmethod
    def _validate_platform_instance(cls, value: Optional[str]) -> Optional[str]:
        return _strip_and_reject_blank(value)

    @field_validator("env")
    @classmethod
    def _validate_env(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        if value.upper() not in builder.ALL_ENV_TYPES:
            raise ValueError(
                f"env must be one of {builder.ALL_ENV_TYPES}, found {value}"
            )
        return value.upper()


def validate_external_query_requires_flags(
    external_query_mapping: Mapping[str, BigQueryExternalQueryPlatformDetail],
    *,
    extract_lineage: bool,
    native_query_parsing: bool,
    enable_advance_lineage_sql_construct: bool,
) -> None:
    # Federation resolution only runs while extracting lineage inside
    # parse_custom_sql, which requires all of these flags. Fail fast so a
    # configured mapping cannot silently no-op.
    if not external_query_mapping:
        return
    missing = [
        flag
        for flag, enabled in (
            ("extract_lineage", extract_lineage),
            ("native_query_parsing", native_query_parsing),
            (
                "enable_advance_lineage_sql_construct",
                enable_advance_lineage_sql_construct,
            ),
        )
        if not enabled
    ]
    if missing:
        raise ValueError(
            "bigquery_external_query_connection_to_platform requires these "
            f"flags enabled: {missing}"
        )


def validate_athena_platform_overrides(
    overrides: Sequence[AthenaPlatformOverride],
) -> None:
    known_platforms: Set[str] = {
        item.value.datahub_data_platform_name for item in SupportedDataPlatform
    }
    for override in overrides:
        if override.platform not in known_platforms:
            raise ValueError(
                f"athena_table_platform_override: platform '{override.platform}' "
                f"for {override.database}.{override.table} is not a recognized DataHub platform. "
                f"Known platforms: {sorted(known_platforms)}."
            )

    # Matching ignores case, so entries for the same dsn/database/table
    # (including ones that differ only in case) must not point at different
    # targets, or the first one listed would win silently.
    seen: Dict[
        Tuple[Optional[str], str, str], Tuple[str, Optional[str], Optional[str]]
    ] = {}
    for override in overrides:
        key = (
            normalize_dsn_key(override.dsn) if override.dsn is not None else None,
            override.database.casefold(),
            override.table.casefold(),
        )
        target = (override.platform, override.platform_instance, override.env)
        if key in seen and seen[key] != target:
            raise ValueError(
                "athena_table_platform_override: entries for "
                f"{override.database}.{override.table} (dsn={override.dsn}) "
                "map to different targets. Matching ignores case, so keep "
                "one entry per table."
            )
        seen.setdefault(key, target)


_V = TypeVar("_V")


def drop_removed_databricks_metastore(value: Any) -> Any:
    """``mode="before"`` helper for ``server_to_platform_instance``: drops the
    removed Databricks ``metastore`` from each entry with a warning naming it.

    It used to prefix the catalog to match Unity Catalog recipes with
    ``include_metastore``, which was removed; old recipes still load.
    """
    if not isinstance(value, dict):
        return value
    cleaned: Dict[Any, Any] = {}
    for server, detail in value.items():
        if isinstance(detail, dict) and "metastore" in detail:
            warnings.warn(
                f"server_to_platform_instance[{server!r}]: `metastore` was "
                "removed on December 2026 and is ignored, please remove it "
                "from your recipe.",
                ConfigurationWarning,
                stacklevel=2,
            )
            detail = {k: v for k, v in detail.items() if k != "metastore"}
        cleaned[server] = detail
    return cleaned


def reject_case_insensitive_duplicate_server_keys(
    value: Dict[str, _V],
) -> Dict[str, _V]:
    # Oracle TNS lookup is case-insensitive in the source system, and the
    # resolver falls back to a case-insensitive key match. If a recipe
    # contained both ``EDWPSFN`` and ``edwpsfn``, that fallback would pick
    # one silently by dict insertion order — a wrong-platform-instance
    # outcome. Reject the ambiguity at config-load time.
    # The resolver's fallback also drops surrounding braces (ODBC DSN keys),
    # so "{My DSN}" and "my dsn" collide the same way.
    seen: Dict[str, str] = {}
    for key in value:
        folded = normalize_dsn_key(key)
        if folded in seen:
            raise ValueError(
                "server_to_platform_instance has case-insensitive duplicate keys: "
                f"{seen[folded]!r} and {key!r}. Recipe keys must differ in more "
                "than case or surrounding braces (the resolver falls back to a "
                "case-insensitive match for Oracle TNS aliases and ODBC DSNs)."
            )
        seen[folded] = key
    return value


def validate_dsn_to_database_schema(dsn_mapping: Dict[str, str]) -> None:
    # The engine splits these values without re-checking them, so every source
    # config that exposes the field must run this validator.
    for key, value in dsn_mapping.items():
        if not isinstance(value, str):
            raise ValueError("dsn_to_database_schema mapping values must be strings")
        parts = value.split(".")
        if len(parts) != 1 and len(parts) != 2:
            raise ValueError(
                f"dsn_to_database_schema invalid mapping value: {value!r} — "
                "expected 'database' or 'database.schema'"
            )
        # Reject blank segments (e.g. "project.", ".dataset", "."); an empty
        # segment would otherwise backfill an empty database/schema level and
        # produce malformed qualified names like "project..table".
        if any(not part.strip() for part in parts):
            raise ValueError(
                f"dsn_to_database_schema invalid mapping value: {value!r} — "
                "segments must not be blank or whitespace-only"
            )
        # Normalise so downstream lookups need not re-strip; also collapses
        # e.g. "prod . data" to "prod.data".
        dsn_mapping[key] = ".".join(part.strip() for part in parts)


def reject_case_insensitive_duplicate_dsn_keys(
    dsn_to_platform_name: Dict[str, str],
    dsn_to_database_schema: Dict[str, str],
    convert_lineage_urns_to_lowercase: bool,
) -> None:
    # Windows ODBC DSNs are case-insensitive, so DSN lookups fall back to a
    # case- and brace-insensitive key match. Keys differing only in case or
    # braces are allowed when they map to the same value (recipes written
    # before that fallback had to list every spelling), but conflicting values
    # would be picked by dict order. Values are compared the way they are
    # consumed: platform names by exactly what normalize_platform_name resolves
    # them to (e.g. "Amazon Redshift" and "AmazonRedshift" are both redshift;
    # unrecognised names all resolve to None and are skipped identically),
    # database/schema values ignoring case when lineage URNs are lowercased.
    # Run after validate_dsn_to_database_schema so the values compared here are
    # already normalised.
    def platform(mapped: str) -> Optional[str]:
        return normalize_platform_name(mapped)[0]

    def database_schema(mapped: str) -> str:
        return mapped.lower() if convert_lineage_urns_to_lowercase else mapped

    checks: List[Tuple[str, Dict[str, str], Callable[[str], Optional[str]]]] = [
        ("dsn_to_platform_name", dsn_to_platform_name, platform),
        ("dsn_to_database_schema", dsn_to_database_schema, database_schema),
    ]
    for field_name, mapping, comparable in checks:
        seen: Dict[str, str] = {}
        for key, mapped in mapping.items():
            folded = normalize_dsn_key(key)
            if folded in seen and comparable(mapping[seen[folded]]) != comparable(
                mapped
            ):
                raise ValueError(
                    f"{field_name} maps keys that name the same DSN to "
                    f"different values: {seen[folded]!r} and {key!r}. DSN names "
                    "are case-insensitive and may be written with or without "
                    "braces, so give each DSN a single value."
                )
            seen.setdefault(folded, key)

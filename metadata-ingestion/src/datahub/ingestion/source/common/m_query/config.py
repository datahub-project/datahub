from dataclasses import dataclass
from enum import Enum
from typing import Callable, Dict, Final, List, Mapping, Optional, Tuple

import pydantic
from pydantic import field_validator, model_validator
from typing_extensions import LiteralString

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


class DataBricksPlatformDetail(PlatformDetail):
    """
    metastore is an additional field used in Databricks connector to generate the dataset urn
    """

    metastore: str = pydantic.Field(
        description="Databricks Unity Catalog metastore name.",
    )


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
    recognized DataHub platform (see ``SupportedDataPlatform``).
    """

    platform: str = pydantic.Field(
        min_length=1,
        description="Target DataHub platform of the external source the EXTERNAL_QUERY "
        "federates to (e.g. 'postgres', 'mysql', 'snowflake').",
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
        }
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

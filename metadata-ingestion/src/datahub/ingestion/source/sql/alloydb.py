from typing import Annotated

from pydantic.fields import Field

from datahub.configuration.common import AllowDenyPattern, Filters
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.sql.postgres import PostgresConfig, PostgresSource

# Schemas AlloyDB creates in every database for its managed extensions
# (columnar engine, index advisor, ML integration, hypothetical indexes) and
# its snapshot-based performance reports (pgsnap, perfsnap, helpobj). All are
# owned by the alloydbadmin role; `ai` belongs to google_ml_integration.
# Exact names, not a `google_` prefix: ELT tools land user data in schemas
# such as google_ads and google_sheets, and those must still be ingested.
ALLOYDB_SYSTEM_SCHEMA_DENY = [
    "^information_schema$",
    "^pgsnap$",
    "^perfsnap$",
    "^helpobj$",
    "^google_columnar_engine$",
    "^google_db_advisor$",
    "^google_hypopg$",
    "^google_ml$",
    "^ai$",
]

# The same extensions also install their views into `public`, which holds user
# tables too, so these are filtered by name rather than by schema.
ALLOYDB_SYSTEM_PUBLIC_VIEW_DENY = [
    r"^[^.]+\.public\.(g_agg_|g_columnar_|g_lap_|google_columnar_engine_|google_db_advisor_|hypopg_)",
]


class AlloyDBConfig(PostgresConfig):
    # Annotated, not a bare redeclaration: pydantic v2 replaces the annotation
    # wholesale, so restating an inherited field without it drops the Filters(...)
    # the parent attached (see CockroachDBConfig).
    schema_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.SCHEMA)
    ] = Field(
        default=AllowDenyPattern(deny=ALLOYDB_SYSTEM_SCHEMA_DENY),
        description="Regex patterns for schemas to filter in ingestion. The default "
        "denies the schemas AlloyDB creates for its managed extensions; keep those "
        "entries when overriding.",
    )
    table_pattern: Annotated[AllowDenyPattern, Filters(DatasetSubTypes.TABLE)] = Field(
        default=AllowDenyPattern(deny=ALLOYDB_SYSTEM_PUBLIC_VIEW_DENY),
        description="Regex patterns for tables and views to filter in ingestion, "
        "matched against database.schema.table. The default denies the views "
        "AlloyDB's managed extensions install in `public`; keep that entry when "
        "overriding.",
    )
    # Most of those extension objects are views. The parent copies table_pattern
    # to view_pattern only when a recipe sets it, never for a class default.
    view_pattern: Annotated[AllowDenyPattern, Filters(DatasetSubTypes.VIEW)] = Field(
        default=AllowDenyPattern(deny=ALLOYDB_SYSTEM_PUBLIC_VIEW_DENY),
        description="Regex patterns for views to filter in ingestion, matched "
        "against database.schema.view. Defaults to `table_pattern` when a recipe "
        "sets only that; otherwise denies the views AlloyDB's managed extensions "
        "install in `public`.",
    )


@platform_name("AlloyDB")
@config_class(AlloyDBConfig)
@support_status(SupportStatus.ALPHA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.DOMAINS, "Supported via the `domain` config field")
@capability(SourceCapability.DATA_PROFILING, "Optionally enabled via configuration")
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
class AlloyDBSource(PostgresSource):
    """Google Cloud AlloyDB for PostgreSQL, ingested through the Postgres source
    with AlloyDB's system schemas and extension views filtered out by default.

    Datasets keep the inherited `postgres` platform: BI and transformation tools
    reach AlloyDB as Postgres and emit lineage to `postgres` URNs (see the Hex
    source and the PowerBI platform mapping), so a separate platform would
    split that lineage from the tables it points at."""

    # No create() override: @config_class generates one bound to AlloyDBConfig,
    # where PostgresSource.create would validate against PostgresConfig and drop
    # the AlloyDB defaults.
    config: AlloyDBConfig

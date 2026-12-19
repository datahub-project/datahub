from unittest.mock import MagicMock

import pytest

from datahub.ingestion.agent.sql_gate import _resolve_dialect
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.hex.constants import CONNECTION_TYPE_TO_DATAHUB_PLATFORM
from datahub.ingestion.source.sql.alloydb import (
    PLATFORM,
    AlloyDBConfig,
    AlloyDBSource,
)
from datahub.ingestion.source.sql.postgres import PostgresConfig
from datahub.ingestion.source.sql.sql_types import resolve_sql_type
from datahub.ingestion.source.sqlalchemy_profiler.adapters import get_adapter
from datahub.ingestion.source.sqlalchemy_profiler.adapters.postgres import (
    PostgresAdapter,
)
from datahub.sql_parsing.sql_parsing_common import get_dialect_str


def _config(**kwargs: object) -> AlloyDBConfig:
    return AlloyDBConfig.model_validate(
        {"host_port": "localhost:5432", "username": "u", **kwargs}
    )


def test_create_applies_the_alloydb_defaults() -> None:
    # `datahub ingest` builds the source through create(). PostgresSource.create
    # validates against PostgresConfig, so a create() bound to the wrong config
    # would silently ingest AlloyDB's system schemas and extension views.
    source = AlloyDBSource.create(
        {"host_port": "localhost:5432", "username": "u"},
        PipelineContext(run_id="alloydb-test"),
    )
    assert isinstance(source.config, AlloyDBConfig)
    assert not source.config.schema_pattern.allowed("google_ml")
    assert not source.config.view_pattern.allowed("sales.public.g_columnar_jobs")
    assert source.get_platform() == "alloydb"


def test_alloydb_sql_is_parsed_as_postgres() -> None:
    # sqlglot has no alloydb dialect; without the mapping, view and query
    # lineage would be parsed with no dialect at all.
    assert get_dialect_str("alloydb") == "postgres"


def test_a_recipe_table_pattern_replaces_the_extension_view_defaults() -> None:
    # Inherited Postgres behavior, documented in alloydb_post.md: a recipe's
    # table_pattern replaces the default and is copied to view_pattern.
    config = _config(table_pattern={"allow": ["sales\\..*"]})
    assert config.view_pattern.allowed("sales.public.g_columnar_jobs")


@pytest.mark.parametrize(
    "schema, allowed",
    [
        ("app", True),
        ("public", True),
        ("ai_features", True),
        # ELT tools land user data in google_* schemas; only AlloyDB's own are denied.
        ("google_ads", True),
        ("google_sheets", True),
        ("google_analytics_4", True),
        ("information_schema", False),
        ("google_ml", False),
        ("google_columnar_engine", False),
        ("google_db_advisor", False),
        ("google_hypopg", False),
        ("pgsnap", False),
        ("perfsnap", False),
        ("helpobj", False),
        ("ai", False),
    ],
)
def test_default_schema_pattern_drops_alloydb_schemas(
    schema: str, allowed: bool
) -> None:
    assert _config().schema_pattern.allowed(schema) is allowed


@pytest.mark.parametrize(
    "table, allowed",
    [
        ("sales.public.orders", True),
        ("sales.public.g_orders", True),
        ("sales.app.g_columnar_jobs", True),
        ("sales.public.g_columnar_jobs", False),
        ("sales.public.google_db_advisor_recommended_indexes", False),
        ("sales.public.hypopg_list_indexes", False),
        ("sales.public.g_agg_jobs", False),
        ("sales.public.g_lap_stats", False),
        ("sales.public.google_columnar_engine_recommendations", False),
    ],
)
def test_default_patterns_drop_extension_objects_in_public(
    table: str, allowed: bool
) -> None:
    config = _config()
    assert config.table_pattern.allowed(table) is allowed
    assert config.view_pattern.allowed(table) is allowed


def test_alloydb_system_databases_are_postgres_defaults() -> None:
    # Applies to the plain postgres source too, so `type: postgres` recipes
    # pointed at AlloyDB don't fail connecting to them.
    assert {"alloydbadmin", "alloydbmetadata"} <= PostgresConfig.default_databases()


def test_alloydb_profiles_with_the_postgres_adapter() -> None:
    # The profiler picks its adapter by platform name; alloydb must get the
    # Postgres one, not the generic fallback.
    adapter = get_adapter("alloydb", MagicMock(), MagicMock(), MagicMock())
    assert isinstance(adapter, PostgresAdapter)


def test_alloydb_dialect_ignores_case() -> None:
    assert get_dialect_str("AlloyDB") == "postgres"


def test_alloydb_resolves_postgres_modified_types() -> None:
    # Without the alloydb branch these fall through to None and the column
    # shows up with no type.
    resolved = resolve_sql_type("character varying(255)", "alloydb")
    assert resolved is not None
    assert type(resolved) is type(
        resolve_sql_type("character varying(255)", "postgres")
    )


def test_alloydb_passes_the_sql_gate_dialect_check() -> None:
    # The gate refuses platforms parsed with another engine's grammar unless
    # they are listed as the same language.
    assert _resolve_dialect("alloydb") is not None


def test_hex_alloydb_connections_point_at_alloydb_datasets() -> None:
    # Hex lineage must use the platform the alloydb source emits on, or its
    # upstreams point at postgres URNs that nothing ingests.
    assert CONNECTION_TYPE_TO_DATAHUB_PLATFORM["alloydb"] == PLATFORM

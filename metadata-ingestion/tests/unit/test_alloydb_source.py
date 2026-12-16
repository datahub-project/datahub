import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sql.alloydb import AlloyDBConfig, AlloyDBSource
from datahub.ingestion.source.sql.postgres import PostgresConfig


def _config(**kwargs: object) -> AlloyDBConfig:
    return AlloyDBConfig.model_validate(
        {"host_port": "localhost:5432", "username": "u", **kwargs}
    )


def test_datasets_keep_the_postgres_platform() -> None:
    # Lineage from tools that reach AlloyDB as Postgres points at postgres URNs.
    source = AlloyDBSource(_config(), PipelineContext(run_id="alloydb-test"))
    assert source.get_platform() == "postgres"


@pytest.mark.parametrize(
    "schema, allowed",
    [
        ("app", True),
        ("public", True),
        ("ai_features", True),
        ("information_schema", False),
        ("google_ml", False),
        ("google_columnar_engine", False),
        ("google_db_advisor", False),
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
    ],
)
def test_default_patterns_drop_extension_objects_in_public(
    table: str, allowed: bool
) -> None:
    config = _config()
    assert config.table_pattern.allowed(table) is allowed
    assert config.view_pattern.allowed(table) is allowed


def test_alloydb_system_databases_are_postgres_defaults() -> None:
    # Applies to the plain postgres source too, so AlloyDB recipes that keep
    # postgres URNs don't fail connecting to them.
    assert {"alloydbadmin", "alloydbmetadata"} <= PostgresConfig.default_databases()

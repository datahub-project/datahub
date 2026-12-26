import ast
from pathlib import Path

import datahub.ingestion.source as sources
from datahub.ingestion.connection_registry.config import (
    PlatformInstanceRegistryProducerConfigMixin,
)
from datahub.ingestion.source.source_registry import source_registry
from datahub.ingestion.source.sql.hive.hive_metastore_config import HiveMetastore
from datahub.ingestion.source.sql.postgres.source import PostgresConfig
from datahub.ingestion.source.sql.sql_common import SQLAlchemySource
from datahub.ingestion.source.sql.sql_config import BasicSQLAlchemyConfig

# Sources that claim their connections outside SQLAlchemySource. Add a source here when
# it starts claiming.
_OTHER_CLAIMING_SOURCES = frozenset(
    {"glue", "kafka", "redshift", "snowflake", "unity-catalog"}
)


def test_only_sources_that_claim_offer_the_option() -> None:
    """A config can inherit ``claim_platform_instance_connections`` from a claiming
    source's config without its own source ever claiming, as a usage source does. Such a
    source lists ``NoConnectionClaimsConfigMixin``, so its recipe offers no no-op option."""
    offered_but_not_claimed = []
    for source_type in sorted(source_registry.mapping):
        try:
            source_class = source_registry.get(source_type)
        except Exception:
            # An extra that is not installed: nothing to check.
            continue
        # Added by the @config_class decorator, so not every Source declares it.
        get_config_class = getattr(source_class, "get_config_class", None)
        if get_config_class is None:
            continue
        config_class = get_config_class()
        if not issubclass(config_class, PlatformInstanceRegistryProducerConfigMixin):
            continue
        if not config_class.model_fields["claim_platform_instance_connections"].default:
            continue
        if not (
            issubclass(source_class, SQLAlchemySource)
            or source_type in _OTHER_CLAIMING_SOURCES
        ):
            offered_but_not_claimed.append(source_type)

    assert offered_but_not_claimed == []


def test_each_source_names_the_platform_its_claims_are_keyed_under() -> None:
    """A source with claiming turned off builds no claims, so this argument alone tells GMS
    which claims to release. A display name there matches none, and they stay forever."""
    root = Path(next(iter(sources.__path__)))
    named = {}
    for path in root.rglob("*.py"):
        text = path.read_text()
        if "claim_platform_instance_connections(" not in text:
            continue
        for node in ast.walk(ast.parse(text)):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "claim_platform_instance_connections"
            ):
                named[path.name] = ast.unparse(node.args[3])

    assert named == {
        "athena.py": "'athena'",
        "glue.py": "'glue'",
        "kafka.py": "'kafka'",
        "redshift.py": "'redshift'",
        "snowflake_v2.py": "'snowflake'",
        # Unity Catalog's datasets, and so its keys, are on databricks.
        "source.py": "'databricks'",
        "sql_common.py": "self.platform",
    }


def test_a_sql_source_claims_only_when_its_config_opts_in() -> None:
    # A new SQL source whose host_port is not its platform's own server (a generic
    # SQLAlchemy URI, a metastore's backing database) must not claim by inheriting the
    # option from the shared base.
    assert not issubclass(
        BasicSQLAlchemyConfig, PlatformInstanceRegistryProducerConfigMixin
    )
    assert not issubclass(HiveMetastore, PlatformInstanceRegistryProducerConfigMixin)
    assert issubclass(PostgresConfig, PlatformInstanceRegistryProducerConfigMixin)

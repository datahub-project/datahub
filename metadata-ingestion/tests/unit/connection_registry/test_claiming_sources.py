from datahub.ingestion.connection_registry.config import (
    PlatformInstanceRegistryProducerConfigMixin,
)
from datahub.ingestion.source.source_registry import source_registry
from datahub.ingestion.source.sql.hive.hive_metastore_config import HiveMetastore
from datahub.ingestion.source.sql.sql_common import SQLAlchemySource

# Sources that claim their connections outside SQLAlchemySource. Add a source here when
# it starts claiming.
_OTHER_CLAIMING_SOURCES = frozenset(
    {"glue", "kafka", "redshift", "snowflake", "unity-catalog"}
)


def test_only_sources_that_claim_offer_the_option() -> None:
    """A config can inherit ``claim_platform_instance_connections`` from a shared base
    (``BasicSQLAlchemyConfig``) without its source ever claiming. Such a source lists
    ``NoConnectionClaimsConfigMixin``, so its recipe does not offer a no-op option."""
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


def test_hive_metastore_does_not_claim_its_backing_database() -> None:
    config = HiveMetastore(host_port="metastore-db.internal:3306")

    assert config.claim_platform_instance_connections is False
    assert (
        "claim_platform_instance_connections"
        not in HiveMetastore.model_json_schema()["properties"]
    )

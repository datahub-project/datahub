from pydantic import Field

from datahub.configuration.common import ConfigModel, HiddenFromDocs


class PlatformInstanceRegistryProducerConfigMixin(ConfigModel):
    claim_platform_instance_connections: bool = Field(
        default=True,
        description=(
            "Record in DataHub which platform instance this recipe's connection belongs to "
            "(or that it has none), so BI tools, Spark and Airflow resolve to the same "
            "dataset URNs without their own instance mapping. Needs a DataHub connection "
            "(the datahub-rest sink or datahub_api config); claims never go through a "
            "Kafka or file sink."
        ),
    )


class NoConnectionClaimsConfigMixin(ConfigModel):
    """For a source that inherits ``claim_platform_instance_connections`` from a shared
    base such as ``BasicSQLAlchemyConfig`` but claims no connection: a usage-only source,
    or one whose ``host_port`` is not the platform's own server. List it before the base
    so this declaration wins: the option is off and left out of the source's docs."""

    claim_platform_instance_connections: HiddenFromDocs[bool] = Field(default=False)


class PlatformInstanceRegistryConsumerConfigMixin(ConfigModel):
    resolve_platform_instances_from_registry: bool = Field(
        default=True,
        description=(
            "For upstream connections this recipe maps to no platform instance, look the "
            "instance up in DataHub's platform instance registry: the instance that the "
            "upstream platform's own connector claimed for that connection. Instance "
            "mappings in this recipe always take precedence."
        ),
    )


class PlatformInstanceRegistryOverrideConfigMixin(ConfigModel):
    registry_overrides_config: bool = Field(
        default=False,
        description=(
            "Let a platform instance registry claim replace an instance this recipe "
            "configures for the same connection. Off by default: a disagreement is only "
            "reported as drift in the run report."
        ),
    )

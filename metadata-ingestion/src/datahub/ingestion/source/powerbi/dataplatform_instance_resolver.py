import logging
from abc import ABC

from datahub.configuration.source_common import PlatformDetail
from datahub.ingestion.source.common.m_query.config import PowerBIPlatformDetail
from datahub.ingestion.source.common.m_query.instance_resolver import (
    AbstractDataPlatformInstanceResolver,
    ServerToPlatformInstanceResolver,
)
from datahub.ingestion.source.powerbi.config import PowerBiDashboardSourceConfig

logger = logging.getLogger(__name__)

# Re-exported so existing importers keep working after the resolver moved into
# the shared M-Query engine.
__all__ = [
    "AbstractDataPlatformInstanceResolver",
    "BaseAbstractDataPlatformInstanceResolver",
    "ServerToPlatformInstanceResolver",
    "ResolvePlatformInstanceFromServerToPlatformInstance",
    "ResolvePlatformInstanceFromDatasetTypeMapping",
    "create_dataplatform_instance_resolver",
]


class BaseAbstractDataPlatformInstanceResolver(
    AbstractDataPlatformInstanceResolver, ABC
):
    # Backward-compat shim: the old two-level hierarchy stored the connector
    # config on this intermediate base. The engine collapsed it into
    # ``AbstractDataPlatformInstanceResolver``; kept so external subclasses that
    # relied on the base's ``config`` attribute keep working.
    config: PowerBiDashboardSourceConfig

    def __init__(self, config: PowerBiDashboardSourceConfig) -> None:
        self.config = config


class ResolvePlatformInstanceFromServerToPlatformInstance(
    BaseAbstractDataPlatformInstanceResolver, ServerToPlatformInstanceResolver
):
    # The server-based resolver moved into the shared engine as
    # ServerToPlatformInstanceResolver. This subclass keeps the old name and
    # keeps ``isinstance(..., BaseAbstractDataPlatformInstanceResolver)`` true,
    # as it was before the move, without the engine depending on Power BI types.
    config: PowerBiDashboardSourceConfig


class ResolvePlatformInstanceFromDatasetTypeMapping(
    BaseAbstractDataPlatformInstanceResolver
):
    # Legacy PowerBI resolver backed by the deprecated ``dataset_type_mapping``
    # recipe field. Retained only for backward compatibility; new recipes should
    # use ``server_to_platform_instance``.
    def get_platform_instance(
        self, data_platform_detail: PowerBIPlatformDetail
    ) -> PlatformDetail:
        powerbi_platform_name = (
            data_platform_detail.data_platform_pair.powerbi_data_platform_name
        )

        platform = self.config.get_upstream_from_dataset_type_mapping(
            data_platform_detail.data_platform_pair
        )

        if platform is None:
            logger.debug(
                f"Platform '{powerbi_platform_name}' not found in dataset_type_mapping. "
                "Returning empty PlatformDetail."
            )
            return PlatformDetail.model_validate({})

        if isinstance(platform, PlatformDetail):
            return platform

        return PlatformDetail.model_validate({})


def create_dataplatform_instance_resolver(
    config: PowerBiDashboardSourceConfig,
) -> AbstractDataPlatformInstanceResolver:
    if config.server_to_platform_instance:
        logger.debug(
            "Creating resolver to resolve platform instance from server_to_platform_instance"
        )
        return ResolvePlatformInstanceFromServerToPlatformInstance(config)

    logger.debug(
        "Creating resolver to resolve platform instance from dataset_type_mapping"
    )
    return ResolvePlatformInstanceFromDatasetTypeMapping(config)

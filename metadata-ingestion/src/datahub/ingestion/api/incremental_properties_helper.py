import logging
from typing import Optional

from pydantic.fields import Field
from typing_extensions import deprecated

from datahub.configuration.common import ConfigModel
from datahub.ingestion.api.source_helpers import create_dataset_props_patch_builder
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.metadata.schema_classes import (
    DatasetPropertiesClass,
    MetadataChangeProposalClass,
    SystemMetadataClass,
)

logger = logging.getLogger(__name__)


def convert_dataset_properties_to_patch_mcp(
    urn: str,
    aspect: DatasetPropertiesClass,
    system_metadata: Optional[SystemMetadataClass],
) -> MetadataChangeProposalClass:
    patch_builder = create_dataset_props_patch_builder(urn, aspect, system_metadata)
    return next(iter(patch_builder.build()))


@deprecated(
    "Use convert_dataset_properties_to_patch_mcp instead, and build the "
    "workunit from the original with MetadataWorkUnit.as_workunit so its "
    "flags are preserved."
)
def convert_dataset_properties_to_patch(
    urn: str,
    aspect: DatasetPropertiesClass,
    system_metadata: Optional[SystemMetadataClass],
) -> MetadataWorkUnit:
    mcp = convert_dataset_properties_to_patch_mcp(urn, aspect, system_metadata)
    return MetadataWorkUnit(id=MetadataWorkUnit.generate_workunit_id(mcp), mcp_raw=mcp)


# TODO: Use this in SQLCommonConfig. Currently only used in snowflake
class IncrementalPropertiesConfigMixin(ConfigModel):
    incremental_properties: bool = Field(
        default=False,
        description="When enabled, emits dataset properties as incremental to existing dataset properties "
        "in DataHub. When disabled, re-states dataset properties on each run.",
    )

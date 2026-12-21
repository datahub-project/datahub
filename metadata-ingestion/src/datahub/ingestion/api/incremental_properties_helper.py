import logging
from typing import Optional

from pydantic.fields import Field

from datahub.configuration.common import ConfigModel
from datahub.ingestion.api.source_helpers import create_dataset_props_patch_builder
from datahub.metadata.schema_classes import (
    DatasetPropertiesClass,
    MetadataChangeProposalClass,
    SystemMetadataClass,
)

logger = logging.getLogger(__name__)


def convert_dataset_properties_to_patch(
    urn: str,
    aspect: DatasetPropertiesClass,
    system_metadata: Optional[SystemMetadataClass],
) -> MetadataChangeProposalClass:
    patch_builder = create_dataset_props_patch_builder(urn, aspect, system_metadata)
    return next(iter(patch_builder.build()))


# TODO: Use this in SQLCommonConfig. Currently only used in snowflake
class IncrementalPropertiesConfigMixin(ConfigModel):
    incremental_properties: bool = Field(
        default=False,
        description="When enabled, emits dataset properties as incremental to existing dataset properties "
        "in DataHub. When disabled, re-states dataset properties on each run.",
    )

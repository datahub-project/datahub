"""Shared ownership configuration for Fabric connectors."""

from pydantic import Field, field_validator

from datahub.configuration.common import ConfigModel
from datahub.emitter.mce_builder import validate_ownership_type
from datahub.metadata.schema_classes import OwnershipTypeClass
from datahub.utilities.urns.error import InvalidUrnError


class FabricOwnershipConfig(ConfigModel):
    """Ingest a Fabric item's default identity as a DataHub owner."""

    enabled: bool = Field(
        default=False,
        description=(
            "Ingest each item's default identity as a DataHub owner. The list "
            "APIs do not return it, so each item costs an extra item GET, plus an "
            "admin item API call when the item has no default identity. The "
            "connector writes the whole ownership aspect, which replaces owners "
            "added in the DataHub UI on the same entities."
        ),
    )
    ownership_type: str = Field(
        default="TECHNICAL_OWNER",
        description=(
            "DataHub ownership type applied to the item default identity. "
            "One of TECHNICAL_OWNER, BUSINESS_OWNER, DATA_STEWARD, NONE, "
            "or a custom ownership type URN (`urn:li:ownershipType:<id>`)."
        ),
    )
    cascade_ownership: bool = Field(
        default=True,
        description=(
            "When a lower-level entity has no owner of its own, copy the "
            "parent item's owner onto it. OneLake copies a lakehouse or "
            "warehouse owner onto its schemas, tables, and views. Data "
            "Factory copies a pipeline owner onto its activities."
        ),
    )

    @field_validator("ownership_type")
    @classmethod
    def _validate_ownership_type(cls, value: str) -> str:
        try:
            ownership_type, ownership_type_urn = validate_ownership_type(value)
        except InvalidUrnError as e:
            # Pydantic reports only ValueError as a config error; anything else
            # escapes as a raw traceback.
            raise ValueError(f"Invalid ownership type URN: {e}") from e
        if ownership_type == OwnershipTypeClass.CUSTOM and not ownership_type_urn:
            # A bare CUSTOM owner carries no typeUrn, so DataHub cannot tell
            # which custom ownership type it is.
            raise ValueError(
                "Use a custom ownership type URN (urn:li:ownershipType:<id>) "
                "instead of CUSTOM."
            )
        if ownership_type_urn:
            return ownership_type_urn
        return ownership_type


class FabricOwnershipConfigMixin(ConfigModel):
    extract_owners: FabricOwnershipConfig = Field(
        default_factory=FabricOwnershipConfig,
        description="Ingest each item's default identity as a DataHub owner.",
    )

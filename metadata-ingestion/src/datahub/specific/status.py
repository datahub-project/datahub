from typing import Optional

from datahub.emitter.mcp import MetadataChangeProposalWrapper, removed_set_by_patch
from datahub.emitter.mcp_patch_builder import MetadataPatchProposal
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    KafkaAuditHeaderClass,
    MetadataChangeProposalClass,
    StatusClass,
    SystemMetadataClass,
)


class StatusPatchBuilder(MetadataPatchProposal):
    def __init__(
        self,
        urn: str,
        system_metadata: Optional[SystemMetadataClass] = None,
        audit_header: Optional[KafkaAuditHeaderClass] = None,
    ) -> None:
        super().__init__(
            urn, system_metadata=system_metadata, audit_header=audit_header
        )

    def set_removed(self, removed: bool) -> "StatusPatchBuilder":
        self._add_patch(
            aspect_name=StatusClass.ASPECT_NAME,
            op="add",
            path=("removed",),
            value=removed,
        )
        return self


def is_plain_status(aspect: object) -> bool:
    """Whether the aspect is a status that says only whether the entity is removed."""
    return isinstance(aspect, StatusClass) and aspect == StatusClass(
        removed=aspect.removed
    )


def plain_status_to_patch(
    mcp: MetadataChangeProposalWrapper,
) -> MetadataChangeProposalClass:
    """The same write as a patch of ``/removed`` only, which keeps the entity's
    lifecycle stage."""
    assert mcp.entityUrn and isinstance(mcp.aspect, StatusClass)
    [patch] = (
        StatusPatchBuilder(
            mcp.entityUrn,
            system_metadata=mcp.systemMetadata,
            audit_header=mcp.auditHeader,
        )
        .set_removed(mcp.aspect.removed)
        .build()
    )
    patch.headers = mcp.headers
    return patch


def patch_to_plain_status(
    mcp: MetadataChangeProposalClass,
) -> Optional[MetadataChangeProposalWrapper]:
    """The inverse of plain_status_to_patch, or None for any other proposal.

    A malformed proposal also gives None, so it is left for the sink to reject.
    """
    is_status_patch = (
        mcp.changeType == ChangeTypeClass.PATCH
        and mcp.aspectName == StatusClass.ASPECT_NAME
    )
    has_only_urn = (
        mcp.entityUrn is not None
        and mcp.entityUrn.startswith("urn:li:")
        and mcp.entityKeyAspect is None
    )
    if not is_status_patch or not has_only_urn or mcp.aspect is None:
        return None
    removed = removed_set_by_patch(mcp.aspect)
    if removed is None:
        return None
    return MetadataChangeProposalWrapper(
        entityUrn=mcp.entityUrn,
        aspect=StatusClass(removed=removed),
        systemMetadata=mcp.systemMetadata,
        auditHeader=mcp.auditHeader,
        headers=mcp.headers,
    )

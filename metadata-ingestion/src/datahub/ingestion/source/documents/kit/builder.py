from datetime import datetime
from typing import Dict, Iterable, Optional, Sequence

from datahub.emitter.mce_builder import (
    get_sys_time,
    make_data_platform_urn,
    make_dataplatform_instance_urn,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.documents.document_import_mode import DocumentImportMode
from datahub.metadata.schema_classes import (
    BrowsePathsV2Class,
    DataPlatformInstanceClass,
    DocumentStateClass,
    MetadataAttributionClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    StatusClass,
)
from datahub.sdk.document import Document
from datahub.specific.aspect_helpers.ownership import HasOwnershipPatch

DOCUMENT_ID_SEPARATOR = "."
OWNERSHIP_ATTRIBUTION_ACTOR = "urn:li:corpuser:datahub"


class DocumentOwnershipPatchBuilder(HasOwnershipPatch):
    """Ownership patches for document entities, which have no SDK patch builder."""


def make_source_document_id(
    platform: str, native_id: str, instance: Optional[str] = None
) -> str:
    """`{platform}.{instance}.{native_id}`, the ID rule for new document sources.

    Leave `instance` out when the source's IDs are globally unique. Sources that
    already ship another scheme keep it: a changed ID orphans every document.
    """
    if not native_id:
        # A placeholder ID would make every such document overwrite the last one.
        raise ValueError(f"A {platform} document has no native ID")
    parts = [platform, instance, native_id] if instance else [platform, native_id]
    return DOCUMENT_ID_SEPARATOR.join(parts)


class SourceDocumentBuilder:
    """Builds the Document entities of one source, folders and files alike."""

    def __init__(
        self,
        platform: str,
        platform_instance: Optional[str],
        import_mode: DocumentImportMode,
    ):
        self._platform = platform
        self._import_mode = import_mode
        self._platform_urn = make_data_platform_urn(platform)
        self._instance_urn = (
            make_dataplatform_instance_urn(platform, platform_instance)
            if platform_instance
            else None
        )

    @property
    def owner_attribution_source(self) -> str:
        """Marks owners this connector writes, so later runs can update or remove
        them without touching owners added in DataHub."""
        return self._instance_urn or self._platform_urn

    def build(
        self,
        *,
        document_id: str,
        external_id: str,
        external_url: str,
        title: str,
        text: str,
        custom_properties: Dict[str, str],
        parent_urn: Optional[str] = None,
        browse_path: Optional[BrowsePathsV2Class] = None,
        subtype: Optional[str] = None,
        created_time: Optional[datetime] = None,
        last_modified_time: Optional[datetime] = None,
    ) -> Document:
        if self._import_mode == DocumentImportMode.NATIVE:
            doc = Document.create_document(
                id=document_id,
                title=title,
                text=text,
                status=DocumentStateClass.PUBLISHED,
                subtype=subtype,
                parent_document=parent_urn,
                custom_properties=custom_properties,
                created_time=created_time,
                last_modified_time=last_modified_time,
            )
        else:
            doc = Document.create_external_document(
                id=document_id,
                title=title,
                platform=self._platform,
                external_url=external_url,
                external_id=external_id,
                text=text,
                status=DocumentStateClass.PUBLISHED,
                subtype=subtype,
                parent_document=parent_urn,
                custom_properties=custom_properties,
                created_time=created_time,
                last_modified_time=last_modified_time,
            )
        doc._set_aspect(
            DataPlatformInstanceClass(
                platform=self._platform_urn, instance=self._instance_urn
            )
        )
        if browse_path:
            doc._set_aspect(browse_path)
        # The source system is the source of truth: an item that exists again there
        # must not stay soft-deleted from an earlier run.
        doc._set_aspect(StatusClass(removed=False))
        return doc

    def ownership_workunits(
        self,
        urn: str,
        current: Sequence[str],
        previous: Sequence[str],
        modified_time: Optional[datetime],
    ) -> Iterable[MetadataWorkUnit]:
        """Patch the source's owners in rather than replacing the ownership aspect.

        Owners added in DataHub must survive a re-ingest, so each owner is attributed
        to this connector, and only attributed owners the source no longer lists
        (`previous` minus `current`) are removed.
        """
        removed = [owner for owner in previous if owner not in current]
        if not current and not removed:
            return
        source = self.owner_attribution_source
        patch = DocumentOwnershipPatchBuilder(urn)
        for owner in removed:
            patch.remove_owner(owner, attribution_source=source)
        attributed_at = (
            int(modified_time.timestamp() * 1000) if modified_time else get_sys_time()
        )
        for owner in current:
            patch.add_owner(
                OwnerClass(
                    owner=owner,
                    type=OwnershipTypeClass.TECHNICAL_OWNER,
                    attribution=MetadataAttributionClass(
                        time=attributed_at,
                        actor=OWNERSHIP_ATTRIBUTION_ACTOR,
                        source=source,
                    ),
                )
            )
        for mcp in patch.build():
            yield MetadataWorkUnit(
                id=f"{urn}-{OwnershipClass.ASPECT_NAME}", mcp_raw=mcp
            )

from typing import Iterable, List

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.hubspot.constants import (
    FILTER_TRANSFORM_OPERATION,
    PLATFORM,
    RECORD_ID_PROPERTY,
    SEGMENT_VIEW_LANGUAGE,
    UI_LIST_URL,
    HubSpotFolder,
)
from datahub.ingestion.source.hubspot.context import HubSpotRunContext
from datahub.ingestion.source.hubspot.lineage import collect_filter_references
from datahub.ingestion.source.hubspot.models import (
    HubSpotList,
    SegmentCustomProperties,
)
from datahub.ingestion.source.hubspot.objects import object_schema_fields
from datahub.ingestion.source.hubspot.schema import build_schema_metadata
from datahub.ingestion.source.hubspot.utils import field_lineage, render_json
from datahub.metadata.schema_classes import (
    FineGrainedLineageClass,
    SchemaFieldClass,
    ViewPropertiesClass,
)
from datahub.sdk.dataset import Dataset, UpstreamInputType


class SegmentExtractor:
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from self.ctx.folder_container(HubSpotFolder.SEGMENTS).as_workunits()
        ctx = self.ctx
        selected: List[HubSpotList] = []
        for hubspot_list in ctx.client.get_lists():
            ctx.report.num_lists_scanned += 1
            if hubspot_list.deleted_at is not None:
                ctx.report.num_lists_deleted += 1
                continue
            if not ctx.config.list_pattern.allowed(hubspot_list.name):
                ctx.report.report_list_filtered(hubspot_list.name)
                continue
            selected.append(hubspot_list)
        # Segments can filter on segments listed after them, so every emitted id is
        # known before lineage is built.
        ctx.emitted_list_ids = {hubspot_list.list_id for hubspot_list in selected}
        for hubspot_list in selected:
            yield from self._segment_dataset(hubspot_list).as_workunits()

    def _segment_dataset(self, hubspot_list: HubSpotList) -> Dataset:
        ctx = self.ctx
        name = ctx.urns.segment_name(hubspot_list.list_id)
        segment_urn = ctx.urns.dataset(name)
        member_field = ctx.urns.field(segment_urn, RECORD_ID_PROPERTY)
        refs = collect_filter_references(
            hubspot_list.filter_branch, hubspot_list.object_type_id
        )
        filtered = ctx.resolve_properties(refs.properties)
        # A filter can name the list itself, which is not an upstream of itself.
        upstream_urns = (filtered.dataset_urns | ctx.form_and_list_urns(refs)) - {
            segment_urn
        }

        fine_grained: List[FineGrainedLineageClass] = []
        member_fields: List[SchemaFieldClass] = []
        member_state = ctx.object_state(hubspot_list.object_type_id)
        if member_state is not None:
            member_urn = ctx.object_urn(member_state)
            upstream_urns.add(member_urn)
            fine_grained.append(
                field_lineage(
                    [ctx.urns.field(member_urn, RECORD_ID_PROPERTY)], [member_field]
                )
            )
            member_fields = [
                field
                for field in object_schema_fields(ctx, member_state)
                if field.fieldPath == RECORD_ID_PROPERTY
            ]
        if filtered.field_urns and member_fields:
            # Membership is decided by the filtered properties, so they feed the
            # segment's record id column.
            fine_grained.append(
                field_lineage(
                    filtered.field_urns,
                    [member_field],
                    transform_operation=FILTER_TRANSFORM_OPERATION,
                )
            )

        view_logic = render_json(hubspot_list.filter_branch)
        upstreams: List[UpstreamInputType] = [
            *sorted(upstream_urns),
            *fine_grained,
        ]
        return Dataset(
            parent_container=self.ctx.folder(HubSpotFolder.SEGMENTS),
            platform=PLATFORM,
            name=name,
            platform_instance=ctx.config.platform_instance,
            env=ctx.config.env,
            display_name=hubspot_list.name,
            external_url=ctx.ui_url(UI_LIST_URL, list_id=hubspot_list.list_id),
            custom_properties=SegmentCustomProperties(
                list_id=hubspot_list.list_id,
                object_type_id=hubspot_list.object_type_id,
                processing_type=hubspot_list.processing_type,
                processing_status=hubspot_list.processing_status,
                size=hubspot_list.size,
            ).as_dict(),
            created=hubspot_list.created_at,
            last_modified=hubspot_list.updated_at,
            subtype=DatasetSubTypes.HUBSPOT_SEGMENT,
            owners=ctx.owners([hubspot_list.created_by_id]),
            view_definition=ViewPropertiesClass(
                materialized=False,
                viewLogic=view_logic,
                viewLanguage=SEGMENT_VIEW_LANGUAGE,
            )
            if view_logic
            else None,
            parse_view_lineage=False,
            schema=build_schema_metadata(name, member_fields)
            if member_fields
            else None,
            # Always set, so filters removed since the last run drop their edges.
            upstreams=upstreams,
        )

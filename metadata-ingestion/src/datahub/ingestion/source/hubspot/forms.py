from typing import Dict, Iterable, List, Set

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.hubspot.constants import (
    PLATFORM,
    UI_FORM_URL,
    HubSpotFolder,
)
from datahub.ingestion.source.hubspot.context import HubSpotRunContext
from datahub.ingestion.source.hubspot.models import (
    FormCustomProperties,
    HubSpotForm,
)
from datahub.ingestion.source.hubspot.schema import (
    build_form_field,
    build_schema_metadata,
)
from datahub.ingestion.source.hubspot.utils import field_lineage
from datahub.metadata.schema_classes import (
    DatasetLineageTypeClass,
    FineGrainedLineageClass,
    UpstreamClass,
)
from datahub.sdk.dataset import Dataset


class FormExtractor:
    # Runs before objects are emitted: form lineage lands on the objects the form
    # fills in, as their upstreams.
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx
        self._upstreams: Dict[str, List[UpstreamClass]] = {}
        self._fine_grained: Dict[str, List[FineGrainedLineageClass]] = {}

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from self.ctx.folder_container(HubSpotFolder.FORMS).as_workunits()
        ctx = self.ctx
        for form in ctx.client.get_forms():
            ctx.report.num_forms_scanned += 1
            if not ctx.config.form_pattern.allowed(form.name):
                ctx.report.report_form_filtered(form.name)
                continue
            yield from self._form_dataset(form).as_workunits()
            ctx.emitted_form_ids.add(form.id)
        # Applied only once every form is read: an object's upstream lineage replaces
        # the stored one, so a partial set would drop edges from unread forms.
        for type_id, upstreams in self._upstreams.items():
            state = ctx.objects_by_type_id[type_id]
            state.upstreams.extend(upstreams)
            state.fine_grained.extend(self._fine_grained.get(type_id, []))

    def _form_dataset(self, form: HubSpotForm) -> Dataset:
        ctx = self.ctx
        name = ctx.urns.form_name(form.id)
        form_urn = ctx.urns.dataset(name)
        fields = form.fields()

        filled: Set[str] = set()
        for field in fields:
            state = ctx.object_state(field.object_type_id)
            if state is None or field.name not in state.field_names():
                ctx.report.num_form_fields_unmapped += 1
                continue
            type_id = state.object_type.object_type_id
            filled.add(type_id)
            self._fine_grained.setdefault(type_id, []).append(
                field_lineage(
                    [ctx.urns.field(form_urn, field.name)],
                    [ctx.urns.field(ctx.object_urn(state), field.name)],
                )
            )
        for type_id in sorted(filled):
            self._upstreams.setdefault(type_id, []).append(
                UpstreamClass(
                    dataset=form_urn, type=DatasetLineageTypeClass.TRANSFORMED
                )
            )

        return Dataset(
            parent_container=self.ctx.folder(HubSpotFolder.FORMS),
            platform=PLATFORM,
            name=name,
            platform_instance=ctx.config.platform_instance,
            env=ctx.config.env,
            display_name=form.name,
            external_url=ctx.ui_url(UI_FORM_URL, form_id=form.id),
            custom_properties=FormCustomProperties(
                form_id=form.id, form_type=form.form_type
            ).as_dict(),
            created=form.created_at,
            last_modified=form.updated_at,
            subtype=DatasetSubTypes.HUBSPOT_FORM,
            schema=build_schema_metadata(
                name, [build_form_field(field) for field in form.schema_fields()]
            ),
        )

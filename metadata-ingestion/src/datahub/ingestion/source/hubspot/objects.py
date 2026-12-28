from typing import Dict, Iterable, List, Optional, Set

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.hubspot.client import HubSpotApiError, HubSpotAuthError
from datahub.ingestion.source.hubspot.constants import (
    ASSOCIATION_LABELS_NOT_READ,
    ASSOCIATION_NOT_ALLOWED_STATUS_CODES,
    ASSOCIATION_OBJECT_TYPE_IDS,
    CONTEXT_ASSOCIATION,
    CONTEXT_OBJECT,
    CONTEXT_OBJECT_PROPERTY,
    CONTEXT_OBJECT_SENSITIVITY,
    CUSTOM_OBJECTS_NOT_READ,
    DEFAULT_ASSOCIATION_NAME,
    OBJECT_ACTIVATION_UNKNOWN,
    OBJECT_NOT_ACCESSIBLE,
    OBJECT_NOT_READ,
    PIPELINE_PROPERTIES,
    PIPELINES_NOT_READ,
    PLATFORM,
    RECORD_COUNTS_NOT_READ,
    RECORD_ID_PROPERTY,
    SENSITIVE_PROPERTIES_NOT_READ,
    SENSITIVITY_REJECTED_STATUS_CODES,
    STANDARD_OBJECTS,
    TRANSFORM_CALCULATION,
    UI_OBJECT_URL,
    UNAVAILABLE_STATUS_CODES,
    UNKNOWN_PROPERTY_TYPE,
    DataSensitivity,
    HubSpotFolder,
    ReportSeverity,
)
from datahub.ingestion.source.hubspot.context import FAMILY_ERRORS, HubSpotRunContext
from datahub.ingestion.source.hubspot.models import (
    AssociationLabel,
    AssociationPair,
    HubSpotObjectType,
    HubSpotProperty,
    ObjectCustomProperties,
    ObjectState,
)
from datahub.ingestion.source.hubspot.schema import (
    build_property_field,
    build_schema_metadata,
    map_property_type,
)
from datahub.ingestion.source.hubspot.utils import (
    field_lineage,
    formula_property_names,
    qualified_name,
    record_count_profile,
)
from datahub.metadata.schema_classes import (
    DatasetProfileClass,
    FineGrainedLineageClass,
    ForeignKeyConstraintClass,
    SchemaFieldClass,
)
from datahub.sdk.dataset import Dataset, UpstreamLineageInputType


def object_schema_fields(
    ctx: HubSpotRunContext, state: ObjectState
) -> List[SchemaFieldClass]:
    # Segments reuse an object's fields, so they are built (and reported) once.
    if state.schema_fields is not None:
        return state.schema_fields
    fields: List[SchemaFieldClass] = []
    for prop in state.properties:
        type_class = map_property_type(prop)
        if type_class is None:
            ctx.report.num_unknown_property_types += 1
            ctx.report.info(
                title=UNKNOWN_PROPERTY_TYPE.title,
                message=UNKNOWN_PROPERTY_TYPE.message,
                context=CONTEXT_OBJECT_PROPERTY.format(
                    object=state.object_type.name, property=prop.name, type=prop.type
                ),
                log=False,
            )
        fields.append(
            build_property_field(
                prop=prop,
                type_class=type_class,
                pipelines=state.pipelines,
                ingest_tags=ctx.config.ingest_tags,
            )
        )
    state.schema_fields = fields
    return fields


class ObjectExtractor:
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx
        self._enablement_read = False

    def load(self) -> None:
        ctx = self.ctx
        for object_type in self._discover_object_types():
            state = self._load_object(object_type)
            if state is None:
                continue
            ctx.objects_by_type_id[object_type.object_type_id] = state
            ctx.report.num_objects_scanned += 1
            if object_type.is_custom:
                ctx.report.num_custom_objects_scanned += 1

        if ctx.config.profiling.enabled:
            self._load_record_counts()
        if ctx.config.include_associations:
            self._load_associations()

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from self.ctx.folder_container(HubSpotFolder.CRM_OBJECTS).as_workunits()
        states = sorted(
            self.ctx.objects_by_type_id.values(),
            key=lambda state: state.object_type.name,
        )
        for state in states:
            yield from self._object_dataset(state).as_workunits()

    def _discover_object_types(self) -> List[HubSpotObjectType]:
        ctx = self.ctx
        read = ctx.read_or_report(
            ctx.client.get_object_enablement,
            OBJECT_ACTIVATION_UNKNOWN,
            ReportSeverity.WARNING,
        )
        self._enablement_read = read is not None
        enablement: Dict[str, bool] = read or {}
        object_types: List[HubSpotObjectType] = []
        for standard in STANDARD_OBJECTS:
            enabled = enablement.get(standard.object_type_id)
            if enabled is False:
                ctx.report.report_object_unavailable(standard.name)
                continue
            object_types.append(
                HubSpotObjectType(
                    name=standard.name,
                    object_type_id=standard.object_type_id,
                    enabled=enabled,
                )
            )

        if ctx.config.include_custom_objects:
            schemas = ctx.read_or_report(
                ctx.client.get_custom_object_schemas,
                CUSTOM_OBJECTS_NOT_READ,
                ReportSeverity.FAILURE,
            )
            for schema in schemas or []:
                object_types.append(
                    HubSpotObjectType(
                        name=schema.name,
                        object_type_id=schema.object_type_id,
                        custom_schema=schema,
                    )
                )

        selected: List[HubSpotObjectType] = []
        for object_type in object_types:
            if ctx.config.object_pattern.allowed(object_type.name):
                selected.append(object_type)
            else:
                ctx.report.report_object_filtered(object_type.name)
        return selected

    def _load_object(self, object_type: HubSpotObjectType) -> Optional[ObjectState]:
        ctx = self.ctx
        try:
            properties = self._read_properties(object_type)
        except HubSpotAuthError:
            raise
        except FAMILY_ERRORS as e:
            if self._is_unavailable(object_type, e):
                ctx.report.report_object_unavailable(object_type.name)
                ctx.report.info(
                    title=OBJECT_NOT_ACCESSIBLE.title,
                    message=OBJECT_NOT_ACCESSIBLE.message,
                    context=CONTEXT_OBJECT.format(object=object_type.name),
                    exc=e,
                    log=False,
                )
            else:
                ctx.report.num_objects_failed += 1
                ctx.report_entry(
                    OBJECT_NOT_READ,
                    ReportSeverity.FAILURE,
                    e,
                    CONTEXT_OBJECT.format(object=object_type.name),
                )
            return None

        state = ObjectState(object_type=object_type, properties=properties)
        if ctx.config.include_pipelines and state.field_names().intersection(
            PIPELINE_PROPERTIES
        ):
            pipelines = ctx.read_or_report(
                lambda: ctx.client.get_pipelines(object_type.object_type_id),
                PIPELINES_NOT_READ,
                ReportSeverity.WARNING,
                CONTEXT_OBJECT.format(object=object_type.name),
            )
            state.pipelines = pipelines or []
            ctx.report.num_pipelines_scanned += len(state.pipelines)
        return state

    def _is_unavailable(self, object_type: HubSpotObjectType, error: Exception) -> bool:
        # The object library does not list every HubSpot-defined object, so one it does
        # not report as activated answering 400/404 is not activated in the account.
        # Without the library that cannot be told apart from a failed read.
        return (
            self._enablement_read
            and isinstance(error, HubSpotApiError)
            and error.status_code in UNAVAILABLE_STATUS_CODES
            and not object_type.is_custom
            and object_type.enabled is not True
        )

    def _read_properties(self, object_type: HubSpotObjectType) -> List[HubSpotProperty]:
        ctx = self.ctx
        by_name: Dict[str, HubSpotProperty] = {}
        for prop in ctx.client.get_properties(
            object_type.object_type_id, DataSensitivity.NON_SENSITIVE, False
        ):
            by_name.setdefault(prop.name, prop)
        if ctx.config.include_sensitive_properties:
            for level in (DataSensitivity.SENSITIVE, DataSensitivity.HIGHLY_SENSITIVE):
                for prop in self._read_sensitive_properties(object_type, level):
                    by_name.setdefault(prop.name, prop)
        if ctx.config.include_archived_properties:
            for prop in ctx.client.get_properties(
                object_type.object_type_id, DataSensitivity.NON_SENSITIVE, True
            ):
                by_name.setdefault(prop.name, prop)

        selected: List[HubSpotProperty] = []
        for prop in by_name.values():
            ctx.report.num_properties_scanned += 1
            if (
                prop.name != RECORD_ID_PROPERTY
                and not ctx.config.property_pattern.allowed(
                    qualified_name(object_type.name, prop.name)
                )
            ):
                ctx.report.num_properties_filtered += 1
                continue
            selected.append(prop)
        return selected

    def _read_sensitive_properties(
        self, object_type: HubSpotObjectType, level: DataSensitivity
    ) -> List[HubSpotProperty]:
        ctx = self.ctx
        try:
            return ctx.client.get_properties(object_type.object_type_id, level, False)
        except HubSpotApiError as e:
            if isinstance(e, HubSpotAuthError) or (
                e.status_code not in SENSITIVITY_REJECTED_STATUS_CODES
            ):
                raise
            ctx.report.num_sensitivity_levels_rejected += 1
            ctx.report_entry(
                SENSITIVE_PROPERTIES_NOT_READ,
                ReportSeverity.WARNING,
                e,
                CONTEXT_OBJECT_SENSITIVITY.format(object=object_type.name, level=level),
            )
            return []

    def _load_record_counts(self) -> None:
        ctx = self.ctx
        limits = ctx.read_or_report(
            ctx.client.get_record_limits,
            RECORD_COUNTS_NOT_READ,
            ReportSeverity.WARNING,
        )
        if limits is None:
            return
        usage = limits.usage_by_object_type_id()
        for state in ctx.objects_by_type_id.values():
            count = usage.get(state.object_type.object_type_id)
            if count is not None:
                state.record_count = count
                ctx.report.num_record_counts += 1

    def _association_pairs(self) -> List[AssociationPair]:
        # Foreign keys join on the record id, so objects without it get no labels read.
        candidates = sorted(
            (
                state
                for state in self.ctx.objects_by_type_id.values()
                if (
                    state.object_type.object_type_id in ASSOCIATION_OBJECT_TYPE_IDS
                    or state.object_type.is_custom
                )
                and RECORD_ID_PROPERTY in state.field_names()
            ),
            key=lambda state: state.object_type.object_type_id,
        )
        return [
            AssociationPair(source=source, target=target)
            for index, source in enumerate(candidates)
            for target in candidates[index:]
        ]

    def _load_associations(self) -> None:
        for pair in self._association_pairs():
            labels = self._association_labels(pair)
            if labels is None:
                continue
            source = pair.source.object_type
            target = pair.target.object_type
            seen: Set[str] = set()
            for label in sorted(labels, key=lambda label: label.type_id):
                name = label.label or DEFAULT_ASSOCIATION_NAME.format(
                    source=source.name, target=target.name
                )
                if name in seen:
                    continue
                seen.add(name)
                self._add_foreign_key(pair.source, pair.target, name)
                if source.object_type_id != target.object_type_id:
                    self._add_foreign_key(pair.target, pair.source, name)

    def _association_labels(
        self, pair: AssociationPair
    ) -> Optional[List[AssociationLabel]]:
        ctx = self.ctx
        source = pair.source.object_type
        target = pair.target.object_type
        try:
            return ctx.client.get_association_labels(
                source.object_type_id, target.object_type_id
            )
        except HubSpotAuthError:
            raise
        except FAMILY_ERRORS as e:
            ctx.report.num_association_pairs_skipped += 1
            # Pairs HubSpot does not allow to associate answer this on every run.
            if (
                isinstance(e, HubSpotApiError)
                and e.status_code in ASSOCIATION_NOT_ALLOWED_STATUS_CODES
            ):
                return None
            ctx.report_entry(
                ASSOCIATION_LABELS_NOT_READ,
                ReportSeverity.WARNING,
                e,
                CONTEXT_ASSOCIATION.format(source=source.name, target=target.name),
            )
            return None

    def _add_foreign_key(
        self, source: ObjectState, target: ObjectState, name: str
    ) -> None:
        urns = self.ctx.urns
        source_urn = self.ctx.object_urn(source)
        target_urn = self.ctx.object_urn(target)
        source.foreign_keys.append(
            ForeignKeyConstraintClass(
                name=name,
                foreignDataset=target_urn,
                sourceFields=[urns.field(source_urn, RECORD_ID_PROPERTY)],
                foreignFields=[urns.field(target_urn, RECORD_ID_PROPERTY)],
            )
        )
        self.ctx.report.num_association_foreign_keys += 1

    def _upstreams(self, state: ObjectState) -> Optional[UpstreamLineageInputType]:
        if not self.ctx.object_lineage_complete:
            return None
        # An empty list still clears edges to forms and synced apps that were deleted
        # or filtered.
        return [
            *state.upstreams,
            *state.fine_grained,
            *self._calculation_lineage(state),
        ]

    def _calculation_lineage(self, state: ObjectState) -> List[FineGrainedLineageClass]:
        object_urn = self.ctx.object_urn(state)
        names = state.field_names()
        lineage: List[FineGrainedLineageClass] = []
        for prop in state.properties:
            if not prop.calculation_formula:
                continue
            inputs = sorted(
                formula_property_names(prop.calculation_formula) & names - {prop.name}
            )
            if not inputs:
                continue
            lineage.append(
                field_lineage(
                    [self.ctx.urns.field(object_urn, name) for name in inputs],
                    [self.ctx.urns.field(object_urn, prop.name)],
                    transform_operation=TRANSFORM_CALCULATION,
                )
            )
            self.ctx.report.num_calculated_property_lineage += 1
        return lineage

    def _object_dataset(self, state: ObjectState) -> Dataset:
        ctx = self.ctx
        object_type = state.object_type
        schema = object_type.custom_schema
        extra_aspects: List[DatasetProfileClass] = []
        if state.record_count is not None:
            extra_aspects.append(
                record_count_profile(state.record_count, len(state.properties))
            )
        return Dataset(
            parent_container=self.ctx.folder(HubSpotFolder.CRM_OBJECTS),
            platform=PLATFORM,
            name=object_type.name,
            platform_instance=ctx.config.platform_instance,
            env=ctx.config.env,
            display_name=object_type.display_name,
            description=schema.description if schema else None,
            external_url=ctx.ui_url(
                UI_OBJECT_URL, object_type_id=object_type.object_type_id
            ),
            custom_properties=ObjectCustomProperties.build(
                object_type, state.pipelines
            ).as_dict(),
            created=schema.created_at if schema else None,
            last_modified=schema.updated_at if schema else None,
            subtype=DatasetSubTypes.HUBSPOT_CUSTOM_OBJECT
            if object_type.is_custom
            else DatasetSubTypes.HUBSPOT_OBJECT,
            owners=ctx.owners([schema.created_by_user_id] if schema else []),
            domain=ctx.domain_for(object_type.name),
            schema=build_schema_metadata(
                object_type.name,
                object_schema_fields(ctx, state),
                sorted(state.foreign_keys, key=lambda fk: (fk.name, fk.foreignDataset)),
            ),
            upstreams=self._upstreams(state),
            extra_aspects=extra_aspects,
        )

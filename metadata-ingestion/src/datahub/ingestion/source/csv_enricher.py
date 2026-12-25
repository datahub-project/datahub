import csv
import io
import time
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Set, Tuple, Union

from datahub.configuration.common import ConfigurationError
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import Source, SourceCapability, SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.fs.fs_base import get_path_schema
from datahub.ingestion.fs.fs_registry import fs_registry
from datahub.ingestion.source_config.csv_enricher import CSVEnricherConfig
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DomainsClass,
    EditableChartPropertiesClass,
    EditableContainerPropertiesClass,
    EditableDashboardPropertiesClass,
    EditableDataFlowPropertiesClass,
    EditableDataJobPropertiesClass,
    EditableDatasetPropertiesClass,
    EditableMLFeaturePropertiesClass,
    EditableMLFeatureTablePropertiesClass,
    EditableMLModelGroupPropertiesClass,
    EditableMLModelPropertiesClass,
    EditableMLPrimaryKeyPropertiesClass,
    EditableNotebookPropertiesClass,
    EditableSchemaFieldInfoClass,
    EditableSchemaMetadataClass,
    GlobalTagsClass,
    GlossaryTermAssociationClass,
    GlossaryTermsClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    StructuredPropertiesClass,
    StructuredPropertyValueAssignmentClass,
    TagAssociationClass,
)
from datahub.sql_parsing.schema_resolver import _column_rank
from datahub.utilities.urns.dataset_urn import DatasetUrn
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path
from datahub.utilities.urns.structured_properties_urn import (
    make_structured_property_urn,
)
from datahub.utilities.urns.urn import Urn, guess_entity_type

DATASET_ENTITY_TYPE = DatasetUrn.ENTITY_TYPE
ACTOR = "urn:li:corpuser:ingestion"


def get_audit_stamp() -> AuditStampClass:
    now = int(time.time() * 1000)
    return AuditStampClass(now, ACTOR)


def maybe_remove_prefix(s: str, prefix: str) -> str:
    if not s.startswith(prefix):
        return s
    return s[len(prefix) :]


def maybe_remove_suffix(s: str, suffix: str) -> str:
    if not s.endswith(suffix):
        return s
    return s[: -len(suffix)]


def sanitize_array_string(s: str) -> str:
    return maybe_remove_suffix(maybe_remove_prefix(s, "["), "]")


@dataclass
class SubResourceRow:
    entity_urn: str
    field_path: str
    term_associations: List[GlossaryTermAssociationClass]
    tag_associations: List[TagAssociationClass]
    description: Optional[str]
    domain: Optional[str]


@dataclass
class CSVEnricherReport(SourceReport):
    num_glossary_term_workunits_produced: int = 0
    num_tag_workunits_produced: int = 0
    num_owners_workunits_produced: int = 0
    num_description_workunits_produced: int = 0
    num_editable_schema_metadata_workunits_produced: int = 0
    num_domain_workunits_produced: int = 0
    num_structured_properties_workunits_produced: int = 0
    num_schema_field_structured_properties_workunits_produced: int = 0


@platform_name("CSV Enricher")
@config_class(CSVEnricherConfig)
@support_status(SupportStatus.GA)
@capability(SourceCapability.DOMAINS, "Supported by default")
@capability(SourceCapability.TAGS, "Supported by default")
@capability(SourceCapability.DESCRIPTIONS, "Supported by default")
@capability(SourceCapability.OWNERSHIP, "Supported by default")
class CSVEnricherSource(Source):
    """
    Source that bulk uploads metadata from CSV files to enrich existing DataHub entities.

    Implementation notes:
    - Loads entire CSV into memory (pandas DataFrame)
    - Supports entity-level and column-level metadata
    - Uses MetadataChangeProposalWrapper for PATCH/OVERRIDE write modes
    """

    def __init__(self, config: CSVEnricherConfig, ctx: PipelineContext):
        super().__init__(ctx)
        self.config: CSVEnricherConfig = config
        self.ctx: PipelineContext = ctx
        self.report: CSVEnricherReport = CSVEnricherReport()
        # Map from entity urn to a list of SubResourceRow.
        self.editable_schema_metadata_map: Dict[str, List[SubResourceRow]] = {}
        # Map from schemaField urn to property urn to values, batched like
        # editable_schema_metadata_map so duplicate rows share one read-merge-write.
        self.schema_field_structured_properties_map: Dict[
            str, Dict[str, List[Union[str, float]]]
        ] = {}
        # Map from dataset urn to {CSV field path: schemaMetadata fieldPath}, or
        # None when the schema could not be read.
        self.schema_field_paths_cache: Dict[str, Optional[Dict[str, str]]] = {}
        self.should_overwrite: bool = self.config.write_semantics == "OVERRIDE"

        if not self.should_overwrite:
            self.ctx.require_graph(operation="The csv-enricher's PATCH semantics flag")

    def get_resource_glossary_terms_work_unit(
        self,
        entity_urn: str,
        term_associations: List[GlossaryTermAssociationClass],
    ) -> Optional[MetadataWorkUnit]:
        # Check if there are glossary terms to add. If not, return None.
        if len(term_associations) <= 0:
            return None

        current_terms: Optional[GlossaryTermsClass] = None
        if self.ctx.graph and not self.should_overwrite:
            # Get the existing terms for the entity from the DataHub graph
            current_terms = self.ctx.graph.get_glossary_terms(entity_urn=entity_urn)

        if not current_terms:
            # If we want to overwrite or there are no existing terms, create a new GlossaryTerms object
            current_terms = GlossaryTermsClass(term_associations, get_audit_stamp())
        else:
            current_term_urns: Set[str] = {term.urn for term in current_terms.terms}
            term_associations_filtered: List[GlossaryTermAssociationClass] = [
                association
                for association in term_associations
                if association.urn not in current_term_urns
            ]
            # If there are no new glossary terms to add, we don't need to emit a work unit.
            if len(term_associations_filtered) <= 0:
                return None

            # Add any terms that don't already exist in the existing GlossaryTerms object to the object
            current_terms.terms.extend(term_associations_filtered)

        return MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=current_terms,
        ).as_workunit()

    def get_resource_tags_work_unit(
        self,
        entity_urn: str,
        tag_associations: List[TagAssociationClass],
    ) -> Optional[MetadataWorkUnit]:
        # Check if there are tags to add. If not, return None.
        if len(tag_associations) <= 0:
            return None

        current_tags: Optional[GlobalTagsClass] = None
        if self.ctx.graph and not self.should_overwrite:
            # Get the existing tags for the entity from the DataHub graph
            current_tags = self.ctx.graph.get_tags(entity_urn=entity_urn)

        if not current_tags:
            # If we want to overwrite or there are no existing tags, create a new GlobalTags object
            current_tags = GlobalTagsClass(tag_associations)
        else:
            current_tag_urns: Set[str] = {tag.tag for tag in current_tags.tags}
            tag_associations_filtered: List[TagAssociationClass] = [
                association
                for association in tag_associations
                if association.tag not in current_tag_urns
            ]
            # If there are no new tags to add, we don't need to emit a work unit.
            if len(tag_associations_filtered) <= 0:
                return None

            # Add any terms that don't already exist in the existing GlobalTags object to the object
            current_tags.tags.extend(tag_associations_filtered)

        return MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=current_tags,
        ).as_workunit()

    def get_resource_owners_work_unit(
        self,
        entity_urn: str,
        owners: List[OwnerClass],
    ) -> Optional[MetadataWorkUnit]:
        # Check if there are owners to add. If not, return None.
        if len(owners) <= 0:
            return None

        current_ownership: Optional[OwnershipClass] = None
        if self.ctx.graph and not self.should_overwrite:
            # Get the existing owner for the entity from the DataHub graph
            current_ownership = self.ctx.graph.get_ownership(entity_urn=entity_urn)

        if not current_ownership:
            # If we want to overwrite or there are no existing tags, create a new GlobalTags object
            current_ownership = OwnershipClass(owners, lastModified=get_audit_stamp())
        else:
            owners_filtered: List[OwnerClass] = []
            for owner in owners:
                owner_exists = False
                for current_owner in current_ownership.owners:
                    if (
                        owner.owner == current_owner.owner
                        and owner.type == current_owner.type
                        and owner.typeUrn == current_owner.typeUrn
                    ):
                        owner_exists = True
                        break
                if not owner_exists:
                    owners_filtered.append(owner)

            # If there are no new owners to add, we don't need to emit a work unit.
            if len(owners_filtered) <= 0:
                return None

            # Add any terms that don't already exist in the existing GlobalTags object to the object
            current_ownership.owners.extend(owners_filtered)

        return MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=current_ownership,
        ).as_workunit()

    def get_resource_domain_work_unit(
        self,
        entity_urn: str,
        domain: Optional[str],
    ) -> Optional[MetadataWorkUnit]:
        # Check if there is a domain to add. If not, return None.
        if not domain:
            return None

        current_domain: Optional[DomainsClass] = None
        if self.ctx.graph and not self.should_overwrite:
            # Get the existing domain for the entity from the DataHub graph
            current_domain = self.ctx.graph.get_domain(entity_urn=entity_urn)

        if not current_domain:
            # If we want to overwrite or there is no existing domain, create a new object
            current_domain = DomainsClass([domain])

        return MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=current_domain,
        ).as_workunit()

    def get_resource_description_work_unit(
        self,
        entity_urn: str,
        description: Optional[str],
    ) -> Optional[MetadataWorkUnit]:
        # Check if there is a description to add. If not, return None.
        if not description:
            return None
        # If the description is empty, return None.
        if len(description) <= 0:
            return None
        entityType = guess_entity_type(entity_urn)

        entityClass = {
            "chart": EditableChartPropertiesClass,
            "dataset": EditableDatasetPropertiesClass,
            "container": EditableContainerPropertiesClass,
            "mlPrimaryKey": EditableMLPrimaryKeyPropertiesClass,
            "mlModel": EditableMLModelPropertiesClass,
            "mlModelGroup": EditableMLModelGroupPropertiesClass,
            "mlFeatureTable": EditableMLFeatureTablePropertiesClass,
            "mlFeature": EditableMLFeaturePropertiesClass,
            "dashboard": EditableDashboardPropertiesClass,
            "datajob": EditableDataJobPropertiesClass,
            "dataflow": EditableDataFlowPropertiesClass,
            "notebook": EditableNotebookPropertiesClass,
        }.get(entityType)

        if not entityClass:
            raise ValueError(
                f"Entity Type {entityType} cannot be operated on using csv-enricher"
            )
        current_editable_properties: Optional[
            Union[
                EditableDatasetPropertiesClass,
                EditableContainerPropertiesClass,
                EditableChartPropertiesClass,
                EditableMLPrimaryKeyPropertiesClass,
                EditableMLModelPropertiesClass,
                EditableMLModelGroupPropertiesClass,
                EditableMLFeatureTablePropertiesClass,
                EditableMLFeaturePropertiesClass,
                EditableDashboardPropertiesClass,
                EditableDataJobPropertiesClass,
                EditableDataFlowPropertiesClass,
                EditableNotebookPropertiesClass,
            ]
        ] = None
        if self.ctx.graph and not self.should_overwrite:
            # Get the existing editable properties for the entity from the DataHub graph
            current_editable_properties = self.ctx.graph.get_aspect(
                entity_urn=entity_urn,
                aspect_type=entityClass,
            )

        if not current_editable_properties:
            # If we want to overwrite or there are no existing editable dataset properties, create a new object
            current_editable_properties = entityClass(
                description=description,
            )
        else:
            current_editable_properties.description = description

        if current_editable_properties:  # to satisfy mypy, else this line is redundant
            if hasattr(current_editable_properties, "created"):
                current_editable_properties.created = get_audit_stamp()
            if hasattr(current_editable_properties, "lastModified"):
                current_editable_properties.lastModified = get_audit_stamp()

        return MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=current_editable_properties,
        ).as_workunit()

    def maybe_extract_structured_properties(
        self,
        row: Dict[str, str],
    ) -> List[StructuredPropertyValueAssignmentClass]:
        configured_mappings = self.config.structured_properties or {}
        if len(configured_mappings) <= 0:
            return []

        structured_property_columns = {
            column: value
            for column, value in row.items()
            if column in configured_mappings
        }
        if len(structured_property_columns) <= 0:
            return []

        property_values_by_urn: Dict[str, List[str | float]] = {}
        for column, raw_value in structured_property_columns.items():
            value = raw_value.strip()
            if len(value) <= 0:
                continue

            mapped_property_name = configured_mappings.get(column)
            if not mapped_property_name:
                continue
            raw_property_name = mapped_property_name.strip()
            if len(raw_property_name) <= 0:
                resource_urn = row.get("resource", "unknown")
                self.report.warning(
                    title="Invalid Structured Property Column",
                    message="Ignoring column because the property name is empty.",
                    context=f"resource={resource_urn}, column={column}",
                )
                continue

            property_urn = make_structured_property_urn(raw_property_name)

            property_values_by_urn.setdefault(property_urn, [])
            if value not in property_values_by_urn[property_urn]:
                property_values_by_urn[property_urn].append(value)

        return [
            StructuredPropertyValueAssignmentClass(
                propertyUrn=property_urn,
                values=property_values,
            )
            for property_urn, property_values in property_values_by_urn.items()
        ]

    def get_resource_structured_properties_work_unit(
        self,
        entity_urn: str,
        structured_properties: List[StructuredPropertyValueAssignmentClass],
    ) -> Optional[MetadataWorkUnit]:
        if len(structured_properties) <= 0:
            return None

        current_structured_properties: Optional[StructuredPropertiesClass] = None
        if self.ctx.graph and not self.should_overwrite:
            current_structured_properties = self.ctx.graph.get_aspect(
                entity_urn=entity_urn,
                aspect_type=StructuredPropertiesClass,
            )

        if not current_structured_properties:
            current_structured_properties = StructuredPropertiesClass(
                properties=structured_properties,
            )
        else:
            needs_write = False
            assignments_by_urn = {
                assignment.propertyUrn: assignment
                for assignment in current_structured_properties.properties
            }

            for new_assignment in structured_properties:
                existing_assignment = assignments_by_urn.get(new_assignment.propertyUrn)
                if existing_assignment:
                    existing_values = set(existing_assignment.values)
                    for value in new_assignment.values:
                        if value not in existing_values:
                            existing_assignment.values.append(value)
                            existing_values.add(value)
                            # Names who set the other values; sent back, it would credit the new one to them.
                            existing_assignment.attribution = None
                            needs_write = True
                else:
                    current_structured_properties.properties.append(new_assignment)
                    assignments_by_urn[new_assignment.propertyUrn] = new_assignment
                    needs_write = True

            if not needs_write:
                return None

        return MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=current_structured_properties,
        ).as_workunit()

    def get_schema_field_paths(self, dataset_urn: str) -> Optional[Dict[str, str]]:
        if dataset_urn in self.schema_field_paths_cache:
            return self.schema_field_paths_cache[dataset_urn]

        assert self.ctx.graph
        field_paths: Optional[Dict[str, str]] = None
        try:
            schema_metadata = self.ctx.graph.get_schema_metadata(dataset_urn)
        except Exception as e:
            self.report.warning(
                title="Failed To Read Dataset Schema",
                message="Column structured properties were written using the field paths from the CSV as-is, because the dataset's schema could not be read.",
                context=dataset_urn,
                exc=e,
            )
        else:
            if schema_metadata is None:
                self.report.warning(
                    title="Dataset Schema Not Found",
                    message="Column structured properties were written using the field paths from the CSV as-is, because the dataset has no schema in DataHub.",
                    context=dataset_urn,
                )
            else:
                field_paths = {}
                for field in schema_metadata.fields:
                    simple_path = get_simple_field_path_from_v2_field_path(
                        field.fieldPath
                    )
                    current = field_paths.get(simple_path)
                    if current is None or _column_rank(field.fieldPath) < _column_rank(
                        current
                    ):
                        field_paths[simple_path] = field.fieldPath
                # A CSV path that exactly matches a fieldPath is used as-is.
                field_paths.update(
                    {
                        field.fieldPath: field.fieldPath
                        for field in schema_metadata.fields
                    }
                )

        self.schema_field_paths_cache[dataset_urn] = field_paths
        return field_paths

    def resolve_schema_field_path(
        self, dataset_urn: str, field_path: str
    ) -> Optional[str]:
        # The CSV holds simple paths, but schemaField urns must use the exact
        # schemaMetadata fieldPath (possibly v2) to match what the UI reads.
        if not self.ctx.graph:
            return field_path

        field_paths = self.get_schema_field_paths(dataset_urn)
        if field_paths is None:
            return field_path

        resolved_path = field_paths.get(field_path)
        if resolved_path is None:
            self.report.warning(
                title="Column Not Found In Schema",
                message="Column structured properties were skipped, because no matching field was found in the dataset's schema.",
                context=f"resource={dataset_urn}, subresource={field_path}",
            )
        return resolved_path

    def add_schema_field_structured_properties(
        self,
        dataset_urn: str,
        field_path: str,
        structured_properties: List[StructuredPropertyValueAssignmentClass],
    ) -> None:
        resolved_path = self.resolve_schema_field_path(dataset_urn, field_path)
        if resolved_path is None:
            return

        values_by_property = self.schema_field_structured_properties_map.setdefault(
            make_schema_field_urn(dataset_urn, resolved_path), {}
        )
        for assignment in structured_properties:
            values = values_by_property.setdefault(assignment.propertyUrn, [])
            for value in assignment.values:
                if value not in values:
                    values.append(value)

    def get_schema_field_structured_properties_work_units(
        self,
    ) -> Iterable[MetadataWorkUnit]:
        for (
            schema_field_urn,
            values_by_property,
        ) in self.schema_field_structured_properties_map.items():
            maybe_structured_properties_wu = (
                self.get_resource_structured_properties_work_unit(
                    entity_urn=schema_field_urn,
                    structured_properties=[
                        StructuredPropertyValueAssignmentClass(
                            propertyUrn=property_urn, values=values
                        )
                        for property_urn, values in values_by_property.items()
                    ],
                )
            )
            if maybe_structured_properties_wu:
                self.report.num_schema_field_structured_properties_workunits_produced += 1
                yield maybe_structured_properties_wu

    def get_resource_workunits(
        self,
        entity_urn: str,
        term_associations: List[GlossaryTermAssociationClass],
        tag_associations: List[TagAssociationClass],
        owners: List[OwnerClass],
        domain: Optional[str],
        description: Optional[str],
        structured_properties: List[StructuredPropertyValueAssignmentClass],
    ) -> Iterable[MetadataWorkUnit]:
        maybe_terms_wu: Optional[MetadataWorkUnit] = (
            self.get_resource_glossary_terms_work_unit(
                entity_urn=entity_urn,
                term_associations=term_associations,
            )
        )
        if maybe_terms_wu:
            self.report.num_glossary_term_workunits_produced += 1
            yield maybe_terms_wu

        maybe_tags_wu: Optional[MetadataWorkUnit] = self.get_resource_tags_work_unit(
            entity_urn=entity_urn,
            tag_associations=tag_associations,
        )
        if maybe_tags_wu:
            self.report.num_tag_workunits_produced += 1
            yield maybe_tags_wu

        maybe_owners_wu: Optional[MetadataWorkUnit] = (
            self.get_resource_owners_work_unit(
                entity_urn=entity_urn,
                owners=owners,
            )
        )
        if maybe_owners_wu:
            self.report.num_owners_workunits_produced += 1
            yield maybe_owners_wu

        maybe_domain_wu: Optional[MetadataWorkUnit] = (
            self.get_resource_domain_work_unit(
                entity_urn=entity_urn,
                domain=domain,
            )
        )
        if maybe_domain_wu:
            self.report.num_domain_workunits_produced += 1
            yield maybe_domain_wu

        maybe_description_wu: Optional[MetadataWorkUnit] = (
            self.get_resource_description_work_unit(
                entity_urn=entity_urn,
                description=description,
            )
        )
        if maybe_description_wu:
            self.report.num_description_workunits_produced += 1
            yield maybe_description_wu

        maybe_structured_properties_wu: Optional[MetadataWorkUnit] = (
            self.get_resource_structured_properties_work_unit(
                entity_urn=entity_urn,
                structured_properties=structured_properties,
            )
        )
        if maybe_structured_properties_wu:
            self.report.num_structured_properties_workunits_produced += 1
            yield maybe_structured_properties_wu

    def process_sub_resource_row(
        self,
        sub_resource_row: SubResourceRow,
        current_editable_schema_metadata: EditableSchemaMetadataClass,
        needs_write: bool,
    ) -> Tuple[EditableSchemaMetadataClass, bool]:
        field_path: str = sub_resource_row.field_path
        term_associations: List[GlossaryTermAssociationClass] = (
            sub_resource_row.term_associations
        )
        tag_associations: List[TagAssociationClass] = sub_resource_row.tag_associations
        description: Optional[str] = sub_resource_row.description
        has_terms: bool = len(term_associations) > 0
        has_tags: bool = len(tag_associations) > 0
        has_description: bool = description is not None and len(description) > 0

        # We can skip this row if there are no tags, terms or description to edit.
        if not has_tags and not has_terms and not has_description:
            return current_editable_schema_metadata, needs_write

        # Objects that may or not be written depending on which conditions get triggered.
        field_info_to_set = EditableSchemaFieldInfoClass(fieldPath=field_path)
        terms_aspect = (
            GlossaryTermsClass(term_associations, get_audit_stamp())
            if has_terms
            else None
        )
        if terms_aspect:
            field_info_to_set.glossaryTerms = terms_aspect
        tags_aspect = GlobalTagsClass(tag_associations) if has_tags else None
        if tags_aspect:
            field_info_to_set.globalTags = tags_aspect
        if has_description:
            field_info_to_set.description = description

        # Boolean field to tell whether we have found a field match.
        field_match = False
        for field_info in current_editable_schema_metadata.editableSchemaFieldInfo:
            if (
                get_simple_field_path_from_v2_field_path(field_info.fieldPath)
                == field_path
            ):
                # we have some editable schema metadata for this field
                field_match = True
                if has_terms:
                    if field_info.glossaryTerms and not self.should_overwrite:
                        current_term_urns = {
                            term.urn for term in field_info.glossaryTerms.terms
                        }
                        term_associations_filtered = [
                            association
                            for association in term_associations
                            if association.urn not in current_term_urns
                        ]
                        if len(term_associations_filtered) > 0:
                            field_info.glossaryTerms.terms.extend(
                                term_associations_filtered
                            )
                            needs_write = True
                    else:
                        field_info.glossaryTerms = terms_aspect
                        needs_write = True

                if has_tags:
                    if field_info.globalTags and not self.should_overwrite:
                        current_tag_urns = {
                            tag.tag for tag in field_info.globalTags.tags
                        }
                        tag_associations_filtered = [
                            association
                            for association in tag_associations
                            if association.tag not in current_tag_urns
                        ]
                        if len(tag_associations_filtered) > 0:
                            field_info.globalTags.tags.extend(tag_associations_filtered)
                            needs_write = True
                    else:
                        field_info.globalTags = tags_aspect
                        needs_write = True

                if has_description:
                    field_info.description = description
                    needs_write = True

        if not field_match:
            # this field isn't present in the editable schema metadata aspect, add it
            current_editable_schema_metadata.editableSchemaFieldInfo.append(
                field_info_to_set
            )
            needs_write = True
        return current_editable_schema_metadata, needs_write

    def get_sub_resource_work_units(self) -> Iterable[MetadataWorkUnit]:
        # Iterate over the map
        for entity_urn in self.editable_schema_metadata_map:
            # Boolean field to tell whether we need to write an MCPW.
            needs_write = False

            current_editable_schema_metadata: Optional[EditableSchemaMetadataClass] = (
                None
            )
            if self.ctx.graph and not self.should_overwrite:
                # Fetch the current editable schema metadata
                current_editable_schema_metadata = self.ctx.graph.get_aspect(
                    entity_urn=entity_urn,
                    aspect_type=EditableSchemaMetadataClass,
                )

            # Create a new editable schema metadata for the dataset if it doesn't exist
            if not current_editable_schema_metadata:
                current_editable_schema_metadata = EditableSchemaMetadataClass(
                    editableSchemaFieldInfo=[],
                    created=get_audit_stamp(),
                )
                needs_write = True

            # Iterate over each sub resource row
            for sub_resource_row in self.editable_schema_metadata_map[entity_urn]:
                (
                    current_editable_schema_metadata,
                    needs_write,
                ) = self.process_sub_resource_row(
                    sub_resource_row, current_editable_schema_metadata, needs_write
                )

            # Write an MCPW if needed.
            if needs_write:
                self.report.num_editable_schema_metadata_workunits_produced += 1
                yield MetadataChangeProposalWrapper(
                    entityUrn=entity_urn,
                    aspect=current_editable_schema_metadata,
                ).as_workunit()

    def maybe_extract_glossary_terms(
        self, row: Dict[str, str]
    ) -> List[GlossaryTermAssociationClass]:
        if not row["glossary_terms"]:
            return []

        # Sanitizing the terms string to just get the list of term urns
        terms_array_string = sanitize_array_string(row["glossary_terms"])
        term_urns: List[str] = terms_array_string.split(self.config.array_delimiter)

        term_associations: List[GlossaryTermAssociationClass] = [
            GlossaryTermAssociationClass(term)
            for term in term_urns
            if term.startswith("urn:li:")
        ]
        return term_associations

    def maybe_extract_tags(self, row: Dict[str, str]) -> List[TagAssociationClass]:
        if not row["tags"]:
            return []

        # Sanitizing the tags string to just get the list of tag urns
        tags_array_string = sanitize_array_string(row["tags"])
        tag_urns: List[str] = tags_array_string.split(self.config.array_delimiter)

        tag_associations: List[TagAssociationClass] = [
            TagAssociationClass(tag) for tag in tag_urns if tag.startswith("urn:li:")
        ]
        return tag_associations

    def maybe_extract_owners(
        self, row: Dict[str, str], is_resource_row: bool
    ) -> List[OwnerClass]:
        if not is_resource_row:
            return []

        if not row["owners"]:
            return []

        # Getting the ownership type
        ownership_type: Union[str, OwnershipTypeClass] = (
            row["ownership_type"] if row["ownership_type"] else OwnershipTypeClass.NONE
        )
        ownership_type_urn: Optional[str] = None
        if "ownership_type_urn" in row:
            ownership_type_urn = (
                row["ownership_type_urn"] if row["ownership_type_urn"] else None
            )
        if (
            ownership_type_urn is not None
            and ownership_type != OwnershipTypeClass.CUSTOM
        ):
            resource_urn = row["resource"]
            self.report.warning(
                message="Ownership type URN is set but ownership type is not CUSTOM. Setting ownership_type to CUSTOM.",
                context=resource_urn,
                log=False,
            )
            ownership_type = OwnershipTypeClass.CUSTOM

        # Sanitizing the owners string to just get the list of owner urns
        owners_array_string: str = sanitize_array_string(row["owners"])
        owner_urns: List[str] = owners_array_string.split(self.config.array_delimiter)

        owners: List[OwnerClass] = [
            OwnerClass(owner_urn, type=ownership_type, typeUrn=ownership_type_urn)
            for owner_urn in owner_urns
            if owner_urn.startswith("urn:li:")
        ]
        return owners

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        # As per https://stackoverflow.com/a/49150749/5004662, we want to use
        # the 'utf-8-sig' encoding to handle any BOM character that may be
        # present in the file. Excel is known to add a BOM to CSV files.
        # As per https://stackoverflow.com/a/63508823/5004662,
        # this is also safe with normal files that don't have a BOM.
        schema = get_path_schema(self.config.filename)
        try:
            fs_class = fs_registry.get(schema)
        except ConfigurationError as e:
            # The registry's own hint names a non-existent extra (e.g. [https]).
            raise ConfigurationError(
                f"Reading {schema} paths needs extra dependencies: "
                f"pip install 'acryl-datahub[csv-enricher]'"
            ) from e
        try:
            stream = fs_class.create().open(self.config.filename)
        except Exception as e:
            if schema == "file":
                raise
            raise ConfigurationError(
                f"Cannot read remote file {self.config.filename}: {e}"
            ) from e
        with io.TextIOWrapper(stream, encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f, delimiter=self.config.delimiter, restval=""))

        for row in rows:
            # We need the resource to move forward
            if not row["resource"]:
                continue

            is_resource_row: bool = not row["subresource"]
            entity_urn = row["resource"]
            entity_type = Urn.from_string(row["resource"]).get_type()

            term_associations: List[GlossaryTermAssociationClass] = (
                self.maybe_extract_glossary_terms(row)
            )
            tag_associations: List[TagAssociationClass] = self.maybe_extract_tags(row)
            owners: List[OwnerClass] = self.maybe_extract_owners(row, is_resource_row)
            structured_properties: List[StructuredPropertyValueAssignmentClass] = (
                self.maybe_extract_structured_properties(row)
            )

            domain: Optional[str] = (
                row["domain"]
                if row["domain"] and entity_type == DATASET_ENTITY_TYPE
                else None
            )
            description: Optional[str] = (
                row["description"]
                if row["description"] and entity_type == DATASET_ENTITY_TYPE
                else None
            )

            if is_resource_row:
                yield from self.get_resource_workunits(
                    entity_urn=entity_urn,
                    term_associations=term_associations,
                    tag_associations=tag_associations,
                    owners=owners,
                    domain=domain,
                    description=description,
                    structured_properties=structured_properties,
                )
            elif entity_type == DATASET_ENTITY_TYPE:
                # Only dataset sub-resources are currently supported.
                # Add the row to the map from entity (dataset) to SubResource rows. We cannot emit work units for
                # EditableSchemaMetadata until we parse the whole CSV due to read-modify-write issues.
                # A row with nothing for editableSchemaMetadata is not added, so a
                # structured-property-only row does not trigger an OVERRIDE of it.
                if term_associations or tag_associations or description:
                    self.editable_schema_metadata_map.setdefault(entity_urn, [])
                    self.editable_schema_metadata_map[entity_urn].append(
                        SubResourceRow(
                            entity_urn=entity_urn,
                            field_path=row["subresource"],
                            term_associations=term_associations,
                            tag_associations=tag_associations,
                            description=description,
                            domain=domain,
                        )
                    )

                if structured_properties:
                    self.add_schema_field_structured_properties(
                        dataset_urn=entity_urn,
                        field_path=row["subresource"],
                        structured_properties=structured_properties,
                    )
            else:
                self.report.warning(
                    title="Unsupported Subresource",
                    message="Ignoring row, because column-level metadata is supported for datasets only.",
                    context=f"resource={entity_urn}, subresource={row['subresource']}",
                )

        yield from self.get_sub_resource_work_units()
        yield from self.get_schema_field_structured_properties_work_units()

    def get_report(self):
        return self.report

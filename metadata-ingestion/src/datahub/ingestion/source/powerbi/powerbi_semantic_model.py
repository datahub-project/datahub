import logging
from dataclasses import dataclass
from typing import Dict, Hashable, List, Optional, Protocol, Set, Tuple

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.semantic_model_urns import escape_percent
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper import data_classes
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    DialectClass,
    OwnerClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelPropertiesClass,
    StatusClass,
    TagAssociationClass,
)
from datahub.metadata.urns import DatasetUrn
from datahub.sdk.entity import Entity
from datahub.sdk.metric import DialectExpressionInput, Metric
from datahub.sdk.semantic_model import (
    SemanticFieldInput,
    SemanticModel,
    SemanticModelDataset,
    SemanticModelRelationshipInput,
)

logger = logging.getLogger(__name__)

# Power BI measures and calculated columns are authored in DAX. DAX is not one
# of the Dialect enum values, so the expression is carried under OTHER rather
# than mislabeled as SQL/MDX.
_DAX_DIALECT = DialectClass.OTHER


def _relationship_key(
    dataset: data_classes.PowerBIDataset, relationship: data_classes.Relationship
) -> Tuple[str, ...]:
    return (
        "relationship",
        dataset.id,
        relationship.name,
        relationship.from_table.casefold(),
        relationship.from_column.casefold(),
        relationship.to_table.casefold(),
        relationship.to_column.casefold(),
    )


# Column dataType values (case-insensitive) that make a dimension a time
# dimension. Power BI reports the TOM data type name here.
_TIME_DIMENSION_TYPES = frozenset({"datetime", "date", "time"})

# The classic table aspects carry what the SDK's cannot (Power BI types,
# foreign keys, M expressions), so only these are taken from the SDK, as dbt does.
_SEMANTIC_ASPECTS = frozenset(
    {
        SemanticModelPropertiesClass.ASPECT_NAME,
        SemanticFieldAnnotationClass.ASPECT_NAME,
    }
)

_TABLE_CLAIMED_TITLE = "Semantic Model Table URN Shared"
_TABLE_CLAIMED_MESSAGE = (
    "Tables of two semantic models map to one dataset URN, for example two "
    "same-named datasets in one workspace. The table stays with the model mapped "
    "first; the other model's metrics still point at it."
)


@dataclass(frozen=True)
class MeasureUpstreams:
    datasets: List[str]
    fields: List[str]


@dataclass(frozen=True)
class ModelRelationship:
    """A relationship whose tables and columns resolved against the model;
    the columns are spelled as the model spells them."""

    relationship: data_classes.Relationship
    from_table: data_classes.Table
    from_column: str
    to_table: data_classes.Table
    to_column: str

    @property
    def name(self) -> str:
        rel = self.relationship
        name = f"{rel.from_table}.{rel.from_column} -> {rel.to_table}.{rel.to_column}"
        return name if rel.is_active else f"{name} (inactive)"


class _TableMapper(Protocol):
    """The parts of the classic Mapper the semantic shape reuses, so both
    shapes build a table and its lineage the same way."""

    def make_dataset_urn_for_table(self, table: data_classes.Table) -> str: ...

    def table_mcps(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        workspace: data_classes.Workspace,
        *,
        subtype: str,
        browse_path: List[BrowsePathEntryClass],
        container_key: Optional[ContainerKey],
    ) -> List[MetadataChangeProposalWrapper]: ...

    def measure_upstreams(
        self,
        table: data_classes.Table,
        ds_urn: str,
        measure: data_classes.Measure,
    ) -> MeasureUpstreams: ...

    def model_relationships(
        self, table: data_classes.Table
    ) -> List[ModelRelationship]: ...

    def dataset_owners(
        self, dataset: data_classes.PowerBIDataset
    ) -> List[OwnerClass]: ...

    def endorsement_tags(
        self, tags: Optional[List[str]]
    ) -> List[TagAssociationClass]: ...


class PowerBiSemanticModelMapper:
    """Tables keep their classic URN and aspects, so existing lineage and
    references survive; the semantic aspects are added on top."""

    def __init__(
        self,
        *,
        config: PowerBiDashboardSourceConfig,
        reporter: PowerBiDashboardSourceReport,
        tables: _TableMapper,
    ) -> None:
        self._config = config
        self._report = reporter
        self._tables = tables
        # to_datahub_dataset runs once per report/tile that uses a dataset, so
        # the same model is mapped several times per run; count each URN once.
        self._seen: Set[Hashable] = set()
        # Table URN -> the model that claimed it first this run. Table URNs
        # carry the (normalised) workspace name, which this shape requires, but
        # same-named datasets in one workspace can still collide.
        self._table_models: Dict[str, str] = {}
        # Taken by the source after each workspace, so they land in its stream.
        self._pending: Dict[str, Entity] = {}

    def take_workunits(self) -> List[MetadataWorkUnit]:
        workunits: List[MetadataWorkUnit] = []
        for urn, entity in self._pending.items():
            # The SDK validates an entity as it serialises it; one bad model or
            # metric must not cost the workspace's others.
            try:
                workunits.extend(entity.as_workunits())
            except Exception as e:
                if self._first_seen(("failed:emit", urn)):
                    self._report.semantic_entities_failed += 1
                    self._report.failure(
                        title="Semantic Entity Not Emitted",
                        message="A semanticModel or metric failed validation and is "
                        "not emitted.",
                        context=urn,
                        exc=e,
                    )
                continue
            # Counted here, not when queued, so a failed entity is not also
            # reported as emitted.
            if self._first_seen(("emitted", urn)):
                if isinstance(entity, SemanticModel):
                    self._report.semantic_models_emitted += 1
                elif isinstance(entity, Metric):
                    self._report.metrics_emitted += 1
        self._pending.clear()
        return workunits

    def emit(
        self,
        dataset: data_classes.PowerBIDataset,
        workspace: data_classes.Workspace,
        workspace_container_key: Optional[ContainerKey],
    ) -> List[MetadataChangeProposalWrapper]:
        """The table MCPs of a dataset. The model and metric entities are
        queued for take_workunits: only table URNs feed chart inputs and
        report lineage."""
        try:
            model = self._semantic_model(dataset, workspace_container_key)
        except Exception as e:
            if self._first_seen(("failed:model", dataset.id)):
                self._report.semantic_model_datasets_failed += len(dataset.tables)
                # A failure, not a warning: the entities are not emitted, and only
                # report.failures keeps stale removal from deleting them.
                self._report.failure(
                    title="Semantic Model Not Built",
                    message="A Power BI dataset could not be mapped to a semanticModel; "
                    "none of its tables or measures are emitted.",
                    context=f"dataset={dataset.name} id={dataset.id}",
                    exc=e,
                )
            return []
        model_urn = str(model.urn)
        self._queue(model)

        mcps: List[MetadataChangeProposalWrapper] = []
        # Dataset URN -> alias of the table the model holds there. Names that
        # differ only in what the URN normalises share a URN, and the SDK keeps
        # the alias attached last, so join paths are checked against these.
        held: Dict[str, data_classes.Table] = {}
        for table in dataset.tables:
            try:
                ds_urn = self._tables.make_dataset_urn_for_table(table)
                mcps.extend(
                    self._table(
                        dataset,
                        table,
                        workspace,
                        workspace_container_key,
                        ds_urn,
                        model,
                    )
                )
                if ds_urn in model.datasets:
                    held[ds_urn] = table
            except Exception as e:
                if self._first_seen(("failed:table", dataset.id, table.name)):
                    self._report.semantic_model_datasets_failed += 1
                    self._report.failure(
                        title="Semantic Model Dataset Not Built",
                        message="A table of a Power BI dataset could not be mapped; it "
                        "and its measures are not emitted.",
                        context=f"dataset={dataset.name} table={table.name}",
                        exc=e,
                    )
                continue
            for measure in table.measures or []:
                if (
                    measure.isHidden
                    and not self._config.include_hidden_measures_as_metrics
                ):
                    if self._first_seen(
                        ("hidden", dataset.id, table.name, measure.name)
                    ):
                        self._report.hidden_measures_skipped += 1
                    continue
                self._metric(dataset, table, measure, ds_urn, model_urn)
        try:
            relationships = self._relationships(dataset, list(held.values()))
            if relationships:
                model.set_relationships(relationships)
        except Exception as e:
            if self._first_seen(("failed:relationships", dataset.id)):
                self._report.semantic_model_relationships_failed += 1
                self._report.failure(
                    title="Semantic Model Relationships Not Built",
                    message="The relationships of a Power BI dataset could not be "
                    "mapped; its semanticModel is emitted without them.",
                    context=f"dataset={dataset.name} id={dataset.id}",
                    exc=e,
                )
        return mcps

    def _relationships(
        self, dataset: data_classes.PowerBIDataset, held: List[data_classes.Table]
    ) -> List[SemanticModelRelationshipInput]:
        # Without the schema the join columns are not in DataHub. Resolving only
        # held tables, under the foreign keys' gates, adds no new
        # unresolved-relationship warnings.
        if not (
            self._config.extract_model_relationships
            and self._config.extract_dataset_schema
        ):
            return []
        # The SDK refuses to emit a model whose join path names an alias it
        # does not hold, such as a table that failed or another model claimed.
        held_ids = {id(table) for table in held}
        held_names = {table.name.casefold() for table in held}
        known = {table.name.casefold() for table in dataset.tables}
        not_held = known - held_names
        # Not resolved, so a table the model does not hold raises no
        # unresolved-relationship warning; one to a table outside the dataset is
        # ignored, as the classic foreign keys ignore it.
        for raw in dataset.relationships:
            if (
                raw.from_table.casefold() not in not_held
                or raw.to_table.casefold() not in known
                or not self._first_seen(_relationship_key(dataset, raw))
            ):
                continue
            if raw.is_active:
                self._report.semantic_model_relationships_dropped += 1
            else:
                self._report.semantic_model_inactive_relationships_skipped += 1
        relationships: List[SemanticModelRelationshipInput] = []
        for table in held:
            for rel in self._tables.model_relationships(table):
                key = _relationship_key(dataset, rel.relationship)
                if id(rel.to_table) not in held_ids:
                    if self._first_seen(key):
                        self._report.semantic_model_relationships_dropped += 1
                    continue
                # A join path has no active flag; emitting an inactive one
                # would present it as the model's default join.
                if not rel.relationship.is_active:
                    if self._first_seen(key):
                        self._report.semantic_model_inactive_relationships_skipped += 1
                    continue
                relationships.append(
                    SemanticModelRelationshipInput(
                        name=rel.name,
                        from_alias=rel.from_table.name,
                        from_columns=[rel.from_column],
                        to_alias=rel.to_table.name,
                        to_columns=[rel.to_column],
                    )
                )
        return relationships

    def _table(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        workspace: data_classes.Workspace,
        workspace_container_key: Optional[ContainerKey],
        ds_urn: str,
        model: SemanticModel,
    ) -> List[MetadataChangeProposalWrapper]:
        model_urn = str(model.urn)
        claimed_by = self._table_models.get(ds_urn, model_urn)
        if claimed_by != model_urn:
            # The first model keeps the table. This model still returns the
            # URN, which chart inputs and report lineage are built from, with
            # an aspect that overwrites nothing the first model writes.
            if self._first_seen(("skipped", ds_urn, model_urn)):
                self._report.semantic_model_tables_skipped += 1
                self._report.warning(
                    title=_TABLE_CLAIMED_TITLE,
                    message=_TABLE_CLAIMED_MESSAGE,
                    context=f"table={ds_urn}, kept_model={claimed_by}, skipped_model={model_urn}",
                )
            return [
                MetadataChangeProposalWrapper(
                    entityUrn=ds_urn, aspect=StatusClass(removed=False)
                )
            ]

        mcps = self._tables.table_mcps(
            dataset,
            table,
            workspace,
            subtype=DatasetSubTypes.SEMANTIC_MODEL_DATASET,
            browse_path=self._browse_path(dataset, workspace_container_key, model_urn),
            container_key=workspace_container_key,
        )
        # Reuse the classic URN's parts: rebuilding it from config drifts on
        # casing (the instance prefix is lowercased too) and platform_name.
        table_urn = DatasetUrn.from_string(ds_urn)
        logical = SemanticModelDataset(
            platform=table_urn.platform,
            name=table_urn.name,
            semantic_model=model_urn,
            alias=table.name,
            schema=self._semantic_fields(table),
            env=table_urn.env,
        )
        # Field annotations are anchored on the fields of the schema, which
        # extract_dataset_schema controls.
        kept = (
            _SEMANTIC_ASPECTS
            if self._config.extract_dataset_schema
            else {SemanticModelPropertiesClass.ASPECT_NAME}
        )
        mcps.extend(mcp for mcp in logical.as_mcps() if mcp.aspectName in kept)
        model.add_dataset(logical)
        # Claimed only once built, so a failed build leaves the table free.
        self._table_models[ds_urn] = model_urn
        if self._first_seen(ds_urn):
            self._report.semantic_model_datasets_emitted += 1
        return mcps

    @staticmethod
    def _semantic_fields(table: data_classes.Table) -> List[SemanticFieldInput]:
        # `type` only reaches the SDK's schemaMetadata, which is dropped in
        # favour of the classic one (see _SEMANTIC_ASPECTS). A column and a
        # measure can share a name; the column wins, as in the classic schema.
        fields: Dict[str, SemanticFieldInput] = {}
        for column in table.columns or []:
            fields.setdefault(
                column.name,
                SemanticFieldInput(
                    field_path=column.name,
                    type=column.dataType or "",
                    semantic_type=SemanticFieldTypeClass.DIMENSION,
                    is_time_dimension=(column.dataType or "").lower()
                    in _TIME_DIMENSION_TYPES,
                ),
            )
        for measure in table.measures or []:
            fields.setdefault(
                measure.name,
                SemanticFieldInput(
                    field_path=measure.name,
                    type="measure",
                    semantic_type=SemanticFieldTypeClass.MEASURE,
                ),
            )
        return list(fields.values())

    @staticmethod
    def _browse_path(
        dataset: data_classes.PowerBIDataset,
        workspace_container_key: Optional[ContainerKey],
        model_urn: str,
    ) -> List[BrowsePathEntryClass]:
        return [
            BrowsePathEntryClass(
                id=dataset.workspace_name,
                urn=workspace_container_key.as_urn()
                if workspace_container_key is not None
                else None,
            ),
            BrowsePathEntryClass(id=dataset.name or dataset.id, urn=model_urn),
        ]

    def _urn_part(self, value: str) -> str:
        if self._config.convert_urns_to_lowercase:
            value = value.lower()
        return escape_percent(value)

    def _model_path(self, dataset: data_classes.PowerBIDataset) -> str:
        # The dataset's own workspace, not the one whose report reached it, so a
        # shared dataset is one model. These URNs have no instance field.
        path = data_classes.workspace_dataset_identifier(
            dataset.workspace_id,
            dataset.workspace_name,
            self._config.workspace_id_as_urn_part,
        )
        instance = self._config.platform_instance
        return self._urn_part(f"{instance}.{path}" if instance else path)

    def _semantic_model(
        self,
        dataset: data_classes.PowerBIDataset,
        workspace_container_key: Optional[ContainerKey],
    ) -> SemanticModel:
        return SemanticModel(
            platform=self._config.platform_name,
            path=self._model_path(dataset),
            id=self._urn_part(dataset.id),
            platform_instance=self._config.platform_instance,
            name=dataset.name or dataset.id,
            description=dataset.description,
            external_url=dataset.webUrl,
            # semanticModel has no container aspect; the browse path files it
            # under its workspace.
            browse_path=workspace_container_key,
            owners=self._tables.dataset_owners(dataset) or None,
            tags=self._tables.endorsement_tags(dataset.tags) or None,
        )

    def _metric(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        measure: data_classes.Measure,
        ds_urn: str,
        model_urn: str,
    ) -> None:
        try:
            metric = self._build_metric(dataset, table, measure, ds_urn, model_urn)
        except Exception as e:
            if self._first_seen(
                f"failed:metric:{dataset.id}:{table.name}:{measure.name}"
            ):
                self._report.metrics_failed += 1
                self._report.failure(
                    title="Metric Not Built",
                    message="A Power BI measure could not be mapped to a metric; it is "
                    "still a field of its table.",
                    context=f"dataset={dataset.name} table={table.name} measure={measure.name}",
                    exc=e,
                )
            return
        self._queue(metric)

    def _build_metric(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        measure: data_classes.Measure,
        ds_urn: str,
        model_urn: str,
    ) -> Metric:
        expression = None
        if measure.expression and measure.expression.strip():
            expression = DialectExpressionInput(
                expression=measure.expression, dialect=_DAX_DIALECT
            )
        upstreams: Optional[MeasureUpstreams] = (
            self._tables.measure_upstreams(table, ds_urn, measure)
            if self._config.extract_lineage
            else None
        )
        return Metric(
            platform=self._config.platform_name,
            path=f"{self._model_path(dataset)}.{self._urn_part(dataset.id)}."
            f"{self._urn_part(table.name)}",
            id=self._urn_part(measure.name),
            semantic_model=model_urn,
            platform_instance=self._config.platform_instance,
            name=measure.name,
            description=measure.description,
            expression=expression,
            # [] rather than None, so turning lineage off clears earlier edges.
            upstream_datasets=upstreams.datasets if upstreams is not None else [],
            upstream_fields=upstreams.fields
            if upstreams is not None and self._config.extract_column_level_lineage
            else None,
        )

    def _queue(self, entity: Entity) -> None:
        self._pending[str(entity.urn)] = entity

    def _first_seen(self, key: Hashable) -> bool:
        if key in self._seen:
            return False
        self._seen.add(key)
        return True

import logging
from dataclasses import dataclass
from typing import Dict, List, Optional, Protocol, Set

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey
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
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelPropertiesClass,
    StatusClass,
)
from datahub.metadata.urns import DatasetUrn
from datahub.sdk.entity import Entity
from datahub.sdk.metric import DialectExpressionInput, Metric
from datahub.sdk.semantic_model import (
    SemanticFieldInput,
    SemanticModel,
    SemanticModelDataset,
)

logger = logging.getLogger(__name__)

# Power BI measures and calculated columns are authored in DAX. DAX is not one
# of the Dialect enum values, so the expression is carried under OTHER rather
# than mislabeled as SQL/MDX.
_DAX_DIALECT = DialectClass.OTHER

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
        self._seen_urns: Set[str] = set()
        # Table URN -> the model that claimed it first this run. Table URNs
        # carry the (normalised) workspace name, which this shape requires, but
        # same-named datasets in one workspace can still collide.
        self._table_models: Dict[str, str] = {}
        # Taken by the source after each workspace, so they land in its stream.
        self._pending: Dict[str, Entity] = {}

    def take_entities(self) -> List[Entity]:
        entities = list(self._pending.values())
        self._pending.clear()
        return entities

    def emit(
        self,
        dataset: data_classes.PowerBIDataset,
        workspace: data_classes.Workspace,
        workspace_container_key: Optional[ContainerKey],
    ) -> List[MetadataChangeProposalWrapper]:
        """The table MCPs of a dataset. The model and metric entities are
        queued for take_entities: only table URNs feed chart inputs and
        report lineage."""
        try:
            model = self._semantic_model(dataset, workspace_container_key)
        except Exception as e:
            if self._first_seen(f"failed:model:{dataset.id}"):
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
        if self._first_seen(model_urn):
            self._report.semantic_models_emitted += 1

        mcps: List[MetadataChangeProposalWrapper] = []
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
                        model_urn,
                    )
                )
            except Exception as e:
                if self._first_seen(f"failed:table:{dataset.id}:{table.name}"):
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
                self._metric(dataset, table, measure, ds_urn, model_urn)
        return mcps

    def _table(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        workspace: data_classes.Workspace,
        workspace_container_key: Optional[ContainerKey],
        ds_urn: str,
        model_urn: str,
    ) -> List[MetadataChangeProposalWrapper]:
        claimed_by = self._table_models.get(ds_urn, model_urn)
        if claimed_by != model_urn:
            # The first model keeps the table. This model still returns the
            # URN, which chart inputs and report lineage are built from, with
            # an aspect that overwrites nothing the first model writes.
            if self._first_seen(f"skipped:{ds_urn}:{model_urn}"):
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
        if self._first_seen(str(metric.urn)):
            self._report.metrics_emitted += 1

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

    def _first_seen(self, urn: str) -> bool:
        if urn in self._seen_urns:
            return False
        self._seen_urns.add(urn)
        return True

import logging
from dataclasses import dataclass
from typing import Dict, List, Optional, Protocol, Set

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.source.common.semantic_model_urns import escape_percent
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.powerbi.config import (
    Constant,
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

# The classic table builder already emits every aspect the SDK builds for a
# Semantic Model Dataset except these, and its versions carry what the SDK
# cannot: Power BI's own type mapping, foreign keys and field properties in
# schemaMetadata, the M language on viewProperties, the custom properties. So
# only these are kept from the SDK, as the dbt source does.
_SEMANTIC_ASPECTS = frozenset(
    {
        SemanticModelPropertiesClass.ASPECT_NAME,
        SemanticFieldAnnotationClass.ASPECT_NAME,
    }
)

_TABLE_CLAIMED_TITLE = "Semantic Model Table URN Shared"
_TABLE_CLAIMED_MESSAGE = (
    "Two semantic models in one workspace share a name, so their tables map to "
    "one dataset URN. The table stays with the model mapped first; the other "
    "model's metrics still point at it."
)


@dataclass(frozen=True)
class MeasureUpstreams:
    """Dataset and schema-field URNs a measure's DAX reads."""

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
    """Emits a Power BI dataset as `semanticModel` + `metric` + logical datasets.

    This is the shape behind ``emit_semantic_model_entities``. Each Power BI
    table keeps its dataset URN and every aspect the classic shape gives it, so
    its lineage and any downstream references are preserved. It gains the
    ``Semantic Model Dataset`` subtype, a ``semanticModelProperties``
    back-reference and per-field semantic annotations. Each measure becomes a
    ``metric`` that reads the fields its DAX references.
    """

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
        # carry the workspace (required in this shape), so only same-named
        # datasets in one workspace can collide.
        self._table_models: Dict[str, str] = {}
        # Model and metric entities mapped since the source last took them,
        # by URN: the source emits them in the stream of the workspace that
        # mapped them.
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
            self._report.semantic_model_datasets_failed += len(dataset.tables)
            self._report.warning(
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
                self._report.semantic_model_datasets_failed += 1
                self._report.warning(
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
        claimed_by = self._table_models.setdefault(ds_urn, model_urn)
        if claimed_by != model_urn:
            # The first model keeps the table. This model still returns the
            # URN, which chart inputs and report lineage are built from, with
            # an aspect that overwrites nothing the first model writes.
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
        logical = SemanticModelDataset(
            platform=Constant.PLATFORM_NAME,
            name=self._table_name(table),
            semantic_model=model_urn,
            alias=table.name,
            schema=self._semantic_fields(table),
            platform_instance=self._config.platform_instance,
            env=self._config.env,
        )
        if str(logical.urn) != ds_urn:
            # Only reachable if the classic URN rule changes without this one.
            raise ValueError(
                f"logical dataset URN {logical.urn} does not match table URN {ds_urn}"
            )
        # Field annotations are anchored on the fields of the schema, which
        # extract_dataset_schema controls.
        kept = (
            _SEMANTIC_ASPECTS
            if self._config.extract_dataset_schema
            else {SemanticModelPropertiesClass.ASPECT_NAME}
        )
        mcps.extend(mcp for mcp in logical.as_mcps() if mcp.aspectName in kept)
        if self._first_seen(ds_urn):
            self._report.semantic_model_datasets_emitted += 1
        return mcps

    def _table_name(self, table: data_classes.Table) -> str:
        # make_dataset_urn_for_table lowercases only the name.
        if self._config.convert_urns_to_lowercase:
            return table.full_name.lower()
        return table.full_name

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
        # Model and metric identity come from the dataset's own workspace, not
        # the one whose report reached it, so a shared dataset is one model.
        # Neither key has an instance field of its own (unlike dataset URNs),
        # so the instance lives in the path.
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
            platform=Constant.PLATFORM_NAME,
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
            self._report.metrics_failed += 1
            self._report.warning(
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
            platform=Constant.PLATFORM_NAME,
            path=f"{self._model_path(dataset)}.{self._urn_part(dataset.id)}."
            f"{self._urn_part(table.name)}",
            id=self._urn_part(measure.name),
            semantic_model=model_urn,
            platform_instance=self._config.platform_instance,
            name=measure.name,
            description=measure.description,
            expression=expression,
            # [] rather than None with lineage off, so the edge an earlier run
            # wrote is cleared. metricUpstreams is upserted whole, so None for
            # the fields still clears column edges from an earlier run.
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

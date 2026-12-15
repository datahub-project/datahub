import logging
from typing import AbstractSet, Callable, Dict, List, Optional, Set, Tuple, Union

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.powerbi.config import (
    Constant,
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.m_query import native_sql_parser
from datahub.ingestion.source.powerbi.rest_api_wrapper import data_classes
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    ContainerClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    DialectClass,
    DimensionClass,
    MetadataChangeProposalClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelPropertiesClass,
    StatusClass,
    SubTypesClass,
    ViewPropertiesClass,
)
from datahub.metadata.urns import SchemaFieldUrn
from datahub.sdk._semantic_shared import DialectExpressionInput, build_metric_expression
from datahub.sdk.metric import Metric
from datahub.sdk.semantic_model import SemanticModel

logger = logging.getLogger(__name__)

# Power BI measures and calculated columns are authored in DAX. DAX is not one
# of the Dialect enum values, so the expression is carried under OTHER rather
# than mislabeled as SQL/MDX.
_DAX_DIALECT = DialectClass.OTHER

# Column dataType values (case-insensitive) that make a dimension a time
# dimension. Power BI reports the TOM data type name here.
_TIME_DIMENSION_TYPES = frozenset({"datetime", "date", "time"})

_TABLE_CLAIMED_TITLE = "Semantic Model Table URN Shared"
_TABLE_CLAIMED_MESSAGE = (
    "Two semantic models map a table to the same dataset URN. The table stays "
    "with the first model; the second model's metrics still point at it. "
    "Setting include_workspace_name_in_dataset_urn: true gives tables of "
    "same-named datasets in different workspaces their own URNs."
)

# Metrics need a JSON patch (MetadataChangeProposalClass) on top of their
# aspects, which a MetadataChangeProposalWrapper can't carry.
DatasetMcp = Union[MetadataChangeProposalWrapper, MetadataChangeProposalClass]


class PowerBiSemanticModelMapper:
    """Emits a Power BI dataset as `semanticModel` + `metric` + logical datasets.

    This is the opt-in shape behind ``emit_semantic_model_entities``. Each Power
    BI table keeps its existing dataset URN (so the M-Query warehouse lineage and
    any downstream references are preserved) but gains the ``Semantic Model
    Dataset`` subtype and a ``semanticModelProperties`` back-reference. Each
    measure becomes a ``metric`` whose ``metricUpstreams`` points at that logical
    dataset, giving the chain ``Metric -> Semantic Model Dataset -> physical
    table``.
    """

    def __init__(
        self,
        *,
        config: PowerBiDashboardSourceConfig,
        reporter: PowerBiDashboardSourceReport,
        table_dataset_urn: Callable[[data_classes.Table], str],
        extract_lineage: Callable[
            [data_classes.Table, str, data_classes.Workspace],
            List[MetadataChangeProposalWrapper],
        ],
        extract_dataset_schema: Callable[
            [data_classes.Table, str], List[MetadataChangeProposalWrapper]
        ],
        extract_profile: Callable[
            [
                List[MetadataChangeProposalWrapper],
                data_classes.Workspace,
                data_classes.PowerBIDataset,
                data_classes.Table,
                str,
            ],
            None,
        ],
        data_platform_instance_aspect: Callable[[], DataPlatformInstanceClass],
        workspace_container_urn: Callable[[data_classes.Workspace], str],
        dataset_workspace_container_urn: Callable[[data_classes.PowerBIDataset], str],
        ingested_workspace_ids: AbstractSet[str],
        append_tag_mcp: Callable[
            [List[MetadataChangeProposalWrapper], str, str, List[str]], None
        ],
        owner_urn: Callable[[str], str],
        refresh_operation: Callable[
            [data_classes.PowerBIDataset, str],
            Optional[MetadataChangeProposalWrapper],
        ],
    ) -> None:
        self._config = config
        self._report = reporter
        self._table_dataset_urn = table_dataset_urn
        self._extract_lineage = extract_lineage
        self._extract_dataset_schema = extract_dataset_schema
        self._extract_profile = extract_profile
        self._data_platform_instance_aspect = data_platform_instance_aspect
        self._workspace_container_urn = workspace_container_urn
        self._dataset_workspace_container_urn = dataset_workspace_container_urn
        self._ingested_workspace_ids = ingested_workspace_ids
        # to_datahub_dataset runs once per report/tile that uses a dataset, so the
        # same model is mapped several times per run; count each URN once.
        self._seen_urns: Set[str] = set()
        # Table URNs leave out the workspace unless
        # include_workspace_name_in_dataset_urn is on, so same-named datasets in
        # two workspaces map their tables to one URN. The first model to claim a
        # URN keeps it; letting a later one overwrite semanticModelProperties,
        # the container and the browse path would leave the first model empty.
        self._model_by_table_urn: Dict[str, str] = {}
        self._reported_claims: Set[Tuple[str, str]] = set()
        self._append_tag_mcp = append_tag_mcp
        self._owner_urn = owner_urn
        self._refresh_operation = refresh_operation

    def emit(
        self,
        dataset: data_classes.PowerBIDataset,
        workspace: data_classes.Workspace,
    ) -> List[DatasetMcp]:
        # `workspace` is the one being processed, which for a dataset shared into
        # it from elsewhere is not the dataset's own. Model and metric identity
        # come from the dataset's workspace so a shared dataset maps to one model.
        workspace_part = data_classes.workspace_dataset_identifier(
            dataset.workspace_id,
            dataset.workspace_name,
            self._config.workspace_id_as_urn_part,
        )
        model = self._semantic_model(dataset, workspace, workspace_part)
        model_urn = str(model.urn)

        mcps: List[DatasetMcp] = list(model.as_mcps())
        if self._first_seen(model_urn):
            self._report.semantic_models_emitted += 1

        for table in dataset.tables:
            ds_urn = self._table_dataset_urn(table)
            if self._claim_table(ds_urn, model_urn):
                mcps.extend(
                    self._owned_table_mcps(dataset, table, ds_urn, model_urn, workspace)
                )
            else:
                # Callers build chart inputs and report lineage from the dataset
                # URNs returned here, so a table owned by another model is still
                # returned, with only an aspect that overwrites nothing of its.
                mcps.append(
                    MetadataChangeProposalWrapper(
                        entityUrn=ds_urn, aspect=StatusClass(removed=False)
                    )
                )
            for measure in table.measures or []:
                metric = self._metric(
                    dataset, table, measure, ds_urn, model_urn, workspace_part
                )
                # as_workunits, not as_mcps: only it carries the
                # metricRelationships patch that lists the metric as top-level
                # in its semantic model.
                for wu in metric.as_workunits():
                    assert isinstance(
                        wu.metadata,
                        (MetadataChangeProposalWrapper, MetadataChangeProposalClass),
                    )
                    mcps.append(wu.metadata)
                if self._first_seen(str(metric.urn)):
                    self._report.metrics_emitted += 1

        return mcps

    def _owned_table_mcps(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        ds_urn: str,
        model_urn: str,
        workspace: data_classes.Workspace,
    ) -> List[MetadataChangeProposalWrapper]:
        mcps = self._logical_dataset_mcps(dataset, table, ds_urn, model_urn, workspace)
        # Profiling is anchored on the logical dataset URN (unchanged from the
        # classic path), so honor an enabled `profiling` config here too.
        self._extract_profile(mcps, workspace, dataset, table, ds_urn)
        operation_mcp = self._refresh_operation(dataset, ds_urn)
        if operation_mcp is not None:
            mcps.append(operation_mcp)
        if self._first_seen(ds_urn):
            self._report.semantic_model_datasets_emitted += 1
        return mcps

    def _parent_workspace(
        self,
        dataset: data_classes.PowerBIDataset,
        workspace: data_classes.Workspace,
    ) -> Tuple[str, str]:
        """(name, container URN) of the workspace to file the model under.

        The dataset's own workspace when this run emits its container (the
        source emits it even if that workspace's phase 2 fails); otherwise
        (filtered out or excluded by the scan) the workspace being processed, so
        the container and browse path never point at a container that does not
        exist.
        """
        if (
            dataset.workspace_id != workspace.id
            and dataset.workspace_id in self._ingested_workspace_ids
        ):
            return dataset.workspace_name, self._dataset_workspace_container_urn(
                dataset
            )
        return workspace.name, self._workspace_container_urn(workspace)

    def _claim_table(self, ds_urn: str, model_urn: str) -> bool:
        owner = self._model_by_table_urn.setdefault(ds_urn, model_urn)
        if owner == model_urn:
            return True
        # A model is mapped once per report or tile that uses it: report each
        # collision once.
        if (ds_urn, model_urn) in self._reported_claims:
            return False
        self._reported_claims.add((ds_urn, model_urn))
        self._report.semantic_model_tables_skipped += 1
        self._report.warning(
            title=_TABLE_CLAIMED_TITLE,
            message=_TABLE_CLAIMED_MESSAGE,
            context=f"table={ds_urn}, kept_model={owner}, skipped_model={model_urn}",
        )
        return False

    def _first_seen(self, urn: str) -> bool:
        if urn in self._seen_urns:
            return False
        self._seen_urns.add(urn)
        return True

    def _scoped_path(self, base: str) -> str:
        """Prefix a URN path with the platform instance so semanticModel/metric
        URNs stay unique when several Power BI instances reuse workspace/dataset
        IDs. The semanticModelKey/metricKey have no instance field of their own
        (unlike the logical dataset URNs, which are already instance-scoped), so
        the instance has to live in the shared identity path -- exactly once.
        """
        instance = self._config.platform_instance
        return f"{instance}.{base}" if instance else base

    def _semantic_model(
        self,
        dataset: data_classes.PowerBIDataset,
        workspace: data_classes.Workspace,
        workspace_part: str,
    ) -> SemanticModel:
        parent_name, parent_urn = self._parent_workspace(dataset, workspace)
        browse_path = BrowsePathsV2Class(
            path=[BrowsePathEntryClass(id=parent_name, urn=parent_urn)]
        )
        return SemanticModel(
            platform=Constant.PLATFORM_NAME,
            path=self._scoped_path(workspace_part),
            id=dataset.id,
            platform_instance=self._config.platform_instance,
            name=dataset.name or dataset.id,
            description=dataset.description,
            extra_aspects=[browse_path],
        )

    def _logical_dataset_mcps(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        ds_urn: str,
        model_urn: str,
        workspace: data_classes.Workspace,
    ) -> List[MetadataChangeProposalWrapper]:
        alias = table.name
        parent_name, parent_urn = self._parent_workspace(dataset, workspace)
        mcps: List[MetadataChangeProposalWrapper] = [
            MetadataChangeProposalWrapper(
                entityUrn=ds_urn,
                aspect=DatasetPropertiesClass(
                    name=table.name,
                    description=table.description or dataset.description,
                    externalUrl=dataset.webUrl,
                    customProperties={Constant.DATASET_ID: dataset.id},
                ),
            ),
            MetadataChangeProposalWrapper(
                entityUrn=ds_urn,
                aspect=StatusClass(removed=False),
            ),
            MetadataChangeProposalWrapper(
                entityUrn=ds_urn,
                aspect=SubTypesClass(
                    typeNames=[DatasetSubTypes.SEMANTIC_MODEL_DATASET]
                ),
            ),
            MetadataChangeProposalWrapper(
                entityUrn=ds_urn,
                aspect=SemanticModelPropertiesClass(
                    alias=alias, semanticModel=model_urn
                ),
            ),
            MetadataChangeProposalWrapper(
                entityUrn=ds_urn,
                aspect=self._data_platform_instance_aspect(),
            ),
            MetadataChangeProposalWrapper(
                entityUrn=ds_urn,
                aspect=BrowsePathsV2Class(
                    path=[
                        BrowsePathEntryClass(id=parent_name, urn=parent_urn),
                        BrowsePathEntryClass(
                            id=dataset.name or dataset.id, urn=model_urn
                        ),
                    ]
                ),
            ),
        ]

        # Workspace container membership. The classic path attaches each table to
        # its workspace container via `append_container_mcp`; without this the
        # logical dataset drops off the workspace container page. Emitting it also
        # overwrites any stale dataset-container relationship left over from a run
        # that used `extract_datasets_to_containers` before switching to semantic
        # mode; with workspace containers off that stale link is left in place.
        # (The `semanticModel` entity itself has no `container` aspect, so it
        # relies on `browsePathsV2` for workspace navigation.)
        if self._config.extract_workspaces_to_containers:
            mcps.append(
                MetadataChangeProposalWrapper(
                    entityUrn=ds_urn,
                    aspect=ContainerClass(container=parent_urn),
                )
            )

        if table.expression:
            converted = native_sql_parser.remove_special_characters(table.expression)
            mcps.append(
                MetadataChangeProposalWrapper(
                    entityUrn=ds_urn,
                    aspect=ViewPropertiesClass(
                        materialized=False,
                        viewLogic=converted,
                        viewLanguage="m_query",
                    ),
                )
            )

        # Schema first (the annotation MCPs are anchored on the schemaField URNs
        # these fields create), then the per-field semantic annotations. Both are
        # gated on `extract_dataset_schema` to match the classic path and the
        # documented behavior of the flag.
        if self._config.extract_dataset_schema:
            mcps.extend(self._extract_dataset_schema(table, ds_urn))
            mcps.extend(self._field_annotation_mcps(table, ds_urn, alias))

        if (
            self._config.extract_ownership
            and self._config.ownership.dataset_configured_by_as_owner
            and dataset.configuredBy
        ):
            mcps.append(
                MetadataChangeProposalWrapper(
                    entityUrn=ds_urn,
                    aspect=OwnershipClass(
                        owners=[
                            OwnerClass(
                                owner=self._owner_urn(dataset.configuredBy),
                                type=OwnershipTypeClass.NONE,
                            )
                        ]
                    ),
                )
            )

        if self._config.extract_lineage:
            mcps.extend(self._extract_lineage(table, ds_urn, workspace))

        self._append_tag_mcp(mcps, ds_urn, Constant.DATASET, dataset.tags)

        return mcps

    def _field_annotation_mcps(
        self, table: data_classes.Table, ds_urn: str, alias: str
    ) -> List[MetadataChangeProposalWrapper]:
        mcps: List[MetadataChangeProposalWrapper] = []
        for column in table.columns or []:
            mcps.append(
                self._annotation_mcp(
                    ds_urn,
                    alias,
                    field_path=column.name,
                    semantic_type=SemanticFieldTypeClass.DIMENSION,
                    is_time=(column.dataType or "").lower() in _TIME_DIMENSION_TYPES,
                )
            )
        for measure in table.measures or []:
            mcps.append(
                self._annotation_mcp(
                    ds_urn,
                    alias,
                    field_path=measure.name,
                    semantic_type=SemanticFieldTypeClass.MEASURE,
                    is_time=False,
                )
            )
        return mcps

    @staticmethod
    def _annotation_mcp(
        ds_urn: str,
        alias: str,
        *,
        field_path: str,
        semantic_type: str,
        is_time: bool,
    ) -> MetadataChangeProposalWrapper:
        dimension = (
            DimensionClass(isTime=is_time)
            if semantic_type == SemanticFieldTypeClass.DIMENSION
            else None
        )
        return MetadataChangeProposalWrapper(
            entityUrn=SchemaFieldUrn(ds_urn, field_path).urn(),
            aspect=SemanticFieldAnnotationClass(
                type=semantic_type,
                # The field references itself by qualified name; the real DAX for
                # a measure lives on its metric entity.
                expression=build_metric_expression(f"{alias}.{field_path}"),
                dimension=dimension,
            ),
        )

    def _metric(
        self,
        dataset: data_classes.PowerBIDataset,
        table: data_classes.Table,
        measure: data_classes.Measure,
        ds_urn: str,
        model_urn: str,
        workspace_part: str,
    ) -> Metric:
        expression = None
        if measure.expression and measure.expression.strip():
            expression = DialectExpressionInput(
                expression=measure.expression, dialect=_DAX_DIALECT
            )
        return Metric(
            platform=Constant.PLATFORM_NAME,
            path=self._scoped_path(f"{workspace_part}.{dataset.id}.{table.name}"),
            id=measure.name,
            semantic_model=model_urn,
            platform_instance=self._config.platform_instance,
            name=measure.name,
            description=measure.description,
            expression=expression,
            upstream_datasets=[ds_urn],
        )

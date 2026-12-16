import logging
import re
from typing import Dict, FrozenSet, Iterable, List, Optional, Sequence, Set, Tuple

from datahub.emitter import mce_builder as builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.connection_string import (
    redact_credentials,
)
from datahub.ingestion.source.azure_analysis_services.lineage import AasLineageExtractor
from datahub.ingestion.source.azure_analysis_services.models import (
    AasColumn,
    AasMeasure,
    AasPartition,
    AasRelationship,
    AasTable,
    AasTabularModel,
)
from datahub.ingestion.source.azure_analysis_services.report import (
    AzureAnalysisServicesReport,
)
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    DateTypeClass,
    DialectClass,
    DialectExpressionClass,
    DimensionClass,
    ERModelRelationshipCardinalityClass,
    FineGrainedLineageClass,
    ForeignKeyConstraintClass,
    MetadataChangeProposalClass,
    MetricExpressionClass,
    MetricUpstreamsClass,
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
    SemanticModelRelationshipClass,
    StatusClass,
    SubTypesClass,
    UpstreamClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
    _Aspect,
)
from datahub.metadata.urns import (
    DataPlatformInstanceUrn,
    SchemaFieldUrn,
    SemanticModelUrn,
)
from datahub.sdk.container import Container
from datahub.sdk.dataset import Dataset
from datahub.sdk.metric import Metric

logger = logging.getLogger(__name__)

_MEASURE_OBJECT_TYPE = "MEASURE"

_TABLE = "table"
_CUBE = "cube"
_MODEL_CONTAINER = "model_container"
_SEMANTIC_MODEL = "semantic_model"
_METRIC = "metric"

# The whole aspects each optional read feeds, by the entity that carries them.
# When a read is incomplete these aspects are left out of the run: written from
# partial rows they would replace the complete values of an earlier run.
_ASPECTS_FED_BY_READ: Dict[str, Dict[str, FrozenSet[str]]] = {
    constants.DMV_MODEL: {
        _MODEL_CONTAINER: frozenset({ContainerPropertiesClass.ASPECT_NAME}),
        _CUBE: frozenset({DatasetPropertiesClass.ASPECT_NAME}),
        _SEMANTIC_MODEL: frozenset({SemanticModelInfoClass.ASPECT_NAME}),
    },
    constants.DMV_RELATIONSHIPS: {
        _TABLE: frozenset({SchemaMetadataClass.ASPECT_NAME}),
        _SEMANTIC_MODEL: frozenset({SemanticModelInfoClass.ASPECT_NAME}),
    },
    constants.DMV_ROLES: {
        _MODEL_CONTAINER: frozenset({ContainerPropertiesClass.ASPECT_NAME}),
        _CUBE: frozenset({DatasetPropertiesClass.ASPECT_NAME}),
    },
    constants.DMV_DATA_SOURCES: {
        _TABLE: frozenset({UpstreamLineageClass.ASPECT_NAME}),
        _CUBE: frozenset({UpstreamLineageClass.ASPECT_NAME}),
    },
    constants.DMV_CALC_DEPENDENCY: {
        _TABLE: frozenset({UpstreamLineageClass.ASPECT_NAME}),
        _METRIC: frozenset({MetricUpstreamsClass.ASPECT_NAME}),
    },
    # The cube writes viewProperties only when a definition was read, so a
    # miss already leaves the stored one alone there.
    constants.DISCOVER_XML_METADATA_REQUEST_TYPE: {
        _SEMANTIC_MODEL: frozenset({SemanticModelInfoClass.ASPECT_NAME}),
    },
}


def _misses_a_data_source(tables: Sequence[AasTable]) -> bool:
    # Only a native SQL partition reads its data source, and only when it names
    # one and has a query; calculated tables get no source lineage at all. A
    # data source row that was read is attached whole, so lineage is short only
    # where a named data source did not attach.
    return any(
        partition.is_sql
        and partition.query_definition
        and partition.data_source_id is not None
        and partition.data_source is None
        for table in tables
        if not table.is_calculated
        for partition in table.partitions
    )


# A DAX table name may go unquoted only when it is a plain identifier that is
# not a keyword; quoting is always valid, so any doubt quotes it.
_DAX_PLAIN_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DAX_KEYWORDS = frozenset(
    {
        "AND",
        "ASC",
        "AT",
        "BOOLEAN",
        "BY",
        "CALENDAR",
        "COLUMN",
        "CURRENCY",
        "DATE",
        "DATETIME",
        "DEFINE",
        "DESC",
        "DOUBLE",
        "EVALUATE",
        "FALSE",
        "FUNCTION",
        "IN",
        "INTEGER",
        "MEASURE",
        "MOD",
        "NOT",
        "OR",
        "ORDER",
        "RETURN",
        "START",
        "STRING",
        "TABLE",
        "TIME",
        "TRUE",
        "VAR",
    }
)

_CARDINALITY_BY_ENDS: Dict[Tuple[int, int], str] = {
    (
        constants.RelationshipEndCardinality.MANY,
        constants.RelationshipEndCardinality.ONE,
    ): ERModelRelationshipCardinalityClass.N_ONE,
    (
        constants.RelationshipEndCardinality.ONE,
        constants.RelationshipEndCardinality.MANY,
    ): ERModelRelationshipCardinalityClass.ONE_N,
    (
        constants.RelationshipEndCardinality.ONE,
        constants.RelationshipEndCardinality.ONE,
    ): ERModelRelationshipCardinalityClass.ONE_ONE,
    (
        constants.RelationshipEndCardinality.MANY,
        constants.RelationshipEndCardinality.MANY,
    ): ERModelRelationshipCardinalityClass.N_N,
}


def dax_column_reference(table_name: str, column_name: str) -> str:
    # DAX quotes a table name in single quotes (an embedded quote is doubled)
    # unless it is a plain identifier, and escapes ``]`` in a column name as
    # ``]]``. ``Sales Data[Amount]`` is not valid DAX; ``'Sales Data'[Amount]`` is.
    if _DAX_PLAIN_IDENTIFIER_RE.fullmatch(table_name) and (
        table_name.upper() not in _DAX_KEYWORDS
    ):
        table_ref = table_name
    else:
        table_ref = "'" + table_name.replace("'", "''") + "'"
    return f"{table_ref}[{column_name.replace(']', ']]')}]"


class AasServerContainerKey(ContainerKey):
    server: str


# Subclassing the server key lets ContainerKey.parent_key() resolve the server,
# so the SDK builds the full browse path. The GUID hashes only the fields, so
# the URN is unchanged.
class AasModelContainerKey(AasServerContainerKey):
    model: str


def _escape_percent(name: str) -> str:
    # MetricUrn and SemanticModelUrn already percent-encode the reserved
    # `,` `(` `)` (UrnEncoder), as for every connector. They leave `%` alone,
    # yet a bare `%` (common in measure names such as "Margin %") is not a
    # valid escape once the UI decodes the URN from the page URL, so the page
    # fails to open. Escaping only `%` keeps the framework encoding for the
    # rest and keeps distinct names distinct.
    return name.replace("%", "%25")


class AasMapper:
    def __init__(
        self,
        config: AzureAnalysisServicesConfig,
        report: AzureAnalysisServicesReport,
        ctx: PipelineContext,
        server_name: str,
        lineage_extractor: AasLineageExtractor,
    ) -> None:
        self.config = config
        self.report = report
        self.ctx = ctx
        self.server_name = server_name
        self.lineage_extractor = lineage_extractor
        # When the platform is overridden to ``powerbi`` the URNs deliberately
        # mirror the Power BI connector's naming so both connectors describe the
        # same logical entity and merge in the catalog.
        self._align_powerbi = self.config.platform == constants.PLATFORM_POWERBI

    # Container keys

    def _server_key(self) -> AasServerContainerKey:
        return AasServerContainerKey(
            platform=self.config.platform,
            instance=self.config.platform_instance,
            env=self.config.env,
            server=self.server_name,
        )

    def _model_key(self, catalog: str) -> AasModelContainerKey:
        return AasModelContainerKey(
            platform=self.config.platform,
            instance=self.config.platform_instance,
            env=self.config.env,
            server=self.server_name,
            model=catalog,
        )

    # URN naming

    def _table_dataset_name(self, catalog: str, table_name: str) -> str:
        if self._align_powerbi:
            # Power BI's ``form_full_table_name``: ``<dataset>.<table>`` with
            # spaces replaced by underscores. Matching it lets an AAS-backed
            # Power BI dataset stitch to the Power BI connector's tables.
            full_table_name = (
                f"{catalog.replace(' ', '_')}.{table_name.replace(' ', '_')}"
            )
            if self.config.include_workspace_name_in_dataset_urn:
                # Mirror Power BI's optional workspace prefix. The workspace name
                # is the ``<workspace>`` segment of the XMLA endpoint, exposed as
                # ``server_name``; Power BI lowercases it and swaps spaces.
                workspace_identifier = self.server_name.replace(" ", "_").lower()
                full_table_name = f"{workspace_identifier}.{full_table_name}"
            return full_table_name
        return f"{catalog}.{table_name}"

    def _dataset_name(self, name: str) -> str:
        return name.lower() if self.config.convert_urns_to_lowercase else name

    def _dataset_urn(self, name: str) -> str:
        return builder.make_dataset_urn_with_platform_instance(
            platform=self.config.platform,
            name=self._dataset_name(name),
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

    def _table_dataset_urn(self, catalog: str, table_name: str) -> str:
        return self._dataset_urn(self._table_dataset_name(catalog, table_name))

    def _semantic_model_path_and_id(self, catalog: str) -> Tuple[str, str]:
        # The semanticModel key has no env or platform-instance field, so the
        # instance is embedded in the path the same way Snowflake does. The
        # displayed name stays the catalog; only the URN id and server segment
        # follow convert_urns_to_lowercase.
        server = _escape_percent(self.server_name)
        model_id = _escape_percent(catalog)
        if self.config.convert_urns_to_lowercase:
            server = server.lower()
            model_id = model_id.lower()
        path = server
        if self.config.platform_instance:
            path = f"{self.config.platform_instance}.{path}"
        return path, model_id

    def _semantic_model_urn(self, catalog: str) -> str:
        path, model_id = self._semantic_model_path_and_id(catalog)
        return str(
            SemanticModelUrn(
                platform=builder.make_data_platform_urn(self.config.platform),
                path=path,
                id=model_id,
            )
        )

    # Shared dataset aspects

    def _new_dataset(
        self,
        name: str,
        display_name: str,
        description: Optional[str],
        custom_properties: Dict[str, str],
        subtypes: List[str],
        parent_container: ContainerKey,
        schema: SchemaMetadataClass,
        view_properties: Optional[ViewPropertiesClass],
        upstream_lineage: Optional[UpstreamLineageClass],
        extra_aspects: Optional[List[_Aspect]] = None,
    ) -> Dataset:
        return Dataset(
            platform=self.config.platform,
            name=self._dataset_name(name),
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            display_name=display_name,
            description=description,
            custom_properties=custom_properties,
            parent_container=parent_container,
            schema=schema,
            upstreams=upstream_lineage,
            view_definition=view_properties,
            # Lineage comes from the M/SQL lineage extractor; the SDK's own view
            # parser would add a second, unresolved guess at it.
            parse_view_lineage=False,
            extra_aspects=[
                StatusClass(removed=False),
                # Dataset.set_subtype takes a single subtype, but a table can be
                # both a semantic model dataset and a view or calculated table.
                SubTypesClass(typeNames=subtypes),
                *(extra_aspects or []),
            ],
        )

    def _platform_instance_wus(self, entity_urn: str) -> Iterable[MetadataWorkUnit]:
        # Only the semantic model needs this; the SDK entities set their own.
        if not self.config.platform_instance:
            return
        yield MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=DataPlatformInstanceClass(
                platform=builder.make_data_platform_urn(self.config.platform),
                instance=builder.make_dataplatform_instance_urn(
                    self.config.platform, self.config.platform_instance
                ),
            ),
        ).as_workunit()

    # Top-level entry

    def _withheld_aspects(
        self,
        model: AasTabularModel,
        entity: str,
        tables: Optional[Sequence[AasTable]] = None,
    ) -> FrozenSet[str]:
        withheld: Set[str] = set()
        for read in model.incomplete_reads:
            # Data sources resolve only native SQL partitions; M partitions name
            # their source in the expression. Lineage that needed no missing
            # data source is complete, so a partial data source read leaves it be.
            if read == constants.DMV_DATA_SOURCES and not _misses_a_data_source(
                model.tables if tables is None else tables
            ):
                continue
            withheld |= _ASPECTS_FED_BY_READ.get(read, {}).get(entity, frozenset())
        return frozenset(withheld)

    def _without_withheld(
        self,
        model: AasTabularModel,
        entity: str,
        workunits: Iterable[MetadataWorkUnit],
        tables: Optional[Sequence[AasTable]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        withheld = self._withheld_aspects(model, entity, tables)
        for wu in workunits:
            if (
                isinstance(
                    wu.metadata,
                    (MetadataChangeProposalWrapper, MetadataChangeProposalClass),
                )
                and wu.metadata.aspectName in withheld
            ):
                self.report.aspects_withheld_after_partial_read += 1
                continue
            yield wu

    def map_model(self, model: AasTabularModel) -> Iterable[MetadataWorkUnit]:
        server_key = self._server_key()
        yield from Container(
            server_key,
            display_name=self.server_name,
            subtype=DatasetContainerSubTypes.ANALYSIS_SERVICES_SERVER,
            # The root container's browse path starts at the platform instance,
            # which the SDK adds only below a parent container.
            parent_container=(
                [
                    DataPlatformInstanceUrn(
                        self.config.platform, self.config.platform_instance
                    )
                ]
                if self.config.platform_instance
                else None
            ),
            extra_aspects=[StatusClass(removed=False)],
        ).as_workunits()

        model_key = self._model_key(model.catalog)
        # TMSCHEMA_MODEL.Name is "Model" in almost every tabular database, so the
        # catalog is the name users know the model by.
        yield from self._without_withheld(
            model,
            _MODEL_CONTAINER,
            Container(
                model_key,
                display_name=model.catalog,
                subtype=DatasetSubTypes.SEMANTIC_MODEL,
                description=model.description,
                extra_properties=self._model_container_properties(model),
                extra_aspects=[StatusClass(removed=False)],
            ).as_workunits(),
        )

        # Index only tables that pass table_pattern so intra-model FK/DAX lineage
        # never points at a filtered-out dataset that is not emitted.
        dataset_urn_by_table: Dict[str, str] = {}
        for table in model.tables:
            if not self.config.table_pattern.allowed(table.name):
                continue
            key = table.name.lower()
            if key in dataset_urn_by_table:
                self.report.warning(
                    title="Duplicate table name",
                    message="Two tables collide case-insensitively; lineage for one may be dropped.",
                    context=f"catalog={model.catalog}, table={table.name}",
                )
                continue
            dataset_urn_by_table[key] = self._table_dataset_urn(
                model.catalog, table.name
            )

        # Intra-model DAX column lineage is computed up front and merged into
        # each table's single UpstreamLineage aspect so it does not clobber the
        # upstream (M/Power Query) lineage written for the same entity.
        intra_model_fgl = self._intra_model_fgl_by_dataset(model, dataset_urn_by_table)

        # Physical upstreams (for example Databricks tables) collected while
        # mapping each table, so the cube can point at them directly.
        physical_upstreams: List[str] = []
        emitted_keys: Set[str] = set()
        # Tables whose mapping ran, so whose upstreams can reach the cube.
        mapped_tables: List[AasTable] = []
        for table in model.tables:
            if not self.config.table_pattern.allowed(table.name):
                self.report.report_table_filtered(table.name)
                continue
            key = table.name.lower()
            if key in emitted_keys:
                # A case-collision duplicate was already emitted under the first
                # table's URN (warned about during indexing above); re-emitting it
                # would clobber that dataset's aspects with the duplicate's.
                continue
            emitted_keys.add(key)
            mapped_tables.append(table)
            try:
                # Materialize inside the try so the except only guards the mapping
                # work. Yielding inside the try would also catch exceptions the
                # consumer throws back into this generator (a sink/pipeline error),
                # misreporting them as a table-mapping failure and dropping the
                # remaining work units for this table.
                workunits = list(
                    self._without_withheld(
                        model,
                        _TABLE,
                        self._map_table(
                            model,
                            table,
                            model_key,
                            dataset_urn_by_table,
                            intra_model_fgl,
                            physical_upstreams,
                        ),
                        tables=[table],
                    )
                )
            except Exception as e:
                # A failure, not a warning: the skipped table was not emitted,
                # so stale-entity removal must not run and soft-delete it.
                self.report.tables_skipped += 1
                self.report.failure(
                    title=constants.TITLE_TABLE_MAPPING_FAILED,
                    message=constants.MESSAGE_TABLE_MAPPING_FAILED,
                    context=f"catalog={model.catalog}, table={table.name}",
                    exc=e,
                )
                continue
            yield from workunits

        # The cube is always emitted. The semantic model and its metrics are opt-in.
        if self.config.emit_semantic_model.enabled:
            yield from self._without_withheld(
                model, _SEMANTIC_MODEL, self._map_semantic_model(model)
            )
            yield from self._without_withheld(
                model, _METRIC, self._map_metrics(model, dataset_urn_by_table)
            )
        # The cube's lineage is the union of the mapped tables' upstreams.
        yield from self._without_withheld(
            model,
            _CUBE,
            self._map_cube_dataset(model, model_key, physical_upstreams),
            tables=mapped_tables,
        )

    # Model container properties

    @property
    def _ingest_hidden_measures(self) -> bool:
        # Hidden measures reach the cube and metrics only when the semantic model
        # switch and its hidden-metrics option are both on.
        return (
            self.config.emit_semantic_model.enabled
            and self.config.emit_semantic_model.ingest_hidden_metrics.enabled
        )

    def _allowed_tables(self, model: AasTabularModel) -> List[AasTable]:
        # table_pattern gates what is emitted; container counts must reflect the
        # same filtered set so a denied table never leaks back in.
        return [t for t in model.tables if self.config.table_pattern.allowed(t.name)]

    def _model_container_properties(self, model: AasTabularModel) -> Dict[str, str]:
        props: Dict[str, str] = {
            constants.PROP_CATALOG: model.catalog,
            constants.PROP_TABLE_COUNT: str(len(self._allowed_tables(model))),
        }
        if model.culture:
            props[constants.PROP_CULTURE] = model.culture
        if self.config.extract_roles:
            for role in model.roles:
                props[f"{constants.PROP_ROLE_PREFIX}{role.name}"] = (
                    role.description or ""
                )
        return props

    # Per-table datasets

    def _map_table(
        self,
        model: AasTabularModel,
        table: AasTable,
        model_key: AasModelContainerKey,
        dataset_urn_by_table: Dict[str, str],
        intra_model_fgl: Dict[str, List[FineGrainedLineageClass]],
        physical_upstreams: List[str],
    ) -> Iterable[MetadataWorkUnit]:
        dataset_urn = dataset_urn_by_table[table.name.lower()]
        self.report.tables_scanned += 1
        if table.is_calculated:
            self.report.calculated_tables_scanned += 1
        self.report.columns_scanned += len(table.columns)
        self.report.measures_scanned += len(table.measures)

        upstreams, fine_grained = self._table_lineage(
            table, dataset_urn, intra_model_fgl
        )
        # The cube's lineage skips this model's own datasets and keeps only the
        # physical upstreams, such as the Databricks tables a partition reads.
        model_dataset_urns = set(dataset_urn_by_table.values())
        for lineage_edge in upstreams:
            if (
                lineage_edge.dataset not in model_dataset_urns
                and lineage_edge.dataset not in physical_upstreams
            ):
                physical_upstreams.append(lineage_edge.dataset)

        if self._align_powerbi:
            yield from self._powerbi_table_enrichment(model, table, dataset_urn)
            return

        dataset = self._new_dataset(
            name=self._table_dataset_name(model.catalog, table.name),
            display_name=table.name,
            description=table.description,
            custom_properties=self._table_custom_properties(table),
            subtypes=self._table_subtypes(table),
            parent_container=model_key,
            schema=self._schema_metadata(
                model, table, dataset_urn, dataset_urn_by_table
            ),
            view_properties=self._table_view_properties(table),
            upstream_lineage=(
                UpstreamLineageClass(
                    upstreams=upstreams, fineGrainedLineages=fine_grained or None
                )
                if upstreams or fine_grained
                else None
            ),
            extra_aspects=(
                [self._semantic_model_properties(model, table)]
                if self.config.emit_semantic_model.enabled
                else None
            ),
        )
        yield from dataset.as_workunits()
        if self.config.emit_semantic_model.enabled:
            yield from self._dimension_annotations(table, dataset_urn)

    def _semantic_model_properties(
        self, model: AasTabularModel, table: AasTable
    ) -> SemanticModelPropertiesClass:
        # Membership is stored on the table, not on the semantic model. The
        # alias is the table name the model's relationships use.
        return SemanticModelPropertiesClass(
            alias=table.name,
            semanticModel=self._semantic_model_urn(model.catalog),
        )

    def _semantic_model_membership(
        self, model: AasTabularModel, table: AasTable, dataset_urn: str
    ) -> Iterable[MetadataWorkUnit]:
        # platform=powerbi only: the dataset belongs to the Power BI connector,
        # so these stay standalone, non-primary MCPs rather than an SDK entity
        # that would also rewrite Power BI's whole aspects.
        yield from self._dimension_annotations(
            table, dataset_urn, is_primary_source=False
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=self._semantic_model_properties(model, table),
        ).as_workunit(is_primary_source=False)

    def _powerbi_table_enrichment(
        self, model: AasTabularModel, table: AasTable, dataset_urn: str
    ) -> Iterable[MetadataWorkUnit]:
        # In platform=powerbi mode the table URN is the Power BI connector's
        # own dataset. That connector writes datasetProperties (custom
        # properties included), schemaMetadata, subTypes, viewProperties,
        # container, dataPlatformInstance, status and upstreamLineage as whole
        # aspects on every run, so even a patch to any of them is replaced on
        # its next run and the two connectors would keep flipping the values.
        # Power BI also derives the same M-Query lineage from the same model.
        # This connector therefore writes only aspects Power BI never emits:
        # the semantic-model membership and dimension annotations. The work
        # units are not primary, so stale removal here never soft-deletes a
        # dataset Power BI owns.
        if self.config.emit_semantic_model.enabled:
            yield from self._semantic_model_membership(model, table, dataset_urn)

    def _table_lineage(
        self,
        table: AasTable,
        dataset_urn: str,
        intra_model_fgl: Dict[str, List[FineGrainedLineageClass]],
    ) -> Tuple[List[UpstreamClass], List[FineGrainedLineageClass]]:
        upstream = self.lineage_extractor.extract_upstream_for_table(table, dataset_urn)
        intra_model = intra_model_fgl.get(dataset_urn, [])
        fine_grained = list(upstream.fine_grained) + intra_model
        upstreams = list(upstream.upstreams)
        # DAX column edges into other tables of the model need a matching
        # dataset-level edge.
        upstream_datasets = {u.dataset for u in upstreams}
        for edge in intra_model:
            for field_urn in edge.upstreams or []:
                upstream_dataset = self._dataset_urn_of_field(field_urn)
                if (
                    upstream_dataset
                    and upstream_dataset != dataset_urn
                    and upstream_dataset not in upstream_datasets
                ):
                    upstream_datasets.add(upstream_dataset)
                    upstreams.append(
                        UpstreamClass(
                            dataset=upstream_dataset,
                            type=DatasetLineageTypeClass.TRANSFORMED,
                        )
                    )
        return upstreams, fine_grained

    def _table_custom_properties(self, table: AasTable) -> Dict[str, str]:
        return {
            constants.PROP_IS_HIDDEN: str(table.is_hidden),
            constants.PROP_MEASURE_COUNT: str(len(table.measures)),
        }

    def _table_subtypes(self, table: AasTable) -> List[str]:
        # Semantic Model Dataset is only applied when the semantic model is
        # emitted. A calculated table carries Calculated Table; a table backed
        # by an M/Power Query partition carries View.
        subtypes: List[str] = []
        if self.config.emit_semantic_model.enabled:
            subtypes.append(DatasetSubTypes.SEMANTIC_MODEL_DATASET)
        if table.is_calculated:
            subtypes.append(DatasetSubTypes.CALCULATED_TABLE)
        elif table.expression:
            subtypes.append(DatasetSubTypes.VIEW)
        if not subtypes:
            subtypes.append(DatasetSubTypes.TABLE)
        return subtypes

    def _table_view_properties(self, table: AasTable) -> Optional[ViewPropertiesClass]:
        if table.is_calculated:
            for partition in table.partitions:
                if partition.query_definition:
                    return ViewPropertiesClass(
                        materialized=False,
                        viewLogic=redact_credentials(partition.query_definition),
                        viewLanguage=constants.VIEW_LANGUAGE_DAX,
                    )
            return None
        queries = [p for p in table.partitions if p.query_definition]
        if not queries:
            return None
        if all(p.is_sql for p in queries):
            return ViewPropertiesClass(
                materialized=False,
                viewLogic=redact_credentials(self._sql_view_logic(queries)),
                viewLanguage=constants.VIEW_LANGUAGE_SQL,
            )
        return ViewPropertiesClass(
            materialized=False,
            viewLogic=redact_credentials(self._m_view_logic(queries)),
            viewLanguage=constants.VIEW_LANGUAGE_M,
        )

    @staticmethod
    def _sql_view_logic(partitions: List[AasPartition]) -> str:
        # Several SQL partitions are separate statements over slices of one
        # source; a statement separator keeps the text valid SQL.
        distinct: List[str] = []
        for partition in partitions:
            query = (partition.query_definition or "").strip().rstrip(";")
            if query not in distinct:
                distinct.append(query)
        return ";\n\n".join(distinct)

    @staticmethod
    def _m_view_logic(partitions: List[AasPartition]) -> str:
        # An import table can have several query partitions (e.g. incremental
        # refresh), each a complete M expression. A single partition is emitted
        # as-is. Multiple partitions must not be concatenated — two `let ... in`
        # blocks in a row is not valid M — so they are wrapped as fields of a
        # single M record literal, which is one valid M expression that preserves
        # every partition's logic. A native SQL partition mixed in becomes an M
        # text literal so the record stays valid M.
        if len(partitions) == 1:
            return partitions[0].query_definition or ""
        fields: List[str] = []
        for idx, partition in enumerate(partitions):
            field_name = (
                partition.name or f"{constants.PARTITION_FIELD_NAME_PREFIX}{idx + 1}"
            )
            # Quote the field with #"..." so arbitrary partition names are valid
            # M identifiers; escape embedded quotes per M's "" convention.
            escaped = field_name.replace('"', '""')
            query = partition.query_definition or ""
            if partition.is_sql:
                query = '"' + query.replace('"', '""') + '"'
            fields.append(f'    #"{escaped}" = (\n{query}\n    )')
        return "[\n" + ",\n".join(fields) + "\n]"

    # Schema

    def _schema_metadata(
        self,
        model: AasTabularModel,
        table: AasTable,
        dataset_urn: str,
        dataset_urn_by_table: Dict[str, str],
    ) -> SchemaMetadataClass:
        fields: List[SchemaFieldClass] = [
            self._field_for_column(column) for column in table.columns
        ] + [self._field_for_measure(measure) for measure in table.measures]

        return SchemaMetadataClass(
            schemaName=table.name,
            platform=builder.make_data_platform_urn(self.config.platform),
            version=0,
            hash="",
            platformSchema=OtherSchemaClass(rawSchema=""),
            fields=fields,
            foreignKeys=self._foreign_keys(
                model, table, dataset_urn, dataset_urn_by_table
            )
            or None,
        )

    @staticmethod
    def _describe_with_expression(
        description: Optional[str], expression: Optional[str]
    ) -> Optional[str]:
        # A DAX/M expression is the substance of a calculated field, so it goes
        # into the description; keep any human description ahead of it.
        if not expression:
            return description
        if description:
            return f"{description}\n\n{expression}"
        return expression

    def _field_for_column(self, column: AasColumn) -> SchemaFieldClass:
        native_type = (
            constants.NATIVE_TYPE_CALCULATED_COLUMN
            if column.is_calculated
            else column.dataType
        )
        # Only calculated columns carry a DAX expression worth surfacing.
        expression = column.expression if column.is_calculated else None
        return SchemaFieldClass(
            fieldPath=column.name,
            type=SchemaFieldDataTypeClass(type=column.datahubDataType),
            nativeDataType=native_type,
            description=self._describe_with_expression(column.description, expression),
            isPartOfKey=False,
        )

    def _field_for_measure(self, measure: AasMeasure) -> SchemaFieldClass:
        # Measures have no stored data type; they evaluate to a number.
        description = self._describe_with_expression(
            measure.description, measure.expression
        )
        return SchemaFieldClass(
            fieldPath=measure.name,
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
            nativeDataType=constants.NATIVE_TYPE_MEASURE,
            description=description,
            isPartOfKey=False,
        )

    def _foreign_keys(
        self,
        model: AasTabularModel,
        table: AasTable,
        dataset_urn: str,
        dataset_urn_by_table: Dict[str, str],
    ) -> List[ForeignKeyConstraintClass]:
        constraints: List[ForeignKeyConstraintClass] = []
        for rel in model.relationships:
            if rel.from_table.lower() != table.name.lower():
                continue
            foreign_dataset = dataset_urn_by_table.get(rel.to_table.lower())
            if not foreign_dataset:
                continue
            constraints.append(
                ForeignKeyConstraintClass(
                    name=f"{rel.from_table}.{rel.from_column}->{rel.to_table}.{rel.to_column}",
                    foreignDataset=foreign_dataset,
                    sourceFields=[
                        builder.make_schema_field_urn(dataset_urn, rel.from_column)
                    ],
                    foreignFields=[
                        builder.make_schema_field_urn(foreign_dataset, rel.to_column)
                    ],
                )
            )
        return constraints

    def _map_cube_dataset(
        self,
        model: AasTabularModel,
        model_key: AasModelContainerKey,
        physical_upstreams: List[str],
    ) -> Iterable[MetadataWorkUnit]:
        yield from self._new_dataset(
            name=model.catalog,
            display_name=model.catalog,
            description=model.description,
            custom_properties=self._model_container_properties(model),
            subtypes=[DatasetSubTypes.CUBE],
            parent_container=model_key,
            schema=self._cube_schema_metadata(model),
            view_properties=(
                ViewPropertiesClass(
                    materialized=False,
                    viewLogic=model.definition,
                    viewLanguage=constants.VIEW_LANGUAGE_TMSL,
                )
                if self.config.extract_model_definition and model.definition
                else None
            ),
            upstream_lineage=(
                UpstreamLineageClass(
                    upstreams=[
                        UpstreamClass(
                            dataset=urn,
                            type=DatasetLineageTypeClass.TRANSFORMED,
                        )
                        for urn in physical_upstreams
                    ]
                )
                if physical_upstreams
                else None
            ),
        ).as_workunits()

    def _cube_schema_metadata(self, model: AasTabularModel) -> SchemaMetadataClass:
        # The cube exposes the model's visible columns as dimensions and its
        # measures as measures, qualified by table so names stay unique.
        fields: List[SchemaFieldClass] = []
        for table in self._allowed_tables(model):
            for column in table.columns:
                if not self._is_exposed(table, column.is_hidden):
                    continue
                field = self._field_for_column(column)
                field.fieldPath = f"{table.name}.{column.name}"
                fields.append(field)
            for measure in table.measures:
                hidden = not self._is_exposed(table, measure.is_hidden)
                if hidden and not self._ingest_hidden_measures:
                    continue
                field = self._field_for_measure(measure)
                field.fieldPath = f"{table.name}.{measure.name}"
                fields.append(field)
        return SchemaMetadataClass(
            schemaName=model.catalog,
            platform=builder.make_data_platform_urn(self.config.platform),
            version=0,
            hash="",
            platformSchema=OtherSchemaClass(rawSchema=""),
            fields=fields,
        )

    def _map_semantic_model(self, model: AasTabularModel) -> Iterable[MetadataWorkUnit]:
        model_urn = self._semantic_model_urn(model.catalog)
        # The key aspect is what makes the semantic model exist and be searchable;
        # without it only the info aspect lands and the entity never surfaces.
        yield MetadataChangeProposalWrapper(
            entityUrn=model_urn,
            aspect=SemanticModelUrn.from_string(model_urn).to_key_aspect(),
        ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=model_urn,
            aspect=SemanticModelInfoClass(
                name=model.catalog,
                description=model.description,
                nativeDefinition=model.definition,
                relationships=self._semantic_model_relationships(model),
            ),
        ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=model_urn, aspect=StatusClass(removed=False)
        ).as_workunit()
        yield from self._platform_instance_wus(model_urn)

    @staticmethod
    def _dax_expression(expression: str) -> MetricExpressionClass:
        # The semantic model dialect enum has no DAX symbol, so DAX is OTHER.
        return MetricExpressionClass(
            dialects=[
                DialectExpressionClass(
                    dialect=DialectClass.OTHER, expression=expression
                )
            ]
        )

    @staticmethod
    def _is_exposed(table: AasTable, is_hidden: bool) -> bool:
        # A hidden table hides every column on it, the same as flagging the
        # column itself.
        return not (table.is_hidden or is_hidden)

    def _dimension_annotations(
        self, table: AasTable, dataset_urn: str, is_primary_source: bool = True
    ) -> Iterable[MetadataWorkUnit]:
        # Every column that is not hidden is a dimension of the model. The
        # annotation is anchored on the column's schemaField entity.
        for column in table.columns:
            if not self._is_exposed(table, column.is_hidden):
                continue
            reference = column.expression or dax_column_reference(
                table.name, column.name
            )
            yield MetadataChangeProposalWrapper(
                entityUrn=builder.make_schema_field_urn(dataset_urn, column.name),
                aspect=SemanticFieldAnnotationClass(
                    type=SemanticFieldTypeClass.DIMENSION,
                    expression=self._dax_expression(reference),
                    dimension=DimensionClass(
                        isTime=isinstance(column.datahub_data_type, DateTypeClass)
                    ),
                ),
            ).as_workunit(is_primary_source=is_primary_source)
            self.report.dimensions_emitted += 1

    def _measure_upstream_datasets(
        self,
        model: AasTabularModel,
        table: AasTable,
        measure: AasMeasure,
        dataset_urn_by_table: Dict[str, str],
    ) -> List[str]:
        # The measure's own table first, then every other table its DAX reads
        # (available when column-level lineage is on, from calc dependencies).
        upstreams: List[str] = [dataset_urn_by_table[table.name.lower()]]
        for dependency in model.calc_dependencies:
            if (
                dependency.object_type.upper() != _MEASURE_OBJECT_TYPE
                or dependency.table.lower() != table.name.lower()
                or dependency.object_name.lower() != measure.name.lower()
            ):
                continue
            referenced = dataset_urn_by_table.get(dependency.referenced_table.lower())
            if referenced and referenced not in upstreams:
                upstreams.append(referenced)
        return upstreams

    def _map_metrics(
        self, model: AasTabularModel, dataset_urn_by_table: Dict[str, str]
    ) -> Iterable[MetadataWorkUnit]:
        model_urn = self._semantic_model_urn(model.catalog)
        path, model_id = self._semantic_model_path_and_id(model.catalog)
        hidden_metrics = self.config.emit_semantic_model.ingest_hidden_metrics
        seen_ids: Set[str] = set()
        for table in self._allowed_tables(model):
            if table.name.lower() not in dataset_urn_by_table:
                continue
            for measure in table.measures:
                hidden = not self._is_exposed(table, measure.is_hidden)
                if hidden and not hidden_metrics.enabled:
                    continue
                metric_id = _escape_percent(measure.name)
                if self.config.convert_urns_to_lowercase:
                    metric_id = metric_id.lower()
                # DAX measure names are unique within a model, but two names
                # that differ only by case collapse once URNs are lowercased.
                if metric_id in seen_ids:
                    self.report.warning(
                        title="Duplicate measure name",
                        message="Two measures resolve to the same metric URN; only the first is emitted.",
                        context=f"catalog={model.catalog}, measure={measure.name}",
                    )
                    continue
                seen_ids.add(metric_id)
                metric = Metric(
                    platform=self.config.platform,
                    path=f"{path}.{model_id}",
                    id=metric_id,
                    semantic_model=model_urn,
                    platform_instance=self.config.platform_instance,
                    name=measure.name,
                    description=measure.description,
                    expression=(
                        self._dax_expression(measure.expression)
                        if measure.expression
                        else None
                    ),
                    upstream_datasets=self._measure_upstream_datasets(
                        model, table, measure, dataset_urn_by_table
                    ),
                    tags=(
                        [builder.make_tag_urn(hidden_metrics.hidden_metric_tag)]
                        if hidden and hidden_metrics.tag_hidden_metrics
                        else None
                    ),
                )
                yield from metric.as_workunits()
                self.report.metrics_emitted += 1

    def _semantic_model_relationships(
        self, model: AasTabularModel
    ) -> Optional[List[SemanticModelRelationshipClass]]:
        # Join aliases must be the table names written on semanticModelProperties.
        # A relationship that names a filtered-out table is dropped so the
        # summary does not point at a dataset this run did not emit.
        alias_by_name = {t.name.lower(): t.name for t in self._allowed_tables(model)}
        relationships: List[SemanticModelRelationshipClass] = []
        for rel in model.relationships:
            if not rel.is_active:
                continue
            from_alias = alias_by_name.get(rel.from_table.lower())
            to_alias = alias_by_name.get(rel.to_table.lower())
            if not from_alias or not to_alias:
                continue
            relationships.append(
                SemanticModelRelationshipClass(
                    name=f"{from_alias}.{rel.from_column}->{to_alias}.{rel.to_column}",
                    from_=from_alias,
                    fromColumns=[rel.from_column],
                    to=to_alias,
                    toColumns=[rel.to_column],
                    cardinality=self._relationship_cardinality(rel),
                )
            )
        return relationships or None

    @staticmethod
    def _relationship_cardinality(rel: AasRelationship) -> str:
        # Most tabular relationships run many-to-one, but one-to-one and
        # many-to-many are modelled too. An unknown end pair keeps the
        # many-to-one default rather than dropping the relationship.
        return _CARDINALITY_BY_ENDS.get(
            (rel.from_cardinality, rel.to_cardinality),
            ERModelRelationshipCardinalityClass.N_ONE,
        )

    # Intra-model DAX lineage

    def _intra_model_fgl_by_dataset(
        self, model: AasTabularModel, dataset_urn_by_table: Dict[str, str]
    ) -> Dict[str, List[FineGrainedLineageClass]]:
        # Group intra-model column edges by their downstream dataset so each
        # table can fold them into its single UpstreamLineage aspect.
        by_dataset: Dict[str, List[FineGrainedLineageClass]] = {}
        fine_grained = self.lineage_extractor.extract_intra_model_lineage(
            model, dataset_urn_by_table
        )
        for edge in fine_grained:
            for downstream in edge.downstreams or []:
                dataset_urn = self._dataset_urn_of_field(downstream)
                if dataset_urn:
                    by_dataset.setdefault(dataset_urn, []).append(edge)
        return by_dataset

    @staticmethod
    def _dataset_urn_of_field(field_urn: str) -> Optional[str]:
        # SchemaFieldUrn.parent is the parent dataset URN as a string.
        try:
            return SchemaFieldUrn.from_string(field_urn).parent
        except Exception:
            return None

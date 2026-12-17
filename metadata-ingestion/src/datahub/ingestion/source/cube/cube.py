import json
import logging
from datetime import datetime
from typing import Dict, Iterable, List, Optional, Set, Union
from urllib.parse import urlparse

from requests import RequestException

from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    SourceReport,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.cube.config import CubeSourceConfig, CubeSourceReport
from datahub.ingestion.source.cube.constants import (
    CUBE_PLATFORM,
    CUBE_TYPE_TO_SCHEMA_FIELD_TYPE,
    DATA_SOURCE_TYPE_TO_PLATFORM,
    DEFAULT_DATA_SOURCE,
    TAG_DIMENSION,
    TAG_MEASURE,
    TAG_TEMPORAL,
)
from datahub.ingestion.source.cube.cube_api import CubeAPIClient
from datahub.ingestion.source.cube.cube_lineage import CubeLineageBuilder
from datahub.ingestion.source.cube.cube_semantic_model import CubeSemanticModelMapper
from datahub.ingestion.source.cube.models import (
    CloudDataSource,
    CubeEntity,
    CubeMember,
    CubeReport,
    CubeWorkbook,
)
from datahub.ingestion.source.sql.sql_utils import gen_domain_urn
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.metadata.schema_classes import (
    DomainsClass,
    GlobalTagsClass,
    GlossaryTermsClass,
    NumberTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    StringTypeClass,
    TagAssociationClass,
    ViewPropertiesClass,
    _Aspect,
)
from datahub.metadata.urns import CorpUserUrn, TagUrn
from datahub.sdk.chart import Chart
from datahub.sdk.container import Container
from datahub.sdk.dashboard import Dashboard
from datahub.sdk.dataset import Dataset
from datahub.utilities.mapping import Constants, OperationProcessor
from datahub.utilities.registries.domain_registry import DomainRegistry

logger = logging.getLogger(__name__)


class CubeDeploymentKey(ContainerKey):
    deployment: str


@platform_name("Cube", id=CUBE_PLATFORM)
@config_class(CubeSourceConfig)
@support_status(SupportStatus.ALPHA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.CONTAINERS, "Enabled by default")
@capability(SourceCapability.SCHEMA_METADATA, "Enabled by default")
@capability(SourceCapability.DESCRIPTIONS, "Enabled by default")
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
@capability(SourceCapability.DELETION_DETECTION, "Enabled via stateful ingestion")
@capability(
    SourceCapability.OWNERSHIP,
    "Enabled via `meta_mapping` against Cube `meta`.",
)
@capability(
    SourceCapability.TAGS,
    "Enabled via `meta_mapping`/`column_meta_mapping`, plus Measure/Dimension/"
    "Temporal field tags.",
)
@capability(
    SourceCapability.GLOSSARY_TERMS,
    "Enabled via `meta_mapping`/`column_meta_mapping`.",
)
@capability(
    SourceCapability.DOMAINS,
    "Enabled via the `domain` config and `meta_mapping`.",
)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Enabled by default. Includes view->cube lineage and, where available, "
    "lineage to upstream warehouse tables.",
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Enabled by default, can be disabled via `include_column_lineage`.",
)
class CubeSource(StatefulIngestionSourceBase, TestableSource):
    platform: str = CUBE_PLATFORM

    def __init__(self, config: CubeSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.config = config
        self.report: CubeSourceReport = CubeSourceReport()
        self.api_client = CubeAPIClient(config, self.report)
        self._cube_data_sources: Dict[str, Optional[str]] = {}
        self._data_source_lookup_failures: List[str] = []

        self._deployment = self._deployment_name()
        self._container_key = CubeDeploymentKey(
            platform=self.platform,
            instance=config.platform_instance,
            env=config.env,
            deployment=self._deployment,
        )

        self.meta_processor: Optional[OperationProcessor] = None
        self.column_meta_processor: Optional[OperationProcessor] = None
        if config.enable_meta_mapping:
            self.meta_processor = OperationProcessor(
                config.meta_mapping,
                config.tag_prefix,
                "SOURCE_CONTROL",
                config.strip_user_ids_from_email,
                match_nested_props=True,
            )
            self.column_meta_processor = OperationProcessor(
                config.column_meta_mapping,
                config.tag_prefix,
                "SOURCE_CONTROL",
                config.strip_user_ids_from_email,
                match_nested_props=True,
            )

        self.domain_registry: Optional[DomainRegistry] = None
        if config.domain:
            self.domain_registry = DomainRegistry(
                cached_domains=list(config.domain), graph=ctx.graph
            )

        self._sm_mapper: Optional[CubeSemanticModelMapper] = None
        self._sm_view_names: Set[str] = set()

    @classmethod
    def create(cls, config_dict: Dict, ctx: PipelineContext) -> "CubeSource":
        config = CubeSourceConfig.model_validate(config_dict)
        return cls(config, ctx)

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        test_report = TestConnectionReport()
        try:
            config = CubeSourceConfig.model_validate(config_dict)
            CubeAPIClient(config, CubeSourceReport()).test_connection()
            test_report.basic_connectivity = CapabilityReport(capable=True)
        except RequestException as e:
            test_report.basic_connectivity = CapabilityReport(
                capable=False,
                failure_reason=f"Failed to connect to Cube API: {e}",
            )
        except Exception as e:
            test_report.basic_connectivity = CapabilityReport(
                capable=False, failure_reason=str(e)
            )
        return test_report

    def get_report(self) -> SourceReport:
        return self.report

    def _deployment_name(self) -> str:
        if self.config.platform_instance:
            return self.config.platform_instance
        host = urlparse(self.config.api_url).hostname or self.config.api_url
        return host

    def _deployment_url(self) -> Optional[str]:
        if self.config.deployment_url:
            return self.config.deployment_url.rstrip("/")
        parsed = urlparse(self.config.api_url)
        if parsed.scheme and parsed.netloc:
            return f"{parsed.scheme}://{parsed.netloc}"
        return None

    def _resolve_warehouse_defaults(self) -> List[CloudDataSource]:
        # Auto-detect the warehouse platform/database from Cube Cloud data
        # sources. The list also maps non-default data sources to platforms and
        # turns on per-cube lookups, so with warehouse_platform set it is still
        # fetched unless data source resolution is off.
        if self.config.warehouse_platform and not self.config.resolve_data_sources:
            return []
        # With the platform set and no per-source settings the list is only a
        # refinement, so a token that cannot read it should not warn each run.
        data_sources = self.api_client.get_data_sources(
            warn_on_failure=not self.config.warehouse_platform
            or bool(self.config.data_source_warehouses)
        )
        self.report.data_sources_scanned = len(data_sources)
        if not data_sources or self.config.warehouse_platform:
            return data_sources
        primary = self._primary_data_source(data_sources)
        if primary.type:
            mapped = DATA_SOURCE_TYPE_TO_PLATFORM.get(primary.type.lower())
            if mapped:
                self.config.warehouse_platform = mapped
                logger.info(
                    f"Auto-detected warehouse platform '{mapped}' from Cube data "
                    f"source type '{primary.type}'."
                )
            else:
                self.report.warning(
                    title="Could not auto-detect warehouse platform",
                    message=(
                        "The Cube data source type is not mapped to a DataHub "
                        "platform, so warehouse lineage will be skipped. Set "
                        "`warehouse_platform` explicitly to enable it."
                    ),
                    context=primary.type,
                )
        else:
            self.report.warning(
                title="Could not auto-detect warehouse platform",
                message=(
                    "The Cube data source reports no type, so warehouse lineage "
                    "will be skipped. Set `warehouse_platform` explicitly to "
                    "enable it."
                ),
                context=primary.name,
            )
        if not self.config.warehouse_database and primary.database:
            self.config.warehouse_database = primary.database
        return data_sources

    @staticmethod
    def _primary_data_source(data_sources: List[CloudDataSource]) -> CloudDataSource:
        return next(
            (ds for ds in data_sources if ds.name == DEFAULT_DATA_SOURCE),
            data_sources[0],
        )

    def _resolve_cube_data_source(self, entity: CubeEntity) -> Optional[str]:
        if entity.name in self._cube_data_sources:
            return self._cube_data_sources[entity.name]
        if entity.is_hidden:
            # Cube refuses queries on private cubes, so asking would only fail.
            self.report.data_source_lookups_skipped_private += 1
            self._cube_data_sources[entity.name] = None
            return None
        # Any member compiles to the cube's data source; a visible one avoids
        # a query Cube may refuse for a private member.
        member = next((m for m in entity.members if not m.is_hidden), None) or next(
            iter(entity.members), None
        )
        data_source: Optional[str] = None
        if member is not None:
            try:
                self.report.report_api_call()
                data_source = self.api_client.get_query_data_source(entity.name, member)
            except (RequestException, ValueError) as e:
                logger.debug(f"/v1/sql lookup failed for cube {entity.name}: {e}")
        if data_source is None:
            self.report.data_source_resolution_failures += 1
            self._data_source_lookup_failures.append(entity.name)
        self._cube_data_sources[entity.name] = data_source
        return data_source

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        data_sources = self._resolve_warehouse_defaults()
        primary_data_source = (
            self._primary_data_source(data_sources).name
            if data_sources
            else DEFAULT_DATA_SOURCE
        )
        # Single-source deployments skip the per-cube /v1/sql requests.
        multiple_data_sources = len(data_sources) > 1 or any(
            name != primary_data_source for name in self.config.data_source_warehouses
        )

        container = Container(
            self._container_key,
            display_name=self._deployment,
            subtype=DatasetContainerSubTypes.CUBE_DEPLOYMENT,
            external_url=self._deployment_url(),
            extra_properties={"deployment_type": str(self.config.deployment_type)},
        )
        yield from container.as_workunits()

        lineage_builder = CubeLineageBuilder(
            config=self.config,
            ctx=self.ctx,
            warehouse_platform=self.config.warehouse_platform,
            warehouse_database=self.config.warehouse_database,
            report=self.report,
            data_sources=data_sources,
            primary_data_source=primary_data_source,
            data_source_resolver=self._resolve_cube_data_source
            if multiple_data_sources
            else None,
        )

        self.report.report_api_call()
        entities = self.api_client.get_entities()
        logger.info(f"Fetched {len(entities)} cubes/views from Cube")

        to_emit = [entity for entity in entities if self._should_emit(entity)]
        # Join metadata lives on cubes even when a cube itself is filtered out
        # of dataset emission (`include_cubes: false`).
        cubes_by_name = {
            entity.name: entity for entity in entities if not entity.is_view
        }

        if self.config.emit_semantic_model_entities:
            self._sm_mapper = CubeSemanticModelMapper(
                config=self.config,
                path=self._deployment,
                cube_dataset_urn_fn=self._dataset_urn,
                container_key=self._container_key,
                report=self.report,
            )
            # From `entities` (all fetched views), not `to_emit`: a view
            # excluded by view_pattern/include_views/include_hidden must still
            # be recognized here so a report referencing it gets an omit-and-
            # warn from _chart_input_urns, not a dangling dataset URN that
            # semantic-model mode never emits for any view.
            self._sm_view_names = {entity.name for entity in entities if entity.is_view}
            self.report.warning(
                title="Some config options do not apply in semantic-model mode",
                message=(
                    "tag_measures_and_dimensions, column_meta_mapping and "
                    "emit_member_details are not applied to semanticModel/metric "
                    "entities, and only coarse view->cube lineage is emitted for "
                    "views in this mode. include_column_lineage controls each "
                    "metric's column lineage to its logical dataset and, when a "
                    "warehouse platform is set, the cubes' warehouse column lineage."
                ),
                context="emit_semantic_model_entities=true",
            )

        for entity in to_emit:
            try:
                if entity.is_view and self._sm_mapper is not None:
                    yield from self._sm_mapper.emit(entity, cubes_by_name)
                    model_urn = self._sm_mapper.emitted_model_urns.get(entity.name)
                    if model_urn is not None:
                        yield from self._emit_entity_meta(entity, model_urn)
                else:
                    yield from self._emit_entity(entity, container, lineage_builder)
            except Exception as e:
                if entity.is_view and self._sm_mapper is not None:
                    # Ensure _chart_input_urns sees a definitive (if empty)
                    # answer for this view rather than falling back to a
                    # dataset URN that semantic-model mode never emits.
                    self._sm_mapper.view_chart_inputs.setdefault(entity.name, [])
                self.report.warning(
                    title="Failed to emit Cube entity",
                    message="Skipping this cube/view; ingestion continues.",
                    context=entity.name,
                    exc=e,
                )

        self._report_data_source_lookup_failures()
        yield from self._emit_reports_and_workbooks(container)

    def _report_data_source_lookup_failures(self) -> None:
        failed = self._data_source_lookup_failures
        if not failed:
            return
        examples = ", ".join(failed[:5])
        self.report.warning(
            title="Could not resolve Cube data sources",
            message=(
                "Cube's /v1/sql did not name a data source for these cubes, so "
                "their lineage uses the top-level warehouse settings."
            ),
            context=f"{len(failed)} cubes, e.g. {examples}",
        )

    def _should_emit(self, entity: CubeEntity) -> bool:
        self.report.report_entity_scanned(entity.name, entity.is_view)

        if entity.is_hidden and not self.config.include_hidden:
            self.report.report_entity_filtered(entity.name, entity.is_view)
            return False
        if entity.is_view and not self.config.include_views:
            return False
        if not entity.is_view and not self.config.include_cubes:
            return False

        pattern = (
            self.config.view_pattern if entity.is_view else self.config.cube_pattern
        )
        if not pattern.allowed(entity.name):
            self.report.report_entity_filtered(entity.name, entity.is_view)
            return False
        return True

    def _emit_entity(
        self,
        entity: CubeEntity,
        container: Container,
        lineage_builder: CubeLineageBuilder,
    ) -> Iterable[MetadataWorkUnit]:
        self.report.measures_scanned += len(entity.measures)
        self.report.dimensions_scanned += len(entity.dimensions)

        upstreams = lineage_builder.build(entity)
        if upstreams is not None:
            self.report.lineage_edges_emitted += len(upstreams.upstreams)
            self.report.column_lineage_edges_emitted += len(
                upstreams.fineGrainedLineages or []
            )

        dataset = Dataset(
            platform=self.platform,
            name=entity.name,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            display_name=entity.title or entity.name,
            description=entity.description,
            subtype=(
                DatasetSubTypes.SEMANTIC_MODEL
                if entity.is_view
                else DatasetSubTypes.CUBE
            ),
            custom_properties=self._custom_properties(entity),
            schema=self._build_schema_fields(entity),
            parent_container=container,
            upstreams=upstreams,
            view_definition=self._view_definition(entity),
        )
        yield from dataset.as_workunits()
        yield from self._emit_entity_meta(entity, str(dataset.urn))
        self.report.report_entity_emitted(entity.is_view)

    def _dataset_urn(self, entity_name: str) -> str:
        return make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=entity_name,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

    def _chart_input_urns(self, entity_name: str) -> List[str]:
        if self._sm_mapper is not None:
            mapped = self._sm_mapper.view_chart_inputs.get(entity_name)
            if mapped is not None:
                return mapped
            if entity_name in self._sm_view_names:
                # A view that either was filtered by view_pattern/include_views/
                # include_hidden (never reached the mapper -- a real, everyday
                # case, since _sm_view_names is sourced from all fetched views,
                # not just the post-filter list) or whose mapper crashed before
                # setdefault'ing an entry. Either way, the plain dataset URN
                # below is guaranteed dangling in this mode, so omit it instead
                # of pointing at nothing.
                self.report.warning(
                    title="No semantic-model lineage for chart input",
                    message=(
                        "This report/chart references a view that was not "
                        "mapped to semanticModel logical datasets; omitting "
                        "it from chart input lineage rather than pointing at "
                        "a dataset URN that was never emitted."
                    ),
                    context=entity_name,
                )
                return []
        return [self._dataset_urn(entity_name)]

    def _parse_timestamp(
        self, value: Optional[str], context: str
    ) -> Optional[datetime]:
        if not value:
            return None
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as e:
            self.report.warning(
                title="Could not parse Cube timestamp",
                message="last_modified will be unset for this entry.",
                context=context,
                exc=e,
            )
            return None

    def _emit_reports_and_workbooks(
        self, container: Container
    ) -> Iterable[MetadataWorkUnit]:
        # Reports (saved queries) and workbooks (collections of reports) are a
        # Cube Cloud Platform API feature. They map onto DataHub charts and
        # dashboards respectively, extending lineage down from the views/cubes.
        chart_by_report_id: Dict[int, Chart] = {}
        seen_report_ids: Set[int] = set()
        if self.config.include_reports:
            for report in self.api_client.get_reports():
                self.report.reports_scanned += 1
                seen_report_ids.add(report.id)
                if not self.config.report_pattern.allowed(report.name):
                    self.report.filtered_reports.append(report.name)
                    continue
                try:
                    chart = self._build_chart(report)
                    chart_by_report_id[report.id] = chart
                    yield from chart.as_workunits()
                    self.report.reports_emitted += 1
                except Exception as e:
                    self.report.warning(
                        title="Failed to emit Cube report",
                        message="Skipping this report; ingestion continues.",
                        context=report.name,
                        exc=e,
                    )

        if self.config.include_workbooks:
            for workbook in self.api_client.get_workbooks():
                self.report.workbooks_scanned += 1
                if not self.config.workbook_pattern.allowed(workbook.name):
                    self.report.filtered_workbooks.append(workbook.name)
                    continue
                try:
                    dashboard = self._build_dashboard(
                        workbook, chart_by_report_id, seen_report_ids, container
                    )
                    yield from dashboard.as_workunits()
                    self.report.workbooks_emitted += 1
                except Exception as e:
                    self.report.warning(
                        title="Failed to emit Cube workbook",
                        message="Skipping this workbook; ingestion continues.",
                        context=workbook.name,
                        exc=e,
                    )

    def _build_chart(self, report: CubeReport) -> Chart:
        input_datasets = list(
            dict.fromkeys(
                urn
                for entity in report.referenced_entities
                for urn in self._chart_input_urns(entity)
            )
        )
        owners = [CorpUserUrn(report.owner_email)] if report.owner_email else None
        return Chart(
            platform=self.platform,
            name=report.public_id or str(report.id),
            platform_instance=self.config.platform_instance,
            display_name=report.title or report.name,
            description=report.description,
            input_datasets=input_datasets or None,
            last_modified=self._parse_timestamp(report.updated_at, context=report.name),
            owners=owners,
            custom_properties={"report_id": str(report.id)},
        )

    def _build_dashboard(
        self,
        workbook: CubeWorkbook,
        chart_by_report_id: Dict[int, Chart],
        seen_report_ids: Set[int],
        container: Container,
    ) -> Dashboard:
        charts = []
        for report_id in workbook.report_ids:
            chart = chart_by_report_id.get(report_id)
            if chart is not None:
                charts.append(chart)
            elif self.config.include_reports and report_id not in seen_report_ids:
                # Not filtered and not a build failure (both already tracked
                # elsewhere) -- the Reports and Workbooks Platform API calls
                # disagree about which reports exist. When include_reports is
                # disabled, no report ids were ever fetched on purpose, so
                # this isn't a disagreement worth warning about.
                self.report.warning(
                    title="Cube workbook references an unknown report",
                    message=(
                        "This chart will be missing from the dashboard; the "
                        "referenced report was not returned by the Reports API."
                    ),
                    context=f"{workbook.name}: report_id={report_id}",
                )
        owners = [CorpUserUrn(workbook.owner_email)] if workbook.owner_email else None
        return Dashboard(
            platform=self.platform,
            name=str(workbook.id),
            platform_instance=self.config.platform_instance,
            display_name=workbook.title or workbook.name,
            description=workbook.description,
            charts=charts or None,
            parent_container=container,
            last_modified=self._parse_timestamp(
                workbook.updated_at, context=workbook.name
            ),
            owners=owners,
        )

    def _emit_entity_meta(
        self, entity: CubeEntity, dataset_urn: str
    ) -> Iterable[MetadataWorkUnit]:
        aspects: Dict[str, _Aspect] = {}
        if self.meta_processor is not None and entity.meta:
            aspects = self.meta_processor.process(entity.meta)

        for op in (
            Constants.ADD_OWNER_OPERATION,
            Constants.ADD_TAG_OPERATION,
            Constants.ADD_TERM_OPERATION,
            Constants.ADD_DOC_LINK_OPERATION,
        ):
            aspect = aspects.get(op)
            if aspect is not None:
                yield MetadataChangeProposalWrapper(
                    entityUrn=dataset_urn, aspect=aspect
                ).as_workunit()

        domain_urns: List[str] = []
        meta_domain = aspects.get(Constants.ADD_DOMAIN_OPERATION)
        if isinstance(meta_domain, DomainsClass):
            domain_urns.extend(meta_domain.domains)
        if self.domain_registry is not None:
            pattern_domain = gen_domain_urn(
                entity.name, self.config.domain, self.domain_registry
            )
            if pattern_domain:
                domain_urns.append(pattern_domain)
        domain_urns = list(dict.fromkeys(domain_urns))
        if domain_urns:
            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn, aspect=DomainsClass(domains=domain_urns)
            ).as_workunit()

    def _view_definition(self, entity: CubeEntity) -> Optional[ViewPropertiesClass]:
        # A cube's defining logic is its SQL (Cube Core / merged `/v1/meta`); a
        # view has no SQL, so its definition is the list of included cube members.
        if entity.sql:
            return ViewPropertiesClass(
                materialized=False,
                viewLanguage="SQL",
                viewLogic=entity.sql,
            )
        if entity.is_view:
            view_logic = entity.includes_yaml()
            if not view_logic:
                return None
            return ViewPropertiesClass(
                materialized=False,
                viewLanguage="YAML",
                viewLogic=view_logic,
            )
        return None

    def _custom_properties(self, entity: CubeEntity) -> Dict[str, str]:
        props: Dict[str, str] = {
            "type": "view" if entity.is_view else "cube",
            "measures": str(len(entity.measures)),
            "dimensions": str(len(entity.dimensions)),
        }
        if entity.is_hidden:
            props["hidden"] = "true"
        if entity.file_name:
            props["file_name"] = entity.file_name
        if entity.segment_names:
            props["segments"] = ", ".join(entity.segment_names)
        if self.config.emit_member_details:
            for join in entity.joins:
                props[f"join.{join.name}"] = join.relationship or "join"
            for hierarchy in entity.hierarchies:
                props[f"hierarchy.{hierarchy.name}"] = ", ".join(hierarchy.levels)
            for folder in entity.folders:
                props[f"folder.{folder.name}"] = ", ".join(folder.members)
            if entity.pre_aggregation_names:
                props["pre_aggregations"] = ", ".join(entity.pre_aggregation_names)
        for key, value in entity.meta.items():
            props[f"meta.{key}"] = str(value)
        return props

    def _build_schema_fields(self, entity: CubeEntity) -> List[SchemaFieldClass]:
        return [
            self._build_schema_field(member)
            for member in entity.visible_members(self.config.include_hidden)
        ]

    def _member_json_props(self, member: CubeMember) -> Optional[str]:
        if not self.config.emit_member_details:
            return None
        props: Dict[str, Union[str, List[str], bool]] = {}
        if member.format:
            props["format"] = member.format
        if member.drill_members:
            props["drillMembers"] = member.drill_members
        if member.cumulative:
            props["cumulative"] = True
        return json.dumps(props) if props else None

    def _build_schema_field(self, member: CubeMember) -> SchemaFieldClass:
        type_cls = CUBE_TYPE_TO_SCHEMA_FIELD_TYPE.get(member.data_type or "")
        if type_cls is None:
            type_cls = NumberTypeClass if member.is_measure else StringTypeClass

        if member.is_measure:
            native_type = (
                f"measure ({member.agg_type})" if member.agg_type else "measure"
            )
        else:
            native_type = member.data_type or "string"

        tags: List[TagAssociationClass] = []
        if self.config.tag_measures_and_dimensions:
            tag_name = TAG_MEASURE if member.is_measure else TAG_DIMENSION
            tags.append(TagAssociationClass(tag=TagUrn(tag_name).urn()))
            if member.is_temporal:
                tags.append(TagAssociationClass(tag=TagUrn(TAG_TEMPORAL).urn()))

        glossary_terms: Optional[GlossaryTermsClass] = None
        if self.column_meta_processor is not None and member.meta:
            col_aspects = self.column_meta_processor.process(member.meta)
            tag_aspect = col_aspects.get(Constants.ADD_TAG_OPERATION)
            if isinstance(tag_aspect, GlobalTagsClass):
                tags.extend(tag_aspect.tags)
            term_aspect = col_aspects.get(Constants.ADD_TERM_OPERATION)
            if isinstance(term_aspect, GlossaryTermsClass):
                glossary_terms = term_aspect

        return SchemaFieldClass(
            fieldPath=member.name,
            type=SchemaFieldDataTypeClass(type=type_cls()),
            nativeDataType=native_type,
            description=member.description or member.title,
            isPartOfKey=member.is_primary_key,
            globalTags=GlobalTagsClass(tags=tags) if tags else None,
            glossaryTerms=glossary_terms,
            jsonProps=self._member_json_props(member),
        )

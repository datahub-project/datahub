import logging
from typing import Dict, Iterable, List, Optional

import requests
from typing_extensions import assert_never

from datahub.cli import config_utils
from datahub.configuration.env_vars import DEFAULT_SINK_REST
from datahub.configuration.gms_url import fixup_gms_url
from datahub.emitter.mce_builder import (
    make_chart_urn,
    make_dashboard_urn,
    make_schema_field_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import add_dataset_to_container, gen_containers
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.common.subtypes import BIContainerSubTypes
from datahub.ingestion.source.grafana.constants import (
    DASHBOARD_FOLDER_NOT_INGESTED_MESSAGE,
    DASHBOARD_FOLDER_NOT_INGESTED_TITLE,
    DASHBOARD_SEARCH_ERROR_TITLE,
    DASHBOARD_SEARCH_UNEXPECTED_RESPONSE_MESSAGE,
    DASHBOARD_WITHOUT_FOLDER_ID_MESSAGE,
    DASHBOARD_WITHOUT_FOLDER_ID_TITLE,
    DASHBOARDS_SKIPPED_MESSAGE,
    DASHBOARDS_SKIPPED_TITLE,
    FOLDER_DUPLICATE_ACROSS_PAGES_MESSAGE,
    FOLDER_DUPLICATE_ACROSS_PAGES_TITLE,
    FOLDER_DUPLICATE_ACROSS_PAGES_WARNING_MESSAGE,
    FOLDER_PARENT_CONTEXT_TEMPLATE,
    FOLDER_PARENT_CYCLE_MESSAGE,
    FOLDER_PARENT_CYCLE_TITLE,
    FOLDER_PARENT_NOT_INGESTED_MESSAGE,
    FOLDER_PARENT_NOT_INGESTED_TITLE,
    FOLDER_PARENT_NOT_INGESTED_WITH_ERRORS_MESSAGE,
    FOLDER_PARENT_UID_MISMATCH_MESSAGE,
    FOLDER_PARENT_UID_MISMATCH_TITLE,
    FOLDER_STALE_PARENT_CLEANUP_SKIPPED_MESSAGE,
    FOLDER_STALE_PARENT_CLEANUP_SKIPPED_TITLE,
    FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_MESSAGE,
    FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_TITLE,
    FOLDER_STALE_PARENT_CLEAR_ERROR_MESSAGE,
    FOLDER_STALE_PARENT_CLEAR_ERROR_TITLE,
    FOLDERS_UNPARSEABLE_MESSAGE,
    FOLDERS_UNPARSEABLE_TITLE,
    GMS_SERVER_FROM_ENV_SENTINEL,
    GRAFANA_BASIC_EXTRACTION,
    GRAFANA_DASHBOARD_EXTRACTION,
    GRAFANA_FOLDER_EXTRACTION,
    GRAFANA_GENERAL_FOLDER_ID,
    GRAFANA_PANEL_EXTRACTION,
    PANEL_SKIPPED_MESSAGE,
    PANEL_SKIPPED_TITLE,
    STALE_CONTAINER_BATCH_SIZE,
    STALE_CONTAINER_DELETE_PATH_TEMPLATE,
    FolderPlacement,
    RecordedFolderPlacement,
)
from datahub.ingestion.source.grafana.entity_mcp_builder import (
    build_chart_mcps,
    build_dashboard_mcps,
    build_datasource_mcps,
)
from datahub.ingestion.source.grafana.field_utils import extract_fields_from_panel
from datahub.ingestion.source.grafana.folder_hierarchy import (
    FolderParentOutcome,
    order_folders,
)
from datahub.ingestion.source.grafana.grafana_api import GrafanaAPIClient
from datahub.ingestion.source.grafana.grafana_config import (
    GrafanaSourceConfig,
)
from datahub.ingestion.source.grafana.lineage import LineageExtractor
from datahub.ingestion.source.grafana.models import (
    Dashboard,
    DashboardContainerKey,
    Folder,
    FolderKey,
)
from datahub.ingestion.source.grafana.report import (
    GrafanaSourceReport,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.metadata.com.linkedin.pegasus2avro.common import ChangeAuditStamps
from datahub.metadata.schema_classes import (
    ContainerClass,
    DashboardInfoClass,
    InputFieldClass,
    InputFieldsClass,
    SchemaFieldClass,
    StatusClass,
)
from datahub.metadata.urns import ContainerUrn
from datahub.utilities import config_clean

logger = logging.getLogger(__name__)


@platform_name("Grafana")
@config_class(GrafanaSourceConfig)
@support_status(SupportStatus.GA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.DELETION_DETECTION, "Enabled by default")
@capability(SourceCapability.LINEAGE_COARSE, "Enabled by default")
@capability(SourceCapability.LINEAGE_FINE, "Enabled by default")
@capability(SourceCapability.OWNERSHIP, "Enabled by default")
@capability(SourceCapability.TAGS, "Enabled by default")
class GrafanaSource(StatefulIngestionSourceBase):
    """
    Source that extracts dashboards, charts, and datasources from Grafana via REST API.

    Implementation notes:
    - Uses Grafana HTTP API for metadata extraction
    - Parses SQL queries from panel targets for lineage when possible
    - Supports two modes: enhanced (requires admin token) and basic (limited permissions)
    - Uses connection_to_platform_map to map Grafana datasource UIDs to DataHub platforms
    """

    config: GrafanaSourceConfig
    report: GrafanaSourceReport

    def __init__(self, config: GrafanaSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.config = config
        self.ctx = ctx
        self.platform = config.platform
        self.platform_instance = self.config.platform_instance
        self.env = self.config.env
        self.report = GrafanaSourceReport()
        # Filled by the folder stage, read by the dashboard stage that follows it.
        self._folder_placements: Dict[str, RecordedFolderPlacement] = {}

        self.api_client = GrafanaAPIClient(
            base_url=self.config.url,
            token=self.config.service_account_token,
            verify_ssl=self.config.verify_ssl,
            page_size=self.config.page_size,
            report=self.report,
            skip_text_panels=self.config.skip_text_panels,
            folder_page_size=self.config.folder_page_size,
        )

        # Initialize lineage extractor with graph
        self.lineage_extractor = None
        if self.config.include_lineage:
            self.lineage_extractor = LineageExtractor(
                platform=self.config.platform,
                platform_instance=self.config.platform_instance,
                env=self.config.env,
                connection_to_platform_map=self.config.connection_to_platform_map,
                graph=self.ctx.graph,
                report=self.report,
                include_column_lineage=self.config.include_column_lineage,
            )

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "GrafanaSource":
        config = GrafanaSourceConfig.model_validate(config_dict)
        return cls(config, ctx)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        """Main extraction logic"""

        # Check if we should use basic mode
        if self.config.basic_mode:
            logger.info("Running in basic mode - extracting dashboard metadata only")
            yield from self._get_workunits_basic_mode()
            return

        # Enhanced mode - extract full hierarchy and details
        yield from self._get_workunits_enhanced_mode()

    def _get_workunits_basic_mode(self) -> Iterable[MetadataWorkUnit]:
        """Basic extraction mode - only dashboard metadata (backwards compatible)"""
        with self.report.new_stage(GRAFANA_BASIC_EXTRACTION):
            headers = {
                "Authorization": f"Bearer {self.config.service_account_token.get_secret_value()}",
                "Content-Type": "application/json",
            }

            try:
                response = requests.get(
                    f"{self.config.url}/api/search",
                    headers=headers,
                    verify=self.config.verify_ssl,
                )
                response.raise_for_status()
                results = response.json()
            except requests.exceptions.RequestException as e:
                self.report.failure(
                    title=DASHBOARD_SEARCH_ERROR_TITLE,
                    message="Failed to fetch dashboards in basic mode",
                    exc=e,
                )
                return
            if not isinstance(results, list):
                self.report.failure(
                    title=DASHBOARD_SEARCH_ERROR_TITLE,
                    message=DASHBOARD_SEARCH_UNEXPECTED_RESPONSE_MESSAGE,
                    context=str(results),
                )
                return

            hits = self.api_client.parse_search_hits(
                results, require_title_and_url=True
            )
            self._fail_run_if_dashboards_skipped(sum(1 for hit in hits if hit is None))
            for hit in hits:
                if hit is None:
                    continue
                assert hit.title is not None and hit.url is not None
                if not self.config.dashboard_pattern.allowed(hit.title):
                    continue

                uid = hit.uid
                title = hit.title
                full_url = f"{self.config.url}{hit.url}"

                dashboard_urn = make_dashboard_urn(
                    platform=self.platform,
                    name=uid,
                    platform_instance=self.platform_instance,
                )

                # Create basic dashboard info
                dashboard_info = DashboardInfoClass(
                    description="",
                    title=title,
                    charts=[],
                    lastModified=ChangeAuditStamps(),
                    externalUrl=full_url,
                    customProperties={
                        key: str(value)
                        for key, value in {
                            "displayName": title,
                            "id": hit.id,
                            "uid": uid,
                            "title": title,
                            "uri": hit.uri,
                            "type": hit.type,
                            "folderId": hit.folder_id,
                            "folderUid": hit.folder_uid,
                            "folderTitle": hit.folder_title,
                        }.items()
                        if value is not None
                    },
                )

                # Yield dashboard workunit
                yield MetadataChangeProposalWrapper(
                    entityUrn=dashboard_urn,
                    aspect=dashboard_info,
                ).as_workunit()

                yield MetadataChangeProposalWrapper(
                    entityUrn=dashboard_urn,
                    aspect=StatusClass(removed=False),
                ).as_workunit()

                self.report.report_dashboard_scanned()

    def _get_workunits_enhanced_mode(self) -> Iterable[MetadataWorkUnit]:
        """Enhanced extraction mode - full hierarchy, panels, and lineage"""
        # Process folders first
        with self.report.new_stage(GRAFANA_FOLDER_EXTRACTION):
            listing = self.api_client.get_folders()
            if listing.unparseable and self._removes_stale_metadata():
                # Stale-entity removal is skipped only on a failure. Without one
                # it would soft-delete the skipped folders' containers while
                # dashboards from earlier runs still point at them.
                self.report.failure(
                    title=FOLDERS_UNPARSEABLE_TITLE,
                    message=FOLDERS_UNPARSEABLE_MESSAGE,
                    context=f"{listing.unparseable} folder(s)",
                )
            for duplicate in listing.duplicate_across_pages:
                context = f"{duplicate.title} (id {duplicate.id})"
                if self._removes_stale_metadata():
                    self.report.failure(
                        title=FOLDER_DUPLICATE_ACROSS_PAGES_TITLE,
                        message=FOLDER_DUPLICATE_ACROSS_PAGES_MESSAGE,
                        context=context,
                    )
                else:
                    self.report.warning(
                        title=FOLDER_DUPLICATE_ACROSS_PAGES_TITLE,
                        message=FOLDER_DUPLICATE_ACROSS_PAGES_WARNING_MESSAGE,
                        context=context,
                    )
            has_folder_listing_errors = listing.has_errors
            hierarchy = order_folders(listing.folders, self.config.folder_pattern)
            self._folder_placements = hierarchy.placements()
            root_folder_urns: List[str] = []
            for item in hierarchy.ordered_folders:
                self._report_folder_parent_outcome(
                    item.folder,
                    item.outcome,
                    has_folder_listing_errors=has_folder_listing_errors,
                )
                self.report.report_folder_scanned()
                yield from self._process_folder(
                    item.folder, parent_folder_id=item.parent_folder_id
                )
                if item.outcome == FolderParentOutcome.ROOT:
                    root_folder_urns.append(self._folder_key(item.folder.id).as_urn())
            self._clear_stale_parent_containers(
                root_folder_urns,
                has_folder_listing_errors=has_folder_listing_errors,
            )

        # Process dashboards
        with self.report.new_stage(GRAFANA_DASHBOARD_EXTRACTION):
            dashboard_listing = self.api_client.get_dashboards()
            self._fail_run_if_dashboards_skipped(dashboard_listing.skipped)
            for dashboard in dashboard_listing.dashboards:
                if self.config.dashboard_pattern.allowed(dashboard.title):
                    self.report.report_dashboard_scanned()
                    yield from self._process_dashboard(dashboard)

    def _report_folder_parent_outcome(
        self,
        folder: Folder,
        outcome: FolderParentOutcome,
        *,
        has_folder_listing_errors: bool,
    ) -> None:
        if outcome == FolderParentOutcome.ROOT or outcome == FolderParentOutcome.NESTED:
            return
        context = FOLDER_PARENT_CONTEXT_TEMPLATE.format(
            title=folder.title,
            id=folder.id,
            parent_title=folder.folder_title or "none",
            parent_uid=folder.folder_uid or "none",
            parent_id=folder.folder_id or "none",
        )
        if outcome == FolderParentOutcome.PARENT_MISSING:
            message = (
                FOLDER_PARENT_NOT_INGESTED_WITH_ERRORS_MESSAGE
                if has_folder_listing_errors
                else FOLDER_PARENT_NOT_INGESTED_MESSAGE
            )
            self.report.warning(
                title=FOLDER_PARENT_NOT_INGESTED_TITLE,
                message=message,
                context=context,
            )
        elif outcome == FolderParentOutcome.PARENT_UID_MISMATCH:
            self.report.warning(
                title=FOLDER_PARENT_UID_MISMATCH_TITLE,
                message=FOLDER_PARENT_UID_MISMATCH_MESSAGE,
                context=context,
            )
        elif outcome == FolderParentOutcome.CYCLE_BROKEN:
            self.report.warning(
                title=FOLDER_PARENT_CYCLE_TITLE,
                message=FOLDER_PARENT_CYCLE_MESSAGE,
                context=context,
            )
        else:
            assert_never(outcome)

    def _warn_stale_parent_clear(self, context: str, exc: Exception) -> None:
        self.report.warning(
            title=FOLDER_STALE_PARENT_CLEAR_ERROR_TITLE,
            message=FOLDER_STALE_PARENT_CLEAR_ERROR_MESSAGE,
            context=context,
            exc=exc,
        )

    def _graph_matches_sink(self, graph: DataHubGraph) -> bool:
        """Return True when ctx.graph targets the same DataHub the pipeline sink writes to.

        Mirrors Pipeline.__init__'s sink/graph selection in pipeline.py:
        - When datahub_api is unset, pipeline.py derives ctx.graph from sink.to_graph(),
          which only returns a graph for datahub-rest and datahub-kafka (via its REST
          fallback pointing at the same DataHub), so graph and sink match automatically.
        - When datahub_api is set explicitly, allow cleanup only when the recipe also
          configures an explicit datahub-rest sink pointing at the same resolved server.
        """
        pipeline_config = self.ctx.pipeline_config
        if pipeline_config is None:
            return False
        if pipeline_config.datahub_api is None:
            return True

        sink = pipeline_config.sink
        if sink is None or sink.type != DEFAULT_SINK_REST:
            return False
        sink_config = sink.model_dump().get("config") or {}
        sink_server = sink_config.get("server")
        if not isinstance(sink_server, str) or not sink_server:
            return False
        if sink_server == GMS_SERVER_FROM_ENV_SENTINEL:
            env_url = config_utils.get_url_from_env()
            if not env_url:
                return False
            sink_server = env_url
        return fixup_gms_url(sink_server) == fixup_gms_url(graph._gms_server)

    def _clear_stale_parent_containers(
        self,
        root_folder_urns: List[str],
        *,
        has_folder_listing_errors: bool,
    ) -> None:
        """Delete stale GMS container aspects from top-level (ROOT) folders in this run.

        gen_containers omits the container aspect when parent_container_key is None,
        so a folder that previously had a parent container in GMS would keep pointing
        at it. Because MCP ingestion does not support non-key aspect deletes, clear
        them through GMS's OpenAPI v3 deleteAspect endpoint when stateful stale removal
        is enabled, the folder listing was complete, and ctx.graph matches the sink.
        Note: this runs during the folder extraction stage, before the run's final
        outcome is known and outside pipeline transformers.
        """
        if (
            not root_folder_urns
            or not self._removes_stale_metadata()
            or self.ctx.dry_run_mode
            or self.ctx.preview_mode
        ):
            return

        if has_folder_listing_errors:
            self.report.warning(
                title=FOLDER_STALE_PARENT_CLEANUP_SKIPPED_TITLE,
                message=FOLDER_STALE_PARENT_CLEANUP_SKIPPED_MESSAGE,
                context=f"{len(root_folder_urns)} root folder(s)",
            )
            return

        graph = self.ctx.graph
        if graph is None or not self._graph_matches_sink(graph):
            self.report.info(
                title=FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_TITLE,
                message=FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_MESSAGE,
                context=f"{len(root_folder_urns)} root folder(s)",
            )
            return

        gms_server = config_clean.remove_trailing_slashes(
            fixup_gms_url(graph._gms_server)
        )
        container_aspect = ContainerClass.ASPECT_NAME
        container_entity_type = ContainerUrn.ENTITY_TYPE
        for start in range(0, len(root_folder_urns), STALE_CONTAINER_BATCH_SIZE):
            chunk = root_folder_urns[start : start + STALE_CONTAINER_BATCH_SIZE]
            try:
                existing = graph.get_entities(
                    entity_name=container_entity_type,
                    urns=chunk,
                    aspects=[container_aspect],
                )
            except Exception as e:
                # Best-effort optional cleanup: get_entities delegates to
                # _deserialize_entities (graph/openapi.py), which can re-raise
                # AvroTypeException, AttributeError, or other deserialization errors
                # that must not fail the run before dashboards are read.
                self._warn_stale_parent_clear(
                    f"batch check for {len(chunk)} root folder(s)", e
                )
                continue

            for urn in chunk:
                if container_aspect not in existing.get(urn, {}):
                    continue
                path = STALE_CONTAINER_DELETE_PATH_TEMPLATE.format(
                    entity_type=container_entity_type,
                    urn=urn,
                    aspect=container_aspect,
                )
                try:
                    response = graph.session.delete(
                        f"{gms_server}{path}",
                        headers={"Accept": "application/json"},
                    )
                    response.raise_for_status()
                except requests.exceptions.RequestException as e:
                    self._warn_stale_parent_clear(urn, e)
                else:
                    self.report.report_stale_parent_container_cleared()
                    logger.info("Cleared stale parent container aspect for %s", urn)

    def _process_folder(
        self, folder: Folder, parent_folder_id: Optional[str] = None
    ) -> Iterable[MetadataWorkUnit]:
        """Process Grafana folder metadata"""
        yield from gen_containers(
            container_key=self._folder_key(folder.id),
            name=folder.title,
            sub_types=[BIContainerSubTypes.LOOKER_FOLDER],
            parent_container_key=(
                self._folder_key(parent_folder_id)
                if parent_folder_id is not None
                else None
            ),
            description=folder.description,
        )

    def _fail_run_if_dashboards_skipped(self, skipped: int) -> None:
        # Stale-entity removal is skipped only on a failure. Without one it
        # would soft-delete dashboards that were skipped only because Grafana
        # returned them in a shape that could not be read.
        if skipped and self._removes_stale_metadata():
            self.report.failure(
                title=DASHBOARDS_SKIPPED_TITLE,
                message=DASHBOARDS_SKIPPED_MESSAGE,
                context=f"{skipped} dashboard(s)",
            )

    def _process_dashboard(self, dashboard: Dashboard) -> Iterable[MetadataWorkUnit]:
        """Process dashboard and its panels"""
        chart_urns = []

        for skipped_panel in dashboard.skipped_panels:
            self.report.report_panel_parsing_warning()
            self.report.warning(
                title=PANEL_SKIPPED_TITLE,
                message=PANEL_SKIPPED_MESSAGE,
                context=f"{dashboard.title} (uid {dashboard.uid}): {skipped_panel}",
            )

        dashboard_container_key = self._dashboard_container_key(dashboard)

        # Generate dashboard container first
        yield from gen_containers(
            container_key=dashboard_container_key,
            name=dashboard.title,
            sub_types=[BIContainerSubTypes.GRAFANA_DASHBOARD],
            description=dashboard.description,
        )

        yield from self._add_dashboard_to_folder(dashboard, dashboard_container_key)

        # Process panels and create per-panel datasets
        yield from build_datasource_mcps(
            dashboard=dashboard,
            dashboard_container_key=dashboard_container_key,
            platform=self.config.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            connection_to_platform_map=self.config.connection_to_platform_map,
            graph=self.ctx.graph,
            report=self.report,
            config=self.config,
            lineage_extractor=self.lineage_extractor,
            logger=logger,
            add_dataset_to_container_fn=add_dataset_to_container,
        )

        # Process panels and create charts
        with self.report.new_stage(GRAFANA_PANEL_EXTRACTION):
            for panel in dashboard.panels:
                self.report.report_chart_scanned()

                dataset_urn, chart_urn, chart_mcps = build_chart_mcps(
                    panel=panel,
                    dashboard=dashboard,
                    platform=self.config.platform,
                    platform_instance=self.config.platform_instance,
                    env=self.config.env,
                    base_url=self.config.url,
                    ingest_tags=self.config.ingest_tags,
                )
                chart_urns.append(chart_urn)

                for mcp in chart_mcps:
                    yield mcp.as_workunit()

                # Add chart to dashboard container
                chart_urn = make_chart_urn(
                    self.platform,
                    f"{dashboard.uid}.{panel.id}",
                    self.platform_instance,
                )
                if dataset_urn:
                    input_fields = extract_fields_from_panel(
                        panel,
                        self.config.connection_to_platform_map,
                        self.ctx.graph,
                        self.report,
                    )
                    if input_fields:
                        yield from self._add_input_fields_to_chart(
                            chart_urn=chart_urn,
                            dataset_urn=dataset_urn,
                            input_fields=input_fields,
                        )

                yield from add_dataset_to_container(
                    container_key=dashboard_container_key,
                    dataset_urn=chart_urn,
                )

        # Create dashboard MCPs
        dashboard_urn, dashboard_mcps = build_dashboard_mcps(
            dashboard=dashboard,
            platform=self.config.platform,
            platform_instance=self.config.platform_instance,
            chart_urns=chart_urns,
            base_url=self.config.url,
            ingest_owners=self.config.ingest_owners,
            remove_email_suffix=self.config.remove_email_suffix,
            ingest_tags=self.config.ingest_tags,
        )

        # Add each dashboard MCP as a work unit
        for mcp in dashboard_mcps:
            yield mcp.as_workunit()

        # Add dashboard entity to its container
        yield from add_dataset_to_container(
            container_key=dashboard_container_key,
            dataset_urn=dashboard_urn,
        )

    def _folder_key(self, folder_id: str) -> FolderKey:
        return FolderKey(
            platform=self.config.platform,
            instance=self.config.platform_instance,
            folder_id=folder_id,
        )

    def _dashboard_container_key(self, dashboard: Dashboard) -> DashboardContainerKey:
        return DashboardContainerKey(
            platform=self.config.platform,
            instance=self.config.platform_instance,
            dashboard_id=dashboard.uid,
            folder_id=dashboard.folder_id,
        )

    def _add_dashboard_to_folder(
        self, dashboard: Dashboard, dashboard_container_key: DashboardContainerKey
    ) -> Iterable[MetadataWorkUnit]:
        """Place the dashboard in its folder, but only if that folder's container
        was emitted this run, so the dashboard never points at a missing parent."""
        folder_id = dashboard.folder_id
        if folder_id is None:
            self.report.report_dashboard_without_folder_id()
            self.report.warning(
                title=DASHBOARD_WITHOUT_FOLDER_ID_TITLE,
                message=DASHBOARD_WITHOUT_FOLDER_ID_MESSAGE,
                context=f"{dashboard.title} (uid {dashboard.uid})",
            )
            return

        placement = self._folder_placement(folder_id)
        if placement == FolderPlacement.PLACED:
            yield from add_dataset_to_container(
                container_key=self._folder_key(folder_id),
                dataset_urn=dashboard_container_key.as_urn(),
            )
        elif placement == FolderPlacement.GENERAL:
            pass
        elif placement == FolderPlacement.FILTERED:
            self.report.report_dashboard_in_filtered_folder()
        elif placement == FolderPlacement.NOT_INGESTED:
            self.report.report_dashboard_without_folder_container()
            self.report.warning(
                title=DASHBOARD_FOLDER_NOT_INGESTED_TITLE,
                message=DASHBOARD_FOLDER_NOT_INGESTED_MESSAGE,
                context=f"{dashboard.title} (uid {dashboard.uid}, folder id {folder_id})",
            )
        else:
            assert_never(placement)

    def _folder_placement(self, folder_id: str) -> FolderPlacement:
        if folder_id == GRAFANA_GENERAL_FOLDER_ID:
            return FolderPlacement.GENERAL
        return self._folder_placements.get(folder_id, FolderPlacement.NOT_INGESTED)

    def _removes_stale_metadata(self) -> bool:
        stateful = self.config.stateful_ingestion
        return (
            stateful is not None and stateful.enabled and stateful.remove_stale_metadata
        )

    def _add_input_fields_to_chart(
        self, chart_urn: str, dataset_urn: str, input_fields: List[SchemaFieldClass]
    ) -> Iterable[MetadataWorkUnit]:
        """Add input fields aspect to chart"""
        if not input_fields:
            return

        yield MetadataChangeProposalWrapper(
            entityUrn=chart_urn,
            aspect=InputFieldsClass(
                fields=[
                    InputFieldClass(
                        schemaField=field,
                        schemaFieldUrn=make_schema_field_urn(
                            dataset_urn, field.fieldPath
                        ),
                    )
                    for field in input_fields
                ]
            ),
        ).as_workunit()

    def get_report(self) -> GrafanaSourceReport:
        return self.report

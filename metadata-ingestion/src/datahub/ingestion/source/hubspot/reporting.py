from typing import Iterable, List, Optional, Set

from datahub.emitter.mce_builder import make_tag_urn
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import BIAssetSubTypes
from datahub.ingestion.source.hubspot.constants import (
    PLATFORM,
    UI_DASHBOARD_URL,
    HubSpotFolder,
)
from datahub.ingestion.source.hubspot.context import HubSpotRunContext
from datahub.ingestion.source.hubspot.models import (
    Dashboard as HubSpotDashboard,
    DashboardCustomProperties,
    Report,
    ReportCustomProperties,
    ReportingTag,
)
from datahub.sdk.chart import Chart
from datahub.sdk.dashboard import Dashboard


def _tag_urns(tags: List[ReportingTag]) -> Optional[List[str]]:
    names = {tag.name.strip() for tag in tags}
    return sorted(make_tag_urn(name) for name in names if name) or None


class ReportingExtractor:
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from self.ctx.folder_container(HubSpotFolder.REPORTS).as_workunits()
        ctx = self.ctx
        emitted_reports: Set[str] = set()
        for report in ctx.client.get_reports():
            ctx.report.num_reports_scanned += 1
            if not ctx.config.report_pattern.allowed(report.name):
                ctx.report.report_report_filtered(report.name)
                continue
            yield from self._chart(report).as_workunits()
            emitted_reports.add(report.id)
        for dashboard in ctx.client.get_dashboards():
            ctx.report.num_dashboards_scanned += 1
            if not ctx.config.dashboard_pattern.allowed(dashboard.name):
                ctx.report.report_dashboard_filtered(dashboard.name)
                continue
            yield from self._dashboard(dashboard, emitted_reports).as_workunits()

    def _chart(self, report: Report) -> Chart:
        ctx = self.ctx
        return Chart(
            parent_container=self.ctx.folder(HubSpotFolder.REPORTS),
            name=report.id,
            platform=PLATFORM,
            platform_instance=ctx.config.platform_instance,
            display_name=report.name,
            description=report.description,
            custom_properties=ReportCustomProperties(report_id=report.id).as_dict(),
            created_at=report.created_at,
            last_modified=report.updated_at,
            subtype=BIAssetSubTypes.REPORT,
            owners=ctx.owners([report.owner_user_id, report.created_by_user_id]),
            tags=_tag_urns(report.tags),
        )

    def _dashboard(
        self, dashboard: HubSpotDashboard, emitted_reports: Set[str]
    ) -> Dashboard:
        ctx = self.ctx
        chart_urns: Set[str] = set()
        for widget in dashboard.widgets:
            if widget.report_id is None:
                # Text and image widgets show no report.
                ctx.report.num_dashboard_widgets_without_report += 1
            elif widget.report_id in emitted_reports:
                chart_urns.add(ctx.urns.chart(widget.report_id))
        return Dashboard(
            parent_container=self.ctx.folder(HubSpotFolder.REPORTS),
            name=dashboard.id,
            platform=PLATFORM,
            platform_instance=ctx.config.platform_instance,
            display_name=dashboard.name,
            description=dashboard.description,
            dashboard_url=ctx.ui_url(UI_DASHBOARD_URL, dashboard_id=dashboard.id),
            custom_properties=DashboardCustomProperties(
                dashboard_id=dashboard.id
            ).as_dict(),
            created_at=dashboard.created_at,
            last_modified=dashboard.updated_at,
            subtype=BIAssetSubTypes.DASHBOARD,
            owners=ctx.owners([dashboard.owner_user_id, dashboard.created_by_user_id]),
            tags=_tag_urns(dashboard.tags),
            charts=sorted(chart_urns),
        )

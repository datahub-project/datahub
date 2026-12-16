from __future__ import annotations

from datetime import datetime
from typing import Dict, List, Optional, Sequence, Type, Union

from deprecated.sphinx import deprecated
from typing_extensions import Self

import datahub.metadata.schema_classes as models
from datahub.metadata.urns import ChartUrn, DashboardUrn, DatasetUrn, Urn
from datahub.sdk._shared import (
    ActorUrnOrStr,
    ChangeAuditStampsMixin,
    ChartUrnOrStr,
    DashboardUrnOrStr,
    DataPlatformInstanceUrnOrStr,
    DataPlatformUrnOrStr,
    DatasetUrnOrStr,
    DomainInputType,
    HasContainer,
    HasDomain,
    HasInstitutionalMemory,
    HasOwnership,
    HasPlatformInstance,
    HasSubtype,
    HasTags,
    HasTerms,
    LinksInputType,
    OwnersInputType,
    ParentContainerInputType,
    TagsInputType,
    TermsInputType,
    parse_dataset_urn_input,
)
from datahub.sdk._upstream_metrics import HasUpstreamMetrics, UpstreamMetricsInputType
from datahub.sdk._utils import is_dataset_urn, replace_edges
from datahub.sdk.chart import Chart
from datahub.sdk.dataset import Dataset
from datahub.sdk.entity import Entity, ExtraAspectsType
from datahub.utilities.sentinels import Unset, unset


def _merged_urn_strs(
    edges: Optional[List[models.EdgeClass]], legacy: Optional[List[str]]
) -> List[str]:
    """URNs from an edge list, then from its deprecated plain-URN list.

    De-duplicated in order and left unparsed, so a stored URN that does not
    parse cannot break a write. The server treats both lists as lineage.
    """
    urns = [edge.destinationUrn for edge in edges or []]
    urns.extend(legacy or [])
    return list(dict.fromkeys(urns))


class Dashboard(
    ChangeAuditStampsMixin,
    HasPlatformInstance,
    HasSubtype,
    HasOwnership,
    HasContainer,
    HasInstitutionalMemory,
    HasTags,
    HasTerms,
    HasDomain,
    HasUpstreamMetrics,
    Entity,
):
    """Represents a dashboard in DataHub."""

    __slots__ = ()

    @classmethod
    def get_urn_type(cls) -> Type[DashboardUrn]:
        """Get the URN type for dashboards.
        Returns:
            The DashboardUrn class.
        """
        return DashboardUrn

    def __init__(
        self,
        *,
        # Identity.
        name: str,
        platform: DataPlatformUrnOrStr,
        display_name: Optional[str] = None,
        platform_instance: Optional[DataPlatformInstanceUrnOrStr] = None,
        # Dashboard properties.
        description: Optional[str] = None,
        external_url: Optional[str] = None,
        dashboard_url: Optional[str] = None,
        custom_properties: Optional[Dict[str, str]] = None,
        last_modified: Optional[datetime] = None,
        last_modified_by: Optional[ActorUrnOrStr] = None,
        created_at: Optional[datetime] = None,
        created_by: Optional[ActorUrnOrStr] = None,
        deleted_on: Optional[datetime] = None,
        deleted_by: Optional[ActorUrnOrStr] = None,
        last_refreshed: Optional[datetime] = None,
        input_datasets: Optional[Sequence[Union[DatasetUrnOrStr, Dataset]]] = None,
        upstream_metrics: Optional[UpstreamMetricsInputType] = None,
        charts: Optional[Sequence[Union[ChartUrnOrStr, Chart]]] = None,
        dashboards: Optional[Sequence[Union[DashboardUrnOrStr, Dashboard]]] = None,
        # Standard aspects.
        parent_container: ParentContainerInputType | Unset = unset,
        subtype: Optional[str] = None,
        owners: Optional[OwnersInputType] = None,
        links: Optional[LinksInputType] = None,
        tags: Optional[TagsInputType] = None,
        terms: Optional[TermsInputType] = None,
        domain: Optional[DomainInputType] = None,
        extra_aspects: ExtraAspectsType = None,
    ):
        """Initialize a new Dashboard instance."""
        urn = DashboardUrn.create_from_ids(
            platform=str(platform),
            name=name,
            platform_instance=str(platform_instance) if platform_instance else None,
        )
        super().__init__(urn)
        self._set_extra_aspects(extra_aspects)

        self._set_platform_instance(platform, platform_instance)
        self._ensure_dashboard_props(display_name=display_name)

        self._init_dashboard_properties(
            description,
            display_name,
            external_url,
            dashboard_url,
            custom_properties,
            last_modified,
            last_modified_by,
            created_at,
            created_by,
            last_refreshed,
            deleted_on,
            deleted_by,
            input_datasets,
            charts,
            dashboards,
        )
        self._init_standard_aspects(
            parent_container, subtype, owners, links, tags, terms, domain
        )
        if upstream_metrics is not None:
            self.set_upstream_metrics(upstream_metrics)

    def _init_dashboard_properties(
        self,
        description: Optional[str],
        display_name: Optional[str],
        external_url: Optional[str],
        dashboard_url: Optional[str],
        custom_properties: Optional[Dict[str, str]],
        last_modified: Optional[datetime],
        last_modified_by: Optional[ActorUrnOrStr],
        created_at: Optional[datetime],
        created_by: Optional[ActorUrnOrStr],
        last_refreshed: Optional[datetime],
        deleted_on: Optional[datetime],
        deleted_by: Optional[ActorUrnOrStr],
        input_datasets: Optional[Sequence[Union[DatasetUrnOrStr, Dataset]]],
        charts: Optional[Sequence[Union[ChartUrnOrStr, Chart]]],
        dashboards: Optional[Sequence[Union[DashboardUrnOrStr, Dashboard]]],
    ) -> None:
        """Initialize dashboard-specific properties."""
        if description is not None:
            self.set_description(description)
        if display_name is not None:
            self.set_display_name(display_name)
        if external_url is not None:
            self.set_external_url(external_url)
        if dashboard_url is not None:
            self.set_dashboard_url(dashboard_url)
        if custom_properties is not None:
            self.set_custom_properties(custom_properties)
        if last_modified is not None:
            self.set_last_modified(last_modified)
        if last_modified_by is not None:
            self.set_last_modified_by(last_modified_by)
        if created_at is not None:
            self.set_created_at(created_at)
        if created_by is not None:
            self.set_created_by(created_by)
        if deleted_on is not None:
            self.set_deleted_on(deleted_on)
        if deleted_by is not None:
            self.set_deleted_by(deleted_by)
        if last_refreshed is not None:
            self.set_last_refreshed(last_refreshed)
        if input_datasets is not None:
            self.set_input_datasets(input_datasets)
        if charts is not None:
            self.set_charts(charts)
        if dashboards is not None:
            self.set_dashboards(dashboards)

    def _init_standard_aspects(
        self,
        parent_container: ParentContainerInputType | Unset,
        subtype: Optional[str],
        owners: Optional[OwnersInputType],
        links: Optional[LinksInputType],
        tags: Optional[TagsInputType],
        terms: Optional[TermsInputType],
        domain: Optional[DomainInputType],
    ) -> None:
        """Initialize standard aspects."""
        if parent_container is not unset:
            self._set_container(parent_container)
        if subtype is not None:
            self.set_subtype(subtype)
        if owners is not None:
            self.set_owners(owners)
        if links is not None:
            self.set_links(links)
        if tags is not None:
            self.set_tags(tags)
        if terms is not None:
            self.set_terms(terms)
        if domain is not None:
            self.set_domain(domain)

    @classmethod
    def _new_from_graph(cls, urn: Urn, current_aspects: models.AspectBag) -> Self:
        assert isinstance(urn, DashboardUrn)
        entity = cls(
            platform=urn.dashboard_tool,
            name=urn.dashboard_id,
        )
        return entity._init_from_graph(current_aspects)

    @property
    def urn(self) -> DashboardUrn:
        assert isinstance(self._urn, DashboardUrn)
        return self._urn

    def _ensure_dashboard_props(
        self, display_name: Optional[str] = None
    ) -> models.DashboardInfoClass:
        """Get the dashboard properties safely."""
        return self._setdefault_aspect(
            models.DashboardInfoClass(
                title=display_name or self.urn.dashboard_id,
                description="",
                lastModified=models.ChangeAuditStampsClass(),
                customProperties={},
                dashboards=[],
            )
        )

    def _get_audit_stamps(self) -> models.ChangeAuditStampsClass:
        """Get the audit stamps from the dashboard properties."""
        return self._ensure_dashboard_props().lastModified

    def _set_audit_stamps(self, audit_stamps: models.ChangeAuditStampsClass) -> None:
        """Set the audit stamps on the dashboard properties."""
        self._ensure_dashboard_props().lastModified = audit_stamps

    @property
    def name(self) -> str:
        """Get the name of the dashboard."""
        return self.urn.dashboard_id

    @property
    @deprecated("Use display_name instead", version="1.2.0.7")
    def title(self) -> str:
        """Get the display name of the dashboard."""
        return self.display_name

    @deprecated("Use set_display_name instead", version="1.2.0.7")
    def set_title(self, title: str) -> None:
        """Set the display name of the dashboard."""
        self.set_display_name(title)

    @property
    def description(self) -> Optional[str]:
        """Get the description of the dashboard."""
        # Because description is a required field, we treat "" as None.
        return self._ensure_dashboard_props().description or None

    def set_description(self, description: str) -> None:
        """Set the description of the dashboard."""
        self._ensure_dashboard_props().description = description

    @property
    def display_name(self) -> str:
        """Get the display name of the dashboard."""
        return self._ensure_dashboard_props().title

    def set_display_name(self, display_name: str) -> None:
        """Set the display name of the dashboard."""
        self._ensure_dashboard_props().title = display_name

    @property
    def external_url(self) -> Optional[str]:
        """Get the external URL of the dashboard."""
        return self._ensure_dashboard_props().externalUrl

    def set_external_url(self, external_url: str) -> None:
        """Set the external URL of the dashboard."""
        self._ensure_dashboard_props().externalUrl = external_url

    @property
    def dashboard_url(self) -> Optional[str]:
        """Get the dashboard URL."""
        return self._ensure_dashboard_props().dashboardUrl

    def set_dashboard_url(self, dashboard_url: str) -> None:
        """Set the dashboard URL."""
        self._ensure_dashboard_props().dashboardUrl = dashboard_url

    @property
    def custom_properties(self) -> Dict[str, str]:
        """Get the custom properties of the dashboard."""
        props = self._ensure_dashboard_props()
        return props.customProperties or {}

    def set_custom_properties(self, custom_properties: Dict[str, str]) -> None:
        """Set the custom properties of the dashboard."""
        self._ensure_dashboard_props().customProperties = custom_properties

    @property
    def last_refreshed(self) -> Optional[datetime]:
        """Get the last refresh timestamp of the dashboard."""
        props = self._ensure_dashboard_props()
        return (
            datetime.fromtimestamp(props.lastRefreshed)
            if props.lastRefreshed is not None
            else None
        )

    def set_last_refreshed(self, last_refreshed: datetime) -> None:
        """Set the last refresh timestamp of the dashboard."""
        self._ensure_dashboard_props().lastRefreshed = int(last_refreshed.timestamp())

    @property
    def input_datasets(self) -> List[DatasetUrn]:
        """Get the input datasets of the dashboard.

        Read from ``datasetEdges``, then from the deprecated ``datasets``
        field for datasets not already listed.
        """
        return [DatasetUrn.from_string(urn) for urn in self._input_dataset_urn_strs()]

    def _input_dataset_urn_strs(self) -> List[str]:
        props = self._ensure_dashboard_props()
        # `datasets` is typed array[Urn], not array[DatasetUrn], so an older
        # emitter could have stored another entity type there. Keep those out of
        # reads and out of `datasetEdges`; the next write drops them with the field.
        legacy = [urn for urn in props.datasets or [] if is_dataset_urn(urn)]
        return _merged_urn_strs(props.datasetEdges, legacy)

    def _set_input_dataset_urns(self, urns: Sequence[str]) -> None:
        props = self._ensure_dashboard_props()
        props.datasetEdges = replace_edges(props.datasetEdges, urns)
        # Clear the deprecated field so it cannot keep lineage to datasets
        # that were removed: the server indexes both fields as Consumes.
        props.datasets = []

    def set_input_datasets(
        self, input_datasets: Sequence[Union[DatasetUrnOrStr, Dataset]]
    ) -> None:
        """Set the input datasets of the dashboard."""
        # Parse every input before touching the aspect, so a rejected input
        # leaves the dashboard unchanged.
        urns = [
            str(
                dataset.urn
                if isinstance(dataset, Dataset)
                else parse_dataset_urn_input(dataset, input_name="input_datasets")
            )
            for dataset in input_datasets
        ]
        self._set_input_dataset_urns(urns)

    def add_input_dataset(self, input_dataset: Union[DatasetUrnOrStr, Dataset]) -> None:
        """Add an input dataset to the dashboard."""
        if isinstance(input_dataset, Dataset):
            input_dataset_urn = input_dataset.urn
        else:
            input_dataset_urn = parse_dataset_urn_input(
                input_dataset, input_name="input_datasets"
            )
        self._set_input_dataset_urns(
            [*self._input_dataset_urn_strs(), str(input_dataset_urn)]
        )

    def remove_input_dataset(
        self, input_dataset: Union[DatasetUrnOrStr, Dataset]
    ) -> None:
        """Remove an input dataset from the dashboard."""
        if isinstance(input_dataset, Dataset):
            input_dataset_urn = input_dataset.urn
        else:
            input_dataset_urn = parse_dataset_urn_input(
                input_dataset, input_name="input_datasets"
            )
        current = self._input_dataset_urn_strs()
        if str(input_dataset_urn) in current:
            self._set_input_dataset_urns(
                [urn for urn in current if urn != str(input_dataset_urn)]
            )

    @property
    def charts(self) -> List[ChartUrn]:
        """Get the charts of the dashboard.

        Read from ``chartEdges``, then from the deprecated ``charts`` field
        for charts not already listed.
        """
        return [ChartUrn.from_string(urn) for urn in self._chart_urn_strs()]

    def _chart_urn_strs(self) -> List[str]:
        props = self._ensure_dashboard_props()
        return _merged_urn_strs(props.chartEdges, props.charts)

    def _set_chart_urns(self, urns: Sequence[str]) -> None:
        props = self._ensure_dashboard_props()
        props.chartEdges = replace_edges(props.chartEdges, urns)
        # Clear the deprecated field, as for datasets above.
        props.charts = []

    def set_charts(self, charts: Sequence[Union[ChartUrnOrStr, Chart]]) -> None:
        """Set the charts of the dashboard, replacing any existing ones."""
        # Parse every input before touching the aspect, so a rejected input
        # leaves the dashboard unchanged.
        urns = [
            str(chart.urn if isinstance(chart, Chart) else ChartUrn.from_string(chart))
            for chart in charts
        ]
        self._set_chart_urns(urns)

    def add_chart(self, chart: Union[ChartUrnOrStr, Chart]) -> None:
        """Add a chart to the dashboard."""
        if isinstance(chart, Chart):
            chart_urn = chart.urn
        else:
            chart_urn = ChartUrn.from_string(chart)
        self._set_chart_urns([*self._chart_urn_strs(), str(chart_urn)])

    def remove_chart(self, chart: Union[ChartUrnOrStr, Chart]) -> None:
        """Remove a chart from the dashboard."""
        if isinstance(chart, Chart):
            chart_urn = chart.urn
        else:
            chart_urn = ChartUrn.from_string(chart)
        current = self._chart_urn_strs()
        if str(chart_urn) in current:
            self._set_chart_urns([urn for urn in current if urn != str(chart_urn)])

    @property
    def dashboards(self) -> List[DashboardUrn]:
        """Get the dashboards of the dashboard."""
        props = self._ensure_dashboard_props()
        return [
            DashboardUrn.from_string(dashboard.destinationUrn)
            for dashboard in (props.dashboards or [])
        ]

    def set_dashboards(
        self, dashboards: Sequence[Union[DashboardUrnOrStr, Dashboard]]
    ) -> None:
        """Set the dashboards of the dashboard, replacing any existing ones."""
        urns = [
            str(
                dashboard.urn
                if isinstance(dashboard, Dashboard)
                else DashboardUrn.from_string(dashboard)
            )
            for dashboard in dashboards
        ]
        props = self._ensure_dashboard_props()
        props.dashboards = replace_edges(props.dashboards, urns)

    def add_dashboard(self, dashboard: Union[DashboardUrnOrStr, Dashboard]) -> None:
        """Add a dashboard to the dashboard."""
        if isinstance(dashboard, Dashboard):
            dashboard_urn = dashboard.urn
        else:
            dashboard_urn = DashboardUrn.from_string(dashboard)
        props = self._ensure_dashboard_props()
        dashboards = props.dashboards or []
        existing_urns = [dashboard.destinationUrn for dashboard in dashboards]
        if str(dashboard_urn) not in existing_urns:
            dashboards.append(models.EdgeClass(destinationUrn=str(dashboard_urn)))

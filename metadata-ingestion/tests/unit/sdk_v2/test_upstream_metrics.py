from typing import Dict, List, Union

import pytest

import datahub.metadata.schema_classes as models
from datahub.errors import InvalidUpstreamUrnError
from datahub.metadata.urns import MetricUrn
from datahub.sdk.chart import Chart
from datahub.sdk.dashboard import Dashboard
from datahub.sdk.dataset import Dataset, UpstreamLineageInputType
from datahub.sdk.metric import Metric
from datahub.utilities.urns.error import InvalidUrnError

_SM = "urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)"
METRIC_A = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,revenue)"
METRIC_B = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,orders)"
DATASET = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders,PROD)"

Consumer = Union[Chart, Dashboard, Dataset]


def _consumers() -> List[Consumer]:
    return [
        Chart(platform="looker", name="revenue_chart"),
        Dashboard(platform="looker", name="revenue_dashboard"),
        Dataset(platform="snowflake", name="analytics.revenue_report"),
    ]


def _emitted(entity: Consumer) -> Dict[str, object]:
    return {mcp.aspectName or "": mcp.aspect for mcp in entity.as_mcps()}


def _metric_urns(entity: Consumer) -> List[str]:
    aspect = _emitted(entity)["upstreamMetrics"]
    assert isinstance(aspect, models.UpstreamMetricsClass)
    return [edge.destinationUrn for edge in aspect.metrics]


@pytest.mark.parametrize("entity", _consumers(), ids=lambda e: e.urn.entity_type)
def test_omitted_upstream_metrics_are_not_emitted(entity: Consumer) -> None:
    # Not sending the aspect leaves the server's edges untouched on upsert.
    assert "upstreamMetrics" not in _emitted(entity)
    # Unset reads as None, so it can be told apart from an explicit clear.
    assert entity.upstream_metrics is None


@pytest.mark.parametrize("entity", _consumers(), ids=lambda e: e.urn.entity_type)
def test_set_replaces_and_empty_list_clears(entity: Consumer) -> None:
    entity.set_upstream_metrics([METRIC_A])
    entity.set_upstream_metrics([METRIC_B, METRIC_B])
    assert _metric_urns(entity) == [METRIC_B]

    entity.set_upstream_metrics([])
    assert _metric_urns(entity) == []
    assert entity.upstream_metrics == []


def test_constructor_accepts_urns_strings_and_metrics() -> None:
    metric = Metric(
        platform="snowflake", path="analytics", id="revenue", semantic_model=_SM
    )
    chart = Chart(
        platform="looker",
        name="revenue_chart",
        upstream_metrics=[metric, MetricUrn.from_string(METRIC_B)],
    )
    dashboard = Dashboard(
        platform="looker", name="revenue_dashboard", upstream_metrics=[METRIC_A]
    )
    dataset = Dataset(
        platform="snowflake", name="analytics.revenue_report", upstream_metrics=[]
    )
    assert _metric_urns(chart) == [METRIC_A, METRIC_B]
    assert _metric_urns(dashboard) == [METRIC_A]
    assert _metric_urns(dataset) == []


def test_add_and_remove_upstream_metric() -> None:
    chart = Chart(platform="looker", name="revenue_chart")
    chart.add_upstream_metric(METRIC_A)
    chart.add_upstream_metric(METRIC_A)
    chart.add_upstream_metric(METRIC_B)
    assert chart.upstream_metrics == [
        MetricUrn.from_string(METRIC_A),
        MetricUrn.from_string(METRIC_B),
    ]

    chart.remove_upstream_metric(METRIC_A)
    assert _metric_urns(chart) == [METRIC_B]


def test_remove_without_local_aspect_does_not_emit_empty_snapshot() -> None:
    chart = Chart(platform="looker", name="revenue_chart")
    chart.remove_upstream_metric(METRIC_A)
    # An empty aspect would clear every server-side edge on upsert.
    assert "upstreamMetrics" not in _emitted(chart)


def test_remove_drops_duplicate_edges() -> None:
    # A graph-hydrated aspect can carry duplicate edges.
    chart = Chart(platform="looker", name="revenue_chart")
    chart._set_aspect(
        models.UpstreamMetricsClass(
            metrics=[
                models.EdgeClass(destinationUrn=METRIC_A),
                models.EdgeClass(destinationUrn=METRIC_A),
                models.EdgeClass(destinationUrn=METRIC_B),
            ]
        )
    )
    chart.remove_upstream_metric(METRIC_A)
    assert _metric_urns(chart) == [METRIC_B]


@pytest.mark.parametrize("entity", _consumers(), ids=lambda e: e.urn.entity_type)
def test_set_keeps_existing_edge_metadata(entity: Consumer) -> None:
    stamp = models.AuditStampClass(time=5, actor="urn:li:corpuser:ingestion")
    entity._set_aspect(
        models.UpstreamMetricsClass(
            metrics=[models.EdgeClass(destinationUrn=METRIC_A, created=stamp)]
        )
    )
    entity.set_upstream_metrics([METRIC_A, METRIC_B])

    aspect = _emitted(entity)["upstreamMetrics"]
    assert isinstance(aspect, models.UpstreamMetricsClass)
    assert [e.created for e in aspect.metrics] == [stamp, None]


def test_rejects_non_metric_input() -> None:
    chart = Chart(platform="looker", name="revenue_chart")
    with pytest.raises(InvalidUpstreamUrnError):
        chart.set_upstream_metrics([DATASET])


def test_chart_rejects_metric_as_dataset_input_atomically() -> None:
    chart = Chart(platform="looker", name="revenue_chart", input_datasets=[DATASET])
    with pytest.raises(InvalidUpstreamUrnError, match="set_upstream_metrics"):
        chart.set_input_datasets([DATASET, METRIC_A])
    with pytest.raises(InvalidUpstreamUrnError):
        chart.add_input_dataset(METRIC_A)
    assert [str(urn) for urn in chart.input_datasets] == [DATASET]


def test_dashboard_rejects_metric_as_dataset_input_atomically() -> None:
    dashboard = Dashboard(
        platform="looker", name="revenue_dashboard", input_datasets=[DATASET]
    )
    with pytest.raises(InvalidUpstreamUrnError):
        dashboard.set_input_datasets([DATASET, METRIC_A])
    assert [str(urn) for urn in dashboard.input_datasets] == [DATASET]


def test_dashboard_set_input_datasets_replaces() -> None:
    other = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.customers,PROD)"
    dashboard = Dashboard(
        platform="looker", name="revenue_dashboard", input_datasets=[DATASET]
    )
    dashboard.set_input_datasets([other, other])
    assert [str(urn) for urn in dashboard.input_datasets] == [other]


@pytest.mark.parametrize(
    "upstreams",
    [[METRIC_A], {METRIC_A: {"col": ["col"]}}],
    ids=["list", "column-mapping"],
)
def test_dataset_rejects_metric_as_upstream(
    upstreams: UpstreamLineageInputType,
) -> None:
    # The error also subclasses InvalidUrnError, which callers caught before.
    with pytest.raises(InvalidUrnError):
        Dataset(platform="snowflake", name="analytics.report", upstreams=upstreams)

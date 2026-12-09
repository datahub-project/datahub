from typing import Any

import pytest

from datahub.errors import SdkUsageError
from datahub.metadata.schema_classes import (
    EdgeClass,
    FieldUpstreamMetricsClass,
    UpstreamMetricsClass,
)
from datahub.metadata.urns import MetricUrn, SchemaFieldUrn
from datahub.sdk.dataset import Dataset

_REVENUE = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,REVENUE)"
_MARGIN = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,MARGIN)"


def _dataset(**kwargs: Any) -> Dataset:
    return Dataset(
        platform="microstrategy",
        name="project-1.report-1",
        schema=[("Revenue", "number"), ("Margin", "number")],
        **kwargs,
    )


def _aspect(dataset: Dataset) -> UpstreamMetricsClass:
    aspect = dataset._get_aspect(UpstreamMetricsClass)
    assert aspect is not None
    return aspect


def _field(dataset: Dataset, path: str) -> str:
    return str(SchemaFieldUrn(dataset.urn, path))


def test_dataset_upstream_metrics_and_field_metrics() -> None:
    dataset = _dataset(
        upstream_metrics=[_REVENUE, MetricUrn.from_string(_MARGIN)],
        upstream_field_metrics={"Revenue": _REVENUE, "Margin": [_MARGIN]},
    )
    revenue_field = _field(dataset, "Revenue")
    margin_field = _field(dataset, "Margin")

    assert dataset.upstream_metrics == [
        MetricUrn.from_string(_REVENUE),
        MetricUrn.from_string(_MARGIN),
    ]
    assert _aspect(dataset).fieldMetrics == [
        FieldUpstreamMetricsClass(
            field=revenue_field, metrics=[EdgeClass(destinationUrn=_REVENUE)]
        ),
        FieldUpstreamMetricsClass(
            field=margin_field, metrics=[EdgeClass(destinationUrn=_MARGIN)]
        ),
    ]

    # A schemaField urn of this dataset works as a key too.
    dataset.set_upstream_field_metrics({revenue_field: _REVENUE})
    assert dataset.upstream_field_metrics == {
        revenue_field: [MetricUrn.from_string(_REVENUE)]
    }

    dataset.set_upstream_field_metrics({})
    assert _aspect(dataset).fieldMetrics == []


def test_field_metric_adds_its_metric_to_upstream_metrics() -> None:
    # GMS requires every field metric in `metrics`, so it is added rather than
    # rejected, the way column lineage adds its dataset upstream.
    dataset = _dataset(upstream_metrics=[_REVENUE])

    dataset.set_upstream_field_metrics({"Margin": _MARGIN})

    assert dataset.upstream_metrics == [
        MetricUrn.from_string(_REVENUE),
        MetricUrn.from_string(_MARGIN),
    ]


def test_field_of_another_dataset_is_rejected() -> None:
    dataset = _dataset()
    other_field = (
        "urn:li:schemaField:(urn:li:dataset:"
        "(urn:li:dataPlatform:microstrategy,project-1.other,PROD),Revenue)"
    )

    with pytest.raises(SdkUsageError):
        dataset.set_upstream_field_metrics({other_field: _REVENUE})


def test_dropping_a_metric_drops_its_field_edges() -> None:
    dataset = _dataset(
        upstream_field_metrics={"Revenue": [_REVENUE, _MARGIN], "Margin": _MARGIN}
    )
    revenue_field = _field(dataset, "Revenue")

    dataset.set_upstream_metrics([_REVENUE])
    assert dataset.upstream_field_metrics == {
        revenue_field: [MetricUrn.from_string(_REVENUE)]
    }

    dataset.remove_upstream_metric(_REVENUE)
    assert dataset.upstream_metrics == []
    assert dataset.upstream_field_metrics == {}

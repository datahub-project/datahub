from typing import Any

import pytest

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


def test_dataset_upstream_metrics_and_field_metrics() -> None:
    dataset = _dataset(
        upstream_metrics=[_REVENUE, MetricUrn.from_string(_MARGIN)],
        upstream_field_metrics={"Revenue": _REVENUE, "Margin": [_MARGIN]},
    )
    revenue_field = str(SchemaFieldUrn(dataset.urn, "Revenue"))
    margin_field = str(SchemaFieldUrn(dataset.urn, "Margin"))

    assert dataset.upstream_metrics == [_REVENUE, _MARGIN]
    assert dataset.upstream_field_metrics == {
        revenue_field: [_REVENUE],
        margin_field: [_MARGIN],
    }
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
    assert dataset.upstream_field_metrics == {revenue_field: [_REVENUE]}

    dataset.set_upstream_field_metrics({})
    assert _aspect(dataset).fieldMetrics == []


def test_dataset_field_metrics_need_their_metric_and_own_fields() -> None:
    dataset = _dataset(upstream_metrics=_REVENUE)

    with pytest.raises(ValueError):
        dataset.set_upstream_field_metrics({"Margin": _MARGIN})

    other_field = (
        "urn:li:schemaField:(urn:li:dataset:"
        "(urn:li:dataPlatform:microstrategy,project-1.other,PROD),Revenue)"
    )
    with pytest.raises(ValueError):
        dataset.set_upstream_field_metrics({other_field: _REVENUE})

    dataset.set_upstream_field_metrics({"Revenue": _REVENUE})
    # Narrowing the metrics under an existing field edge would build an aspect
    # GMS rejects.
    with pytest.raises(ValueError):
        dataset.set_upstream_metrics([_MARGIN])
    assert dataset.upstream_metrics == [_REVENUE]

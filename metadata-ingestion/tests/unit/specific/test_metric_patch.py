import json

import pytest

from datahub.metadata.schema_classes import EdgeClass
from datahub.metadata.urns import InvalidUrnError
from datahub.specific.chart import ChartPatchBuilder
from datahub.specific.metric import MetricPatchBuilder

_METRIC = "urn:li:metric:(urn:li:dataPlatform:snowflake,db.sch.model,revenue)"
_ORDERS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.sch.orders,PROD)"
_CUSTOMERS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.sch.customers,PROD)"
_AMOUNT = f"urn:li:schemaField:({_ORDERS},amount)"


def test_dataset_and_field_adds_are_separate_proposals() -> None:
    mcps = (
        MetricPatchBuilder(_METRIC)
        .add_upstream_dataset(_CUSTOMERS)
        .add_upstream_field(_AMOUNT)
        .build()
    )

    # A dataset-only add must not create an empty fieldUpstreams, so it keeps
    # its own key set; a field add carries its parent dataset with it.
    assert [json.loads(m.aspect.value)["arrayPrimaryKeys"] for m in mcps] == [  # type: ignore[union-attr]
        {"datasetUpstreams": ["destinationUrn"]},
        {
            "datasetUpstreams": ["destinationUrn"],
            "fieldUpstreams": ["destinationUrn"],
        },
    ]
    field_patch = json.loads(mcps[1].aspect.value)["patch"]  # type: ignore[union-attr]
    assert [p["path"] for p in field_patch] == [
        f"/datasetUpstreams/{_ORDERS}",
        f"/fieldUpstreams/{_AMOUNT}",
    ]


def test_field_rejects_a_dataset_edge_that_is_not_its_parent() -> None:
    with pytest.raises(ValueError):
        MetricPatchBuilder(_METRIC).add_upstream_field(
            _AMOUNT, dataset_edge=EdgeClass(destinationUrn=_CUSTOMERS)
        )


def test_non_metric_urns_are_rejected() -> None:
    with pytest.raises(InvalidUrnError):
        MetricPatchBuilder(_METRIC).add_derived_from(_ORDERS)
    with pytest.raises(InvalidUrnError):
        ChartPatchBuilder("urn:li:chart:(looker,c)").add_upstream_metric(_ORDERS)
    with pytest.raises(InvalidUrnError):
        ChartPatchBuilder("urn:li:chart:(looker,c)").remove_upstream_metric(_ORDERS)
    with pytest.raises(InvalidUrnError):
        ChartPatchBuilder("urn:li:chart:(looker,c)").add_upstream_metric(
            EdgeClass(destinationUrn=_ORDERS)
        )


def test_remove_upstream_metric_patch() -> None:
    (mcp,) = (
        ChartPatchBuilder("urn:li:chart:(looker,c)")
        .remove_upstream_metric(_METRIC)
        .build()
    )

    assert mcp.aspectName == "upstreamMetrics"
    value = json.loads(mcp.aspect.value)  # type: ignore[union-attr]
    assert value["arrayPrimaryKeys"] == {"metrics": ["destinationUrn"]}
    assert value["patch"] == [
        {"op": "remove", "path": f"/metrics/{_METRIC}", "value": {}}
    ]

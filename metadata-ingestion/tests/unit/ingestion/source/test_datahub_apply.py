import json
from unittest.mock import MagicMock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.apply.datahub_apply import (
    DataHubApplyConfig,
    DataHubApplySource,
)
from datahub.metadata.schema_classes import DomainsClass, MetadataChangeProposalClass

DATASET = "urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_schema.events,PROD)"
CHILD_DATASET = (
    "urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_schema.items,PROD)"
)
CONTAINER = "urn:li:container:parent"
CHILD_CONTAINER = "urn:li:container:child"
TAG = "urn:li:tag:example"


@pytest.fixture
def graph() -> MagicMock:
    graph = MagicMock(spec=DataHubGraph)
    graph.get_config.return_value = {}
    graph.get_urns_by_filter.side_effect = lambda **kwargs: (
        DataHubGraph.get_urns_by_filter(graph, **kwargs)
    )
    graph._scroll_across_entities.return_value = [
        {"urn": CHILD_CONTAINER},
        {"urn": CHILD_DATASET},
    ]
    return graph


@pytest.mark.parametrize(
    ("kind", "association", "aspect_name", "value_field"),
    [
        ("tag", TAG, "globalTags", "tag"),
        ("term", "urn:li:glossaryTerm:example", "glossaryTerms", "urn"),
        ("owner", "urn:li:corpuser:example", "ownership", "owner"),
        ("domain", "urn:li:domain:example", "domains", "domains"),
    ],
)
def test_apply_to_dataset(
    graph: MagicMock, kind: str, association: str, aspect_name: str, value_field: str
) -> None:
    config = DataHubApplyConfig.model_validate(
        {f"{kind}_apply": [{"assets": [DATASET], f"{kind}_urn": association}]}
    )
    source = DataHubApplySource(PipelineContext(run_id="test", graph=graph), config)

    (workunit,) = source.get_workunits_internal()

    assert workunit.get_urn() == DATASET
    mcp = workunit.metadata
    assert isinstance(mcp, (MetadataChangeProposalClass, MetadataChangeProposalWrapper))
    assert mcp.aspectName == aspect_name
    if kind == "domain":
        assert workunit.get_aspect_of_type(DomainsClass) == DomainsClass(
            domains=[association]
        )
    else:
        assert isinstance(mcp, MetadataChangeProposalClass)
        assert mcp.aspect is not None
        patch = json.loads(mcp.aspect.value)
        (operation,) = patch["patch"]
        assert operation["op"] == "add"
        assert operation["value"][value_field] == association
    graph.get_urns_by_filter.assert_not_called()
    assert not source.get_report().failures


@pytest.mark.parametrize(
    ("assets", "expected_urns"),
    [
        ([CONTAINER], [CONTAINER, CHILD_CONTAINER, CHILD_DATASET]),
        ([DATASET, CONTAINER], [DATASET, CONTAINER, CHILD_CONTAINER, CHILD_DATASET]),
    ],
)
def test_apply_to_container(
    graph: MagicMock, assets: list[str], expected_urns: list[str]
) -> None:
    config = DataHubApplyConfig.model_validate(
        {"tag_apply": [{"assets": assets, "tag_urn": TAG}]}
    )
    source = DataHubApplySource(PipelineContext(run_id="test", graph=graph), config)

    assert [wu.get_urn() for wu in source.get_workunits_internal()] == expected_urns
    graph.get_urns_by_filter.assert_called_once_with(
        container=CONTAINER, batch_size=1000, entity_types=["dataset", "container"]
    )
    assert not source.get_report().failures


@pytest.mark.parametrize(
    "asset",
    ["urn:li:dashboard:(example,board)", "not-a-urn", "urn:li:dataset:invalid"],
)
def test_invalid_asset_does_not_block_other_assets(
    graph: MagicMock, asset: str
) -> None:
    config = DataHubApplyConfig.model_validate(
        {"tag_apply": [{"assets": [asset, DATASET], "tag_urn": TAG}]}
    )
    source = DataHubApplySource(PipelineContext(run_id="test", graph=graph), config)

    assert [wu.get_urn() for wu in source.get_workunits_internal()] == [DATASET]
    (failure,) = source.get_report().failures
    assert failure.title == "Invalid asset URN"
    assert asset in failure.context
    graph.get_urns_by_filter.assert_not_called()


def test_apply_empty_assets(graph: MagicMock) -> None:
    config = DataHubApplyConfig.model_validate({"tag_apply": [{"tag_urn": TAG}]})
    source = DataHubApplySource(PipelineContext(run_id="test", graph=graph), config)

    assert not list(source.get_workunits_internal())
    assert not source.get_report().failures
    graph.get_urns_by_filter.assert_not_called()

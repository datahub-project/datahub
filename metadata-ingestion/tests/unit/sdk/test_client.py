import json
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import Mock, patch

import pytest

from datahub.ingestion.graph.client import (
    DatahubClientConfig,
    DataHubGraph,
    entity_type_to_graphql,
)
from datahub.ingestion.graph.filters import dataset_key_filters
from datahub.metadata.schema_classes import (
    CorpUserEditableInfoClass,
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
    DatasetProfileClass,
)
from datahub.sql_parsing.schema_resolver import GraphQLSchemaMetadata


@patch("datahub.emitter.rest_emitter.DataHubRestEmitter.test_connection")
def test_get_aspect(mock_test_connection):
    mock_test_connection.return_value = {}
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    user_urn = "urn:li:corpuser:foo"
    with patch("requests.Session.get") as mock_get:
        mock_response = Mock()
        mock_response.json = Mock(
            return_value={
                "version": 0,
                "aspect": {"com.linkedin.identity.CorpUserEditableInfo": {}},
            }
        )
        mock_get.return_value = mock_response
        editable = graph.get_aspect(user_urn, CorpUserEditableInfoClass)
        assert editable is not None


def test_graphql_entity_types() -> None:
    # FIXME: This is a subset of all the types, but it's enough to get us ok coverage.

    known_mappings = {
        "domain": "DOMAIN",
        "dataset": "DATASET",
        "dashboard": "DASHBOARD",
        "chart": "CHART",
        "corpuser": "CORP_USER",
        "corpGroup": "CORP_GROUP",
        "dataFlow": "DATA_FLOW",
        "dataJob": "DATA_JOB",
        "glossaryNode": "GLOSSARY_NODE",
        "glossaryTerm": "GLOSSARY_TERM",
        "dataProduct": "DATA_PRODUCT",
        "dataHubExecutionRequest": "EXECUTION_REQUEST",
        "document": "DOCUMENT",
        "ownershipType": "CUSTOM_OWNERSHIP_TYPE",
    }

    for entity_type, graphql_type in known_mappings.items():
        assert entity_type_to_graphql(entity_type) == graphql_type


def _scroll_response(
    urn: str = "urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)",
) -> dict[str, Any]:
    return {
        "scrollAcrossEntities": {
            "nextScrollId": None,
            "searchResults": [{"entity": {"urn": urn}}],
        }
    }


def test_get_urns_by_filter_omits_optional_lifecycle_flags_by_default() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))

    with patch.object(
        graph, "execute_graphql", return_value=_scroll_response()
    ) as mock_execute_graphql:
        urns = list(graph.get_urns_by_filter(entity_types=["dataset"]))

    assert urns == ["urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)"]
    assert mock_execute_graphql.call_count == 1
    query = mock_execute_graphql.call_args.args[0]
    variables = mock_execute_graphql.call_args.kwargs["variables"]
    assert "includeDraft" not in query
    assert "includeHiddenLifecycleStages" not in query
    assert "includeDraft" not in variables
    assert "includeHiddenLifecycleStages" not in variables


def test_get_urns_by_filter_includes_draft_when_server_supports_flag() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))

    with patch.object(
        graph,
        "execute_graphql",
        side_effect=[
            {"__type": {"inputFields": [{"name": "includeDraft"}]}},
            _scroll_response(),
        ],
    ) as mock_execute_graphql:
        urns = list(
            graph.get_urns_by_filter(entity_types=["dataset"], include_draft=True)
        )

    assert urns == ["urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)"]
    assert mock_execute_graphql.call_count == 2
    query = mock_execute_graphql.call_args.args[0]
    variables = mock_execute_graphql.call_args.kwargs["variables"]
    assert "includeDraft: $includeDraft" in query
    assert variables["includeDraft"] is True


def test_get_urns_by_filter_rejects_draft_when_server_does_not_support_flag() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))

    with patch.object(
        graph,
        "execute_graphql",
        return_value={"__type": {"inputFields": [{"name": "includeSoftDeleted"}]}},
    ) as mock_execute_graphql:
        with pytest.raises(ValueError, match="SearchFlags.includeDraft"):
            list(
                graph.get_urns_by_filter(
                    entity_types=["dataset"],
                    include_draft=True,
                )
            )

    assert mock_execute_graphql.call_count == 1


_LOWERCASED = "urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.events,PROD)"
_STORED = "urn:li:dataset:(urn:li:dataPlatform:snowflake,MY_DB.EVENTS,PROD)"


def _queried_fields(mock_get_urns: Mock) -> dict:
    """The values each filter clause asked for, by the field it asked under."""
    rules = [
        group["and"][0] for group in mock_get_urns.call_args.kwargs["extra_or_filters"]
    ]
    return {rule["field"]: rule["values"] for rule in rules}


def test_get_dataset_urns_ignoring_case_asks_under_both_fields() -> None:
    # GMS skips the alias for a dataset already equal to its lowercased form, so that
    # one is findable only by `urn`. Both clauses are OR'd into a single query.
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))

    with patch.object(graph, "get_urns_by_filter", return_value=iter([_STORED])) as m:
        assert graph.get_dataset_urns_ignoring_case(_LOWERCASED) == [_STORED]

    assert _queried_fields(m) == {
        "lowercasedUrn": [_LOWERCASED],
        "urn": [_LOWERCASED],
    }
    assert m.call_args.kwargs["entity_types"] == ["dataset"]


def test_get_dataset_urns_ignoring_case_dedupes() -> None:
    # A urn matching under both fields would otherwise read as two stored casings.
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))

    with patch.object(
        graph, "get_urns_by_filter", return_value=iter([_STORED, _STORED])
    ):
        assert graph.get_dataset_urns_ignoring_case(_LOWERCASED) == [_STORED]


def _marker(state: str) -> DataHubUpgradeResultClass:
    return DataHubUpgradeResultClass(timestampMs=0, state=state)


@pytest.mark.parametrize(
    "marker, ready",
    [
        (_marker(DataHubUpgradeStateClass.SUCCEEDED), True),
        (_marker(DataHubUpgradeStateClass.IN_PROGRESS), False),
        (_marker(DataHubUpgradeStateClass.FAILED), False),
        (_marker(DataHubUpgradeStateClass.ABORTED), False),
        (None, False),
    ],
    ids=["succeeded", "in_progress", "failed", "aborted", "absent"],
)
def test_dataset_aliases_ready_reads_the_backfill_marker_once(
    marker: Optional[DataHubUpgradeResultClass], ready: bool
) -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    with patch.object(graph, "get_aspect", return_value=marker) as get_aspect:
        assert graph.dataset_aliases_ready() is ready
        assert graph.dataset_aliases_ready() is ready
    assert get_aspect.call_count == 1
    assert get_aspect.call_args.args[0] == "urn:li:dataHubUpgrade:dataset-aliases-v1"


def test_dataset_aliases_ready_reads_again_after_a_failed_read() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    with patch.object(
        graph,
        "get_aspect",
        side_effect=[ConnectionError("refused"), _marker("SUCCEEDED")],
    ) as get_aspect:
        with pytest.raises(ConnectionError):
            graph.dataset_aliases_ready()
        assert graph.dataset_aliases_ready()
        assert graph.dataset_aliases_ready()
    assert get_aspect.call_count == 2


_SCHEMA: GraphQLSchemaMetadata = {
    "fields": [{"fieldPath": "a", "nativeDataType": "INT"}]
}


def test_bulk_fetch_yields_schemaless_datasets_only_from_dataset_schemas() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    entities = [
        {"urn": "urn:with-schema", "schemaMetadata": _SCHEMA},
        {"urn": "urn:schemaless", "schemaMetadata": None},
    ]
    with patch.object(
        graph, "_scroll_across_entities", side_effect=lambda *_: iter(entities)
    ):
        with_schema = list(
            graph._bulk_fetch_schema_info_by_filter(platform="snowflake")
        )
        every_dataset = list(graph._bulk_fetch_dataset_schemas(platform="snowflake"))
    assert with_schema == [("urn:with-schema", _SCHEMA)]
    expected: List[Tuple[str, Optional[GraphQLSchemaMetadata]]] = [
        ("urn:with-schema", _SCHEMA),
        ("urn:schemaless", None),
    ]
    assert every_dataset == expected


def test_bulk_fetch_matches_the_key_on_the_alias_or_the_urn() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    with patch.object(
        graph, "_scroll_across_entities", return_value=iter([])
    ) as scroll:
        list(
            graph._bulk_fetch_dataset_schemas(
                platform="snowflake", extra_or_filters=dataset_key_filters(_LOWERCASED)
            )
        )
    or_filters = scroll.call_args.args[1]["orFilters"]
    # Two OR branches, one key rule each: in one AND branch an all-lowercase
    # dataset, which has no alias, would never match.
    assert len(or_filters) == 2
    key_rules = [
        [
            rule["field"]
            for rule in branch["and"]
            if rule["field"] in ("lowercasedUrn", "urn")
        ]
        for branch in or_filters
    ]
    assert sorted(key_rules) == [["lowercasedUrn"], ["urn"]]
    for branch in or_filters:
        assert any(rule["field"] == "platform.keyword" for rule in branch["and"]), (
            branch
        )


_PROFILED_DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events,PROD)"


def _timeseries_response(*values: Dict[str, object]) -> Dict[str, object]:
    return {"value": {"values": [{"aspect": {"value": json.dumps(v)}} for v in values]}}


def test_get_timeseries_values_raw_keeps_fields_the_model_lacks() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    value = {"timestampMillis": 1, "rowCount": 5, "fieldOnlyANewerServerHas": "x"}

    with patch.object(
        graph, "_post_generic", return_value=_timeseries_response(value)
    ) as mock_post:
        raw = graph.get_timeseries_values_raw(
            _PROFILED_DATASET, "datasetProfile", filter={}, limit=3
        )

    assert raw == [value]
    query = mock_post.call_args.args[1]
    assert query["entity"] == "dataset"
    assert query["aspect"] == "datasetProfile"
    assert query["limit"] == 3


def test_get_timeseries_values_returns_typed_aspects() -> None:
    graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))

    with patch.object(
        graph,
        "_post_generic",
        return_value=_timeseries_response({"timestampMillis": 1, "rowCount": 5}),
    ):
        profiles = graph.get_timeseries_values(
            _PROFILED_DATASET, DatasetProfileClass, filter={}
        )

    assert len(profiles) == 1
    assert isinstance(profiles[0], DatasetProfileClass)
    assert profiles[0].rowCount == 5

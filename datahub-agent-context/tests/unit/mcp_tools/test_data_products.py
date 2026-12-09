"""Tests for data product management tools."""

from unittest.mock import Mock

import pytest

from datahub.metadata.schema_classes import (
    DataProductAssociationClass,
    DataProductPropertiesClass,
)
from datahub_agent_context.context import DataHubContext
from datahub_agent_context.mcp_tools.data_products import (
    add_assets_to_data_product,
    create_data_product,
    remove_assets_from_data_product,
)

DOMAIN_URN = "urn:li:domain:marketing"
OTHER_DOMAIN_URN = "urn:li:domain:sales"
PARENT_DP_URN = "urn:li:dataProduct:parent"
DP_URN = "urn:li:dataProduct:campaigns"
ASSET_A = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table_a,PROD)"
ASSET_B = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table_b,PROD)"

# Pinned so the id scheme cannot drift from the one DataHub's other MCP tools use:
# uuid5(uuid5(NAMESPACE_URL, "urn:li:dataProduct"), f"{domain}/{parent or ''}/{name}[#slot]").
CAMPAIGNS_DP_URN = "urn:li:dataProduct:643be578-b85c-50a1-a80d-d70fbebce208"
CAMPAIGNS_UNDER_PARENT_DP_URN = (
    "urn:li:dataProduct:bfdd3d5d-abf0-58a0-a16a-25058c8d5ff5"
)


@pytest.fixture
def mock_client():
    """Create a mock DataHubClient."""
    mock = Mock()
    mock._graph = Mock()
    return mock


def _calls(mock_client, operation_name):
    return [
        call
        for call in mock_client._graph.execute_graphql.call_args_list
        if call.kwargs["operation_name"] == operation_name
    ]


def _domain(urn=DOMAIN_URN):
    return {"entity": {"urn": urn, "type": "DOMAIN", "properties": {"name": "D"}}}


def _data_product(urn, name="Campaigns", domain_urn=DOMAIN_URN, parent_urn=None):
    return {
        "urn": urn,
        "type": "DATA_PRODUCT",
        "properties": {
            "name": name,
            "parentDataProduct": {"urn": parent_urn} if parent_urn else None,
        },
        "domain": {"domain": {"urn": domain_urn}},
    }


def _search(*entities):
    return {
        "searchAcrossEntities": {
            "searchResults": [{"entity": entity} for entity in entities]
        }
    }


# create_data_product


def test_create_data_product_creates_with_deterministic_id(mock_client):
    mock_client._graph.execute_graphql.side_effect = [
        _domain(),
        {"entity": None},
        _search(
            _data_product("urn:li:dataProduct:a", domain_urn=OTHER_DOMAIN_URN),
            _data_product("urn:li:dataProduct:b", parent_urn=PARENT_DP_URN),
            _data_product("urn:li:dataProduct:c", name="Campaigns v2"),
        ),
        {"createDataProduct": {"urn": "urn:li:dataProduct:new"}},
    ]

    with DataHubContext(mock_client):
        result = create_data_product(
            domain_urn=DOMAIN_URN, name="Campaigns", description="Campaign tables"
        )

    assert result == {
        "success": True,
        "data_product_urn": "urn:li:dataProduct:new",
        "created": True,
    }
    create_input = _calls(mock_client, "createDataProduct")[0].kwargs["variables"][
        "input"
    ]
    assert create_input["domainUrn"] == DOMAIN_URN
    assert create_input["properties"] == {
        "name": "Campaigns",
        "description": "Campaign tables",
    }
    lookup_urn = _calls(mock_client, "getDataProduct")[0].kwargs["variables"]["urn"]
    assert lookup_urn == f"urn:li:dataProduct:{create_input['id']}"


def test_create_data_product_repeat_returns_existing(mock_client):
    """A retried create finds the data product at its deterministic URN."""

    def fake_graphql(**kwargs):
        if kwargs["operation_name"] == "getDomain":
            return _domain()
        return {"entity": _data_product(kwargs["variables"]["urn"])}

    mock_client._graph.execute_graphql.side_effect = fake_graphql

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["success"] is True
    assert result["created"] is False
    assert result["data_product_urn"] == CAMPAIGNS_DP_URN
    assert "note" in result
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_returns_existing_found_by_name(mock_client):
    mock_client._graph.execute_graphql.side_effect = [
        _domain(),
        {"entity": None},
        _search(_data_product("urn:li:dataProduct:ui-made")),
    ]

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["created"] is False
    assert result["data_product_urn"] == "urn:li:dataProduct:ui-made"
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_with_parent(mock_client):
    mock_client._graph.execute_graphql.side_effect = [
        _domain(),
        {"entity": _data_product(PARENT_DP_URN, name="Parent")},
        {"entity": None},
        _search(_data_product("urn:li:dataProduct:root-level")),
        {"createDataProduct": {"urn": "urn:li:dataProduct:child"}},
    ]

    with DataHubContext(mock_client):
        result = create_data_product(
            domain_urn=DOMAIN_URN,
            name="Campaigns",
            parent_data_product_urn=PARENT_DP_URN,
        )

    assert result["created"] is True
    create_input = _calls(mock_client, "createDataProduct")[0].kwargs["variables"][
        "input"
    ]
    assert create_input["properties"]["parentDataProduct"] == PARENT_DP_URN


def test_create_data_product_id_scoped_by_domain_and_parent(mock_client):
    ids = []
    for domain_urn, parent in (
        (DOMAIN_URN, None),
        (DOMAIN_URN, None),
        (OTHER_DOMAIN_URN, None),
        (DOMAIN_URN, PARENT_DP_URN),
    ):
        mock_client._graph.execute_graphql.reset_mock()
        responses = [_domain(domain_urn)]
        if parent:
            responses.append({"entity": _data_product(parent, name="Parent")})
        responses += [
            {"entity": None},
            _search(),
            {"createDataProduct": {"urn": "urn:li:dataProduct:x"}},
        ]
        mock_client._graph.execute_graphql.side_effect = responses
        with DataHubContext(mock_client):
            create_data_product(
                domain_urn=domain_urn,
                name="Campaigns",
                parent_data_product_urn=parent,
            )
        ids.append(
            _calls(mock_client, "createDataProduct")[0].kwargs["variables"]["input"][
                "id"
            ]
        )

    assert ids[0] == ids[1]
    assert len({ids[0], ids[2], ids[3]}) == 3


def test_create_data_product_derived_urns_are_pinned(mock_client):
    for parent, expected in (
        (None, CAMPAIGNS_DP_URN),
        (PARENT_DP_URN, CAMPAIGNS_UNDER_PARENT_DP_URN),
    ):
        mock_client._graph.execute_graphql.reset_mock()
        responses = [_domain()]
        if parent:
            responses.append({"entity": _data_product(parent, name="Parent")})
        responses += [
            {"entity": None},
            _search(),
            {"createDataProduct": {"urn": expected}},
        ]
        mock_client._graph.execute_graphql.side_effect = responses
        with DataHubContext(mock_client):
            create_data_product(
                domain_urn=DOMAIN_URN,
                name="Campaigns",
                parent_data_product_urn=parent,
            )
        create_input = _calls(mock_client, "createDataProduct")[0].kwargs["variables"][
            "input"
        ]
        assert f"urn:li:dataProduct:{create_input['id']}" == expected


def test_create_data_product_skips_slot_held_by_moved_data_product(mock_client):
    """A derived id held by a data product now in another domain is skipped."""

    def fake_graphql(**kwargs):
        op = kwargs["operation_name"]
        if op == "getDomain":
            return _domain()
        if op == "getDataProduct":
            urn = kwargs["variables"]["urn"]
            if urn == CAMPAIGNS_DP_URN:
                return {"entity": _data_product(urn, domain_urn=OTHER_DOMAIN_URN)}
            return {"entity": None}
        if op == "searchDataProductsByName":
            return _search()
        return {"createDataProduct": {"urn": "urn:li:dataProduct:slot-1"}}

    mock_client._graph.execute_graphql.side_effect = fake_graphql

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["created"] is True
    lookups = [
        call.kwargs["variables"]["urn"]
        for call in _calls(mock_client, "getDataProduct")
    ]
    assert lookups[0] == CAMPAIGNS_DP_URN
    create_input = _calls(mock_client, "createDataProduct")[0].kwargs["variables"][
        "input"
    ]
    assert f"urn:li:dataProduct:{create_input['id']}" == lookups[1]
    assert lookups[1] != CAMPAIGNS_DP_URN


def test_create_data_product_all_slots_taken(mock_client):
    def fake_graphql(**kwargs):
        if kwargs["operation_name"] == "getDomain":
            return _domain()
        return {"entity": _data_product(kwargs["variables"]["urn"], name="Renamed")}

    mock_client._graph.execute_graphql.side_effect = fake_graphql

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="renamed or moved"):
            create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")
    assert len(_calls(mock_client, "getDataProduct")) == 10
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_missing_domain(mock_client):
    mock_client._graph.execute_graphql.side_effect = [{"entity": None}]

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_missing_parent(mock_client):
    mock_client._graph.execute_graphql.side_effect = [_domain(), {"entity": None}]

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            create_data_product(
                domain_urn=DOMAIN_URN,
                name="Campaigns",
                parent_data_product_urn=PARENT_DP_URN,
            )


# add_assets_to_data_product / remove_assets_from_data_product


def _set_assets(mock_client, *asset_urns):
    mock_client._graph.get_aspect.return_value = DataProductPropertiesClass(
        name="Campaigns",
        assets=[DataProductAssociationClass(destinationUrn=urn) for urn in asset_urns],
    )


def _app_config(multiple):
    return {"appConfig": {"featureFlags": {"multipleDataProductsPerAsset": multiple}}}


def test_add_assets_multi_mode_adds_only_missing(mock_client):
    _set_assets(mock_client, ASSET_A)
    mock_client._graph.execute_graphql.side_effect = [
        _app_config(True),
        {"batchAddToDataProducts": True},
    ]

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A, ASSET_B, ASSET_B]
        )

    assert result["success"] is True
    assert result["added"] == [ASSET_B]
    assert result["already_present"] == [ASSET_A]
    assert result["replaced_existing"] is False
    assert _calls(mock_client, "batchSetDataProduct") == []
    add_input = _calls(mock_client, "batchAddToDataProducts")[0].kwargs["variables"][
        "input"
    ]
    assert add_input == {"dataProductUrns": [DP_URN], "resourceUrns": [ASSET_B]}


def test_add_assets_single_mode_uses_set_and_reports_replacement(mock_client):
    _set_assets(mock_client)
    mock_client._graph.execute_graphql.side_effect = [
        _app_config(False),
        {"batchSetDataProduct": True},
    ]

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A, ASSET_B]
        )

    assert result["added"] == [ASSET_A, ASSET_B]
    assert result["already_present"] == []
    assert result["replaced_existing"] is True
    assert _calls(mock_client, "batchAddToDataProducts") == []
    set_input = _calls(mock_client, "batchSetDataProduct")[0].kwargs["variables"][
        "input"
    ]
    assert set_input == {"dataProductUrn": DP_URN, "resourceUrns": [ASSET_A, ASSET_B]}


def test_add_assets_older_server_without_flag_uses_single_mode(mock_client):
    _set_assets(mock_client)
    mock_client._graph.execute_graphql.side_effect = [
        {"appConfig": {"featureFlags": {}}},
        {"batchSetDataProduct": True},
    ]

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A]
        )

    assert result["replaced_existing"] is True
    assert len(_calls(mock_client, "batchSetDataProduct")) == 1


def test_add_assets_all_present_makes_no_mutation(mock_client):
    _set_assets(mock_client, ASSET_A, ASSET_B)

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A, ASSET_B]
        )

    assert result["added"] == []
    assert result["already_present"] == [ASSET_A, ASSET_B]
    assert result["replaced_existing"] is False
    mock_client._graph.execute_graphql.assert_not_called()


def test_add_assets_mutation_returns_false(mock_client):
    _set_assets(mock_client)
    mock_client._graph.execute_graphql.side_effect = [
        _app_config(True),
        {"batchAddToDataProducts": False},
    ]

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError):
            add_assets_to_data_product(data_product_urn=DP_URN, entity_urns=[ASSET_A])


def test_remove_assets_multi_mode_removes_only_members(mock_client):
    _set_assets(mock_client, ASSET_A)
    mock_client._graph.execute_graphql.side_effect = [
        _app_config(True),
        {"batchRemoveFromDataProducts": True},
    ]

    with DataHubContext(mock_client):
        result = remove_assets_from_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A, ASSET_B]
        )

    assert result["success"] is True
    assert result["removed"] == [ASSET_A]
    assert result["not_in_data_product"] == [ASSET_B]
    remove_input = _calls(mock_client, "batchRemoveFromDataProducts")[0].kwargs[
        "variables"
    ]["input"]
    assert remove_input == {"dataProductUrns": [DP_URN], "resourceUrns": [ASSET_A]}


def test_remove_assets_single_mode_unsets_members_only(mock_client):
    _set_assets(mock_client, ASSET_A)
    mock_client._graph.execute_graphql.side_effect = [
        _app_config(False),
        {"batchSetDataProduct": True},
    ]

    with DataHubContext(mock_client):
        result = remove_assets_from_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A, ASSET_B]
        )

    assert result["removed"] == [ASSET_A]
    assert result["not_in_data_product"] == [ASSET_B]
    assert _calls(mock_client, "batchRemoveFromDataProducts") == []
    set_input = _calls(mock_client, "batchSetDataProduct")[0].kwargs["variables"][
        "input"
    ]
    assert set_input == {"dataProductUrn": None, "resourceUrns": [ASSET_A]}


def test_remove_assets_none_present_makes_no_mutation(mock_client):
    _set_assets(mock_client, ASSET_A)

    with DataHubContext(mock_client):
        result = remove_assets_from_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_B]
        )

    assert result["removed"] == []
    assert result["not_in_data_product"] == [ASSET_B]
    mock_client._graph.execute_graphql.assert_not_called()


def test_asset_tools_reject_missing_data_product(mock_client):
    mock_client._graph.get_aspect.return_value = None

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            add_assets_to_data_product(data_product_urn=DP_URN, entity_urns=[ASSET_A])
        with pytest.raises(ValueError, match="does not exist"):
            remove_assets_from_data_product(
                data_product_urn=DP_URN, entity_urns=[ASSET_A]
            )


def test_asset_tools_reject_bad_input(mock_client):
    _set_assets(mock_client)

    with DataHubContext(mock_client):
        with pytest.raises(ValueError):
            add_assets_to_data_product(data_product_urn=DP_URN, entity_urns=[])
        with pytest.raises(ValueError):
            add_assets_to_data_product(
                data_product_urn=DP_URN, entity_urns=["not-a-urn"]
            )
        with pytest.raises(ValueError):
            remove_assets_from_data_product(
                data_product_urn=DOMAIN_URN, entity_urns=[ASSET_A]
            )
    mock_client._graph.execute_graphql.assert_not_called()

from unittest.mock import Mock

import pytest
from graphql import build_schema, graphql_sync

from datahub.configuration.common import GraphError
from datahub.ingestion.graph.client import RelationshipDirection
from datahub.ingestion.graph.openapi import RelatedEntity
from datahub.metadata.schema_classes import (
    DataProductAssociationClass,
    DataProductPropertiesClass,
    DomainsClass,
    StatusClass,
)
from datahub.utilities.graphql_query_adapter import QueryProjector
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
OTHER_DP_URN = "urn:li:dataProduct:retention"
ASSET_A = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table_a,PROD)"
ASSET_B = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table_b,PROD)"

CAMPAIGNS_DP_URN = "urn:li:dataProduct:643be578-b85c-50a1-a80d-d70fbebce208"
CAMPAIGNS_UNDER_PARENT_DP_URN = (
    "urn:li:dataProduct:bfdd3d5d-abf0-58a0-a16a-25058c8d5ff5"
)


class FakeDataProductServer:
    def __init__(self, mock_client):
        self.domains = {DOMAIN_URN, OTHER_DOMAIN_URN}
        self.products = {}
        self.product_domains = {}
        self.edges = {}
        self.listed = []
        self.multiple = True
        self.hidden = set()
        self.deleted = set()
        mock_client._graph.get_aspect.side_effect = self.get_aspect
        mock_client._graph.execute_graphql.side_effect = self.execute_graphql
        mock_client._graph.get_related_entities.side_effect = self.related

    def add(self, urn, name, domain=DOMAIN_URN, parent=None, assets=()):
        self.products[urn] = DataProductPropertiesClass(
            name=name,
            parentDataProduct=parent,
            assets=[DataProductAssociationClass(destinationUrn=a) for a in assets],
        )
        self.product_domains[urn] = domain
        for asset in assets:
            self.edges.setdefault(asset, set()).add(urn)

    def assets(self, urn):
        return [str(a.destinationUrn) for a in self.products[urn].assets or []]

    def _set_assets(self, urn, assets):
        self.products[urn].assets = [
            DataProductAssociationClass(destinationUrn=a) for a in assets
        ]

    def get_aspect(self, urn, aspect_class):
        if aspect_class is StatusClass:
            return StatusClass(removed=urn in self.deleted)
        if aspect_class is DataProductPropertiesClass:
            return self.products.get(urn)
        if aspect_class is DomainsClass:
            domain = self.product_domains.get(urn)
            return DomainsClass(domains=[domain]) if domain else None
        raise AssertionError(f"unexpected aspect {aspect_class}")

    def related(self, urn, relationship_types, direction):
        assert relationship_types == ["DataProductContains"]
        assert direction == RelationshipDirection.INCOMING
        return [
            RelatedEntity(urn=dp, relationship_type="DataProductContains")
            for dp in sorted(self.edges.get(urn, set()))
        ]

    def _graphql_product(self, urn):
        props = self.products[urn]
        parent = props.parentDataProduct
        return {
            "urn": urn,
            "type": "DATA_PRODUCT",
            "properties": {
                "name": props.name,
                "parentDataProduct": (
                    {"urn": parent} if parent and parent not in self.hidden else None
                ),
            },
            "domain": {"domain": {"urn": self.product_domains[urn]}},
        }

    def execute_graphql(self, **kwargs):
        op = kwargs["operation_name"]
        variables = kwargs.get("variables") or {}
        if op == "getDomain":
            urn = variables["urn"]
            if urn not in self.domains:
                return {"entity": None}
            return {"entity": {"urn": urn, "type": "DOMAIN", "properties": {}}}
        if op == "getDataProduct":
            urn = variables["urn"]
            if urn not in self.products:
                return {"entity": None}
            return {"entity": self._graphql_product(urn)}
        if op == "searchDataProductsByName":
            return {
                "searchAcrossEntities": {
                    "searchResults": [
                        {"entity": self._graphql_product(urn)} for urn in self.listed
                    ]
                }
            }
        if op == "createDataProduct":
            product_input = variables["input"]
            urn = f"urn:li:dataProduct:{product_input['id']}"
            properties = product_input["properties"]
            self.add(
                urn,
                properties["name"],
                domain=product_input["domainUrn"],
                parent=properties.get("parentDataProduct"),
            )
            return {"createDataProduct": {"urn": urn}}
        if op == "appConfigDataProducts":
            return {
                "appConfig": {
                    "featureFlags": {"multipleDataProductsPerAsset": self.multiple}
                }
            }
        return self._mutate_assets(op, variables["input"])

    def _mutate_assets(self, op, mutation_input):
        resources = mutation_input["resourceUrns"]
        if op == "batchAddToDataProducts":
            for dp in mutation_input["dataProductUrns"]:
                self._set_assets(dp, self.assets(dp) + resources)
            return {op: True}
        if op == "batchRemoveFromDataProducts":
            for dp in mutation_input["dataProductUrns"]:
                self._set_assets(dp, [a for a in self.assets(dp) if a not in resources])
            return {op: True}
        if op == "batchSetDataProduct":
            dp_urn = mutation_input["dataProductUrn"]
            if dp_urn is not None:
                self._set_assets(dp_urn, self.assets(dp_urn) + resources)
                return {op: True}
            for asset in resources:
                for dp in self.edges.pop(asset, set()):
                    self._set_assets(dp, [a for a in self.assets(dp) if a != asset])
            return {op: True}
        raise AssertionError(f"unexpected operation {op}")


@pytest.fixture
def mock_client():
    mock = Mock()
    mock._graph = Mock()
    return mock


@pytest.fixture
def server(mock_client):
    return FakeDataProductServer(mock_client)


def _calls(mock_client, operation_name):
    return [
        call
        for call in mock_client._graph.execute_graphql.call_args_list
        if call.kwargs["operation_name"] == operation_name
    ]


def test_create_data_product_creates_with_derived_id(mock_client, server):
    with DataHubContext(mock_client):
        result = create_data_product(
            domain_urn=DOMAIN_URN, name="Campaigns", description="Campaign tables"
        )

    assert result == {
        "success": True,
        "data_product_urn": CAMPAIGNS_DP_URN,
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


def test_create_data_product_derived_urns_are_pinned(mock_client, server):
    server.add(PARENT_DP_URN, "Parent")

    with DataHubContext(mock_client):
        top = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")
        nested = create_data_product(
            domain_urn=DOMAIN_URN,
            name="Campaigns",
            parent_data_product_urn=PARENT_DP_URN,
        )

    assert top["data_product_urn"] == CAMPAIGNS_DP_URN
    assert nested["data_product_urn"] == CAMPAIGNS_UNDER_PARENT_DP_URN
    nested_input = _calls(mock_client, "createDataProduct")[1].kwargs["variables"][
        "input"
    ]
    assert nested_input["properties"]["parentDataProduct"] == PARENT_DP_URN


def test_create_data_product_repeat_returns_existing(mock_client, server):
    with DataHubContext(mock_client):
        first = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")
        second = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert first["created"] is True
    assert second["created"] is False
    assert second["data_product_urn"] == CAMPAIGNS_DP_URN
    assert "note" in second
    assert len(_calls(mock_client, "createDataProduct")) == 1


def test_create_data_product_with_hidden_parent_is_found(mock_client, server):
    server.add(PARENT_DP_URN, "Parent")
    server.add(CAMPAIGNS_UNDER_PARENT_DP_URN, "Campaigns", parent=PARENT_DP_URN)
    server.hidden = {PARENT_DP_URN}

    with DataHubContext(mock_client):
        result = create_data_product(
            domain_urn=DOMAIN_URN,
            name="Campaigns",
            parent_data_product_urn=PARENT_DP_URN,
        )

    assert result["created"] is False
    assert result["data_product_urn"] == CAMPAIGNS_UNDER_PARENT_DP_URN
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_returns_existing_found_by_name(mock_client, server):
    server.add("urn:li:dataProduct:ui-made", "Campaigns")
    server.listed = ["urn:li:dataProduct:ui-made"]

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["created"] is False
    assert result["data_product_urn"] == "urn:li:dataProduct:ui-made"
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_ignores_search_hits_with_other_scope(mock_client, server):
    server.add(PARENT_DP_URN, "Parent")
    server.add("urn:li:dataProduct:a", "Campaigns", domain=OTHER_DOMAIN_URN)
    server.add("urn:li:dataProduct:b", "Campaigns", parent=PARENT_DP_URN)
    server.add("urn:li:dataProduct:c", "Campaigns v2")
    server.listed = [
        "urn:li:dataProduct:a",
        "urn:li:dataProduct:b",
        "urn:li:dataProduct:c",
    ]

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["created"] is True
    assert result["data_product_urn"] == CAMPAIGNS_DP_URN


def test_create_data_product_skips_slot_held_by_moved_data_product(mock_client, server):
    server.add(CAMPAIGNS_DP_URN, "Campaigns", domain=OTHER_DOMAIN_URN)

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["created"] is True
    assert result["data_product_urn"] not in (CAMPAIGNS_DP_URN, None)
    assert server.product_domains[CAMPAIGNS_DP_URN] == OTHER_DOMAIN_URN


def test_create_data_product_all_slots_taken(mock_client, server):
    def renamed(urn, cls):
        if cls is StatusClass:
            return StatusClass(removed=False)
        if cls is DataProductPropertiesClass:
            return DataProductPropertiesClass(name="Renamed")
        return DomainsClass(domains=[DOMAIN_URN])

    mock_client._graph.get_aspect.side_effect = renamed

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="renamed, moved or deleted"):
            create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_skips_slot_held_by_deleted_data_product(
    mock_client, server
):
    server.add(CAMPAIGNS_DP_URN, "Campaigns")
    server.deleted = {CAMPAIGNS_DP_URN}

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["created"] is True
    assert result["data_product_urn"] not in (CAMPAIGNS_DP_URN, None)


def test_create_data_product_ignores_deleted_same_name_from_search(mock_client, server):
    server.add("urn:li:dataProduct:ui-made", "Campaigns")
    server.deleted = {"urn:li:dataProduct:ui-made"}
    server.listed = ["urn:li:dataProduct:ui-made"]

    with DataHubContext(mock_client):
        result = create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")

    assert result["created"] is True
    assert result["data_product_urn"] == CAMPAIGNS_DP_URN


def test_create_data_product_in_deleted_domain_is_refused(mock_client, server):
    server.deleted = {DOMAIN_URN}

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="deleted"):
            create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_under_deleted_parent_is_refused(mock_client, server):
    server.add(PARENT_DP_URN, "Parent")
    server.deleted = {PARENT_DP_URN}

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="deleted"):
            create_data_product(
                domain_urn=DOMAIN_URN,
                name="Campaigns",
                parent_data_product_urn=PARENT_DP_URN,
            )
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_missing_domain(mock_client, server):
    server.domains = set()

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            create_data_product(domain_urn=DOMAIN_URN, name="Campaigns")
    assert _calls(mock_client, "createDataProduct") == []


def test_create_data_product_missing_parent(mock_client, server):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            create_data_product(
                domain_urn=DOMAIN_URN,
                name="Campaigns",
                parent_data_product_urn=PARENT_DP_URN,
            )


def test_add_assets_multi_mode_adds_only_missing(mock_client, server):
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])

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


def test_add_assets_single_mode_uses_set_and_reports_replacement(mock_client, server):
    server.multiple = False
    server.add(DP_URN, "Campaigns")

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


SERVER_WITHOUT_SETTING_SCHEMA = build_schema(
    """
    type Query { appConfig: AppConfig }
    type AppConfig { featureFlags: FeatureFlagsConfig! }
    type FeatureFlagsConfig { readOnlyModeEnabled: Boolean! }
    """
)

SERVER_WITH_SETTING_SCHEMA = build_schema(
    """
    type Query { appConfig: AppConfig }
    type AppConfig { featureFlags: FeatureFlagsConfig! }
    type FeatureFlagsConfig {
        readOnlyModeEnabled: Boolean!
        multipleDataProductsPerAsset: Boolean!
    }
    """
)


def _app_config_through_projection(server, schema):
    projector = QueryProjector()
    projector._get_schema = lambda graph: schema
    flags = {"readOnlyModeEnabled": False, "multipleDataProductsPerAsset": True}

    def execute_graphql(**kwargs):
        if kwargs["operation_name"] != "appConfigDataProducts":
            return server.execute_graphql(**kwargs)
        assert kwargs.get("strip_unsupported_fields") is True
        query, _ = projector.adapt_query(kwargs["query"], Mock())
        if "{}" in query.replace(" ", ""):
            raise GraphError(
                "Invalid syntax with offending token '}' at line 1 column "
                f"{query.index('}') + 1}"
            )
        result = graphql_sync(
            schema, query, root_value={"appConfig": {"featureFlags": flags}}
        )
        if result.errors:
            raise GraphError(str([error.message for error in result.errors]))
        return result.data

    return execute_graphql


def test_add_assets_projected_query_on_server_without_setting_uses_single_mode(
    mock_client, server
):
    server.add(DP_URN, "Campaigns")
    mock_client._graph.execute_graphql.side_effect = _app_config_through_projection(
        server, SERVER_WITHOUT_SETTING_SCHEMA
    )

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A]
        )

    assert result["replaced_existing"] is True
    assert len(_calls(mock_client, "batchSetDataProduct")) == 1
    assert _calls(mock_client, "batchAddToDataProducts") == []


def test_remove_assets_projected_query_on_server_without_setting_uses_single_mode(
    mock_client, server
):
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])
    mock_client._graph.execute_graphql.side_effect = _app_config_through_projection(
        server, SERVER_WITHOUT_SETTING_SCHEMA
    )

    with DataHubContext(mock_client):
        result = remove_assets_from_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A]
        )

    assert result["removed"] == [ASSET_A]
    assert _calls(mock_client, "batchRemoveFromDataProducts") == []
    assert len(_calls(mock_client, "batchSetDataProduct")) == 1


def test_add_assets_projected_query_on_server_with_setting_uses_multi_mode(
    mock_client, server
):
    server.add(DP_URN, "Campaigns")
    mock_client._graph.execute_graphql.side_effect = _app_config_through_projection(
        server, SERVER_WITH_SETTING_SCHEMA
    )

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A]
        )

    assert result["replaced_existing"] is False
    assert len(_calls(mock_client, "batchAddToDataProducts")) == 1


def _app_config_fails_with(error):
    def execute_graphql(server, **kwargs):
        if kwargs["operation_name"] == "appConfigDataProducts":
            raise error
        return server.execute_graphql(**kwargs)

    return execute_graphql


UNDEFINED_FLAG_ERROR = GraphError(
    "Error executing graphql query: [{'message': \"Validation error "
    "(FieldUndefined@[appConfig/featureFlags/multipleDataProductsPerAsset]) : "
    "Field 'multipleDataProductsPerAsset' in type 'FeatureFlagsConfig' is "
    "undefined\", 'locations': [{'line': 1, 'column': 47}], "
    "'extensions': {'classification': 'ValidationError'}}]"
)


def test_add_assets_server_without_flag_falls_back_to_single_mode(mock_client, server):
    server.add(DP_URN, "Campaigns")
    fail = _app_config_fails_with(UNDEFINED_FLAG_ERROR)
    mock_client._graph.execute_graphql.side_effect = lambda **kw: fail(server, **kw)

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A]
        )

    assert result["replaced_existing"] is True
    assert len(_calls(mock_client, "batchSetDataProduct")) == 1
    assert _calls(mock_client, "batchAddToDataProducts") == []


def test_remove_assets_server_without_flag_falls_back_to_single_mode(
    mock_client, server
):
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])
    fail = _app_config_fails_with(UNDEFINED_FLAG_ERROR)
    mock_client._graph.execute_graphql.side_effect = lambda **kw: fail(server, **kw)

    with DataHubContext(mock_client):
        result = remove_assets_from_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A]
        )

    assert result["removed"] == [ASSET_A]
    assert _calls(mock_client, "batchRemoveFromDataProducts") == []
    assert len(_calls(mock_client, "batchSetDataProduct")) == 1


def test_add_assets_other_settings_error_raises(mock_client, server):
    server.add(DP_URN, "Campaigns")
    fail = _app_config_fails_with(GraphError("401 Unauthorized"))
    mock_client._graph.execute_graphql.side_effect = lambda **kw: fail(server, **kw)

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError, match="Unauthorized"):
            add_assets_to_data_product(data_product_urn=DP_URN, entity_urns=[ASSET_A])

    assert _calls(mock_client, "batchSetDataProduct") == []
    assert _calls(mock_client, "batchAddToDataProducts") == []


def test_add_assets_all_present_makes_no_mutation(mock_client, server):
    server.add(DP_URN, "Campaigns", assets=[ASSET_A, ASSET_B])

    with DataHubContext(mock_client):
        result = add_assets_to_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A, ASSET_B]
        )

    assert result["added"] == []
    assert result["already_present"] == [ASSET_A, ASSET_B]
    assert result["replaced_existing"] is False
    mock_client._graph.execute_graphql.assert_not_called()


def test_add_assets_mutation_returns_false(mock_client, server):
    server.add(DP_URN, "Campaigns")

    def refuse(**kwargs):
        if kwargs["operation_name"] == "batchAddToDataProducts":
            return {"batchAddToDataProducts": False}
        return server.execute_graphql(**kwargs)

    mock_client._graph.execute_graphql.side_effect = refuse

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError):
            add_assets_to_data_product(data_product_urn=DP_URN, entity_urns=[ASSET_A])


def test_remove_assets_multi_mode_removes_only_members(mock_client, server):
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])
    server.add(OTHER_DP_URN, "Retention", assets=[ASSET_A])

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
    assert server.assets(OTHER_DP_URN) == [ASSET_A]


def test_remove_assets_single_mode_unsets_members_only(mock_client, server):
    server.multiple = False
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])

    with DataHubContext(mock_client):
        result = remove_assets_from_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_A, ASSET_B]
        )

    assert result["removed"] == [ASSET_A]
    assert result["not_in_data_product"] == [ASSET_B]
    assert server.assets(DP_URN) == []
    assert _calls(mock_client, "batchRemoveFromDataProducts") == []
    set_input = _calls(mock_client, "batchSetDataProduct")[0].kwargs["variables"][
        "input"
    ]
    assert set_input == {"dataProductUrn": None, "resourceUrns": [ASSET_A]}


def test_remove_assets_single_mode_refuses_when_asset_in_other_product(
    mock_client, server
):
    server.multiple = False
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])
    server.add(OTHER_DP_URN, "Retention", assets=[ASSET_A])

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match=OTHER_DP_URN):
            remove_assets_from_data_product(
                data_product_urn=DP_URN, entity_urns=[ASSET_A]
            )

    assert _calls(mock_client, "batchSetDataProduct") == []
    assert server.assets(DP_URN) == [ASSET_A]
    assert server.assets(OTHER_DP_URN) == [ASSET_A]


def test_remove_assets_single_mode_errors_when_unset_did_not_remove(
    mock_client, server
):
    server.multiple = False
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])
    server.edges = {}

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError, match="still in data product"):
            remove_assets_from_data_product(
                data_product_urn=DP_URN, entity_urns=[ASSET_A]
            )

    assert len(_calls(mock_client, "batchSetDataProduct")) == 1
    assert server.assets(DP_URN) == [ASSET_A]


def test_remove_assets_none_present_makes_no_mutation(mock_client, server):
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])

    with DataHubContext(mock_client):
        result = remove_assets_from_data_product(
            data_product_urn=DP_URN, entity_urns=[ASSET_B]
        )

    assert result["removed"] == []
    assert result["not_in_data_product"] == [ASSET_B]
    mock_client._graph.execute_graphql.assert_not_called()


def test_asset_tools_reject_missing_data_product(mock_client, server):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            add_assets_to_data_product(data_product_urn=DP_URN, entity_urns=[ASSET_A])
        with pytest.raises(ValueError, match="does not exist"):
            remove_assets_from_data_product(
                data_product_urn=DP_URN, entity_urns=[ASSET_A]
            )


def test_asset_tools_reject_deleted_data_product(mock_client, server):
    server.add(DP_URN, "Campaigns", assets=[ASSET_A])
    server.deleted = {DP_URN}

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="deleted"):
            add_assets_to_data_product(data_product_urn=DP_URN, entity_urns=[ASSET_B])
        with pytest.raises(ValueError, match="deleted"):
            remove_assets_from_data_product(
                data_product_urn=DP_URN, entity_urns=[ASSET_A]
            )
    mock_client._graph.execute_graphql.assert_not_called()


def test_asset_tools_reject_bad_input(mock_client, server):
    server.add(DP_URN, "Campaigns")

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

"""create_data_product, add_assets_to_data_product and remove_assets_from_data_product."""

from typing import Any, Iterator, Optional
from unittest.mock import MagicMock

import pytest
import requests
from datahub.configuration.common import GraphError
from datahub.metadata.schema_classes import (
    DataProductAssociationClass,
    DataProductPropertiesClass,
    DomainsClass,
    StatusClass,
)
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from datahub_core_mcp_tools.graphql_helpers import with_datahub_client
from datahub_core_mcp_tools.mcp_server import register_tools
from datahub_core_mcp_tools.tool_groups import groups_for_tags
from datahub_core_mcp_tools.tools.data_products import (
    add_assets_to_data_product,
    create_data_product,
    remove_assets_from_data_product,
)

MARKETING = "urn:li:domain:marketing"
FINANCE = "urn:li:domain:finance"
CUSTOMER_360 = "urn:li:dataProduct:customer_360"
USERS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.users,PROD)"
ORDERS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.orders,PROD)"
DASHBOARD = "urn:li:dashboard:(looker,sales)"
NO_FIELD = GraphError(
    [
        {
            "message": "Validation error (FieldUndefined@[appConfig/featureFlags/"
            "multipleDataProductsPerAsset]) : Field 'multipleDataProductsPerAsset' "
            "in type 'FeatureFlagsConfig' is undefined"
        }
    ]
)


class FakeDataHub:
    """Domains and data products held in memory, behind a mock client's graph."""

    def __init__(self, graph: Any) -> None:
        self.domains = {MARKETING, FINANCE}
        # urn -> (name, domain, parent, assets)
        self.products: dict[str, tuple[str, str, Optional[str], list[str]]] = {}
        self.multiple_per_asset: object = True
        self.searchable: list[str] = []
        # Soft-deleted: every aspect survives, with status.removed set.
        self.deleted: set[str] = set()
        self.writes: list[tuple[str, dict]] = []
        self.write_error: Optional[Exception] = None
        # Another call makes the data product just before this one's create.
        self.made_meanwhile = False
        # The graph index's DataProductContains links per asset, where they
        # differ from the data products' own asset lists (index lag).
        self.links: dict[str, list[str]] = {}
        graph.exists.side_effect = self.exists
        graph.get_entity_semityped.side_effect = self.aspects
        graph.execute_graphql.side_effect = self.execute

    def product(
        self,
        urn: str,
        name: str,
        domain: str = MARKETING,
        parent: Optional[str] = None,
        assets: Optional[list[str]] = None,
    ) -> None:
        self.products[urn] = (name, domain, parent, list(assets or []))

    def exists(self, urn: str) -> bool:
        return (
            urn in self.domains
            or urn in self.products
            or not urn.startswith(("urn:li:domain:", "urn:li:dataProduct:"))
        )

    def aspects(self, urn: str) -> dict:
        if urn not in self.products:
            return {}
        name, domain, parent, assets = self.products[urn]
        return {
            "dataProductProperties": DataProductPropertiesClass(
                name=name,
                parentDataProduct=parent,
                assets=[DataProductAssociationClass(destinationUrn=a) for a in assets],
            ),
            "domains": DomainsClass(domains=[domain]),
            "status": StatusClass(removed=urn in self.deleted),
        }

    def linked(self, asset: str) -> list[str]:
        if asset in self.links:
            return self.links[asset]
        return [urn for urn, held in self.products.items() if asset in held[3]]

    def execute(self, **kw: Any) -> dict:
        operation = kw["operation_name"]
        if operation == "dataProductsContaining":
            asset = kw["variables"]["urn"]
            return {
                "entity": {
                    "urn": asset,
                    "relationships": {
                        "relationships": [
                            {"entity": {"urn": urn}} for urn in self.linked(asset)
                        ]
                    },
                }
            }
        if operation == "search":
            return {
                "searchAcrossEntities": {
                    "searchResults": [
                        {
                            "entity": {
                                "urn": urn,
                                "properties": {"name": self.products[urn][0]},
                            }
                        }
                        for urn in self.searchable
                    ]
                }
            }
        if operation == "dataProductMembershipMode":
            if isinstance(self.multiple_per_asset, Exception):
                raise self.multiple_per_asset
            return {
                "appConfig": {
                    "featureFlags": {
                        "multipleDataProductsPerAsset": self.multiple_per_asset
                    }
                }
            }
        variables = kw["variables"]["input"]
        self.writes.append((operation, variables))
        if self.write_error is not None:
            raise self.write_error
        if operation == "createDataProduct":
            urn = "urn:li:dataProduct:" + variables["id"]
            properties = variables["properties"]
            self.product(
                urn,
                properties["name"],
                variables["domainUrn"],
                properties.get("parentDataProduct"),
            )
            if self.made_meanwhile:
                raise GraphError([{"message": "This Data product already exists!"}])
            return {"createDataProduct": {"urn": urn}}
        if operation == "batchSetDataProduct" and variables["dataProductUrn"] is None:
            # GMS's unset: out of every data product the index links it to.
            for asset in variables["resourceUrns"]:
                for urn in self.linked(asset):
                    self.products[urn][3].remove(asset)
        return {operation: True}


@pytest.fixture
def datahub() -> Iterator[FakeDataHub]:
    client = MagicMock()
    fake = FakeDataHub(client._graph)
    with with_datahub_client(client):
        yield fake


# ---------------------------------------------------------------------------
# create_data_product
# ---------------------------------------------------------------------------


def test_create_a_data_product_in_a_domain(datahub: FakeDataHub) -> None:
    result = create_data_product(
        domain_urn=MARKETING, name=" Customer 360 ", description="All customers"
    )

    assert result["success"] is True
    assert result["created"] is True
    assert "note" not in result
    [(operation, sent)] = datahub.writes
    assert operation == "createDataProduct"
    assert result["data_product_urn"] == f"urn:li:dataProduct:{sent['id']}"
    assert sent["domainUrn"] == MARKETING
    assert sent["properties"] == {
        "name": "Customer 360",
        "description": "All customers",
    }


def test_a_repeated_create_returns_the_same_data_product(datahub: FakeDataHub) -> None:
    first = create_data_product(domain_urn=MARKETING, name="Customer 360")

    # The search index lags the write: the repeat must find it by its id.
    second = create_data_product(
        domain_urn=MARKETING, name="Customer 360", description="later"
    )

    assert second["data_product_urn"] == first["data_product_urn"]
    assert second["created"] is False
    assert "description was not applied" in second["note"]
    assert len(datahub.writes) == 1


def test_the_same_name_in_another_domain_or_parent_is_a_new_data_product(
    datahub: FakeDataHub,
) -> None:
    first = create_data_product(domain_urn=MARKETING, name="Customer 360")
    other_domain = create_data_product(domain_urn=FINANCE, name="Customer 360")
    child = create_data_product(
        domain_urn=MARKETING,
        name="Customer 360",
        parent_data_product_urn=first["data_product_urn"],
    )

    urns = {r["data_product_urn"] for r in (first, other_domain, child)}
    assert len(urns) == 3
    assert other_domain["created"] and child["created"]
    assert (
        datahub.writes[-1][1]["properties"]["parentDataProduct"]
        == (first["data_product_urn"])
    )


def test_a_same_named_sibling_made_elsewhere_is_returned(datahub: FakeDataHub) -> None:
    # Made in the UI, with a random id; GMS would accept a second one.
    datahub.product("urn:li:dataProduct:c360-eu", "Customer 360 EU")
    datahub.product(CUSTOMER_360, "Customer 360")
    datahub.searchable = ["urn:li:dataProduct:c360-eu", CUSTOMER_360]

    result = create_data_product(domain_urn=MARKETING, name="Customer 360")

    assert result == {
        "success": True,
        "data_product_urn": CUSTOMER_360,
        "created": False,
    }
    assert datahub.writes == []


def test_a_same_named_data_product_under_another_parent_is_not_a_sibling(
    datahub: FakeDataHub,
) -> None:
    datahub.product("urn:li:dataProduct:parent", "Parent")
    datahub.product(CUSTOMER_360, "Customer 360", parent="urn:li:dataProduct:parent")
    datahub.searchable = [CUSTOMER_360]

    result = create_data_product(domain_urn=MARKETING, name="Customer 360")

    assert result["created"] is True
    assert result["data_product_urn"] != CUSTOMER_360


def test_a_data_product_renamed_away_from_its_id_does_not_block_a_new_one(
    datahub: FakeDataHub,
) -> None:
    first = create_data_product(domain_urn=MARKETING, name="Customer 360")
    datahub.product(first["data_product_urn"], "Renamed")

    second = create_data_product(domain_urn=MARKETING, name="Customer 360")
    again = create_data_product(domain_urn=MARKETING, name="Customer 360")

    assert second["created"] is True
    assert second["data_product_urn"] != first["data_product_urn"]
    assert again == {
        "success": True,
        "data_product_urn": second["data_product_urn"],
        "created": False,
    }


def test_a_refused_id_holding_this_data_product_returns_it(
    datahub: FakeDataHub,
) -> None:
    # An overlapping call made it between the read and the write.
    datahub.made_meanwhile = True

    result = create_data_product(domain_urn=MARKETING, name="Customer 360")

    [(_, sent)] = datahub.writes
    assert result == {
        "success": True,
        "data_product_urn": f"urn:li:dataProduct:{sent['id']}",
        "created": False,
    }


def test_other_create_refusals_reach_the_caller(
    datahub: FakeDataHub,
) -> None:
    datahub.write_error = GraphError(
        [{"message": "Unauthorized to perform this action."}]
    )

    with pytest.raises(ToolError, match="rejected createDataProduct: Unauthorized"):
        create_data_product(domain_urn=MARKETING, name="Customer 360")


def test_a_soft_deleted_data_product_at_the_derived_id_is_not_returned(
    datahub: FakeDataHub,
) -> None:
    # Creating into its id would leave it deleted, hiding the new one.
    first = create_data_product(domain_urn=MARKETING, name="Customer 360")
    datahub.deleted.add(first["data_product_urn"])

    second = create_data_product(domain_urn=MARKETING, name="Customer 360")

    assert second["created"] is True
    assert second["data_product_urn"] != first["data_product_urn"]


def test_a_soft_deleted_namesake_found_by_search_is_skipped(
    datahub: FakeDataHub,
) -> None:
    datahub.product(CUSTOMER_360, "Customer 360")
    datahub.deleted.add(CUSTOMER_360)
    datahub.searchable = [CUSTOMER_360]

    result = create_data_product(domain_urn=MARKETING, name="Customer 360")

    assert result["created"] is True
    assert result["data_product_urn"] != CUSTOMER_360


def test_a_soft_deleted_data_product_is_not_found(datahub: FakeDataHub) -> None:
    datahub.product(CUSTOMER_360, "Customer 360", assets=[USERS])
    datahub.deleted.add(CUSTOMER_360)

    for tool in (add_assets_to_data_product, remove_assets_from_data_product):
        with pytest.raises(ToolError, match="has been deleted"):
            tool(data_product_urn=CUSTOMER_360, entity_urns=[USERS, ORDERS])
    with pytest.raises(ToolError, match="has been deleted"):
        create_data_product(
            domain_urn=MARKETING, name="Orders", parent_data_product_urn=CUSTOMER_360
        )

    assert datahub.writes == []


def test_a_create_without_a_reply_names_the_data_product_to_check(
    datahub: FakeDataHub,
) -> None:
    datahub.write_error = requests.ReadTimeout("read timed out")

    with pytest.raises(ToolError) as raised:
        create_data_product(domain_urn=MARKETING, name="Customer 360")

    sent = datahub.writes[0][1]
    assert "may or may not have been applied" in str(raised.value)
    assert f"urn:li:dataProduct:{sent['id']}" in str(raised.value)


def test_a_server_without_parent_data_products_says_so(datahub: FakeDataHub) -> None:
    datahub.product(CUSTOMER_360, "Customer 360")
    # graphql-java's wording for an input field the schema does not have.
    datahub.write_error = GraphError(
        [
            {
                "message": "Variable 'input' has an invalid value: The variables "
                "input contains a field name 'parentDataProduct' that is not "
                "defined for input object type 'CreateDataProductPropertiesInput' ",
                "extensions": {"classification": "ValidationError"},
            }
        ]
    )

    with pytest.raises(ToolError, match="DataHub 1.8.0 or later"):
        create_data_product(
            domain_urn=MARKETING,
            name="Orders",
            parent_data_product_urn=CUSTOMER_360,
        )


def test_other_refusals_naming_the_parent_keep_their_reason(
    datahub: FakeDataHub,
) -> None:
    # The resolver quotes the whole input, parentDataProduct included, in
    # failures that have nothing to do with the server's version.
    datahub.product(CUSTOMER_360, "Customer 360")
    datahub.write_error = GraphError(
        [
            {
                "message": "Unauthorized to perform this action. Failed to create "
                "a new DataProduct from input {properties={name=Orders, "
                f"parentDataProduct={CUSTOMER_360}}}}}"
            }
        ]
    )

    with pytest.raises(ToolError) as raised:
        create_data_product(
            domain_urn=MARKETING,
            name="Orders",
            parent_data_product_urn=CUSTOMER_360,
        )

    assert "rejected createDataProduct: Unauthorized" in str(raised.value)
    assert "1.8.0" not in str(raised.value)


@pytest.mark.parametrize(
    ("domain", "name", "parent", "error"),
    [
        (MARKETING, "  ", None, "`name` is required"),
        ("urn:li:domain:gone", "Orders", None, "does not exist"),
        ("urn:li:tag:marketing", "Orders", None, "must be a domain URN"),
        (MARKETING, "Orders", "urn:li:dataProduct:gone", "does not exist"),
        (MARKETING, "Orders", MARKETING, "must be a data product URN"),
    ],
)
def test_invalid_arguments_create_nothing(
    datahub: FakeDataHub,
    domain: str,
    name: str,
    parent: Optional[str],
    error: str,
) -> None:
    with pytest.raises(ToolError, match=error):
        create_data_product(
            domain_urn=domain, name=name, parent_data_product_urn=parent
        )

    assert datahub.writes == []


# ---------------------------------------------------------------------------
# add_assets_to_data_product / remove_assets_from_data_product
# ---------------------------------------------------------------------------


def test_add_keeps_other_memberships_when_assets_may_have_several(
    datahub: FakeDataHub,
) -> None:
    datahub.product(CUSTOMER_360, "Customer 360", assets=[USERS])

    result = add_assets_to_data_product(
        data_product_urn=CUSTOMER_360, entity_urns=[USERS, ORDERS, DASHBOARD, ORDERS]
    )

    assert result["success"] is True
    assert result["added"] == [ORDERS, DASHBOARD]
    assert result["already_present"] == [USERS]
    assert result["replaced_existing"] is False
    assert datahub.writes == [
        (
            "batchAddToDataProducts",
            {"dataProductUrns": [CUSTOMER_360], "resourceUrns": [ORDERS, DASHBOARD]},
        )
    ]


@pytest.mark.parametrize("mode", [False, NO_FIELD])
def test_add_moves_assets_when_the_server_keeps_one_data_product_per_asset(
    datahub: FakeDataHub, mode: object
) -> None:
    # A GMS older than the setting has single membership only.
    datahub.product(CUSTOMER_360, "Customer 360")
    datahub.multiple_per_asset = mode

    result = add_assets_to_data_product(
        data_product_urn=CUSTOMER_360, entity_urns=[ORDERS]
    )

    assert result["added"] == [ORDERS]
    assert result["replaced_existing"] is True
    assert "left any other data product" in result["message"]
    assert datahub.writes == [
        (
            "batchSetDataProduct",
            {"dataProductUrn": CUSTOMER_360, "resourceUrns": [ORDERS]},
        )
    ]


def test_adding_assets_already_present_writes_nothing(datahub: FakeDataHub) -> None:
    datahub.product(CUSTOMER_360, "Customer 360", assets=[USERS, ORDERS])
    datahub.multiple_per_asset = False

    result = add_assets_to_data_product(
        data_product_urn=CUSTOMER_360, entity_urns=[ORDERS, USERS]
    )

    assert result["added"] == []
    assert result["already_present"] == [ORDERS, USERS]
    assert result["replaced_existing"] is False
    assert datahub.writes == []


def test_remove_takes_assets_out_of_this_data_product_only(
    datahub: FakeDataHub,
) -> None:
    datahub.product(CUSTOMER_360, "Customer 360", assets=[USERS, ORDERS])

    result = remove_assets_from_data_product(
        data_product_urn=CUSTOMER_360, entity_urns=[ORDERS, DASHBOARD]
    )

    assert result["success"] is True
    assert result["removed"] == [ORDERS]
    assert result["not_in_data_product"] == [DASHBOARD]
    assert datahub.writes == [
        (
            "batchRemoveFromDataProducts",
            {"dataProductUrns": [CUSTOMER_360], "resourceUrns": [ORDERS]},
        )
    ]


def test_remove_unsets_on_a_server_with_one_data_product_per_asset(
    datahub: FakeDataHub,
) -> None:
    datahub.product(CUSTOMER_360, "Customer 360", assets=[ORDERS])
    datahub.multiple_per_asset = False

    result = remove_assets_from_data_product(
        data_product_urn=CUSTOMER_360, entity_urns=[ORDERS]
    )

    assert result["removed"] == [ORDERS]
    assert datahub.writes == [
        ("batchSetDataProduct", {"dataProductUrn": None, "resourceUrns": [ORDERS]})
    ]
    assert datahub.products[CUSTOMER_360][3] == []


def test_single_mode_remove_refuses_an_asset_linked_to_another_data_product(
    datahub: FakeDataHub,
) -> None:
    # Unsetting would take ORDERS out of the other data product too.
    other = "urn:li:dataProduct:orders"
    datahub.product(CUSTOMER_360, "Customer 360", assets=[USERS, ORDERS])
    datahub.product(other, "Orders", assets=[ORDERS])
    datahub.multiple_per_asset = False

    with pytest.raises(ToolError) as raised:
        remove_assets_from_data_product(
            data_product_urn=CUSTOMER_360, entity_urns=[USERS, ORDERS]
        )

    assert "nothing was removed" in str(raised.value)
    assert f"{ORDERS} (also in {other})" in str(raised.value)
    assert datahub.writes == []
    assert datahub.products[other][3] == [ORDERS]


def test_single_mode_remove_reports_assets_the_lagging_index_missed(
    datahub: FakeDataHub,
) -> None:
    # The index has no link for ORDERS yet, so GMS's unset skips it and still
    # answers true: the read-back must catch it.
    datahub.product(CUSTOMER_360, "Customer 360", assets=[USERS, ORDERS])
    datahub.links[ORDERS] = []
    datahub.multiple_per_asset = False

    with pytest.raises(ToolError) as raised:
        remove_assets_from_data_product(
            data_product_urn=CUSTOMER_360, entity_urns=[USERS, ORDERS]
        )

    message = str(raised.value)
    assert f"still in {CUSTOMER_360}: {ORDERS}." in message
    assert f"Removed: {USERS}." in message
    assert datahub.products[CUSTOMER_360][3] == [ORDERS]


def test_removing_assets_not_in_the_data_product_writes_nothing(
    datahub: FakeDataHub,
) -> None:
    datahub.product(CUSTOMER_360, "Customer 360", assets=[USERS])

    result = remove_assets_from_data_product(
        data_product_urn=CUSTOMER_360, entity_urns=[ORDERS]
    )

    assert result["removed"] == []
    assert result["not_in_data_product"] == [ORDERS]
    assert datahub.writes == []


@pytest.mark.parametrize(
    ("data_product", "entity_urns", "error"),
    [
        ("urn:li:dataProduct:gone", [USERS], "does not exist"),
        (MARKETING, [USERS], "must be a data product URN"),
        (CUSTOMER_360, [], "at least one asset"),
        (CUSTOMER_360, [USERS, "users"], r"entity_urns\[1\]"),
    ],
)
def test_invalid_asset_changes_write_nothing(
    datahub: FakeDataHub, data_product: str, entity_urns: list[str], error: str
) -> None:
    datahub.product(CUSTOMER_360, "Customer 360")

    for tool in (add_assets_to_data_product, remove_assets_from_data_product):
        with pytest.raises(ToolError, match=error):
            tool(data_product_urn=data_product, entity_urns=entity_urns)

    assert datahub.writes == []


def test_a_write_gms_refuses_reports_its_reason(datahub: FakeDataHub) -> None:
    datahub.product(CUSTOMER_360, "Customer 360")
    datahub.write_error = GraphError(
        [{"message": "Unauthorized to perform this action.", "extensions": {}}]
    )

    with pytest.raises(ToolError, match="rejected batchAddToDataProducts"):
        add_assets_to_data_product(data_product_urn=CUSTOMER_360, entity_urns=[USERS])


async def test_registered_as_write_tools() -> None:
    mcp = FastMCP("t")
    register_tools(mcp, is_oss=True)

    async with Client(mcp) as client:
        tools = {t.name: t for t in await client.list_tools()}

    for name in (
        "move_domain",
        "create_data_product",
        "add_assets_to_data_product",
        "remove_assets_from_data_product",
    ):
        tool = tools[name]
        assert tool.annotations is not None
        assert tool.annotations.read_only_hint is False
        assert tool.annotations.idempotent_hint is True
        assert groups_for_tags(tool.meta["fastmcp"]["tags"]) == ["write_metadata"]
    assert tools["create_data_product"].annotations.destructive_hint is False
    assert tools["add_assets_to_data_product"].annotations.destructive_hint is True
    entity_urns = tools["add_assets_to_data_product"].input_schema["properties"][
        "entity_urns"
    ]
    assert entity_urns["type"] == "array"

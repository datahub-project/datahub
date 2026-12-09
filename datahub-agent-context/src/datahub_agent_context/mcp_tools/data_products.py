"""Data product management tools for DataHub MCP server."""

import logging
import uuid
from typing import Any, Dict, List, Optional, Tuple

from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import DataProductPropertiesClass
from datahub.metadata.urns import Urn
from datahub_agent_context.context import get_graph
from datahub_agent_context.mcp_tools.base import execute_graphql
from datahub_agent_context.mcp_tools.domains import _validate_domain_urn

logger = logging.getLogger(__name__)

_GET_DATA_PRODUCT_QUERY = """
    query getDataProduct($urn: String!) {
        entity(urn: $urn) {
            urn
            type
            ... on DataProduct {
                properties {
                    name
                    parentDataProduct {
                        urn
                    }
                }
                domain {
                    domain {
                        urn
                    }
                }
            }
        }
    }
"""


def _get_data_product(
    graph: DataHubGraph, data_product_urn: str
) -> Optional[Dict[str, Any]]:
    """Return the data product entity, or None if none exists at this URN."""
    result = execute_graphql(
        graph,
        query=_GET_DATA_PRODUCT_QUERY,
        variables={"urn": data_product_urn},
        operation_name="getDataProduct",
    )
    entity = result.get("entity")
    if (
        not entity
        or entity.get("type") != "DATA_PRODUCT"
        or not entity.get("properties")
    ):
        return None
    return entity


def _parent_urn(data_product: Dict[str, Any]) -> Optional[str]:
    parent = (data_product.get("properties") or {}).get("parentDataProduct")
    return parent.get("urn") if parent else None


def _domain_urn(data_product: Dict[str, Any]) -> Optional[str]:
    association = data_product.get("domain") or {}
    domain = association.get("domain") or {}
    return domain.get("urn")


def _find_data_product_by_name(
    graph: DataHubGraph,
    domain_urn: str,
    name: str,
    parent_data_product_urn: Optional[str],
) -> Optional[str]:
    """Find a data product with exactly this name, domain and parent."""
    query = """
        query searchDataProductsByName($input: SearchAcrossEntitiesInput!) {
            searchAcrossEntities(input: $input) {
                searchResults {
                    entity {
                        urn
                        type
                        ... on DataProduct {
                            properties {
                                name
                                parentDataProduct {
                                    urn
                                }
                            }
                            domain {
                                domain {
                                    urn
                                }
                            }
                        }
                    }
                }
            }
        }
    """
    result = execute_graphql(
        graph,
        query=query,
        variables={
            "input": {
                "types": ["DATA_PRODUCT"],
                "query": name,
                "start": 0,
                "count": 100,
                "orFilters": [{"and": [{"field": "domains", "values": [domain_urn]}]}],
            }
        },
        operation_name="searchDataProductsByName",
    )
    search = result.get("searchAcrossEntities") or {}
    for item in search.get("searchResults") or []:
        entity = item.get("entity") or {}
        properties = entity.get("properties") or {}
        if (
            properties.get("name") == name
            and _domain_urn(entity) == domain_urn
            and _parent_urn(entity) == parent_data_product_urn
        ):
            return entity["urn"]
    return None


_DATA_PRODUCT_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:li:dataProduct")

# How many derived ids create_data_product tries for one domain, name and parent.
_DATA_PRODUCT_ID_SLOTS = 10


def _data_product_urn_for(
    domain_urn: str, name: str, parent_data_product_urn: Optional[str], slot: int
) -> str:
    """The URN create_data_product tries in ``slot`` for ``name`` in the domain.

    Derived rather than random so a retried create resolves to the same data
    product, and the same way DataHub's other MCP tools derive it, so a data
    product made by either is found by the other. If the slot's id is taken by a
    data product that has since been renamed or moved, the next slot is tried.
    """
    key = f"{domain_urn}/{parent_data_product_urn or ''}/{name}" + (
        f"#{slot}" if slot else ""
    )
    return f"urn:li:dataProduct:{uuid.uuid5(_DATA_PRODUCT_ID_NAMESPACE, key)}"


def _find_existing_data_product(
    graph: DataHubGraph,
    domain_urn: str,
    name: str,
    parent_data_product_urn: Optional[str],
) -> Tuple[Optional[Dict[str, str]], Optional[str]]:
    """Look for a data product that a create with these inputs should resolve to.

    Returns (existing, free_urn). The derived ids are read from primary storage,
    so they find a data product created moments ago by a retried call before
    search has indexed it. The name search then finds data products created
    elsewhere under a random id. free_urn is the first derived id that no data
    product holds.
    """
    note = (
        f"Data product '{name}' already exists in domain {domain_urn}"
        + (
            f" under parent {parent_data_product_urn}"
            if parent_data_product_urn
            else ""
        )
        + "; returned the existing data product."
    )
    free_urn: Optional[str] = None
    for slot in range(_DATA_PRODUCT_ID_SLOTS):
        urn = _data_product_urn_for(domain_urn, name, parent_data_product_urn, slot)
        data_product = _get_data_product(graph, urn)
        if data_product is None:
            free_urn = urn
            break
        if (
            data_product["properties"].get("name") == name
            and _domain_urn(data_product) == domain_urn
            and _parent_urn(data_product) == parent_data_product_urn
        ):
            return {"data_product_urn": urn, "note": note}, None
    else:
        raise ValueError(
            f"Every id create_data_product derives for '{name}' in {domain_urn} is "
            f"held by a data product that has since been renamed or moved. Create "
            f"this data product in the DataHub UI, or pick another name."
        )

    by_name = _find_data_product_by_name(
        graph, domain_urn, name, parent_data_product_urn
    )
    if by_name is not None:
        return {"data_product_urn": by_name, "note": note}, None
    return None, free_urn


def create_data_product(
    domain_urn: str,
    name: str,
    description: Optional[str] = None,
    parent_data_product_urn: Optional[str] = None,
) -> dict:
    """Create a data product in a domain, or return the existing one with the same name.

    A data product is a curated, consumable group of data assets (tables,
    dashboards, pipelines) owned by a domain. This call is idempotent: if a data
    product with exactly this name already exists in the same domain with the
    same parent data product, it is returned with created=false instead of a
    duplicate being made. The new data product's id is derived from the domain,
    name and parent (the same way DataHub's other MCP tools derive it), so
    retrying a create that timed out cannot produce a second data product.

    Args:
        domain_urn: URN of the domain the data product belongs to
            (e.g. "urn:li:domain:marketing")
        name: Display name of the data product (exact, case-sensitive match is
            used to find an existing data product)
        description: Optional description of the data product
        parent_data_product_urn: Optional URN of a parent data product to nest
            this one under

    Returns:
        Dictionary with:
        - success: True
        - data_product_urn: URN of the created or existing data product
        - created: True if a new data product was created, False if an existing
          one was returned
        - note: Present when an existing data product was returned, explaining why

    Examples:
        create_data_product(
            domain_urn="urn:li:domain:marketing",
            name="Campaign Performance",
            description="Curated tables for campaign reporting",
        )
    """
    graph = get_graph()
    if not domain_urn:
        raise ValueError("domain_urn cannot be empty")
    name = (name or "").strip()
    if not name:
        raise ValueError("name cannot be empty")

    _validate_domain_urn(domain_urn)

    parent_data_product_urn = parent_data_product_urn or None
    if parent_data_product_urn:
        try:
            parent = _get_data_product(graph, parent_data_product_urn)
        except Exception as e:
            raise ValueError(
                f"Failed to validate parent data product URN: {str(e)}"
            ) from e
        if parent is None:
            raise ValueError(
                f"Parent data product does not exist in DataHub: {parent_data_product_urn}"
            )

    try:
        existing, free_urn = _find_existing_data_product(
            graph, domain_urn, name, parent_data_product_urn
        )
    except ValueError:
        raise
    except Exception as e:
        raise RuntimeError(f"Error looking up existing data products: {str(e)}") from e
    if existing is not None:
        return {"success": True, "created": False, **existing}
    assert free_urn is not None

    mutation = """
        mutation createDataProduct($input: CreateDataProductInput!) {
            createDataProduct(input: $input) {
                urn
            }
        }
    """
    properties: Dict[str, Any] = {"name": name, "description": description}
    if parent_data_product_urn:
        properties["parentDataProduct"] = parent_data_product_urn
    variables = {
        "input": {
            "id": free_urn[len("urn:li:dataProduct:") :],
            "domainUrn": domain_urn,
            "properties": properties,
        }
    }

    try:
        result = execute_graphql(
            graph,
            query=mutation,
            variables=variables,
            operation_name="createDataProduct",
        )
    except Exception as e:
        # A concurrent or retried call may have created the data product between
        # the lookup and the create, in which case GMS rejects the duplicate id.
        try:
            existing, _ = _find_existing_data_product(
                graph, domain_urn, name, parent_data_product_urn
            )
        except Exception:
            existing = None
        if existing is not None:
            return {"success": True, "created": False, **existing}
        raise RuntimeError(f"Error creating data product: {str(e)}") from e

    created = result.get("createDataProduct") or {}
    data_product_urn = created.get("urn")
    if not data_product_urn:
        raise RuntimeError("Failed to create data product - operation returned no URN")

    return {"success": True, "data_product_urn": data_product_urn, "created": True}


def _validate_entity_urns(entity_urns: List[str]) -> List[str]:
    """Check each URN parses and return them de-duplicated in input order."""
    if not entity_urns:
        raise ValueError("entity_urns cannot be empty")
    unique: List[str] = []
    for urn in entity_urns:
        try:
            Urn.from_string(urn)
        except Exception as e:
            raise ValueError(f"Invalid entity URN: {urn}") from e
        if urn not in unique:
            unique.append(urn)
    return unique


def _get_data_product_assets(graph: DataHubGraph, data_product_urn: str) -> List[str]:
    """Return the URNs of the assets in a data product.

    Reads the data product's own asset list rather than search or graph edges,
    so assets added or removed moments ago are reflected.
    """
    try:
        parsed = Urn.from_string(data_product_urn)
    except Exception as e:
        raise ValueError(f"Invalid data product URN: {data_product_urn}") from e
    if parsed.entity_type != "dataProduct":
        raise ValueError(f"The URN is not a data product: {data_product_urn}")

    try:
        properties = graph.get_aspect(data_product_urn, DataProductPropertiesClass)
    except Exception as e:
        raise RuntimeError(
            f"Error reading data product {data_product_urn}: {str(e)}"
        ) from e
    if properties is None:
        raise ValueError(
            f"Data product does not exist in DataHub: {data_product_urn}. "
            f"Please use the search tool with entity_type filter to find existing "
            f"data products, or create it first with create_data_product."
        )
    return [str(asset.destinationUrn) for asset in properties.assets or []]


def _multiple_data_products_per_asset(graph: DataHubGraph) -> bool:
    """Whether this DataHub lets one asset belong to several data products.

    Older servers do not report the flag and only support one data product per
    asset, so a missing value means single mode.
    """
    query = """
        query appConfigDataProducts {
            appConfig {
                featureFlags {
                    multipleDataProductsPerAsset
                }
            }
        }
    """
    try:
        result = execute_graphql(
            graph, query=query, operation_name="appConfigDataProducts"
        )
    except Exception as e:
        raise RuntimeError(
            f"Error reading DataHub data product settings: {str(e)}"
        ) from e
    feature_flags = (result.get("appConfig") or {}).get("featureFlags") or {}
    return bool(feature_flags.get("multipleDataProductsPerAsset", False))


def add_assets_to_data_product(
    data_product_urn: str,
    entity_urns: List[str],
) -> dict:
    """Add data assets (datasets, dashboards, charts, pipelines, ...) to a data product.

    Assets already in the data product are skipped and listed in already_present.
    How the rest are added depends on the DataHub server:
    - If it allows an asset to belong to several data products, the assets are
      added and keep their other data product memberships.
    - Otherwise each asset can belong to only one data product, so adding it here
      moves it out of any other data product it was in (replaced_existing=true).

    Args:
        data_product_urn: URN of the data product (e.g. "urn:li:dataProduct:campaign-performance")
        entity_urns: URNs of the assets to add

    Returns:
        Dictionary with:
        - success: True
        - added: URNs that were added
        - already_present: URNs that were already in the data product and were skipped
        - replaced_existing: True if the server allows one data product per asset
          and assets were added, so any other data product membership they had
          was replaced
        - message: Summary of what happened

    Examples:
        add_assets_to_data_product(
            data_product_urn="urn:li:dataProduct:campaign-performance",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.campaigns,PROD)",
            ],
        )
    """
    graph = get_graph()
    if not data_product_urn:
        raise ValueError("data_product_urn cannot be empty")
    urns = _validate_entity_urns(entity_urns)

    current_assets = set(_get_data_product_assets(graph, data_product_urn))
    already_present = [urn for urn in urns if urn in current_assets]
    to_add = [urn for urn in urns if urn not in current_assets]

    if not to_add:
        return {
            "success": True,
            "added": [],
            "already_present": already_present,
            "replaced_existing": False,
            "message": (
                f"All {len(already_present)} asset(s) are already in data product "
                f"{data_product_urn}; nothing to add"
            ),
        }

    multiple = _multiple_data_products_per_asset(graph)
    if multiple:
        mutation = """
            mutation batchAddToDataProducts($input: BatchSetDataProductsInput!) {
                batchAddToDataProducts(input: $input)
            }
        """
        operation_name = "batchAddToDataProducts"
        variables: Dict[str, Any] = {
            "input": {"dataProductUrns": [data_product_urn], "resourceUrns": to_add}
        }
    else:
        mutation = """
            mutation batchSetDataProduct($input: BatchSetDataProductInput!) {
                batchSetDataProduct(input: $input)
            }
        """
        operation_name = "batchSetDataProduct"
        variables = {
            "input": {"dataProductUrn": data_product_urn, "resourceUrns": to_add}
        }

    try:
        result = execute_graphql(
            graph,
            query=mutation,
            variables=variables,
            operation_name=operation_name,
        )
    except Exception as e:
        raise RuntimeError(f"Error adding assets to data product: {str(e)}") from e
    if not result.get(operation_name, False):
        raise RuntimeError(
            "Failed to add assets to data product - operation returned false"
        )

    message = f"Added {len(to_add)} asset(s) to data product {data_product_urn}"
    if already_present:
        message += f"; {len(already_present)} were already in it"
    if not multiple:
        message += (
            ". This DataHub allows one data product per asset, so the added "
            "assets were moved out of any other data product they were in"
        )
    return {
        "success": True,
        "added": to_add,
        "already_present": already_present,
        "replaced_existing": not multiple,
        "message": message,
    }


def remove_assets_from_data_product(
    data_product_urn: str,
    entity_urns: List[str],
) -> dict:
    """Remove data assets from a data product.

    Only membership in this data product is removed; other data products an asset
    belongs to are not touched. Assets that are not in this data product are
    skipped and listed in not_in_data_product.

    Args:
        data_product_urn: URN of the data product (e.g. "urn:li:dataProduct:campaign-performance")
        entity_urns: URNs of the assets to remove

    Returns:
        Dictionary with:
        - success: True
        - removed: URNs that were removed
        - not_in_data_product: URNs that were not in the data product and were skipped
        - message: Summary of what happened

    Examples:
        remove_assets_from_data_product(
            data_product_urn="urn:li:dataProduct:campaign-performance",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.old_table,PROD)",
            ],
        )
    """
    graph = get_graph()
    if not data_product_urn:
        raise ValueError("data_product_urn cannot be empty")
    urns = _validate_entity_urns(entity_urns)

    current_assets = set(_get_data_product_assets(graph, data_product_urn))
    to_remove = [urn for urn in urns if urn in current_assets]
    not_in_data_product = [urn for urn in urns if urn not in current_assets]

    if not to_remove:
        return {
            "success": True,
            "removed": [],
            "not_in_data_product": not_in_data_product,
            "message": (
                f"None of the {len(not_in_data_product)} asset(s) are in data product "
                f"{data_product_urn}; nothing to remove"
            ),
        }

    if _multiple_data_products_per_asset(graph):
        mutation = """
            mutation batchRemoveFromDataProducts($input: BatchSetDataProductsInput!) {
                batchRemoveFromDataProducts(input: $input)
            }
        """
        operation_name = "batchRemoveFromDataProducts"
        variables: Dict[str, Any] = {
            "input": {"dataProductUrns": [data_product_urn], "resourceUrns": to_remove}
        }
    else:
        # With one data product per asset, unsetting the asset's data product
        # removes it from this one only, because it cannot be in any other.
        # batchRemoveFromDataProducts is rejected by GMS in this mode. GMS finds
        # the asset's data product through graph edges, so an asset added moments
        # before may not be unset until the graph index catches up.
        mutation = """
            mutation batchSetDataProduct($input: BatchSetDataProductInput!) {
                batchSetDataProduct(input: $input)
            }
        """
        operation_name = "batchSetDataProduct"
        variables = {"input": {"dataProductUrn": None, "resourceUrns": to_remove}}

    try:
        result = execute_graphql(
            graph,
            query=mutation,
            variables=variables,
            operation_name=operation_name,
        )
    except Exception as e:
        raise RuntimeError(f"Error removing assets from data product: {str(e)}") from e
    if not result.get(operation_name, False):
        raise RuntimeError(
            "Failed to remove assets from data product - operation returned false"
        )

    message = f"Removed {len(to_remove)} asset(s) from data product {data_product_urn}"
    if not_in_data_product:
        message += f"; {len(not_in_data_product)} were not in it"
    return {
        "success": True,
        "removed": to_remove,
        "not_in_data_product": not_in_data_product,
        "message": message,
    }

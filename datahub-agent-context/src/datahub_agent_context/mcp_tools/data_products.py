"""Data product management tools for DataHub MCP server."""

import logging
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from datahub.ingestion.graph.client import DataHubGraph, RelationshipDirection
from datahub.metadata.schema_classes import DataProductPropertiesClass, DomainsClass
from datahub.metadata.urns import Urn
from datahub_agent_context.context import get_graph
from datahub_agent_context.mcp_tools.base import execute_graphql
from datahub_agent_context.mcp_tools.domains import (
    _is_soft_deleted,
    _require_live_domain,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _DataProductState:
    name: Optional[str]
    domain_urn: Optional[str]
    parent_urn: Optional[str]
    deleted: bool


def _get_data_product(
    graph: DataHubGraph, data_product_urn: str
) -> Optional[_DataProductState]:
    """Return a data product's name, domain, parent and deleted flag, or None if
    it does not exist.

    Read from the data product's own aspects rather than GraphQL entity
    resolution, which returns null for a parent or domain the caller cannot view
    and would make an existing data product look like it has no parent.
    """
    properties = graph.get_aspect(data_product_urn, DataProductPropertiesClass)
    if properties is None:
        return None
    domains = graph.get_aspect(data_product_urn, DomainsClass)
    domain_urn = domains.domains[0] if domains and domains.domains else None
    return _DataProductState(
        name=properties.name,
        domain_urn=domain_urn,
        parent_urn=properties.parentDataProduct,
        deleted=_is_soft_deleted(graph, data_product_urn),
    )


def _matches(
    state: Optional[_DataProductState],
    domain_urn: str,
    name: str,
    parent_data_product_urn: Optional[str],
) -> bool:
    return (
        state is not None
        and not state.deleted
        and state.name == name
        and state.domain_urn == domain_urn
        and state.parent_urn == parent_data_product_urn
    )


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
                        ... on DataProduct {
                            properties {
                                name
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
        if (entity.get("properties") or {}).get("name") != name:
            continue
        # Confirm domain and parent from the aspects: the search index can lag,
        # and GraphQL hides a parent the caller cannot view.
        if _matches(
            _get_data_product(graph, entity["urn"]),
            domain_urn,
            name,
            parent_data_product_urn,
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
        state = _get_data_product(graph, urn)
        if state is None:
            free_urn = urn
            break
        # A deleted data product keeps its id and its properties. Creating into
        # that id would leave the new data product deleted, so the slot is taken.
        if _matches(state, domain_urn, name, parent_data_product_urn):
            return {"data_product_urn": urn, "note": note}, None
    else:
        raise ValueError(
            f"Every id create_data_product derives for '{name}' in {domain_urn} is "
            f"held by a data product that has since been renamed, moved or deleted. Create "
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

    _require_live_domain(graph, domain_urn)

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
        if parent.deleted:
            raise ValueError(
                f"Parent data product not found: {parent_data_product_urn} has been "
                f"deleted."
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
        deleted = properties is not None and _is_soft_deleted(graph, data_product_urn)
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
    if deleted:
        raise ValueError(
            f"Data product not found: {data_product_urn} has been deleted."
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


def _refuse_if_in_other_data_products(
    graph: DataHubGraph, data_product_urn: str, asset_urns: List[str]
) -> None:
    """Raise if any asset's graph edges also name another data product.

    Unsetting an asset's data product removes it from every data product its
    edges name, so going ahead would remove it from those as well.
    """
    conflicts: Dict[str, List[str]] = {}
    for asset_urn in asset_urns:
        try:
            related = graph.get_related_entities(
                asset_urn,
                relationship_types=["DataProductContains"],
                direction=RelationshipDirection.INCOMING,
            )
            others = sorted(
                {entity.urn for entity in related if entity.urn != data_product_urn}
            )
        except Exception as e:
            raise RuntimeError(
                f"Error reading the data products of {asset_urn}: {str(e)}"
            ) from e
        if others:
            conflicts[asset_urn] = others
    if conflicts:
        details = "; ".join(
            f"{asset} is also in {', '.join(others)}"
            for asset, others in conflicts.items()
        )
        raise ValueError(
            f"Nothing was removed. In this DataHub an asset's data product can only "
            f"be unset as a whole, which would also remove these assets from other "
            f"data products: {details}."
        )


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

    single_mode = not _multiple_data_products_per_asset(graph)
    if not single_mode:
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
        # batchRemoveFromDataProducts is rejected by GMS in this mode, so the
        # asset's data product is unset instead. GMS finds which data products to
        # remove it from through the asset's graph edges, which can lag and can
        # name other data products, so the edges are checked first and this data
        # product's asset list is checked afterwards.
        _refuse_if_in_other_data_products(graph, data_product_urn, to_remove)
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

    if single_mode:
        remaining = set(_get_data_product_assets(graph, data_product_urn))
        still_present = [urn for urn in to_remove if urn in remaining]
        if still_present:
            raise RuntimeError(
                f"DataHub reported success but {len(still_present)} asset(s) are "
                f"still in data product {data_product_urn}: "
                f"{', '.join(still_present)}. DataHub finds an asset's data product "
                f"through a graph index, which may not have caught up yet; "
                f"calling remove_assets_from_data_product again is safe."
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

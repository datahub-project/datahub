"""Data product tools: create_data_product makes a data product in a domain;
add_assets_to_data_product and remove_assets_from_data_product change its
assets."""

import re
import uuid
from typing import Optional

from datahub.configuration.common import GraphError
from fastmcp.exceptions import ToolError
from pydantic import JsonValue

from .. import arg_validation, graphql_helpers
from ..arg_validation import StrList
from ..label_writes import require_entity_urns
from ..read_backend import JsonObject, get_read_backend
from ..version_requirements import destructive, idempotent, min_version
from .domains import require_domain, require_existing_entity, soft_deleted

DATA_PRODUCT_PREFIX = "urn:li:dataProduct:"
_FIND_DATA_PRODUCTS = (
    'Find data products with search(query="<name>", filter="entity_type = '
    'dataProduct"), or make one with create_data_product'
)
_DATA_PRODUCT_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:li:dataProduct")
# Derived ids create_data_product tries for one domain, name and parent.
_DATA_PRODUCT_ID_SLOTS = 10
# Data products in one domain to compare against the name: an exact match ranks
# near the top of a search for it.
_NAME_MATCH_CANDIDATES = 50
_PARENT_MIN_OSS = "1.8.0"
# graphql-java's refusal of a variable naming an input field the schema lacks:
# how a GMS older than parent data products answers parentDataProduct.
_UNKNOWN_PARENT_FIELD = re.compile(
    r"contains a field name 'parentDataProduct' that is not defined for input "
    r"object type 'CreateDataProductPropertiesInput'"
)
# Data products whose DataProductContains edges are read per asset; GMS's own
# unset walks at most 10.
_CONTAINING_COUNT = 20


def require_data_product(value: str, *, tool: str, param: str) -> str:
    """``value`` as the URN of an existing data product, or a ToolError."""
    problem = arg_validation.urn_error_message(
        value, tool=tool, param=param, example=f"{DATA_PRODUCT_PREFIX}orders"
    )
    if problem is not None:
        raise ToolError(problem)
    urn = value.strip()
    if not urn.startswith(DATA_PRODUCT_PREFIX):
        raise ToolError(
            f"{tool}: `{param}` must be a data product URN ({DATA_PRODUCT_PREFIX}...), "
            f"got {urn!r}. {_FIND_DATA_PRODUCTS}."
        )
    require_existing_entity(
        urn, tool=tool, kind="data product", hint=_FIND_DATA_PRODUCTS
    )
    return urn


def _properties(urn: str) -> Optional[JsonObject]:
    aspects = get_read_backend().aspects(urn) or {}
    properties = aspects.get("dataProductProperties")
    return properties if isinstance(properties, dict) else None


def _in_domain(aspects: dict, domain: str) -> bool:
    aspect = aspects.get("domains")
    domains = aspect.get("domains") if isinstance(aspect, dict) else None
    return isinstance(domains, list) and domain in domains


def _data_product_urn_for(
    domain: str, name: str, parent: Optional[str], slot: int
) -> str:
    """The URN create_data_product tries in ``slot`` for ``name`` in ``domain``
    under ``parent``.

    Derived rather than random for the reasons _domain_urn_for gives: a repeated
    call finds the data product by a direct read, which does not lag writes the
    way search does, and a create that gets no reply names the data product to
    look for. GMS does not refuse a second data product with the same name, so
    without this a retry would make a duplicate.
    """
    key = f"{domain}/{parent or ''}/{name}" + (f"#{slot}" if slot else "")
    return f"{DATA_PRODUCT_PREFIX}{uuid.uuid5(_DATA_PRODUCT_ID_NAMESPACE, key)}"


def _holds(urn: str, domain: str, name: str, parent: Optional[str]) -> Optional[bool]:
    """Whether the data product at ``urn`` is ``name`` in ``domain`` under
    ``parent``; None when the id is free.

    A soft-deleted data product holds its id for something else: creating into
    it would leave status.removed set and the new data product hidden.
    """
    aspects = get_read_backend().aspects(urn) or {}
    properties = aspects.get("dataProductProperties")
    if not isinstance(properties, dict):
        return None
    return (
        not soft_deleted(aspects)
        and properties.get("name") == name
        and properties.get("parentDataProduct") == parent
        and _in_domain(aspects, domain)
    )


def _existing(urn: str, *, description_given: bool) -> dict:
    response: dict = {"success": True, "data_product_urn": urn, "created": False}
    if description_given:
        response["note"] = (
            "The data product already existed, so its description was not applied."
        )
    return response


def _sibling_named(domain: str, name: str, parent: Optional[str]) -> Optional[str]:
    """The URN of a data product called exactly ``name`` in ``domain`` under
    ``parent`` that create_data_product did not make, e.g. one made in the UI."""
    response = get_read_backend().search_entities(
        {
            "query": name,
            "types": ["DATA_PRODUCT"],
            "orFilters": [{"and": [{"field": "domains", "values": [domain]}]}],
            "count": _NAME_MATCH_CANDIDATES,
            "start": 0,
            "viewUrn": None,
            "searchFlags": {"skipAggregates": True, "skipHighlighting": True},
        }
    )
    hits = response.get("searchResults")
    for hit in hits if isinstance(hits, list) else []:
        entity = hit.get("entity") if isinstance(hit, dict) else None
        if not isinstance(entity, dict) or not isinstance(entity.get("urn"), str):
            continue
        properties = entity.get("properties")
        display = properties.get("name") if isinstance(properties, dict) else None
        # Search matches loosely and its index lags: the name is compared here
        # exactly, and the parent and domain are read from the data product.
        if display == name and _holds(str(entity["urn"]), domain, name, parent):
            return str(entity["urn"])
    return None


@idempotent
@min_version(cloud="0.3.16", oss="1.4.0")
def create_data_product(
    domain_urn: str,
    name: str,
    description: Optional[str] = None,
    parent_data_product_urn: Optional[str] = None,
) -> dict:
    """Create a data product in a domain, or return the existing one with that name.

    Data products group the assets (tables, dashboards, pipelines, ...) that a
    team publishes for others to use, e.g. "Customer 360". Each belongs to a
    domain. To put assets in a data product that may not exist yet: call
    create_data_product(domain_urn=..., name=...), then pass the
    `data_product_urn` it returns to add_assets_to_data_product. Calling
    create_data_product again with the same domain, name and parent is safe: it
    returns the same data product with created=false instead of making a second
    one.

    The name is compared exactly, within one domain and parent: the same name
    in another domain, or under another parent data product, is a different
    data product.

    Requires the Manage Data Products privilege on the domain.

    Args:
        domain_urn: URN of the existing domain to create the data product in,
            e.g. "urn:li:domain:marketing". Find domains with
            search(filter="entity_type = domain"), or make one with create_domain.
        name: The data product's display name, e.g. "Customer 360".
        description: Optional description. Only applied when the data product is new.
        parent_data_product_urn: Optional URN of an existing data product to nest
            this one under. Needs DataHub 1.8.0 or later. Leave it out for a
            data product with no parent.

    Returns:
        Dictionary with:
        - success: True when the data product exists
        - data_product_urn: Its URN, to pass to add_assets_to_data_product
        - created: True when this call made it, false when it already existed
        - note: When a description was given for an existing data product
    """
    tool = "create_data_product"
    domain = require_domain(domain_urn, tool=tool, param="domain_urn")
    product_name = name.strip()
    if not product_name:
        raise ToolError(f"{tool}: `name` is required.")
    parent = (
        require_data_product(
            parent_data_product_urn, tool=tool, param="parent_data_product_urn"
        )
        if parent_data_product_urn and parent_data_product_urn.strip()
        else None
    )
    description_text = (description or "").strip()
    described = bool(description_text)
    for slot in range(_DATA_PRODUCT_ID_SLOTS):
        urn = _data_product_urn_for(domain, product_name, parent, slot)
        holds = _holds(urn, domain, product_name, parent)
        if holds is None:
            break
        if holds:
            return _existing(urn, description_given=described)
    else:
        raise ToolError(
            f"{tool}: every id {tool} derives for {product_name!r} in {domain} is "
            "held by a data product that has since been renamed or moved. Create "
            "this data product in the DataHub UI, or pick another name."
        )
    # GMS allows two data products with one name, so one made elsewhere (the
    # UI, another client) is looked for before making a second.
    existing = _sibling_named(domain, product_name, parent)
    if existing is not None:
        return _existing(existing, description_given=described)

    properties: dict = {"name": product_name}
    if described:
        properties["description"] = description_text
    if parent is not None:
        properties["parentDataProduct"] = parent
    product_input = {
        "id": urn[len(DATA_PRODUCT_PREFIX) :],
        "domainUrn": domain,
        "properties": properties,
    }
    try:
        result = graphql_helpers.execute_write(
            graphql_helpers.get_datahub_client()._graph,
            query=graphql_helpers.load_gql_document("data_products.gql"),
            operation_name="createDataProduct",
            variables={"input": product_input},
            unknown_outcome_hint=(
                f"Call {tool} again with the same domain, name and parent: it "
                f"returns {urn} with created=false if the data product was made."
            ),
        )
    except ToolError as e:
        # GMS refused the id itself: an overlapping call made it first, or an
        # earlier call whose reply was lost landed after the read above.
        if isinstance(e.__cause__, GraphError) and _holds(
            urn, domain, product_name, parent
        ):
            return _existing(urn, description_given=described)
        if parent is not None and _is_unknown_parent_field(e.__cause__):
            raise ToolError(
                f"{tool}: this DataHub does not support parent data products "
                f"(they need DataHub {_PARENT_MIN_OSS} or later). Leave "
                "parent_data_product_urn out."
            ) from e
        raise
    created = (result.get("createDataProduct") or {}).get("urn")
    return {
        "success": True,
        "data_product_urn": str(created or urn),
        "created": True,
    }


def _graph_error_messages(error: Optional[BaseException]) -> list[str]:
    errors = error.args[0] if isinstance(error, GraphError) and error.args else None
    if not isinstance(errors, list):
        return []
    return [
        str(e.get("message"))
        for e in errors
        if isinstance(e, dict) and e.get("message") is not None
    ]


def _is_unknown_parent_field(error: Optional[BaseException]) -> bool:
    """Whether GMS refused the request because its schema has no
    parentDataProduct input field. The resolver's own failures quote the whole
    input, parentDataProduct included, so the name alone does not tell."""
    return any(_UNKNOWN_PARENT_FIELD.search(m) for m in _graph_error_messages(error))


def _members(data_product: str) -> set[str]:
    """The assets in ``data_product``, read from the data product itself."""
    assets: JsonValue = (_properties(data_product) or {}).get("assets")
    members: set[str] = set()
    for asset in assets if isinstance(assets, list) else []:
        if isinstance(asset, dict) and isinstance(asset.get("destinationUrn"), str):
            members.add(str(asset["destinationUrn"]))
    return members


def _distinct(urns: list[str]) -> list[str]:
    return list(dict.fromkeys(urns))


def _multiple_per_asset() -> bool:
    """Whether this DataHub lets an asset be in several data products at once."""
    try:
        result = graphql_helpers.execute_graphql(
            graphql_helpers.get_datahub_client()._graph,
            query=graphql_helpers.load_gql_document("data_products.gql"),
            operation_name="dataProductMembershipMode",
            format_exception=False,
        )
    except GraphError as e:
        # A GMS older than the setting has single membership only.
        if any(
            "Field 'multipleDataProductsPerAsset'" in m and "is undefined" in m
            for m in _graph_error_messages(e)
        ):
            return False
        raise ToolError(graphql_helpers.describe_datahub_error(e)) from e
    except ToolError:
        raise
    except Exception as e:
        raise ToolError(graphql_helpers.describe_datahub_error(e)) from e
    flags = (result.get("appConfig") or {}).get("featureFlags") or {}
    return flags.get("multipleDataProductsPerAsset") is True


def _containing(asset: str) -> set[str]:
    """The data products the graph index says contain ``asset``: the ones GMS's
    unset (batchSetDataProduct with no data product) takes it out of."""
    try:
        result = graphql_helpers.execute_graphql(
            graphql_helpers.get_datahub_client()._graph,
            query=graphql_helpers.load_gql_document("data_products.gql"),
            operation_name="dataProductsContaining",
            variables={"urn": asset, "count": _CONTAINING_COUNT},
        )
    except ToolError:
        raise
    except Exception as e:
        raise ToolError(graphql_helpers.describe_datahub_error(e)) from e
    entity = result.get("entity") or {}
    edges = (entity.get("relationships") or {}).get("relationships") or []
    return {
        str(edge["entity"]["urn"])
        for edge in edges
        if isinstance(edge, dict)
        and isinstance(edge.get("entity"), dict)
        and isinstance(edge["entity"].get("urn"), str)
    }


def _unset(data_product: str, assets: list[str], *, tool: str, hint: str) -> None:
    """Take ``assets`` out of ``data_product`` on a single-membership server.

    The only write there is an unset, which removes each asset from every data
    product the graph index links it to, and reports success even when the
    index has no link yet. So the links are checked first, and the data
    product itself is read back after.
    """
    elsewhere = {
        asset: sorted(others)
        for asset in assets
        if (others := _containing(asset) - {data_product})
    }
    if elsewhere:
        listed = "; ".join(
            f"{asset} (also in {', '.join(others)})"
            for asset, others in elsewhere.items()
        )
        raise ToolError(
            f"{tool}: nothing was removed. This DataHub keeps one data product per "
            "asset and can only take an asset out of all its data products at "
            f"once, but these assets are also in other data products: {listed}. "
            "Removing them would take them out of those too. Leave them out of "
            "this call, or fix their memberships in the DataHub UI."
        )
    _write(
        "batchSetDataProduct",
        {"dataProductUrn": None, "resourceUrns": assets},
        tool=tool,
        hint=hint,
    )
    still_in = [asset for asset in assets if asset in _members(data_product)]
    if still_in:
        gone = [asset for asset in assets if asset not in still_in]
        raise ToolError(
            f"{tool}: these assets are still in {data_product}: "
            f"{', '.join(still_in)}. DataHub finds an asset's data products "
            "through its graph index, which can lag recent changes. Call "
            f"{tool} again shortly; assets already removed are skipped."
            + (f" Removed: {', '.join(gone)}." if gone else "")
        )


def _write(operation: str, variables: dict, *, tool: str, hint: str) -> None:
    result = graphql_helpers.execute_write(
        graphql_helpers.get_datahub_client()._graph,
        query=graphql_helpers.load_gql_document("data_products.gql"),
        operation_name=operation,
        variables={"input": variables},
        unknown_outcome_hint=hint,
    )
    if not result.get(operation):
        raise ToolError(
            f"{tool}: DataHub did not apply the change ({operation} returned false)."
        )


@destructive
@idempotent
@min_version(cloud="0.3.16", oss="1.5.0")
def add_assets_to_data_product(
    data_product_urn: str,
    entity_urns: StrList,
) -> dict:
    """Add assets to a data product.

    Assets already in the data product are skipped and listed in
    `already_present`. Whether an asset can be in more than one data product
    depends on the DataHub server's setting:
    - Several data products per asset: the asset is added here and stays in any
      other data product it is in (replaced_existing=false).
    - One data product per asset: the asset is moved here, out of any other
      data product it was in (replaced_existing=true).

    The data product must already exist: find it with
    search(filter="entity_type = dataProduct"), or make it with
    create_data_product and pass the data_product_urn it returns here.

    Requires the Manage Data Products privilege on the data product's domain,
    or the privilege to edit data products on each asset; which one DataHub
    checks depends on the server's setting above.

    Args:
        data_product_urn: Data product URN, e.g. "urn:li:dataProduct:customer_360"
        entity_urns: Asset URNs to add (datasets, dashboards, charts, pipelines, ...)

    Returns:
        Dictionary with:
        - success: True when every asset is in the data product
        - added: Assets this call added
        - already_present: Assets that were already in it, left unchanged
        - replaced_existing: True when the server keeps one data product per
          asset, so the added assets left any other data product they were in
        - message: What was done

    Examples:
        add_assets_to_data_product(
            data_product_urn="urn:li:dataProduct:customer_360",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.customers,PROD)",
                "urn:li:dashboard:(looker,customer_overview)"
            ]
        )
    """
    tool = "add_assets_to_data_product"
    data_product = require_data_product(
        data_product_urn, tool=tool, param="data_product_urn"
    )
    entities = _distinct(require_entity_urns(entity_urns, tool=tool))
    members = _members(data_product)
    already_present = [urn for urn in entities if urn in members]
    added = [urn for urn in entities if urn not in members]
    single = False
    if added:
        hint = (
            f"Check the data product's assets with get_entities; calling {tool} "
            "again is also safe, since assets already in it are skipped."
        )
        if _multiple_per_asset():
            _write(
                "batchAddToDataProducts",
                {"dataProductUrns": [data_product], "resourceUrns": added},
                tool=tool,
                hint=hint,
            )
        else:
            single = True
            _write(
                "batchSetDataProduct",
                {"dataProductUrn": data_product, "resourceUrns": added},
                tool=tool,
                hint=hint,
            )
    message = (
        f"Added {len(added)} asset(s) to {data_product}; "
        f"{len(already_present)} were already in it."
    )
    if single:
        message += " This DataHub keeps one data product per asset, so they left any other data product they were in."
    return {
        "success": True,
        "added": added,
        "already_present": already_present,
        "replaced_existing": single,
        "message": message + graphql_helpers.PER_CALL_SCOPE_NOTE,
    }


@destructive
@idempotent
@min_version(cloud="0.3.16", oss="1.5.0")
def remove_assets_from_data_product(
    data_product_urn: str,
    entity_urns: StrList,
) -> dict:
    """Remove assets from a data product.

    Only this data product is changed: an asset stays in any other data
    product it belongs to. Assets that are not in this data product are
    skipped and listed in `not_in_data_product`. On a DataHub that keeps one
    data product per asset, the call removes nothing and says why if an asset
    is also linked to another data product, since removing it there would take
    it out of both.

    Requires the Manage Data Products privilege on the data product's domain,
    or the privilege to edit data products on each asset; which one DataHub
    checks depends on whether the server allows an asset in several data
    products.

    Args:
        data_product_urn: Data product URN, e.g. "urn:li:dataProduct:customer_360"
        entity_urns: Asset URNs to remove (datasets, dashboards, charts, pipelines, ...)

    Returns:
        Dictionary with:
        - success: True when none of the assets is left in the data product
        - removed: Assets this call removed
        - not_in_data_product: Assets that were not in it, left unchanged
        - message: What was done

    Examples:
        remove_assets_from_data_product(
            data_product_urn="urn:li:dataProduct:customer_360",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.old_customers,PROD)"
            ]
        )
    """
    tool = "remove_assets_from_data_product"
    data_product = require_data_product(
        data_product_urn, tool=tool, param="data_product_urn"
    )
    entities = _distinct(require_entity_urns(entity_urns, tool=tool))
    members = _members(data_product)
    removed = [urn for urn in entities if urn in members]
    not_in = [urn for urn in entities if urn not in members]
    if removed:
        hint = (
            f"Check the data product's assets with get_entities; calling {tool} "
            "again is also safe, since assets not in it are skipped."
        )
        if _multiple_per_asset():
            _write(
                "batchRemoveFromDataProducts",
                {"dataProductUrns": [data_product], "resourceUrns": removed},
                tool=tool,
                hint=hint,
            )
        else:
            _unset(data_product, removed, tool=tool, hint=hint)
    return {
        "success": True,
        "removed": removed,
        "not_in_data_product": not_in,
        "message": (
            f"Removed {len(removed)} asset(s) from {data_product}; "
            f"{len(not_in)} were not in it."
            f"{graphql_helpers.PER_CALL_SCOPE_NOTE}"
        ),
    }

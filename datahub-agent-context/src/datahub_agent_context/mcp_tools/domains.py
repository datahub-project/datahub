"""Domain management tools for DataHub MCP server."""

import logging
import uuid
from typing import List, Optional, Tuple

from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import DomainPropertiesClass, StatusClass
from datahub_agent_context.context import get_graph
from datahub_agent_context.mcp_tools.base import execute_graphql

logger = logging.getLogger(__name__)


def _validate_domain_urn(domain_urn: str) -> None:
    """
    Validate that the domain URN exists in DataHub.

    Raises:
        ValueError: If the domain URN does not exist or is invalid
    """
    graph = get_graph()
    query = """
        query getDomain($urn: String!) {
            entity(urn: $urn) {
                urn
                type
                ... on Domain {
                    properties {
                        name
                    }
                }
            }
        }
    """

    try:
        result = execute_graphql(
            graph,
            query=query,
            variables={"urn": domain_urn},
            operation_name="getDomain",
        )

        entity = result.get("entity")

        if entity is None:
            raise ValueError(
                f"Domain URN does not exist in DataHub: {domain_urn}. "
                f"Please use the search tool with entity_type filter to find existing domains, "
                f"or create the domain first before assigning it."
            )

        if entity.get("type") != "DOMAIN":
            raise ValueError(
                f"The URN is not a domain entity: {domain_urn} (type: {entity.get('type')})"
            )

    except Exception as e:
        if isinstance(e, ValueError):
            raise
        raise ValueError(f"Failed to validate domain URN: {str(e)}") from e


def set_domains(
    domain_urn: str,
    entity_urns: List[str],
) -> dict:
    """Set domain for multiple DataHub entities.

    This tool allows you to assign a domain to multiple entities in a single operation.
    Useful for organizing datasets, dashboards, and other entities into logical business domains.

    Note: Domain assignment in DataHub is entity-level only. Each entity can belong to exactly one domain.
    Setting a new domain will replace any existing domain assignment.

    Args:
        domain_urn: Domain URN to assign (e.g., "urn:li:domain:marketing")
        entity_urns: List of entity URNs to assign to the domain (e.g., dataset URNs, dashboard URNs)

    Returns:
        Dictionary with:
        - success: Boolean indicating if the operation succeeded
        - message: Success or error message

    Examples:
        # Set domain for multiple datasets
        set_domains(
            domain_urn="urn:li:domain:marketing",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.campaigns,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.customers,PROD)"
            ]
        )

        # Set domain for dashboards
        set_domains(
            domain_urn="urn:li:domain:finance",
            entity_urns=[
                "urn:li:dashboard:(urn:li:dataPlatform:looker,revenue_dashboard,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:looker,expense_dashboard,PROD)"
            ]
        )

        # Set domain for mixed entity types
        set_domains(
            domain_urn="urn:li:domain:engineering",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.logs,PROD)",
                "urn:li:dataFlow:(urn:li:dataPlatform:airflow,etl_pipeline,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:superset,metrics,PROD)"
            ]
        )

    Example:
        from datahub_agent_context.context import DataHubContext

        with DataHubContext(client.graph):
            result = set_domains(
                domain_urn="urn:li:domain:marketing",
                entity_urns=["urn:li:dataset:(...)"]
            )
    """
    graph = get_graph()
    if not domain_urn:
        raise ValueError("domain_urn cannot be empty")
    if not entity_urns:
        raise ValueError("entity_urns cannot be empty")

    _validate_domain_urn(domain_urn)

    resources = []
    for resource_urn in entity_urns:
        resources.append({"resourceUrn": resource_urn})

    mutation = """
        mutation batchSetDomain($input: BatchSetDomainInput!) {
            batchSetDomain(input: $input)
        }
    """

    variables = {"input": {"domainUrn": domain_urn, "resources": resources}}

    try:
        result = execute_graphql(
            graph,
            query=mutation,
            variables=variables,
            operation_name="batchSetDomain",
        )

        if result.get("batchSetDomain", False):
            return {
                "success": True,
                "message": f"Successfully set domain for {len(entity_urns)} entit(ies)",
            }
        else:
            raise RuntimeError("Failed to set domain - operation returned false")

    except Exception as e:
        if isinstance(e, RuntimeError):
            raise
        raise RuntimeError(f"Error setting domain: {str(e)}") from e


def remove_domains(
    entity_urns: List[str],
) -> dict:
    """Remove domain assignment from multiple DataHub entities.

    This tool allows you to unset the domain for multiple entities in a single operation.
    Useful for removing domain assignments when reorganizing entities or correcting misassignments.

    Args:
        entity_urns: List of entity URNs to remove domain from (e.g., dataset URNs, dashboard URNs)

    Returns:
        Dictionary with:
        - success: Boolean indicating if the operation succeeded
        - message: Success or error message

    Examples:
        # Remove domain from multiple datasets
        remove_domains(
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.old_table,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.deprecated,PROD)"
            ]
        )

        # Remove domain from dashboards
        remove_domains(
            entity_urns=[
                "urn:li:dashboard:(urn:li:dataPlatform:looker,old_dashboard,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:looker,temp_dashboard,PROD)"
            ]
        )

        # Remove domain from mixed entity types
        remove_domains(
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.temp,PROD)",
                "urn:li:dataFlow:(urn:li:dataPlatform:airflow,old_pipeline,PROD)",
                "urn:li:dashboard:(urn:li:dataPlatform:superset,test,PROD)"
            ]
        )

    Example:
        from datahub_agent_context.context import DataHubContext

        with DataHubContext(client.graph):
            result = remove_domains(entity_urns=["urn:li:dataset:(...)"])
    """
    graph = get_graph()
    if not entity_urns:
        raise ValueError("entity_urns cannot be empty")

    resources = []
    for resource_urn in entity_urns:
        resources.append({"resourceUrn": resource_urn})

    mutation = """
        mutation batchSetDomain($input: BatchSetDomainInput!) {
            batchSetDomain(input: $input)
        }
    """

    variables = {"input": {"domainUrn": None, "resources": resources}}

    try:
        result = execute_graphql(
            graph,
            query=mutation,
            variables=variables,
            operation_name="batchSetDomain",
        )

        if result.get("batchSetDomain", False):
            return {
                "success": True,
                "message": f"Successfully removed domain from {len(entity_urns)} entit(ies)",
            }
        else:
            raise RuntimeError("Failed to remove domain - operation returned false")

    except Exception as e:
        if isinstance(e, RuntimeError):
            raise
        raise RuntimeError(f"Error removing domain: {str(e)}") from e


# Upper bound on the parent chain walked when checking a move, as a guard
# against malformed or cyclic data.
_MAX_DOMAIN_DEPTH = 100


def _get_domain(
    graph: DataHubGraph, domain_urn: str
) -> Optional[DomainPropertiesClass]:
    """Return a domain's properties, or None if no domain exists at this URN.

    The direct parent is read from the domain's own aspect rather than GraphQL
    parentDomains, which leaves out parents the caller cannot view and would
    make a nested domain look top-level or parented at a grandparent.
    """
    return graph.get_aspect(domain_urn, DomainPropertiesClass)


def _is_soft_deleted(graph: DataHubGraph, urn: str) -> bool:
    """Whether the entity has been soft-deleted.

    A soft-deleted entity keeps its other aspects, so reading its properties
    alone would treat it as live.
    """
    status = graph.get_aspect(urn, StatusClass)
    return bool(status is not None and status.removed)


def _require_live_domain(graph: DataHubGraph, domain_urn: str) -> None:
    """Raise ValueError unless the domain exists and has not been deleted."""
    _validate_domain_urn(domain_urn)
    try:
        deleted = _is_soft_deleted(graph, domain_urn)
    except Exception as e:
        raise ValueError(f"Failed to validate domain URN: {str(e)}") from e
    if deleted:
        raise ValueError(
            f"Domain not found: {domain_urn} has been deleted. "
            f"Please use the search tool with entity_type filter to find existing domains."
        )


def _is_same_or_descendant(
    graph: DataHubGraph, candidate_urn: str, domain_urn: str
) -> bool:
    """Whether candidate_urn is domain_urn or nested anywhere beneath it."""
    seen = set()
    current: Optional[str] = candidate_urn
    for _ in range(_MAX_DOMAIN_DEPTH):
        if current is None or current in seen:
            return False
        if current == domain_urn:
            return True
        seen.add(current)
        properties = _get_domain(graph, current)
        if properties is None or _is_soft_deleted(graph, current):
            # A missing or deleted ancestor ends the chain.
            return False
        current = properties.parentDomain
    return False


def _describe_parent(parent_domain_urn: Optional[str]) -> str:
    return parent_domain_urn if parent_domain_urn else "the top level"


def _find_domain_by_name(
    graph: DataHubGraph, name: str, parent_domain_urn: Optional[str]
) -> Optional[str]:
    """Find a domain with exactly this name directly under the given parent."""
    query = """
        query listDomainsByName($input: ListDomainsInput!) {
            listDomains(input: $input) {
                domains {
                    urn
                    properties {
                        name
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
                "start": 0,
                "count": 100,
                "query": name,
                "parentDomain": parent_domain_urn,
            }
        },
        operation_name="listDomainsByName",
    )
    for domain in (result.get("listDomains") or {}).get("domains") or []:
        if (domain.get("properties") or {}).get("name") != name:
            continue
        # Confirm the parent from the aspect: the search index can lag behind a move.
        properties = _get_domain(graph, domain["urn"])
        if (
            properties is not None
            and properties.name == name
            and properties.parentDomain == parent_domain_urn
            and not _is_soft_deleted(graph, domain["urn"])
        ):
            return domain["urn"]
    return None


_DOMAIN_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:li:domain")

# How many derived ids create_domain tries for one name and parent.
_DOMAIN_ID_SLOTS = 10


def _domain_urn_for(name: str, parent_domain_urn: Optional[str], slot: int) -> str:
    """The URN create_domain tries in ``slot`` for ``name`` under the given parent.

    The id is derived rather than random so a retried create resolves to the
    same domain instead of making a second one. DataHub's other MCP tools derive
    ids the same way, so a domain made by either is found by the other. A domain
    keeps its id when it is renamed or moved, so if the slot's id is taken by a
    domain that no longer has this name and parent, the next slot is tried.
    """
    key = f"{parent_domain_urn or ''}/{name}" + (f"#{slot}" if slot else "")
    return f"urn:li:domain:{uuid.uuid5(_DOMAIN_ID_NAMESPACE, key)}"


def _existing_domain_note(name: str, parent_domain_urn: Optional[str]) -> str:
    return (
        f"Domain '{name}' already exists under "
        f"{_describe_parent(parent_domain_urn)}; returned the existing domain."
    )


def _walk_domain_slots(
    graph: DataHubGraph, name: str, parent_domain_urn: Optional[str]
) -> Tuple[Optional[str], Optional[str]]:
    """Return (existing_urn, free_urn) for this name and parent.

    existing_urn is set when a derived id holds a domain with this exact name
    and parent. Otherwise free_urn is the first derived id no domain holds.
    """
    for slot in range(_DOMAIN_ID_SLOTS):
        urn = _domain_urn_for(name, parent_domain_urn, slot)
        properties = _get_domain(graph, urn)
        if properties is None:
            return None, urn
        # A deleted domain keeps its id and its properties. Creating into that id
        # would rewrite the properties but leave the domain deleted, so the slot
        # counts as taken.
        if _is_soft_deleted(graph, urn):
            continue
        if properties.name == name and properties.parentDomain == parent_domain_urn:
            return urn, None
    raise ValueError(
        f"Every id create_domain derives for '{name}' under "
        f"{_describe_parent(parent_domain_urn)} is held by a domain that has since "
        f"been renamed, moved or deleted. Create this domain in the DataHub UI, or pick "
        f"another name."
    )


def create_domain(
    name: str,
    description: Optional[str] = None,
    parent_domain_urn: Optional[str] = None,
) -> dict:
    """Create a domain, or return the existing domain with the same name and parent.

    Domains group data assets by business area (for example Marketing or Finance)
    and can be nested. This call is idempotent: if a domain with exactly this name
    already exists directly under the same parent (or at the top level when no
    parent is given), that domain is returned with created=false instead of a
    duplicate being made. The new domain's id is derived from the name and parent
    (the same way DataHub's other MCP tools derive it), so retrying a create that
    timed out cannot produce a second domain.

    Args:
        name: Display name of the domain (exact, case-sensitive match is used to
            find an existing domain)
        description: Optional description of the domain
        parent_domain_urn: Optional parent domain URN to nest the new domain under
            (e.g. "urn:li:domain:marketing"). Omit for a top-level domain.

    Returns:
        Dictionary with:
        - success: True
        - domain_urn: URN of the created or existing domain
        - created: True if a new domain was created, False if an existing one was returned
        - note: Present when an existing domain was returned, explaining why

    Examples:
        # Create a top-level domain
        create_domain(name="Marketing", description="Marketing analytics assets")

        # Create a sub-domain
        create_domain(name="Campaigns", parent_domain_urn="urn:li:domain:marketing")

    Example:
        from datahub_agent_context.context import DataHubContext

        with DataHubContext(client.graph):
            result = create_domain(name="Marketing")
    """
    graph = get_graph()
    name = (name or "").strip()
    if not name:
        raise ValueError("name cannot be empty")
    if parent_domain_urn:
        _require_live_domain(graph, parent_domain_urn)
    else:
        parent_domain_urn = None

    try:
        existing_urn, free_urn = _walk_domain_slots(graph, name, parent_domain_urn)
        if existing_urn is None:
            # A domain with this name made elsewhere (e.g. the UI) has a random id.
            existing_urn = _find_domain_by_name(graph, name, parent_domain_urn)
    except ValueError:
        raise
    except Exception as e:
        raise RuntimeError(f"Error looking up existing domains: {str(e)}") from e
    if existing_urn is not None:
        return {
            "success": True,
            "domain_urn": existing_urn,
            "created": False,
            "note": _existing_domain_note(name, parent_domain_urn),
        }
    assert free_urn is not None

    mutation = """
        mutation createDomain($input: CreateDomainInput!) {
            createDomain(input: $input)
        }
    """
    variables = {
        "input": {
            "id": free_urn[len("urn:li:domain:") :],
            "name": name,
            "description": description,
            "parentDomain": parent_domain_urn,
        }
    }

    try:
        result = execute_graphql(
            graph,
            query=mutation,
            variables=variables,
            operation_name="createDomain",
        )
    except Exception as e:
        # A concurrent or retried call may have created the domain between the
        # lookup and the create, in which case GMS rejects the duplicate.
        try:
            existing_urn, _ = _walk_domain_slots(graph, name, parent_domain_urn)
            if existing_urn is None:
                existing_urn = _find_domain_by_name(graph, name, parent_domain_urn)
        except Exception:
            existing_urn = None
        if existing_urn is not None:
            return {
                "success": True,
                "domain_urn": existing_urn,
                "created": False,
                "note": _existing_domain_note(name, parent_domain_urn),
            }
        raise RuntimeError(f"Error creating domain: {str(e)}") from e

    domain_urn = result.get("createDomain")
    if not domain_urn:
        raise RuntimeError("Failed to create domain - operation returned no URN")

    return {"success": True, "domain_urn": domain_urn, "created": True}


def move_domain(
    domain_urn: str,
    parent_domain_urn: Optional[str] = None,
) -> dict:
    """Move a domain under another domain, or to the top level.

    If the domain is already directly under the requested parent (or already at
    the top level when no parent is given) nothing is changed and the call still
    succeeds. DataHub rejects moving a domain under itself or one of its own
    descendants, and moving it next to a sibling with the same name; those
    errors are returned as failures with the server's reason.

    Args:
        domain_urn: URN of the domain to move (e.g. "urn:li:domain:campaigns")
        parent_domain_urn: URN of the new parent domain. Omit or pass null to
            make the domain a top-level domain.

    Returns:
        Dictionary with:
        - success: True
        - message: What was changed, or that the domain was already in place

    Examples:
        # Nest a domain under another
        move_domain(
            domain_urn="urn:li:domain:campaigns",
            parent_domain_urn="urn:li:domain:marketing",
        )

        # Move a domain to the top level
        move_domain(domain_urn="urn:li:domain:campaigns")
    """
    graph = get_graph()
    if not domain_urn:
        raise ValueError("domain_urn cannot be empty")
    parent_domain_urn = parent_domain_urn or None
    if parent_domain_urn == domain_urn:
        raise ValueError("A domain cannot be moved under itself")

    try:
        domain = _get_domain(graph, domain_urn)
        deleted = domain is not None and _is_soft_deleted(graph, domain_urn)
    except Exception as e:
        raise ValueError(f"Failed to validate domain URN: {str(e)}") from e
    if domain is None:
        raise ValueError(
            f"Domain URN does not exist in DataHub: {domain_urn}. "
            f"Please use the search tool with entity_type filter to find existing domains."
        )
    if deleted:
        raise ValueError(f"Domain not found: {domain_urn} has been deleted.")
    if parent_domain_urn:
        _require_live_domain(graph, parent_domain_urn)

    if domain.parentDomain == parent_domain_urn:
        return {
            "success": True,
            "message": (
                f"Domain {domain_urn} is already under "
                f"{_describe_parent(parent_domain_urn)}; nothing to change"
            ),
        }

    if parent_domain_urn:
        try:
            under_itself = _is_same_or_descendant(graph, parent_domain_urn, domain_urn)
        except Exception as e:
            raise RuntimeError(
                f"Error reading the parents of {parent_domain_urn}: {str(e)}"
            ) from e
        if under_itself:
            raise ValueError(
                f"Cannot move domain {domain_urn} under {parent_domain_urn}: that "
                f"domain is nested inside {domain_urn}."
            )

    mutation = """
        mutation moveDomain($input: MoveDomainInput!) {
            moveDomain(input: $input)
        }
    """
    variables = {
        "input": {"resourceUrn": domain_urn, "parentDomain": parent_domain_urn}
    }

    try:
        result = execute_graphql(
            graph,
            query=mutation,
            variables=variables,
            operation_name="moveDomain",
        )
    except Exception as e:
        raise RuntimeError(
            f"DataHub rejected moving domain {domain_urn} under "
            f"{_describe_parent(parent_domain_urn)}: {str(e)}"
        ) from e

    if not result.get("moveDomain", False):
        raise RuntimeError("Failed to move domain - operation returned false")

    return {
        "success": True,
        "message": (
            f"Moved domain {domain_urn} under {_describe_parent(parent_domain_urn)}"
        ),
    }

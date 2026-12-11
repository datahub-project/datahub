"""Domain tools: create_domain makes a domain; move_domain changes its parent;
set_domains puts assets in a domain; remove_domains takes them out."""

import uuid
from typing import Mapping, Optional

from datahub.configuration.common import GraphError
from fastmcp.exceptions import ToolError

from .. import arg_validation, graphql_helpers
from ..arg_validation import StrList
from ..label_writes import require_entity_urns
from ..read_backend import get_read_backend
from ..version_requirements import destructive, idempotent, min_version

DOMAIN_PREFIX = "urn:li:domain:"
_SEARCH_DOMAINS = (
    'Find domains with search(query="<name>", filter="entity_type = domain")'
)
_FIND_DOMAINS = f"{_SEARCH_DOMAINS}, or make one with create_domain"
# GMS's refusal of a second domain with the same name under the same parent.
_NAME_CONFLICT = "already exists in this domain"
_DOMAIN_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:li:domain")
# Children of one parent to compare against the name: an exact match ranks near
# the top of a search for it.
_NAME_MATCH_CANDIDATES = 50
# Derived ids create_domain tries for one name and parent (see _domain_urn_for).
_DOMAIN_ID_SLOTS = 10
_MAX_DOMAIN_DEPTH = 100


def soft_deleted(aspects: Mapping[str, object]) -> bool:
    status = aspects.get("status")
    return isinstance(status, dict) and status.get("removed") is True


def live_aspects(urn: str) -> Optional[dict]:
    aspects = get_read_backend().aspects(urn)
    return None if aspects is None or soft_deleted(aspects) else aspects


def require_existing_entity(urn: str, *, tool: str, kind: str, hint: str) -> None:
    aspects = get_read_backend().aspects(urn)
    if aspects is None:
        raise ToolError(f"{tool}: {kind} {urn} does not exist in DataHub. {hint}.")
    if soft_deleted(aspects):
        raise ToolError(
            f"{tool}: {kind} {urn} was not found: it has been deleted in DataHub. "
            f"{hint}."
        )


def require_domain(value: str, *, tool: str, param: str) -> str:
    """``value`` as the URN of an existing domain, or a ToolError."""
    problem = arg_validation.urn_error_message(
        value, tool=tool, param=param, example=f"{DOMAIN_PREFIX}marketing"
    )
    if problem is not None:
        raise ToolError(problem)
    urn = value.strip()
    if not urn.startswith(DOMAIN_PREFIX):
        raise ToolError(
            f"{tool}: `{param}` must be a domain URN ({DOMAIN_PREFIX}...), got "
            f"{urn!r}. {_FIND_DOMAINS}."
        )
    # GMS checks the domain too, but its refusal does not say which URN failed.
    require_existing_entity(urn, tool=tool, kind="domain", hint=_FIND_DOMAINS)
    return urn


def _batch_set_domain(
    domain_urn: Optional[str], entity_urns: list[str], *, tool: str
) -> int:
    resources = [{"resourceUrn": urn} for urn in entity_urns]
    why_safe = (
        "it sets the same domain"
        if domain_urn is not None
        else "unsetting a domain that is already unset changes nothing"
    )
    result = graphql_helpers.execute_write(
        graphql_helpers.get_datahub_client()._graph,
        query=graphql_helpers.load_gql_document("domains.gql"),
        operation_name="batchSetDomain",
        variables={"input": {"domainUrn": domain_urn, "resources": resources}},
        unknown_outcome_hint=(
            f"Check the assets' domain with get_entities; calling {tool} again is "
            f"also safe, since {why_safe}."
        ),
    )
    if not result.get("batchSetDomain"):
        raise ToolError(
            f"{tool}: DataHub did not apply the change (batchSetDomain returned false)."
        )
    return len(resources)


@destructive
@idempotent
@min_version(cloud="0.3.16", oss="1.4.0")
def set_domains(
    domain_urn: str,
    entity_urns: StrList,
) -> dict:
    """Set domain for multiple DataHub entities.

    This tool allows you to assign a domain to multiple entities in a single operation.
    Useful for organizing datasets, dashboards, and other entities into logical business domains.

    Note: Domain assignment in DataHub is entity-level only. Each entity can belong to exactly one domain.
    Setting a new domain will replace any existing domain assignment.

    The domain must already exist: find it with search(filter="entity_type = domain"),
    or make it with create_domain and pass the urn it returns here.

    Args:
        domain_urn: Domain URN to assign (e.g., "urn:li:domain:marketing")
        entity_urns: List of entity URNs to assign to the domain (e.g., dataset URNs, dashboard URNs)

    Returns:
        Dictionary with:
        - success: True when the domain was set
        - domain_urn: The domain assigned
        - entities_updated: How many entities the call covered
        - message: What was done

    Examples:
        # Set domain for multiple datasets
        set_domains(
            domain_urn="urn:li:domain:marketing",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.campaigns,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.customers,PROD)"
            ]
        )

        # Set domain for mixed entity types
        set_domains(
            domain_urn="urn:li:domain:engineering",
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.logs,PROD)",
                "urn:li:dataFlow:(airflow,etl_pipeline,PROD)",
                "urn:li:dashboard:(superset,metrics)"
            ]
        )
    """
    tool = "set_domains"
    domain = require_domain(domain_urn, tool=tool, param="domain_urn")
    entities = require_entity_urns(entity_urns, tool=tool)
    count = _batch_set_domain(domain, entities, tool=tool)
    return {
        "success": True,
        "domain_urn": domain,
        "entities_updated": count,
        "message": (
            f"Successfully set domain for {count} entit(ies)"
            f"{graphql_helpers.PER_CALL_SCOPE_NOTE}"
        ),
    }


@destructive
@idempotent
@min_version(cloud="0.3.16", oss="1.4.0")
def remove_domains(
    entity_urns: StrList,
) -> dict:
    """Remove domain assignment from multiple DataHub entities.

    This tool allows you to unset the domain for multiple entities in a single operation.
    Useful for removing domain assignments when reorganizing entities or correcting misassignments.

    Args:
        entity_urns: List of entity URNs to remove domain from (e.g., dataset URNs, dashboard URNs)

    Returns:
        Dictionary with:
        - success: True when the domain was removed
        - entities_updated: How many entities the call covered
        - message: What was done

    Examples:
        # Remove domain from multiple datasets
        remove_domains(
            entity_urns=[
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.old_table,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.deprecated,PROD)"
            ]
        )
    """
    tool = "remove_domains"
    entities = require_entity_urns(entity_urns, tool=tool)
    count = _batch_set_domain(None, entities, tool=tool)
    return {
        "success": True,
        "entities_updated": count,
        "message": (
            f"Successfully removed domain from {count} entit(ies)"
            f"{graphql_helpers.PER_CALL_SCOPE_NOTE}"
        ),
    }


def _domain_urn_for(name: str, parent: Optional[str], slot: int) -> str:
    """The URN create_domain tries in ``slot`` for the domain ``name`` under ``parent``.

    The id is derived from the name and parent rather than random, so a repeated
    call finds the domain by a direct read. GMS's own check for a sibling with
    the same name runs on the search index, which lags writes: two quick calls
    with random ids would both pass it and make two domains. A known id also
    lets a create that gets no reply name the domain to look for.

    Slot 0 is the usual id. A domain this tool made can later be renamed or
    moved while keeping its id; the next slot is then tried, so a repeated call
    walks the same ids and stops at the same domain.
    """
    key = f"{parent or ''}/{name}" + (f"#{slot}" if slot else "")
    return f"{DOMAIN_PREFIX}{uuid.uuid5(_DOMAIN_ID_NAMESPACE, key)}"


def _holds(urn: str, name: str, parent: Optional[str]) -> Optional[bool]:
    """Whether the domain at ``urn`` is ``name`` under ``parent``; None when the
    id is free."""
    aspects = get_read_backend().aspects(urn) or {}
    properties = aspects.get("domainProperties")
    if not isinstance(properties, dict):
        return None
    # Never create into a soft-deleted id: status.removed stays set and hides the new one.
    return (
        not soft_deleted(aspects)
        and properties.get("name") == name
        and properties.get("parentDomain") == parent
    )


def _existing(urn: str, *, description_given: bool) -> dict:
    response: dict = {"success": True, "domain_urn": urn, "urn": urn, "created": False}
    if description_given:
        response["note"] = (
            "The domain already existed, so its description was not applied."
        )
    return response


def _siblings_named(name: str, parent: Optional[str]) -> list[str]:
    urns: list[str] = []
    for domain in get_read_backend().domains_named(
        name, parent, _NAME_MATCH_CANDIDATES
    ):
        urn = str(domain["urn"])
        stored = (live_aspects(urn) or {}).get("domainProperties")
        # The listing filters on the lagging index; GMS compares names exactly.
        if (
            isinstance(stored, dict)
            and stored.get("name") == name
            and stored.get("parentDomain") == parent
        ):
            urns.append(urn)
    return urns


def _sibling_named(name: str, parent: Optional[str]) -> Optional[str]:
    """The URN of the domain called exactly ``name`` directly under ``parent``."""
    return next(iter(_siblings_named(name, parent)), None)


@idempotent
@min_version(cloud="0.3.16", oss="1.4.0")
def create_domain(
    name: str,
    description: Optional[str] = None,
    parent_domain: Optional[str] = None,
) -> dict:
    """Create a domain, or return the existing domain with that name under the same parent.

    Domains group assets by business area (e.g. "Marketing", "Finance"); assets
    are put in a domain with set_domains, which takes the domain URN. To put
    assets in a domain that may not exist yet: call create_domain(name=...), then
    pass the `urn` it returns to set_domains. Calling create_domain again with the
    same name and parent is safe: it returns the same domain with created=false
    instead of making a second one.

    Names are unique among a parent's direct children (or among the top-level
    domains), compared exactly: the same name under a different parent is a
    different domain.

    Args:
        name: The domain's display name, e.g. "Marketing".
        description: Optional description. Only applied when the domain is new.
        parent_domain: Optional URN of an existing domain to nest this one under
            (e.g. "urn:li:domain:marketing"). Leave it out for a top-level domain.

    Returns:
        Dictionary with:
        - success: True when the domain exists
        - domain_urn: The domain's URN, to pass to set_domains
        - urn: The same URN, kept for older callers
        - created: True when this call made the domain, false when it already existed
        - note: When a description was given for an existing domain
    """
    tool = "create_domain"
    domain_name = name.strip()
    if not domain_name:
        raise ToolError(f"{tool}: `name` is required.")
    parent = (
        require_domain(parent_domain, tool=tool, param="parent_domain")
        if parent_domain and parent_domain.strip()
        else None
    )
    description_text = (description or "").strip()
    for slot in range(_DOMAIN_ID_SLOTS):
        urn = _domain_urn_for(domain_name, parent, slot)
        holds = _holds(urn, domain_name, parent)
        if holds is None:
            break
        if holds:
            return _existing(urn, description_given=bool(description_text))
    else:
        raise ToolError(
            f"{tool}: every id {tool} derives for {domain_name!r} "
            f"{'under ' + parent if parent else 'at the top level'} is held by a "
            "domain that has since been renamed or moved. Create this domain in "
            "the DataHub UI, or pick another name."
        )

    domain_input: dict = {"id": urn[len(DOMAIN_PREFIX) :], "name": domain_name}
    if description_text:
        domain_input["description"] = description_text
    if parent is not None:
        domain_input["parentDomain"] = parent
    try:
        result = graphql_helpers.execute_write(
            graphql_helpers.get_datahub_client()._graph,
            query=graphql_helpers.load_gql_document("domains.gql"),
            operation_name="createDomain",
            variables={"input": domain_input},
            unknown_outcome_hint=(
                f"Call {tool} again with the same name and parent: it returns "
                f"{urn} with created=false if the domain was made."
            ),
        )
    except ToolError as e:
        if _NAME_CONFLICT not in str(e):
            # GMS refused the id itself ("This Domain already exists!"): an
            # overlapping call made it first, or an earlier call whose reply was
            # lost landed after the read above. Either way it is this domain.
            if isinstance(e.__cause__, GraphError) and _holds(urn, domain_name, parent):
                return _existing(urn, description_given=bool(description_text))
            raise
        # A domain with this name that this tool did not make, e.g. one made
        # in the UI.
        existing = _sibling_named(domain_name, parent)
        if existing is None:
            raise ToolError(
                f"{tool}: DataHub reports a domain named {domain_name!r} already "
                f"exists {'under ' + parent if parent else 'at the top level'}, but "
                f"it was not found. If one was just moved or renamed, DataHub's "
                f"search index has not caught up yet: call {tool} again in a few "
                f"seconds. Otherwise, {_SEARCH_DOMAINS[0].lower()}{_SEARCH_DOMAINS[1:]}."
            ) from e
        return _existing(existing, description_given=bool(description_text))
    created = str(result.get("createDomain") or urn)
    return {"success": True, "domain_urn": created, "urn": created, "created": True}


def _parent_of(domain_urn: str) -> Optional[str]:
    properties = (live_aspects(domain_urn) or {}).get("domainProperties")
    parent = properties.get("parentDomain") if isinstance(properties, dict) else None
    return parent if isinstance(parent, str) else None


def _is_within(candidate: str, domain: str) -> bool:
    current: Optional[str] = candidate
    seen: set[str] = set()
    while current is not None and current not in seen and len(seen) < _MAX_DOMAIN_DEPTH:
        if current == domain:
            return True
        seen.add(current)
        current = _parent_of(current)
    return False


@destructive
@idempotent
@min_version(cloud="0.3.16", oss="1.4.0")
def move_domain(
    domain_urn: str,
    parent_domain_urn: Optional[str] = None,
) -> dict:
    """Move a domain under another parent domain, or to the top level.

    The domain keeps its URN, assets, data products and sub-domains. If it is
    already under the requested parent, nothing changes and the call succeeds,
    so retrying is safe. It cannot move under itself or one of its sub-domains,
    or under a parent that already has a sub-domain with the same name.

    Requires the Manage Domains privilege.

    Args:
        domain_urn: URN of the domain to move, e.g. "urn:li:domain:campaigns".
        parent_domain_urn: URN of the existing domain to move it under, e.g.
            "urn:li:domain:marketing". Leave it out to make it a top-level domain.

    Returns:
        Dictionary with:
        - success: True when the domain is under the requested parent
        - message: What was done

    Examples:
        # Nest Campaigns under Marketing
        move_domain(
            domain_urn="urn:li:domain:campaigns",
            parent_domain_urn="urn:li:domain:marketing",
        )

        # Make Campaigns a top-level domain
        move_domain(domain_urn="urn:li:domain:campaigns")
    """
    tool = "move_domain"
    domain = require_domain(domain_urn, tool=tool, param="domain_urn")
    parent = (
        require_domain(parent_domain_urn, tool=tool, param="parent_domain_urn")
        if parent_domain_urn and parent_domain_urn.strip()
        else None
    )
    destination = f"under {parent}" if parent else "at the top level"
    if _parent_of(domain) == parent:
        return {
            "success": True,
            "message": f"Domain {domain} is already {destination}; nothing changed.",
        }
    if parent is not None and _is_within(parent, domain):
        raise ToolError(
            f"{tool}: cannot move {domain} under {parent}, which is the domain "
            "itself or one of its own sub-domains. Pick a parent outside it, or "
            "leave parent_domain_urn out for the top level."
        )
    try:
        result = graphql_helpers.execute_write(
            graphql_helpers.get_datahub_client()._graph,
            query=graphql_helpers.load_gql_document("domains.gql"),
            operation_name="moveDomain",
            variables={"input": {"resourceUrn": domain, "parentDomain": parent}},
            unknown_outcome_hint=(
                f"Check the domain's parent with get_entities; calling {tool} again "
                "is also safe, since it changes nothing once the domain is "
                f"{destination}."
            ),
        )
    except ToolError as e:
        if "descendant" in str(e):
            raise ToolError(
                f"{tool}: cannot move {domain} under {parent}, which is one of its "
                "own sub-domains. Pick a parent outside it, or leave "
                "parent_domain_urn out for the top level."
            ) from e
        if "already exists in the destination domain" not in str(e):
            raise
        properties = (live_aspects(domain) or {}).get("domainProperties")
        name = properties.get("name") if isinstance(properties, dict) else None
        if isinstance(name, str):
            # GMS's name check searches the lagging index and does not exclude the domain itself.
            others = [u for u in _siblings_named(name, parent) if u != domain]
            if others:
                raise ToolError(
                    f"{tool}: cannot move {domain} {destination}: domain {others[0]} "
                    f"is already named {name!r} there. Rename one of them, or "
                    "pick another parent."
                ) from e
            raise ToolError(
                f"{tool}: DataHub's search index has not caught up with an "
                f"earlier move of {domain} and still lists it {destination}, "
                "so DataHub reports the domain's own name as taken there. Call "
                f"{tool} again in a few seconds."
            ) from e
        raise
    if not result.get("moveDomain"):
        raise ToolError(
            f"{tool}: DataHub did not apply the move (moveDomain returned false)."
        )
    where = f"under {parent}" if parent else "to the top level"
    return {"success": True, "message": f"Moved domain {domain} {where}."}

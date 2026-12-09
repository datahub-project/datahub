"""Tests for domain management tools."""

from unittest.mock import Mock

import pytest

from datahub.metadata.schema_classes import DomainPropertiesClass, StatusClass
from datahub_agent_context.context import DataHubContext
from datahub_agent_context.mcp_tools.domains import (
    create_domain,
    move_domain,
    remove_domains,
    set_domains,
)


@pytest.fixture
def mock_client():
    """Create a mock DataHubClient."""
    mock = Mock()
    mock._graph = Mock()
    mock.graph.execute_graphql = Mock()
    return mock


# Set domain tests


def test_set_domains_single_entity(mock_client):
    """Test setting domain for a single entity."""
    domain_urn = "urn:li:domain:marketing"
    entity_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.users,PROD)"
    ]

    # Mock domain validation response
    mock_client._graph.execute_graphql.side_effect = [
        # First call: domain validation
        {
            "entity": {
                "urn": domain_urn,
                "type": "DOMAIN",
                "properties": {"name": "Marketing"},
            }
        },
        # Second call: batchSetDomain mutation
        {"batchSetDomain": True},
    ]

    with DataHubContext(mock_client):
        result = set_domains(domain_urn=domain_urn, entity_urns=entity_urns)
    assert result["success"] is True
    assert "1 entit(ies)" in result["message"]

    # Verify GraphQL was called twice (validation + mutation)
    assert mock_client._graph.execute_graphql.call_count == 2

    # Verify mutation was called with correct parameters
    mutation_call = mock_client._graph.execute_graphql.call_args_list[1]
    assert mutation_call.kwargs["operation_name"] == "batchSetDomain"
    assert mutation_call.kwargs["variables"]["input"]["domainUrn"] == domain_urn
    assert (
        mutation_call.kwargs["variables"]["input"]["resources"][0]["resourceUrn"]
        == entity_urns[0]
    )


def test_set_domains_multiple_entities(mock_client):
    """Test setting domain for multiple entities."""
    domain_urn = "urn:li:domain:finance"
    entity_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.transactions,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.accounts,PROD)",
        "urn:li:dashboard:(urn:li:dataPlatform:looker,revenue,PROD)",
    ]

    mock_client._graph.execute_graphql.side_effect = [
        {
            "entity": {
                "urn": domain_urn,
                "type": "DOMAIN",
                "properties": {"name": "Finance"},
            }
        },
        {"batchSetDomain": True},
    ]

    with DataHubContext(mock_client):
        result = set_domains(domain_urn=domain_urn, entity_urns=entity_urns)
    assert result["success"] is True
    assert "3 entit(ies)" in result["message"]

    mutation_call = mock_client._graph.execute_graphql.call_args_list[1]
    resources = mutation_call.kwargs["variables"]["input"]["resources"]
    assert len(resources) == 3
    assert resources[0]["resourceUrn"] == entity_urns[0]
    assert resources[1]["resourceUrn"] == entity_urns[1]
    assert resources[2]["resourceUrn"] == entity_urns[2]


def test_set_domains_mixed_entity_types(mock_client):
    """Test setting domain for mixed entity types (datasets, dashboards, dataflows)."""
    domain_urn = "urn:li:domain:engineering"
    entity_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.logs,PROD)",
        "urn:li:dataFlow:(urn:li:dataPlatform:airflow,etl_pipeline,PROD)",
        "urn:li:dashboard:(urn:li:dataPlatform:superset,metrics,PROD)",
    ]

    mock_client._graph.execute_graphql.side_effect = [
        {
            "entity": {
                "urn": domain_urn,
                "type": "DOMAIN",
                "properties": {"name": "Engineering"},
            }
        },
        {"batchSetDomain": True},
    ]

    with DataHubContext(mock_client):
        result = set_domains(domain_urn=domain_urn, entity_urns=entity_urns)
    assert result["success"] is True
    assert "3 entit(ies)" in result["message"]


# Remove domain tests


def test_remove_domains_single_entity(mock_client):
    """Test removing domain from a single entity."""
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.old,PROD)"]

    mock_client._graph.execute_graphql.return_value = {"batchSetDomain": True}

    with DataHubContext(mock_client):
        result = remove_domains(entity_urns=entity_urns)
    assert result["success"] is True
    assert "removed domain from 1 entit(ies)" in result["message"]

    # Verify mutation was called with domainUrn set to None
    call_args = mock_client._graph.execute_graphql.call_args
    assert call_args.kwargs["variables"]["input"]["domainUrn"] is None
    assert (
        call_args.kwargs["variables"]["input"]["resources"][0]["resourceUrn"]
        == entity_urns[0]
    )


def test_remove_domains_multiple_entities(mock_client):
    """Test removing domain from multiple entities."""
    entity_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.temp1,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.temp2,PROD)",
        "urn:li:dashboard:(urn:li:dataPlatform:looker,old_dashboard,PROD)",
    ]

    mock_client._graph.execute_graphql.return_value = {"batchSetDomain": True}

    with DataHubContext(mock_client):
        result = remove_domains(entity_urns=entity_urns)
    assert result["success"] is True
    assert "removed domain from 3 entit(ies)" in result["message"]

    call_args = mock_client._graph.execute_graphql.call_args
    resources = call_args.kwargs["variables"]["input"]["resources"]
    assert len(resources) == 3
    assert call_args.kwargs["variables"]["input"]["domainUrn"] is None


# Validation tests


def test_set_domains_empty_domain_urn(mock_client):
    """Test that empty domain_urn raises ValueError."""
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    with pytest.raises(ValueError, match="domain_urn cannot be empty"):
        with DataHubContext(mock_client):
            set_domains(domain_urn="", entity_urns=entity_urns)


def test_set_domains_empty_entity_urns(mock_client):
    """Test that empty entity_urns raises ValueError."""
    domain_urn = "urn:li:domain:test"

    with pytest.raises(ValueError, match="entity_urns cannot be empty"):
        with DataHubContext(mock_client):
            set_domains(domain_urn=domain_urn, entity_urns=[])


def test_remove_domains_empty_entity_urns(mock_client):
    """Test that empty entity_urns raises ValueError."""
    with pytest.raises(ValueError, match="entity_urns cannot be empty"):
        with DataHubContext(mock_client):
            remove_domains(entity_urns=[])


def test_set_domains_nonexistent_domain(mock_client):
    """Test that nonexistent domain URN returns error."""
    domain_urn = "urn:li:domain:nonexistent"
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    # Mock validation returning None (domain doesn't exist)
    mock_client._graph.execute_graphql.return_value = {"entity": None}

    with pytest.raises(ValueError, match="Domain URN does not exist"):
        with DataHubContext(mock_client):
            set_domains(domain_urn=domain_urn, entity_urns=entity_urns)


def test_set_domains_invalid_domain_type(mock_client):
    """Test that URN with wrong entity type returns error."""
    domain_urn = "urn:li:tag:not-a-domain"
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    # Mock validation returning wrong type
    mock_client._graph.execute_graphql.return_value = {
        "entity": {"urn": domain_urn, "type": "TAG"}
    }

    with pytest.raises(ValueError, match="not a domain entity"):
        with DataHubContext(mock_client):
            set_domains(domain_urn=domain_urn, entity_urns=entity_urns)


# Error handling tests


def test_set_domains_mutation_returns_false(mock_client):
    """Test handling when mutation returns false."""
    domain_urn = "urn:li:domain:test"
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    mock_client._graph.execute_graphql.side_effect = [
        {"entity": {"urn": domain_urn, "type": "DOMAIN"}},
        {"batchSetDomain": False},
    ]

    with pytest.raises(RuntimeError, match="Failed to set domain"):
        with DataHubContext(mock_client):
            set_domains(domain_urn=domain_urn, entity_urns=entity_urns)


def test_remove_domains_mutation_returns_false(mock_client):
    """Test handling when remove mutation returns false."""
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    mock_client._graph.execute_graphql.return_value = {"batchSetDomain": False}

    with pytest.raises(RuntimeError, match="Failed to remove domain"):
        with DataHubContext(mock_client):
            remove_domains(entity_urns=entity_urns)


def test_set_domains_graphql_exception(mock_client):
    """Test handling of GraphQL execution errors."""
    domain_urn = "urn:li:domain:test"
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    mock_client._graph.execute_graphql.side_effect = [
        {"entity": {"urn": domain_urn, "type": "DOMAIN"}},
        Exception("GraphQL error"),
    ]

    with pytest.raises(RuntimeError, match="Error setting domain"):
        with DataHubContext(mock_client):
            set_domains(domain_urn=domain_urn, entity_urns=entity_urns)


def test_remove_domains_graphql_exception(mock_client):
    """Test handling of GraphQL execution errors during removal."""
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    mock_client._graph.execute_graphql.side_effect = Exception("Network error")

    with pytest.raises(RuntimeError, match="Error removing domain"):
        with DataHubContext(mock_client):
            remove_domains(entity_urns=entity_urns)


def test_set_domains_validation_exception(mock_client):
    """Test handling of validation errors."""
    domain_urn = "urn:li:domain:test"
    entity_urns = ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.test,PROD)"]

    mock_client._graph.execute_graphql.side_effect = Exception("Connection timeout")

    with pytest.raises(ValueError, match="Failed to validate domain URN"):
        with DataHubContext(mock_client):
            set_domains(domain_urn=domain_urn, entity_urns=entity_urns)


# Create domain tests

PARENT_URN = "urn:li:domain:marketing"

# Pinned so the id scheme cannot drift from the one DataHub's other MCP tools use:
# uuid5(uuid5(NAMESPACE_URL, "urn:li:domain"), f"{parent or ''}/{name}[#slot]").
MARKETING_URN = "urn:li:domain:6951cef0-4b26-59f4-9f86-9422039c1b87"
MARKETING_SLOT_1_URN = "urn:li:domain:bf3bb55b-a05f-5031-a1b3-b4f46ebd5286"
CAMPAIGNS_UNDER_PARENT_URN = "urn:li:domain:305c73e9-f194-531c-9fef-92562c4358c2"


class FakeDomainServer:
    """Domains stored as domainProperties aspects, served over a mocked graph.

    GraphQL is only used for existence checks, the name search and the writes;
    names and parents are read from the aspects.
    """

    def __init__(self, mock_client):
        self.domains = {}
        self.listed = []
        self.create_error = None
        self.move_error = None
        self.created_ids = []
        # Domains the caller cannot view: GraphQL parentDomains leaves them out.
        self.hidden = set()
        # Soft-deleted domains: they keep their domainProperties aspect.
        self.deleted = set()
        mock_client._graph.get_aspect.side_effect = self.get_aspect
        mock_client._graph.execute_graphql.side_effect = self.execute_graphql

    def add(self, urn, name, parent=None):
        self.domains[urn] = DomainPropertiesClass(name=name, parentDomain=parent)

    def get_aspect(self, urn, aspect_class):
        if aspect_class is StatusClass:
            return StatusClass(removed=urn in self.deleted)
        assert aspect_class is DomainPropertiesClass
        return self.domains.get(urn)

    def execute_graphql(self, **kwargs):
        op = kwargs["operation_name"]
        variables = kwargs.get("variables") or {}
        if op == "getDomain":
            props = self.domains.get(variables["urn"])
            if props is None:
                return {"entity": None}
            return {
                "entity": {
                    "urn": variables["urn"],
                    "type": "DOMAIN",
                    "properties": {"name": props.name},
                }
            }
        if op == "getDomainWithParent":
            props = self.domains.get(variables["urn"])
            if props is None:
                return {"entity": None}
            parents = []
            current = props.parentDomain
            while current is not None:
                if current not in self.hidden:
                    parents.append({"urn": current})
                current = self.domains[current].parentDomain
            return {
                "entity": {
                    "urn": variables["urn"],
                    "type": "DOMAIN",
                    "properties": {"name": props.name},
                    "parentDomains": {"domains": parents},
                }
            }
        if op == "listDomainsByName":
            return {
                "listDomains": {
                    "domains": [
                        {"urn": urn, "properties": {"name": name}}
                        for urn, name in self.listed
                    ]
                }
            }
        if op == "createDomain":
            if self.create_error is not None:
                raise self.create_error
            domain_input = variables["input"]
            urn = f"urn:li:domain:{domain_input['id']}"
            self.created_ids.append(domain_input["id"])
            self.add(urn, domain_input["name"], domain_input["parentDomain"])
            return {"createDomain": urn}
        if op == "moveDomain":
            if self.move_error is not None:
                raise self.move_error
            return {"moveDomain": True}
        raise AssertionError(f"unexpected operation {op}")


@pytest.fixture
def server(mock_client):
    return FakeDomainServer(mock_client)


def _calls(mock_client, operation_name):
    return [
        call
        for call in mock_client._graph.execute_graphql.call_args_list
        if call.kwargs["operation_name"] == operation_name
    ]


def test_create_domain_creates_with_deterministic_id(mock_client, server):
    with DataHubContext(mock_client):
        result = create_domain(name="Marketing", description="Marketing assets")

    assert result == {"success": True, "domain_urn": MARKETING_URN, "created": True}
    create_input = _calls(mock_client, "createDomain")[0].kwargs["variables"]["input"]
    assert create_input["name"] == "Marketing"
    assert create_input["description"] == "Marketing assets"
    assert create_input["parentDomain"] is None


def test_create_domain_derived_urns_are_pinned(mock_client, server):
    server.add(PARENT_URN, "Marketing")

    with DataHubContext(mock_client):
        top = create_domain(name="Marketing")
        nested = create_domain(name="Campaigns", parent_domain_urn=PARENT_URN)

    assert top["domain_urn"] == MARKETING_URN
    assert nested["domain_urn"] == CAMPAIGNS_UNDER_PARENT_URN


def test_create_domain_repeat_returns_existing_without_creating(mock_client, server):
    with DataHubContext(mock_client):
        first = create_domain(name="Marketing")
        second = create_domain(name="Marketing")

    assert first["created"] is True
    assert second["created"] is False
    assert second["domain_urn"] == MARKETING_URN
    assert "note" in second
    assert len(_calls(mock_client, "createDomain")) == 1


def test_create_domain_skips_slot_held_by_renamed_domain(mock_client, server):
    server.add(MARKETING_URN, "Marketing (old)")

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == MARKETING_SLOT_1_URN


def test_create_domain_skips_slot_held_by_moved_domain(mock_client, server):
    server.add(PARENT_URN, "Parent")
    server.add(MARKETING_URN, "Marketing", parent=PARENT_URN)

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == MARKETING_SLOT_1_URN


def test_create_domain_returns_domain_found_in_later_slot(mock_client, server):
    server.add(MARKETING_URN, "Marketing (old)")
    server.add(MARKETING_SLOT_1_URN, "Marketing")

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is False
    assert result["domain_urn"] == MARKETING_SLOT_1_URN


def test_create_domain_nested_under_hidden_parent_is_found(mock_client, server):
    """The direct parent comes from the aspect, so a parent the caller cannot
    view in GraphQL still matches and the existing domain is not duplicated."""
    server.add(PARENT_URN, "Marketing")
    server.add(CAMPAIGNS_UNDER_PARENT_URN, "Campaigns", parent=PARENT_URN)
    server.hidden = {PARENT_URN}

    with DataHubContext(mock_client):
        result = create_domain(name="Campaigns", parent_domain_urn=PARENT_URN)

    assert result["created"] is False
    assert result["domain_urn"] == CAMPAIGNS_UNDER_PARENT_URN
    assert _calls(mock_client, "createDomain") == []


def test_create_domain_all_slots_taken(mock_client):
    mock_client._graph.get_aspect.side_effect = lambda urn, cls: (
        StatusClass(removed=False)
        if cls is StatusClass
        else DomainPropertiesClass(name="Renamed")
    )

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="renamed, moved or deleted"):
            create_domain(name="Marketing")
    properties_reads = [
        call
        for call in mock_client._graph.get_aspect.call_args_list
        if call.args[1] is DomainPropertiesClass
    ]
    assert len(properties_reads) == 10
    assert _calls(mock_client, "createDomain") == []


def test_create_domain_skips_slot_held_by_deleted_domain(mock_client, server):
    """A deleted domain keeps its id; creating into it would leave the new domain
    deleted, so the next slot is used instead of returning the deleted one."""
    server.add(MARKETING_URN, "Marketing")
    server.deleted = {MARKETING_URN}

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == MARKETING_SLOT_1_URN


def test_create_domain_ignores_deleted_same_name_domain_from_search(
    mock_client, server
):
    server.add("urn:li:domain:ui-made", "Marketing")
    server.deleted = {"urn:li:domain:ui-made"}
    server.listed = [("urn:li:domain:ui-made", "Marketing")]

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == MARKETING_URN


def test_create_domain_under_deleted_parent_is_refused(mock_client, server):
    server.add(PARENT_URN, "Marketing")
    server.deleted = {PARENT_URN}

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="deleted"):
            create_domain(name="Campaigns", parent_domain_urn=PARENT_URN)
    assert _calls(mock_client, "createDomain") == []


def test_create_domain_id_is_stable_and_scoped_by_parent(mock_client, server):
    server.add(PARENT_URN, "Marketing")

    with DataHubContext(mock_client):
        create_domain(name="Campaigns")
        server.domains.pop(f"urn:li:domain:{server.created_ids[0]}")
        create_domain(name="Campaigns")
        create_domain(name="Campaigns", parent_domain_urn=PARENT_URN)

    ids = server.created_ids
    assert ids[0] == ids[1]
    assert ids[0] != ids[2]


def test_create_domain_returns_existing_domain_found_by_exact_name(mock_client, server):
    """A domain made elsewhere with the same name and parent is reused."""
    server.add("urn:li:domain:other", "marketing")
    server.add("urn:li:domain:ui-made", "Marketing")
    server.listed = [
        ("urn:li:domain:other", "marketing"),
        ("urn:li:domain:ui-made", "Marketing"),
    ]

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is False
    assert result["domain_urn"] == "urn:li:domain:ui-made"
    assert _calls(mock_client, "createDomain") == []


def test_create_domain_name_match_under_other_parent_is_not_reused(mock_client, server):
    """A search hit whose aspect shows a different parent (stale index) is ignored."""
    server.add(PARENT_URN, "Parent")
    server.add("urn:li:domain:moved", "Marketing", parent=PARENT_URN)
    server.listed = [("urn:li:domain:moved", "Marketing")]

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == MARKETING_URN


def test_create_domain_ignores_partial_name_matches(mock_client, server):
    server.add("urn:li:domain:ops", "Marketing Ops")
    server.listed = [("urn:li:domain:ops", "Marketing Ops")]

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == MARKETING_URN


def test_create_domain_resolves_race_with_concurrent_create(mock_client, server):
    """If GMS rejects the create because the id now exists, return that domain."""

    def create_then_fail(**kwargs):
        if kwargs["operation_name"] == "createDomain":
            server.add(MARKETING_URN, "Marketing")
            raise Exception("This Domain already exists!")
        return FakeDomainServer.execute_graphql(server, **kwargs)

    mock_client._graph.execute_graphql.side_effect = create_then_fail

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is False
    assert result["domain_urn"] == MARKETING_URN


def test_create_domain_raises_when_create_fails(mock_client, server):
    server.create_error = Exception("Unauthorized")

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError, match="Unauthorized"):
            create_domain(name="Marketing")


def test_create_domain_empty_name(mock_client, server):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError):
            create_domain(name="   ")
    mock_client._graph.execute_graphql.assert_not_called()


def test_create_domain_missing_parent(mock_client, server):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            create_domain(name="Campaigns", parent_domain_urn=PARENT_URN)
    assert _calls(mock_client, "createDomain") == []


# Move domain tests

CHILD_URN = "urn:li:domain:campaigns"
GRANDCHILD_URN = "urn:li:domain:campaigns-emea"
OTHER_PARENT_URN = "urn:li:domain:sales"


@pytest.fixture
def tree(server):
    """marketing > campaigns > campaigns-emea, plus a top-level sales domain."""
    server.add(PARENT_URN, "Marketing")
    server.add(CHILD_URN, "Campaigns", parent=PARENT_URN)
    server.add(GRANDCHILD_URN, "EMEA", parent=CHILD_URN)
    server.add(OTHER_PARENT_URN, "Sales")
    return server


def test_move_domain_under_new_parent(mock_client, tree):
    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN, parent_domain_urn=OTHER_PARENT_URN)

    assert result["success"] is True
    move_input = _calls(mock_client, "moveDomain")[0].kwargs["variables"]["input"]
    assert move_input == {"resourceUrn": CHILD_URN, "parentDomain": OTHER_PARENT_URN}


def test_move_domain_to_top_level(mock_client, tree):
    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN)

    assert result["success"] is True
    move_input = _calls(mock_client, "moveDomain")[0].kwargs["variables"]["input"]
    assert move_input["parentDomain"] is None


def test_move_domain_already_under_parent_is_noop(mock_client, tree):
    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN, parent_domain_urn=PARENT_URN)

    assert result["success"] is True
    assert _calls(mock_client, "moveDomain") == []


def test_move_domain_already_top_level_is_noop(mock_client, tree):
    with DataHubContext(mock_client):
        result = move_domain(domain_urn=PARENT_URN, parent_domain_urn=None)

    assert result["success"] is True
    assert _calls(mock_client, "moveDomain") == []


def test_move_domain_with_hidden_parent_to_top_level_still_moves(mock_client, tree):
    """A nested domain whose parent the caller cannot view is not treated as
    already top-level: its direct parent is read from the aspect."""
    tree.hidden = {PARENT_URN, CHILD_URN}
    with DataHubContext(mock_client):
        move_domain(domain_urn=GRANDCHILD_URN, parent_domain_urn=None)

    assert len(_calls(mock_client, "moveDomain")) == 1


def test_move_domain_to_grandparent_is_not_a_noop(mock_client, tree):
    """With the intermediate parent hidden, the grandparent is not mistaken for
    the direct parent."""
    tree.hidden = {CHILD_URN}
    with DataHubContext(mock_client):
        move_domain(domain_urn=GRANDCHILD_URN, parent_domain_urn=PARENT_URN)

    move_input = _calls(mock_client, "moveDomain")[0].kwargs["variables"]["input"]
    assert move_input["parentDomain"] == PARENT_URN


def test_move_domain_under_own_descendant_is_refused(mock_client, tree):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="nested inside"):
            move_domain(domain_urn=PARENT_URN, parent_domain_urn=GRANDCHILD_URN)
    assert _calls(mock_client, "moveDomain") == []


def test_move_domain_descendant_walk_stops_on_cycle(mock_client, tree):
    tree.add(OTHER_PARENT_URN, "Sales", parent="urn:li:domain:loop")
    tree.add("urn:li:domain:loop", "Loop", parent=OTHER_PARENT_URN)

    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN, parent_domain_urn=OTHER_PARENT_URN)

    assert result["success"] is True


def test_move_deleted_domain_is_refused(mock_client, tree):
    tree.deleted = {CHILD_URN}

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="deleted"):
            move_domain(domain_urn=CHILD_URN, parent_domain_urn=OTHER_PARENT_URN)
    assert _calls(mock_client, "moveDomain") == []


def test_move_domain_under_deleted_parent_is_refused(mock_client, tree):
    tree.deleted = {OTHER_PARENT_URN}

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="deleted"):
            move_domain(domain_urn=CHILD_URN, parent_domain_urn=OTHER_PARENT_URN)
    assert _calls(mock_client, "moveDomain") == []


def test_move_domain_descendant_walk_stops_at_deleted_ancestor(mock_client, tree):
    """A deleted domain in the target's chain ends the walk without an error."""
    tree.add(OTHER_PARENT_URN, "Sales", parent="urn:li:domain:gone")
    tree.add("urn:li:domain:gone", "Gone", parent=CHILD_URN)
    tree.deleted = {"urn:li:domain:gone"}

    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN, parent_domain_urn=OTHER_PARENT_URN)

    assert result["success"] is True
    assert len(_calls(mock_client, "moveDomain")) == 1


def test_move_domain_surfaces_server_rejection(mock_client, tree):
    tree.move_error = Exception('"Campaigns" already exists in the destination')

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError, match="already exists"):
            move_domain(domain_urn=CHILD_URN, parent_domain_urn=OTHER_PARENT_URN)


def test_move_domain_under_itself(mock_client, tree):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError):
            move_domain(domain_urn=CHILD_URN, parent_domain_urn=CHILD_URN)
    mock_client._graph.execute_graphql.assert_not_called()


def test_move_domain_nonexistent_domain(mock_client, server):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            move_domain(domain_urn=CHILD_URN, parent_domain_urn=PARENT_URN)

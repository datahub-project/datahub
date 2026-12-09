"""Tests for domain management tools."""

from unittest.mock import Mock

import pytest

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


def _domain_entity(urn, name="Marketing", parent_urn=None):
    return {
        "entity": {
            "urn": urn,
            "type": "DOMAIN",
            "properties": {"name": name},
            "parentDomains": {
                "domains": [{"urn": parent_urn}] if parent_urn else [],
            },
        }
    }


def _calls(mock_client, operation_name):
    return [
        call
        for call in mock_client._graph.execute_graphql.call_args_list
        if call.kwargs["operation_name"] == operation_name
    ]


def test_create_domain_creates_with_deterministic_id(mock_client):
    """A new domain is created with an id derived from name and parent."""
    mock_client._graph.execute_graphql.side_effect = [
        {"entity": None},
        {"listDomains": {"domains": []}},
        {"createDomain": "urn:li:domain:created"},
    ]

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing", description="Marketing assets")

    assert result == {
        "success": True,
        "domain_urn": "urn:li:domain:created",
        "created": True,
    }
    create_input = _calls(mock_client, "createDomain")[0].kwargs["variables"]["input"]
    assert create_input["name"] == "Marketing"
    assert create_input["description"] == "Marketing assets"
    assert create_input["parentDomain"] is None
    lookup_urn = _calls(mock_client, "getDomainWithParent")[0].kwargs["variables"][
        "urn"
    ]
    assert lookup_urn == f"urn:li:domain:{create_input['id']}"


def test_create_domain_derived_urns_are_pinned(mock_client):
    """The derived id matches the shared scheme for a top-level and a nested domain."""
    for parent, name, expected in (
        (None, "Marketing", MARKETING_URN),
        (PARENT_URN, "Campaigns", CAMPAIGNS_UNDER_PARENT_URN),
    ):
        mock_client._graph.execute_graphql.reset_mock()
        responses = [] if parent is None else [_domain_entity(parent)]
        responses += [
            {"entity": None},
            {"listDomains": {"domains": []}},
            {"createDomain": expected},
        ]
        mock_client._graph.execute_graphql.side_effect = responses
        with DataHubContext(mock_client):
            create_domain(name=name, parent_domain_urn=parent)
        create_input = _calls(mock_client, "createDomain")[0].kwargs["variables"][
            "input"
        ]
        assert f"urn:li:domain:{create_input['id']}" == expected


def test_create_domain_skips_slot_held_by_renamed_domain(mock_client):
    """A derived id held by a domain that was renamed is skipped for the next slot."""

    def fake_graphql(**kwargs):
        op = kwargs["operation_name"]
        if op == "getDomainWithParent":
            if kwargs["variables"]["urn"] == MARKETING_URN:
                return _domain_entity(MARKETING_URN, name="Marketing (old)")
            return {"entity": None}
        if op == "listDomainsByName":
            return {"listDomains": {"domains": []}}
        return {"createDomain": MARKETING_SLOT_1_URN}

    mock_client._graph.execute_graphql.side_effect = fake_graphql

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    create_input = _calls(mock_client, "createDomain")[0].kwargs["variables"]["input"]
    assert f"urn:li:domain:{create_input['id']}" == MARKETING_SLOT_1_URN


def test_create_domain_returns_domain_found_in_later_slot(mock_client):
    """A repeat create finds the domain it made in a later slot."""

    def fake_graphql(**kwargs):
        urn = kwargs["variables"]["urn"]
        if urn == MARKETING_URN:
            return _domain_entity(urn, name="Marketing", parent_urn=PARENT_URN)
        return _domain_entity(urn, name="Marketing")

    mock_client._graph.execute_graphql.side_effect = fake_graphql

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is False
    assert result["domain_urn"] == MARKETING_SLOT_1_URN


def test_create_domain_all_slots_taken(mock_client):
    mock_client._graph.execute_graphql.side_effect = lambda **kwargs: _domain_entity(
        kwargs["variables"]["urn"], name="Renamed"
    )

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="renamed or moved"):
            create_domain(name="Marketing")
    assert len(_calls(mock_client, "getDomainWithParent")) == 10
    assert _calls(mock_client, "createDomain") == []


def test_create_domain_id_is_stable_and_scoped_by_parent(mock_client):
    """Retries reuse the same id; the same name under another parent does not."""
    ids = []
    for parent in (None, None, PARENT_URN):
        mock_client._graph.execute_graphql.reset_mock()
        responses = [] if parent is None else [_domain_entity(parent)]
        responses += [
            {"entity": None},
            {"listDomains": {"domains": []}},
            {"createDomain": "urn:li:domain:x"},
        ]
        mock_client._graph.execute_graphql.side_effect = responses
        with DataHubContext(mock_client):
            create_domain(name="Campaigns", parent_domain_urn=parent)
        create_input = _calls(mock_client, "createDomain")[0].kwargs["variables"][
            "input"
        ]
        assert create_input["parentDomain"] == parent
        ids.append(create_input["id"])

    assert ids[0] == ids[1]
    assert ids[0] != ids[2]


def test_create_domain_repeat_returns_existing_without_creating(mock_client):
    """A second create with the same name and parent returns created=False."""
    mock_client._graph.execute_graphql.side_effect = lambda **kwargs: _domain_entity(
        kwargs["variables"]["urn"]
    )

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["success"] is True
    assert result["created"] is False
    assert result["domain_urn"] == MARKETING_URN
    assert "note" in result
    assert _calls(mock_client, "createDomain") == []


def test_create_domain_returns_existing_domain_found_by_exact_name(mock_client):
    """A domain made elsewhere with the same name and parent is reused."""
    mock_client._graph.execute_graphql.side_effect = [
        {"entity": None},
        {
            "listDomains": {
                "domains": [
                    {"urn": "urn:li:domain:other", "properties": {"name": "marketing"}},
                    {
                        "urn": "urn:li:domain:ui-made",
                        "properties": {"name": "Marketing"},
                    },
                ]
            }
        },
    ]

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is False
    assert result["domain_urn"] == "urn:li:domain:ui-made"
    assert _calls(mock_client, "createDomain") == []
    list_input = _calls(mock_client, "listDomainsByName")[0].kwargs["variables"][
        "input"
    ]
    assert list_input["parentDomain"] is None


def test_create_domain_ignores_partial_name_matches(mock_client):
    """Search hits that are not an exact name match do not count as existing."""
    mock_client._graph.execute_graphql.side_effect = [
        {"entity": None},
        {
            "listDomains": {
                "domains": [
                    {
                        "urn": "urn:li:domain:ops",
                        "properties": {"name": "Marketing Ops"},
                    }
                ]
            }
        },
        {"createDomain": "urn:li:domain:new"},
    ]

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is True
    assert result["domain_urn"] == "urn:li:domain:new"


def test_create_domain_resolves_race_with_concurrent_create(mock_client):
    """If GMS rejects the create because the id now exists, return that domain."""
    state = {"created": False}

    def fake_graphql(**kwargs):
        op = kwargs["operation_name"]
        if op == "getDomainWithParent":
            if state["created"]:
                return _domain_entity(kwargs["variables"]["urn"])
            return {"entity": None}
        if op == "listDomainsByName":
            return {"listDomains": {"domains": []}}
        state["created"] = True
        raise Exception("This Domain already exists!")

    mock_client._graph.execute_graphql.side_effect = fake_graphql

    with DataHubContext(mock_client):
        result = create_domain(name="Marketing")

    assert result["created"] is False
    assert result["domain_urn"] == MARKETING_URN


def test_create_domain_raises_when_create_fails(mock_client):
    """A create error with no existing domain to fall back on is raised."""
    mock_client._graph.execute_graphql.side_effect = [
        {"entity": None},
        {"listDomains": {"domains": []}},
        Exception("Unauthorized"),
        {"entity": None},
        {"listDomains": {"domains": []}},
    ]

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError, match="Unauthorized"):
            create_domain(name="Marketing")


def test_create_domain_empty_name(mock_client):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError):
            create_domain(name="   ")
    mock_client._graph.execute_graphql.assert_not_called()


def test_create_domain_missing_parent(mock_client):
    mock_client._graph.execute_graphql.side_effect = [{"entity": None}]

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            create_domain(name="Campaigns", parent_domain_urn=PARENT_URN)
    assert _calls(mock_client, "createDomain") == []


# Move domain tests

CHILD_URN = "urn:li:domain:campaigns"
OTHER_PARENT_URN = "urn:li:domain:sales"


def test_move_domain_under_new_parent(mock_client):
    mock_client._graph.execute_graphql.side_effect = [
        _domain_entity(CHILD_URN, "Campaigns", parent_urn=PARENT_URN),
        _domain_entity(OTHER_PARENT_URN, "Sales"),
        {"moveDomain": True},
    ]

    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN, parent_domain_urn=OTHER_PARENT_URN)

    assert result["success"] is True
    move_input = _calls(mock_client, "moveDomain")[0].kwargs["variables"]["input"]
    assert move_input == {"resourceUrn": CHILD_URN, "parentDomain": OTHER_PARENT_URN}


def test_move_domain_to_top_level(mock_client):
    mock_client._graph.execute_graphql.side_effect = [
        _domain_entity(CHILD_URN, "Campaigns", parent_urn=PARENT_URN),
        {"moveDomain": True},
    ]

    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN)

    assert result["success"] is True
    move_input = _calls(mock_client, "moveDomain")[0].kwargs["variables"]["input"]
    assert move_input["parentDomain"] is None


def test_move_domain_already_under_parent_is_noop(mock_client):
    mock_client._graph.execute_graphql.side_effect = [
        _domain_entity(CHILD_URN, "Campaigns", parent_urn=PARENT_URN),
        _domain_entity(PARENT_URN),
    ]

    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN, parent_domain_urn=PARENT_URN)

    assert result["success"] is True
    assert _calls(mock_client, "moveDomain") == []


def test_move_domain_already_top_level_is_noop(mock_client):
    mock_client._graph.execute_graphql.side_effect = [
        _domain_entity(CHILD_URN, "Campaigns"),
    ]

    with DataHubContext(mock_client):
        result = move_domain(domain_urn=CHILD_URN, parent_domain_urn=None)

    assert result["success"] is True
    assert _calls(mock_client, "moveDomain") == []


def test_move_domain_surfaces_server_rejection(mock_client):
    """GMS refusing the move (e.g. under a descendant) is raised with its reason."""
    mock_client._graph.execute_graphql.side_effect = [
        _domain_entity(PARENT_URN),
        _domain_entity(CHILD_URN, "Campaigns", parent_urn=PARENT_URN),
        Exception("Cannot move a domain under one of its own descendants."),
    ]

    with DataHubContext(mock_client):
        with pytest.raises(RuntimeError, match="descendants"):
            move_domain(domain_urn=PARENT_URN, parent_domain_urn=CHILD_URN)


def test_move_domain_under_itself(mock_client):
    with DataHubContext(mock_client):
        with pytest.raises(ValueError):
            move_domain(domain_urn=CHILD_URN, parent_domain_urn=CHILD_URN)
    mock_client._graph.execute_graphql.assert_not_called()


def test_move_domain_nonexistent_domain(mock_client):
    mock_client._graph.execute_graphql.side_effect = [{"entity": None}]

    with DataHubContext(mock_client):
        with pytest.raises(ValueError, match="does not exist"):
            move_domain(domain_urn=CHILD_URN, parent_domain_urn=PARENT_URN)

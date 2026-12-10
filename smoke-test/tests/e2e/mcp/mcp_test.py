"""MCP through the frontend's /mcp route, served by datahub-ai-service.

The service follows GMS's auth mode, so these tests read it from GMS /config:
with auth on a caller needs a PAT and acts as itself; with auth off no token
is needed, calls run as the system user, and requests that look like DNS
rebinding are refused.
"""

import logging
from typing import Iterator, List, Optional

import pytest
import requests

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (
    DataProductPropertiesClass,
    DatasetPropertiesClass,
    DomainPropertiesClass,
)
from tests.e2e.mcp.mcp_client import McpClient
from tests.e2e.utils import (
    delete_urn,
    execute_graphql,
    get_frontend_url,
    get_gms_url,
    unique_dataset_urn,
    unique_suffix,
    wait_for_writes_to_sync,
    with_test_retry,
)
from utilities.backends import Capability
from utilities.domains import Domain

logger = logging.getLogger(__name__)

# /mcp is a Play frontend route (proxied to datahub-ai-service).
pytestmark = [
    pytest.mark.domain(Domain.AI),
    pytest.mark.requires(Capability.PLAY_FRONTEND),
]

SYSTEM_USER_URN = "urn:li:corpuser:__datahub_system"


@pytest.fixture(scope="module")
def mcp_url() -> str:
    return f"{get_frontend_url()}/mcp"


@pytest.fixture(scope="module")
def gms_auth_enabled() -> bool:
    response = requests.get(f"{get_gms_url()}/config", timeout=30)
    response.raise_for_status()
    enabled = response.json()["authentication"]["enabled"]
    logger.info("GMS authentication enabled: %s", enabled)
    return enabled


@pytest.fixture(scope="module")
def caller_urn(auth_session, gms_auth_enabled: bool) -> str:
    if not gms_auth_enabled:
        return SYSTEM_USER_URN
    # Whoever owns the session's token: the default admin locally, another user
    # when ADMIN_USERNAME or a prebuilt token is set.
    data = execute_graphql(auth_session, "query { me { corpUser { urn } } }")
    return data["data"]["me"]["corpUser"]["urn"]


@pytest.mark.parametrize("modern", [False, True], ids=["legacy", "modern"])
def test_get_me_through_frontend(auth_session, mcp_url, caller_urn, modern):
    client = McpClient(mcp_url, token=auth_session.gms_token(), modern=modern)
    client.connect()

    assert "get_me" in client.list_tool_names()
    me = client.call_tool("get_me")
    assert me["data"]["corpUser"]["urn"] == caller_urn


def test_no_token(mcp_url, gms_auth_enabled):
    client = McpClient(mcp_url)
    if gms_auth_enabled:
        response = client.post("tools/list")
        assert response.status_code == 401
        assert response.headers["WWW-Authenticate"].startswith("Bearer")
    else:
        client.connect()
        me = client.call_tool("get_me")
        assert me["data"]["corpUser"]["urn"] == SYSTEM_USER_URN


def test_garbage_token_rejected(mcp_url, gms_auth_enabled):
    if not gms_auth_enabled:
        pytest.skip("GMS ignores tokens while its authentication is off")
    response = McpClient(mcp_url, token="not-a-token").post("tools/list")
    assert response.status_code == 401


def test_rebinding_request_rejected(mcp_url, gms_auth_enabled):
    if gms_auth_enabled:
        pytest.skip("Host checks guard only the token-free mode")
    response = McpClient(mcp_url).post(
        "tools/list",
        headers={
            "Host": "attacker.example:9002",
            "Origin": "http://attacker.example:9002",
        },
    )
    assert response.status_code == 403


@pytest.fixture
def created_urns(graph_client) -> Iterator[List[str]]:
    """URNs a test creates; each is deleted afterwards, even when the test fails."""
    urns: List[str] = []
    yield urns
    for urn in urns:
        try:
            delete_urn(graph_client, urn)
        except Exception:
            logger.warning("cleanup failed for %s", urn, exc_info=True)


@with_test_retry()
def _assert_tag_applied(auth_session, dataset_urn: str, tag_urn: str) -> None:
    data = execute_graphql(
        auth_session,
        """query datasetTags($urn: String!) {
            dataset(urn: $urn) { globalTags { tags { tag { urn } } } }
        }""",
        {"urn": dataset_urn},
    )
    tags = (data["data"]["dataset"]["globalTags"] or {}).get("tags") or []
    assert tag_urn in [t["tag"]["urn"] for t in tags]


def test_create_tag_then_add_tags(auth_session, graph_client, mcp_url, created_urns):
    """Write tools are on by default: create a tag (idempotent by name) and apply it."""
    dataset_urn = unique_dataset_urn("mcp-writes")
    created_urns.append(dataset_urn)
    graph_client.emit_mcp(
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=DatasetPropertiesClass(name="mcp-writes"),
        )
    )
    wait_for_writes_to_sync()

    client = McpClient(mcp_url, token=auth_session.gms_token())
    client.connect()
    assert {"create_tag", "add_tags"} <= client.list_tool_names()

    tag_name = f"mcp-smoke-{unique_suffix()}"
    tag_urn = f"urn:li:tag:{tag_name}"
    created_urns.append(tag_urn)
    first = client.call_tool("create_tag", {"name": tag_name})
    assert first["urn"] == tag_urn
    assert first["created"] is True
    wait_for_writes_to_sync()

    second = client.call_tool("create_tag", {"name": tag_name})
    assert second["urn"] == tag_urn
    assert second["created"] is False

    added = client.call_tool(
        "add_tags", {"tag_urns": [tag_urn], "entity_urns": [dataset_urn]}
    )
    assert added["success"] is True

    _assert_tag_applied(auth_session, dataset_urn, tag_urn)


def _product_assets(graph_client, product_urn: str) -> List[str]:
    properties = graph_client.get_aspect(product_urn, DataProductPropertiesClass)
    return [a.destinationUrn for a in (properties.assets or [])] if properties else []


def _parent_domain(graph_client, domain_urn: str) -> Optional[str]:
    properties = graph_client.get_aspect(domain_urn, DomainPropertiesClass)
    assert properties is not None
    return properties.parentDomain


def test_domain_and_data_product_tools(
    auth_session, graph_client, mcp_url, created_urns
):
    dataset_urn = unique_dataset_urn("mcp-e2e-dp")
    created_urns.append(dataset_urn)
    graph_client.emit_mcp(
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=DatasetPropertiesClass(name="mcp-e2e-dp"),
        )
    )
    wait_for_writes_to_sync()

    client = McpClient(mcp_url, token=auth_session.gms_token())
    client.connect()
    assert {
        "create_domain",
        "move_domain",
        "create_data_product",
        "add_assets_to_data_product",
        "remove_assets_from_data_product",
    } <= client.list_tool_names()

    suffix = unique_suffix()
    domain_name = f"mcp-e2e-domain-{suffix}"
    first = client.call_tool("create_domain", {"name": domain_name})
    domain_urn = first["domain_urn"]
    created_urns.append(domain_urn)
    assert first["success"] is True
    assert first["created"] is True
    wait_for_writes_to_sync()

    second = client.call_tool("create_domain", {"name": domain_name})
    assert second["domain_urn"] == domain_urn
    assert second["created"] is False

    parent = client.call_tool("create_domain", {"name": f"mcp-e2e-parent-{suffix}"})
    parent_urn = parent["domain_urn"]
    created_urns.append(parent_urn)

    product = client.call_tool(
        "create_data_product",
        {"domain_urn": domain_urn, "name": f"mcp-e2e-product-{suffix}"},
    )
    product_urn = product["data_product_urn"]
    created_urns.insert(0, product_urn)
    assert product["created"] is True
    wait_for_writes_to_sync()

    added = client.call_tool(
        "add_assets_to_data_product",
        {"data_product_urn": product_urn, "entity_urns": [dataset_urn]},
    )
    assert added["added"] == [dataset_urn]
    assert _product_assets(graph_client, product_urn) == [dataset_urn]
    wait_for_writes_to_sync()

    removed = client.call_tool(
        "remove_assets_from_data_product",
        {"data_product_urn": product_urn, "entity_urns": [dataset_urn]},
    )
    assert removed["removed"] == [dataset_urn]
    assert _product_assets(graph_client, product_urn) == []

    moved = client.call_tool(
        "move_domain", {"domain_urn": domain_urn, "parent_domain_urn": parent_urn}
    )
    assert moved["success"] is True
    assert _parent_domain(graph_client, domain_urn) == parent_urn
    wait_for_writes_to_sync()

    top = client.call_tool("move_domain", {"domain_urn": domain_urn})
    assert top["success"] is True
    assert _parent_domain(graph_client, domain_urn) is None

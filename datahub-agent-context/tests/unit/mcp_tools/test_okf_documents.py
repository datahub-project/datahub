"""OKF document fields in the document tools' responses."""

import json
import pathlib
from unittest.mock import Mock

import pytest

from datahub_agent_context.context import DataHubContext
from datahub_agent_context.mcp_tools import helpers
from datahub_agent_context.mcp_tools.entities import get_entities

GQL_DIR = pathlib.Path(helpers.__file__).parent / "gql"

OKF_SELECTION = {
    "type",
    "status",
    "conceptId",
    "declaredId",
    "description",
    "staleAfter",
    "location",
    "rootPath",
    "okfVersion",
    "frontmatter",
}


@pytest.mark.parametrize(
    "gql_file",
    ["document_search.gql", "document_semantic_search.gql", "document_okf.gql"],
)
def test_gql_selects_okf_properties(gql_file):
    lines = (GQL_DIR / gql_file).read_text().splitlines()
    first = next(i for i, line in enumerate(lines) if "okfProperties {" in line)
    block, depth = [], 0
    for line in lines[first:]:
        block.append(line)
        depth += line.count("{") - line.count("}")
        if depth == 0:
            break
    assert {line.split()[0] for line in block} >= OKF_SELECTION
    # Untagged so OSS servers get it; projection strips it on servers without it.
    assert not any("#[" in line for line in block)


def test_small_frontmatter_is_returned_as_an_object():
    okf = {"type": "Guide", "frontmatter": json.dumps({"id": "guide:mau"})}
    helpers.cap_okf_frontmatter({"searchResults": [{"entity": {"okfProperties": okf}}]})
    assert okf["frontmatter"] == {"id": "guide:mau"}


def test_large_frontmatter_is_omitted_with_a_note():
    big = json.dumps({"notes": "x" * (helpers.OKF_FRONTMATTER_CHAR_LIMIT + 1)})
    okf = {"type": "Guide", "frontmatter": big}
    helpers.cap_okf_frontmatter({"okfProperties": okf})
    assert "frontmatter" not in okf
    assert okf["type"] == "Guide"
    assert str(len(big)) in okf["frontmatterOmitted"]


@pytest.fixture
def mock_client():
    client = Mock()
    client._graph = Mock()
    client._graph.exists.return_value = True
    return client


def test_get_entities_adds_okf_properties_for_documents(mock_client):
    urn = "urn:li:document:mau"
    okf = {
        "type": "Guide",
        "conceptId": "guides/mau",
        "frontmatter": json.dumps({"id": "guide:mau"}),
    }
    mock_client._graph.execute_graphql.side_effect = [
        {"entity": {"urn": urn, "type": "DOCUMENT"}},
        {"entity": {"urn": urn, "okfProperties": okf}},
        {"entity": {}},
    ]

    with DataHubContext(mock_client):
        [result] = get_entities([urn])

    operations = [
        call.kwargs["operation_name"]
        for call in mock_client._graph.execute_graphql.call_args_list
    ]
    assert operations[:2] == ["GetEntity", "GetDocumentOkfProperties"]
    assert result["okfProperties"]["conceptId"] == "guides/mau"
    assert result["okfProperties"]["frontmatter"] == {"id": "guide:mau"}


def test_get_entities_survives_okf_lookup_failure(mock_client):
    urn = "urn:li:document:plain"
    mock_client._graph.execute_graphql.side_effect = [
        {"entity": {"urn": urn, "type": "DOCUMENT"}},
        RuntimeError("boom"),
        {"entity": {}},
    ]

    with DataHubContext(mock_client):
        [result] = get_entities([urn])

    assert result["urn"] == urn
    assert "okfProperties" not in result


def test_get_entities_skips_okf_lookup_for_other_entities(mock_client):
    urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t,PROD)"
    mock_client._graph.execute_graphql.side_effect = [
        {"entity": {"urn": urn}},
        {"entity": {}},
    ]

    with DataHubContext(mock_client):
        get_entities([urn])

    operations = [
        call.kwargs["operation_name"]
        for call in mock_client._graph.execute_graphql.call_args_list
    ]
    assert "GetDocumentOkfProperties" not in operations

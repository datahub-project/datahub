"""Tests for #[NEWER_GMS] / #[CLOUD] field handling in execute_graphql."""

import gc
import re
from typing import Any, Iterator
from unittest.mock import Mock

import pytest

from datahub_agent_context.context import DataHubContext
from datahub_agent_context.mcp_tools import base
from datahub_agent_context.mcp_tools.base import execute_graphql
from datahub_agent_context.mcp_tools.documents import document_semantic_search_gql
from datahub_agent_context.mcp_tools.entities import get_entities

DOCUMENT_URN = "urn:li:document:okf-guide"


@pytest.fixture(autouse=True)
def _clear_support_cache() -> Iterator[None]:
    base._newer_gms_fallback_queries.clear()
    yield
    base._newer_gms_fallback_queries.clear()


def _oss_graph() -> Mock:
    graph = Mock()
    del graph.frontend_base_url  # OSS servers have no frontend base URL
    return graph


def _active_lines(query: str) -> list[str]:
    return [line for line in query.splitlines() if not line.lstrip().startswith("#")]


def _selects(query: str, pattern: str) -> bool:
    return any(re.search(pattern, line) for line in _active_lines(query))


def test_get_entities_sends_document_fields_to_oss() -> None:
    """On OSS, get_entities must ask for a Document's title, contents and owners."""
    graph = _oss_graph()
    graph.exists.return_value = True
    document = {
        "urn": DOCUMENT_URN,
        "type": "DOCUMENT",
        "info": {"title": "MAU guide", "contents": {"text": "How to count MAU"}},
    }
    sent: dict[str, str] = {}

    def fake_execute(query: str, operation_name: str, **_: Any) -> dict:
        sent[operation_name] = query
        if operation_name == "GetEntity":
            return {"entity": document}
        return {"entity": None}

    graph.execute_graphql.side_effect = fake_execute
    client = Mock()
    client._graph = graph

    with DataHubContext(client):
        [result] = get_entities([DOCUMENT_URN])

    query = sent["GetEntity"]
    assert _selects(query, r"\.\.\. on Document \{")
    assert _selects(query, r"^\s*contents \{")
    assert _selects(query, r"^\s*ownership \{")
    assert result["info"]["contents"]["text"] == "How to count MAU"


def test_oss_document_semantic_search_valid_on_first_try() -> None:
    """score is Cloud-only: OSS must not request it, nor need a fallback."""
    graph = _oss_graph()
    graph.execute_graphql.return_value = {"semanticSearchAcrossEntities": {}}

    execute_graphql(
        graph,
        query=document_semantic_search_gql,
        operation_name="documentSemanticSearch",
        variables={"query": "mau", "count": 5},
    )

    graph.execute_graphql.assert_called_once()
    query = graph.execute_graphql.call_args.kwargs["query"]
    assert not _selects(query, r"^\s*score\b")


def test_cloud_document_semantic_search_requests_score() -> None:
    graph = Mock()
    graph.frontend_base_url = "https://example.acryl.io"
    graph.execute_graphql.return_value = {"semanticSearchAcrossEntities": {}}

    execute_graphql(
        graph,
        query=document_semantic_search_gql,
        operation_name="documentSemanticSearch",
        variables={"query": "mau", "count": 5},
    )

    query = graph.execute_graphql.call_args.kwargs["query"]
    assert _selects(query, r"^\s*score\b")


NEWER_QUERY_A = "query a {\n  me {\n    newField  #[NEWER_GMS]\n  }\n}"
NEWER_QUERY_B = "query b {\n  me {\n    otherField  #[NEWER_GMS]\n  }\n}"


def test_fallback_is_cached_per_query() -> None:
    """A schema error in one query must not drop newer fields from other queries."""
    graph = _oss_graph()
    calls: list[str] = []

    def fake_execute(query: str, **_: Any) -> dict:
        calls.append(query)
        if _selects(query, r"newField"):
            raise Exception("Validation error (FieldUndefined@[me/newField])")
        return {"ok": True}

    graph.execute_graphql.side_effect = fake_execute

    assert execute_graphql(graph, query=NEWER_QUERY_A) == {"ok": True}
    assert len(calls) == 2  # full query, then the fallback

    execute_graphql(graph, query=NEWER_QUERY_B)
    assert _selects(calls[-1], r"otherField")

    execute_graphql(graph, query=NEWER_QUERY_A)
    assert len(calls) == 4  # cached: straight to the fallback
    assert not _selects(calls[-1], r"newField")


def test_failed_fallback_is_not_cached() -> None:
    """If the fallback fails too, the next call must probe newer fields again."""
    graph = _oss_graph()
    graph.execute_graphql.side_effect = Exception("Validation error (FieldUndefined)")

    with pytest.raises(Exception, match="FieldUndefined"):
        execute_graphql(graph, query=NEWER_QUERY_A)
    with pytest.raises(Exception, match="FieldUndefined"):
        execute_graphql(graph, query=NEWER_QUERY_A)

    queries = [call.kwargs["query"] for call in graph.execute_graphql.call_args_list]
    assert [_selects(q, r"newField") for q in queries] == [True, False, True, False]


def _schema_error_on_new_field(query: str, **_: Any) -> dict:
    if _selects(query, r"newField"):
        raise Exception("Validation error (FieldUndefined@[me/newField])")
    return {"ok": True}


def test_fallback_is_not_shared_by_graphs_with_the_same_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CPython reuses a freed object's id(); a new graph must not inherit the
    old graph's fallbacks. Force the collision by making every id() equal."""
    monkeypatch.setattr(base, "id", lambda _obj: 1, raising=False)
    old_graph = _oss_graph()
    old_graph.execute_graphql.side_effect = _schema_error_on_new_field
    execute_graphql(old_graph, query=NEWER_QUERY_A)

    new_graph = _oss_graph()
    new_graph.execute_graphql.return_value = {"ok": True}
    execute_graphql(new_graph, query=NEWER_QUERY_A)

    new_graph.execute_graphql.assert_called_once()
    assert _selects(new_graph.execute_graphql.call_args.kwargs["query"], r"newField")


def test_fallbacks_are_dropped_with_their_graph() -> None:
    """Fallbacks are tied to the graph object and go away when it is freed."""
    graph = _oss_graph()
    base._record_newer_gms_fallback(graph, NEWER_QUERY_A)
    assert not base._newer_gms_fields_supported(graph, NEWER_QUERY_A)

    del graph
    gc.collect()

    assert len(base._newer_gms_fallback_queries) == 0

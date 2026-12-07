"""search_documents: what it sends to DataHub and what it returns."""

import json
from typing import Any, Optional, Sequence, cast
from unittest.mock import MagicMock, patch

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from datahub_core_mcp_tools.graphql_helpers import with_datahub_client
from datahub_core_mcp_tools.mcp_server import register_tools
from datahub_core_mcp_tools.openapi_client import RawVersionedBatch, VersionedAspectPair
from datahub_core_mcp_tools.read_backend import JsonObject, ReadBackendBinding
from datahub_core_mcp_tools.result_policy import (
    ANNOTATION_KEY,
    DEFAULT_POLICY_DOCUMENT_URN,
    ResultPolicyBinding,
)
from datahub_core_mcp_tools.search_flags import SearchFlagsOverride
from datahub_core_mcp_tools.tool_context import ToolContext
from datahub_core_mcp_tools.tools.documents import (
    MEANING_ONLY_FACETS_ERROR,
    SEMANTIC_FAILED_NOTE,
    SEMANTIC_OFF_NOTE,
    SearchResponse,
    _looks_like_natural_language,
    _merge_search_results,
    match_all,
    search_documents,
)
from datahub_core_mcp_tools.view_preference import CustomView, NoView

# 2026-05-20T13:45:00Z
MAY_20_MS = 1779284700000


def _doc(urn: str, **extra: Any) -> dict:
    return {"entity": {"urn": urn, "info": {"title": urn.rsplit(":", 1)[-1]}}, **extra}


class FakeBackend:
    """A ReadBackend whose document searches return fixed keyword/semantic hits."""

    def __init__(
        self,
        keyword: Optional[list[dict]] = None,
        semantic: Optional[list[dict]] = None,
        semantic_error: Optional[Exception] = None,
        keyword_total: Optional[int] = None,
        keyword_by_query: Optional[dict[str, list[dict]]] = None,
    ) -> None:
        self.keyword = keyword or []
        self.semantic = semantic or []
        self.semantic_error = semantic_error
        # What the keyword leg reports as its total when it holds more than it returns.
        self.keyword_total = keyword_total
        self.keyword_by_query = keyword_by_query or {}
        # Typed loosely so tests can index into what was sent.
        self.sent: list[tuple[bool, dict[str, Any]]] = []

    def exists(self, urn: str) -> bool:
        return True

    def aspects(self, urn: str) -> dict[str, JsonObject] | None:
        return None

    def entity(self, urn: str, *, include_contract: bool = False) -> None:
        return None

    def related_documents(self, urn: str, start: int, count: int) -> dict:
        return {}

    def search_entities(self, variables: JsonObject) -> JsonObject:
        return {}

    def document_contents(self, urns: list[str]) -> list[JsonObject | None]:
        return []

    def dataset_usage(self, urn: str, time_range: str) -> JsonObject | None:
        return None

    def aspect_versions(self, pairs: list[VersionedAspectPair]) -> RawVersionedBatch:
        return RawVersionedBatch(aspects={}, errors={}, http_calls=0)

    def glossary_term_version(self, urn: str) -> JsonObject | None:
        return None

    def version_set_history(
        self, urn: str, start: int, count: int
    ) -> JsonObject | None:
        return None

    def glossary_terms(self, urns: list[str]) -> list[JsonObject | None]:
        return []

    def tags_named(self, name: str, count: int) -> list[JsonObject]:
        return []

    def structured_property_definitions(self, urns: list[str]) -> dict[str, JsonObject]:
        return {}

    def structured_property(self, urn: str) -> dict | None:
        return None

    def ingestion_source(self, urn: str) -> dict | None:
        return None

    def ingestion_sources(self, variables: dict) -> dict:
        return {}

    def ingestion_executions(self, urn: str, start: int, count: int) -> dict | None:
        return None

    def execution_request(self, urn: str, *, report: bool = True) -> dict | None:
        return None

    def ingestion_run_rows(self, run_id: str, start: int, count: int) -> list:
        return []

    def lifecycle_stages(self, entity_type: str) -> list | None:
        return None

    def description_sources(self, urn: str) -> dict | None:
        return None

    def ownership_types_named(self, name: str, count: int) -> list[JsonObject]:
        return []

    def domains_named(
        self, name: str, parent_domain: str | None, count: int
    ) -> list[JsonObject]:
        return []

    def list_queries(self, variables: JsonObject) -> JsonObject:
        return {}

    def lineage_paths(self, variables: JsonObject) -> JsonObject:
        return {}

    def search_lineage(self, variables: JsonObject) -> JsonObject:
        return {}

    def search_documents(self, variables: JsonObject, *, semantic: bool) -> JsonObject:
        self.sent.append((semantic, dict(variables)))
        if semantic and self.semantic_error is not None:
            raise self.semantic_error
        query = cast(str, variables["query"])
        total = None
        if semantic:
            hits = self.semantic
        elif query in self.keyword_by_query:
            hits = self.keyword_by_query[query]
        else:
            hits, total = self.keyword, self.keyword_total
        start = cast(int, variables["start"])
        count = cast(int, variables["count"])
        page = hits[start : start + count]
        return cast(
            JsonObject,
            {
                "start": start,
                "count": len(page),
                "total": len(hits) if total is None else total,
                "searchResults": page,
                "facets": [{"field": "platform", "aggregations": []}],
            },
        )

    def variables(self, semantic: bool = False) -> dict[str, Any]:
        return next(v for s, v in self.sent if s == semantic)


def _run(backend: FakeBackend, *items: object, **kwargs: Any) -> dict:
    context = ToolContext([NoView(), ReadBackendBinding(backend), *items])
    with with_datahub_client(MagicMock(), tool_context=context):
        return search_documents(**kwargs)


def _rules(variables: dict[str, Any], field: str) -> list[dict]:
    return [
        rule
        for clause in variables["orFilters"]
        for rule in clause["and"]
        if rule["field"] == field
    ]


@pytest.fixture
def semantic_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEMANTIC_SEARCH_ENABLED", "true")


def test_keyword_search_returns_metadata_with_dates() -> None:
    hit = _doc("urn:li:document:runbook")
    hit["entity"]["info"]["lastModified"] = {"time": MAY_20_MS}
    backend = FakeBackend(keyword=[hit])

    result = _run(backend, query="/q deployment")

    semantic, variables = backend.sent[0]
    assert not semantic and len(backend.sent) == 1
    assert variables["query"] == "/q deployment"
    assert variables["start"] == 0
    assert variables["viewUrn"] is None
    assert variables["searchFlags"] == {
        "skipHighlighting": True,
        "maxAggValues": 10,
        "skipAggregates": True,
    }
    assert result["searchResults"][0]["entity"]["info"] == {
        "title": "runbook",
        "lastModified": "2026-05-20",
    }


def test_facets_are_requested_only_for_discovery() -> None:
    backend = FakeBackend(keyword=[_doc("urn:li:document:a")])

    _run(backend, query="*")
    facets_only = _run(backend, query="/q deployment", num_results=0)

    assert all("skipAggregates" not in v["searchFlags"] for _, v in backend.sent)
    assert "searchResults" not in facets_only
    assert facets_only["facets"]


def test_page_size_is_capped() -> None:
    backend = FakeBackend()

    _run(backend, query="/q runbook", num_results=500, offset=20)

    assert backend.variables()["count"] == 50
    assert backend.variables()["start"] == 20


def test_filters_compile_and_exclude_system_and_bridge_documents() -> None:
    backend = FakeBackend()

    _run(backend, query="*", filter="platform = notion OR platform = confluence")

    variables = backend.variables()
    assert len(variables["orFilters"]) == 2
    # Every OR branch carries the default exclusions, not only the last one.
    for clause in variables["orFilters"]:
        fields = {
            (rule["field"], tuple(rule["values"]), rule.get("negated", False))
            for rule in clause["and"]
        }
        assert ("sourceType", ("SYSTEM",), True) in fields
        assert ("typeNames", ("Bridge Document",), True) in fields
    platforms = {rule["values"][0] for rule in _rules(variables, "platform.keyword")}
    assert platforms == {
        "urn:li:dataPlatform:notion",
        "urn:li:dataPlatform:confluence",
    }


def test_a_filter_naming_system_or_bridge_documents_opts_in() -> None:
    backend = FakeBackend()

    _run(backend, query="*", filter="sourceType = SYSTEM")
    _run(backend, query="*", filter='subtype = "Bridge Document"')

    system_rules = _rules(backend.sent[0][1], "sourceType")
    assert [r.get("negated", False) for r in system_rules] == [False]
    bridge_rules = [
        r
        for r in _rules(backend.sent[1][1], "typeNames")
        if r["values"] == ["Bridge Document"]
    ]
    assert [r.get("negated", False) for r in bridge_rules] == [False]


def test_invalid_filter_is_a_tool_error() -> None:
    with pytest.raises(ToolError, match="Invalid filter"):
        _run(FakeBackend(), query="*", filter="platform = (notion")


def test_view_and_search_flag_overrides_apply() -> None:
    backend = FakeBackend()

    context = ToolContext(
        [
            CustomView(urn="urn:li:dataHubView:mine"),
            ReadBackendBinding(backend),
            SearchFlagsOverride({"skipCache": True}),
        ]
    )
    with with_datahub_client(MagicMock(), tool_context=context):
        search_documents(query="/q runbook")

    variables = backend.variables()
    assert variables["viewUrn"] == "urn:li:dataHubView:mine"
    assert variables["searchFlags"]["skipCache"] is True
    assert variables["searchFlags"]["skipHighlighting"] is True


def test_semantic_leg_is_off_by_default() -> None:
    backend = FakeBackend(keyword=[_doc("urn:li:document:a")])

    _run(backend, query="how do I deploy", semantic_query="deploying to production")

    assert [semantic for semantic, _ in backend.sent] == [False]


@pytest.mark.usefixtures("semantic_on")
def test_hybrid_search_merges_and_dedupes() -> None:
    backend = FakeBackend(
        keyword=[
            _doc(
                "urn:li:document:both",
                matchedFields=[{"name": "title", "value": "deploy"}],
            ),
            _doc("urn:li:document:kw"),
        ],
        semantic=[
            _doc("urn:li:document:sem"),
            _doc(
                "urn:li:document:both",
                matchedFields=[{"name": "chunk", "value": "kubectl apply"}],
            ),
        ],
    )

    result = _run(backend, query="/q deploy", semantic_query="how to deploy")

    assert [(r["entity"]["urn"], r["searchType"]) for r in result["searchResults"]] == [
        ("urn:li:document:both", "both"),
        ("urn:li:document:sem", "semantic"),
        ("urn:li:document:kw", "keyword"),
    ]
    assert result["searchResults"][0]["matchedFields"] == [
        {"name": "title", "value": "deploy"},
        {"name": "chunk", "value": "kubectl apply"},
    ]
    assert backend.variables(semantic=True)["query"] == "how to deploy"
    assert backend.variables(semantic=True)["start"] == 0
    assert result["total"] == 3


# Nulls, empty lists and empty objects are real frontmatter values: the response
# cleanup must not strip them from the parsed frontmatter.
OKF_FRONTMATTER: dict[str, Any] = {
    "id": "guide:mau",
    "owner": None,
    "tags": [],
    "extra": {},
}


def _okf_doc(urn: str) -> dict:
    hit = _doc(urn)
    hit["entity"]["okfProperties"] = {
        "type": "Guide",
        "frontmatter": json.dumps(OKF_FRONTMATTER),
    }
    return hit


@pytest.mark.usefixtures("semantic_on")
def test_keyword_and_hybrid_search_return_the_same_okf_frontmatter() -> None:
    urn = "urn:li:document:mau"

    keyword = _run(FakeBackend(keyword=[_okf_doc(urn)]), query="mau")
    hybrid = _run(
        FakeBackend(keyword=[_okf_doc(urn)], semantic=[_okf_doc(urn)]),
        query="mau",
        semantic_query="monthly active users",
    )

    for result in (keyword, hybrid):
        okf = result["searchResults"][0]["entity"]["okfProperties"]
        assert okf["frontmatter"] == OKF_FRONTMATTER


@pytest.mark.usefixtures("semantic_on")
def test_hybrid_pages_over_the_merged_pool() -> None:
    backend = FakeBackend(
        keyword=[_doc(f"urn:li:document:kw{i}") for i in range(5)],
        semantic=[_doc(f"urn:li:document:sem{i}") for i in range(5)],
    )

    result = _run(
        backend, query="/q deploy", semantic_query="deploying", num_results=3, offset=3
    )

    # Both legs fetch offset + num_results from the start, then the merge is sliced.
    for _, variables in backend.sent:
        assert variables["count"] == 6
        assert variables["start"] == 0
    assert result["start"] == 3
    assert result["count"] == 3
    assert [r["entity"]["urn"] for r in result["searchResults"]] == [
        "urn:li:document:sem1",
        "urn:li:document:kw2",
        "urn:li:document:sem2",
    ]


@pytest.mark.usefixtures("semantic_on")
def test_hybrid_total_counts_matches_beyond_the_fetched_pool() -> None:
    # Both legs return the same documents, so the merged pool is one page while
    # the keyword leg reports 30 matches: total must let a caller page on.
    docs = [_doc(f"urn:li:document:d{i}") for i in range(30)]
    backend = FakeBackend(keyword=docs, semantic=docs)

    result = _run(backend, query="/q deploy", semantic_query="deploying", num_results=5)

    assert result["count"] == 5
    assert result["total"] == 30


@pytest.mark.usefixtures("semantic_on")
def test_hybrid_page_size_is_capped() -> None:
    backend = FakeBackend(
        keyword=[_doc(f"urn:li:document:kw{i}") for i in range(60)],
        semantic=[_doc(f"urn:li:document:sem{i}") for i in range(60)],
    )

    result = _run(
        backend, query="/q deploy", semantic_query="deploying", num_results=500
    )

    assert result["count"] == 50
    assert len(result["searchResults"]) == 50


@pytest.mark.usefixtures("semantic_on")
def test_failing_semantic_leg_falls_back_to_keyword() -> None:
    backend = FakeBackend(
        keyword=[_doc(f"urn:li:document:d{i}") for i in range(20)],
        semantic_error=ToolError("Semantic search is disabled in this environment"),
    )

    result = _run(
        backend, query="/q deploy", semantic_query="how to deploy", num_results=5
    )

    assert {r["searchType"] for r in result["searchResults"]} == {"keyword"}
    # Like a keyword-only search, total is the keyword leg's match count.
    assert result["total"] == 20


@pytest.mark.usefixtures("semantic_on")
def test_natural_language_query_runs_the_semantic_leg_too() -> None:
    backend = FakeBackend()

    _run(backend, query="how do I deploy to production")
    _run(backend, query="/q deploy+production")

    assert [semantic for semantic, _ in backend.sent] == [False, True, False]
    assert backend.variables(semantic=True)["query"] == "how do I deploy to production"


@pytest.mark.usefixtures("semantic_on")
@pytest.mark.parametrize("semantic_query", ["*", " * ", "/q *"])
def test_a_match_all_semantic_query_is_rejected(semantic_query: str) -> None:
    backend = FakeBackend()

    with pytest.raises(ToolError, match="must describe the content"):
        _run(backend, query="/q deploy", semantic_query=semantic_query)

    assert backend.sent == []


@pytest.mark.parametrize("query", ["*", "", "  ", "/q *", "/q (*)", "/q +*"])
def test_match_all_queries(query: str) -> None:
    assert match_all(query)


@pytest.mark.parametrize("query", ["/q (*", "/q *x", "/q a*", "deploy", "/q -*"])
def test_other_queries_are_not_match_all(query: str) -> None:
    assert not match_all(query)


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("how do I deploy to production", True),
        ("revenue recognition", True),
        ("deployment", False),
        ("/q deploy OR release", False),
        ("urn:li:document:abc def", False),
        ("*", False),
    ],
)
def test_looks_like_natural_language(query: str, expected: bool) -> None:
    assert _looks_like_natural_language(query) is expected


def test_empty_semantic_results_keep_keyword_results() -> None:
    keyword: SearchResponse = {"searchResults": [_doc("urn:li:document:a")]}  # type: ignore[list-item]

    merged = _merge_search_results(keyword, {"searchResults": [], "total": 0})

    assert [r["searchType"] for r in merged["searchResults"]] == ["keyword"]


def test_results_are_trust_labeled_by_the_host_policy() -> None:
    class Decisions:
        def annotation(self, urn: str, *, explain: bool = False) -> dict:
            return {"grade": "authored"}

        def header(self, urns: Sequence[str]) -> dict:
            return {"count": len(urns)}

        def is_configuration(self, urn: str) -> bool:
            return False

    class Policy:
        def decide(self, urns: Sequence[str]) -> Decisions:
            return Decisions()

    backend = FakeBackend(
        keyword=[_doc("urn:li:document:a"), _doc(DEFAULT_POLICY_DOCUMENT_URN)]
    )

    result = _run(backend, ResultPolicyBinding(Policy()), query="/q a")

    assert [r["entity"]["urn"] for r in result["searchResults"]] == [
        "urn:li:document:a"
    ]
    assert result["searchResults"][0][ANNOTATION_KEY] == {"grade": "authored"}


def test_docs_explain_within() -> None:
    doc = search_documents.__doc__ or ""
    assert "parent_document WITHIN" in doc
    assert "$DOCUMENT_FILTER_DOCS" not in doc


@patch("datahub_core_mcp_tools.graphql_helpers.execute_graphql")
async def test_registered_tool_requires_a_query_and_reads_graphql(
    execute: MagicMock,
) -> None:
    execute.return_value = {
        "searchAcrossEntities": {
            "total": 1,
            "searchResults": [_doc("urn:li:document:a")],
        }
    }
    mcp = FastMCP("t")
    register_tools(mcp, is_oss=True)

    with with_datahub_client(MagicMock(), tool_context=ToolContext([NoView()])):
        async with Client(mcp) as client:
            tool = next(
                t for t in await client.list_tools() if t.name == "search_documents"
            )
            result = await client.call_tool(
                "search_documents", {"query": "/q runbook", "limit": 5}
            )

    assert tool.input_schema["required"] == ["query"]
    assert tool.annotations is not None and tool.annotations.read_only_hint is True
    assert execute.call_args.kwargs["operation_name"] == "documentSearch"
    assert execute.call_args.kwargs["variables"]["count"] == 5
    assert result.structured_content is not None
    (hit,) = result.structured_content["searchResults"]
    assert hit["entity"]["urn"] == "urn:li:document:a"


@pytest.mark.usefixtures("semantic_on")
def test_match_all_with_a_semantic_query_searches_by_meaning_only() -> None:
    backend = FakeBackend(semantic=[_doc(f"urn:li:document:s{i}") for i in range(10)])

    result = _run(
        backend, query="*", semantic_query="how to deploy", num_results=3, offset=3
    )

    assert [semantic for semantic, _ in backend.sent] == [True]
    variables = backend.variables(semantic=True)
    assert variables["query"] == "how to deploy"
    # Each page asks for its own offset; repeating the first would hide the rest.
    assert variables["start"] == 3
    assert [(r["entity"]["urn"], r["searchType"]) for r in result["searchResults"]] == [
        (f"urn:li:document:s{i}", "semantic") for i in (3, 4, 5)
    ]
    assert "keywordMatches" not in result
    assert "search_notes" not in result


@pytest.mark.usefixtures("semantic_on")
def test_a_failing_meaning_only_search_fails_the_call() -> None:
    backend = FakeBackend(semantic_error=ToolError("semantic search is disabled"))

    with pytest.raises(ToolError, match="disabled"):
        _run(backend, query="/q *", semantic_query="how to deploy")


@pytest.mark.usefixtures("semantic_on")
def test_meaning_only_facet_discovery_is_rejected() -> None:
    backend = FakeBackend()

    with pytest.raises(ToolError) as error:
        _run(backend, query="*", semantic_query="how to deploy", num_results=0)

    assert str(error.value) == MEANING_ONLY_FACETS_ERROR
    assert backend.sent == []


def test_without_semantic_search_the_sentence_is_ignored_and_noted() -> None:
    backend = FakeBackend(keyword=[_doc("urn:li:document:a")])

    result = _run(backend, query="/q *", semantic_query="how to deploy")

    assert [(s, v["query"]) for s, v in backend.sent] == [(False, "*")]
    assert result["search_notes"] == [
        SEMANTIC_OFF_NOTE + 'query="*" lists documents in catalog order.'
    ]
    assert "keywordMatches" not in result


def test_a_sentence_with_a_keyword_query_is_ignored_and_noted_when_semantic_is_off() -> (
    None
):
    backend = FakeBackend(keyword=[_doc("urn:li:document:a")])

    result = _run(backend, query="/q deploy", semantic_query="how to deploy")

    assert result["keywordMatches"] == 1
    assert result["search_notes"] == [
        SEMANTIC_OFF_NOTE + "results match the keyword query only."
    ]


def test_a_blank_semantic_query_counts_as_left_out() -> None:
    backend = FakeBackend(keyword=[_doc("urn:li:document:a")])

    result = _run(backend, query="/q deploy", semantic_query="  ")

    assert "search_notes" not in result


@pytest.mark.usefixtures("semantic_on")
def test_hybrid_reports_keyword_matches_and_semantic_only_results() -> None:
    backend = FakeBackend(
        keyword=[_doc("urn:li:document:kw")],
        semantic=[_doc("urn:li:document:sem1"), _doc("urn:li:document:sem2")],
    )

    result = _run(backend, query="/q deploy", semantic_query="how to deploy")

    assert result["keywordMatches"] == 1
    assert "_semanticFailed" not in result
    (note,) = result["search_notes"]
    assert "1 document matches the keyword query. 2 of the 3 results" in note
    assert "leave out semantic_query" in note


@pytest.mark.usefixtures("semantic_on")
def test_hybrid_says_when_nothing_matches_the_keywords() -> None:
    backend = FakeBackend(semantic=[_doc("urn:li:document:sem")])

    result = _run(backend, query="/q deploy", semantic_query="how to deploy")

    assert result["keywordMatches"] == 0
    assert result["search_notes"] == [
        "No document matches the keyword query, so every result here comes from "
        "semantic search and may not mention the keywords."
    ]


@pytest.mark.usefixtures("semantic_on")
def test_a_failed_semantic_leg_is_noted() -> None:
    backend = FakeBackend(
        keyword=[_doc("urn:li:document:a")], semantic_error=ToolError("unavailable")
    )

    result = _run(backend, query="/q deploy", semantic_query="how to deploy")

    assert result["search_notes"] == [SEMANTIC_FAILED_NOTE]
    assert "_semanticFailed" not in result


@pytest.mark.usefixtures("semantic_on")
def test_a_sentence_stops_at_the_keyword_pool_and_says_how_to_reach_the_rest() -> None:
    backend = FakeBackend(
        keyword=[_doc(f"urn:li:document:d{i}") for i in range(100)],
        semantic=[_doc("urn:li:document:d0")],
        keyword_total=250,
    )

    result = _run(backend, query="/q deploy", semantic_query="how to deploy")

    assert result["keywordMatches"] == 250
    assert (
        "Only the top 100 of the 250 keyword matches can appear with semantic_query; "
        "leave out semantic_query to page through all of them."
    ) in result["search_notes"]


def test_keyword_only_listing_pages_past_the_hybrid_pool() -> None:
    docs = [_doc(f"urn:li:document:d{i}") for i in range(250)]
    backend = FakeBackend(keyword=docs)

    result = _run(backend, query="/q deploy", num_results=50, offset=200)

    assert backend.variables()["start"] == 200
    assert result["searchResults"][0]["entity"]["urn"] == "urn:li:document:d200"
    assert result["keywordMatches"] == 250
    assert "search_notes" not in result


@pytest.mark.parametrize(
    ("query", "identifier"),
    [
        ("/q order_status", "order_status"),
        ("/q sync+us-east-1", "us-east-1"),
        ("/q order-sync-job", "order-sync-job"),
    ],
)
def test_an_unquoted_identifier_is_flagged_with_how_to_quote_it(
    query: str, identifier: str
) -> None:
    backend = FakeBackend(keyword=[_doc("urn:li:document:a")])

    result = _run(backend, query=query)

    (note,) = result["search_notes"]
    assert f"({identifier})" in note
    assert f'/q "{identifier}"' in note


@pytest.mark.parametrize(
    "query",
    [
        '/q "order_status"',
        "/q real-time",
        "/q order_status OR refunds",
        "order_status",
        "/q deploy",
    ],
)
def test_other_queries_get_no_identifier_note(query: str) -> None:
    backend = FakeBackend(keyword=[_doc("urn:li:document:a")])

    assert "search_notes" not in _run(backend, query=query)


def test_a_quoted_phrase_with_no_match_says_what_it_matches_unquoted() -> None:
    backend = FakeBackend(
        keyword_by_query={
            '/q "lead routing"': [],
            "/q lead+routing": [_doc("urn:li:document:a"), _doc("urn:li:document:b")],
        }
    )

    result = _run(backend, query='/q "lead routing"')

    assert result["keywordMatches"] == 0
    assert result["search_notes"] == [
        "Nothing matches the quoted phrase exactly; without the quotes, "
        "2 documents match: /q lead+routing"
    ]
    # The count asks for one hit: it needs the total, not the documents.
    assert backend.sent[1][1]["count"] == 1


def test_a_quoted_phrase_that_matches_gets_no_hint() -> None:
    backend = FakeBackend(
        keyword_by_query={'/q "lead routing"': [_doc("urn:li:document:a")]}
    )

    result = _run(backend, query='/q "lead routing"')

    assert "search_notes" not in result
    assert len(backend.sent) == 1

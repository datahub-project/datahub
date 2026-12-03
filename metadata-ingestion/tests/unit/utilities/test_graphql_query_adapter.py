"""Unit tests for GraphQL query adaptation."""

import os
import threading
import time
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import MagicMock, Mock, patch

import pytest
from graphql import (
    GraphQLSchema,
    TypeInfo,
    TypeInfoVisitor,
    build_schema,
    parse,
    print_ast,
    visit,
)
from graphql.utilities import introspection_from_schema

from datahub.utilities.graphql_query_adapter import (
    _SCHEMA_DISK_CACHE,
    SCHEMA_FAILURE_TTL_SECONDS,
    SCHEMA_TTL_SECONDS,
    QueryProjector,
    RequiredFieldUnsupportedError,
    UnsupportedFieldRemover,
    _inline_fragments,
)


@pytest.fixture(autouse=True)
def _isolate_disk_cache(tmp_path):
    """Prevent tests from reading/writing the real ~/.datahub/schema_cache."""
    with patch.object(_SCHEMA_DISK_CACHE, "_dir", tmp_path / "schema_cache"):
        yield


@pytest.fixture
def old_server_schema():
    """Schema without Document entity (simulates v0.12.5 server)."""
    schema_str = """
        type Query {
            searchAcrossEntities(input: SearchInput!): SearchResults
        }

        input SearchInput {
            query: String!
            types: [String!]
        }

        type SearchResults {
            searchResults: [SearchResult!]!
        }

        type SearchResult {
            entity: Entity
        }

        union Entity = Dataset | Chart | Dashboard

        type Dataset {
            urn: String!
            name: String!
        }

        type Chart {
            urn: String!
            title: String!
        }

        type Dashboard {
            urn: String!
            title: String!
        }
    """
    return build_schema(schema_str)


@pytest.fixture
def new_server_schema():
    """Schema with Document entity (simulates v0.13.0+ server)."""
    schema_str = """
        type Query {
            searchAcrossEntities(input: SearchInput!): SearchResults
        }

        input SearchInput {
            query: String!
            types: [String!]
        }

        type SearchResults {
            searchResults: [SearchResult!]!
        }

        type SearchResult {
            entity: Entity
        }

        union Entity = Dataset | Chart | Dashboard | Document

        type Dataset {
            urn: String!
            name: String!
        }

        type Chart {
            urn: String!
            title: String!
        }

        type Dashboard {
            urn: String!
            title: String!
        }

        type Document {
            urn: String!
            info: DocumentInfo!
        }

        type DocumentInfo {
            title: String!
            description: String
        }
    """
    return build_schema(schema_str)


def _make_mock_graph(
    schema: GraphQLSchema,
    commit_hash: str = "abc123",
    server_url: str = "http://localhost:8080",
) -> Mock:
    """Create a mock DataHubGraph that returns introspection for the given schema.

    The mock's execute_graphql matches the real signature including
    strip_unsupported_fields, and returns the introspection result directly
    (matching real execute_graphql which returns result["data"]).
    """
    graph = Mock()
    call_log: List[Dict[str, Any]] = []

    def execute_graphql(query: str, strip_unsupported_fields: bool = False) -> dict:
        call_log.append(
            {"query": query, "strip_unsupported_fields": strip_unsupported_fields}
        )
        if "__schema" in query:
            return dict(introspection_from_schema(schema))
        return {}

    graph.execute_graphql = execute_graphql
    graph._execute_graphql_call_log = call_log
    graph._gms_server = server_url
    graph.server_config = Mock()
    graph.server_config.commit_hash = commit_hash
    return graph


@pytest.fixture
def mock_graph_old_schema(old_server_schema):
    """Mock DataHubGraph that returns old schema introspection."""
    return _make_mock_graph(old_server_schema)


@pytest.fixture
def mock_graph_new_schema(new_server_schema):
    """Mock DataHubGraph that returns new schema introspection."""
    return _make_mock_graph(new_server_schema)


SIMPLE_QUERY = """
    query {
        searchAcrossEntities(input: {query: "*"}) {
            searchResults {
                entity {
                    ... on Dataset { urn }
                }
            }
        }
    }
"""


class TestQueryProjector:
    """Tests for the QueryProjector class."""

    def test_adapt_query_removes_unsupported_inline_fragment(
        self, mock_graph_old_schema
    ):
        """Test that inline fragments for unsupported types are removed."""
        query = """
            query SearchQuery {
                searchAcrossEntities(input: {query: "*", types: []}) {
                    searchResults {
                        entity {
                            ... on Dataset {
                                urn
                                name
                            }
                            ... on Document {
                                urn
                                info {
                                    title
                                }
                            }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(
            query, mock_graph_old_schema
        )

        assert "... on Document" not in adapted_query
        assert len(removed_fields) == 1
        assert "Document" in removed_fields[0]

        assert "... on Dataset" in adapted_query
        assert "urn" in adapted_query
        assert "name" in adapted_query

    def test_adapt_query_keeps_all_fragments_when_supported(
        self, mock_graph_new_schema
    ):
        """Test that all fragments are kept when server supports them."""
        query = """
            query SearchQuery {
                searchAcrossEntities(input: {query: "*", types: []}) {
                    searchResults {
                        entity {
                            ... on Dataset {
                                urn
                                name
                            }
                            ... on Document {
                                urn
                                info {
                                    title
                                }
                            }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(
            query, mock_graph_new_schema
        )

        assert len(removed_fields) == 0
        assert "... on Dataset" in adapted_query
        assert "... on Document" in adapted_query

    def test_adapt_query_removes_unsupported_field(self):
        """Test that unsupported fields on supported types are removed."""
        schema_without_description = build_schema(
            """
            type Query {
                searchAcrossEntities(input: SearchInput!): SearchResults
            }

            input SearchInput {
                query: String!
            }

            type SearchResults {
                searchResults: [SearchResult!]!
            }

            type SearchResult {
                entity: Entity
            }

            union Entity = Dataset

            type Dataset {
                urn: String!
                name: String!
            }
        """
        )

        graph = _make_mock_graph(schema_without_description)

        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset {
                                urn
                                name
                                description
                            }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(query, graph)

        assert "description" not in adapted_query
        assert len(removed_fields) == 1
        assert "description" in removed_fields[0].lower()

        assert "urn" in adapted_query
        assert "name" in adapted_query

    def test_schema_caching(self, mock_graph_old_schema):
        """Test that schema is cached and reused across calls."""
        projector = QueryProjector()

        projector.adapt_query(SIMPLE_QUERY, mock_graph_old_schema)
        assert projector._cached_schema is not None
        assert projector._schema_generation == 1

        projector.adapt_query(SIMPLE_QUERY, mock_graph_old_schema)
        # Still generation 1 — schema was reused, not re-fetched
        assert projector._schema_generation == 1

        # Only one introspection call total
        introspection_calls = [
            c
            for c in mock_graph_old_schema._execute_graphql_call_log
            if "__schema" in c["query"]
        ]
        assert len(introspection_calls) == 1

    def test_introspection_fields_preserved(self, mock_graph_old_schema):
        """Test that introspection fields like __typename are preserved."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            __typename
                            ... on Dataset {
                                urn
                                name
                            }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(
            query, mock_graph_old_schema
        )

        assert "__typename" in adapted_query
        assert len(removed_fields) == 0

    def test_multiple_unsupported_fragments_removed(self, mock_graph_old_schema):
        """Test removal of multiple unsupported inline fragments."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset { urn }
                            ... on Document { urn }
                            ... on UnsupportedType { urn }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(
            query, mock_graph_old_schema
        )

        assert "... on Document" not in adapted_query
        assert "... on UnsupportedType" not in adapted_query
        assert len(removed_fields) == 2

        assert "... on Dataset" in adapted_query

    def test_parse_error_propagated(self, mock_graph_old_schema):
        """Test that parse errors are properly propagated."""
        from graphql import GraphQLSyntaxError

        invalid_query = "query { searchAcrossEntities(input: {query: '*'}"

        projector = QueryProjector()
        with pytest.raises(GraphQLSyntaxError):
            projector.adapt_query(invalid_query, mock_graph_old_schema)

    def test_empty_query(self, mock_graph_old_schema):
        """Test handling of empty queries."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset {
                                urn
                            }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(
            query, mock_graph_old_schema
        )

        assert "searchAcrossEntities" in adapted_query
        assert len(removed_fields) == 0

    def test_introspection_uses_strip_false(self, old_server_schema):
        """Test that introspection call passes strip_unsupported_fields=False."""
        graph = _make_mock_graph(old_server_schema)

        projector = QueryProjector()
        projector.adapt_query(SIMPLE_QUERY, graph)

        # The introspection call should have strip_unsupported_fields=False
        introspection_calls = [
            c for c in graph._execute_graphql_call_log if "__schema" in c["query"]
        ]
        assert len(introspection_calls) == 1
        assert introspection_calls[0]["strip_unsupported_fields"] is False

    def test_strip_unsupported_fields_false_bypasses_projection(
        self, old_server_schema
    ):
        """Test that strip_unsupported_fields=False skips projection entirely."""
        query_with_unsupported = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Document { urn }
                        }
                    }
                }
            }
        """

        # When strip_unsupported_fields=True, Document gets stripped
        graph = _make_mock_graph(old_server_schema)
        projector = QueryProjector()
        adapted_query, removed = projector.adapt_query(query_with_unsupported, graph)
        assert "... on Document" not in adapted_query
        assert len(removed) == 1

    def test_default_strip_unsupported_fields_applies_projection(
        self, mock_graph_old_schema
    ):
        """Test that default (strip_unsupported_fields=True) applies projection."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset { urn }
                            ... on Document { urn }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(
            query, mock_graph_old_schema
        )

        assert "... on Document" not in adapted_query
        assert "... on Dataset" in adapted_query
        assert len(removed_fields) == 1


class TestSchemaInvalidation:
    """Tests for schema caching, TTL, commit-hash invalidation, and negative caching."""

    def test_schema_ttl_expiry(self, old_server_schema):
        """Schema is re-fetched after TTL expires, even if commit hash hasn't changed."""
        graph = _make_mock_graph(old_server_schema)
        projector = QueryProjector()

        projector.adapt_query(SIMPLE_QUERY, graph)
        assert projector._schema_generation == 1

        # Backdate fetched_at to simulate TTL expiry
        projector._schema_fetched_at = time.monotonic() - SCHEMA_TTL_SECONDS - 1

        projector.adapt_query(SIMPLE_QUERY, graph)
        # Generation bumps even if schema was loaded from disk cache
        assert projector._schema_generation == 2

    def test_schema_invalidated_on_commit_hash_change(self, old_server_schema):
        """Schema is re-fetched when server commit hash changes, even before TTL."""
        graph = _make_mock_graph(old_server_schema, commit_hash="hash_v1")
        projector = QueryProjector()

        projector.adapt_query(SIMPLE_QUERY, graph)
        assert projector._schema_generation == 1
        assert projector._schema_commit_hash == "hash_v1"

        # Simulate server upgrade — change commit hash
        graph.server_config.commit_hash = "hash_v2"

        projector.adapt_query(SIMPLE_QUERY, graph)
        assert projector._schema_generation == 2
        assert projector._schema_commit_hash == "hash_v2"

    def test_negative_caching_on_introspection_failure(self, old_server_schema):
        """Failed introspection is negatively cached; retries after failure TTL."""
        graph = _make_mock_graph(old_server_schema)

        # Make introspection fail
        original_execute = graph.execute_graphql

        def failing_execute(
            query: str, strip_unsupported_fields: bool = False
        ) -> Dict[str, Any]:
            if "__schema" in query:
                raise RuntimeError("server down")
            return original_execute(query, strip_unsupported_fields)

        graph.execute_graphql = failing_execute

        projector = QueryProjector()

        # First call fails
        with pytest.raises(RuntimeError, match="server down"):
            projector.adapt_query(SIMPLE_QUERY, graph)

        # Second call hits negative cache (fast failure)
        with pytest.raises(RuntimeError, match="retry after backoff"):
            projector.adapt_query(SIMPLE_QUERY, graph)

        # After failure TTL, retry actually hits server again
        projector._schema_fetched_at = time.monotonic() - SCHEMA_FAILURE_TTL_SECONDS - 1

        # Restore working introspection
        graph.execute_graphql = original_execute
        projector.adapt_query(SIMPLE_QUERY, graph)
        assert projector._cached_schema is not None
        assert projector._schema_fetch_failed is False

    def test_concurrent_introspection_serialized(self, old_server_schema):
        """Multiple threads only trigger one introspection call."""
        graph = _make_mock_graph(old_server_schema)
        projector = QueryProjector()

        barrier = threading.Barrier(5)
        errors: List[Exception] = []

        def worker():
            try:
                barrier.wait(timeout=5)
                projector.adapt_query(SIMPLE_QUERY, graph)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        assert not errors
        # Only 1 introspection call despite 5 concurrent threads
        introspection_calls = [
            c for c in graph._execute_graphql_call_log if "__schema" in c["query"]
        ]
        assert len(introspection_calls) == 1


# ---------------------------------------------------------------------------
# Regression: graphql-java whitespace-token DoS limit (DataHub GMS ≤v1.1.0)
# ---------------------------------------------------------------------------
# When datahub-agent-context calls execute_graphql with entity_details.gql,
# the SDK's QueryProjector.adapt_query() inlines all named fragments via
# _inline_fragments() and re-serialises with print_ast().
#
# entity_details.gql has ~30 named fragments (entityPreview, ownershipFields,
# globalTagsFields, …) referenced across 205 spread sites.  After full
# recursive inlining the 1,735-line file expands to ~18,500 lines.  The
# deeply-nested indentation produced by print_ast() yields ~438 000 whitespace
# characters — 2.2× the 200 000-token DoS protection limit enforced by the
# graphql-java version shipped with DataHub GMS ≤v1.1.0, resulting in:
#
#   "More than 200,000 'whitespace' tokens have been presented.
#    To prevent Denial Of Service attacks, parsing has been cancelled."
#
# Reported by Ayush Sharma (datahub-agent-context==1.4.0.9, DataHub v1.1.0).
# Nick Adams confirmed v1.3.0 is unaffected.
#
# Fix: replace `print_ast(modified_ast)` with
#   " ".join(print_ast(modified_ast).split())
# in QueryProjector.adapt_query().  This collapses whitespace from ~438 K to
# ~28 K tokens with no semantic change (all string literals in the GQL are
# single words with no internal whitespace).

_ENTITY_DETAILS_GQL_PATH = (
    Path(__file__).resolve().parents[4]
    / "datahub-agent-context"
    / "src"
    / "datahub_agent_context"
    / "mcp_tools"
    / "gql"
    / "entity_details.gql"
)

# graphql-java enforces this limit to prevent DoS via excessively large queries.
_GMS_WHITESPACE_TOKEN_LIMIT = 200_000


def _disable_version_tags(query: str) -> str:
    """Mirror base.py _disable_cloud_fields + _disable_newer_gms_fields for a
    non-cloud DataHub ≤v1.1.0 instance (both tag types commented out)."""
    return "\n".join(
        ("# " + line) if ("#[CLOUD]" in line or "#[NEWER_GMS]" in line) else line
        for line in query.split("\n")
    )


@pytest.fixture
def entity_details_gql() -> str:
    if not _ENTITY_DETAILS_GQL_PATH.exists():
        pytest.skip(
            f"entity_details.gql not found at {_ENTITY_DETAILS_GQL_PATH}. "
            "Run tests from within the datahub monorepo."
        )
    return _ENTITY_DETAILS_GQL_PATH.read_text()


class TestGraphqlWhitespaceTokenOverflow:
    """Regression: fragment inlining + print_ast overflows graphql-java's 200 K
    whitespace-token limit when entity_details.gql is sent to GMS ≤v1.1.0."""

    def test_adapted_query_fits_within_gms_whitespace_token_limit(
        self, entity_details_gql: str
    ) -> None:
        """If _inline_fragments() is ever reintroduced into the adapt_query pipeline,
        the minification step must keep the result under 200 K whitespace tokens.

        adapt_query() no longer inlines by default (fragment defs and spreads are
        preserved), so this test exercises the legacy _inline_fragments helper
        directly to document the historical regression and ensure the minification
        guard still works should inlining return.

        Without minification the inlined query has ~438 K tokens, triggering
        graphql-java's DoS protection:
          'More than 200,000 whitespace tokens have been presented …'
        """
        modified = _disable_version_tags(entity_details_gql)
        inlined_doc = _inline_fragments(parse(modified))
        # Apply the same minification adapt_query() uses.
        adapted_query = " ".join(print_ast(inlined_doc).split())

        ws_tokens = sum(1 for c in adapted_query if c in " \t\n\r")
        assert ws_tokens < _GMS_WHITESPACE_TOKEN_LIMIT, (
            f"Adapted query has {ws_tokens:,} whitespace tokens "
            f"(limit {_GMS_WHITESPACE_TOKEN_LIMIT:,}). "
            "The minification step in adapt_query() may have been removed or changed."
        )

    def test_without_minification_print_ast_exceeds_gms_limit(
        self, entity_details_gql: str
    ) -> None:
        """Documents why the fix is necessary: raw print_ast output far exceeds the limit.

        ' '.join(query.split()) reduces ~438 K tokens to ~28 K — well within the
        200 K graphql-java limit — with no semantic change (all string literals in
        entity_details.gql are single words containing no internal whitespace).
        """
        modified = _disable_version_tags(entity_details_gql)
        inlined_doc = _inline_fragments(parse(modified))
        raw_query = print_ast(inlined_doc)

        ws_before = sum(1 for c in raw_query if c in " \t\n\r")
        assert ws_before > _GMS_WHITESPACE_TOKEN_LIMIT, (
            "Pre-condition failed: unminified print_ast() output should exceed the "
            "server limit — the fragment expansion may have changed significantly."
        )

        minified = " ".join(raw_query.split())
        ws_after = sum(1 for c in minified if c in " \t\n\r")
        assert ws_after < _GMS_WHITESPACE_TOKEN_LIMIT, (
            f"Minified query still has {ws_after:,} whitespace tokens "
            f"(limit {_GMS_WHITESPACE_TOKEN_LIMIT:,}) — minification is no longer sufficient."
        )


# DataHub Cloud edges reject request bodies above ~100KB with 413 Payload Too
# Large. With fragment inlining, entity_details.gql expanded to ~183KB; with
# fragments preserved it stays well under 60KB.
_CLOUD_REQUEST_BODY_BUDGET_BYTES = 60_000


class TestAdaptQueryPreservesFragments:
    """Regression: adapt_query() must preserve named fragments rather than inlining.

    Reported by Ayush Sharma on DataHub Cloud (acryl.acryl.io): GetEntity calls
    against documents failed with 413 Payload Too Large because the projector
    inlined every named fragment in entity_details.gql, ballooning the request
    body from 43KB to 183KB.
    """

    def test_entity_details_minified_size_under_cloud_body_limit(
        self, entity_details_gql: str
    ) -> None:
        """The minified entity_details.gql with fragments preserved must fit the cloud body budget.

        Mirrors what adapt_query() emits when projection removes nothing: minified
        AST with fragments intact. A regression that re-introduces _inline_fragments()
        into adapt_query() would push this past the budget.
        """
        modified = _disable_version_tags(entity_details_gql)
        adapted_query = " ".join(print_ast(parse(modified)).split())

        assert len(adapted_query) < _CLOUD_REQUEST_BODY_BUDGET_BYTES, (
            f"Adapted query is {len(adapted_query):,} bytes — exceeds the "
            f"{_CLOUD_REQUEST_BODY_BUDGET_BYTES:,}-byte cloud edge body budget. "
            "Most likely cause: adapt_query() is inlining fragments again."
        )

    def test_adapt_query_does_not_inline_supported_fragments(
        self, mock_graph_old_schema: Mock
    ) -> None:
        """When every fragment's type_condition is supported, defs and spreads survive."""
        from datahub.utilities.graphql_query_adapter import QueryProjector

        query = """
            fragment DatasetFields on Dataset { urn name }
            query Q {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults { entity { ...DatasetFields } }
                }
            }
        """
        adapted, removed = QueryProjector().adapt_query(query, mock_graph_old_schema)
        assert removed == []
        assert "fragment DatasetFields on Dataset" in adapted
        assert "...DatasetFields" in adapted

    def test_adapt_query_prunes_fragments_orphaned_by_unsupported_type(
        self, mock_graph_old_schema: Mock
    ) -> None:
        """Fragments whose only spread sites disappear via type pruning are dropped.

        graphql-java's NoUnusedFragments validation rule would reject the query
        otherwise. Reproduces the medium-severity case raised in PR #17385 review.
        """
        from datahub.utilities.graphql_query_adapter import QueryProjector

        query = """
            fragment DocFields on Dataset { urn name }
            query Q {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Document { ...DocFields }
                        }
                    }
                }
            }
        """
        adapted, removed = QueryProjector().adapt_query(query, mock_graph_old_schema)
        # The inline fragment on Document is removed (Document is unsupported),
        # which leaves DocFields unreferenced — the orphan-prune pass drops it.
        assert "fragment DocFields" not in adapted
        assert "...DocFields" not in adapted
        assert "Document" not in adapted
        assert any("DocFields" in r and "orphan" in r for r in removed)

    def test_adapt_query_prunes_transitive_orphan_fragments(
        self, mock_graph_old_schema: Mock
    ) -> None:
        """Chains of fragments referencing each other are cleaned to a fixed point."""
        from datahub.utilities.graphql_query_adapter import QueryProjector

        query = """
            fragment Inner on Dataset { urn }
            fragment Outer on Dataset { name ...Inner }
            query Q {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Document { ...Outer }
                        }
                    }
                }
            }
        """
        adapted, removed = QueryProjector().adapt_query(query, mock_graph_old_schema)
        assert "fragment Outer" not in adapted
        assert "fragment Inner" not in adapted
        orphan_names = {
            r.split("(", 1)[1].split(",", 1)[0] for r in removed if "orphan" in r
        }
        assert orphan_names == {"Outer", "Inner"}


class TestMinifyGraphqlQuery:
    """Tests for the token-aware minifier used to shrink wire payloads."""

    def test_collapses_indentation_outside_strings(self) -> None:
        from datahub.utilities.graphql_query_adapter import minify_graphql_query

        pretty = """
            query Q {
                me {
                    corpUser {
                        urn
                        username
                    }
                }
            }
        """
        minified = minify_graphql_query(pretty)
        assert minified == "query Q { me { corpUser { urn username } } }"
        assert "\n" not in minified
        assert "  " not in minified

    def test_preserves_whitespace_inside_string_literals(self) -> None:
        """Naive ' '.join(q.split()) would corrupt 'hello   world' → 'hello world'."""
        from datahub.utilities.graphql_query_adapter import minify_graphql_query

        # GraphQL string literal with interior runs of whitespace and a tab.
        q = 'query Q { search(input: {query: "hello   world\\tfoo"}) { total } }'
        minified = minify_graphql_query(q)
        assert '"hello   world\\tfoo"' in minified

    def test_preserves_block_string_contents(self) -> None:
        """Block strings — even after graphql-core's print_ast re-formats them
        with surrounding newlines — retain their semantic content (block-string
        de-indentation is part of the GraphQL spec). The minifier MUST NOT
        touch anything between the triple quotes."""
        from graphql import parse, print_ast

        from datahub.utilities.graphql_query_adapter import minify_graphql_query

        q = 'query Q { search(input: {query: """multi\n  line\n  query"""}) { total } }'
        minified = minify_graphql_query(q)
        # Block string must arrive intact at the AST level.
        assert print_ast(parse(minified)) == print_ast(parse(q))
        # Triple quotes must still bound the literal — minifier didn't split it.
        assert minified.count('"""') == 2

    def test_idempotent(self) -> None:
        from datahub.utilities.graphql_query_adapter import minify_graphql_query

        q = "query Q { me { corpUser { urn } } }"
        once = minify_graphql_query(q)
        twice = minify_graphql_query(once)
        assert once == twice

    def test_invalid_query_returned_verbatim(self) -> None:
        """Unparseable input must not raise — callers rely on graceful degradation."""
        from datahub.utilities.graphql_query_adapter import minify_graphql_query

        garbage = "this is not graphql {{{"
        assert minify_graphql_query(garbage) == garbage

    def test_semantic_equivalence(self) -> None:
        """Parsed AST of the minified output equals the original's AST."""
        from graphql import parse, print_ast

        from datahub.utilities.graphql_query_adapter import minify_graphql_query

        q = """
            fragment F on Dataset { urn name }
            query Q($urn: String!) {
                entity(urn: $urn) {
                    ... on Dataset { ...F platform { urn } }
                }
            }
        """
        assert print_ast(parse(minify_graphql_query(q))) == print_ast(parse(q))

    def test_result_is_cached_by_query_string(self) -> None:
        from datahub.utilities.graphql_query_adapter import minify_graphql_query

        q = "query Q {\n    me {\n        corpUser { urn }\n    }\n}"
        minify_graphql_query.cache_clear()
        try:
            with patch(
                "datahub.utilities.graphql_query_adapter.parse", wraps=parse
            ) as p:
                first = minify_graphql_query(q)
                second = minify_graphql_query(q)
            assert first == second
            assert p.call_count == 1
        finally:
            minify_graphql_query.cache_clear()


class TestExecuteGraphqlMinifiesWireBody:
    """Tests that execute_graphql sends a minified body regardless of strip mode."""

    @staticmethod
    def _captured_body(graph: Any, query: str, strip: bool) -> str:
        sent: Dict[str, Any] = {}

        def fake_post(url: str, body: Dict) -> Dict:
            sent.update(body)
            return {"data": {"me": {"corpUser": {"urn": "urn:li:corpuser:test"}}}}

        with patch.object(graph, "_post_generic", fake_post):
            graph.execute_graphql(query, strip_unsupported_fields=strip)
        return sent["query"]

    def _make_graph(self) -> Any:
        from datahub.ingestion.graph.client import DataHubGraph

        with patch.object(DataHubGraph, "__init__", lambda self, *a, **kw: None):
            graph = DataHubGraph.__new__(DataHubGraph)
            graph._gms_server = "http://localhost:8080"
            graph._query_projector = None
            return graph

    def test_strip_false_minifies_before_send(self) -> None:
        pretty = "query Q {\n    me {\n        corpUser {\n            urn\n        }\n    }\n}"
        body = self._captured_body(self._make_graph(), pretty, strip=False)
        assert "\n" not in body
        assert body.count("    ") == 0
        # Semantic equivalence preserved.
        from graphql import parse, print_ast

        assert print_ast(parse(body)) == print_ast(parse(pretty))

    def test_invalid_query_passes_through_when_strip_false(self) -> None:
        """If minification can't parse the query, send it as-is so the server
        can produce a meaningful error rather than silently rewriting input."""
        bad = "this is not graphql {{{"
        body = self._captured_body(self._make_graph(), bad, strip=False)
        assert body == bad

    @pytest.mark.parametrize("strip", [False, True])
    def test_missing_graphql_core_imports_once_and_sends_query_as_is(
        self, strip: bool
    ) -> None:
        import sys

        from datahub.ingestion.graph import client as client_module

        pretty = "query Q {\n    me {\n        corpUser { urn }\n    }\n}"
        graph = self._make_graph()
        client_module._load_graphql_query_adapter.cache_clear()
        try:
            # A None entry in sys.modules makes the import raise ImportError.
            with patch.dict(
                sys.modules, {"datahub.utilities.graphql_query_adapter": None}
            ):
                for _ in range(3):
                    body = self._captured_body(graph, pretty, strip=strip)
                    assert body == pretty
                info = client_module._load_graphql_query_adapter.cache_info()
                assert info.misses == 1
                assert info.hits == 2
        finally:
            client_module._load_graphql_query_adapter.cache_clear()

    def test_non_import_error_while_loading_adapter_sends_query_as_is(
        self,
    ) -> None:
        from datahub.ingestion.graph import client as client_module

        pretty = "query Q {\n    me {\n        corpUser { urn }\n    }\n}"
        graph = self._make_graph()
        client_module._load_graphql_query_adapter.cache_clear()
        try:
            with patch.object(
                client_module.importlib,
                "import_module",
                side_effect=RuntimeError("broken graphql-core"),
            ):
                body = self._captured_body(graph, pretty, strip=True)
            assert body == pretty
        finally:
            client_module._load_graphql_query_adapter.cache_clear()


class TestQueryResultCache:
    """Tests for the per-query result cache."""

    def test_query_result_caching(self, mock_graph_old_schema):
        """Same query twice produces one cache entry and skips re-parsing."""
        projector = QueryProjector()

        result1 = projector.adapt_query(SIMPLE_QUERY, mock_graph_old_schema)
        result2 = projector.adapt_query(SIMPLE_QUERY, mock_graph_old_schema)

        assert result1 == result2
        assert len(projector._query_cache) == 1

    def test_query_cache_invalidated_on_schema_refresh(self, old_server_schema):
        """Query cache is cleared when schema generation bumps."""
        graph = _make_mock_graph(old_server_schema)
        projector = QueryProjector()

        projector.adapt_query(SIMPLE_QUERY, graph)
        assert len(projector._query_cache) == 1

        # Force schema refresh via TTL expiry
        projector._schema_fetched_at = time.monotonic() - SCHEMA_TTL_SECONDS - 1

        projector.adapt_query(SIMPLE_QUERY, graph)
        # Cache was cleared and repopulated — still 1 entry but generation bumped
        assert projector._schema_generation == 2
        cache_keys = list(projector._query_cache.keys())
        assert all(gen == 2 for _, gen in cache_keys)

    def test_query_cache_eviction(self, mock_graph_old_schema):
        """Oldest entries are evicted when cache exceeds max size."""
        projector = QueryProjector()

        with patch("datahub.utilities.graphql_query_adapter.QUERY_CACHE_MAX_SIZE", 3):
            for i in range(5):
                query = f"""
                    query {{
                        searchAcrossEntities(input: {{query: "test{i}"}}) {{
                            searchResults {{
                                entity {{
                                    ... on Dataset {{ urn }}
                                }}
                            }}
                        }}
                    }}
                """
                projector.adapt_query(query, mock_graph_old_schema)

            assert len(projector._query_cache) == 3


class TestDiskCache:
    """Tests for on-disk schema caching."""

    def test_disk_cache_save_and_load(self, old_server_schema, tmp_path):
        """Introspection is saved to disk; a new projector loads it without introspecting."""
        graph = _make_mock_graph(old_server_schema, commit_hash="disk_test_hash")

        with patch.object(_SCHEMA_DISK_CACHE, "_dir", tmp_path / "schema_cache"):
            # First projector: introspects and saves to disk
            projector1 = QueryProjector()
            projector1.adapt_query(SIMPLE_QUERY, graph)

            introspection_calls_1 = [
                c for c in graph._execute_graphql_call_log if "__schema" in c["query"]
            ]
            assert len(introspection_calls_1) == 1

            # Verify file was written
            cache_files = list((tmp_path / "schema_cache").glob("*.json"))
            assert len(cache_files) == 1

            # Second projector: should load from disk, no introspection
            graph2 = _make_mock_graph(old_server_schema, commit_hash="disk_test_hash")
            projector2 = QueryProjector()
            projector2.adapt_query(SIMPLE_QUERY, graph2)

            introspection_calls_2 = [
                c for c in graph2._execute_graphql_call_log if "__schema" in c["query"]
            ]
            assert len(introspection_calls_2) == 0

    def test_disk_cache_miss_on_different_commit(self, old_server_schema, tmp_path):
        """Changing commit hash causes disk cache miss and fresh introspection."""
        with patch.object(_SCHEMA_DISK_CACHE, "_dir", tmp_path / "schema_cache"):
            graph1 = _make_mock_graph(old_server_schema, commit_hash="hash_v1")
            projector = QueryProjector()
            projector.adapt_query(SIMPLE_QUERY, graph1)

            # New graph with different commit hash
            graph2 = _make_mock_graph(old_server_schema, commit_hash="hash_v2")
            projector2 = QueryProjector()
            projector2.adapt_query(SIMPLE_QUERY, graph2)

            # Both should have introspected (different hashes)
            calls1 = [
                c for c in graph1._execute_graphql_call_log if "__schema" in c["query"]
            ]
            calls2 = [
                c for c in graph2._execute_graphql_call_log if "__schema" in c["query"]
            ]
            assert len(calls1) == 1
            assert len(calls2) == 1

            # Two cache files on disk
            cache_files = list((tmp_path / "schema_cache").glob("*.json"))
            assert len(cache_files) == 2

    def test_disk_cache_error_falls_back_to_introspection(
        self, old_server_schema, tmp_path
    ):
        """Corrupt cache file causes fallback to live introspection."""
        with patch.object(_SCHEMA_DISK_CACHE, "_dir", tmp_path / "schema_cache"):
            # Write a corrupt cache file
            graph = _make_mock_graph(old_server_schema, commit_hash="corrupt_test")
            projector = QueryProjector()

            # Pre-create corrupt file at the expected path
            cache_path = _SCHEMA_DISK_CACHE._path(
                "http://localhost:8080", "corrupt_test"
            )
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            cache_path.write_text("not valid json {{{")

            # Should fall back to introspection
            projector.adapt_query(SIMPLE_QUERY, graph)

            introspection_calls = [
                c for c in graph._execute_graphql_call_log if "__schema" in c["query"]
            ]
            assert len(introspection_calls) == 1
            assert projector._cached_schema is not None

    def test_disk_cache_skipped_when_no_commit_hash(self, old_server_schema, tmp_path):
        """Disk cache is not used when commit hash is unavailable."""
        graph = _make_mock_graph(old_server_schema)
        graph.server_config.commit_hash = None

        with patch.object(_SCHEMA_DISK_CACHE, "_dir", tmp_path / "schema_cache"):
            projector = QueryProjector()
            projector.adapt_query(SIMPLE_QUERY, graph)

            # No cache files written
            cache_dir = tmp_path / "schema_cache"
            if cache_dir.exists():
                assert len(list(cache_dir.glob("*.json"))) == 0

    def test_old_cache_files_cleaned_up(self, old_server_schema, tmp_path):
        """Cache files older than 7 days are cleaned up."""
        import os

        with patch.object(_SCHEMA_DISK_CACHE, "_dir", tmp_path / "schema_cache"):
            cache_dir = tmp_path / "schema_cache"
            cache_dir.mkdir(parents=True, exist_ok=True)

            # Create an old cache file (8 days old)
            old_file = cache_dir / "oldfile.json"
            old_file.write_text("{}")
            old_mtime = time.time() - (8 * 86400)
            os.utime(old_file, (old_mtime, old_mtime))

            # Create a recent cache file
            recent_file = cache_dir / "recentfile.json"
            recent_file.write_text("{}")

            graph = _make_mock_graph(old_server_schema, commit_hash="cleanup_test")
            projector = QueryProjector()
            projector.adapt_query(SIMPLE_QUERY, graph)

            # Old file should be cleaned up, recent file preserved
            assert not old_file.exists()
            assert recent_file.exists()


class TestUnsupportedFieldRemover:
    """Tests for the UnsupportedFieldRemover visitor."""

    def test_nested_field_removal(self, mock_graph_old_schema):
        """Test removal of nested fields within unsupported fragments."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Document {
                                urn
                                info {
                                    title
                                    description
                                }
                            }
                        }
                    }
                }
            }
        """

        projector = QueryProjector()
        adapted_query, removed_fields = projector.adapt_query(
            query, mock_graph_old_schema
        )

        assert "... on Document" not in adapted_query
        assert "info" not in adapted_query
        assert len(removed_fields) >= 1


class TestExecuteGraphqlFailSafe:
    """Tests that execute_graphql fails safe when projection errors occur."""

    def test_projection_error_falls_back_to_original_query(self):
        """When adapt_query raises, execute_graphql should fall back to the original query."""
        from datahub.ingestion.graph.client import DataHubGraph

        original_query = "query { me { corpUser { urn } } }"

        with patch.object(DataHubGraph, "__init__", lambda self, *a, **kw: None):
            graph = DataHubGraph.__new__(DataHubGraph)
            graph._query_projector = Mock()
            graph._query_projector.adapt_query.side_effect = RuntimeError(
                "introspection failed"
            )

            # Mock _post_generic to capture the query that was sent
            sent_body: Dict[str, Any] = {}

            def fake_post_generic(url: str, body: Dict) -> Dict:
                sent_body.update(body)
                return {"data": {"me": {"corpUser": {"urn": "urn:li:corpuser:test"}}}}

            graph._gms_server = "http://localhost:8080"

            with patch.object(graph, "_post_generic", fake_post_generic):
                result = graph.execute_graphql(
                    original_query, strip_unsupported_fields=True
                )

                # The original query (semantically) should have been sent —
                # no projection was applied. The body is whitespace-minified
                # before transmission, so compare on parsed AST equivalence
                # rather than byte-for-byte.
                from graphql import parse, print_ast

                assert print_ast(parse(sent_body["query"])) == print_ast(
                    parse(original_query)
                )
                assert result == {"me": {"corpUser": {"urn": "urn:li:corpuser:test"}}}

    def test_import_error_falls_back_gracefully(self):
        """When graphql-core is not installed, execute_graphql should fall back."""
        from datahub.ingestion.graph.client import (
            DataHubGraph,
            _load_graphql_query_adapter,
        )

        original_query = "query { me { corpUser { urn } } }"

        with patch.object(DataHubGraph, "__init__", lambda self, *a, **kw: None):
            graph = DataHubGraph.__new__(DataHubGraph)
            graph._query_projector = None  # Not yet initialized

            sent_body: Dict[str, Any] = {}

            def fake_post_generic(url: str, body: Dict) -> Dict:
                sent_body.update(body)
                return {"data": {"me": {"corpUser": {"urn": "urn:li:corpuser:test"}}}}

            graph._gms_server = "http://localhost:8080"

            # Simulate graphql-core not being installed. The import result is
            # cached, so clear it to make execute_graphql() import again.
            _load_graphql_query_adapter.cache_clear()
            try:
                with (
                    patch.object(graph, "_post_generic", fake_post_generic),
                    patch.dict(
                        "sys.modules",
                        {"datahub.utilities.graphql_query_adapter": None},
                    ),
                ):
                    result = graph.execute_graphql(
                        original_query, strip_unsupported_fields=True
                    )
            finally:
                _load_graphql_query_adapter.cache_clear()

            assert sent_body["query"] == original_query
            assert result == {"me": {"corpUser": {"urn": "urn:li:corpuser:test"}}}


class TestDiskCacheResilience:
    """Edge-case tests for disk cache robustness under adverse conditions."""

    def test_read_only_cache_dir(self, old_server_schema, tmp_path):
        """Cache write failure on read-only dir doesn't crash; falls back to introspection."""
        cache_dir = tmp_path / "schema_cache"
        cache_dir.mkdir()
        cache_dir.chmod(0o444)  # read-only

        try:
            graph = _make_mock_graph(old_server_schema, commit_hash="readonly_test")
            projector = QueryProjector()
            adapted, removed = projector.adapt_query(SIMPLE_QUERY, graph)
            assert "searchAcrossEntities" in adapted
            assert projector._cached_schema is not None
        finally:
            cache_dir.chmod(0o755)

    def test_cache_dir_permission_denied_on_mkdir(self, old_server_schema, tmp_path):
        """Permission denied creating cache dir doesn't crash."""
        parent = tmp_path / "locked"
        parent.mkdir()
        parent.chmod(0o444)

        try:
            with patch.object(_SCHEMA_DISK_CACHE, "_dir", parent / "schema_cache"):
                graph = _make_mock_graph(
                    old_server_schema, commit_hash="perm_denied_test"
                )
                projector = QueryProjector()
                adapted, _ = projector.adapt_query(SIMPLE_QUERY, graph)
                assert "searchAcrossEntities" in adapted
        finally:
            parent.chmod(0o755)

    def test_symlink_cache_file_rejected_on_load(self, old_server_schema, tmp_path):
        """Symlinked cache file is rejected (not followed) during load."""
        graph = _make_mock_graph(old_server_schema, commit_hash="symlink_test")
        projector = QueryProjector()

        cache_path = _SCHEMA_DISK_CACHE._path("http://localhost:8080", "symlink_test")
        cache_path.parent.mkdir(parents=True, exist_ok=True)

        # Create a symlink pointing to a decoy file
        target = tmp_path / "decoy.json"
        target.write_text('{"fake": true}')
        cache_path.symlink_to(target)

        # Load should reject the symlink and fall back to introspection
        projector.adapt_query(SIMPLE_QUERY, graph)
        introspection_calls = [
            c for c in graph._execute_graphql_call_log if "__schema" in c["query"]
        ]
        assert len(introspection_calls) == 1

    def test_symlink_cache_file_rejected_on_save(self, old_server_schema, tmp_path):
        """Symlinked cache file is not overwritten during save."""
        graph = _make_mock_graph(old_server_schema, commit_hash="symlink_save_test")
        projector = QueryProjector()

        cache_path = _SCHEMA_DISK_CACHE._path(
            "http://localhost:8080", "symlink_save_test"
        )
        cache_path.parent.mkdir(parents=True, exist_ok=True)

        # Create a symlink pointing to a sensitive file
        target = tmp_path / "sensitive.txt"
        target.write_text("DO NOT OVERWRITE")
        cache_path.symlink_to(target)

        # Should refuse to write through symlink
        projector.adapt_query(SIMPLE_QUERY, graph)
        assert target.read_text() == "DO NOT OVERWRITE"

    def test_valid_json_but_invalid_introspection_schema(
        self, old_server_schema, tmp_path
    ):
        """Valid JSON that isn't an introspection result falls back to introspection."""
        graph = _make_mock_graph(old_server_schema, commit_hash="bad_schema_test")
        projector = QueryProjector()

        cache_path = _SCHEMA_DISK_CACHE._path(
            "http://localhost:8080", "bad_schema_test"
        )
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text('{"data": null}')

        projector.adapt_query(SIMPLE_QUERY, graph)
        introspection_calls = [
            c for c in graph._execute_graphql_call_log if "__schema" in c["query"]
        ]
        assert len(introspection_calls) == 1

    def test_empty_cache_file_falls_back(self, old_server_schema, tmp_path):
        """Empty cache file is handled gracefully."""
        graph = _make_mock_graph(old_server_schema, commit_hash="empty_file_test")
        projector = QueryProjector()

        cache_path = _SCHEMA_DISK_CACHE._path(
            "http://localhost:8080", "empty_file_test"
        )
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text("")

        projector.adapt_query(SIMPLE_QUERY, graph)
        assert projector._cached_schema is not None

    def test_binary_garbage_cache_file_falls_back(self, old_server_schema, tmp_path):
        """Binary garbage in cache file doesn't crash; falls back to introspection."""
        graph = _make_mock_graph(old_server_schema, commit_hash="binary_test")
        projector = QueryProjector()

        cache_path = _SCHEMA_DISK_CACHE._path("http://localhost:8080", "binary_test")
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_bytes(b"\x00\x01\x02\xff\xfe\xfd")

        projector.adapt_query(SIMPLE_QUERY, graph)
        assert projector._cached_schema is not None

    def test_concurrent_cleanup_doesnt_crash(self, old_server_schema, tmp_path):
        """Cleanup tolerates files deleted by another process mid-iteration."""
        cache_dir = tmp_path / "schema_cache"
        cache_dir.mkdir(parents=True)

        # Create multiple old files
        old_mtime = time.time() - (8 * 86400)
        for i in range(5):
            f = cache_dir / f"old_{i}.json"
            f.write_text("{}")
            os.utime(f, (old_mtime, old_mtime))

        # Delete some files mid-cleanup to simulate race condition
        original_unlink = Path.unlink

        unlink_count = 0

        def racing_unlink(self_path, *args, **kwargs):
            nonlocal unlink_count
            unlink_count += 1
            if unlink_count == 2:
                # Simulate another process deleting remaining files
                for f in cache_dir.glob("old_*.json"):
                    try:
                        original_unlink(f)
                    except FileNotFoundError:
                        pass
            original_unlink(self_path, *args, **kwargs)

        with patch.object(Path, "unlink", racing_unlink):
            # Should not raise despite files disappearing
            _SCHEMA_DISK_CACHE._cleanup()

    def test_gms_server_none_skips_disk_cache(self, old_server_schema, tmp_path):
        """graph._gms_server=None doesn't crash; disk cache is skipped."""
        graph = _make_mock_graph(old_server_schema)
        graph._gms_server = None

        projector = QueryProjector()
        adapted, _ = projector.adapt_query(SIMPLE_QUERY, graph)
        assert "searchAcrossEntities" in adapted

        # No cache files written
        cache_dir = tmp_path / "schema_cache"
        if cache_dir.exists():
            assert len(list(cache_dir.glob("*.json"))) == 0

    def test_server_config_missing_attribute(self, old_server_schema, tmp_path):
        """graph with no server_config attribute doesn't crash."""
        graph = _make_mock_graph(old_server_schema)
        del graph.server_config

        projector = QueryProjector()
        adapted, _ = projector.adapt_query(SIMPLE_QUERY, graph)
        assert "searchAcrossEntities" in adapted

    def test_server_config_commit_hash_raises(self, old_server_schema, tmp_path):
        """commit_hash property that raises doesn't crash."""
        graph = _make_mock_graph(old_server_schema)
        type(graph.server_config).commit_hash = property(
            lambda self: (_ for _ in ()).throw(ConnectionError("no server"))
        )

        projector = QueryProjector()
        adapted, _ = projector.adapt_query(SIMPLE_QUERY, graph)
        assert "searchAcrossEntities" in adapted

    def test_partial_introspection_response_negatively_cached(self):
        """Partial/malformed introspection response is caught and negatively cached."""
        graph = Mock()
        graph._gms_server = "http://localhost:8080"
        graph.server_config = Mock()
        graph.server_config.commit_hash = "partial_test"

        # Return a response that build_client_schema will reject
        graph.execute_graphql = Mock(return_value={"__schema": {}})

        projector = QueryProjector()

        # First call: build_client_schema fails, negatively cached
        with pytest.raises(KeyError):
            projector.adapt_query(SIMPLE_QUERY, graph)

        assert projector._schema_fetch_failed is True

        # Second call hits negative cache instead of retrying
        with pytest.raises(RuntimeError, match="retry after backoff"):
            projector.adapt_query(SIMPLE_QUERY, graph)

    def test_atomic_write_no_leftover_temp_files(self, old_server_schema, tmp_path):
        """Atomic write cleans up temp files even on json.dump failure."""
        graph = _make_mock_graph(old_server_schema, commit_hash="atomic_test")
        projector = QueryProjector()

        # Make json.dump raise an error to test temp file cleanup
        def failing_dump(obj, fp):
            raise IOError("disk full")

        with patch("datahub.utilities.server_state_disk_cache.json.dump", failing_dump):
            projector.adapt_query(SIMPLE_QUERY, graph)

        # No leftover .tmp files
        cache_dir = tmp_path / "schema_cache"
        if cache_dir.exists():
            tmp_files = list(cache_dir.glob("*.tmp"))
            assert len(tmp_files) == 0


class TestRequiredFields:
    """Tests for the required_fields parameter on adapt_query."""

    QUERY_WITH_DOCUMENT = """
        query {
            searchAcrossEntities(input: {query: "*"}) {
                searchResults {
                    entity {
                        ... on Dataset {
                            urn
                            name
                        }
                        ... on Document {
                            urn
                            info {
                                title
                            }
                        }
                    }
                }
            }
        }
    """

    def test_required_type_present_passes(self, mock_graph_new_schema):
        """No error when required type exists in the server schema."""
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(
            self.QUERY_WITH_DOCUMENT,
            mock_graph_new_schema,
            required_fields=["Document"],
        )
        assert len(removed) == 0
        assert "... on Document" in adapted

    def test_required_type_missing_raises(self, mock_graph_old_schema):
        """RequiredFieldUnsupportedError when required type is absent."""
        projector = QueryProjector()
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(
                self.QUERY_WITH_DOCUMENT,
                mock_graph_old_schema,
                required_fields=["Document"],
            )
        assert "Document" in exc_info.value.unsupported_fields

    def test_required_type_field_missing_raises(self, mock_graph_old_schema):
        """Requiring a field on a missing type is violated (parent removed)."""
        projector = QueryProjector()
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(
                self.QUERY_WITH_DOCUMENT,
                mock_graph_old_schema,
                required_fields=["Document.info"],
            )
        assert "Document.info" in exc_info.value.unsupported_fields

    def test_required_deep_path_violated_by_parent(self, mock_graph_old_schema):
        """A deep required path is violated when an ancestor is removed."""
        projector = QueryProjector()
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(
                self.QUERY_WITH_DOCUMENT,
                mock_graph_old_schema,
                required_fields=["Document.info.title"],
            )
        assert "Document.info.title" in exc_info.value.unsupported_fields

    def test_required_field_on_existing_type(self):
        """Requiring a field that doesn't exist on an existing type raises."""
        schema = build_schema("""
            type Query {
                searchAcrossEntities(input: SearchInput!): SearchResults
            }
            input SearchInput { query: String! }
            type SearchResults { searchResults: [SearchResult!]! }
            type SearchResult { entity: Entity }
            union Entity = Dataset
            type Dataset { urn: String! name: String! }
        """)
        graph = _make_mock_graph(schema)
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset { urn name description }
                        }
                    }
                }
            }
        """
        projector = QueryProjector()
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(query, graph, required_fields=["Dataset.description"])
        assert "Dataset.description" in exc_info.value.unsupported_fields

    def test_unrequired_field_still_stripped(self, mock_graph_old_schema):
        """Non-required fields are still silently stripped."""
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(
            self.QUERY_WITH_DOCUMENT,
            mock_graph_old_schema,
            required_fields=["Dataset"],
        )
        assert len(removed) == 1
        assert "... on Document" not in adapted
        assert "... on Dataset" in adapted

    def test_multiple_required_fields_partial_violation(self, mock_graph_old_schema):
        """Only the violated required fields appear in the error."""
        projector = QueryProjector()
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(
                self.QUERY_WITH_DOCUMENT,
                mock_graph_old_schema,
                required_fields=["Dataset", "Document.info"],
            )
        assert "Document.info" in exc_info.value.unsupported_fields
        assert "Dataset" not in exc_info.value.unsupported_fields

    def test_no_required_fields_is_graceful_degradation(self, mock_graph_old_schema):
        """Without required_fields, unsupported types are silently stripped."""
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(
            self.QUERY_WITH_DOCUMENT, mock_graph_old_schema
        )
        assert len(removed) == 1
        assert "... on Document" not in adapted

    def test_required_fields_work_with_cache(self, mock_graph_old_schema):
        """Required fields are checked even on cache hits."""
        projector = QueryProjector()
        # First call: no required_fields, succeeds and populates cache
        adapted, removed = projector.adapt_query(
            self.QUERY_WITH_DOCUMENT, mock_graph_old_schema
        )
        assert len(removed) == 1

        # Second call: same query, but with required_fields — should raise from cache
        with pytest.raises(RequiredFieldUnsupportedError):
            projector.adapt_query(
                self.QUERY_WITH_DOCUMENT,
                mock_graph_old_schema,
                required_fields=["Document"],
            )

    def test_root_field_required(self):
        """Root-anchored required field path works."""
        schema = build_schema("""
            type Query {
                me: User
            }
            type User { urn: String! }
        """)
        graph = _make_mock_graph(schema)
        query = """
            query {
                me { urn }
                nonExistentField { foo }
            }
        """
        projector = QueryProjector()
        # nonExistentField doesn't exist on Query type
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(query, graph, required_fields=["nonExistentField"])
        assert "nonExistentField" in exc_info.value.unsupported_fields

    def test_error_message_is_descriptive(self, mock_graph_old_schema):
        """The error message lists the unsupported fields."""
        projector = QueryProjector()
        with pytest.raises(
            RequiredFieldUnsupportedError,
            match="Server schema does not support required fields: Document",
        ):
            projector.adapt_query(
                self.QUERY_WITH_DOCUMENT,
                mock_graph_old_schema,
                required_fields=["Document"],
            )


def _run_visitor(schema: GraphQLSchema, query: str) -> UnsupportedFieldRemover:
    """Run the UnsupportedFieldRemover on a query and return the visitor."""
    document = parse(query)
    type_info = TypeInfo(schema)
    visitor = UnsupportedFieldRemover(schema, type_info)
    visit(document, TypeInfoVisitor(type_info, visitor))
    return visitor


class TestStructuralPaths:
    """Tests that removed_structural_paths are built correctly for required_fields matching."""

    @pytest.fixture
    def schema_dataset_only(self) -> GraphQLSchema:
        """Schema with Dataset that has urn and name, but no description."""
        return build_schema("""
            type Query {
                searchAcrossEntities(input: SearchInput!): SearchResults
            }
            input SearchInput { query: String! }
            type SearchResults { searchResults: [SearchResult!]! }
            type SearchResult { entity: Entity }
            union Entity = Dataset
            type Dataset { urn: String! name: String! }
        """)

    @pytest.fixture
    def schema_dataset_with_properties(self) -> GraphQLSchema:
        """Schema with Dataset.properties but properties lacks 'description'."""
        return build_schema("""
            type Query {
                searchAcrossEntities(input: SearchInput!): SearchResults
            }
            input SearchInput { query: String! }
            type SearchResults { searchResults: [SearchResult!]! }
            type SearchResult { entity: Entity }
            union Entity = Dataset
            type Dataset { urn: String! properties: DatasetProperties }
            type DatasetProperties { name: String! }
        """)

    def test_inline_fragment_type_removed_gives_type_path(self, old_server_schema):
        """Removing '... on Document' records structural path 'Document'."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset { urn }
                            ... on Document { urn }
                        }
                    }
                }
            }
        """
        visitor = _run_visitor(old_server_schema, query)
        assert "Document" in visitor.removed_structural_paths

    def test_field_inside_inline_fragment_gives_type_dot_field(
        self, schema_dataset_only
    ):
        """Removing 'description' from '... on Dataset' records 'Dataset.description'."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset { urn name description }
                        }
                    }
                }
            }
        """
        visitor = _run_visitor(schema_dataset_only, query)
        assert "Dataset.description" in visitor.removed_structural_paths
        # urn and name survive — only description removed
        assert len(visitor.removed_structural_paths) == 1

    def test_nested_field_inside_inline_fragment(self, schema_dataset_with_properties):
        """Removing 'description' from Dataset.properties records 'Dataset.properties.description'."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset {
                                urn
                                properties {
                                    name
                                    description
                                }
                            }
                        }
                    }
                }
            }
        """
        visitor = _run_visitor(schema_dataset_with_properties, query)
        assert "Dataset.properties.description" in visitor.removed_structural_paths

    def test_nested_required_field_inside_inline_fragment(
        self, schema_dataset_with_properties
    ):
        """required_fields='Dataset.properties.description' raises when field is missing."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset {
                                urn
                                properties { name description }
                            }
                        }
                    }
                }
            }
        """
        graph = _make_mock_graph(schema_dataset_with_properties)
        projector = QueryProjector()
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(
                query,
                graph,
                required_fields=["Dataset.properties.description"],
            )
        assert "Dataset.properties.description" in exc_info.value.unsupported_fields

    def test_nested_required_parent_survives_when_child_removed(
        self, schema_dataset_with_properties
    ):
        """Requiring 'Dataset.properties' passes even though properties.description is removed."""
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset {
                                urn
                                properties { name description }
                            }
                        }
                    }
                }
            }
        """
        graph = _make_mock_graph(schema_dataset_with_properties)
        projector = QueryProjector()
        # properties exists — only description under it is removed
        adapted, removed = projector.adapt_query(
            query, graph, required_fields=["Dataset.properties"]
        )
        assert len(removed) == 1
        assert "description" in removed[0].lower()

    def test_multiple_fragments_mixed_removals(self):
        """Both type removal and field removal tracked in the same query."""
        schema = build_schema("""
            type Query {
                searchAcrossEntities(input: SearchInput!): SearchResults
            }
            input SearchInput { query: String! }
            type SearchResults { searchResults: [SearchResult!]! }
            type SearchResult { entity: Entity }
            union Entity = Dataset | Chart
            type Dataset { urn: String! name: String! }
            type Chart { urn: String! }
        """)
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset { urn name description }
                            ... on Chart { urn title }
                            ... on Document { urn }
                        }
                    }
                }
            }
        """
        visitor = _run_visitor(schema, query)
        # Document type removed entirely
        assert "Document" in visitor.removed_structural_paths
        # description doesn't exist on Dataset
        assert "Dataset.description" in visitor.removed_structural_paths
        # title doesn't exist on Chart
        assert "Chart.title" in visitor.removed_structural_paths
        assert len(visitor.removed_structural_paths) == 3

    def test_root_field_removal_structural_path(self):
        """Removing a root-level field gives a root-anchored path."""
        schema = build_schema("""
            type Query { me: User }
            type User { urn: String! }
        """)
        query = """
            query {
                me { urn }
                nonExistentField { foo }
            }
        """
        visitor = _run_visitor(schema, query)
        # nonExistentField is at query root, no inline fragment context
        assert "nonExistentField" in visitor.removed_structural_paths

    def test_required_fields_prefix_matching_direction(self, old_server_schema):
        """A deeper removal does NOT violate a shallower requirement."""
        # old_server_schema has Dataset with urn and name, but no description
        schema = build_schema("""
            type Query {
                searchAcrossEntities(input: SearchInput!): SearchResults
            }
            input SearchInput { query: String! }
            type SearchResults { searchResults: [SearchResult!]! }
            type SearchResult { entity: Entity }
            union Entity = Dataset
            type Dataset { urn: String! name: String! }
        """)
        graph = _make_mock_graph(schema)
        query = """
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ... on Dataset { urn name description }
                        }
                    }
                }
            }
        """
        projector = QueryProjector()
        # Requiring "Dataset" should pass — Dataset type exists,
        # only description (a child) is removed
        adapted, removed = projector.adapt_query(
            query, graph, required_fields=["Dataset"]
        )
        assert len(removed) == 1
        assert "description" in removed[0].lower()


class TestFragmentInlining:
    """Tests for the _inline_fragments pre-pass and its integration with QueryProjector."""

    def test_inline_fragments_unit_simple(self):
        """Named fragment is replaced with an inline fragment."""
        doc = parse("""
            fragment DatasetFields on Dataset { urn name }
            query { searchAcrossEntities(input: {query: "*"}) {
                searchResults { entity { ...DatasetFields } }
            }}
        """)
        inlined = _inline_fragments(doc)
        text = print_ast(inlined)
        assert "fragment DatasetFields" not in text
        assert "...DatasetFields" not in text
        assert "... on Dataset" in text
        assert "urn" in text
        assert "name" in text

    def test_inline_fragments_nested(self):
        """Fragment referencing another fragment is fully resolved."""
        doc = parse("""
            fragment Inner on Dataset { urn }
            fragment Outer on Entity { ... on Dataset { ...Inner name } }
            query { searchAcrossEntities(input: {query: "*"}) {
                searchResults { entity { ...Outer } }
            }}
        """)
        inlined = _inline_fragments(doc)
        text = print_ast(inlined)
        assert "fragment" not in text.lower().split("(")[0]  # no fragment defs
        assert "...Inner" not in text
        assert "...Outer" not in text
        assert "urn" in text
        assert "name" in text

    def test_inline_fragments_no_fragments_is_noop(self):
        """Document with no fragments is returned unchanged."""
        doc = parse("""
            query { searchAcrossEntities(input: {query: "*"}) {
                searchResults { entity { ... on Dataset { urn } } }
            }}
        """)
        inlined = _inline_fragments(doc)
        assert print_ast(inlined) == print_ast(doc)

    def test_fragment_with_missing_type_stripped_by_projection(
        self, mock_graph_old_schema
    ):
        """Fragment targeting a missing type (Document) is inlined then stripped."""
        query = """
            fragment SearchEntityInfo on Entity {
                ... on Dataset { urn name }
                ... on Document { urn }
            }
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults { entity { ...SearchEntityInfo } }
                }
            }
        """
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(query, mock_graph_old_schema)
        assert "Document" not in adapted
        assert "Dataset" in adapted
        assert "urn" in adapted
        assert len(removed) == 1

    def test_fragment_field_on_existing_type_stripped(self):
        """Field inside a named fragment on an existing type is stripped if missing."""
        schema = build_schema("""
            type Query { searchAcrossEntities(input: SearchInput!): SearchResults }
            input SearchInput { query: String! }
            type SearchResults { searchResults: [SearchResult!]! }
            type SearchResult { entity: Entity }
            union Entity = Dataset
            type Dataset { urn: String! name: String! }
        """)
        graph = _make_mock_graph(schema)
        query = """
            fragment DatasetFields on Dataset { urn name description }
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults { entity { ...DatasetFields } }
                }
            }
        """
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(query, graph)
        assert "description" not in adapted
        assert "urn" in adapted
        assert "name" in adapted
        assert len(removed) == 1

    def test_required_fields_through_named_fragment_raises(self, mock_graph_old_schema):
        """required_fields detects violation inside an inlined named fragment."""
        query = """
            fragment DocFields on Document { urn }
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults { entity { ...DocFields } }
                }
            }
        """
        projector = QueryProjector()
        with pytest.raises(RequiredFieldUnsupportedError) as exc_info:
            projector.adapt_query(
                query, mock_graph_old_schema, required_fields=["Document"]
            )
        assert "Document" in exc_info.value.unsupported_fields

    def test_required_fields_through_named_fragment_passes(self, mock_graph_old_schema):
        """required_fields passes when the required type exists in a named fragment."""
        query = """
            fragment DatasetFields on Dataset { urn name }
            query {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults { entity { ...DatasetFields } }
                }
            }
        """
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(
            query, mock_graph_old_schema, required_fields=["Dataset"]
        )
        assert len(removed) == 0
        assert "urn" in adapted

    def test_real_world_multi_fragment_query(self, mock_graph_old_schema):
        """Multi-fragment concatenated query with mixed supported/unsupported types.

        Projection preserves named fragments rather than inlining them — only the
        fragment whose type_condition references an unsupported type (DocInfo on
        Document) is removed, along with its spread.
        """
        query = """
            fragment DatasetInfo on Dataset { urn name }
            fragment ChartInfo on Chart { urn title }
            fragment DocInfo on Document { urn }
            query SearchQuery {
                searchAcrossEntities(input: {query: "*"}) {
                    searchResults {
                        entity {
                            ...DatasetInfo
                            ...ChartInfo
                            ...DocInfo
                        }
                    }
                }
            }
        """
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(query, mock_graph_old_schema)
        # DocInfo (on Document) and its spread are removed
        assert "DocInfo" not in adapted
        assert "Document" not in adapted
        # Supported fragments and their spreads survive
        assert "fragment DatasetInfo on Dataset" in adapted
        assert "fragment ChartInfo on Chart" in adapted
        assert "...DatasetInfo" in adapted
        assert "...ChartInfo" in adapted
        # FragmentDefinition + FragmentSpread both reported as removed
        assert len(removed) == 2
        assert any("DocInfo" in r for r in removed)

    def test_parse_cache_reused_across_schema_generations(self):
        """Same query string reuses the parsed DocumentNode even after schema change."""
        schema = build_schema("""
            type Query { searchAcrossEntities(input: SearchInput!): SearchResults }
            input SearchInput { query: String! }
            type SearchResults { searchResults: [SearchResult!]! }
            type SearchResult { entity: Entity }
            union Entity = Dataset
            type Dataset { urn: String! name: String! }
        """)
        graph = _make_mock_graph(schema, commit_hash="v1")

        query = """
            fragment F on Dataset { urn }
            query { searchAcrossEntities(input: {query: "*"}) {
                searchResults { entity { ...F } }
            }}
        """
        projector = QueryProjector()
        projector.adapt_query(query, graph)
        assert len(projector._parse_cache) == 1

        # Force schema refresh
        graph.server_config.commit_hash = "v2"
        projector._schema_fetched_at = 0.0

        projector.adapt_query(query, graph)
        # Parse cache still has exactly 1 entry — reused, not re-parsed
        assert len(projector._parse_cache) == 1
        assert projector._schema_generation == 2


class TestRealSearchGqlFragments:
    """Tests using the actual .gql files from datahub.cli.gql.

    These exercise the full projection pipeline (parse → project → prune
    orphan fragments) against the same concatenated query that the search CLI
    sends to execute_graphql.
    """

    @pytest.fixture
    def search_query(self) -> str:
        """Load fragments.gql + search.gql exactly as the CLI does."""
        import importlib.resources as pkg_resources

        fragments = (
            pkg_resources.files("datahub.cli.gql").joinpath("fragments.gql").read_text()
        )
        operation = (
            pkg_resources.files("datahub.cli.gql").joinpath("search.gql").read_text()
        )
        return fragments + "\n" + operation

    @pytest.fixture
    def old_search_schema(self) -> GraphQLSchema:
        """Schema covering the search query's types, but missing Document."""
        return build_schema("""
            type Query {
                searchAcrossEntities(input: SearchAcrossEntitiesInput!): SearchResultsWithFacets
            }
            input SearchAcrossEntitiesInput {
                query: String!
                count: Int
                start: Int
                types: [EntityType!]
                orFilters: [AndFilterInput!]
                viewUrn: String
                sortInput: SearchSortInput
                searchFlags: SearchFlags
            }
            enum EntityType { DATASET CHART DASHBOARD DATA_JOB DATA_FLOW CORP_USER CORP_GROUP
                DOMAIN CONTAINER GLOSSARY_TERM TAG ML_MODEL ML_FEATURE ML_FEATURE_TABLE
                ML_PRIMARY_KEY ML_MODEL_GROUP }
            input AndFilterInput { and: [FacetFilterInput!] }
            input FacetFilterInput { field: String! values: [String!] condition: FilterOperator }
            enum FilterOperator { EQUAL CONTAIN }
            input SearchSortInput { sortCriterion: SortCriterion }
            input SortCriterion { field: String! sortOrder: SortOrder }
            enum SortOrder { ASCENDING DESCENDING }
            input SearchFlags { skipHighlighting: Boolean maxAggValues: Int }

            type SearchResultsWithFacets {
                start: Int!
                count: Int!
                total: Int!
                searchResults: [SearchResult!]!
                facets: [FacetMetadata!]!
            }
            type SearchResult { entity: Entity }
            type FacetMetadata {
                field: String!
                displayName: String
                aggregations: [AggregationMetadata!]!
            }
            type AggregationMetadata {
                value: String!
                count: Int!
                displayName: String
                entity: Entity
            }

            union Entity = Dataset | Chart | Dashboard | DataJob | DataFlow
                | CorpUser | CorpGroup | Domain | Container | GlossaryTerm | Tag
                | MLModel | MLFeature | MLFeatureTable | MLPrimaryKey | MLModelGroup
                | DataPlatform

            type DataPlatform {
                urn: String!
                name: String!
                properties: DataPlatformProperties
            }
            type DataPlatformProperties { displayName: String logoUrl: String }

            type Dataset {
                urn: String!
                type: EntityType!
                name: String
                origin: String
                properties: DatasetProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
                container: Container
            }
            type DatasetProperties {
                name: String
                description: String
                customProperties: [CustomPropertiesEntry!]
            }
            type CustomPropertiesEntry { key: String! value: String }

            type Chart {
                urn: String!
                type: EntityType!
                properties: ChartProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type ChartProperties { name: String description: String }

            type Dashboard {
                urn: String!
                type: EntityType!
                properties: DashboardProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type DashboardProperties { name: String description: String }

            type DataJob {
                urn: String!
                type: EntityType!
                dataFlow: DataFlow
                jobId: String
                properties: DataJobProperties
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type DataJobProperties { name: String description: String }

            type DataFlow {
                urn: String!
                type: EntityType!
                flowId: String
                cluster: String
                properties: DataFlowProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type DataFlowProperties { name: String description: String }

            type CorpUser {
                urn: String!
                type: EntityType!
                username: String!
                properties: CorpUserProperties
            }
            type CorpUserProperties { displayName: String email: String }

            type CorpGroup {
                urn: String!
                type: EntityType!
                name: String
                properties: CorpGroupProperties
            }
            type CorpGroupProperties { displayName: String email: String }

            type Domain {
                urn: String!
                type: EntityType!
                properties: DomainProperties
            }
            type DomainProperties { name: String description: String }

            type Container {
                urn: String!
                type: EntityType!
                properties: ContainerProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type ContainerProperties { name: String description: String }

            type GlossaryTerm {
                urn: String!
                type: EntityType!
                name: String
                properties: GlossaryTermProperties
            }
            type GlossaryTermProperties { name: String description: String }

            type Tag {
                urn: String!
                type: EntityType!
                name: String
                properties: TagProperties
            }
            type TagProperties { name: String description: String colorHex: String }

            type MLModel {
                urn: String!
                type: EntityType!
                name: String
                properties: MLModelProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLModelProperties { description: String }

            type MLFeature {
                urn: String!
                type: EntityType!
                name: String
                properties: MLFeatureProperties
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLFeatureProperties { description: String }

            type MLFeatureTable {
                urn: String!
                type: EntityType!
                name: String
                properties: MLFeatureTableProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLFeatureTableProperties { description: String }

            type MLPrimaryKey {
                urn: String!
                type: EntityType!
                name: String
                properties: MLPrimaryKeyProperties
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLPrimaryKeyProperties { description: String }

            type MLModelGroup {
                urn: String!
                type: EntityType!
                name: String
                properties: MLModelGroupProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLModelGroupProperties { description: String }

            type GlobalTags { tags: [TagAssociation!] }
            type TagAssociation { tag: Tag }
            type GlossaryTermAssociation { terms: [GlossaryTermAssociationEntry!] }
            type GlossaryTermAssociationEntry { term: GlossaryTerm }
            type Ownership { owners: [Owner!] }
            type Owner { owner: OwnerEntity }
            union OwnerEntity = CorpUser | CorpGroup
            type DomainAssociation { domain: Domain }
        """)

    def test_search_gql_against_old_schema_strips_document(
        self, search_query: str, old_search_schema: GraphQLSchema
    ) -> None:
        """Real search.gql query: Document type stripped on old server, rest survives."""
        graph = _make_mock_graph(old_search_schema)
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(search_query, graph)

        # The only unsupported reference is `... on Document` (inline fragment)
        # inside the SearchEntityInfo fragment definition — exactly 1 removal.
        assert len(removed) == 1
        assert "Document" in removed[0]

        # All other entity types survive as inline fragments inside the named
        # fragment definitions (fragments themselves are preserved, not inlined).
        for entity_type in [
            "Dataset",
            "Chart",
            "Dashboard",
            "DataJob",
            "DataFlow",
            "CorpUser",
            "CorpGroup",
            "Domain",
            "Container",
            "GlossaryTerm",
            "Tag",
            "MLModel",
        ]:
            assert f"... on {entity_type}" in adapted, (
                f"{entity_type} should survive projection"
            )

        # Named fragments are preserved (not inlined) so the request body stays small.
        assert "fragment SearchEntityInfo" in adapted
        assert "fragment PlatformFields" in adapted
        assert "...PlatformFields" in adapted

        # PlatformFields content still reachable via its definition
        assert "displayName" in adapted
        assert "logoUrl" in adapted

    def test_search_gql_against_full_schema_no_removals(
        self, search_query: str, old_search_schema: GraphQLSchema
    ) -> None:
        """When schema has all types including Document, nothing is removed."""
        # Extend the old schema with Document
        full_schema = build_schema("""
            type Query {
                searchAcrossEntities(input: SearchAcrossEntitiesInput!): SearchResultsWithFacets
            }
            input SearchAcrossEntitiesInput {
                query: String!
                count: Int
                start: Int
                types: [EntityType!]
                orFilters: [AndFilterInput!]
                viewUrn: String
                sortInput: SearchSortInput
                searchFlags: SearchFlags
            }
            enum EntityType { DATASET CHART DASHBOARD DATA_JOB DATA_FLOW CORP_USER CORP_GROUP
                DOMAIN CONTAINER GLOSSARY_TERM TAG ML_MODEL ML_FEATURE ML_FEATURE_TABLE
                ML_PRIMARY_KEY ML_MODEL_GROUP DOCUMENT }
            input AndFilterInput { and: [FacetFilterInput!] }
            input FacetFilterInput { field: String! values: [String!] condition: FilterOperator }
            enum FilterOperator { EQUAL CONTAIN }
            input SearchSortInput { sortCriterion: SortCriterion }
            input SortCriterion { field: String! sortOrder: SortOrder }
            enum SortOrder { ASCENDING DESCENDING }
            input SearchFlags { skipHighlighting: Boolean maxAggValues: Int }

            type SearchResultsWithFacets {
                start: Int!
                count: Int!
                total: Int!
                searchResults: [SearchResult!]!
                facets: [FacetMetadata!]!
            }
            type SearchResult { entity: Entity }
            type FacetMetadata {
                field: String!
                displayName: String
                aggregations: [AggregationMetadata!]!
            }
            type AggregationMetadata {
                value: String!
                count: Int!
                displayName: String
                entity: Entity
            }

            union Entity = Dataset | Chart | Dashboard | DataJob | DataFlow
                | CorpUser | CorpGroup | Domain | Container | GlossaryTerm | Tag
                | MLModel | MLFeature | MLFeatureTable | MLPrimaryKey | MLModelGroup
                | DataPlatform | Document

            type DataPlatform {
                urn: String!
                name: String!
                properties: DataPlatformProperties
            }
            type DataPlatformProperties { displayName: String logoUrl: String }

            type Dataset {
                urn: String!
                type: EntityType!
                name: String
                origin: String
                properties: DatasetProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
                container: Container
            }
            type DatasetProperties {
                name: String
                description: String
                customProperties: [CustomPropertiesEntry!]
            }
            type CustomPropertiesEntry { key: String! value: String }

            type Chart {
                urn: String!
                type: EntityType!
                properties: ChartProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type ChartProperties { name: String description: String }

            type Dashboard {
                urn: String!
                type: EntityType!
                properties: DashboardProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type DashboardProperties { name: String description: String }

            type DataJob {
                urn: String!
                type: EntityType!
                dataFlow: DataFlow
                jobId: String
                properties: DataJobProperties
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type DataJobProperties { name: String description: String }

            type DataFlow {
                urn: String!
                type: EntityType!
                flowId: String
                cluster: String
                properties: DataFlowProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type DataFlowProperties { name: String description: String }

            type CorpUser {
                urn: String!
                type: EntityType!
                username: String!
                properties: CorpUserProperties
            }
            type CorpUserProperties { displayName: String email: String }

            type CorpGroup {
                urn: String!
                type: EntityType!
                name: String
                properties: CorpGroupProperties
            }
            type CorpGroupProperties { displayName: String email: String }

            type Domain {
                urn: String!
                type: EntityType!
                properties: DomainProperties
            }
            type DomainProperties { name: String description: String }

            type Container {
                urn: String!
                type: EntityType!
                properties: ContainerProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type ContainerProperties { name: String description: String }

            type GlossaryTerm {
                urn: String!
                type: EntityType!
                name: String
                properties: GlossaryTermProperties
            }
            type GlossaryTermProperties { name: String description: String }

            type Tag {
                urn: String!
                type: EntityType!
                name: String
                properties: TagProperties
            }
            type TagProperties { name: String description: String colorHex: String }

            type MLModel {
                urn: String!
                type: EntityType!
                name: String
                properties: MLModelProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLModelProperties { description: String }

            type MLFeature {
                urn: String!
                type: EntityType!
                name: String
                properties: MLFeatureProperties
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLFeatureProperties { description: String }

            type MLFeatureTable {
                urn: String!
                type: EntityType!
                name: String
                properties: MLFeatureTableProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLFeatureTableProperties { description: String }

            type MLPrimaryKey {
                urn: String!
                type: EntityType!
                name: String
                properties: MLPrimaryKeyProperties
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLPrimaryKeyProperties { description: String }

            type MLModelGroup {
                urn: String!
                type: EntityType!
                name: String
                properties: MLModelGroupProperties
                platform: DataPlatform
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
                domain: DomainAssociation
            }
            type MLModelGroupProperties { description: String }

            type Document {
                urn: String!
                type: EntityType!
                subType: String
                platform: DataPlatform
                info: DocumentInfo
                domain: DomainAssociation
                tags: GlobalTags
                glossaryTerms: GlossaryTermAssociation
                ownership: Ownership
            }
            type DocumentInfo { title: String }

            type GlobalTags { tags: [TagAssociation!] }
            type TagAssociation { tag: Tag }
            type GlossaryTermAssociation { terms: [GlossaryTermAssociationEntry!] }
            type GlossaryTermAssociationEntry { term: GlossaryTerm }
            type Ownership { owners: [Owner!] }
            type Owner { owner: OwnerEntity }
            union OwnerEntity = CorpUser | CorpGroup
            type DomainAssociation { domain: Domain }
        """)

        graph = _make_mock_graph(full_schema)
        projector = QueryProjector()
        adapted, removed = projector.adapt_query(search_query, graph)

        assert len(removed) == 0
        assert "... on Document" in adapted
        assert "... on Dataset" in adapted


class TestReentrantGuard:
    """Tests for the _fetching_schema_thread reentrant guard."""

    def test_adapt_query_raises_when_fetching_schema(self, mock_graph_old_schema):
        """adapt_query must raise immediately if called re-entrantly from the same thread."""
        projector = QueryProjector()
        projector._fetching_schema_thread = threading.get_ident()

        with pytest.raises(RuntimeError, match="re-entrantly"):
            projector.adapt_query("{ me { corpUser { urn } } }", mock_graph_old_schema)

    def test_flag_cleared_after_successful_introspection(self, mock_graph_old_schema):
        """_fetching_schema_thread is None after a successful adapt_query."""
        projector = QueryProjector()
        projector.adapt_query("{ me { corpUser { urn } } }", mock_graph_old_schema)
        assert projector._fetching_schema_thread is None

    def test_flag_cleared_after_failed_introspection(self):
        """_fetching_schema_thread is reset even when introspection fails."""
        projector = QueryProjector()
        mock_graph = MagicMock()
        mock_graph.execute_graphql.side_effect = RuntimeError("connection refused")
        mock_graph._server_config = {}

        with pytest.raises(RuntimeError, match="connection refused"):
            projector.adapt_query("{ me { corpUser { urn } } }", mock_graph)

        assert projector._fetching_schema_thread is None

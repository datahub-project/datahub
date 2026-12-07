"""OKF document fields and filters in the agent tools.

Documents ingested with OKF frontmatter carry an okfProperties aspect. Agents see it
on search results and get_entities, and filter on it with the okf_* aliases, which
match case-insensitively.
"""

import json

import pytest
from datahub.sdk.search_client import compile_filters
from graphql import parse

from datahub_core_mcp_tools import graphql_helpers
from datahub_core_mcp_tools.gms_server_info import GmsServerInfo
from datahub_core_mcp_tools.gql_compiler import compile_gql
from datahub_core_mcp_tools.search_filter_parser import (
    FILTER_DOCS,
    parse_filter_string,
)
from datahub_core_mcp_tools.tools.documents import DOCUMENT_FILTER_DOCS

OKF_ALIASES = (
    "okf_type",
    "okf_status",
    "okf_bundle",
    "okf_bundle_root",
    "okf_id",
    "okf_stale_after",
)


def _rules(filter_string: str) -> list[list[dict]]:
    """Compile a filter string into its OR-of-AND rules, minus the soft-delete rule."""
    _, or_filters = compile_filters(parse_filter_string(filter_string))
    assert or_filters is not None
    return [
        [rule for rule in clause["and"] if rule["field"] != "removed"]
        for clause in or_filters
    ]


def _negated(field: str, values: list[str]) -> dict:
    return {"field": field, "condition": "IEQUAL", "values": values, "negated": True}


# ---------------------------------------------------------------------------
# Filter aliases
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "alias, index_field",
    [
        ("okf_type", "okfType"),
        ("okf_status", "okfStatus"),
        ("okf_bundle", "okfBundleLocation"),
        ("okf_bundle_root", "okfBundleRootPath"),
    ],
)
def test_okf_alias_maps_to_its_index_field_case_insensitively(
    alias: str, index_field: str
) -> None:
    assert _rules(f"{alias} = Guide") == [
        [{"field": index_field, "condition": "IEQUAL", "values": ["Guide"]}]
    ]
    assert _rules(f"{alias.upper()} = Guide") == _rules(f"{alias} = Guide")


def test_okf_id_matches_concept_id_or_declared_id() -> None:
    assert _rules("okf_id = guide:mau") == [
        [{"field": "okfConceptId", "condition": "IEQUAL", "values": ["guide:mau"]}],
        [{"field": "okfDeclaredId", "condition": "IEQUAL", "values": ["guide:mau"]}],
    ]


@pytest.mark.parametrize("filter_string", ["okf_id != x", "NOT okf_id = x"])
def test_negated_okf_id_excludes_both_fields(filter_string: str) -> None:
    assert _rules(filter_string) == [
        [_negated("okfConceptId", ["x"]), _negated("okfDeclaredId", ["x"])]
    ]


_NO_STATUS = [
    {"field": "okfStatus", "condition": "EXISTS", "values": [], "negated": True},
    {"field": "okfConceptId", "condition": "EXISTS", "values": []},
]


def test_okf_status_stable_also_matches_okf_documents_without_status() -> None:
    # OKF reads a missing status as stable; requiring okfConceptId keeps non-OKF
    # documents out.
    assert _rules("okf_status = Stable") == [
        [{"field": "okfStatus", "condition": "IEQUAL", "values": ["Stable"]}],
        _NO_STATUS,
    ]
    assert _rules("okf_status IN (draft, stable)") == [
        [{"field": "okfStatus", "condition": "IEQUAL", "values": ["draft", "stable"]}],
        _NO_STATUS,
    ]
    assert _rules("okf_status = draft") == [
        [{"field": "okfStatus", "condition": "IEQUAL", "values": ["draft"]}]
    ]


@pytest.mark.parametrize(
    "filter_string", ["okf_status != stable", "NOT okf_status = stable"]
)
def test_negated_okf_status_stable_needs_a_declared_status_on_okf_documents(
    filter_string: str,
) -> None:
    # Plain De Morgan, like every other field: an OKF document with another
    # declared status, or an entity that is not an OKF document at all.
    assert _rules(filter_string) == [
        [
            _negated("okfStatus", ["stable"]),
            {"field": "okfStatus", "condition": "EXISTS", "values": []},
        ],
        [
            _negated("okfStatus", ["stable"]),
            {
                "field": "okfConceptId",
                "condition": "EXISTS",
                "values": [],
                "negated": True,
            },
        ],
    ]


def test_okf_status_stable_negates_inside_groups_and_twice() -> None:
    assert _rules("NOT NOT okf_status = stable") == _rules("okf_status = stable")
    # Non-OKF assets that are not on github still match: the status term does not
    # add an OKF-only guard to the whole group.
    assert _rules("NOT (okf_status = stable OR platform = github)") == [
        [*clause, {**platform, "negated": True}]
        for clause in _rules("okf_status != stable")
        for platform in _rules("platform = github")[0]
    ]


def test_negated_groups_with_a_multi_field_alias() -> None:
    assert _rules("NOT (okf_id = x OR okf_type = guide)") == [
        [
            _negated("okfConceptId", ["x"]),
            _negated("okfDeclaredId", ["x"]),
            _negated("okfType", ["guide"]),
        ]
    ]
    assert _rules("NOT (okf_id = x AND okf_type = guide)") == [
        [_negated("okfConceptId", ["x"]), _negated("okfDeclaredId", ["x"])],
        [_negated("okfType", ["guide"])],
    ]
    assert _rules("NOT NOT okf_type = guide") == _rules("okf_type = guide")


def test_okf_id_null_checks() -> None:
    assert _rules("okf_id IS NOT NULL") == [
        [{"field": "okfConceptId", "condition": "EXISTS", "values": []}],
        [{"field": "okfDeclaredId", "condition": "EXISTS", "values": []}],
    ]
    assert _rules("okf_id IS NULL") == [
        [
            {
                "field": "okfConceptId",
                "condition": "EXISTS",
                "values": [],
                "negated": True,
            },
            {
                "field": "okfDeclaredId",
                "condition": "EXISTS",
                "values": [],
                "negated": True,
            },
        ]
    ]


def test_okf_stale_after_takes_comparisons_and_null_checks() -> None:
    assert _rules("okf_stale_after < 1767225600000") == [
        [
            {
                "field": "okfStaleAfter",
                "condition": "LESS_THAN",
                "values": ["1767225600000"],
            }
        ]
    ]
    assert _rules("okf_stale_after IS NOT NULL") == [
        [{"field": "okfStaleAfter", "condition": "EXISTS", "values": []}]
    ]


def test_okf_alias_combines_with_other_filters() -> None:
    assert _rules("okf_type = guide AND platform = github") == [
        [
            {"field": "okfType", "condition": "IEQUAL", "values": ["guide"]},
            {
                "field": "platform.keyword",
                "condition": "EQUAL",
                "values": ["urn:li:dataPlatform:github"],
            },
        ]
    ]


def test_type_still_means_entity_type() -> None:
    entity_types, _ = compile_filters(parse_filter_string("type = document"))
    assert entity_types == ["DOCUMENT"]


@pytest.mark.parametrize("docs", [FILTER_DOCS, DOCUMENT_FILTER_DOCS])
def test_filter_docs_describe_the_okf_aliases(docs: str) -> None:
    for alias in OKF_ALIASES:
        assert alias in docs
    assert "ENTITY type" in docs


# ---------------------------------------------------------------------------
# GraphQL selections
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "gql_file",
    ["document_search.gql", "document_semantic_search.gql", "entity_details.gql"],
)
def test_okf_properties_are_read_only_from_servers_that_have_them(
    gql_file: str,
) -> None:
    document = graphql_helpers.load_gql_document(gql_file)

    def compiled(version: str, server_env: str = "core") -> str:
        server = GmsServerInfo(version=version, server_env=server_env)
        return compile_gql(document, server).query

    assert "okfProperties" not in compiled("v1.9.0")
    assert "okfProperties" not in compiled("v0.3.16", server_env="cloud")
    newer = compiled("v1.10.0")
    parse(newer)
    for selection in (
        "conceptId",
        "declaredId",
        "staleAfter",
        "rootPath",
        "frontmatter",
    ):
        assert selection in newer
    assert "okfProperties" in compiled("v2.5.0", server_env="cloud")


def test_lineage_nodes_do_not_read_okf_properties() -> None:
    """Only GetEntity's entityDetails reads it; entityPreview also serves lineage."""
    document = graphql_helpers.load_gql_document("entity_details.gql")
    preview = document[document.index("fragment entityPreview") :]
    preview = preview[: preview.index("\nfragment ")]
    assert "okfProperties" not in preview


# ---------------------------------------------------------------------------
# Frontmatter shaping
# ---------------------------------------------------------------------------


def test_small_frontmatter_becomes_an_object_once() -> None:
    response = {
        "entity": {
            "okfProperties": {
                "type": "Guide",
                "frontmatter": json.dumps({"id": "guide:mau", "owner": None}),
            }
        }
    }

    graphql_helpers.cap_okf_frontmatter(response)
    graphql_helpers.cap_okf_frontmatter(response)

    assert response["entity"]["okfProperties"]["frontmatter"] == {
        "id": "guide:mau",
        "owner": None,
    }


def test_large_frontmatter_is_omitted_with_a_note() -> None:
    big = json.dumps({"notes": "x" * graphql_helpers.OKF_FRONTMATTER_CHAR_LIMIT})
    okf = {"type": "Guide", "frontmatter": big}

    graphql_helpers.cap_okf_frontmatter(
        {"searchResults": [{"entity": {"okfProperties": okf}}]}
    )

    assert "frontmatter" not in okf
    assert okf["type"] == "Guide"
    assert str(len(big)) in okf["frontmatterOmitted"]


def test_unparseable_frontmatter_is_left_as_text() -> None:
    okf = {"frontmatter": "{not json"}
    graphql_helpers.cap_okf_frontmatter({"okfProperties": okf})
    assert okf["frontmatter"] == "{not json"

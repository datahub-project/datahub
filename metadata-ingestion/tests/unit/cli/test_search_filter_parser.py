"""Tests for the filter-string parser that backs ``datahub search --where``.

The broad grammar suite lives in
``datahub-agent-context/tests/unit/mcp_tools/test_search_filter_parser.py``,
which exercises the same parser through the MCP re-export. This file covers the
lenient-value handling directly against the canonical module.
"""

import pytest

from datahub.cli.search_filter_parser import parse_filter_string
from datahub.sdk.search_client import compile_filters
from datahub.sdk.search_filters import FilterDsl as F

# ---------------------------------------------------------------------------
# Unquoted multi-word values are joined rather than rejected
# ---------------------------------------------------------------------------


def test_unquoted_multi_word_value_is_joined():
    assert parse_filter_string("subtype = Fact Sheet") == F.entity_subtype("Fact Sheet")
    assert parse_filter_string("subtype = Vendor Q&A") == F.entity_subtype("Vendor Q&A")


def test_unquoted_multi_word_values_in_in_list_are_joined_per_member():
    assert parse_filter_string(
        "subtype IN (Fact Sheet, Semantic Anchor)"
    ) == F.entity_subtype(["Fact Sheet", "Semantic Anchor"])
    assert parse_filter_string(
        "subtype IN (Known Issues / Limitations, Fact Sheet)"
    ) == F.entity_subtype(["Known Issues / Limitations", "Fact Sheet"])


def test_keywords_are_absorbed_into_in_list_values():
    # No boolean logic exists between the parens of an IN list, so AND/OR/NOT are
    # ordinary words there and belong to the value.
    assert parse_filter_string(
        "subtype IN (Terms AND Conditions, Fact Sheet)"
    ) == F.entity_subtype(["Terms AND Conditions", "Fact Sheet"])


def test_joining_stops_at_conjunctions():
    # Outside an IN list the same keywords are clause boundaries.
    assert parse_filter_string(
        "subtype = Product Documentation OR subtype = How-To Guides"
    ) == F.or_(
        F.entity_subtype("Product Documentation"), F.entity_subtype("How-To Guides")
    )
    assert parse_filter_string("subtype = Runbook AND platform = notion") == F.and_(
        F.entity_subtype("Runbook"), F.platform("notion")
    )


def test_joining_collapses_runs_of_whitespace():
    assert parse_filter_string("subtype =  Fact   Sheet ") == F.entity_subtype(
        "Fact Sheet"
    )


def test_unquoted_multi_word_urn_is_joined():
    assert parse_filter_string("tag = urn:li:tag:my special tag") == F.tag(
        "urn:li:tag:my special tag"
    )


def test_comma_still_delimits_unless_quoted():
    assert parse_filter_string("subtype IN (Redwood, CA)") == F.entity_subtype(
        ["Redwood", "CA"]
    )
    assert parse_filter_string('subtype IN ("Redwood, CA")') == F.entity_subtype(
        "Redwood, CA"
    )


def test_not_equals_and_comparisons_use_the_same_value_rule():
    assert parse_filter_string("subtype != Fact Sheet") == F.not_(
        F.entity_subtype("Fact Sheet")
    )
    assert parse_filter_string("columnCount > 5") == F.custom_filter(
        "columnCount", "GREATER_THAN", ["5"]
    )


def test_joining_does_not_mask_a_missing_conjunction():
    with pytest.raises(ValueError, match="Unexpected token"):
        parse_filter_string("subtype = Fact Sheet platform = notion")


# ---------------------------------------------------------------------------
# Over-escaped quoting (\"value\") is read as ordinary quoting
# ---------------------------------------------------------------------------


def test_over_escaped_quotes_in_in_list():
    # Quotes escaped a second time while building JSON arrive with literal
    # backslashes. This used to fail in the tokenizer with "Unterminated string".
    assert parse_filter_string(
        r"subtype IN (\"Known Issues / Limitations\", Insight, \"Vendor Q&A\")"
    ) == F.entity_subtype(["Known Issues / Limitations", "Insight", "Vendor Q&A"])


def test_over_escaped_quotes_single_value():
    assert parse_filter_string(r"subtype = \"Fact Sheet\"") == F.entity_subtype(
        "Fact Sheet"
    )
    assert parse_filter_string(r"subtype = \'Fact Sheet\'") == F.entity_subtype(
        "Fact Sheet"
    )


def test_over_escaped_opening_with_bare_closing_quote():
    assert parse_filter_string(r'subtype = \"Fact Sheet"') == F.entity_subtype(
        "Fact Sheet"
    )


def test_over_escaped_unterminated_still_raises():
    with pytest.raises(ValueError, match="Unterminated string"):
        parse_filter_string(r"subtype = \"Fact Sheet")


def test_escapes_inside_a_normally_quoted_string_keep_their_meaning():
    assert parse_filter_string(r'custom_field = "snow\"flake"') == F.custom_filter(
        "custom_field", "EQUAL", ['snow"flake']
    )
    assert parse_filter_string('platform = "snowflake"') == F.platform("snowflake")


def test_unterminated_plain_string_still_raises():
    with pytest.raises(ValueError, match="Unterminated string"):
        parse_filter_string('platform = "snowflake')


# ---------------------------------------------------------------------------
# OKF document field aliases (matched case-insensitively with IEQUAL)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "alias, index_field",
    [
        ("okf_type", "okfType"),
        ("OKF_Status", "okfStatus"),
        ("okf_bundle", "okfBundleLocation"),
        ("okf_bundle_root", "okfBundleRootPath"),
    ],
)
def test_okf_alias_maps_to_index_field(alias: str, index_field: str) -> None:
    assert parse_filter_string(f"{alias} IN (Guide, draft)") == F.custom_filter(
        index_field, "IEQUAL", ["Guide", "draft"]
    )


def test_okf_id_matches_concept_id_or_declared_id() -> None:
    assert parse_filter_string("okf_id = guide:mau") == F.or_(
        F.custom_filter("okfConceptId", "IEQUAL", ["guide:mau"]),
        F.custom_filter("okfDeclaredId", "IEQUAL", ["guide:mau"]),
    )


@pytest.mark.parametrize("filter_string", ["okf_id != x", "NOT okf_id = x"])
def test_negated_okf_id_excludes_both_fields(filter_string: str) -> None:
    assert parse_filter_string(filter_string) == F.and_(
        F.not_(F.custom_filter("okfConceptId", "IEQUAL", ["x"])),
        F.not_(F.custom_filter("okfDeclaredId", "IEQUAL", ["x"])),
    )


def test_okf_id_is_null_requires_both_fields_missing() -> None:
    assert parse_filter_string("okf_id IS NULL") == F.and_(
        F.not_(F.custom_filter("okfConceptId", "EXISTS", [])),
        F.not_(F.custom_filter("okfDeclaredId", "EXISTS", [])),
    )


def test_okf_stale_after_supports_comparisons_and_null_checks() -> None:
    assert parse_filter_string("okf_stale_after < 1767225600000") == F.custom_filter(
        "okfStaleAfter", "LESS_THAN", ["1767225600000"]
    )
    assert parse_filter_string("okf_stale_after IS NOT NULL") == F.custom_filter(
        "okfStaleAfter", "EXISTS", []
    )


def test_type_still_means_entity_type() -> None:
    assert parse_filter_string("type = document") == F.entity_type("document")


def test_okf_existence_checks() -> None:
    assert parse_filter_string("okf_id IS NOT NULL") == F.or_(
        F.custom_filter("okfConceptId", "EXISTS", []),
        F.custom_filter("okfDeclaredId", "EXISTS", []),
    )
    assert parse_filter_string("okf_status IS NULL") == F.not_(
        F.custom_filter("okfStatus", "EXISTS", [])
    )
    assert parse_filter_string("okf_stale_after = 1767225600000") == F.custom_filter(
        "okfStaleAfter", "EQUAL", ["1767225600000"]
    )


def test_okf_status_stable_also_matches_okf_documents_without_status() -> None:
    no_status = F.and_(
        F.not_(F.custom_filter("okfStatus", "EXISTS", [])),
        F.custom_filter("okfConceptId", "EXISTS", []),
    )
    assert parse_filter_string("okf_status = Stable") == F.or_(
        F.custom_filter("okfStatus", "IEQUAL", ["Stable"]), no_status
    )
    assert parse_filter_string("okf_status IN (draft, stable)") == F.or_(
        F.custom_filter("okfStatus", "IEQUAL", ["draft", "stable"]), no_status
    )
    # Other values keep a plain match.
    assert parse_filter_string("okf_status = draft") == F.custom_filter(
        "okfStatus", "IEQUAL", ["draft"]
    )


@pytest.mark.parametrize(
    "filter_string", ["okf_status != stable", "NOT okf_status = stable"]
)
def test_negated_okf_status_stable_excludes_documents_without_status(
    filter_string: str,
) -> None:
    _, or_filters = compile_filters(parse_filter_string(filter_string))
    assert or_filters is not None
    clauses = [
        [
            (r["field"], r["condition"], r.get("negated", False))
            for r in clause["and"]
            if r["field"] != "removed"
        ]
        for clause in or_filters
    ]
    # An OKF document that declares a status other than stable: documents
    # without a status (stable by default) and non-OKF documents stay out.
    assert clauses == [
        [
            ("okfStatus", "IEQUAL", True),
            ("okfStatus", "EXISTS", False),
            ("okfConceptId", "EXISTS", False),
        ]
    ]


def test_negated_group_with_multi_field_alias() -> None:
    not_id = [
        F.not_(F.custom_filter("okfConceptId", "IEQUAL", ["x"])),
        F.not_(F.custom_filter("okfDeclaredId", "IEQUAL", ["x"])),
    ]
    not_guide = F.not_(F.custom_filter("okfType", "IEQUAL", ["guide"]))
    assert parse_filter_string("NOT (okf_id = x OR okf_type = guide)") == F.and_(
        F.and_(*not_id), not_guide
    )
    assert parse_filter_string("NOT (okf_id = x AND okf_type = guide)") == F.or_(
        F.and_(*not_id), not_guide
    )


def test_double_negation_cancels_out() -> None:
    assert parse_filter_string("NOT NOT okf_type = guide") == F.custom_filter(
        "okfType", "IEQUAL", ["guide"]
    )


# ---------------------------------------------------------------------------
# okf.<key>: OKF extensions, indexed as "key=value" in okfExtensions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("field", ["okf.domain", "okf.x-domain", "OKF.X-domain"])
def test_okf_extension_matches_both_key_spellings(field: str) -> None:
    assert parse_filter_string(f"{field} = finance") == F.custom_filter(
        "okfExtensions", "IEQUAL", ["domain=finance", "x-domain=finance"]
    )


def test_okf_extension_key_case_is_kept() -> None:
    assert parse_filter_string("okf.Domain = finance") == F.custom_filter(
        "okfExtensions", "IEQUAL", ["Domain=finance", "x-Domain=finance"]
    )


def test_okf_extension_in_list_and_quoted_joined_value() -> None:
    assert parse_filter_string(
        'okf.audience IN (analysts, "analysts, engineers")'
    ) == F.custom_filter(
        "okfExtensions",
        "IEQUAL",
        [
            "audience=analysts",
            "x-audience=analysts",
            "audience=analysts, engineers",
            "x-audience=analysts, engineers",
        ],
    )


def test_okf_extension_nested_key_and_value_with_equals() -> None:
    assert parse_filter_string("okf.x-team.lead = alice") == F.custom_filter(
        "okfExtensions", "IEQUAL", ["team.lead=alice", "x-team.lead=alice"]
    )
    assert parse_filter_string('okf.formula = "a=b"') == F.custom_filter(
        "okfExtensions", "IEQUAL", ["formula=a=b", "x-formula=a=b"]
    )


@pytest.mark.parametrize(
    "filter_string", ["okf.domain != finance", "NOT okf.domain = finance"]
)
def test_negated_okf_extension(filter_string: str) -> None:
    assert parse_filter_string(filter_string) == F.not_(
        F.custom_filter(
            "okfExtensions", "IEQUAL", ["domain=finance", "x-domain=finance"]
        )
    )


def test_okf_extension_null_checks_use_the_key_prefix() -> None:
    declared = F.custom_filter("okfExtensions", "START_WITH", ["domain=", "x-domain="])
    assert parse_filter_string("okf.domain IS NOT NULL") == declared
    assert parse_filter_string("okf.x-domain IS NULL") == F.not_(declared)


def test_okf_extension_combines_with_other_okf_fields() -> None:
    assert parse_filter_string("okf.domain = finance AND okf_type = guide") == F.and_(
        F.custom_filter(
            "okfExtensions", "IEQUAL", ["domain=finance", "x-domain=finance"]
        ),
        F.custom_filter("okfType", "IEQUAL", ["guide"]),
    )


@pytest.mark.parametrize(
    "filter_string",
    ["okf.priority > 2", "okf. = x", "okf.x- = x", "okf.a=b = c"],
)
def test_okf_extension_rejects_unsupported_forms(filter_string: str) -> None:
    with pytest.raises(ValueError):
        parse_filter_string(filter_string)

"""Tests for the filter-string parser that backs ``datahub search --where``.

The broad grammar suite lives in
``datahub-agent-context/tests/unit/mcp_tools/test_search_filter_parser.py``,
which exercises the same parser through the MCP re-export. This file covers the
lenient-value handling directly against the canonical module.
"""

from collections.abc import Callable

import pytest

from datahub.cli.search_filter_parser import parse_filter_string
from datahub.ingestion.graph.filters import SearchFilterRule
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
# NOT in front of a group, an env filter, or another NOT
# ---------------------------------------------------------------------------

# A sample entity maps compiled index field names to the values it holds.
_Entity = dict[str, list[str]]
_SNOWFLAKE = "urn:li:dataPlatform:snowflake"
_BIGQUERY = "urn:li:dataPlatform:bigquery"
_LOOKER = "urn:li:dataPlatform:looker"
_PII = "urn:li:tag:pii"

_ENV_FIELDS: list[_Entity] = [
    {},
    {"origin": ["DEV"]},
    {"env": ["DEV"]},
    {"origin": ["PROD"]},
    {"origin": ["PROD"], "env": ["DEV"]},
]
_SAMPLE_ENTITIES: list[_Entity] = [
    {"platform.keyword": [platform], **env_fields, **tags}
    for platform in (_SNOWFLAKE, _BIGQUERY, _LOOKER)
    for env_fields in _ENV_FIELDS
    for tags in ({}, {"tags": [_PII]})
]


def _rule_matches(rule: SearchFilterRule, entity: _Entity) -> bool:
    held = entity.get(rule.field, [])
    if rule.condition == "EQUAL":
        matched = any(value in held for value in rule.values)
    elif rule.condition == "EXISTS":
        matched = bool(held)
    else:
        raise AssertionError(f"evaluator does not model {rule.condition}")
    return matched != bool(rule.negated)


def _compiled_matches(filter_string: str, entity: _Entity) -> bool:
    """Evaluate the compiled OR-of-ANDs clauses the way search applies them."""
    return any(
        all(_rule_matches(rule, entity) for rule in clause["and"])
        for clause in parse_filter_string(filter_string).compile()
    )


def _has(entity: _Entity, field: str, value: str) -> bool:
    return value in entity.get(field, [])


def _is_env(entity: _Entity, env: str) -> bool:
    # An env filter matches either the origin or the env index field.
    return _has(entity, "origin", env) or _has(entity, "env", env)


def _has_env(entity: _Entity) -> bool:
    return bool(entity.get("origin")) or bool(entity.get("env"))


@pytest.mark.parametrize(
    "filter_string, expected",
    [
        pytest.param(
            "NOT (platform = snowflake OR platform = bigquery)",
            lambda e: (
                not (
                    _has(e, "platform.keyword", _SNOWFLAKE)
                    or _has(e, "platform.keyword", _BIGQUERY)
                )
            ),
            id="not-or-group",
        ),
        pytest.param(
            "NOT (env = DEV AND platform = snowflake)",
            lambda e: (
                not (_is_env(e, "DEV") and _has(e, "platform.keyword", _SNOWFLAKE))
            ),
            id="not-and-group-with-env",
        ),
        pytest.param(
            "NOT env IS NOT NULL",
            lambda e: not _has_env(e),
            id="not-env-exists",
        ),
        pytest.param(
            "NOT ((platform = snowflake OR env = DEV) AND NOT tag = urn:li:tag:pii)",
            lambda e: (
                not (
                    (_has(e, "platform.keyword", _SNOWFLAKE) or _is_env(e, "DEV"))
                    and not _has(e, "tags", _PII)
                )
            ),
            id="nested-groups",
        ),
        pytest.param(
            "NOT NOT (platform = snowflake OR platform = bigquery)",
            lambda e: (
                _has(e, "platform.keyword", _SNOWFLAKE)
                or _has(e, "platform.keyword", _BIGQUERY)
            ),
            id="double-not-group",
        ),
        pytest.param(
            "NOT NOT env = DEV",
            lambda e: _is_env(e, "DEV"),
            id="double-not-env",
        ),
        pytest.param(
            "NOT (env != DEV)",
            lambda e: _is_env(e, "DEV"),
            id="not-not-equals-env",
        ),
    ],
)
def test_negation_matches_the_same_entities_as_the_boolean_expression(
    filter_string: str, expected: Callable[[_Entity], bool]
) -> None:
    for entity in _SAMPLE_ENTITIES:
        assert _compiled_matches(filter_string, entity) == expected(entity), entity


def test_negated_group_compiles_by_de_morgan() -> None:
    assert parse_filter_string(
        "NOT (platform = snowflake OR platform = bigquery)"
    ) == F.and_(F.not_(F.platform("snowflake")), F.not_(F.platform("bigquery")))
    assert parse_filter_string(
        "NOT (platform = snowflake AND tag = urn:li:tag:pii)"
    ) == F.or_(F.not_(F.platform("snowflake")), F.not_(F.tag(_PII)))


def test_negations_that_already_worked_compile_unchanged() -> None:
    assert parse_filter_string("NOT platform = looker") == F.not_(F.platform("looker"))
    assert parse_filter_string("platform != looker") == F.not_(F.platform("looker"))
    assert parse_filter_string("NOT platform IN (looker, tableau)") == F.not_(
        F.platform(["looker", "tableau"])
    )
    env_negated = F.and_(
        F.not_(F.custom_filter("origin", "EQUAL", ["DEV"])),
        F.not_(F.custom_filter("env", "EQUAL", ["DEV"])),
    )
    assert parse_filter_string("NOT env = DEV") == env_negated
    assert parse_filter_string("env != DEV") == env_negated
    assert parse_filter_string(
        "entity_type = dataset AND NOT platform = looker"
    ) == F.and_(F.entity_type("dataset"), F.not_(F.platform("looker")))
    assert parse_filter_string("NOT tag IS NOT NULL") == F.not_(
        F.custom_filter("tags", "EXISTS", [])
    )

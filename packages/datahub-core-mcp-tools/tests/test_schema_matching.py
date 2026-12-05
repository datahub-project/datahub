"""LexicalFieldMatcher, the default column ranking of the schema tools."""

from copy import deepcopy
from typing import Any
from unittest.mock import Mock

import pytest
from fastmcp.tools import Tool

from datahub_core_mcp_tools.schema_matching import (
    FieldText,
    LexicalFieldMatcher,
    identifier_words,
)
from datahub_core_mcp_tools.tools import entities

URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_schema.events,PROD)"
V2_CITY = "[version=2.0].[type=struct].address.[type=string].city"


@pytest.mark.parametrize(
    "keyword,name,text,matched",
    [
        ("id", "valid_date", "valid identifier", False),
        ("id", "paid_amount", "provided", False),
        ("id", "account_id", "", True),
        ("id", "accountId", "", True),
        ("id", "contactid", "", True),
        ("id", "user_ids", "", True),
        ("id", "userIDs", "", True),
        ("url", "imageURLs", "", True),
        ("id", "other", "User IDs", True),
        ("YoY", "revenueYoY", "", True),
        ("yoy", "YoYGrowth", "", True),
        ("ga", "gas", "", False),
        ("status", "statue", "", False),
        ("status", "order_status", "", True),
        ("dn", "dns", "", False),
        ("is_deleted", "isdeleted", "", True),
        ("accountId", "other", "account id", True),
        ("opportun", "opportunityid", "", True),
        ("certif", "other", "certification", True),
        ("x", "x", "", True),
        ("größe", "größe", "", True),
        ("city", V2_CITY, "", True),
        ("string", V2_CITY, "", False),
    ],
)
def test_match_rules(keyword: str, name: str, text: str, matched: bool) -> None:
    score = LexicalFieldMatcher().scores([keyword], [FieldText(name, (text,))])[0]
    assert (score > 0) == matched


def test_better_matches_score_higher() -> None:
    fields = [
        FieldText("other", ("id",)),
        FieldText("contactid", ()),
        FieldText("account_id", ()),
        FieldText("id", ()),
    ]

    scores = LexicalFieldMatcher().scores(["id"], fields)

    assert 0 < scores[0] < scores[1] < scores[2] < scores[3]


def test_an_exact_name_beats_every_other_match() -> None:
    fields = [FieldText("id", ()), FieldText("other", ("special",))]
    fields.extend(FieldText(f"account_{i}_id", ()) for i in range(74))
    fields.extend(FieldText(f"field_{i}", ()) for i in range(74))

    scores = LexicalFieldMatcher().scores(["id", "special"], fields)

    assert scores[0] > max(scores[1:])


def test_a_plural_keyword_matches_its_singular_below_an_exact_name() -> None:
    singular, plural = LexicalFieldMatcher().scores(
        ["orders"], [FieldText("order", ()), FieldText("orders", ())]
    )

    assert plural > singular > 0


def test_a_v2_keyword_names_its_own_column() -> None:
    path = "[version=2.0].[type=string].order_id"
    fields = [FieldText(path, ()), FieldText("order_id_extra", ())]
    matcher = LexicalFieldMatcher()

    scores = matcher.scores([path], fields)

    assert scores == matcher.scores(["order_id"], fields)
    assert scores[0] > scores[1] > 0


def test_a_rare_keyword_outweighs_a_common_one() -> None:
    fields = [FieldText("account_id", ()), FieldText("event_created", ())]
    fields.extend(FieldText(f"field_{i}_id", ()) for i in range(20))

    scores = LexicalFieldMatcher().scores(["id", "created"], fields)

    assert scores[1] > scores[0] > 0


def test_repeated_metadata_does_not_inflate_rank() -> None:
    fields = [
        FieldText("a", ("certification",)),
        FieldText("b", ("certification certification", "certification")),
    ]
    matcher = LexicalFieldMatcher()

    first, second = matcher.scores(["certif"], fields)

    assert first == second > 0
    assert matcher.scores([], fields) == [0, 0]
    assert matcher.scores(["id"], []) == []
    assert matcher.scores(["___"], fields) == [0, 0]


@pytest.mark.parametrize(
    "text,expected",
    [
        ("accountId", ["account", "id"]),
        ("HTTPServer", ["http", "server"]),
        ("userIDsCount", ["user", "ids", "count"]),
        ("revenue_YoY", ["revenue", "yoy"]),
        ("SaaS_MoM_QoQ", ["saas", "mom", "qoq"]),
        ("field42_value2D", ["field", "42", "value", "2", "d"]),
        ("..größe__", ["größe"]),
        ("", []),
    ],
)
def test_identifier_words(text: str, expected: list[str]) -> None:
    assert identifier_words(text) == expected


async def test_the_default_tool_does_not_flood_the_page_with_substring_hits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Under substring matching, "id" also matched paid_amount and valid_date and the
    # long tail of columns whose descriptions mention "valid identifier", pushing the
    # requested columns below the limit.
    fields: list[dict[str, Any]] = [
        {"fieldPath": "id"},
        {"fieldPath": "created_date"},
        {"fieldPath": "valid_date", "description": "valid"},
        {"fieldPath": "paid_amount", "description": "paid"},
        *(
            {"fieldPath": f"a_{i:03d}", "description": "valid identifier provided"}
            for i in range(145)
        ),
    ]
    backend = Mock()
    backend.exists.return_value = True
    backend.entity.side_effect = lambda urn: {
        "urn": urn,
        "schemaMetadata": {"fields": deepcopy(fields)},
    }
    monkeypatch.setattr(entities, "get_read_backend", lambda: backend)
    tool = Tool.from_function(entities.list_schema_fields)

    result = await tool.run(
        {"urn": URN, "keywords": ["ID", "CREATED_DATE"], "limit": 5}
    )

    data = result.structured_content
    assert data is not None
    assert [f["fieldPath"] for f in data["fields"][:2]] == ["created_date", "id"]
    assert data["matchingCount"] == 2

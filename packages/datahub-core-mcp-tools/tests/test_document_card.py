"""The document card: a document's okfProperties as the read tools show it."""

import json
from typing import Any

from datahub_core_mcp_tools.document_card import (
    COMPACT,
    card_text,
    document_card,
    with_document_cards,
)

DAY = 86_400_000
NOW = 1_794_528_000_000  # 2026-11-13


def okf(**fm: Any) -> dict[str, Any]:
    return {
        "type": fm.get("type", "Guide"),
        "description": fm.get("description"),
        "status": fm.get("status"),
        "staleAfter": fm.pop("_stale_after", None),
        "verified": fm.pop("_verified", None),
        "generated": fm.pop("_generated", None),
        "frontmatter": json.dumps(fm),
    }


def test_trust_fields_are_readable() -> None:
    card = document_card(
        okf(
            status="draft",
            _stale_after=NOW - DAY,
            _verified=[{"by": "human:a@example.com", "at": NOW - 30 * DAY}],
            _generated={"by": "process:nightly"},
        ),
        now_ms=NOW,
    )
    assert card is not None
    assert card["type"] == "Guide" and card["status"] == "draft"
    assert card["stale_after"] == "2026-11-12" and card["stale"] is True
    assert card["verified"] == [{"by": "human:a@example.com", "at": "2026-10-14"}]
    assert card["generated"] == {"by": "process:nightly"}
    future = document_card(okf(_stale_after=NOW + DAY), now_ms=NOW)
    assert future is not None and future["stale"] is False


def test_a_pages_own_keys_are_facts_and_bookkeeping_is_not() -> None:
    card = document_card(
        okf(
            id="table:db.s.orders",
            title="db.s.orders",
            description="Orders.",
            grain="one row per order line",
            required_filters=["order_date"],
            owners=["a@example.com"],
            provenance={"source": "x"},
            ctx_ignore=["WRD001"],
            empty="",
            unset=None,
        )
    )
    assert card is not None
    assert card["description"] == "Orders."
    assert card["facts"] == {
        "grain": "one row per order line",
        "required_filters": '["order_date"]',
    }


def test_ids_and_bundle_are_what_the_okf_filters_match() -> None:
    card = document_card(
        {
            **okf(),
            "conceptId": "guides/mau",
            "declaredId": "guide:mau",
            "bundle": {"location": "https://github.com/example-org/analytics"},
        }
    )
    assert card is not None
    assert card["concept_id"] == "guides/mau"
    assert card["declared_id"] == "guide:mau"
    assert card["bundle"] == "https://github.com/example-org/analytics"
    assert "bundle_root" not in card


def test_large_frontmatter_keeps_its_first_keys_shortened() -> None:
    many = {f"k{i}": "v" * 1000 for i in range(30)}
    card = document_card(okf(description="d" * 1000, **many), compact=True)
    assert card is not None
    assert len(card["description"]) == COMPACT["description"]
    assert list(card["facts"]) == [f"k{i}" for i in range(COMPACT["facts"])]
    assert card["facts_omitted"] == 30 - COMPACT["facts"]
    assert all(len(v) == COMPACT["fact_chars"] for v in card["facts"].values())


def test_not_an_okf_document() -> None:
    assert document_card(None) is None
    assert document_card({"frontmatter": "not json"}) is None
    entity = {"urn": "urn:li:document:x", "okfProperties": None}
    assert with_document_cards(entity) == {"urn": "urn:li:document:x"}


def test_cards_replace_okf_properties_anywhere_in_a_response_once() -> None:
    first: dict[str, Any] = {"urn": "u1", "okfProperties": okf(status="stable")}
    second: dict[str, Any] = {"urn": "u2"}
    response = {"searchResults": [{"entity": first}, {"entity": second}]}
    with_document_cards(response, compact=True)
    with_document_cards(response, compact=True)
    assert "okfProperties" not in first and first["card"]["status"] == "stable"
    assert "card" not in second


def test_facts_keep_non_ascii_text() -> None:
    card = document_card(okf(regions=["Zürich"]))
    assert card is not None
    assert card["facts"] == {"regions": '["Zürich"]'}


def test_card_text_is_greppable() -> None:
    card = document_card(okf(status="draft", grain="one row per order line"))
    assert "status: draft" in card_text(card).splitlines()
    assert "grain: one row per order line" in card_text(card).splitlines()
    assert card_text(None) == ""


def test_card_text_lines_each_start_with_their_key() -> None:
    card = document_card(okf(**{"two\nlines": "a\nb"}))
    assert "two lines: a b" in card_text(card).splitlines()

"""A document's OKF metadata, as the read tools show it to an agent: the card.

A document published from an OKF bundle (a context repo) keeps its frontmatter in the
``okfProperties`` aspect: what the page is, how far to trust it (status, stale_after,
verification), and the facts it states in keys of its own (``grain``, ``unit``,
``timezone``). The body never repeats them, so a read tool that returns only the body
drops them. ``with_document_cards`` replaces each ``okfProperties`` in a cleaned GraphQL
response with a card the agent can read: dates as ``YYYY-MM-DD``, staleness computed,
the page's own keys under ``facts``, and the ids and bundle the ``okf_*`` filters match.

Keys a reader gets elsewhere (owners, domain, tags, links) or that only the producer
uses (provenance) are left off the card; every other key is a fact, with no special
meaning to the tools.
"""

from __future__ import annotations

import json
import time
from typing import Any, Optional

from .freshness import date_from_millis

OKF_KEY = "okfProperties"
CARD_KEY = "card"

# Shown in the card's own fields, or elsewhere in the entity, or meaningful only to the
# producer.
_NOT_FACTS = frozenset(
    {
        # the card's own fields
        "type",
        "title",
        "name",
        "description",
        "status",
        "stale_after",
        "verified",
        "generated",
        "id",
        # shown by the entity's own aspects
        "owners",
        "domain",
        "tags",
        "terms",
        "glossary_terms",
        "related",
        "covers",
        # the producer's bookkeeping
        "provenance",
        "ctx_ignore",
        "supersedes",
        "okf_version",
    }
)

# A full card stays near a document body's own cap (DOCUMENT_CONTENT_CHAR_LIMIT), so a
# batch read of several documents stays in bounds.
FULL = {"description": 1000, "facts": 25, "fact_chars": 300}
COMPACT = {"description": 300, "facts": 12, "fact_chars": 160}
# Every key at full length: what grep matches a pattern against.
UNLIMITED = {"description": 10**9, "facts": 10**9, "fact_chars": 10**9}


def _clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _stamp(stamp: Any) -> Optional[dict[str, str]]:
    if not isinstance(stamp, dict) or not stamp.get("by"):
        return None
    out = {"by": str(stamp["by"])}
    at = date_from_millis(stamp.get("at"))
    if at:
        out["at"] = at
    return out


def _fact(value: Any, limit: int) -> str:
    text = (
        value
        if isinstance(value, str)
        else json.dumps(value, default=str, ensure_ascii=False, separators=(", ", ": "))
    )
    return _clip(text, limit)


def document_card(
    okf: Any,
    *,
    compact: bool = False,
    now_ms: Optional[float] = None,
    limits: Optional[dict[str, int]] = None,
) -> Optional[dict[str, Any]]:
    """The card for one ``okfProperties`` value, or None when the document is not an
    OKF concept."""
    if not isinstance(okf, dict):
        return None
    limits = limits or (COMPACT if compact else FULL)
    card: dict[str, Any] = {}
    if okf.get("type"):
        card["type"] = okf["type"]
    if okf.get("description"):
        card["description"] = _clip(str(okf["description"]), limits["description"])
    if okf.get("status"):
        card["status"] = okf["status"]
    stale_after = okf.get("staleAfter")
    if isinstance(stale_after, (int, float)) and not isinstance(stale_after, bool):
        date = date_from_millis(stale_after)
        if date:
            card["stale_after"] = date
        now = time.time() * 1000 if now_ms is None else now_ms
        card["stale"] = stale_after <= now
    verified = [s for s in map(_stamp, okf.get("verified") or []) if s]
    if verified:
        card["verified"] = verified
    generated = _stamp(okf.get("generated"))
    if generated:
        card["generated"] = generated

    try:
        frontmatter = json.loads(okf.get("frontmatter") or "{}")
    except (TypeError, ValueError):
        frontmatter = {}
    if isinstance(frontmatter, dict):
        keys = [
            k
            for k, v in frontmatter.items()
            if k not in _NOT_FACTS and v not in (None, "", [], {})
        ]
        facts = {
            k: _fact(frontmatter[k], limits["fact_chars"])
            for k in keys[: limits["facts"]]
        }
        if facts:
            card["facts"] = facts
        if len(keys) > len(facts):
            card["facts_omitted"] = len(keys) - len(facts)

    # What the okf_id, okf_bundle and okf_bundle_root filters match: ids are unique
    # only within a bundle, and one repository can hold several bundles.
    if okf.get("conceptId"):
        card["concept_id"] = okf["conceptId"]
    if okf.get("declaredId"):
        card["declared_id"] = okf["declaredId"]
    bundle = okf.get("bundle")
    if isinstance(bundle, dict):
        if bundle.get("location"):
            card["bundle"] = bundle["location"]
        if bundle.get("rootPath"):
            card["bundle_root"] = bundle["rootPath"]
    return card or None


def with_document_cards(value: Any, *, compact: bool = False) -> Any:
    """Replace every ``okfProperties`` in a cleaned GraphQL response with its card, in
    place; returns it. A second pass finds nothing to replace."""
    if isinstance(value, dict):
        if OKF_KEY in value:
            card = document_card(value.pop(OKF_KEY), compact=compact)
            if card:
                value[CARD_KEY] = card
        for child in value.values():
            with_document_cards(child, compact=compact)
    elif isinstance(value, list):
        for item in value:
            with_document_cards(item, compact=compact)
    return value


def card_text(card: Optional[dict[str, Any]]) -> str:
    """The card as ``key: value`` lines, for matching a grep pattern against it. A
    value's own line breaks become spaces, so every line starts with its key."""
    if not card:
        return ""
    lines = []
    for key, value in card.items():
        if key == "facts":
            lines += [f"{_one_line(k)}: {_one_line(v)}" for k, v in value.items()]
        elif key != "facts_omitted":
            lines.append(f"{key}: {_one_line(_fact(value, 10**9))}")
    return "\n".join(lines)


def _one_line(text: str) -> str:
    return " ".join(text.splitlines())

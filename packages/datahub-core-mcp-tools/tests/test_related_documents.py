"""collect_published_related_documents: paging past documents that are not published."""

from typing import Any, Optional

import pytest

from datahub_core_mcp_tools.related_documents import (
    _PUBLISHED_LIFECYCLE_STAGE_URN,
    collect_published_related_documents,
)


def _doc(name: str, state: str = "PUBLISHED", stage_urn: Optional[str] = None) -> dict:
    document: dict[str, Any] = {
        "urn": f"urn:li:document:{name}",
        "info": {"status": {"state": state}},
    }
    if stage_urn is not None:
        document["status"] = {"lifecycleStage": {"urn": stage_urn}}
    return document


class _Pages:
    """Serves ``documents`` a page at a time, as RelatedDocumentsResult."""

    def __init__(self, documents: list[dict], total: Optional[int] = None) -> None:
        self.documents = documents
        self.total = len(documents) if total is None else total
        self.calls: list[tuple[int, int]] = []

    def __call__(self, start: int, count: int) -> Optional[dict[str, Any]]:
        self.calls.append((start, count))
        page = self.documents[start : start + count]
        return {
            "start": start,
            "count": len(page),
            "total": self.total,
            "documents": page,
        }


def _names(result: Optional[dict]) -> list[str]:
    assert result is not None
    return [d["urn"].rsplit(":", 1)[1] for d in result.get("documents", [])]


def test_unpublished_documents_do_not_take_a_place_on_the_page() -> None:
    pages = _Pages([_doc("a", "DRAFT"), _doc("b", "DRAFT"), _doc("c"), _doc("d")])

    result = collect_published_related_documents(pages, limit=2, page_size=2)

    assert _names(result) == ["c", "d"]
    assert pages.calls == [(0, 2), (2, 2)]
    assert result is not None and result["total"] == 2


def test_the_scan_stops_at_its_limit_and_estimates_the_total() -> None:
    drafts = [_doc(f"draft{i}", "DRAFT") for i in range(6)]
    pages = _Pages([*drafts, _doc("late")], total=7)

    result = collect_published_related_documents(
        pages, limit=1, page_size=2, scan_limit=4
    )

    # Four drafts seen, none published; the server counts 7, so 3 may still qualify.
    assert _names(result) == []
    assert result is not None and result["total"] == 3


def test_a_missing_later_page_leaves_the_total_an_estimate() -> None:
    first = [_doc("a"), _doc("b", "DRAFT")]

    def fetch(start: int, count: int) -> Optional[dict[str, Any]]:
        return {"total": 5, "documents": first} if start == 0 else None

    result = collect_published_related_documents(fetch, limit=10, page_size=2)

    assert _names(result) == ["a"]
    # Not read to the end: the server's 5 less the one unpublished document.
    assert result is not None and result["total"] == 4


def test_no_related_documents_for_the_type_is_none() -> None:
    assert collect_published_related_documents(lambda s, c: None) is None


def test_a_lifecycle_stage_overrides_the_publication_state() -> None:
    pages = _Pages(
        [
            _doc("hidden", "PUBLISHED", stage_urn="urn:li:lifecycleStage:archived"),
            _doc("shown", "DRAFT", stage_urn=_PUBLISHED_LIFECYCLE_STAGE_URN),
        ]
    )

    result = collect_published_related_documents(pages, limit=10, page_size=10)

    assert _names(result) == ["shown"]


def test_a_page_that_lost_a_hit_does_not_make_the_next_one_repeat_a_document() -> None:
    documents = [_doc(name) for name in "abcd"]

    def fetch(start: int, count: int) -> Optional[dict[str, Any]]:
        page = documents[start : start + count]
        if start == 0:
            # GMS dropped one hit between search and hydration, and still reports the
            # page it asked for.
            return {"start": 0, "count": count, "total": 4, "documents": page[:1]}
        return {"start": start, "count": len(page), "total": 4, "documents": page}

    result = collect_published_related_documents(fetch, limit=10, page_size=2)

    assert _names(result) == ["a", "c", "d"]


def test_documents_the_view_excludes_are_skipped_across_pages() -> None:
    pages = _Pages([_doc("x1"), _doc("x2"), _doc("x3"), _doc("keep")])

    result = collect_published_related_documents(
        pages,
        limit=1,
        page_size=2,
        outside_view=lambda urns: frozenset(u for u in urns if "x" in u),
    )

    assert _names(result) == ["keep"]
    assert result is not None and result["total"] == 1


def test_a_failed_later_page_keeps_what_was_collected_and_says_so() -> None:
    first = [_doc("a"), _doc("b")]

    def fetch(start: int, count: int) -> Optional[dict[str, Any]]:
        if start == 0:
            return {"start": 0, "count": 2, "total": 6, "documents": first}
        raise TimeoutError("timed out")

    result = collect_published_related_documents(fetch, limit=10, page_size=2)

    assert _names(result) == ["a", "b"]
    assert result is not None and result["scanIncomplete"] is True


def test_a_later_page_that_comes_back_empty_says_the_scan_is_incomplete() -> None:
    def fetch(start: int, count: int) -> Optional[dict[str, Any]]:
        if start == 0:
            return {"start": 0, "count": 2, "total": 6, "documents": [_doc("a")]}
        return None

    result = collect_published_related_documents(fetch, limit=10, page_size=2)

    assert _names(result) == ["a"]
    assert result is not None and result["scanIncomplete"] is True


def test_a_failed_first_page_is_an_error() -> None:
    def fetch(start: int, count: int) -> Optional[dict[str, Any]]:
        raise TimeoutError("timed out")

    with pytest.raises(TimeoutError):
        collect_published_related_documents(fetch)

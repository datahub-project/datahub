"""Documents outside the caller's View stay out of reads that bypass search, and a
related document is shown only while it is published."""

import copy
from typing import Any, Callable, Iterable, Optional, cast
from unittest.mock import MagicMock

import pytest
from fastmcp.exceptions import ToolError

from datahub_core_mcp_tools.gms_server_info import GmsServerInfo
from datahub_core_mcp_tools.graphql_helpers import with_datahub_client
from datahub_core_mcp_tools.read_backend import (
    JsonObject,
    ReadBackend,
    ReadBackendBinding,
)
from datahub_core_mcp_tools.related_documents import collect_published_related_documents
from datahub_core_mcp_tools.tool_context import ToolContext
from datahub_core_mcp_tools.tools.entities import get_entities
from datahub_core_mcp_tools.view_preference import CustomView, NoView
from datahub_core_mcp_tools.view_scope import documents_outside_view, urns_outside_view

VIEW = "urn:li:dataHubView:scoped"
IN_VIEW = "urn:li:document:in-view"
OUT_OF_VIEW = "urn:li:document:out-of-view"
DRAFT = "urn:li:document:draft"
TABLE = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.orders,PROD)"
GUIDE = "urn:li:document:guide"


def _related(urn: str, state: str = "PUBLISHED") -> JsonObject:
    return {
        "urn": urn,
        "type": "DOCUMENT",
        "info": {"title": urn, "status": {"state": state}},
    }


class ViewBackend:
    """Serves ``entities`` and ``related`` documents. Its View keeps only ``inside``;
    every search is recorded."""

    def __init__(
        self,
        inside: Iterable[str],
        entities: Optional[dict[str, JsonObject]] = None,
        related: Optional[list[JsonObject]] = None,
    ) -> None:
        self.inside = set(inside)
        self.entities = entities or {}
        self.related = related or []
        self.fail_checks = False
        # View membership searches only: get_entities also searches for the children
        # of a dataset, which test_logical_model.py covers.
        self.searches: list[JsonObject] = []

    def exists(self, urn: str) -> bool:
        return urn in self.entities

    def entity(self, urn: str, **_: object) -> Optional[JsonObject]:
        return copy.deepcopy(self.entities.get(urn))

    def related_documents(self, urn: str, start: int, count: int) -> JsonObject:
        page = self.related[start : start + count]
        return {
            "entity": {
                "relatedDocuments": {
                    "start": start,
                    "count": len(page),
                    "total": len(self.related),
                    "documents": cast(Any, copy.deepcopy(page)),
                }
            }
        }

    def search_entities(self, variables: JsonObject) -> JsonObject:
        filters = cast(list[Any], variables["orFilters"])
        if filters[0]["and"][0]["field"] != "urn":
            return {"total": 0, "searchResults": []}
        self.searches.append(variables)
        if self.fail_checks:
            raise RuntimeError("timed out")
        values = filters[0]["and"][0]["values"]
        return {
            "searchResults": [
                {"entity": {"urn": urn}} for urn in values if urn in self.inside
            ]
        }


def _scoped(backend: ViewBackend, view: object, *more: object):
    context = ToolContext([view, ReadBackendBinding(cast(ReadBackend, backend)), *more])
    return with_datahub_client(MagicMock(), tool_context=context)


def _excerpt(text: str, origin: str) -> JsonObject:
    return {
        "documentation": text,
        "attribution": {
            "sourceDetail": [
                {"key": "extracted", "value": "true"},
                {"key": "origin", "value": origin},
            ]
        },
    }


def _table_backend(inside: Iterable[str], related: list[JsonObject]) -> ViewBackend:
    table: JsonObject = {
        "urn": TABLE,
        "type": "DATASET",
        "name": "orders",
        "documentation": {
            "documentations": [
                _excerpt("in-view rule", IN_VIEW),
                _excerpt("out-of-view rule", OUT_OF_VIEW),
            ]
        },
    }
    return ViewBackend(inside, entities={TABLE: table}, related=related)


def test_view_excludes_documents_it_does_not_return() -> None:
    backend = ViewBackend(inside=[IN_VIEW])
    with _scoped(backend, CustomView(VIEW)):
        outside = documents_outside_view(
            [IN_VIEW, OUT_OF_VIEW, "urn:li:dataset:(urn:li:dataPlatform:x,t,PROD)"]
        )

    assert outside == {OUT_OF_VIEW}
    # One search, for the documents only, within the View, asking about the View alone.
    [search] = backend.searches
    filters = cast(list[Any], search["orFilters"])
    assert filters[0]["and"][0]["values"] == [IN_VIEW, OUT_OF_VIEW]
    assert search["viewUrn"] == VIEW
    assert search["types"] == ["DOCUMENT"]
    flags = cast(dict[str, Any], search["searchFlags"])
    assert flags["skipCache"] is True


def test_any_entity_type_can_be_checked() -> None:
    table = "urn:li:dataset:(urn:li:dataPlatform:x,in_view,PROD)"
    other = "urn:li:dataset:(urn:li:dataPlatform:x,outside,PROD)"
    backend = ViewBackend(inside=[table])
    with _scoped(backend, CustomView(VIEW)):
        assert urns_outside_view([table, other], entity_types=["DATASET"]) == {other}
        urns_outside_view([table])

    typed, untyped = backend.searches
    assert typed["types"] == ["DATASET"]
    # Without types GMS checks its default search types.
    assert "types" not in untyped


@pytest.mark.parametrize(
    "info, sent",
    [
        (None, False),
        (GmsServerInfo(version="v1.6.0", server_env="core"), False),
        (GmsServerInfo(version="v1.7.0", server_env="core"), True),
    ],
)
def test_hidden_lifecycle_stages_are_asked_for_only_where_gms_has_the_flag(
    info: Optional[GmsServerInfo], sent: bool
) -> None:
    backend = ViewBackend(inside=[])
    with _scoped(backend, CustomView(VIEW), *([info] if info else [])):
        documents_outside_view([IN_VIEW])

    flags = cast(dict[str, Any], backend.searches[0]["searchFlags"])
    assert ("includeHiddenLifecycleStages" in flags) == sent


def test_no_view_checks_nothing() -> None:
    backend = ViewBackend(inside=[])
    with _scoped(backend, NoView()):
        assert documents_outside_view([IN_VIEW, OUT_OF_VIEW]) == frozenset()
    assert backend.searches == []


def test_failed_check_fails_the_call() -> None:
    backend = _table_backend([IN_VIEW], [_related(IN_VIEW)])
    backend.fail_checks = True
    with _scoped(backend, CustomView(VIEW)):
        with pytest.raises(ToolError, match="timed out"):
            get_entities(TABLE, fields=["relatedDocuments"])
        # In a list too: the check is not one entity's error to report in place.
        with pytest.raises(ToolError, match="timed out"):
            get_entities([TABLE], fields=["relatedDocuments"])


def test_a_malformed_check_response_fails_the_call() -> None:
    # Read as "no matches", it would silently drop every document.
    backend = ViewBackend(inside=[IN_VIEW])
    backend.search_entities = lambda variables: {"total": 0}  # type: ignore[method-assign]
    with _scoped(backend, CustomView(VIEW)):
        with pytest.raises(ToolError, match="no result list"):
            documents_outside_view([IN_VIEW])


def test_get_entities_keeps_a_tables_documents_outside_the_view_out() -> None:
    backend = _table_backend([IN_VIEW], [_related(IN_VIEW), _related(OUT_OF_VIEW)])
    with _scoped(backend, CustomView(VIEW)):
        table = get_entities(TABLE, fields=["relatedDocuments", "description"])

    assert [doc["urn"] for doc in table["relatedDocuments"]["documents"]] == [IN_VIEW]
    assert table["relatedDocuments"]["total"] == 1
    assert [entry["text"] for entry in table["documentation"]] == ["in-view rule"]
    # Related documents and excerpt sources are checked together.
    assert len(backend.searches) == 1


def test_get_entities_returns_a_tables_documents_without_a_view() -> None:
    backend = _table_backend([], [_related(IN_VIEW), _related(OUT_OF_VIEW)])
    with _scoped(backend, NoView()):
        table = get_entities(TABLE, fields=["relatedDocuments", "description"])

    assert len(table["relatedDocuments"]["documents"]) == 2
    assert len(table["documentation"]) == 2
    assert backend.searches == []


def test_get_entities_drops_a_documents_links_outside_the_view() -> None:
    guide: JsonObject = {
        "urn": GUIDE,
        "type": "DOCUMENT",
        "info": {
            "title": "Guide",
            "relatedDocuments": [
                {"document": {"urn": IN_VIEW}},
                {"document": {"urn": OUT_OF_VIEW}},
            ],
            "parentDocument": {"document": {"urn": OUT_OF_VIEW}},
        },
    }
    backend = ViewBackend(inside=[GUIDE, IN_VIEW], entities={GUIDE: guide})
    with _scoped(backend, CustomView(VIEW)):
        document = get_entities(GUIDE)

    assert document["relatedDocuments"] == [IN_VIEW]
    assert "parentDocument" not in document


def test_get_entities_reads_a_document_named_by_urn_outside_the_view() -> None:
    entities: dict[str, JsonObject] = {
        urn: {"urn": urn, "type": "DOCUMENT", "info": {"title": "Guide"}}
        for urn in (IN_VIEW, OUT_OF_VIEW)
    }
    backend = ViewBackend(inside=[IN_VIEW], entities=entities)
    with _scoped(backend, CustomView(VIEW)):
        documents = get_entities([IN_VIEW, OUT_OF_VIEW])

    assert [doc["name"] for doc in documents] == ["Guide", "Guide"]
    # Neither document links to another, so nothing needed checking.
    assert backend.searches == []


def test_out_of_view_documents_cannot_crowd_an_in_view_one_off_the_page() -> None:
    crowd = [f"urn:li:document:outside-{i}" for i in range(25)]
    backend = _table_backend(
        [IN_VIEW], [*(_related(urn) for urn in crowd), _related(IN_VIEW)]
    )
    with _scoped(backend, CustomView(VIEW)):
        table = get_entities(TABLE, fields=["relatedDocuments"])

    assert [d["urn"] for d in table["relatedDocuments"]["documents"]] == [IN_VIEW]
    assert table["relatedDocuments"]["total"] == 1


def test_get_entities_drops_unpublished_related_documents() -> None:
    backend = _table_backend(
        [IN_VIEW, DRAFT], [_related(IN_VIEW), _related(DRAFT, state="UNPUBLISHED")]
    )
    with _scoped(backend, CustomView(VIEW)):
        table = get_entities(TABLE, fields=["relatedDocuments"])

    # The draft is in the View, and still not shown: publication is checked first.
    assert [doc["urn"] for doc in table["relatedDocuments"]["documents"]] == [IN_VIEW]
    assert table["relatedDocuments"]["total"] == 1
    assert "status" not in table["relatedDocuments"]["documents"][0].get("info", {})
    # The page's published document, then the excerpt source not yet checked.
    assert len(backend.searches) == 2
    for search in backend.searches:
        filters = cast(list[Any], search["orFilters"])
        assert DRAFT not in filters[0]["and"][0]["values"]


def _pages(documents: list[JsonObject]) -> Callable[[int, int], JsonObject]:
    def fetch(start: int, count: int) -> JsonObject:
        return {
            "start": start,
            "total": len(documents),
            "documents": cast(Any, documents[start : start + count]),
        }

    return fetch


def test_a_published_document_past_the_first_page_is_found() -> None:
    drafts = [_related(f"urn:li:document:draft-{i}", "UNPUBLISHED") for i in range(10)]
    live = _related("urn:li:document:live")

    related = collect_published_related_documents(_pages([*drafts, live]))

    assert related is not None
    assert [d["urn"] for d in related["documents"]] == ["urn:li:document:live"]
    assert related["total"] == 1


def test_related_documents_scan_is_capped() -> None:
    drafts = [_related(f"urn:li:document:draft-{i}", "UNPUBLISHED") for i in range(150)]
    live = _related("urn:li:document:live")
    fetched: list[int] = []
    pages = _pages([*drafts, live])

    def fetch(start: int, count: int) -> JsonObject:
        fetched.append(start)
        return pages(start, count)

    related = collect_published_related_documents(fetch)

    # 100 scanned, none published: the live one is past the cap, and the total says
    # documents remain unread.
    assert related is not None
    assert "documents" not in related
    assert max(fetched) < 100
    assert related["total"] == 51


def test_a_malformed_source_detail_entry_does_not_hide_the_origin_document() -> None:
    from datahub_core_mcp_tools.tools.entities import _origin_document

    document = "urn:li:document:runbook"
    entry = {
        "attribution": {
            "sourceDetail": [None, "text", {"key": "origin", "value": document}]
        }
    }

    assert _origin_document(entry) == document

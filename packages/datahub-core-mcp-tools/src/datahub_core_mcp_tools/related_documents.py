"""The published documents related to an asset, for get_entities.

``relatedDocuments`` also returns a caller's own unpublished documents, and those of
their groups. Agent reads show only published documents, whoever is calling.
"""

from typing import Any, Callable, Optional

from loguru import logger

from . import graphql_helpers

_PUBLISHED_LIFECYCLE_STAGE_URN = "urn:li:lifecycleStageType:PUBLISHED"

# get_entities shows one page and has no further-page argument. Keep walking until
# that page is full of published documents, or the related list ends.
_RELATED_DOCUMENT_LIMIT = 10
_RELATED_DOCUMENT_PAGE = 10
_RELATED_DOCUMENT_SCAN_LIMIT = 100


def _is_published_document(document: dict[str, Any]) -> bool:
    """The lifecycle stage decides when it is set (DataHub Cloud), and the document
    state otherwise."""
    status = document.get("status")
    stage = None
    if isinstance(status, dict):
        lifecycle = status.get("lifecycleStage")
        if isinstance(lifecycle, dict):
            stage = lifecycle.get("urn")
    if stage:
        return stage == _PUBLISHED_LIFECYCLE_STAGE_URN
    info = document.get("info")
    state = None
    if isinstance(info, dict):
        info_status = info.get("status")
        if isinstance(info_status, dict):
            state = info_status.get("state")
    return state == "PUBLISHED"


def _without_visibility_fields(document: dict[str, Any]) -> dict[str, Any]:
    kept = {key: value for key, value in document.items() if key != "status"}
    info = kept.get("info")
    if isinstance(info, dict):
        info = {key: value for key, value in info.items() if key != "status"}
        if info:
            kept["info"] = info
        else:
            kept.pop("info", None)
    return kept


def collect_published_related_documents(
    fetch_page: Callable[[int, int], Optional[dict[str, Any]]],
    *,
    limit: int = _RELATED_DOCUMENT_LIMIT,
    page_size: int = _RELATED_DOCUMENT_PAGE,
    scan_limit: int = _RELATED_DOCUMENT_SCAN_LIMIT,
    outside_view: Callable[[list[str]], frozenset[str]] = lambda urns: frozenset(),
) -> Optional[dict[str, Any]]:
    """Read related-document pages until `limit` published documents are in hand.

    `fetch_page(start, count)` returns one RelatedDocumentsResult, or None when
    this entity type has no related documents. Unpublished documents are skipped
    before the page is cut, so they cannot fill it; so are documents that
    `outside_view` (given each page's published URNs) says the View excludes, so a
    page of out-of-View documents cannot hide an in-View one behind it. The next page
    starts where the server says this one ended, which differs from the number of
    documents returned when GMS dropped hits between search and hydration. The returned total is the
    number of published documents when the list was read to the end, and otherwise
    the server total minus the documents left out so far.
    """
    published: list[dict[str, Any]] = []
    published_seen = 0
    unavailable = 0
    scanned = 0
    # Where the next page starts on the server. Not `scanned`: GMS can drop hits
    # between search and hydration and still report the page it asked for.
    offset = 0
    server_total: Optional[int] = None
    exhausted = False
    incomplete = False
    while len(published) < limit and scanned < scan_limit and offset < scan_limit:
        try:
            related = fetch_page(offset, page_size)
        except Exception as e:
            if offset == 0:
                raise
            # What earlier pages gave is already verified; keep it and say the scan
            # stopped early.
            logger.warning(f"Related documents scan stopped at offset {offset}: {e}")
            incomplete = True
            break
        if not isinstance(related, dict):
            if offset == 0:
                return None
            # The list was cut short, not read to the end, so the total stays an
            # estimate from the server's count, as when a later page fails.
            incomplete = True
            break
        documents = related.get("documents") or []
        if not isinstance(documents, list):
            documents = []
        raw_total = related.get("total")
        if isinstance(raw_total, int):
            server_total = raw_total
        start, count = related.get("start"), related.get("count")
        page_size_served = count if isinstance(count, int) else len(documents)
        next_offset = (
            start + count
            if isinstance(start, int) and isinstance(count, int)
            else offset + len(documents)
        )
        if next_offset <= offset:
            next_offset = offset + len(documents)
        if next_offset <= offset:
            exhausted = True
            break
        candidates = [
            document
            for document in documents
            if isinstance(document, dict) and _is_published_document(document)
        ]
        outside = outside_view(
            [d["urn"] for d in candidates if isinstance(d.get("urn"), str)]
        )
        for document in documents:
            scanned += 1
            if (
                isinstance(document, dict)
                and _is_published_document(document)
                and document.get("urn") not in outside
            ):
                published_seen += 1
                if len(published) < limit:
                    published.append(_without_visibility_fields(document))
            else:
                unavailable += 1
            if scanned >= scan_limit:
                break
        offset = next_offset
        if server_total is not None and offset >= server_total:
            exhausted = True
            break
        if server_total is None and page_size_served < page_size:
            exhausted = True
            break
    if exhausted:
        total = published_seen
    else:
        total = max(len(published), (server_total or 0) - unavailable)
    result: dict[str, Any] = {
        "start": 0,
        "count": len(published),
        "total": total,
        "documents": published,
    }
    if incomplete:
        result["scanIncomplete"] = True
    return graphql_helpers.clean_gql_response(result)

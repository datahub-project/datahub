"""The published documents related to an asset, for get_entities.

``relatedDocuments`` also returns a caller's own unpublished documents, and those of
their groups. Agent reads show only published documents, whoever is calling.
"""

from typing import Any, Callable, Optional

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
) -> Optional[dict[str, Any]]:
    """Read related-document pages until `limit` published documents are in hand.

    `fetch_page(start, count)` returns one RelatedDocumentsResult, or None when
    this entity type has no related documents. Unpublished documents are skipped
    before the page is cut, so they cannot fill it. The returned total is the
    number of published documents when the list was read to the end, and otherwise
    the server total minus the unpublished documents already seen.
    """
    published: list[dict[str, Any]] = []
    published_seen = 0
    unpublished = 0
    scanned = 0
    server_total: Optional[int] = None
    exhausted = False
    while len(published) < limit and scanned < scan_limit:
        related = fetch_page(scanned, page_size)
        if not isinstance(related, dict):
            if scanned == 0:
                return None
            exhausted = True
            break
        documents = related.get("documents") or []
        if not isinstance(documents, list):
            documents = []
        raw_total = related.get("total")
        if isinstance(raw_total, int):
            server_total = raw_total
        if not documents:
            exhausted = True
            break
        for document in documents:
            scanned += 1
            if isinstance(document, dict) and _is_published_document(document):
                published_seen += 1
                if len(published) < limit:
                    published.append(_without_visibility_fields(document))
            else:
                unpublished += 1
            if scanned >= scan_limit:
                break
        if server_total is not None and scanned >= server_total:
            exhausted = True
            break
        if server_total is None and len(documents) < page_size:
            exhausted = True
            break
    if exhausted:
        total = published_seen
    else:
        total = max(len(published), (server_total or 0) - unpublished)
    return graphql_helpers.clean_gql_response(
        {
            "start": 0,
            "count": len(published),
            "total": total,
            "documents": published,
        }
    )

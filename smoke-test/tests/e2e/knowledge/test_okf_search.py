import logging
import time
from typing import Any, Dict, List, Optional, Set, Tuple

import pytest

from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    DocumentStateClass,
    OkfBundleClass,
    OkfPropertiesClass,
)
from datahub.metadata.urns import DocumentUrn
from datahub.sdk.document import Document
from tests.e2e.utils import delete_urn, unique_suffix, with_test_retry
from utilities.domains import Domain

logger = logging.getLogger(__name__)
pytestmark = pytest.mark.domain(Domain.AI)

_SEARCH = """
    query SearchOkfDocuments($input: SearchAcrossEntitiesInput!) {
      searchAcrossEntities(input: $input) {
        searchResults { entity { urn } }
      }
    }
"""


def _search_document_urns(graph: DataHubGraph, query: str) -> List[str]:
    result = graph.execute_graphql(
        _SEARCH,
        variables={
            "input": {"types": ["DOCUMENT"], "query": query, "start": 0, "count": 10}
        },
    )
    return [
        hit["entity"]["urn"] for hit in result["searchAcrossEntities"]["searchResults"]
    ]


@with_test_retry()
def _assert_found(graph: DataHubGraph, query: str, document_urn: str) -> None:
    assert document_urn in _search_document_urns(graph, query)


def test_okf_description_is_full_text_searchable(graph_client: DataHubGraph) -> None:
    suffix = unique_suffix()
    document_urn = str(DocumentUrn(f"okf-search-{suffix}"))
    # The marker appears only in the OKF description, not in the title or text,
    # so a hit proves the description is indexed and queried by default.
    # Letters only: Search V3 splits letters from digits in a quoted query, which
    # then no longer matches the indexed word.
    marker = "zephyrledger" + suffix.translate(
        str.maketrans("0123456789", "ghijklmnop")
    )
    try:
        doc = Document.create_document(
            id=DocumentUrn(document_urn).id,
            title="Revenue guide",
            text="How revenue is counted.",
            status=DocumentStateClass.PUBLISHED,
            extra_aspects=[
                OkfPropertiesClass(
                    bundle=OkfBundleClass(
                        location="https://github.com/example-org/analytics",
                        rootPath=".",
                        okfVersion="0.2",
                    ),
                    conceptId="guides/revenue",
                    type="Guide",
                    description=f"Reconciles the {marker} quarterly close report",
                    raw="---\ntype: Guide\n---\n",
                )
            ],
        )
        for mcp in doc.as_mcps():
            graph_client.emit_mcp(mcp)

        _assert_found(graph_client, marker, document_urn)
        # Search V3 sends a quoted query to the exact template, which checks the
        # description only for a query of four or more words.
        _assert_found(graph_client, f'"{marker} quarterly close report"', document_urn)
    finally:
        try:
            delete_urn(graph_client, document_urn)
        except Exception:
            logger.warning("Cleanup failed for %s", document_urn, exc_info=True)


_SEARCH_DOCUMENTS = """
    query SearchOkfDocumentsWithFilters($input: SearchDocumentsInput!) {
      searchDocuments(input: $input) {
        documents { urn }
      }
    }
"""


def _search_documents(graph: DataHubGraph, okf_filters: Dict[str, Any]) -> Set[str]:
    result = graph.execute_graphql(
        _SEARCH_DOCUMENTS,
        variables={"input": {"query": "*", "start": 0, "count": 20, **okf_filters}},
    )
    return {doc["urn"] for doc in result["searchDocuments"]["documents"]}


@with_test_retry()
def _assert_search_documents(
    graph: DataHubGraph, okf_filters: Dict[str, Any], expected: Set[str]
) -> None:
    assert _search_documents(graph, okf_filters) == expected, okf_filters


def test_search_documents_okf_filters(graph_client: DataHubGraph) -> None:
    suffix = unique_suffix()
    # A bundle location of its own scopes every search to this test's documents.
    location = f"https://github.com/example-org/okf-filters-{suffix}"
    bundle = {"location": location}
    now_ms = int(time.time() * 1000)
    day_ms = 24 * 60 * 60 * 1000
    guide_urn = str(DocumentUrn(f"okf-filter-guide-{suffix}"))
    runbook_urn = str(DocumentUrn(f"okf-filter-runbook-{suffix}"))
    # Declares neither status nor staleAfter; OKF reads a missing status as stable.
    table_urn = str(DocumentUrn(f"okf-filter-table-{suffix}"))
    concepts: List[
        Tuple[str, str, Optional[str], str, Optional[str], Optional[int]]
    ] = [
        (guide_urn, "guides/revenue", "revenue-guide", "Guide", "stable", 30),
        (runbook_urn, "runbooks/churn", None, "Runbook", "draft", -2),
        (table_urn, "tables/orders", None, "Table", None, None),
    ]
    try:
        for urn, concept_id, declared_id, okf_type, status, stale_days in concepts:
            doc = Document.create_document(
                id=DocumentUrn(urn).id,
                title=concept_id,
                text="OKF filter test document.",
                status=DocumentStateClass.PUBLISHED,
                extra_aspects=[
                    OkfPropertiesClass(
                        bundle=OkfBundleClass(
                            location=location, rootPath=".", okfVersion="0.2"
                        ),
                        conceptId=concept_id,
                        declaredId=declared_id,
                        type=okf_type,
                        status=status,
                        staleAfter=None
                        if stale_days is None
                        else now_ms + stale_days * day_ms,
                        raw=f"---\ntype: {okf_type}\n---\n",
                    )
                ],
            )
            for mcp in doc.as_mcps():
                graph_client.emit_mcp(mcp)

        _assert_search_documents(
            graph_client, {"okfBundles": [bundle]}, {guide_urn, runbook_urn, table_urn}
        )
        _assert_search_documents(
            graph_client,
            {"okfBundles": [{"location": location, "rootPath": "docs"}]},
            set(),
        )
        # Type and status ignore case
        _assert_search_documents(
            graph_client, {"okfBundles": [bundle], "okfTypes": ["guide"]}, {guide_urn}
        )
        _assert_search_documents(
            graph_client,
            {"okfBundles": [bundle], "okfStatuses": ["DRAFT"]},
            {runbook_urn},
        )
        _assert_search_documents(
            graph_client,
            {"okfBundles": [bundle], "okfStatuses": ["stable"]},
            {guide_urn, table_urn},
        )
        # An OKF id is the concept id or the declared id
        _assert_search_documents(
            graph_client,
            {"okfBundles": [bundle], "okfIds": ["revenue-guide", "runbooks/churn"]},
            {guide_urn, runbook_urn},
        )
        _assert_search_documents(
            graph_client,
            {"okfBundles": [bundle], "okfStaleBefore": now_ms},
            {runbook_urn},
        )
        _assert_search_documents(
            graph_client,
            {"okfBundles": [bundle], "okfStaleOnOrAfter": now_ms},
            {guide_urn},
        )
    finally:
        for urn, *_ in concepts:
            try:
                delete_urn(graph_client, urn)
            except Exception:
                logger.warning("Cleanup failed for %s", urn, exc_info=True)

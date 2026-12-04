import logging
from typing import List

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


def _filter_document_urns(
    graph: DataHubGraph, extensions: List[str], condition: str = "EQUAL"
) -> List[str]:
    result = graph.execute_graphql(
        _SEARCH,
        variables={
            "input": {
                "types": ["DOCUMENT"],
                "query": "*",
                "start": 0,
                "count": 10,
                "orFilters": [
                    {
                        "and": [
                            {
                                "field": "okfExtensions",
                                "condition": condition,
                                "values": values,
                            }
                            for condition, values in [
                                (condition, extensions[:-1]),
                                ("EQUAL", extensions[-1:]),
                            ]
                        ]
                    }
                ],
            }
        },
    )
    return [
        hit["entity"]["urn"] for hit in result["searchAcrossEntities"]["searchResults"]
    ]


@with_test_retry()
def _assert_filtered(
    graph: DataHubGraph,
    extensions: List[str],
    document_urn: str,
    condition: str = "EQUAL",
) -> None:
    assert document_urn in _filter_document_urns(graph, extensions, condition)


def test_okf_extensions_are_filterable(graph_client: DataHubGraph) -> None:
    suffix = unique_suffix()
    document_urn = str(DocumentUrn(f"okf-extensions-{suffix}"))
    # Letters only, as in the description test above.
    marker = "quillmarsh" + suffix.translate(str.maketrans("0123456789", "ghijklmnop"))
    # The last filter value, x-run=<marker>, narrows every check to this document.
    run = f"x-run={marker}"
    try:
        doc = Document.create_document(
            id=DocumentUrn(document_urn).id,
            title="Close checklist",
            text="Steps for the month-end close.",
            status=DocumentStateClass.PUBLISHED,
            extra_aspects=[
                OkfPropertiesClass(
                    bundle=OkfBundleClass(
                        location="https://github.com/example-org/analytics",
                        rootPath=".",
                        okfVersion="0.3",
                    ),
                    conceptId="guides/close",
                    type="Guide",
                    extensions={
                        "x-domain": "finance",
                        "x-audience": "analysts, engineers",
                        "x-team.lead": "alice",
                        "x-run": marker,
                    },
                    raw=(
                        "---\ntype: Guide\nx-domain: finance\n"
                        "x-audience: [analysts, engineers]\n"
                        f"x-team: {{lead: alice}}\nx-run: {marker}\n---\n"
                    ),
                )
            ],
        )
        for mcp in doc.as_mcps():
            graph_client.emit_mcp(mcp)

        _assert_filtered(graph_client, ["x-domain=finance", run], document_urn)
        _assert_filtered(
            graph_client, ["x-audience=analysts, engineers", run], document_urn
        )
        _assert_filtered(graph_client, ["x-team.lead=alice", run], document_urn)
        # What the agent filter okf.domain = Finance sends: both spellings,
        # case-insensitively.
        _assert_filtered(
            graph_client,
            ["domain=Finance", "x-domain=Finance", run],
            document_urn,
            condition="IEQUAL",
        )
        # What okf.domain IS NOT NULL sends.
        _assert_filtered(
            graph_client,
            ["domain=", "x-domain=", run],
            document_urn,
            condition="START_WITH",
        )
        assert document_urn not in _filter_document_urns(
            graph_client, ["x-domain=marketing", run]
        )
        assert document_urn not in _filter_document_urns(
            graph_client, ["x-owner=", run], condition="START_WITH"
        )
        # Extension values are also matched by full-text search.
        _assert_found(graph_client, marker, document_urn)
    finally:
        try:
            delete_urn(graph_client, document_urn)
        except Exception:
            logger.warning("Cleanup failed for %s", document_urn, exc_info=True)

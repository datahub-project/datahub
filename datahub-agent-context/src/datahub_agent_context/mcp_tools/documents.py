"""Document tools for DataHub MCP server."""

import logging
import pathlib
import textwrap
from typing import Any, Dict, List, Literal, Optional

import re2  # type: ignore[import-untyped]

from datahub.ingestion.graph.client import DataHubGraph
from datahub.sdk.search_client import compile_filters
from datahub.utilities.perf_timer import PerfTimer
from datahub_agent_context.context import get_graph
from datahub_agent_context.mcp_tools.base import (
    clean_gql_response,
    execute_graphql,
    resolve_default_view,
)
from datahub_agent_context.mcp_tools.helpers import cap_okf_frontmatter
from datahub_agent_context.mcp_tools.search_filter_parser import (
    FILTER_DOCS,
    parse_filter_string,
)

# Load GraphQL queries at module level
document_search_gql = (
    pathlib.Path(__file__).parent / "gql/document_search.gql"
).read_text()
document_semantic_search_gql = (
    pathlib.Path(__file__).parent / "gql/document_semantic_search.gql"
).read_text()
read_documents_gql = (
    pathlib.Path(__file__).parent / "gql/read_documents.gql"
).read_text()

logger = logging.getLogger(__name__)


def _annotate_search_type(results: Dict[str, Any], search_type: str) -> Dict[str, Any]:
    """Add searchType field to all results."""
    for result in results.get("searchResults", []):
        result["searchType"] = search_type
    return results


def _build_urn_lookup(results: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Build URN lookup map from search results."""
    urn_map: Dict[str, Dict[str, Any]] = {}
    for result in results:
        entity = result.get("entity", {})
        urn = entity.get("urn")
        if urn:
            urn_map[urn] = result
    return urn_map


def _add_top_results(
    merged_results: List[Dict[str, Any]],
    seen_urns: set,
    keyword_results: List[Dict[str, Any]],
    semantic_results: List[Dict[str, Any]],
    both_urns: set,
) -> None:
    """Add top keyword and semantic results to merged list."""
    # Position 1: Top keyword result (exact match priority)
    if keyword_results:
        top_keyword = keyword_results[0].copy()
        urn = top_keyword.get("entity", {}).get("urn")
        if urn:
            top_keyword["searchType"] = "both" if urn in both_urns else "keyword"
            merged_results.append(top_keyword)
            seen_urns.add(urn)

    # Position 2: Top semantic result (if not already added)
    if semantic_results:
        top_semantic = semantic_results[0].copy()
        urn = top_semantic.get("entity", {}).get("urn")
        if urn and urn not in seen_urns:
            top_semantic["searchType"] = "both" if urn in both_urns else "semantic"
            merged_results.append(top_semantic)
            seen_urns.add(urn)


def _interleave_remaining_results(
    merged_results: List[Dict[str, Any]],
    seen_urns: set,
    keyword_remaining: List[Dict[str, Any]],
    semantic_remaining: List[Dict[str, Any]],
    both_urns: set,
) -> None:
    """Interleave remaining keyword and semantic results."""
    ki, si = 0, 0
    while ki < len(keyword_remaining) or si < len(semantic_remaining):
        # Alternate between keyword and semantic
        if ki < len(keyword_remaining):
            result = keyword_remaining[ki].copy()
            urn = result.get("entity", {}).get("urn")
            if urn and urn not in seen_urns:
                result["searchType"] = "both" if urn in both_urns else "keyword"
                merged_results.append(result)
                seen_urns.add(urn)
            ki += 1

        if si < len(semantic_remaining):
            result = semantic_remaining[si].copy()
            urn = result.get("entity", {}).get("urn")
            if urn and urn not in seen_urns:
                result["searchType"] = "both" if urn in both_urns else "semantic"
                merged_results.append(result)
                seen_urns.add(urn)
            si += 1


def _merge_search_results(
    keyword_results: Optional[Dict[str, Any]],
    semantic_results: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Merge keyword and semantic search results with deduplication and ranking.

    Merge strategy:
    1. If semantic search returned empty results (but keyword has results), log warning
       and return keyword results only (empty semantic is suspicious)
    2. Position 1: Top keyword result (exact match priority)
    3. Position 2: Top semantic result (if score >= threshold)
    4. Position 3-N: Interleave remaining by score, deduplicated
    5. Results appearing in both searches get searchType="both"

    Args:
        keyword_results: Results from keyword search (may be None if search failed)
        semantic_results: Results from semantic search (may be None if unavailable)

    Returns:
        Merged results with searchType field on each result
    """
    # Handle edge cases
    if not keyword_results and not semantic_results:
        return {"searchResults": [], "total": 0, "count": 0}

    if not semantic_results:
        if keyword_results:
            _annotate_search_type(keyword_results, "keyword")
        return keyword_results or {"searchResults": [], "total": 0, "count": 0}

    if not keyword_results:
        return _annotate_search_type(semantic_results, "semantic")

    keyword_search_results = keyword_results.get("searchResults", [])
    semantic_search_results = semantic_results.get("searchResults", [])

    # Check for suspicious empty semantic results
    if not semantic_search_results and keyword_search_results:
        logger.warning(
            "Semantic search returned 0 results while keyword search found %d results. "
            "This may indicate an issue with semantic search indexing.",
            len(keyword_search_results),
        )
        return _annotate_search_type(keyword_results, "keyword")

    # Build URN lookups for deduplication
    keyword_urns = _build_urn_lookup(keyword_search_results)
    semantic_urns = _build_urn_lookup(semantic_search_results)
    both_urns = set(keyword_urns.keys()) & set(semantic_urns.keys())

    # Merge results with interleaving strategy
    merged_results: List[Dict[str, Any]] = []
    seen_urns: set = set()

    # Add top results from both searches
    _add_top_results(
        merged_results,
        seen_urns,
        keyword_search_results,
        semantic_search_results,
        both_urns,
    )

    # Get remaining results (excluding already-added top results)
    keyword_remaining = [
        r
        for r in keyword_search_results[1:]
        if r.get("entity", {}).get("urn") not in seen_urns
    ]
    semantic_remaining = [
        r
        for r in semantic_search_results[1:]
        if r.get("entity", {}).get("urn") not in seen_urns
    ]

    # Interleave remaining results
    _interleave_remaining_results(
        merged_results, seen_urns, keyword_remaining, semantic_remaining, both_urns
    )

    # Build merged response, preserving facets from keyword search
    merged_response: Dict[str, Any] = {
        "searchResults": merged_results,
        "total": len(merged_results),
        "count": len(merged_results),
    }

    # Include facets from keyword search (more reliable for filtering)
    if "facets" in keyword_results:
        merged_response["facets"] = keyword_results["facets"]

    # Preserve start/offset if present
    if "start" in keyword_results:
        merged_response["start"] = keyword_results["start"]

    return merged_response


# Maximum number of results to fetch for hybrid search before applying offset
# This ensures consistent merge behavior across pagination
MAX_HYBRID_FETCH_RESULTS = 100


def _hybrid_search_documents(
    graph: DataHubGraph,
    keyword_query: str,
    semantic_query: str,
    filter: Optional[str] = None,
    num_results: int = 10,
    offset: int = 0,
) -> dict:
    """Execute keyword and semantic searches in parallel and merge results.

    This function runs both searches concurrently for better performance,
    then merges the results using _merge_search_results().

    Pagination strategy: To ensure consistent merge behavior, we fetch up to
    (offset + num_results) results from both searches (capped at MAX_HYBRID_FETCH_RESULTS),
    merge them, then apply the offset to the final merged results.

    If semantic search fails (e.g., on older DataHub deployments), it gracefully
    falls back to keyword-only results.

    Args:
        keyword_query: Query for keyword search
        semantic_query: Query for semantic search
        filter: Optional SQL-like filter string
        num_results: Number of results per page (max: 50)
        offset: Starting position for pagination

    Returns:
        Merged search results with searchType field on each result
    """

    keyword_results: Optional[Dict[str, Any]] = None
    semantic_results: Optional[Dict[str, Any]] = None

    # Calculate how many results to fetch from each search
    # We need enough to cover offset + num_results after deduplication
    fetch_count = min(offset + num_results, MAX_HYBRID_FETCH_RESULTS)
    hit_fetch_limit = (offset + num_results) > MAX_HYBRID_FETCH_RESULTS

    def run_keyword_search() -> Dict[str, Any]:
        return _search_documents_impl(
            graph=graph,
            query=keyword_query,
            search_strategy="keyword",
            filter=filter,
            num_results=fetch_count,
            offset=0,  # Always fetch from beginning for consistent merge
            shape_okf=False,
        )

    def run_semantic_search() -> Optional[Dict[str, Any]]:
        try:
            return _search_documents_impl(
                graph=graph,
                query=semantic_query,
                search_strategy="semantic",
                filter=filter,
                num_results=fetch_count,
                offset=0,
                shape_okf=False,
            )
        except Exception as e:
            # Semantic search may not be available on older DataHub deployments
            logger.warning(
                "Semantic search not available, falling back to keyword-only: %s",
                e,
                exc_info=True,
            )
            return None

    # Run both searches sequentially
    keyword_results = run_keyword_search()
    semantic_results = run_semantic_search()

    # Merge all results
    merged = _merge_search_results(keyword_results, semantic_results)

    # Apply pagination to merged results
    all_results = merged.get("searchResults", [])
    total_merged = len(all_results)

    # Slice to get the requested page
    paginated_results = all_results[offset : offset + num_results]

    # Build final response
    merged["searchResults"] = paginated_results
    merged["start"] = offset
    merged["count"] = len(paginated_results)
    merged["total"] = total_merged

    # Add metadata if we hit the fetch limit
    if hit_fetch_limit:
        merged["_hybridSearchLimitReached"] = True
        merged["_hybridSearchMaxResults"] = MAX_HYBRID_FETCH_RESULTS
        logger.info(
            "Hybrid search pagination limit reached: requested offset=%d + num_results=%d "
            "exceeds max fetch of %d results",
            offset,
            num_results,
            MAX_HYBRID_FETCH_RESULTS,
        )

    # Clean the merged response
    # Shape frontmatter after the final cleanup: parsing it any earlier would
    # let this cleanup strip nulls and empty values inside it.
    return cap_okf_frontmatter(clean_gql_response(merged))


def search_documents(
    query: str = "*",
    semantic_query: Optional[str] = None,
    filter: Optional[str] = None,
    num_results: int = 10,
    offset: int = 0,
) -> dict:
    """Search for documents stored in the customer's DataHub deployment.

    These are the organization's own documents (runbooks, FAQs, knowledge articles)
    ingested from sources like Notion, Confluence, etc. - not DataHub documentation.

    Returns document metadata WITHOUT content to keep responses concise.
    Use get_entities() with a document URN to retrieve full content when needed.

    OKF DOCUMENTS:
    Documents ingested with OKF (Open Knowledge Format) frontmatter carry an
    okfProperties object: type, status, conceptId, declaredId, description,
    staleAfter (epoch ms), bundle {{location, rootPath, okfVersion}} and the parsed
    frontmatter (left out, with frontmatterOmitted saying so, when it is large).
    Other documents have no okfProperties.
    - Filter on them with okf_type, okf_status, okf_bundle, okf_bundle_root and
      okf_id (all case-insensitive), e.g.
      filter="okf_type = guide AND okf_status = stable".
    - okf_id matches the concept id (bundle-relative path without .md, e.g.
      guides/mau) or the frontmatter id (e.g. guide:mau). Ids are scoped to a
      bundle, and one repository can hold several bundles: pin one with both
      okf_bundle (repository URL) and okf_bundle_root (root path in it, `.` for
      the repository root), e.g. filter="okf_id = guides/mau AND
      okf_bundle = 'https://github.com/org/repo' AND okf_bundle_root = context".
    - A document with no status is stable (the OKF default), so
      okf_status = stable also matches OKF documents that declare no status;
      their okfProperties have no status field.
    - okf_stale_after takes epoch-ms comparisons: okf_stale_after < 1767225600000.
      okf_stale_after IS NULL does not mean "never stale": it also matches
      documents whose stale_after value could not be read.
    - okf.<key> filters on any other top-level frontmatter key (an OKF
      extension, as seen in the frontmatter), e.g. filter="okf.domain = finance".
      okf.domain and okf.x-domain both match the key written either way (OKF
      0.3 prefixes custom keys with x-). It matches the whole value,
      case-insensitively; a list is joined with ", " (okf.audience = "analysts,
      engineers"), and nested keys use dots (okf.x-team.lead = alice).
      okf.<key> IS NOT NULL finds documents that declare the key. Needs a
      server that indexes OKF extensions; older servers match nothing.
    - The query also finds documents by OKF id: query="guide:mau" (on servers
      with Search V3, which indexes OKF ids).
    - `type` filters on the ENTITY type, which is always document here, so
      `type = guide` matches nothing: use subtype or okf_type.

    HYBRID SEARCH (recommended for natural language queries):
    When both query and semantic_query are provided, runs keyword and semantic
    searches in parallel and merges results intelligently:
    - Results are deduplicated by URN
    - Top keyword result appears first (exact match priority)
    - Each result includes searchType: "keyword", "semantic", or "both"
    - Results appearing in both searches are high-confidence matches

    Example: search_documents(
        query="kubernetes deployment",
        semantic_query="how do I deploy applications to kubernetes cluster"
    )

    KEYWORD SEARCH (query parameter):
    - Full-text search with boolean logic
    - Use /q prefix for structured queries
    - Best for: exact terms, known keywords, specific phrases
    - Examples:
      • /q deployment guide → documents containing both terms
      • /q kubernetes OR k8s → documents with either term
      • /q "production deployment" → exact phrase match

    SEMANTIC SEARCH (semantic_query parameter):
    - Uses AI embeddings to find conceptually related documents
    - Best for: natural language questions, finding related topics
    - Only use when the query expresses intent/meaning, not for keyword lookups
    - Example: "how to deploy" finds deployment guides, CI/CD docs, release runbooks

    {FILTER_DOCS}

    PAGINATION:
    - num_results: Number of results per page (max: 50)
    - offset: Starting position (default: 0)

    FACET DISCOVERY:
    - Set num_results=0 to get ONLY facets (no results)
    - Useful for discovering what platforms, domains exist

    EXAMPLE WORKFLOWS:

    1. Hybrid search for deployment docs:
       search_documents(
           query="kubernetes deployment",
           semantic_query="how to deploy applications to production"
       )

    2. Keyword-only search filtered by platform:
       search_documents(query="deployment", filter="platform = notion")

    3. Discover document sources:
       search_documents(num_results=0)
       → Examine facets to see available platforms, domains

    4. Find engineering team's critical docs:
       search_documents(filter="domain = urn:li:domain:engineering AND tag = urn:li:tag:critical")

    5. Find all runbooks from Notion or Confluence:
       search_documents(filter="subtype = Runbook AND platform IN (notion, confluence)")

    6. Find stable OKF guides:
       search_documents(filter="okf_type = guide AND okf_status = stable")

    7. Find OKF documents by a custom frontmatter key:
       search_documents(filter="okf.x-domain = finance AND okf_type = guide")

    Args:
        query: Search query string
        semantic_query: Optional natural language query for semantic search
        filter: Optional SQL-like filter string
        num_results: Number of results to return (max 50)
        offset: Starting position for pagination

    Returns:
        Dictionary with search results and facets

    Example:
        from datahub_agent_context.context import DataHubContext

        with DataHubContext(client.graph):
            result = search_documents(query="deployment")
    """
    graph = get_graph()
    with PerfTimer() as timer:
        # If semantic_query is provided, run hybrid search
        if semantic_query:
            result = _hybrid_search_documents(
                graph=graph,
                keyword_query=query,
                semantic_query=semantic_query,
                filter=filter,
                num_results=num_results,
                offset=offset,
            )
            logger.debug(
                "Hybrid document search completed in %.3fs (keyword=%r, semantic=%r, results=%d)",
                timer.elapsed_seconds(),
                query,
                semantic_query,
                len(result.get("searchResults", [])),
            )

            return result

        # Otherwise, run keyword-only search
        result = _search_documents_impl(
            graph=graph,
            query=query,
            search_strategy="keyword",
            filter=filter,
            num_results=num_results,
            offset=offset,
        )
        logger.debug(
            "Keyword document search completed in %.3fs (query=%r, results=%d)",
            timer.elapsed_seconds(),
            query,
            len(result.get("searchResults", [])),
        )

    return result


search_documents.__doc__ = (search_documents.__doc__ or "").format(
    FILTER_DOCS=textwrap.indent(FILTER_DOCS, "    ")
)


def _search_documents_impl(
    graph,
    query: str = "*",
    search_strategy: Optional[Literal["semantic", "keyword"]] = None,
    filter: Optional[str] = None,
    num_results: int = 10,
    offset: int = 0,
    shape_okf: bool = True,
) -> dict:
    """Internal implementation for document search with keyword or semantic strategy.

    ``shape_okf=False`` leaves OKF frontmatter as the raw JSON string, for callers
    that clean the response again (see :func:`cap_okf_frontmatter`).
    """
    # Cap num_results at 50
    num_results = min(num_results, 50)

    # Parse SQL-like filter string and compile to orFilters
    # entity_types is discarded — the GQL queries already hardcode types: [DOCUMENT]
    parsed_filter = parse_filter_string(filter.strip()) if filter else None
    _, or_filters = compile_filters(parsed_filter)

    # Fetch and apply default view: user personal first, then org global
    view_urn = resolve_default_view(graph)

    # Choose search strategy
    if search_strategy == "semantic":
        gql_query = document_semantic_search_gql
        operation_name = "documentSemanticSearch"
        response_key = "semanticSearchAcrossEntities"
        variables: Dict[str, Any] = {
            "query": query,
            "orFilters": or_filters,
            "count": max(num_results, 1),
            "viewUrn": view_urn,
        }
    else:
        # Default: keyword search
        gql_query = document_search_gql
        operation_name = "documentSearch"
        response_key = "searchAcrossEntities"
        variables = {
            "query": query,
            "orFilters": or_filters,
            "count": max(num_results, 1),
            "start": offset,
            "viewUrn": view_urn,
        }

    response = execute_graphql(
        graph,
        query=gql_query,
        variables=variables,
        operation_name=operation_name,
    )[response_key]

    if num_results == 0 and isinstance(response, dict):
        # Support num_results=0 for facet-only queries
        response.pop("searchResults", None)
        response.pop("count", None)

    cleaned = clean_gql_response(response)
    return cap_okf_frontmatter(cleaned) if shape_okf else cleaned


def grep_documents(
    urns: List[str],
    pattern: str,
    context_chars: int = 200,
    max_matches_per_doc: int = 5,
    start_offset: int = 0,
) -> dict:
    """Search within document content using regex patterns.

    Similar to ripgrep/grep - finds matching excerpts within documents.
    Use search_documents() first to find relevant document URNs, then use this
    tool to search within their content.

    PATTERN SYNTAX (RE2 regex):
    - Simple text: "deploy" matches the word deploy
    - Case insensitive: "(?i)deploy" matches Deploy, DEPLOY, deploy
    - Word boundaries: r"\\bword\\b" matches whole word only
    - Alternatives: "deploy|release" matches either term
    - Wildcards: "deploy.*prod" matches deploy followed by prod
    - Character classes: "[Dd]eploy" matches Deploy or deploy

    PARAMETERS:

    urns: List of document URNs to search within
    - Get these from search_documents() results
    - Example: ["urn:li:document:doc1", "urn:li:document:doc2"]

    pattern: Regex pattern to search for
    - Examples: "kubernetes", "(?i)deploy.*production", "error|warning"
    - Use ".*" to get raw content (for continuing after truncation)

    context_chars: Characters to show before/after each match (default: 200)
    - Higher values show more surrounding context
    - When reading raw content (pattern=".*"), use higher values (e.g., 8000)

    max_matches_per_doc: Maximum matches to return per document (default: 5)
    - Limits output size for documents with many matches

    start_offset: Character offset to start searching from (default: 0)
    - Use this to continue reading after get_entities() truncation
    - When get_entities() returns _truncatedAtChar=8000, use start_offset=8000
      to continue reading from where it left off

    EXAMPLE WORKFLOWS:

    1. Find deployment instructions:
       docs = search_documents(query="deployment", filter="subtype = Runbook")
       urns = [r["entity"]["urn"] for r in docs["searchResults"]]
       grep_documents(urns, pattern="kubectl apply", context_chars=300)

    2. Find all error handling sections (case insensitive):
       grep_documents(urns, pattern="(?i)error|exception|failure")

    3. Find specific configuration values:
       grep_documents(urns, pattern=r"timeout.*=.*\\d+")

    4. Continue reading after truncation (when get_entities returns _truncatedAtChar):
       # After get_entities() shows: _truncatedAtChar=8000, _originalLengthChars=15000
       grep_documents(urns=[doc_urn], pattern=".*", context_chars=8000, start_offset=8000)
       # Returns content from char 8000 onwards

    RETURNS:
    - results: List of documents with matches, each containing:
      - urn: Document URN
      - title: Document title
      - matches: List of excerpts with position info (positions are absolute)
      - total_matches: Total matches found (may exceed max_matches_per_doc)
      - content_length: Total length of document content (when start_offset is used)
    - total_matches: Total matches across all documents
    - documents_with_matches: Number of documents containing matches

    Args:
        urns: List of document URNs to search within
        pattern: Regex pattern to search for
        context_chars: Characters to show before/after each match
        max_matches_per_doc: Maximum matches to return per document
        start_offset: Character offset to start searching from

    Returns:
        Dictionary with search results

    Example:
        from datahub_agent_context.context import DataHubContext

        with DataHubContext(client.graph):
            result = grep_documents(urns=["urn:li:document:doc1"], pattern="kubernetes")
    """
    graph = get_graph()
    if not urns:
        return {
            "results": [],
            "total_matches": 0,
            "documents_with_matches": 0,
        }

    # Fetch document content via GraphQL
    response = execute_graphql(
        graph,
        query=read_documents_gql,
        variables={"urns": urns},
        operation_name="documentContent",
    )

    entities = response.get("entities", [])

    # Compile regex pattern using RE2 (safe against ReDoS attacks)
    # RE2 guarantees linear-time matching, preventing pathological backtracking
    try:
        regex = re2.compile(pattern)
    except re2.error as e:
        return {
            "error": f"Invalid regex pattern: {e}",
            "results": [],
            "total_matches": 0,
            "documents_with_matches": 0,
        }

    results = []
    total_matches = 0
    documents_with_matches = 0

    for entity in entities:
        if not entity:
            continue

        urn = entity.get("urn", "")
        info = entity.get("info", {})
        title = info.get("title", "Untitled")
        contents = info.get("contents", {})
        text = contents.get("text", "") if contents else ""

        if not text:
            continue

        # Store original length before applying offset
        full_content_length = len(text)

        # Apply start_offset - skip first N characters
        if start_offset > 0:
            if start_offset >= len(text):
                # Offset is beyond document length, skip this document
                continue
            text = text[start_offset:]

        # Iterate through matches - only store excerpts for first max_matches_per_doc,
        # but count all matches without keeping them in memory
        excerpts: List[Dict[str, Any]] = []
        doc_total_matches = 0

        for match in regex.finditer(text):
            doc_total_matches += 1

            # Only extract excerpts for first max_matches_per_doc matches
            if len(excerpts) < max_matches_per_doc:
                start_pos = max(0, match.start() - context_chars)
                end_pos = min(len(text), match.end() + context_chars)

                # Extract excerpt
                excerpt = text[start_pos:end_pos]

                # Add ellipsis if truncated
                if start_pos > 0:
                    excerpt = "..." + excerpt
                if end_pos < len(text):
                    excerpt = excerpt + "..."

                # Report absolute position (accounting for start_offset)
                absolute_position = match.start() + start_offset

                excerpts.append(
                    {
                        "excerpt": excerpt,
                        "position": absolute_position,
                    }
                )

        if doc_total_matches == 0:
            continue

        documents_with_matches += 1
        total_matches += doc_total_matches

        result_entry: Dict[str, Any] = {
            "urn": urn,
            "title": title,
            "matches": excerpts,
            "total_matches": doc_total_matches,
        }

        # Include content_length when using start_offset to help with pagination
        if start_offset > 0:
            result_entry["content_length"] = full_content_length

        results.append(result_entry)

    return {
        "results": results,
        "total_matches": total_matches,
        "documents_with_matches": documents_with_matches,
    }

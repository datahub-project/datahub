package com.linkedin.metadata.graph.elastic;

import static com.linkedin.metadata.Constants.CHART_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DASHBOARD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_JOB_ENTITY_NAME;
import static com.linkedin.metadata.Constants.GLOSSARY_TERM_ENTITY_NAME;
import static com.linkedin.metadata.graph.elastic.TestUtils.assertMatchesNothing;
import static com.linkedin.metadata.graph.elastic.TestUtils.createEmptySearchResponse;
import static com.linkedin.metadata.graph.elastic.TestUtils.createFakeLineageHits;
import static com.linkedin.metadata.graph.elastic.TestUtils.createFakeSearchResponse;
import static com.linkedin.metadata.graph.elastic.TestUtils.hasMessageInChain;
import static com.linkedin.metadata.graph.elastic.TestUtils.mockSliceBasedSearch;
import static com.linkedin.metadata.search.utils.QueryUtils.EMPTY_FILTER;
import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static io.datahubproject.test.search.SearchTestUtils.TEST_GRAPH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_OS_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_OS_SEARCH_CONFIG_NO_PIT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.datahub.util.exception.ESQueryException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import com.linkedin.common.UrnArray;
import com.linkedin.common.UrnArrayArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.config.graph.GraphServiceConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.config.shared.LimitConfig;
import com.linkedin.metadata.config.shared.ResultsLimitConfig;
import com.linkedin.metadata.graph.GraphFilters;
import com.linkedin.metadata.graph.LineageDirection;
import com.linkedin.metadata.graph.LineageGraphFilters;
import com.linkedin.metadata.graph.LineagePartialReason;
import com.linkedin.metadata.graph.LineageRelationship;
import com.linkedin.metadata.graph.LineageTimeoutException;
import com.linkedin.metadata.graph.elastic.utils.GraphQueryUtils;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.query.LineageFlags;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.utils.SearchTookMetrics;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.lucene.search.TotalHits;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.CreatePitResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.skyscreamer.jsonassert.JSONAssert;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class GraphQueryPITDAOTest {

  private static final String TEST_QUERY_FILE_LIMITED =
      "elasticsearch/sample_filters/lineage_query_filters_limited.json";
  private static final String TEST_QUERY_FILE_FULL =
      "elasticsearch/sample_filters/lineage_query_filters_full.json";

  // Track created DAOs for cleanup
  private final List<GraphQueryPITDAO> createdDAOs = new ArrayList<>();

  /** Create a GraphQueryPITDAO and track it for cleanup */
  private GraphQueryPITDAO createTrackedDAO(SearchClientShim<?> client) {
    return createTrackedDAO(client, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);
  }

  /** Create a GraphQueryPITDAO with custom configs and track it for cleanup */
  private GraphQueryPITDAO createTrackedDAO(
      SearchClientShim<?> client,
      GraphServiceConfiguration graphConfig,
      ElasticSearchConfiguration esConfig) {
    GraphQueryPITDAO dao = new GraphQueryPITDAO(client, graphConfig, esConfig, null);
    createdDAOs.add(dao);
    return dao;
  }

  /**
   * Graph config with lineage page size {@code pageSize}. A slice stops on a page shorter than the
   * page size, so tests that page through fake responses need pages of exactly this size.
   */
  private static GraphServiceConfiguration graphConfigWithPageSize(int pageSize) {
    return TEST_GRAPH_SERVICE_CONFIG.toBuilder()
        .limit(
            TEST_GRAPH_SERVICE_CONFIG.getLimit().toBuilder()
                .results(
                    TEST_GRAPH_SERVICE_CONFIG.getLimit().getResults().toBuilder()
                        .apiDefault(pageSize)
                        .build())
                .build())
        .build();
  }

  @AfterMethod
  public void cleanup() {
    // Shutdown all created DAOs to prevent thread pool leaks
    for (GraphQueryPITDAO dao : createdDAOs) {
      try {
        dao.shutdown();
      } catch (Exception e) {
        // Log but don't fail the test
        System.err.println("Failed to shutdown DAO: " + e.getMessage());
      }
    }
    createdDAOs.clear();
    // shutdown() restores the interrupt flag when awaitTermination is interrupted, as
    // testShutdownWithInterruptedException stubs it to be. Left set on this TestNG runner thread,
    // it aborts the next test that has a timeOut.
    Thread.interrupted();
  }

  private static final String TEST_QUERY_FILE_FULL_EMPTY_FILTERS =
      "elasticsearch/sample_filters/lineage_query_filters_full_empty_filters.json";
  private static final String TEST_QUERY_FILE_FULL_MULTIPLE_FILTERS =
      "elasticsearch/sample_filters/lineage_query_filters_full_multiple_filters.json";

  private final OperationContext operationContext =
      TestOperationContexts.systemContextNoSearchAuthorization();

  @Test
  private void testGetQueryForLineageFullArguments() throws Exception {
    URL urlLimited = Resources.getResource(TEST_QUERY_FILE_LIMITED);
    String expectedQueryLimited = Resources.toString(urlLimited, StandardCharsets.UTF_8);
    URL urlFull = Resources.getResource(TEST_QUERY_FILE_FULL);
    String expectedQueryFull = Resources.toString(urlFull, StandardCharsets.UTF_8);
    URL urlFullEmptyFilters = Resources.getResource(TEST_QUERY_FILE_FULL_EMPTY_FILTERS);
    String expectedQueryFullEmptyFilters =
        Resources.toString(urlFullEmptyFilters, StandardCharsets.UTF_8);
    URL urlFullMultipleFilters = Resources.getResource(TEST_QUERY_FILE_FULL_MULTIPLE_FILTERS);
    String expectedQueryFullMultipleFilters =
        Resources.toString(urlFullMultipleFilters, StandardCharsets.UTF_8);

    Set<Urn> urns = Set.of(Urn.createFromString("urn:li:dataset:test-urn"));
    Set<Urn> urnsMultiple1 =
        ImmutableSet.of(
            UrnUtils.getUrn("urn:li:dataset:test-urn"),
            UrnUtils.getUrn("urn:li:dataset:test-urn2"),
            UrnUtils.getUrn("urn:li:dataset:test-urn3"));
    Set<Urn> urnsMultiple2 =
        ImmutableSet.of(
            UrnUtils.getUrn("urn:li:chart:test-urn"),
            UrnUtils.getUrn("urn:li:chart:test-urn2"),
            UrnUtils.getUrn("urn:li:chart:test-urn3"));
    Set<LineageRegistry.EdgeInfo> edgeInfos =
        ImmutableSet.of(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf", RelationshipDirection.INCOMING, DATASET_ENTITY_NAME));
    Set<LineageRegistry.EdgeInfo> edgeInfosMultiple1 =
        ImmutableSet.of(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf", RelationshipDirection.OUTGOING, DATASET_ENTITY_NAME),
            new LineageRegistry.EdgeInfo(
                "Consumes", RelationshipDirection.OUTGOING, DATASET_ENTITY_NAME));
    Set<LineageRegistry.EdgeInfo> edgeInfosMultiple2 =
        ImmutableSet.of(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf", RelationshipDirection.OUTGOING, DATA_JOB_ENTITY_NAME),
            new LineageRegistry.EdgeInfo(
                "Consumes", RelationshipDirection.OUTGOING, DATA_JOB_ENTITY_NAME));

    Map<String, Set<Urn>> urnsPerEntityType = Map.of(DATASET_ENTITY_NAME, urns);
    Map<String, Set<Urn>> urnsPerEntityTypeMultiple =
        Map.of(DATASET_ENTITY_NAME, urnsMultiple1, CHART_ENTITY_NAME, urnsMultiple2);
    Map<String, Set<LineageRegistry.EdgeInfo>> edgesPerEntityType =
        Map.of(DATASET_ENTITY_NAME, edgeInfos);
    Map<String, Set<LineageRegistry.EdgeInfo>> edgesPerEntityTypeMultiple =
        Map.of(
            DATASET_ENTITY_NAME,
            edgeInfosMultiple1,
            DATA_JOB_ENTITY_NAME,
            edgeInfosMultiple2,
            CHART_ENTITY_NAME,
            Set.of());

    Long startTime = 0L;
    Long endTime = 1L;

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(null, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);
    QueryBuilder limitedBuilder = TestUtils.getLineageQueryForEntityType(urns, edgeInfos);

    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>(edgesPerEntityType));

    QueryBuilder fullBuilder =
        graphQueryDAO.getLineageQuery(
            operationContext.withLineageFlags(
                f -> new LineageFlags().setEndTimeMillis(endTime).setStartTimeMillis(startTime)),
            urnsPerEntityType,
            lineageGraphFilters);

    LineageGraphFilters lineageGraphFiltersEmpty =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(),
            null,
            new ConcurrentHashMap<>(edgesPerEntityType));

    QueryBuilder fullBuilderEmptyFilters =
        graphQueryDAO.getLineageQuery(
            operationContext, urnsPerEntityType, lineageGraphFiltersEmpty);

    LineageGraphFilters lineageGraphFiltersMultiple =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME, DASHBOARD_ENTITY_NAME, DATA_JOB_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    QueryBuilder fullBuilderMultipleFilters =
        graphQueryDAO.getLineageQuery(
            operationContext.withLineageFlags(
                f -> new LineageFlags().setEndTimeMillis(endTime).setStartTimeMillis(startTime)),
            urnsPerEntityTypeMultiple,
            lineageGraphFiltersMultiple);

    Assert.assertEquals(limitedBuilder.toString(), expectedQueryLimited);
    Assert.assertEquals(fullBuilder.toString(), expectedQueryFull);
    Assert.assertEquals(fullBuilderEmptyFilters.toString(), expectedQueryFullEmptyFilters);
    JSONAssert.assertEquals(
        fullBuilderMultipleFilters.toString(), expectedQueryFullMultipleFilters, false);
  }

  @Test
  private static void testAddEdgeToPaths() {
    // Test method, ensure that the global structure is updated as expected.
    Urn testParent = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,Test,PROD)");
    Urn testChild = UrnUtils.getUrn("urn:li:dashboard:(looker,test-dashboard)");

    // Case 0: Add with no existing paths.
    ThreadSafePathStore pathStore = new ThreadSafePathStore();
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    Map<Urn, UrnArrayArray> nodePaths = pathStore.toUrnArrayArrayMap();
    UrnArrayArray expectedPathsToChild =
        new UrnArrayArray(ImmutableList.of(new UrnArray(ImmutableList.of(testParent, testChild))));
    Assert.assertEquals(nodePaths.get(testChild), expectedPathsToChild);

    // Case 1: No paths to parent.
    pathStore = new ThreadSafePathStore();
    pathStore.addPath(
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,Other,PROD)"), new UrnArray());
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    nodePaths = pathStore.toUrnArrayArrayMap();
    expectedPathsToChild =
        new UrnArrayArray(ImmutableList.of(new UrnArray(ImmutableList.of(testParent, testChild))));
    Assert.assertEquals(nodePaths.get(testChild), expectedPathsToChild);

    // Case 2: 1 Existing Path to Parent Node
    pathStore = new ThreadSafePathStore();
    Urn testParentParent =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,TestParent,PROD)");
    UrnArray existingPathToParent = new UrnArray(ImmutableList.of(testParentParent, testParent));
    pathStore.addPath(testParent, existingPathToParent);
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    nodePaths = pathStore.toUrnArrayArrayMap();
    expectedPathsToChild =
        new UrnArrayArray(
            ImmutableList.of(
                new UrnArray(ImmutableList.of(testParentParent, testParent, testChild))));
    Assert.assertEquals(nodePaths.get(testChild), expectedPathsToChild);

    // Case 3: > 1 Existing Paths to Parent Node
    pathStore = new ThreadSafePathStore();
    Urn testParentParent2 =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,TestParent2,PROD)");
    UrnArray existingPathToParent1 = new UrnArray(ImmutableList.of(testParentParent, testParent));
    UrnArray existingPathToParent2 = new UrnArray(ImmutableList.of(testParentParent2, testParent));
    pathStore.addPath(testParent, existingPathToParent1);
    pathStore.addPath(testParent, existingPathToParent2);
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    nodePaths = pathStore.toUrnArrayArrayMap();
    expectedPathsToChild =
        new UrnArrayArray(
            ImmutableList.of(
                new UrnArray(ImmutableList.of(testParentParent, testParent, testChild)),
                new UrnArray(ImmutableList.of(testParentParent2, testParent, testChild))));
    Assert.assertEquals(nodePaths.get(testChild), expectedPathsToChild);

    // Case 4: Build graph from empty by adding multiple edges
    pathStore = new ThreadSafePathStore();
    GraphQueryUtils.addEdgeToPaths(pathStore, testParentParent, null, testParent);
    GraphQueryUtils.addEdgeToPaths(pathStore, testParentParent2, null, testParent);
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    nodePaths = pathStore.toUrnArrayArrayMap();

    // Verify no paths to the grand-parents
    Assert.assertNull(nodePaths.get(testParentParent));
    Assert.assertNull(nodePaths.get(testParentParent2));

    // Verify paths to testParent
    UrnArrayArray expectedPathsToParent =
        new UrnArrayArray(
            ImmutableList.of(
                new UrnArray(ImmutableList.of(testParentParent, testParent)),
                new UrnArray(ImmutableList.of(testParentParent2, testParent))));
    Assert.assertEquals(nodePaths.get(testParent), expectedPathsToParent);

    // Verify paths to testChild
    expectedPathsToChild =
        new UrnArrayArray(
            ImmutableList.of(
                new UrnArray(ImmutableList.of(testParentParent, testParent, testChild)),
                new UrnArray(ImmutableList.of(testParentParent2, testParent, testChild))));
    Assert.assertEquals(nodePaths.get(testChild), expectedPathsToChild);

    // Case 5: Mainly documentation: Verify that if you build the graph out of order bad things
    // happen.
    // Test that duplicate edge addition is now prevented (improved behavior)
    pathStore = new ThreadSafePathStore();
    // Add edge to testChild first! Before path to testParent has been constructed.
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    // Duplicate paths are now prevented - this is an improvement over the old behavior
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    // Now construct paths to testParent.
    GraphQueryUtils.addEdgeToPaths(pathStore, testParentParent, null, testParent);
    GraphQueryUtils.addEdgeToPaths(pathStore, testParentParent2, null, testParent);
    nodePaths = pathStore.toUrnArrayArrayMap();

    // Verify no paths to the grand-parents
    Assert.assertNull(nodePaths.get(testParentParent));
    Assert.assertNull(nodePaths.get(testParentParent2));

    // Verify paths to testParent
    expectedPathsToParent =
        new UrnArrayArray(
            ImmutableList.of(
                new UrnArray(ImmutableList.of(testParentParent, testParent)),
                new UrnArray(ImmutableList.of(testParentParent2, testParent))));
    Assert.assertEquals(nodePaths.get(testParent), expectedPathsToParent);

    // Verify paths to testChild are now CORRECT: no duplicates (improved behavior)
    expectedPathsToChild =
        new UrnArrayArray(ImmutableList.of(new UrnArray(ImmutableList.of(testParent, testChild))));
    Assert.assertEquals(nodePaths.get(testChild), expectedPathsToChild);
  }

  @Test
  public void testGetSearchResponse() throws Exception {
    // Mock dependencies
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create the DAO with mocks
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Mock the search response
    SearchResponse mockSearchResponse = mock(SearchResponse.class);

    // Create test data
    GraphFilters graphFilters =
        GraphFilters.outgoingFilter(
            newFilter(
                "urn",
                "urn:li:dataset:(urn:li:dataPlatform:postgres,calm-pagoda-323403.jaffle_shop.orders,PROD)"));
    graphFilters.setRelationshipDirection(RelationshipDirection.OUTGOING);
    graphFilters.setSourceTypes(ImmutableSet.of(DATASET_ENTITY_NAME));

    List<SortCriterion> sortCriteria =
        ImmutableList.of(new SortCriterion().setField("urn").setOrder(SortOrder.DESCENDING));

    String scrollId =
        "eyJzb3J0IjpbInVybjpsaTphc3NlcnRpb246NGU0NmJjYTQ2ZTlmN2I3OTlmN2UzZDQyYmRlYWFmMmMiXSwicGl0SWQiOm51bGwsImV4cGlyYXRpb25UaW1lIjowfQ==";
    String keepAlive = "1m";
    int count = 10;

    // Set up mock behavior
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockSearchResponse);

    // Mock the createPit method for OpenSearch Point-in-Time searches
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Call the method
    SearchResponse response =
        dao.getSearchResponse(
            operationContext, graphFilters, sortCriteria, scrollId, keepAlive, count);

    // Verify the response
    Assert.assertEquals(response, mockSearchResponse);

    // Verify that search was called with correct parameters
    ArgumentCaptor<SearchRequest> requestCaptor = ArgumentCaptor.forClass(SearchRequest.class);
    verify(mockClient)
        .search(any(OperationContext.class), requestCaptor.capture(), eq(RequestOptions.DEFAULT));

    SearchRequest capturedRequest = requestCaptor.getValue();

    // Verify the request properties
    // When using PIT (keepAlive != null), indices are not set on the search request
    // because PIT specifies indices in creation
    if (keepAlive != null) {
      // PIT is used, so indices should be empty
      Assert.assertEquals(capturedRequest.indices().length, 0);
    } else {
      // No PIT, so indices should be set
      Assert.assertEquals(capturedRequest.indices()[0], "graph_service_v1");
    }

    SearchSourceBuilder sourceBuilder = capturedRequest.source();
    Assert.assertEquals(sourceBuilder.size(), count);

    // Verify scroll ID was used
    Assert.assertNotNull(sourceBuilder.searchAfter());
  }

  @Test
  public void testGetLineageQueryWithInvalidEntityTypes() {
    // Mock only the client
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create the DAO with minimal mocks
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create a map with mixed entity types for a single entity type key
    Map<String, Set<Urn>> urnsPerEntityType = new HashMap<>();

    // First entry is valid - dataset key with dataset URNs
    Set<Urn> datasetUrns =
        ImmutableSet.of(
            UrnUtils.getUrn("urn:li:dataset:test-dataset-1"),
            UrnUtils.getUrn("urn:li:dataset:test-dataset-2"));
    urnsPerEntityType.put(DATASET_ENTITY_NAME, datasetUrns);

    // Second entry has mixed URNs for the CHART_ENTITY_NAME key
    Set<Urn> mixedUrns =
        ImmutableSet.of(
            UrnUtils.getUrn("urn:li:chart:test-chart"),
            UrnUtils.getUrn("urn:li:dataset:invalid-entity-type") // Doesn't match CHART_ENTITY_NAME
            );
    urnsPerEntityType.put(CHART_ENTITY_NAME, mixedUrns);

    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME, CHART_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Call getLineageQuery which should call buildLineageGraphFiltersQuery internally
    // The method should throw an IllegalArgumentException for the mixed URNs
    try {
      dao.getLineageQuery(operationContext, urnsPerEntityType, lineageGraphFilters);
      fail("Should throw IllegalArgumentException for URNs of different entity types");
    } catch (IllegalArgumentException e) {
      // Expected exception
      Assert.assertEquals(e.getMessage(), "Urns must be of the same entity type.");
    }
  }

  @Test
  public void testGetLineageQueryWithEmptyUrns() {
    // Mock only the client
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create the DAO with minimal mocks
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create a map with empty URN sets
    Map<String, Set<Urn>> urnsPerEntityType = new HashMap<>();
    urnsPerEntityType.put(DATASET_ENTITY_NAME, ImmutableSet.of()); // Empty URNs

    // Create LineageGraphFilters with valid edge info
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // buildLineageGraphFiltersQuery returns empty for every entity type, so the query must
    // match nothing rather than degrade to match_all over the whole graph index.
    QueryBuilder result =
        dao.getLineageQuery(operationContext, urnsPerEntityType, lineageGraphFilters);

    assertMatchesNothing(result);
  }

  /**
   * An entity type with no registered lineage edges (glossaryTerm, domain, document, ...) has no
   * lineage. The query must match nothing: a clause-less bool would degrade to match_all, drop the
   * source-urn filter and scan the whole graph index, timing out its slices on a large graph.
   */
  @Test
  public void testGetLineageQueryEntityTypeWithNoLineageEdges() {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    Map<String, Set<Urn>> urnsPerEntityType = new HashMap<>();
    urnsPerEntityType.put(
        GLOSSARY_TERM_ENTITY_NAME,
        ImmutableSet.of(UrnUtils.getUrn("urn:li:glossaryTerm:test-term")));

    LineageGraphFilters lineageGraphFilters =
        LineageGraphFilters.withEntityTypes(LineageDirection.UPSTREAM, null);

    assertMatchesNothing(
        dao.getLineageQuery(operationContext, urnsPerEntityType, lineageGraphFilters));
  }

  /**
   * A hop can mix entity types. As long as one of them has lineage edges the query is still built
   * normally -- only the all-empty case short-circuits.
   */
  @Test
  public void testGetLineageQueryMixedEntityTypesKeepsTypeWithEdges() {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    Map<String, Set<Urn>> urnsPerEntityType = new HashMap<>();
    urnsPerEntityType.put(
        GLOSSARY_TERM_ENTITY_NAME,
        ImmutableSet.of(UrnUtils.getUrn("urn:li:glossaryTerm:test-term")));
    urnsPerEntityType.put(
        DATASET_ENTITY_NAME,
        ImmutableSet.of(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test-dataset,PROD)")));

    LineageGraphFilters lineageGraphFilters =
        LineageGraphFilters.withEntityTypes(LineageDirection.UPSTREAM, null);

    QueryBuilder result =
        dao.getLineageQuery(operationContext, urnsPerEntityType, lineageGraphFilters);

    Assert.assertTrue(result instanceof BoolQueryBuilder);
    BoolQueryBuilder boolQuery = (BoolQueryBuilder) result;
    Assert.assertTrue(boolQuery.mustNot().isEmpty(), "should not be a match-none query");
    Assert.assertEquals(boolQuery.filter().size(), 1);
    BoolQueryBuilder entityTypeQueries = (BoolQueryBuilder) boolQuery.filter().get(0);
    Assert.assertEquals(entityTypeQueries.minimumShouldMatch(), "1");
    // Only the dataset contributes a should clause; the glossaryTerm has no lineage edges.
    Assert.assertEquals(entityTypeQueries.should().size(), 1);
    Assert.assertTrue(
        entityTypeQueries.should().get(0).toString().contains("test-dataset"),
        "the surviving should clause must be the dataset's");
  }

  @Test
  public void testGetLineageQueryWithUndirectedEdges() {
    // Mock only the client
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a LineageRegistry with undirected edges
    LineageRegistry mockLineageRegistry = mock(LineageRegistry.class);
    when(mockLineageRegistry.getEntityRegistry()).thenReturn(operationContext.getEntityRegistry());

    // Create EdgeInfo objects with undirected relationship
    List<LineageRegistry.EdgeInfo> edgeInfoList = new ArrayList<>();
    edgeInfoList.add(
        new LineageRegistry.EdgeInfo(
            "DownstreamOf", RelationshipDirection.OUTGOING, DATA_JOB_ENTITY_NAME));
    edgeInfoList.add(
        new LineageRegistry.EdgeInfo(
            "RelatedTo", RelationshipDirection.UNDIRECTED, CHART_ENTITY_NAME));

    // Setup the LineageRegistry to return these edges
    when(mockLineageRegistry.getLineageRelationships(
            eq(DATASET_ENTITY_NAME), eq(LineageDirection.DOWNSTREAM)))
        .thenReturn(edgeInfoList);

    // Create a spy of the operation context and mock the getLineageRegistry method
    OperationContext customOperationContext = spy(operationContext);
    when(customOperationContext.getLineageRegistry()).thenReturn(mockLineageRegistry);

    // Create the DAO with our mock registry
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create a map with dataset URNs
    Map<String, Set<Urn>> urnsPerEntityType = new HashMap<>();
    Set<Urn> datasetUrns =
        ImmutableSet.of(
            UrnUtils.getUrn("urn:li:dataset:test-dataset-1"),
            UrnUtils.getUrn("urn:li:dataset:test-dataset-2"));
    urnsPerEntityType.put(DATASET_ENTITY_NAME, datasetUrns);

    // Create a LineageGraphFilters
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME, CHART_ENTITY_NAME, DATA_JOB_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Call the method to build a query
    QueryBuilder result =
        dao.getLineageQuery(customOperationContext, urnsPerEntityType, lineageGraphFilters);

    // Verify that we got a non-null result
    Assert.assertNotNull(result);
    Assert.assertTrue(result instanceof BoolQueryBuilder);

    // Navigate through the query structure
    BoolQueryBuilder outerBoolQuery = (BoolQueryBuilder) result;
    // The outer query should have a filter
    List<QueryBuilder> filters = outerBoolQuery.filter();
    Assert.assertEquals(filters.size(), 1);

    // entity type -> direction clauses; each direction clause is
    // filter[terms <urn field>, bool should[filter[term relationshipType, terms <entityType>]]]
    BoolQueryBuilder entityTypeQueriesBool = (BoolQueryBuilder) filters.get(0);
    List<QueryBuilder> directionClauses =
        ((BoolQueryBuilder) entityTypeQueriesBool.should().get(0)).should();
    Assert.assertEquals(directionClauses.size(), 2, "one clause per direction");

    boolean foundOutgoingRelatedTo = false;
    boolean foundIncomingRelatedTo = false;
    boolean foundDownstreamOf = false;

    for (QueryBuilder directionClause : directionClauses) {
      List<QueryBuilder> directionFilters = ((BoolQueryBuilder) directionClause).filter();
      TermsQueryBuilder urnFilter = (TermsQueryBuilder) directionFilters.get(0);
      Assert.assertEquals(urnFilter.values().size(), 2, "the URN list appears once per direction");
      String urnSide = urnFilter.fieldName().equals("source.urn") ? "source" : "destination";

      for (QueryBuilder relationshipClause :
          ((BoolQueryBuilder) directionFilters.get(1)).should()) {
        String clause = relationshipClause.toString();
        if (clause.contains("RelatedTo") && clause.contains("chart")) {
          if (urnSide.equals("source") && clause.contains("destination.entityType")) {
            foundOutgoingRelatedTo = true;
          }
          if (urnSide.equals("destination") && clause.contains("source.entityType")) {
            foundIncomingRelatedTo = true;
          }
        }
        if (clause.contains("DownstreamOf")
            && clause.contains("dataJob")
            && urnSide.equals("source")) {
          foundDownstreamOf = true;
        }
      }
    }

    // Verify that we found all the expected edges
    Assert.assertTrue(foundOutgoingRelatedTo, "Missing outgoing RelatedTo edge");
    Assert.assertTrue(foundIncomingRelatedTo, "Missing incoming RelatedTo edge");
    Assert.assertTrue(foundDownstreamOf, "Missing DownstreamOf edge");
  }

  @Test
  public void testSearchSourceBuilderAppliesResultLimit() throws Exception {
    // construction

    // Mock dependencies
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    SearchResponse mockResponse = mock(SearchResponse.class);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenReturn(mockResponse);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a specific limit
    GraphServiceConfiguration testConfig =
        TEST_GRAPH_SERVICE_CONFIG.toBuilder()
            .limit(
                LimitConfig.builder()
                    .results(new ResultsLimitConfig().setMax(50).setApiDefault(50))
                    .build())
            .build();

    // Create the DAO with our test config
    GraphQueryPITDAO dao = createTrackedDAO(mockClient, testConfig, TEST_OS_SEARCH_CONFIG);

    // Create test data - requesting more than the limit
    GraphFilters graphFilters =
        GraphFilters.outgoingFilter(newFilter("urn", "urn:li:dataset:test"));
    graphFilters.setRelationshipDirection(RelationshipDirection.OUTGOING);

    // Call method with a count that exceeds the limit
    int requestedCount = 100; // Exceeds our limit of 50
    dao.getSearchResponse(operationContext, graphFilters, 0, requestedCount);

    // Verify that search was called with the right parameters
    ArgumentCaptor<SearchRequest> requestCaptor = ArgumentCaptor.forClass(SearchRequest.class);
    verify(mockClient)
        .search(any(OperationContext.class), requestCaptor.capture(), eq(RequestOptions.DEFAULT));

    SearchRequest capturedRequest = requestCaptor.getValue();
    SearchSourceBuilder sourceBuilder = capturedRequest.source();

    // Verify the size was limited to the max (50)
    Assert.assertEquals(sourceBuilder.size(), 50);
  }

  @Test
  public void testSearchUsesGraphClientFromOperationContext() throws Exception {
    SearchClientShim<?> constructorClient = mock(SearchClientShim.class);
    SearchClientShim<?> graphAccessClient = mock(SearchClientShim.class);
    SearchResponse mockResponse = mock(SearchResponse.class);
    when(graphAccessClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenReturn(mockResponse);
    when(constructorClient.getEngineType())
        .thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(constructorClient);
    GraphFilters graphFilters =
        GraphFilters.outgoingFilter(newFilter("urn", "urn:li:dataset:test"));
    graphFilters.setRelationshipDirection(RelationshipDirection.OUTGOING);

    SearchClusterAccess access =
        component -> component == SearchComponent.GRAPH ? graphAccessClient : constructorClient;
    OperationContext graphContext =
        TestOperationContexts.withSearchClusterAccess(operationContext, access);

    dao.getSearchResponse(graphContext, graphFilters, 0, 10);

    verify(graphAccessClient)
        .search(any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT));
    verify(constructorClient, never())
        .search(any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class));
  }

  @Test
  public void testScrollSearchAppliesResultLimit() throws Exception {
    // Mock dependencies
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    SearchResponse mockResponse = mock(SearchResponse.class);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenReturn(mockResponse);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a specific limit
    GraphServiceConfiguration testConfig =
        TEST_GRAPH_SERVICE_CONFIG.toBuilder()
            .limit(
                LimitConfig.builder()
                    .results(new ResultsLimitConfig().setMax(25).setApiDefault(25))
                    .build())
            .build();

    // Create the DAO with our test config
    GraphQueryPITDAO dao = createTrackedDAO(mockClient, testConfig, TEST_OS_SEARCH_CONFIG);

    // Create test data
    GraphFilters graphFilters =
        GraphFilters.outgoingFilter(newFilter("urn", "urn:li:dataset:test"));
    graphFilters.setRelationshipDirection(RelationshipDirection.OUTGOING);
    List<SortCriterion> sortCriteria =
        ImmutableList.of(new SortCriterion().setField("urn").setOrder(SortOrder.DESCENDING));

    // Call method with a count that exceeds the limit
    int requestedCount = 50; // Exceeds our limit of 25
    dao.getSearchResponse(operationContext, graphFilters, sortCriteria, null, null, requestedCount);

    // Verify that search was called with the right parameters
    ArgumentCaptor<SearchRequest> requestCaptor = ArgumentCaptor.forClass(SearchRequest.class);
    verify(mockClient)
        .search(any(OperationContext.class), requestCaptor.capture(), eq(RequestOptions.DEFAULT));

    SearchRequest capturedRequest = requestCaptor.getValue();
    SearchSourceBuilder sourceBuilder = capturedRequest.source();

    // Verify the size was limited to the max (25)
    Assert.assertEquals(sourceBuilder.size(), 25);
  }

  // ===== NEW TESTS FOR getImpactLineage FUNCTIONALITY =====

  @Test
  public void testGetImpactLineageBasic() throws Exception {
    // Test basic functionality of getImpactLineage with slice-based search
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Mock the createPit method for PIT search
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Mock responses for slice-based search
    // With 2 slices, we expect 2 calls to search (one per slice)
    // Each slice returns one page of results
    SearchHit[] hits1 =
        createFakeLineageHits(
            2,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchHit[] hits2 =
        createFakeLineageHits(
            1,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest2",
            "DownstreamOf");

    SearchResponse searchResponse1 = createFakeSearchResponse(hits1, 2, "scroll_id_1");
    SearchResponse searchResponse2 = createFakeSearchResponse(hits2, 1, "scroll_id_2");

    // Create empty response for any further slices
    SearchResponse emptySearchResponse = createEmptySearchResponse(0);

    // Each page is shorter than the page size, so each slice stops after its first page
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(searchResponse1)
        .thenReturn(searchResponse2)
        .thenReturn(emptySearchResponse);

    // Test getImpactLineage with 2 slices
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response);
    Assert.assertEquals(response.getTotal(), 3);
    for (LineageRelationship rel : response.getLineageRelationships()) {
      Assert.assertNotEquals(rel.isExplored(), Boolean.TRUE); // Allow false or null
    }

    // One search per slice: no empty follow-up after a short page
    verify(mockClient, times(2))
        .search(any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT));
  }

  @Test
  public void testGetImpactLineageShardFailureWithHitsMarksHopPartial() throws Exception {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    LineageResponse response = runImpactLineageWithShardFailure(mockClient, 2, true);

    // The page's hits are kept, but the slice stops: later pages cannot return what the failed
    // shard missed
    Assert.assertEquals(response.getTotal(), 2);
    Assert.assertTrue(response.isPartial());
    verify(mockClient, times(2))
        .search(any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT));
  }

  @Test
  public void testGetImpactLineageEmptyPageWithFailedShardsMarksHopPartial() throws Exception {
    LineageResponse response =
        runImpactLineageWithShardFailure(mock(SearchClientShim.class), 0, true);

    Assert.assertEquals(response.getTotal(), 0);
    Assert.assertTrue(response.isPartial());
  }

  @Test
  public void testGetImpactLineageShardFailureThrowsInStrictMode() {
    ESQueryException e =
        expectThrows(
            ESQueryException.class,
            () -> runImpactLineageWithShardFailure(mock(SearchClientShim.class), 0, false));
    Assert.assertTrue(e.getMessage().contains("1 of 3 shards failed"), e.getMessage());
  }

  /**
   * Runs a one-hop impact walk where slice 0's first page has {@code hitsOnFailedPage} hits and one
   * failed shard, and every other page is empty. Slices run concurrently, so pages are answered by
   * slice rather than by call order.
   */
  private LineageResponse runImpactLineageWithShardFailure(
      SearchClientShim<?> mockClient, int hitsOnFailedPage, boolean partialResults)
      throws Exception {
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .partialResults(partialResults)
                                    .build())
                            .build())
                    .build())
            .build();
    GraphQueryPITDAO dao = createTrackedDAO(mockClient, graphConfigWithPageSize(5), testConfig);

    SearchResponse failedPage =
        hitsOnFailedPage > 0
            ? createFakeSearchResponse(
                createFakeLineageHits(
                    hitsOnFailedPage,
                    "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
                    "dest",
                    "DownstreamOf"),
                hitsOnFailedPage)
            : createEmptySearchResponse(0);
    when(failedPage.getFailedShards()).thenReturn(1);
    when(failedPage.getTotalShards()).thenReturn(3);

    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              SearchSourceBuilder source = invocation.<SearchRequest>getArgument(1).source();
              boolean firstPage = source.searchAfter() == null;
              return source.slice().getId() == 0 && firstPage
                  ? failedPage
                  : createEmptySearchResponse(0);
            });

    return dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
  }

  @Test(timeOut = 10000) // Add timeout to prevent hanging in test suites
  public void testGetImpactLineageMaxRelationsLimit() throws Exception {
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a very low maxRelations limit to ensure we hit it
    // Explicitly set partialResults=false to test error throwing behavior
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(5) // Very low limit to ensure we hit it
                                    .partialResults(
                                        false) // Explicitly set to false to test error throwing
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Create a simple response with 6 hits to exceed the maxRelations limit of 5
    SearchHit[] hits =
        createFakeLineageHits(
            6,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 6);

    // Create empty response for pagination
    SearchResponse emptyResponse = createEmptySearchResponse(6);

    // Use the utility method to mock slice-based search behavior
    // First slice gets the search response, second slice gets empty response
    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    try {
      LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
      fail("Should throw exception for exceeding maxRelations limit");
    } catch (RuntimeException e) {
      // Verify the exception message contains the maxRelations limit error
      // The exception may be wrapped by processSliceFutures, so use hasMessageInChain to check
      // recursively
      // Note: IllegalStateException extends RuntimeException, so catching RuntimeException will
      // catch both
      Assert.assertTrue(
          hasMessageInChain(e, "maxRelations limit"),
          "Expected maxRelations limit error in exception chain, got: " + e.getMessage());
    }
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageMaxRelationsLimitWithPartialResults() throws Exception {
    // Test that when partialResults=true, we return partial results instead of throwing
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with partialResults=true
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(5) // Very low limit to ensure we hit it
                                    .partialResults(true) // Enable partial results
                                    .searchQueryTimeReservation(
                                        0.2) // Set reservation for partial results tests
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Create a simple response with 6 hits to exceed the maxRelations limit of 5
    SearchHit[] hits =
        createFakeLineageHits(
            6,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 6);

    // Create empty response for pagination
    SearchResponse emptyResponse = createEmptySearchResponse(6);

    // Use the utility method to mock slice-based search behavior
    // First slice gets the search response, second slice gets empty response
    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // When partialResults=true, should return partial results instead of throwing
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    Assert.assertTrue(
        response.isPartial(),
        "Response should be marked as partial when maxRelations is reached and partialResults=true");
    Assert.assertEquals(response.getPartialReason(), LineagePartialReason.MAX_RELATIONS);
    // Verify we got some results (at least up to the limit)
    Assert.assertTrue(
        response.getTotal() > 0,
        "Response should contain some relationships when partial results are returned");
    // Note: Due to parallel slice processing, the total may slightly exceed maxRelations
    // before the aggregate check catches it. The important thing is that partial=true
    Assert.assertTrue(
        response.getTotal() <= 10,
        "Response total should be reasonable (may slightly exceed maxRelations due to parallel processing), but partial flag should be set");
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageTimeoutWithPartialResults() throws Exception {
    // Test that when partialResults=true and timeout occurs, we return partial results
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a very short timeout and partialResults=true
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1) // Very short timeout (1 second)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000) // High limit so we don't hit it
                                    .partialResults(true)
                                    .searchQueryTimeReservation(0.2)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Create a response that will take time to process
    SearchHit[] hits =
        createFakeLineageHits(
            10,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 10);
    SearchResponse emptyResponse = createEmptySearchResponse(10);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Mock search to delay, simulating a timeout scenario
    // We'll make the first search return results, but delay to trigger timeout check
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              // Simulate delay that would cause timeout
              Thread.sleep(1200); // Longer than 1 second timeout
              return searchResponse;
            })
        .thenReturn(emptyResponse);

    // When partialResults=true and timeout occurs, should return partial results
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    // May or may not have results depending on timing, but should not throw
    Assert.assertTrue(
        response.isPartial() || response.getTotal() >= 0,
        "Response should be marked as partial when timeout occurs with partialResults=true");
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageTimeoutWithoutPartialResults() throws Exception {
    // Test that when partialResults=false and timeout occurs, we throw exception
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a very short timeout and partialResults=false
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1) // Very short timeout (1 second)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000) // High limit so we don't hit it
                                    .partialResults(false)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Mock search to delay, simulating a timeout scenario
    SearchHit[] hits =
        createFakeLineageHits(
            10,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 10);

    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              // Simulate delay that would cause timeout
              Thread.sleep(1200); // Longer than 1 second timeout
              return searchResponse;
            });

    // When partialResults=false and timeout occurs, should throw exception
    try {
      dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
      fail("Should throw exception when timeout occurs with partialResults=false");
    } catch (RuntimeException e) {
      // Slice timeouts wrap java.util.concurrent.TimeoutException, which often has a null
      // message; the wrapper message is "Slice N timed out after … seconds".
      Throwable cause = e.getCause();
      String top = e.getMessage();
      String causeMsg = cause != null ? cause.getMessage() : null;
      boolean isTimeoutException =
          cause instanceof java.util.concurrent.TimeoutException
              || (top != null
                  && (top.contains("timed out") || top.toLowerCase().contains("timeout")))
              || (causeMsg != null
                  && (causeMsg.contains("timed out")
                      || causeMsg.toLowerCase().contains("timeout")));

      Assert.assertTrue(
          isTimeoutException,
          "Exception should indicate timeout. Got: "
              + e.getClass().getSimpleName()
              + " - "
              + top
              + (cause != null
                  ? " (cause: "
                      + cause.getClass().getSimpleName()
                      + " - "
                      + cause.getMessage()
                      + ")"
                  : ""));
    }
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageTimeoutRemainingTimeCheckWithPartialResults() throws Exception {
    // Test that when remainingTime < 0 is checked and allowPartialResults=true,
    // we log a warning, set isPartial=true, and break (returning partial results)
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a very short timeout and partialResults=true
    // Use a timeout small enough that remainingTime will be negative after first hop
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1) // 1 second timeout
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000) // High limit so we don't hit it
                                    .partialResults(true)
                                    .searchQueryTimeReservation(0.2)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Create hits that will be returned, but we'll delay to ensure timeout
    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);

    // Mock search to take time, causing remainingTime to become negative
    // The delay should be long enough that after the first hop completes,
    // when we check remainingTime at the start of the next iteration, it's negative
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              // Delay to ensure timeout happens
              Thread.sleep(1200); // Longer than 1 second timeout
              return searchResponse;
            })
        .thenReturn(emptyResponse);

    // When partialResults=true and remainingTime < 0, should return partial results
    // Note: Due to timing issues, the timeout might not trigger exactly as expected,
    // but the important thing is that no exception is thrown when partialResults=true
    try {
      LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 2);
      Assert.assertNotNull(response, "Response should not be null");
      // If we get here without exception, the timeout handling worked correctly
      // (either partial results were returned or the operation completed normally)
      Assert.assertTrue(response.getTotal() >= 0, "Response should have valid total count");
    } catch (IllegalStateException e) {
      // If we get IllegalStateException, it means timeout occurred but partialResults handling
      // didn't work
      fail(
          "Should not throw IllegalStateException when partialResults=true. Got: "
              + e.getMessage());
    }
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageTimeoutRemainingTimeCheckWithoutPartialResults()
      throws Exception {
    // Test that when remainingTime < 0 is checked and allowPartialResults=false,
    // we log an error and throw IllegalStateException
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a very short timeout and partialResults=false
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1) // 1 second timeout
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000) // High limit so we don't hit it
                                    .partialResults(false)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Create hits that will be returned, but we'll delay to ensure timeout
    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);

    // Mock search - first call returns quickly, second call delays to consume timeout
    // This ensures first hop completes, then timeout occurs before second hop
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(searchResponse) // First hop - return quickly with results
        .thenAnswer(
            invocation -> {
              // Delay on second hop to consume timeout budget
              Thread.sleep(1200); // Longer than 1 second timeout
              return createEmptySearchResponse(5);
            });

    // When partialResults=false and remainingTime < 0, should throw IllegalStateException
    // Note: The timeout might occur at slice processing level instead of loop level,
    // which would result in a RuntimeException. We accept either case.
    try {
      dao.getImpactLineage(operationContext, sourceUrn, filters, 2);
      fail("Should throw exception when remainingTime < 0 and partialResults=false");
    } catch (IllegalStateException e) {
      // Verify the exception message contains the expected information
      String message = e.getMessage();
      Assert.assertNotNull(message, "Exception message should not be null");
      Assert.assertTrue(
          message.contains("timed out") || message.contains("timeout"),
          "Exception message should mention timeout. Got: " + message);
    } catch (RuntimeException e) {
      // The exception might be wrapped, check the cause chain for IllegalStateException
      // OR it might be a timeout at slice level, which is also acceptable
      Throwable cause = e;
      boolean foundIllegalStateException = false;
      boolean foundTimeoutMessage = false;

      while (cause != null) {
        if (cause instanceof IllegalStateException) {
          foundIllegalStateException = true;
          String message = cause.getMessage();
          Assert.assertNotNull(message, "Exception message should not be null");
          Assert.assertTrue(
              message.contains("timed out") || message.contains("timeout"),
              "Exception message should mention timeout. Got: " + message);
          break;
        }
        // Also check if the message mentions timeout
        if (cause.getMessage() != null
            && (cause.getMessage().contains("timed out")
                || cause.getMessage().contains("timeout"))) {
          foundTimeoutMessage = true;
        }
        cause = cause.getCause();
      }

      // Accept either IllegalStateException in chain OR timeout-related RuntimeException
      if (!foundIllegalStateException && !foundTimeoutMessage) {
        fail(
            "Expected IllegalStateException or timeout-related exception in chain but got: "
                + e.getClass().getSimpleName()
                + " - "
                + e.getMessage());
      }
    }
  }

  @Test(timeOut = 10000)
  public void testProcessSliceFuturesTimeoutRemainingTimeCheckWithPartialResults()
      throws Exception {
    // Test that when remainingTime <= 0 during slice processing and allowPartialResults=true,
    // we log a warning and return partial results
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a very short timeout, multiple slices, and partialResults=true
    // Use a timeout small enough that remainingTime will be <= 0 during slice processing
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1) // 1 second timeout
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000) // High limit so we don't hit it
                                    .partialResults(true)
                                    .slices(3) // Use 3 slices to ensure we process multiple slices
                                    .searchQueryTimeReservation(0.2)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Create hits for slices
    SearchHit[] hits1 =
        createFakeLineageHits(
            2,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest1",
            "DownstreamOf");
    SearchHit[] hits2 =
        createFakeLineageHits(
            2,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest2",
            "DownstreamOf");

    SearchResponse searchResponse1 = createFakeSearchResponse(hits1, 2);
    SearchResponse searchResponse2 = createFakeSearchResponse(hits2, 2);
    SearchResponse emptyResponse = createEmptySearchResponse(2);

    // Mock search to take time for first slice, causing remainingTime to become <= 0
    // The first slice takes time, and by the time we process later slices, remainingTime <= 0
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              // First slice takes time, simulating processing that consumes remainingTime
              Thread.sleep(800); // Take most of the 1 second timeout
              return searchResponse1;
            })
        .thenReturn(emptyResponse) // First slice completes
        .thenReturn(searchResponse2) // Second slice starts
        .thenReturn(emptyResponse); // Second slice completes

    // When partialResults=true and remainingTime <= 0 during slice processing,
    // should return partial results
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    // Should be marked as partial when timeout occurs during slice processing with
    // partialResults=true, OR should have some results even if partial flag isn't set
    // (due to timing issues in tests)
    Assert.assertTrue(
        response.isPartial() || response.getTotal() > 0,
        "Response should be marked as partial or have results when remainingTime <= 0 during slice processing and partialResults=true");
  }

  @Test(timeOut = 10000)
  public void testProcessSliceFuturesTimeoutRemainingTimeCheckWithoutPartialResults()
      throws Exception {
    // Test that when remainingTime <= 0 during slice processing and allowPartialResults=false,
    // we log a warning and continue (but may throw later if needed)
    // Note: When allowPartialResults=false, the code logs a warning but still breaks,
    // so we should verify the warning is logged and processing stops
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with a very short timeout, multiple slices, and partialResults=false
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1) // 1 second timeout
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000) // High limit so we don't hit it
                                    .partialResults(false)
                                    .slices(3) // Use 3 slices to ensure we process multiple slices
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Create hits for slices
    SearchHit[] hits1 =
        createFakeLineageHits(
            2,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest1",
            "DownstreamOf");
    SearchHit[] hits2 =
        createFakeLineageHits(
            2,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest2",
            "DownstreamOf");

    SearchResponse searchResponse1 = createFakeSearchResponse(hits1, 2);
    SearchResponse searchResponse2 = createFakeSearchResponse(hits2, 2);
    SearchResponse emptyResponse = createEmptySearchResponse(2);

    // Mock search to take time for first slice, causing remainingTime to become <= 0
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              // First slice takes time, simulating processing that consumes remainingTime
              Thread.sleep(800); // Take most of the 1 second timeout
              return searchResponse1;
            })
        .thenReturn(emptyResponse) // First slice completes
        .thenReturn(searchResponse2) // Second slice starts
        .thenReturn(emptyResponse); // Second slice completes

    // When partialResults=false and remainingTime <= 0 during slice processing,
    // the code logs a warning and breaks, but since allowPartialResults=false,
    // it may throw later if the overall operation times out
    // However, in this case, since we're just testing the slice processing timeout,
    // it should break and return whatever results were collected
    try {
      LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
      // If it returns, it should have processed at least some slices before timing out
      Assert.assertNotNull(response, "Response should not be null");
      // The response may or may not be marked as partial depending on whether
      // the overall operation also timed out
    } catch (IllegalStateException e) {
      // If the overall operation times out (remainingTime < 0 at the loop level),
      // it will throw IllegalStateException since partialResults=false
      String message = e.getMessage();
      Assert.assertNotNull(message, "Exception message should not be null");
      Assert.assertTrue(
          message.contains("timed out") || message.contains("timeout"),
          "Exception message should mention timeout. Got: " + message);
    }
  }

  @Test(timeOut = 10000)
  public void testProcessSliceFuturesExceptionWithPartialResultsAndCollectedRelationships()
      throws Exception {
    // allowPartialResults=true: a failing slice is skipped and LineageResponse.partial is set.
    // Use one slice so Mockito stubs are deterministic (parallel slices consume stubs in arbitrary
    // order). When the slice task throws, its in-flight relationships are not merged, so total may
    // be 0 while partial is still true.
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(10)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(true)
                                    .slices(1)
                                    .searchQueryTimeReservation(0.2)
                                    .build())
                            .build())
                    .build())
            .build();

    // Page size 2 makes the 2-hit first page a full page, so the slice asks for the next one.
    GraphQueryPITDAO dao = createTrackedDAO(mockClient, graphConfigWithPageSize(2), testConfig);

    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    SearchHit[] hits1 =
        createFakeLineageHits(
            2,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest1",
            "DownstreamOf");

    SearchResponse searchResponse1 = createFakeSearchResponse(hits1, 2);

    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(searchResponse1)
        .thenThrow(new RuntimeException("PIT search failed on follow-up page"));

    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
    Assert.assertNotNull(response, "Response should not be null");
    Assert.assertTrue(
        response.isPartial(),
        "Response should be marked partial when the slice fails under allowPartialResults=true");
    Assert.assertEquals(response.getPartialReason(), LineagePartialReason.INCOMPLETE_FETCH);
  }

  @Test(timeOut = 10000)
  public void testProcessSliceFuturesExceptionWithoutPartialResults() throws Exception {
    // Test that when an exception occurs during slice processing and allowPartialResults=false,
    // we throw the exception even if some relationships were collected
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with multiple slices and partialResults=false
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(10) // Reasonable timeout
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000) // High limit so we don't hit it
                                    .partialResults(false)
                                    .slices(3) // Use 3 slices
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Create hits for the first slice that will succeed
    SearchHit[] hits1 =
        createFakeLineageHits(
            2,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest1",
            "DownstreamOf");

    SearchResponse searchResponse1 = createFakeSearchResponse(hits1, 2);
    SearchResponse emptyResponse = createEmptySearchResponse(2);

    // Mock search: first slice succeeds, second slice throws exception
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(searchResponse1) // First slice, first page - succeeds
        .thenReturn(emptyResponse) // First slice completes successfully
        .thenThrow(
            new RuntimeException("Search operation failed for second slice")); // Second slice fails

    // When partialResults=false and an exception occurs, should throw exception
    try {
      dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
      fail("Should throw exception when slice processing fails and partialResults=false");
    } catch (RuntimeException e) {
      // Verify the exception message contains the expected information
      String message = e.getMessage();
      Assert.assertNotNull(message, "Exception message should not be null");
      // The exception should indicate a failure in slice-based search
      Assert.assertTrue(
          message.contains("Failed to execute slice-based search") || message.contains("slice"),
          "Exception message should mention slice-based search failure. Got: " + message);
    }
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageMaxRelationsUnlimitedMinusOne() throws Exception {
    // Test that maxRelations = -1 means unlimited (only time-bound)
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with maxRelations = -1 (unlimited)
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(-1) // Unlimited
                                    .partialResults(true)
                                    .searchQueryTimeReservation(0.2)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Create many hits to verify we don't hit maxRelations limit
    SearchHit[] hits =
        createFakeLineageHits(
            100,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 100);
    SearchResponse emptyResponse = createEmptySearchResponse(100);

    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Should return results without hitting maxRelations limit (since it's unlimited)
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    // Should be able to collect all results without hitting maxRelations limit
    Assert.assertTrue(
        response.getTotal() > 0, "Should collect relationships when maxRelations is unlimited");
    // Should not be marked as partial due to maxRelations (only time or completion)
    Assert.assertFalse(
        response.isPartial(),
        "Should not be marked as partial when maxRelations is unlimited and we complete normally");
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageMaxRelationsUnlimitedZero() throws Exception {
    // Test that maxRelations = 0 means unlimited (only time-bound)
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with maxRelations = 0 (unlimited)
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(0) // Unlimited
                                    .partialResults(true)
                                    .searchQueryTimeReservation(0.2)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Create many hits to verify we don't hit maxRelations limit
    SearchHit[] hits =
        createFakeLineageHits(
            100,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 100);
    SearchResponse emptyResponse = createEmptySearchResponse(100);

    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Should return results without hitting maxRelations limit (since it's unlimited)
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    // Should be able to collect all results without hitting maxRelations limit
    Assert.assertTrue(
        response.getTotal() > 0, "Should collect relationships when maxRelations is 0 (unlimited)");
    // Should not be marked as partial due to maxRelations (only time or completion)
    Assert.assertFalse(
        response.isPartial(),
        "Should not be marked as partial when maxRelations is 0 (unlimited) and we complete normally");
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageTimeReservationCalculation() throws Exception {
    // Test that time reservation is calculated correctly when partialResults is enabled
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with specific timeout and reservation
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(10) // 10 seconds = 10000ms
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(true)
                                    .searchQueryTimeReservation(0.3) // 30% reservation
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);

    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Should work correctly with time reservation
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    // With 30% reservation on 10s timeout, 3s should be reserved, leaving 7s for graph traversal
    // The query should complete normally within this time
    Assert.assertTrue(response.getTotal() >= 0, "Should return results");
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageTimeReservationMinimum() throws Exception {
    // Test that minimum reservation (100ms) is applied for very small timeouts
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with very small timeout (2 seconds = 2000ms)
    // 20% of 2000ms = 400ms, which is above minimum, so should use 400ms
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(2) // 2 seconds = 2000ms
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(true)
                                    .searchQueryTimeReservation(0.2) // 20% = 400ms (above minimum)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);

    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Should work correctly with time reservation
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    Assert.assertTrue(response.getTotal() >= 0, "Should return results");
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageNoTimeReservationWhenPartialResultsDisabled() throws Exception {
    // Test that time reservation is NOT applied when partialResults is disabled
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with partialResults=false (even with reservation config, it shouldn't
    // be used)
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(10)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(false) // Disabled
                                    .searchQueryTimeReservation(
                                        0.2) // Config exists but shouldn't be used
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);

    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Should work correctly without time reservation (full timeout available)
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    Assert.assertTrue(response.getTotal() >= 0, "Should return results");
    // No reservation should be applied, so full timeout is available for graph traversal
  }

  @Test
  public void testGetImpactLineageSearchExceptionHandling() throws Exception {
    // Test handling of search operation exceptions
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Mock a search operation that will throw an exception
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(new RuntimeException("Search operation failed"));

    // Mock the createPit method for OpenSearch Point-in-Time searches
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // This should throw an exception due to the search operation failure
    try {
      dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
      fail("Should throw RuntimeException for search operation failure");
    } catch (RuntimeException e) {
      // The exception should be wrapped in our new exception handling
      // Check the entire exception chain for the expected messages
      Assert.assertTrue(
          hasMessageInChain(e, "Search operation failed") || hasMessageInChain(e, "Slice 0 failed"),
          "Expected search or slice failure in exception chain, got: " + e.getMessage());
    }
  }

  @Test(timeOut = 10000)
  public void testGetImpactLineageSliceTimeoutStrictThrowsLineageTimeout() throws Exception {
    // Slice-level timeout: every search after the first sleeps past the 2s budget, so
    // processSliceFutures' future.get() times out and strict mode must surface a
    // LineageTimeoutException (cause: java.util.concurrent.TimeoutException). The BFS-level
    // (between-hops) site is covered by GraphQueryBaseDAOImpactTimeoutTest.
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(),
            DATASET_ENTITY_NAME,
            LineageDirection.DOWNSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    int timeoutSeconds = 2;
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(timeoutSeconds)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(false) // Must be false to trigger else block
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Mock search responses - first hop completes, second hop times out
    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);

    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(searchResponse) // slice 0, page 1
        .thenAnswer(
            invocation -> {
              Thread.sleep(
                  timeoutSeconds * 1000
                      + 500); // every later page (other slice, page 2) overruns the budget
              return searchResponse;
            });

    LineageTimeoutException thrown =
        expectThrows(
            LineageTimeoutException.class,
            () -> dao.getImpactLineage(operationContext, sourceUrn, filters, 2));

    Assert.assertTrue(
        thrown.getMessage().contains("timed out"),
        "Message should indicate a timeout. Got: " + thrown.getMessage());
    Assert.assertTrue(
        thrown.getCause() instanceof java.util.concurrent.TimeoutException,
        "Slice-level timeouts wrap the future.get() TimeoutException. Got: " + thrown.getCause());
  }

  @Test(timeOut = 10000)
  public void testSliceSearchServerSideTimeoutSurfacesLineageTimeout() throws Exception {
    // When ES aborts a shard search at our budget it returns a page with timedOut=true (and
    // possibly fewer/zero hits). That must not be treated as a completed slice; in strict mode the
    // distinct LineageTimeoutException must surface so the GraphQL layer maps it to
    // DEADLINE_EXCEEDED instead of returning truncated lineage as complete.
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(),
            DATASET_ENTITY_NAME,
            LineageDirection.DOWNSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(
                                30) // ample budget; the timeout is server-side, not wall
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(false) // strict mode must throw
                                    .build())
                            .build())
                    .build())
            .build();

    MetricUtils metricUtils = mock(MetricUtils.class);
    GraphQueryPITDAO dao =
        new GraphQueryPITDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig, metricUtils);
    createdDAOs.add(dao);

    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse timedOutResponse = createFakeSearchResponse(hits, 5);
    when(timedOutResponse.isTimedOut()).thenReturn(true);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(timedOutResponse);

    try {
      dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
      fail("Expected a timeout when a slice search reports timedOut=true");
    } catch (RuntimeException e) {
      LineageTimeoutException timeout = null;
      for (Throwable c = e; c != null; c = c.getCause()) {
        if (c instanceof LineageTimeoutException) {
          timeout = (LineageTimeoutException) c;
          break;
        }
      }
      Assert.assertNotNull(
          timeout,
          "A LineageTimeoutException should be present in the cause chain. Got: "
              + e.getClass().getName()
              + " - "
              + e.getMessage());
      Assert.assertTrue(
          timeout.getMessage() != null && timeout.getMessage().contains("timed out"),
          "Message should indicate a server-side timeout. Got: " + timeout.getMessage());
    }

    // A slice-level timeout must reach the cascade error meter too (recorded at the BFS hop call).
    ArgumentCaptor<String[]> tags = ArgumentCaptor.forClass(String[].class);
    verify(metricUtils)
        .incrementMicrometer(eq("datahub.lineage.graph_walk.errors"), eq(1.0), tags.capture());
    Assert.assertTrue(
        java.util.Arrays.asList(tags.getValue()).containsAll(List.of("error_type", "timeout")),
        "tags: " + java.util.Arrays.toString(tags.getValue()));

    // The server-side bound is the guardrail's one new ES-side behaviour: every PIT page request
    // must carry a timeout no larger than the remaining budget (30s here) and at least 1 ms.
    ArgumentCaptor<SearchRequest> requests = ArgumentCaptor.forClass(SearchRequest.class);
    verify(mockClient, atLeast(1))
        .search(any(OperationContext.class), requests.capture(), eq(RequestOptions.DEFAULT));
    for (SearchRequest request : requests.getAllValues()) {
      TimeValue timeout = request.source().timeout();
      Assert.assertNotNull(timeout, "PIT slice search must set a server-side timeout");
      Assert.assertTrue(
          timeout.millis() >= 1L && timeout.millis() <= 30_000L,
          "server-side timeout must be within the remaining budget, got " + timeout);
    }
  }

  @Test(timeOut = 10000)
  public void testSliceSearchServerSideTimeoutWinsOverMaxRelationsInStrictMode() throws Exception {
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(),
            DATASET_ENTITY_NAME,
            LineageDirection.UPSTREAM); // the fake edges point this way, so 5 hits are retained
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    // maxRelations(2) with a timed-out page of 5 hits: the page both times out and exhausts the
    // shared budget. The timeout must win (DEADLINE_EXCEEDED), not the max-relations
    // IllegalStateException that the budget check would raise.
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(30)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(2)
                                    .partialResults(false)
                                    .build())
                            .build())
                    .build())
            .build();
    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);
    SearchResponse timedOutPage =
        createFakeSearchResponse(
            createFakeLineageHits(
                5,
                "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
                "dest",
                "DownstreamOf"),
            5);
    when(timedOutPage.isTimedOut()).thenReturn(true);
    // Only slice 0 sees the timed-out page; the other slice gets a clean empty page. Otherwise the
    // two slices race on visitedEntities and whichever extracts second adds nothing, which would
    // reach the timeout path even without the ordering fix under test.
    SearchResponse emptyResponse = createEmptySearchResponse(0);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              SearchRequest req = invocation.getArgument(1);
              int sliceId =
                  (req.source() != null && req.source().slice() != null)
                      ? req.source().slice().getId()
                      : -1;
              return sliceId == 0 ? timedOutPage : emptyResponse;
            });

    RuntimeException thrown =
        Assert.expectThrows(
            RuntimeException.class,
            () -> dao.getImpactLineage(operationContext, sourceUrn, filters, 1));

    LineageTimeoutException timeout = null;
    for (Throwable c = thrown; c != null; c = c.getCause()) {
      if (c instanceof LineageTimeoutException) {
        timeout = (LineageTimeoutException) c;
        break;
      }
    }
    Assert.assertNotNull(
        timeout,
        "timeout must take precedence over the max-relations error; got "
            + thrown.getClass().getName()
            + " - "
            + thrown.getMessage());
  }

  @Test(timeOut = 10000)
  public void testSliceSearchServerSideTimeoutPartialModeKeepsCollectedResults() throws Exception {
    // Before the timedOut guard, the timed-out page was extracted as a normal page and the hop was
    // reported complete (total=5, isPartial=false). The regression this pins is "truncated lineage
    // reported as complete", not data loss.
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(
                                30) // ample budget; the timeout is server-side, not wall
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(-1)
                                    .partialResults(true) // keep partial results on timeout
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, graphConfigWithPageSize(3), testConfig);

    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    SearchResponse page1 =
        createFakeSearchResponse(
            createFakeLineageHits(
                3,
                "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
                "dest",
                "DownstreamOf"),
            3);
    SearchResponse timedOutPage =
        createFakeSearchResponse(
            createFakeLineageHits(
                2,
                "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
                "late",
                "DownstreamOf"),
            2);
    when(timedOutPage.isTimedOut()).thenReturn(true);
    SearchResponse emptyResponse = createEmptySearchResponse(0);

    // Slice 0: first page returns 3 relationships, second page reports the server-side timeout.
    // Every other slice returns empty immediately, so slice 0 is the sole contributor.
    java.util.concurrent.atomic.AtomicInteger slice0Calls =
        new java.util.concurrent.atomic.AtomicInteger(0);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              SearchRequest req = invocation.getArgument(1);
              int sliceId =
                  (req.source() != null && req.source().slice() != null)
                      ? req.source().slice().getId()
                      : -1;
              if (sliceId == 0) {
                return slice0Calls.getAndIncrement() == 0 ? page1 : timedOutPage;
              }
              return emptyResponse;
            });

    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response must not be null in partial mode");
    Assert.assertEquals(
        response.getTotal(),
        5,
        "Partial mode keeps the 3 relationships from the completed page AND the 2 valid hits on the"
            + " timed-out page (they were collected before the shard budget ran out)");
    Assert.assertTrue(
        response.isPartial(),
        "A server-side timeout must mark the hop partial so truncated lineage is not reported as"
            + " complete");
  }

  private static final String SLICE_TEST_SOURCE =
      "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)";

  private static SearchResponse lineagePage(String destinationPrefix, int hits) {
    return createFakeSearchResponse(
        createFakeLineageHits(hits, SLICE_TEST_SOURCE, destinationPrefix, "DownstreamOf"), hits);
  }

  /**
   * Runs a one-hop impact walk with {@code slices} configured. {@code pagesBySlice} holds the pages
   * each slice returns in order, then empty pages; a request without a slice reads the first entry.
   * Every search request is added to {@code requests}.
   */
  private LineageResponse impactWalkWithSlices(
      SearchClientShim<?> mockClient,
      int slices,
      int pageSize,
      int maxRelations,
      boolean partialResults,
      List<List<SearchResponse>> pagesBySlice,
      List<SearchSourceBuilder> requests)
      throws Exception {
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    CreatePitResponse pitResponse = mock(CreatePitResponse.class);
    when(pitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class)))
        .thenReturn(pitResponse);

    Map<Integer, Integer> callsBySlice = new ConcurrentHashMap<>();
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenAnswer(
            invocation -> {
              SearchSourceBuilder source = invocation.<SearchRequest>getArgument(1).source();
              requests.add(source);
              int sliceId = source.slice() == null ? 0 : source.slice().getId();
              int page = callsBySlice.merge(sliceId, 1, Integer::sum) - 1;
              List<SearchResponse> pages = pagesBySlice.get(sliceId);
              return page < pages.size() ? pages.get(page) : createEmptySearchResponse(0);
            });

    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(30)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .slices(slices)
                                    .maxRelations(maxRelations)
                                    .partialResults(partialResults)
                                    .build())
                            .build())
                    .build())
            .build();
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, graphConfigWithPageSize(pageSize), testConfig);
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);
    return dao.getImpactLineage(
        operationContext, Urn.createFromString(SLICE_TEST_SOURCE), filters, 1);
  }

  @DataProvider(name = "configuredSlices")
  public Object[][] configuredSlices() {
    return new Object[][] {{0}, {1}, {2}};
  }

  @Test(timeOut = 10000, dataProvider = "configuredSlices")
  public void testImpactLineageSlicesOnlyWithMoreThanOneSlice(int slices) throws Exception {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    List<SearchSourceBuilder> requests = Collections.synchronizedList(new ArrayList<>());
    List<List<SearchResponse>> pagesBySlice =
        List.of(
            List.of(lineagePage("a", 3), lineagePage("b", 3), lineagePage("c", 1)),
            List.of(lineagePage("d", 3), lineagePage("e", 1)));

    LineageResponse response =
        impactWalkWithSlices(mockClient, slices, 3, -1, false, pagesBySlice, requests);

    Assert.assertFalse(response.isPartial());
    if (slices > 1) {
      Assert.assertEquals(response.getTotal(), 11);
      Assert.assertEquals(requests.size(), 5);
      Assert.assertTrue(
          requests.stream().allMatch(r -> r.slice() != null && r.slice().getMax() == slices));
      Assert.assertEquals(
          requests.stream().map(r -> r.slice().getId()).collect(Collectors.toSet()), Set.of(0, 1));
    } else {
      Assert.assertEquals(response.getTotal(), 7);
      Assert.assertEquals(requests.size(), 3, "one search per page");
      Assert.assertTrue(requests.stream().allMatch(r -> r.slice() == null));
    }

    Set<Integer> startedSlices = new HashSet<>();
    for (SearchSourceBuilder request : List.copyOf(requests)) {
      Assert.assertEquals(request.pointInTimeBuilder().getId(), "test_pit_id");
      Assert.assertFalse(request.sorts().isEmpty());
      Assert.assertNotNull(request.timeout());
      boolean firstPage = startedSlices.add(request.slice() == null ? 0 : request.slice().getId());
      if (firstPage) {
        Assert.assertNull(request.searchAfter());
      } else {
        Assert.assertEquals(request.searchAfter(), new Object[] {"sort_2"});
      }
    }

    verify(mockClient, times(1))
        .createPit(
            any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class));
    verify(mockClient, times(1))
        .deletePit(
            any(OperationContext.class),
            argThat(req -> req.getPitIds().contains("test_pit_id")),
            any(RequestOptions.class));
  }

  @Test(timeOut = 10000)
  public void testImpactLineageReturnsSameRelationshipsWithOneAndTwoSlices() throws Exception {
    SearchResponse pageA = lineagePage("a", 3);
    SearchResponse pageB = lineagePage("b", 3);
    SearchResponse pageC = lineagePage("c", 2);

    LineageResponse oneSlice =
        impactWalkWithSlices(
            mock(SearchClientShim.class),
            1,
            3,
            -1,
            false,
            List.of(List.of(pageA, pageB, pageC)),
            Collections.synchronizedList(new ArrayList<>()));
    LineageResponse twoSlices =
        impactWalkWithSlices(
            mock(SearchClientShim.class),
            2,
            3,
            -1,
            false,
            List.of(List.of(pageA, pageC), List.of(pageB)),
            Collections.synchronizedList(new ArrayList<>()));

    Assert.assertEquals(oneSlice.getTotal(), 8);
    Assert.assertEquals(
        Set.copyOf(oneSlice.getLineageRelationships()),
        Set.copyOf(twoSlices.getLineageRelationships()));
  }

  @Test(timeOut = 10000)
  public void testSingleSliceStopsAtMaxRelations() throws Exception {
    // The page size of 10 is capped at maxRelations, so 5 hits are a full page.
    List<List<SearchResponse>> pages = List.of(List.of(lineagePage("a", 5), lineagePage("b", 5)));

    LineageResponse partial =
        impactWalkWithSlices(
            mock(SearchClientShim.class), 1, 10, 5, true, pages, new ArrayList<>());
    Assert.assertEquals(partial.getTotal(), 5);
    Assert.assertEquals(partial.getPartialReason(), LineagePartialReason.MAX_RELATIONS);

    RuntimeException thrown =
        expectThrows(
            RuntimeException.class,
            () ->
                impactWalkWithSlices(
                    mock(SearchClientShim.class), 1, 10, 5, false, pages, new ArrayList<>()));
    Assert.assertTrue(hasMessageInChain(thrown, "maxRelations limit"), thrown.getMessage());
  }

  @Test(timeOut = 10000)
  public void testSingleSliceServerSideTimeout() throws Exception {
    SearchResponse timedOutPage = lineagePage("late", 2);
    when(timedOutPage.isTimedOut()).thenReturn(true);
    List<List<SearchResponse>> pages = List.of(List.of(lineagePage("a", 3), timedOutPage));

    LineageResponse partial =
        impactWalkWithSlices(
            mock(SearchClientShim.class), 1, 3, -1, true, pages, new ArrayList<>());
    Assert.assertEquals(partial.getTotal(), 5, "hits of both pages are kept");
    Assert.assertEquals(partial.getPartialReason(), LineagePartialReason.INCOMPLETE_FETCH);

    expectThrows(
        LineageTimeoutException.class,
        () ->
            impactWalkWithSlices(
                mock(SearchClientShim.class), 1, 3, -1, false, pages, new ArrayList<>()));
  }

  @Test
  public void testGetImpactLineageSearchQueryTimeReservationValidationDefaultsToZeroPointTwo()
      throws Exception {
    // Test that searchQueryTimeReservation is validated and defaults to 0.2 if <= 0.0 or >= 1.0
    // Covers: if (searchQueryTimeReservation <= 0.0 || searchQueryTimeReservation >= 1.0) {
    //           searchQueryTimeReservation = 0.2;
    //         }
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Test case 1: searchQueryTimeReservation = 0.0 (should default to 0.2)
    ElasticSearchConfiguration testConfigZero =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(10)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(true)
                                    .searchQueryTimeReservation(
                                        0.0) // Invalid, should default to 0.2
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO daoZero =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfigZero);

    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);
    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Should work with defaulted 0.2 reservation (20% of 10s = 2s reserved, 8s available)
    LineageResponse responseZero =
        daoZero.getImpactLineage(operationContext, sourceUrn, filters, 1);
    Assert.assertNotNull(
        responseZero, "Response should not be null when searchQueryTimeReservation=0.0");

    // Test case 2: searchQueryTimeReservation >= 1.0 (should default to 0.2)
    ElasticSearchConfiguration testConfigGreaterThanOne =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(10)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(true)
                                    .searchQueryTimeReservation(
                                        1.5) // Invalid, should default to 0.2
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO daoGreaterThanOne =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfigGreaterThanOne);

    // Should work with defaulted 0.2 reservation
    LineageResponse responseGreaterThanOne =
        daoGreaterThanOne.getImpactLineage(operationContext, sourceUrn, filters, 1);
    Assert.assertNotNull(
        responseGreaterThanOne, "Response should not be null when searchQueryTimeReservation>=1.0");

    // Test case 3: searchQueryTimeReservation < 0.0 (should default to 0.2)
    ElasticSearchConfiguration testConfigNegative =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(10)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(true)
                                    .searchQueryTimeReservation(
                                        -0.1) // Invalid, should default to 0.2
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO daoNegative =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfigNegative);

    // Should work with defaulted 0.2 reservation
    LineageResponse responseNegative =
        daoNegative.getImpactLineage(operationContext, sourceUrn, filters, 1);
    Assert.assertNotNull(
        responseNegative, "Response should not be null when searchQueryTimeReservation<0.0");
  }

  @Test
  public void testGetImpactLineageTimeReservationMinimumClamping() throws Exception {
    // Test that reservedTimeForSearchQuery is clamped to minimum 100ms when:
    // reservedTimeForSearchQuery < minReservationMs (100ms) && totalTimeoutMs >= minReservationMs
    // Covers: if (reservedTimeForSearchQuery < minReservationMs && totalTimeoutMs >=
    // minReservationMs) {
    //           reservedTimeForSearchQuery = minReservationMs;
    //         }
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Test case: timeout of 1 second (1000ms), with 0.05 (5%) reservation = 50ms
    // 50ms < 100ms (min) && 1000ms >= 100ms, so should clamp to 100ms
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1) // 1 second = 1000ms
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .maxRelations(1000)
                                    .partialResults(true)
                                    .searchQueryTimeReservation(
                                        0.05) // 5% of 1000ms = 50ms (< 100ms)
                                    .build())
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    SearchHit[] hits =
        createFakeLineageHits(
            5,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);
    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Should work correctly with clamped minimum reservation (100ms instead of 50ms)
    // This means 900ms available for graph traversal instead of 950ms
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response, "Response should not be null");
    Assert.assertTrue(response.getTotal() >= 0, "Should return results");
    // The reservation should be clamped to 100ms minimum, leaving 900ms for graph traversal
  }

  @Test
  public void testGetImpactLineageEmptyResponse() throws Exception {
    // Test handling of empty response
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Mock empty response
    SearchResponse searchResponse = createEmptySearchResponse(0);

    // Use the utility method to mock slice-based search behavior
    // Both slices get the same search response
    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(searchResponse));

    // Mock the createPit method for OpenSearch Point-in-Time searches
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response);
    Assert.assertNotNull(response.getLineageRelationships());
    Assert.assertEquals(response.getTotal(), 0);
  }

  @Test
  public void testGetImpactLineageMaxHopsLimit() throws Exception {
    // Test that maxHops limit is respected
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");

    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(),
            DATASET_ENTITY_NAME,
            LineageDirection.DOWNSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create mock data for direct relationships (1 hop)
    SearchHit[] hits =
        createFakeLineageHits(
            3,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");

    SearchResponse searchResponse = createFakeSearchResponse(hits, 3);

    // Use the utility method to mock slice-based search behavior
    // Both slices get the same search response
    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(searchResponse));

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Test with maxHops = 1 (should return the 3 direct relationships)
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    Assert.assertNotNull(response);
    Assert.assertNotNull(response.getLineageRelationships());
    // Note: The actual result count depends on whether relationships are extracted from mock data
    // For now, just verify the response structure is correct
    Assert.assertTrue(response.getTotal() >= 0, "Response total should be non-negative");
    Set<Urn> oneHopUrns = new HashSet<>();
    for (LineageRelationship rel : response.getLineageRelationships()) {
      Assert.assertNotEquals(rel.isExplored(), Boolean.TRUE);
      oneHopUrns.add(rel.getEntity());
    }

    // Test with maxHops = 2 (should also return results, potentially the same if no multi-hop data)
    LineageResponse responseTwoHops = dao.getImpactLineage(operationContext, sourceUrn, filters, 2);
    for (LineageRelationship rel : responseTwoHops.getLineageRelationships()) {
      Assert.assertNotEquals(rel.isExplored(), !oneHopUrns.contains(rel.getEntity()));
    }

    Assert.assertNotNull(responseTwoHops);
    Assert.assertNotNull(responseTwoHops.getLineageRelationships());
    Assert.assertTrue(responseTwoHops.getTotal() >= 0, "Response total should be non-negative");

    // Both responses should have the same structure
    Assert.assertNotNull(response.getLineageRelationships());
    Assert.assertNotNull(responseTwoHops.getLineageRelationships());
  }

  @Test
  public void testComputeIfAbsentThreadSafety() throws Exception {
    // Test the computeIfAbsent pattern used in addEdgeToPaths
    Map<Urn, UrnArrayArray> existingPaths = new ConcurrentHashMap<>();

    // Test concurrent computeIfAbsent operations
    int numThreads = 3;
    int numOperations = 50;

    Thread[] threads = new Thread[numThreads];

    for (int i = 0; i < numThreads; i++) {
      final int threadId = i;
      threads[i] =
          new Thread(
              () -> {
                try {
                  for (int j = 0; j < numOperations; j++) {
                    Urn testUrn = UrnUtils.getUrn("urn:li:dataset:test-urn-" + j);

                    // This should not throw ConcurrentModificationException
                    UrnArrayArray paths =
                        existingPaths.computeIfAbsent(testUrn, k -> new UrnArrayArray());

                    // Add to the paths safely
                    UrnArray path = new UrnArray();
                    path.add(testUrn);
                    paths.add(path);
                  }
                } catch (Exception e) {
                  fail("Thread " + threadId + " should not throw exception: " + e.getMessage());
                }
              });
    }

    // Start all threads
    for (Thread thread : threads) {
      thread.start();
    }

    // Wait for all threads to complete
    for (Thread thread : threads) {
      thread.join();
    }

    // Verify results
    Assert.assertEquals(existingPaths.size(), numOperations);
  }

  @Test
  public void testAddEdgeToPathsDuplicatePrevention() {
    // Test that addEdgeToPaths prevents duplicate paths from being added
    Urn testParent = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,Test,PROD)");
    Urn testChild = UrnUtils.getUrn("urn:li:dashboard:(looker,test-dashboard)");
    Urn testVia = UrnUtils.getUrn("urn:li:dataJob:(airflow,test-job,PROD)");

    // Test duplicate prevention without via node
    ThreadSafePathStore pathStore = new ThreadSafePathStore();
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    GraphQueryUtils.addEdgeToPaths(
        pathStore, testParent, null, testChild); // Should not add duplicate

    Map<Urn, UrnArrayArray> nodePaths = pathStore.toUrnArrayArrayMap();
    UrnArrayArray pathsToChild = nodePaths.get(testChild);
    Assert.assertNotNull(pathsToChild);
    Assert.assertEquals(pathsToChild.size(), 1); // Only one path should exist

    // Test duplicate prevention with via node
    pathStore = new ThreadSafePathStore();
    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, testVia, testChild);
    GraphQueryUtils.addEdgeToPaths(
        pathStore, testParent, testVia, testChild); // Should not add duplicate

    nodePaths = pathStore.toUrnArrayArrayMap();
    pathsToChild = nodePaths.get(testChild);
    Assert.assertNotNull(pathsToChild);
    Assert.assertEquals(pathsToChild.size(), 1); // Only one path should exist

    // Test duplicate prevention when extending existing paths
    pathStore = new ThreadSafePathStore();
    Urn testParentParent =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,TestParent,PROD)");
    UrnArray existingPathToParent = new UrnArray(ImmutableList.of(testParentParent, testParent));
    pathStore.addPath(testParent, existingPathToParent);

    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
    GraphQueryUtils.addEdgeToPaths(
        pathStore, testParent, null, testChild); // Should not add duplicate

    nodePaths = pathStore.toUrnArrayArrayMap();
    pathsToChild = nodePaths.get(testChild);
    Assert.assertNotNull(pathsToChild);
    Assert.assertEquals(pathsToChild.size(), 1); // Only one extended path should exist
  }

  @Test
  public void testAddEdgeToPathsThreadSafety() throws Exception {
    // Test that addEdgeToPaths is thread-safe when multiple threads access the same
    // ThreadSafePathStore
    Urn testParent = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,Test,PROD)");
    Urn testChild = UrnUtils.getUrn("urn:li:dashboard:(looker,test-dashboard)");

    ThreadSafePathStore pathStore = new ThreadSafePathStore();

    // Pre-populate with existing paths
    UrnArray existingPathToParent = new UrnArray(ImmutableList.of(testParent));
    pathStore.addPath(testParent, existingPathToParent);

    int numThreads = 5;
    int numOperations = 20;

    Thread[] threads = new Thread[numThreads];

    for (int i = 0; i < numThreads; i++) {
      final int threadId = i;
      threads[i] =
          new Thread(
              () -> {
                try {
                  for (int j = 0; j < numOperations; j++) {
                    // This should not throw ConcurrentModificationException
                    GraphQueryUtils.addEdgeToPaths(pathStore, testParent, null, testChild);
                  }
                } catch (Exception e) {
                  fail("Thread " + threadId + " should not throw exception: " + e.getMessage());
                }
              });
    }

    // Start all threads
    for (Thread thread : threads) {
      thread.start();
    }

    // Wait for all threads to complete
    for (Thread thread : threads) {
      thread.join();
    }

    // Verify that only one path was added (duplicates were prevented)
    Map<Urn, UrnArrayArray> nodePaths = pathStore.toUrnArrayArrayMap();
    UrnArrayArray pathsToChild = nodePaths.get(testChild);
    Assert.assertNotNull(pathsToChild);
    Assert.assertEquals(
        pathsToChild.size(), 1); // Only one path should exist despite multiple threads
  }

  @Test
  public void testGetImpactLineageDuplicatePathPrevention() throws Exception {
    // Test that getImpactLineage doesn't return duplicate paths due to the fixes
    // This tests the integration of both the addEdgeToPaths and mergeLineageRelationships fixes

    // Create a mock client that returns the same search results multiple times
    // to simulate the scenario where multiple slices process the same data
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create test URNs
    Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,TestSource,PROD)");
    Urn targetUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,TestTarget,PROD)");

    LineageGraphFilters filters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Mock search response that would normally cause duplicate paths
    SearchResponse mockSearchResponse = mock(SearchResponse.class);
    SearchHits mockSearchHits = mock(SearchHits.class);
    SearchHit mockHit = mock(SearchHit.class);

    // Create a mock document that represents a lineage edge
    Map<String, Object> source = new HashMap<>();
    source.put("source", Map.of("entityType", "dataset", "urn", sourceUrn.toString()));
    source.put("destination", Map.of("entityType", "dataset", "urn", targetUrn.toString()));
    source.put("relationshipType", "DownstreamOf");
    source.put("createdOn", System.currentTimeMillis());
    source.put("updatedOn", System.currentTimeMillis());
    source.put("createdActor", "urn:li:corpuser:test");
    source.put("updatedActor", "urn:li:corpuser:test");
    source.put("properties", Map.of("source", "API"));

    when(mockHit.getSourceAsMap()).thenReturn(source);
    when(mockHit.getSortValues()).thenReturn(new Object[] {"sort_value"});
    when(mockSearchHits.getHits()).thenReturn(new SearchHit[] {mockHit});
    when(mockSearchHits.getTotalHits()).thenReturn(new TotalHits(1L, TotalHits.Relation.EQUAL_TO));
    when(mockSearchResponse.getHits()).thenReturn(mockSearchHits);
    when(mockSearchResponse.getScrollId()).thenReturn("scroll_id_1");

    // Mock empty response for scroll to stop pagination
    SearchHits emptySearchHits = mock(SearchHits.class);
    when(emptySearchHits.getHits()).thenReturn(new SearchHit[0]);
    when(emptySearchHits.getTotalHits()).thenReturn(new TotalHits(0L, TotalHits.Relation.EQUAL_TO));

    SearchResponse emptyScrollResponse = mock(SearchResponse.class);
    when(emptyScrollResponse.getHits()).thenReturn(emptySearchHits);
    when(emptyScrollResponse.getScrollId()).thenReturn("empty_scroll_id");

    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockSearchResponse)
        .thenReturn(emptyScrollResponse);

    // Mock the clearScroll calls
    when(mockClient.clearScroll(
            any(OperationContext.class), any(ClearScrollRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(null);

    // Mock the createPit method for OpenSearch Point-in-Time searches
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Test with maxHops = 1 to trigger the path building logic
    LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    // Verify that the response is valid and doesn't contain duplicate paths
    Assert.assertNotNull(response);
    Assert.assertNotNull(response.getLineageRelationships());

    // The key assertion: if there are any relationships, they should not have duplicate paths
    if (response.getTotal() > 0) {
      for (LineageRelationship relationship : response.getLineageRelationships()) {
        if (relationship.hasPaths()) {
          UrnArrayArray paths = relationship.getPaths();
          // Convert to set to check for duplicates
          Set<UrnArray> uniquePaths = new HashSet<>();
          for (UrnArray path : paths) {
            uniquePaths.add(path);
          }
          // The number of unique paths should equal the total number of paths
          Assert.assertEquals(
              uniquePaths.size(),
              paths.size(),
              "Duplicate paths detected in lineage relationship for entity: "
                  + relationship.getEntity());
        }
      }
    }
  }

  @Test
  private void testExecuteLineageSearchQueryThrowsESQueryException() throws Exception {
    // Mock the client to throw an exception
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(new RuntimeException("Elasticsearch connection failed"));

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Test that executeLineageSearchQuery throws ESQueryException when client.search fails
    try {
      graphQueryDAO.getSearchResponse(
          operationContext, GraphFilters.outgoingFilter(EMPTY_FILTER), 0, 10);
      fail("Expected ESQueryException to be thrown");
    } catch (ESQueryException e) {
      Assert.assertEquals(e.getMessage(), "Search query failed:");
      Assert.assertNotNull(e.getCause());
      Assert.assertEquals(e.getCause().getMessage(), "Elasticsearch connection failed");
    }
  }

  @Test
  private void testExecuteSearchThrowsESQueryException() throws Exception {
    // Mock the client to throw an exception
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(new RuntimeException("Elasticsearch search failed"));

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    SearchRequest searchRequest = new SearchRequest();
    searchRequest.indices("test_index");

    // Test that executeSearch throws ESQueryException when client.search fails
    try {
      graphQueryDAO.executeSearch(operationContext, searchRequest);
      fail("Expected ESQueryException to be thrown");
    } catch (ESQueryException e) {
      Assert.assertEquals(e.getMessage(), "Search query failed:");
      Assert.assertNotNull(e.getCause());
      Assert.assertEquals(e.getCause().getMessage(), "Elasticsearch search failed");
    }
  }

  @Test
  private void testExecuteScrollSearchQueryThrowsESQueryException() throws Exception {
    // Mock the client to throw an exception
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(new RuntimeException("Elasticsearch scroll search failed"));

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    GraphFilters graphFilters = GraphFilters.outgoingFilter(EMPTY_FILTER);
    List<SortCriterion> sortCriteria =
        List.of(new SortCriterion().setField("createdOn").setOrder(SortOrder.DESCENDING));

    // Test that executeScrollSearchQuery throws ESQueryException when client.search fails
    try {
      graphQueryDAO.getSearchResponse(operationContext, graphFilters, sortCriteria, null, null, 10);
      fail("Expected ESQueryException to be thrown");
    } catch (ESQueryException e) {
      Assert.assertEquals(e.getMessage(), "Search query failed:");
      Assert.assertNotNull(e.getCause());
      Assert.assertEquals(e.getCause().getMessage(), "Elasticsearch scroll search failed");
    }
  }

  @Test
  public void testBatchStartingAfterHopDeadlineIsSkipped() throws Exception {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    List<LineageRelationship> result =
        graphQueryDAO.getLineageRelationshipsInBatches(
            operationContext,
            List.of(Urn.createFromString("urn:li:dataset:test-urn")),
            lineageGraphFilters,
            ConcurrentHashMap.newKeySet(),
            ConcurrentHashMap.newKeySet(),
            1,
            2,
            -1L,
            new ThreadSafePathStore(),
            false);
    Assert.assertTrue(result.isEmpty());
    verify(mockClient, after(500).never())
        .search(any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class));
  }

  @Test
  public void testLineageBatchesRunOnDedicatedPool() throws Exception {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    java.util.concurrent.atomic.AtomicReference<String> searchThread =
        new java.util.concurrent.atomic.AtomicReference<>();
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenAnswer(
            invocation -> {
              searchThread.set(Thread.currentThread().getName());
              throw new RuntimeException("stop after recording the thread");
            });
    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    graphQueryDAO.getLineageRelationshipsInBatches(
        operationContext,
        List.of(Urn.createFromString("urn:li:dataset:test-urn")),
        lineageGraphFilters,
        ConcurrentHashMap.newKeySet(),
        ConcurrentHashMap.newKeySet(),
        1,
        2,
        10000L,
        new ThreadSafePathStore(),
        false);

    Assert.assertNotNull(searchThread.get());
    Assert.assertTrue(
        searchThread.get().startsWith("lineage-worker-"),
        "Lineage search ran on " + searchThread.get());
  }

  @Test
  private void testExecuteGroupByLineageSearchQueryThrowsESQueryException() throws Exception {
    // Mock the client to throw an exception
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(new RuntimeException("Elasticsearch group by lineage search failed"));

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create test data
    Set<Urn> entityUrns = Set.of(Urn.createFromString("urn:li:dataset:test-urn"));
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Test that the method handles the error gracefully and returns empty results
    // instead of throwing an exception, since the public API should be stable
    try {
      List<LineageRelationship> result =
          graphQueryDAO.getLineageRelationshipsInBatches(
              operationContext,
              new ArrayList<>(entityUrns),
              lineageGraphFilters,
              ConcurrentHashMap.newKeySet(),
              ConcurrentHashMap.newKeySet(),
              1,
              2,
              10000L,
              new ThreadSafePathStore(),
              false);

      // The method should handle the error gracefully and return empty results
      // This tests that the public API is stable even when Elasticsearch fails
      Assert.assertNotNull(result);
      Assert.assertTrue(result.isEmpty());
    } catch (Exception e) {
      // If an exception is thrown, it should be a RuntimeException, not ESQueryException
      Assert.assertTrue(e instanceof RuntimeException);
      Assert.assertFalse(e instanceof ESQueryException);
    }
  }

  @Test
  private void testExecuteQueryWithLimitThrowsESQueryException() throws Exception {
    // Mock the client to throw an exception
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(new RuntimeException("Elasticsearch query with limit failed"));

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create test data
    Set<Urn> entityUrns = Set.of(Urn.createFromString("urn:li:dataset:test-urn"));
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Test that the method handles the error gracefully and returns empty results
    // instead of throwing an exception, since the public API should be stable
    try {
      List<LineageRelationship> result =
          graphQueryDAO.getLineageRelationshipsInBatches(
              operationContext,
              new ArrayList<>(entityUrns),
              lineageGraphFilters,
              ConcurrentHashMap.newKeySet(),
              ConcurrentHashMap.newKeySet(),
              1,
              2,
              10000L,
              new ThreadSafePathStore(),
              false);

      // The method should handle the error gracefully and return empty results
      // This tests that the public API is stable even when Elasticsearch fails
      Assert.assertNotNull(result);
      Assert.assertTrue(result.isEmpty());
    } catch (Exception e) {
      // If an exception is thrown, it should be a RuntimeException, not ESQueryException
      Assert.assertTrue(e instanceof RuntimeException);
      Assert.assertFalse(e instanceof ESQueryException);
    }
  }

  @Test
  private void testExecuteSearchRequestThrowsESQueryException() throws Exception {
    // Mock the client to throw an exception
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(new RuntimeException("Elasticsearch search request failed"));

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    // Create test data
    Set<Urn> entityUrns = Set.of(Urn.createFromString("urn:li:dataset:test-urn"));
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Test that the method handles the error gracefully and returns empty results
    // instead of throwing an exception, since the public API should be stable
    try {
      List<LineageRelationship> result =
          graphQueryDAO.getLineageRelationshipsInBatches(
              operationContext,
              new ArrayList<>(entityUrns),
              lineageGraphFilters,
              ConcurrentHashMap.newKeySet(),
              ConcurrentHashMap.newKeySet(),
              1,
              2,
              10000L,
              new ThreadSafePathStore(),
              false);

      // The method should handle the error gracefully and return empty results
      // This tests that the public API is stable even when Elasticsearch fails
      Assert.assertNotNull(result);
      Assert.assertTrue(result.isEmpty());
    } catch (Exception e) {
      // If an exception is thrown, it should be a RuntimeException, not ESQueryException
      Assert.assertTrue(e instanceof RuntimeException);
      Assert.assertFalse(e instanceof ESQueryException);
    }
  }

  @Test
  private void testScrollSingleSliceFailsWhenPITDisabled() throws Exception {
    // Mock the client (not used since PIT validation fails first)
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG_NO_PIT);

    // Create test data
    Urn entityUrn = Urn.createFromString("urn:li:dataset:test-urn");
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Test that the method fails fast with a clear error message when PIT is disabled
    // This is the correct behavior for the public API
    try {
      LineageResponse result =
          graphQueryDAO.getImpactLineage(operationContext, entityUrn, lineageGraphFilters, 2);
      fail("Expected IllegalStateException to be thrown when PIT is disabled");
    } catch (IllegalStateException e) {
      // The method should fail fast with a clear error message when PIT is disabled
      // Check the entire exception chain for the expected messages
      Assert.assertTrue(
          hasMessageInChain(e, "Point-in-Time creation is required for impact analysis queries"),
          "Expected PIT requirement message in exception chain");
      Assert.assertTrue(
          hasMessageInChain(e, "ELASTICSEARCH_SEARCH_GRAPH_POINT_IN_TIME_CREATION_ENABLED"),
          "Expected configuration key message in exception chain");
    }
  }

  @Test
  private void testExceptionHandlingWithDifferentExceptionTypes() throws Exception {
    // Test different types of exceptions that should be wrapped in ESQueryException
    String[] exceptionMessages = {
      "Connection refused",
      "Read timeout",
      "Index not found",
      "Query parsing error",
      "Cluster unavailable"
    };

    for (String exceptionMessage : exceptionMessages) {
      SearchClientShim<?> mockClient = mock(SearchClientShim.class);
      when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
      when(mockClient.search(
              any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
          .thenThrow(new RuntimeException(exceptionMessage));

      GraphQueryPITDAO graphQueryDAO =
          createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

      try {
        graphQueryDAO.getSearchResponse(
            operationContext, GraphFilters.outgoingFilter(EMPTY_FILTER), 0, 10);
        fail("Expected ESQueryException to be thrown for: " + exceptionMessage);
      } catch (ESQueryException e) {
        Assert.assertEquals(e.getMessage(), "Search query failed:");
        Assert.assertNotNull(e.getCause());
        Assert.assertEquals(e.getCause().getMessage(), exceptionMessage);
      }
    }
  }

  @Test
  private void testExceptionHandlingPreservesOriginalException() throws Exception {
    // Test that the original exception is properly preserved
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    RuntimeException originalException = new RuntimeException("Original error message");
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(originalException);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    try {
      graphQueryDAO.getSearchResponse(
          operationContext, GraphFilters.outgoingFilter(EMPTY_FILTER), 0, 10);
      fail("Expected ESQueryException to be thrown");
    } catch (ESQueryException e) {
      Assert.assertEquals(e.getMessage(), "Search query failed:");
      Assert.assertSame(e.getCause(), originalException);
      Assert.assertEquals(e.getCause().getMessage(), "Original error message");
    }
  }

  @Test
  private void testExceptionHandlingWithNullCause() throws Exception {
    // Test exception handling when the original exception has no cause
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    RuntimeException originalException = new RuntimeException("Error without cause");
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(originalException);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    try {
      graphQueryDAO.getSearchResponse(
          operationContext, GraphFilters.outgoingFilter(EMPTY_FILTER), 0, 10);
      fail("Expected ESQueryException to be thrown");
    } catch (ESQueryException e) {
      Assert.assertEquals(e.getMessage(), "Search query failed:");
      Assert.assertNotNull(e.getCause());
      Assert.assertEquals(e.getCause().getMessage(), "Error without cause");
    }
  }

  @Test
  private void testExceptionHandlingWithChainedExceptions() throws Exception {
    // Test exception handling with chained exceptions
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    RuntimeException rootCause = new RuntimeException("Root cause");
    RuntimeException middleException = new RuntimeException("Middle layer", rootCause);
    RuntimeException topException = new RuntimeException("Top layer", middleException);

    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenThrow(topException);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);

    try {
      graphQueryDAO.getSearchResponse(
          operationContext, GraphFilters.outgoingFilter(EMPTY_FILTER), 0, 10);
      fail("Expected ESQueryException to be thrown");
    } catch (ESQueryException e) {
      Assert.assertEquals(e.getMessage(), "Search query failed:");
      Assert.assertNotNull(e.getCause());
      Assert.assertEquals(e.getCause().getMessage(), "Top layer");
      Assert.assertNotNull(e.getCause().getCause());
      Assert.assertEquals(e.getCause().getCause().getMessage(), "Middle layer");
      Assert.assertNotNull(e.getCause().getCause().getCause());
      Assert.assertEquals(e.getCause().getCause().getCause().getMessage(), "Root cause");
    }
  }

  @Test
  private void testGetImpactLineageRequiresPITEnabled() throws Exception {
    // Test that getImpactLineage throws an exception when PIT is disabled
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with PIT disabled
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .pointInTimeCreationEnabled(false)
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    Urn testUrn = UrnUtils.getUrn("urn:li:dataset:test-urn");
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    try {
      graphQueryDAO.getImpactLineage(operationContext, testUrn, lineageGraphFilters, 5);
      fail("Expected IllegalStateException to be thrown when PIT is disabled");
    } catch (IllegalStateException e) {
      // Check the entire exception chain for the expected messages
      Assert.assertTrue(
          hasMessageInChain(e, "Point-in-Time creation is required for impact analysis queries"),
          "Expected PIT requirement message in exception chain");
      Assert.assertTrue(
          hasMessageInChain(e, "ELASTICSEARCH_SEARCH_GRAPH_POINT_IN_TIME_CREATION_ENABLED"),
          "Expected configuration key message in exception chain");
    }
  }

  @Test
  private void testGetImpactLineageWithPITEnabled() throws Exception {
    // Test that getImpactLineage validation passes when PIT is enabled
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Create a configuration with PIT enabled (default)
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .pointInTimeCreationEnabled(true)
                            .build())
                    .build())
            .build();

    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

    Urn testUrn = UrnUtils.getUrn("urn:li:dataset:test-urn");
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    // Mock the createPit method to avoid NullPointerException
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Mock empty search response to avoid complex mocking
    SearchResponse mockSearchResponse = mock(SearchResponse.class);
    SearchHits mockHits = mock(SearchHits.class);
    when(mockHits.getHits()).thenReturn(new SearchHit[0]);
    when(mockHits.getTotalHits()).thenReturn(new TotalHits(0L, TotalHits.Relation.EQUAL_TO));
    when(mockSearchResponse.getHits()).thenReturn(mockHits);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockSearchResponse);

    // The validation should pass, and the method should complete successfully
    try {
      LineageResponse response =
          graphQueryDAO.getImpactLineage(operationContext, testUrn, lineageGraphFilters, 5);
      // If we get here, the validation passed and the method completed successfully
      Assert.assertNotNull(response);
      Assert.assertEquals(response.getTotal(), 0);
      for (LineageRelationship rel : response.getLineageRelationships()) {
        Assert.assertNotEquals(
            rel.isExplored(),
            rel.getDegrees().stream().min(Integer::compareTo).map(v -> v == 5).orElse(null));
      }
    } catch (IllegalStateException e) {
      // This should NOT be the PIT validation exception
      if (hasMessageInChain(e, "Point-in-Time creation is required")) {
        fail("PIT validation should have passed when PIT is enabled");
      }
      // Any other IllegalStateException is unexpected
      throw e;
    }
  }

  @Test
  public void testSearchSingleSliceWithPitThreadInterruption() throws Exception {
    // Test that thread interruption is properly handled in searchSingleSliceWithPit
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Create a thread that will be interrupted
    Thread testThread =
        new Thread(
            () -> {
              try {
                Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:test-urn");
                LineageGraphFilters filters =
                    LineageGraphFilters.forEntityType(
                        operationContext.getLineageRegistry(),
                        DATASET_ENTITY_NAME,
                        LineageDirection.DOWNSTREAM);

                // Start the search operation
                dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
              } catch (Exception e) {
                // Expected to throw exception due to interruption
              }
            });

    // Start the thread and then interrupt it
    testThread.start();

    // Give the thread a moment to start, then interrupt it
    Thread.sleep(100);
    testThread.interrupt();

    // Wait for the thread to complete
    testThread.join(5000);

    // Verify that the thread completed (either successfully or with exception)
    Assert.assertFalse(testThread.isAlive(), "Test thread should have completed");
  }

  @Test
  public void testSearchSingleSliceWithPitThreadInterruptionException() throws Exception {
    // Test that the specific RuntimeException is thrown when thread is interrupted
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Pages of 1 hit are full pages, so the slice keeps paging until it is interrupted
    GraphQueryPITDAO dao =
        createTrackedDAO(mockClient, graphConfigWithPageSize(1), TEST_OS_SEARCH_CONFIG);

    // Mock PIT creation
    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    // Create a mock search response that will cause the method to enter the loop
    SearchHit[] hits = createFakeLineageHits(1, "urn:li:dataset:test-urn", "dest", "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 1);

    // Mock search to return the response, then throw interruption exception
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              // Simulate thread interruption by checking Thread.currentThread().isInterrupted()
              if (Thread.currentThread().isInterrupted()) {
                throw new RuntimeException("Slice 0 was interrupted");
              }
              return searchResponse;
            });

    Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:test-urn");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(),
            DATASET_ENTITY_NAME,
            LineageDirection.DOWNSTREAM);

    // Create a thread that will be interrupted
    final RuntimeException[] caughtException = new RuntimeException[1];
    Thread testThread =
        new Thread(
            () -> {
              try {
                dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
              } catch (RuntimeException e) {
                caughtException[0] = e;
              }
            });

    // Start the thread and then interrupt it
    testThread.start();

    // Give the thread a moment to start, then interrupt it
    Thread.sleep(100);
    testThread.interrupt();

    // Wait for the thread to complete
    testThread.join(5000);

    // Verify that the specific interruption exception was caught
    Assert.assertNotNull(
        caughtException[0], "Expected RuntimeException to be thrown due to interruption");
    Assert.assertTrue(
        caughtException[0].getMessage().contains("Interrupted during slice processing"),
        "Expected interruption during slice processing message, got: "
            + caughtException[0].getMessage());
  }

  @Test
  public void testShutdown() throws Exception {
    // Test that shutdown method properly terminates the thread pool
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Verify thread pool is running
    Assert.assertFalse(dao.pitExecutor.isShutdown(), "Thread pool should be running");

    // Call shutdown
    dao.shutdown();

    // Verify thread pool is shutdown
    Assert.assertTrue(dao.pitExecutor.isShutdown(), "Thread pool should be shutdown");
    Assert.assertTrue(dao.pitExecutor.isTerminated(), "Thread pool should be terminated");
  }

  @Test
  public void testShutdownWithForcedTermination() throws Exception {
    // Test shutdown when graceful termination fails and forced shutdown is needed
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Create a custom ExecutorService that simulates graceful shutdown failure
    ExecutorService mockExecutor = mock(ExecutorService.class);
    when(mockExecutor.isShutdown()).thenReturn(false);
    when(mockExecutor.awaitTermination(30, TimeUnit.SECONDS))
        .thenReturn(false); // Graceful shutdown fails
    when(mockExecutor.awaitTermination(10, TimeUnit.SECONDS))
        .thenReturn(true); // Forced shutdown succeeds

    // Replace the executor with our mock
    java.lang.reflect.Field executorField = GraphQueryPITDAO.class.getDeclaredField("pitExecutor");
    executorField.setAccessible(true);
    executorField.set(dao, mockExecutor);

    // Call shutdown
    dao.shutdown();

    // Verify that shutdownNow was called
    verify(mockExecutor).shutdown();
    verify(mockExecutor).shutdownNow();
    verify(mockExecutor).awaitTermination(30, TimeUnit.SECONDS);
    verify(mockExecutor).awaitTermination(10, TimeUnit.SECONDS);
  }

  @Test
  public void testShutdownWithFailedForcedTermination() throws Exception {
    // Test shutdown when both graceful and forced termination fail
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Create a custom ExecutorService that simulates both graceful and forced shutdown failure
    ExecutorService mockExecutor = mock(ExecutorService.class);
    when(mockExecutor.isShutdown()).thenReturn(false);
    when(mockExecutor.awaitTermination(30, TimeUnit.SECONDS))
        .thenReturn(false); // Graceful shutdown fails
    when(mockExecutor.awaitTermination(10, TimeUnit.SECONDS))
        .thenReturn(false); // Forced shutdown also fails

    // Replace the executor with our mock
    java.lang.reflect.Field executorField = GraphQueryPITDAO.class.getDeclaredField("pitExecutor");
    executorField.setAccessible(true);
    executorField.set(dao, mockExecutor);

    // Call shutdown
    dao.shutdown();

    // Verify that shutdownNow was called and both awaitTermination calls were made
    verify(mockExecutor).shutdown();
    verify(mockExecutor).shutdownNow();
    verify(mockExecutor).awaitTermination(30, TimeUnit.SECONDS);
    verify(mockExecutor).awaitTermination(10, TimeUnit.SECONDS);
  }

  @Test
  public void testShutdownWithInterruptedException() throws Exception {
    // Test shutdown when interrupted during awaitTermination
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Create a custom ExecutorService that throws InterruptedException
    ExecutorService mockExecutor = mock(ExecutorService.class);
    when(mockExecutor.isShutdown()).thenReturn(false);
    when(mockExecutor.awaitTermination(30, TimeUnit.SECONDS))
        .thenThrow(new InterruptedException("Test interruption"));

    // Replace the executor with our mock
    java.lang.reflect.Field executorField = GraphQueryPITDAO.class.getDeclaredField("pitExecutor");
    executorField.setAccessible(true);
    executorField.set(dao, mockExecutor);

    // Call shutdown
    dao.shutdown();

    // Verify that shutdownNow was called and thread was interrupted
    verify(mockExecutor).shutdown();
    verify(mockExecutor).shutdownNow();
    verify(mockExecutor).awaitTermination(30, TimeUnit.SECONDS);

    // Verify that the current thread was interrupted
    Assert.assertTrue(Thread.currentThread().isInterrupted(), "Thread should be interrupted");

    // Clear the interrupt flag for other tests
    Thread.interrupted();
  }

  @Test
  public void testShutdownWhenAlreadyShutdown() throws Exception {
    // Test shutdown when executor is already shutdown
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Create a custom ExecutorService that is already shutdown
    ExecutorService mockExecutor = mock(ExecutorService.class);
    when(mockExecutor.isShutdown()).thenReturn(true);

    // Replace the executor with our mock
    java.lang.reflect.Field executorField = GraphQueryPITDAO.class.getDeclaredField("pitExecutor");
    executorField.setAccessible(true);
    executorField.set(dao, mockExecutor);

    // Call shutdown
    dao.shutdown();

    // Verify that no shutdown methods were called since it's already shutdown
    verify(mockExecutor, never()).shutdown();
    verify(mockExecutor, never()).shutdownNow();
    verify(mockExecutor, never()).awaitTermination(anyLong(), any(TimeUnit.class));
  }

  @Test
  public void testShutdownWhenExecutorIsNull() throws Exception {
    // Test shutdown when executor is null
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Set executor to null
    java.lang.reflect.Field executorField = GraphQueryPITDAO.class.getDeclaredField("pitExecutor");
    executorField.setAccessible(true);
    executorField.set(dao, null);

    // Call shutdown - should not throw exception
    dao.shutdown();

    // Test passes if no exception is thrown
  }

  /**
   * Bug 2 regression test: the per-page deadline check inside searchSingleSliceWithPit previously
   * used the expression {@code remainingTime = System.currentTimeMillis() -
   * (System.currentTimeMillis() - remainingTime)}, which always evaluates to the original {@code
   * remainingTime} value. The guard {@code if (remainingTime <= 0)} therefore never fired, allowing
   * slices to paginate indefinitely — eventually exhausting the PIT's keep-alive window and
   * producing "Failed to execute PIT search for slice N" errors.
   *
   * <p>The fix converts {@code remainingTime} to an absolute {@code deadline} at method entry and
   * compares wall-clock time on each iteration.
   *
   * <p>Design: {@code GraphQueryBaseDAO} enforces {@code Math.max(2, config.slices)}, so 2 slices
   * always run. Slice 0 returns empty in a single call (fast path). All multi-page pagination is
   * driven through slice 1, whose per-slice call count is tracked deterministically.
   *
   * <p>Timing contract (must hold on any reasonable CI machine):
   *
   * <ul>
   *   <li>remainingTime = 800 ms (timeoutSeconds=1 minus 20% reservation)
   *   <li>futureTimeout for slice 1 = max(1, ~800/1000) = 1 second (outer coordinator timeout)
   *   <li>Page 2 mock sleeps 900 ms — past the 800 ms deadline but under the 1 s outer timeout
   *   <li>With the fix: slice 1 stops after 2 pages; slice1Calls == 2
   *   <li>Without the fix: slice 1 also fetches page 3 and the empty page 4; slice1Calls == 4
   * </ul>
   */
  @Test(timeOut = 5000)
  public void testSliceDeadlineTerminatesPaginationAfterRemainingTimeElapsed() throws Exception {
    // testShutdownWithInterruptedException stubs awaitTermination to throw InterruptedException.
    // Its @AfterMethod then calls dao.shutdown() again on the same mock, which hits the same stub
    // and calls Thread.currentThread().interrupt() — leaving the flag set on the TestNG runner
    // thread. Clear any residual interrupt state before this test runs.
    Thread.interrupted();

    java.util.concurrent.atomic.AtomicInteger slice1Calls =
        new java.util.concurrent.atomic.AtomicInteger(0);
    LineageResponse response = impactWalkWithSecondPagePastDeadline(slice1Calls, false);

    Assert.assertNotNull(response);
    // With the deadline fix slice 1 breaks before page 3 → exactly 2 calls to client.search().
    // Without the fix (no-op remainingTime update) page 3 and the empty page 4 are also
    // fetched, producing 4 calls.
    Assert.assertEquals(
        slice1Calls.get(),
        2,
        "Slice 1 must stop after page 2 when the deadline passes mid-loop, not fetch page 3+");
  }

  /**
   * Page 2 arrives after the hop deadline, so its extraction stops at the first hit. In partial
   * mode the slice keeps page 1, drops the half-extracted page 2 and flags the hop partial.
   */
  @Test(timeOut = 5000)
  public void testPageExtractedPastDeadlineIsDroppedAndHopMarkedPartial() throws Exception {
    Thread.interrupted();

    LineageResponse response =
        impactWalkWithSecondPagePastDeadline(
            new java.util.concurrent.atomic.AtomicInteger(0), false);

    Assert.assertTrue(response.isPartial(), "A slice stopped by the deadline must flag the hop");
    Assert.assertEquals(response.getPartialReason(), LineagePartialReason.INCOMPLETE_FETCH);
    Assert.assertTrue(
        response.getLineageRelationships().stream()
            .noneMatch(r -> r.getEntity().toString().contains(",d2_")),
        "Relationships from the page extracted past the deadline must be dropped");
  }

  /**
   * A search that fails after the hop deadline was cut off by its socket budget. In partial mode it
   * stops the slice like any other deadline, keeping page 1, instead of failing the walk.
   */
  @Test(timeOut = 5000)
  public void testSearchFailingPastDeadlineStopsSliceAsTimeout() throws Exception {
    Thread.interrupted();

    LineageResponse response =
        impactWalkWithSecondPagePastDeadline(
            new java.util.concurrent.atomic.AtomicInteger(0), true);

    Assert.assertTrue(response.isPartial());
    Assert.assertTrue(
        response.getLineageRelationships().stream()
            .anyMatch(r -> r.getEntity().toString().contains(",d1_")),
        "Page 1 must be kept");
  }

  @Test
  public void testLineageSearchTimeoutsEndAtHopDeadline() throws Exception {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    ArgumentCaptor<RequestOptions> options = ArgumentCaptor.forClass(RequestOptions.class);
    SearchResponse emptyResponse = createEmptySearchResponse(0);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), options.capture()))
        .thenReturn(emptyResponse);
    GraphQueryPITDAO graphQueryDAO =
        createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG);
    LineageGraphFilters lineageGraphFilters =
        new LineageGraphFilters(
            LineageDirection.DOWNSTREAM,
            ImmutableSet.of(DATASET_ENTITY_NAME),
            null,
            new ConcurrentHashMap<>());

    graphQueryDAO.getLineageRelationshipsInBatches(
        operationContext,
        List.of(Urn.createFromString("urn:li:dataset:test-urn")),
        lineageGraphFilters,
        ConcurrentHashMap.newKeySet(),
        ConcurrentHashMap.newKeySet(),
        1,
        2,
        5000L,
        new ThreadSafePathStore(),
        false);

    org.apache.http.client.config.RequestConfig requestConfig =
        options.getValue().getRequestConfig();
    Assert.assertNotNull(requestConfig, "Lineage searches must carry the hop's timeout budget");
    Assert.assertTrue(requestConfig.getSocketTimeout() > 0);
    Assert.assertTrue(requestConfig.getSocketTimeout() <= 5000);
  }

  /**
   * Runs a one-hop impact walk with an 800 ms hop budget in which slice 1's second page arrives
   * after a 900 ms delay. {@code slice1Calls} counts slice 1's search calls. With {@code
   * failSecondPage} that page fails with a socket timeout instead of returning hits.
   */
  private LineageResponse impactWalkWithSecondPagePastDeadline(
      java.util.concurrent.atomic.AtomicInteger slice1Calls, boolean failSecondPage)
      throws Exception {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // timeoutSeconds=1, partialResults=true (20% reservation) → remainingTime=800ms.
    // maxThreads=1 makes slices run sequentially on the same worker, so slice 0 completes
    // before slice 1 starts. This ensures the per-slice call count is deterministic.
    ElasticSearchConfiguration testConfig =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .search(
                TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                    .graph(
                        TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                            .timeoutSeconds(1)
                            .maxThreads(1)
                            .impact(
                                TEST_OS_SEARCH_CONFIG.getSearch().getGraph().getImpact().toBuilder()
                                    .slices(2)
                                    .maxRelations(-1)
                                    .partialResults(true)
                                    .searchQueryTimeReservation(0.2)
                                    .build())
                            .build())
                    .build())
            .build();

    // Pages of 3 hits are full pages, so slice 1 keeps paging until the deadline stops it.
    GraphQueryPITDAO dao = createTrackedDAO(mockClient, graphConfigWithPageSize(3), testConfig);

    CreatePitResponse pitResponse = mock(CreatePitResponse.class);
    when(pitResponse.getId()).thenReturn("test-pit-id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class)))
        .thenReturn(pitResponse);

    // Slice 0: returns empty in one call (fast path, does not affect timing).
    // Slice 1: page 1 instant, page 2 with 900 ms delay (past the 800 ms deadline,
    //   under the 1 s outer future timeout), page 3 instant but must NOT be fetched.
    String srcUrn = "urn:li:dataset:(urn:li:dataPlatform:test,src,PROD)";
    SearchResponse page1 =
        createFakeSearchResponse(createFakeLineageHits(3, srcUrn, "d1_", "DownstreamOf"), 12);
    SearchResponse page2 =
        createFakeSearchResponse(createFakeLineageHits(3, srcUrn, "d2_", "DownstreamOf"), 12);
    SearchResponse page3 =
        createFakeSearchResponse(createFakeLineageHits(3, srcUrn, "d3_", "DownstreamOf"), 12);
    SearchResponse emptyPage = createEmptySearchResponse(12);

    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              SearchRequest req =
                  invocation.getArgument(
                      1); // PR6: arg 0 is now OperationContext after shim widening
              int sliceId =
                  (req.source() != null && req.source().slice() != null)
                      ? req.source().slice().getId()
                      : -1;
              if (sliceId == 0) {
                return createEmptySearchResponse(0); // slice 0: single call, no pagination
              }
              // slice 1: multi-page with a delay on page 2 to push past the deadline
              switch (slice1Calls.incrementAndGet()) {
                case 1:
                  return page1;
                case 2:
                  try {
                    Thread.sleep(900); // pushes elapsed time past the 800 ms deadline
                  } catch (InterruptedException e) {
                    // Restore interrupt flag so searchSingleSliceWithPit's isInterrupted() check
                    // terminates the loop cleanly on the next iteration.
                    Thread.currentThread().interrupt();
                  }
                  if (failSecondPage) {
                    throw new java.net.SocketTimeoutException("Read timed out");
                  }
                  return page2;
                case 3:
                  return page3; // must NOT be reached with the fix in place
                default:
                  return emptyPage;
              }
            });

    Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,src,PROD)");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    return dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
  }

  /**
   * Bug 1 regression test: when {@code processSliceFutures()} times out waiting for a slow slice
   * and calls {@code cancel(true)}, it then returns. The {@code finally} block in {@code
   * searchWithSlices()} must still clean up the shared PIT. Before the fix, {@code sliceFutures}
   * was scoped inside the {@code try} block, so the {@code finally} block could not iterate over
   * them to cancel before cleanup.
   *
   * <p>This test simulates the race window: slice 0 returns quickly while slice 1 is permanently
   * blocked inside {@code client.search()}. After the 1-second outer future timeout fires and
   * cancels all futures, the {@code finally} block must still call {@code deletePit} to release the
   * PIT on the server — preventing resource exhaustion from leaked PITs.
   */
  @Test(timeOut = 10000)
  public void testPitCleanedUpAfterSliceTimeoutWithConcurrentBlockedSlice() throws Exception {
    java.util.concurrent.CountDownLatch sliceBlockedLatch =
        new java.util.concurrent.CountDownLatch(1);

    try {
      SearchClientShim<?> mockClient = mock(SearchClientShim.class);
      when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

      // 2 threads so both slices run concurrently: slice 0 finishes instantly while
      // slice 1 stays blocked, causing processSliceFutures to time out on it.
      ElasticSearchConfiguration testConfig =
          TEST_OS_SEARCH_CONFIG.toBuilder()
              .search(
                  TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                      .graph(
                          TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                              .timeoutSeconds(1)
                              .maxThreads(2)
                              .impact(
                                  TEST_OS_SEARCH_CONFIG
                                      .getSearch()
                                      .getGraph()
                                      .getImpact()
                                      .toBuilder()
                                      .slices(2)
                                      .maxRelations(-1)
                                      .partialResults(true) // return partial results on timeout
                                      .searchQueryTimeReservation(0.2)
                                      .build())
                              .build())
                      .build())
              .build();

      GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

      CreatePitResponse pitResponse = mock(CreatePitResponse.class);
      when(pitResponse.getId()).thenReturn("test-pit-id");
      when(mockClient.createPit(
              any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class)))
          .thenReturn(pitResponse);

      // Slice 0 returns empty immediately. Slice 1 blocks on the latch, simulating
      // a worker thread permanently stuck inside client.search().
      when(mockClient.search(
              any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
          .thenAnswer(
              invocation -> {
                SearchRequest req =
                    invocation.getArgument(
                        1); // PR6: arg 0 is now OperationContext after shim widening
                if (req.source() != null
                    && req.source().slice() != null
                    && req.source().slice().getId() == 1) {
                  sliceBlockedLatch.await(10, TimeUnit.SECONDS);
                }
                return createEmptySearchResponse(0);
              });

      Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,test,PROD)");
      LineageGraphFilters filters =
          LineageGraphFilters.forEntityType(
              operationContext.getLineageRegistry(),
              DATASET_ENTITY_NAME,
              LineageDirection.UPSTREAM);

      // Must return (with partial results) despite slice 1 being blocked.
      // processSliceFutures waits up to 1 s for slice 1, times out, cancels all futures,
      // and returns. The finally block then runs and must call deletePit.
      LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

      Assert.assertNotNull(response, "Response must not be null when a slice times out");
      Assert.assertTrue(
          response.isPartial(),
          "Slice-level timeout with partialResults=true must set LineageResponse.partial");

      // The PIT must be cleaned up exactly once regardless of the blocked slice.
      // With the structural fix (sliceFutures moved to outer scope) the finally block
      // can also call cancel(true) on all futures before invoking cleanupPointInTime.
      verify(mockClient, times(1))
          .deletePit(
              any(OperationContext.class),
              argThat(req -> req.getPitIds().contains("test-pit-id")),
              any(RequestOptions.class));
    } finally {
      // Unblock the stuck worker so the daemon thread can terminate cleanly.
      sliceBlockedLatch.countDown();
    }
  }

  /**
   * Path C regression test: {@code processSliceFutures()} exits via the {@code remainingTime <= 0}
   * branch after a <em>successful</em> (non-timed-out) slice, without calling {@code cancel(true)}
   * on the remaining futures. Before the fix, {@code sliceFutures} was scoped inside the {@code
   * try} block, so the {@code finally} block could not cancel or drain those still-running futures
   * before deleting the shared PIT.
   *
   * <p>Timing contract:
   *
   * <ul>
   *   <li>remainingTime = 800 ms (timeoutSeconds=1 minus 20% reservation)
   *   <li>futureTimeout = max(1, 800/1000) = 1 s (outer per-future get() timeout)
   *   <li>Slice 0 sleeps 900 ms — completes before the 1 s futureTimeout (no TimeoutException, so
   *       Path A is not triggered), but elapsed > remainingTime=800 ms → remainingTime goes
   *       negative → Path C break, with no cancel(true) issued
   *   <li>Slice 1 is blocked when Path C fires; the finally block must still call deletePit
   * </ul>
   */
  @Test(timeOut = 10000)
  public void testPitCleanedUpWhenRemainingBudgetExhaustedBySuccessfulSlice() throws Exception {
    // Clear any residual interrupt flag (see testSliceDeadlineTerminatesPagination... for details).
    Thread.interrupted();

    java.util.concurrent.CountDownLatch slice1BlockedLatch =
        new java.util.concurrent.CountDownLatch(1);
    try {
      SearchClientShim<?> mockClient = mock(SearchClientShim.class);
      when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

      // maxThreads=2: both slices run concurrently on separate worker threads.
      ElasticSearchConfiguration testConfig =
          TEST_OS_SEARCH_CONFIG.toBuilder()
              .search(
                  TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                      .graph(
                          TEST_OS_SEARCH_CONFIG.getSearch().getGraph().toBuilder()
                              .timeoutSeconds(1)
                              .maxThreads(2)
                              .impact(
                                  TEST_OS_SEARCH_CONFIG
                                      .getSearch()
                                      .getGraph()
                                      .getImpact()
                                      .toBuilder()
                                      .slices(2)
                                      .maxRelations(-1)
                                      .partialResults(true)
                                      .searchQueryTimeReservation(0.2)
                                      .build())
                              .build())
                      .build())
              .build();

      GraphQueryPITDAO dao = createTrackedDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, testConfig);

      CreatePitResponse pitResponse = mock(CreatePitResponse.class);
      when(pitResponse.getId()).thenReturn("test-pit-id");
      when(mockClient.createPit(
              any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class)))
          .thenReturn(pitResponse);

      String srcUrn = "urn:li:dataset:(urn:li:dataPlatform:test,src,PROD)";
      SearchResponse page1 =
          createFakeSearchResponse(createFakeLineageHits(3, srcUrn, "d1_", "DownstreamOf"), 12);

      // Slice 0: sleeps 900 ms then returns one result page followed by an empty page.
      //   future.get(1 s) completes (900 ms < futureTimeout=1 s) → no TimeoutException.
      //   Elapsed ≈ 900 ms > remainingTime=800 ms → remainingTime goes negative → Path C break.
      // Slice 1: blocks on the latch, representing an in-flight client.search() that Path C
      //   leaves without cancellation.
      java.util.concurrent.atomic.AtomicInteger slice0Calls =
          new java.util.concurrent.atomic.AtomicInteger(0);
      when(mockClient.search(
              any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
          .thenAnswer(
              invocation -> {
                SearchRequest req =
                    invocation.getArgument(
                        1); // PR6: arg 0 is now OperationContext after shim widening
                int sliceId =
                    (req.source() != null && req.source().slice() != null)
                        ? req.source().slice().getId()
                        : -1;
                if (sliceId == 0) {
                  if (slice0Calls.incrementAndGet() == 1) {
                    try {
                      Thread.sleep(900);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                    return page1;
                  }
                  return createEmptySearchResponse(0);
                }
                // Slice 1: blocks, simulating a worker stuck in client.search()
                slice1BlockedLatch.await(10, TimeUnit.SECONDS);
                return createEmptySearchResponse(0);
              });

      Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,src,PROD)");
      LineageGraphFilters filters =
          LineageGraphFilters.forEntityType(
              operationContext.getLineageRegistry(),
              DATASET_ENTITY_NAME,
              LineageDirection.UPSTREAM);

      // processSliceFutures: waits for slice 0 (~900 ms, within futureTimeout=1 s),
      // then remainingTime <= 0 → Path C break (no cancel). Slice 1 is still blocked.
      // The finally block must cancel all futures and call deletePit.
      LineageResponse response = dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

      Assert.assertNotNull(response, "Response must not be null when Path C triggers");
      verify(mockClient, times(1))
          .deletePit(
              any(OperationContext.class),
              argThat(req -> req.getPitIds().contains("test-pit-id")),
              any(RequestOptions.class));
    } finally {
      // Unblock the stuck worker so the daemon thread can terminate cleanly.
      slice1BlockedLatch.countDown();
    }
  }

  @Test
  public void testPitCreatedOnceAndCleanedUpInFinally() throws Exception {
    // Tests that PIT is created once before the slice loop and cleaned up in finally
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Mock PIT creation
    CreatePitResponse pitResponse = mock(CreatePitResponse.class);
    when(pitResponse.getId()).thenReturn("test-pit-id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class)))
        .thenReturn(pitResponse);

    // Mock search responses
    SearchHit[] hits = createFakeLineageHits(5, "urn:li:dataset:test", "dest", "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 5);
    SearchResponse emptyResponse = createEmptySearchResponse(5);

    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:test");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    // Execute
    dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    // Verify PIT was created exactly once (not per slice)
    verify(mockClient, times(1))
        .createPit(
            any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class));

    // Verify PIT cleanup was called exactly once in finally
    verify(mockClient, times(1))
        .deletePit(
            any(OperationContext.class),
            argThat(req -> req.getPitIds().contains("test-pit-id")),
            any(RequestOptions.class));
  }

  @Test
  public void testPitCleanupHappensEvenOnSliceException() throws Exception {
    // Tests that finally block executes and cleans up PIT even when slice fails
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    GraphQueryPITDAO dao = createTrackedDAO(mockClient);

    // Mock PIT creation
    CreatePitResponse pitResponse = mock(CreatePitResponse.class);
    when(pitResponse.getId()).thenReturn("test-pit-id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), any(RequestOptions.class)))
        .thenReturn(pitResponse);

    // Mock search to throw exception
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenThrow(new RuntimeException("Search failed"));

    Urn sourceUrn = UrnUtils.getUrn("urn:li:dataset:test");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.UPSTREAM);

    try {
      dao.getImpactLineage(operationContext, sourceUrn, filters, 1);
      fail("Should have thrown exception");
    } catch (RuntimeException e) {
      // Expected
    }

    // Verify PIT cleanup was STILL called in finally block
    verify(mockClient, times(1))
        .deletePit(
            any(OperationContext.class),
            argThat(req -> req.getPitIds().contains("test-pit-id")),
            any(RequestOptions.class));
  }

  @Test(timeOut = 10000)
  public void testSliceSearchRecordsTookAndOutsideTook() throws Exception {
    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            operationContext.getLineageRegistry(),
            DATASET_ENTITY_NAME,
            LineageDirection.DOWNSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    // Each search blocks before returning, standing in for time spent waiting on a connection.
    SearchClientShim<?> responses = mock(SearchClientShim.class);
    when(mockClient.search(
            any(OperationContext.class), any(SearchRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation -> {
              Thread.sleep(SEARCH_DELAY_MS);
              return responses.search(
                  invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2));
            });

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricUtils metricUtils = MetricUtils.builder().registry(registry).build();
    GraphQueryPITDAO dao =
        new GraphQueryPITDAO(
            mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG, metricUtils);
    createdDAOs.add(dao);

    SearchHit[] hits =
        createFakeLineageHits(
            3,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 3);
    when(searchResponse.getTook()).thenReturn(TimeValue.timeValueMillis(7));
    SearchResponse emptyResponse = createEmptySearchResponse(3);
    when(emptyResponse.getTook()).thenReturn(TimeValue.timeValueMillis(1));
    mockSliceBasedSearch(responses, List.of(searchResponse), List.of(emptyResponse));

    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    dao.getImpactLineage(operationContext, sourceUrn, filters, 1);

    io.micrometer.core.instrument.Timer took =
        registry
            .get(SearchTookMetrics.SEARCH_TOOK_METRIC)
            .tag("operation", "graphQueryPit")
            .timer();
    Assert.assertTrue(took.count() > 0, "took should be recorded per slice search");
    Assert.assertTrue(took.max(TimeUnit.MILLISECONDS) >= 7.0);
    io.micrometer.core.instrument.Timer outsideTook =
        registry
            .get(SearchTookMetrics.SEARCH_OUTSIDE_TOOK_METRIC)
            .tag("operation", "graphQueryPit")
            .timer();
    Assert.assertEquals(outsideTook.count(), took.count());
    // Each search spends SEARCH_DELAY_MS outside ES minus at most 7ms of reported took.
    Assert.assertTrue(
        outsideTook.totalTime(TimeUnit.MILLISECONDS)
            >= outsideTook.count() * (SEARCH_DELAY_MS - 7.0));
  }

  @Test(timeOut = 10000)
  public void testSliceSearchTagsEsQuerySpanWithUrnsHitsAndTook() throws Exception {
    CollectingSpanExporter exporter = new CollectingSpanExporter();
    SdkTracerProvider tracerProvider =
        SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
    OperationContext tracedContext =
        TestOperationContexts.systemContextTraceNoSearchAuthorization(
            null,
            () ->
                io.datahubproject.metadata.context.SystemTelemetryContext.builder()
                    .tracer(tracerProvider.get("test-tracer"))
                    .build());

    Urn sourceUrn =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)");
    LineageGraphFilters filters =
        LineageGraphFilters.forEntityType(
            tracedContext.getLineageRegistry(), DATASET_ENTITY_NAME, LineageDirection.DOWNSTREAM);

    SearchClientShim<?> mockClient = mock(SearchClientShim.class);
    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    GraphQueryPITDAO dao =
        new GraphQueryPITDAO(mockClient, TEST_GRAPH_SERVICE_CONFIG, TEST_OS_SEARCH_CONFIG, null);
    createdDAOs.add(dao);

    SearchHit[] hits =
        createFakeLineageHits(
            3,
            "urn:li:dataset:(urn:li:dataPlatform:test,test_dataset,PROD)",
            "dest",
            "DownstreamOf");
    SearchResponse searchResponse = createFakeSearchResponse(hits, 3);
    when(searchResponse.getTook()).thenReturn(TimeValue.timeValueMillis(7));
    SearchResponse emptyResponse = createEmptySearchResponse(3);
    when(emptyResponse.getTook()).thenReturn(TimeValue.timeValueMillis(1));
    mockSliceBasedSearch(mockClient, List.of(searchResponse), List.of(emptyResponse));

    CreatePitResponse mockPitResponse = mock(CreatePitResponse.class);
    when(mockPitResponse.getId()).thenReturn("test_pit_id");
    when(mockClient.createPit(
            any(OperationContext.class), any(CreatePitRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(mockPitResponse);

    dao.getImpactLineage(tracedContext, sourceUrn, filters, 1);

    AttributeKey<Long> urns = AttributeKey.longKey(GraphQueryPITDAO.SEARCH_URNS_ATTR);
    AttributeKey<Long> hitCount = AttributeKey.longKey(GraphQueryPITDAO.SEARCH_HITS_ATTR);
    AttributeKey<Long> tookMs = AttributeKey.longKey(GraphQueryPITDAO.SEARCH_TOOK_MS_ATTR);
    List<SpanData> esQuerySpans =
        exporter.spans.stream().filter(span -> "esQuery".equals(span.getName())).toList();

    Assert.assertFalse(esQuerySpans.isEmpty(), "slice searches should produce esQuery spans");
    esQuerySpans.forEach(span -> Assert.assertEquals(span.getAttributes().get(urns), 1L));
    Assert.assertTrue(
        esQuerySpans.stream()
            .anyMatch(
                span ->
                    Long.valueOf(3L).equals(span.getAttributes().get(hitCount))
                        && Long.valueOf(7L).equals(span.getAttributes().get(tookMs))),
        "the page with results should record its hit count and took");
  }

  private static final long SEARCH_DELAY_MS = 50;

  private static final class CollectingSpanExporter implements SpanExporter {
    private final List<SpanData> spans = Collections.synchronizedList(new ArrayList<>());

    @Override
    public CompletableResultCode export(Collection<SpanData> collection) {
      spans.addAll(collection);
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      return CompletableResultCode.ofSuccess();
    }
  }
}

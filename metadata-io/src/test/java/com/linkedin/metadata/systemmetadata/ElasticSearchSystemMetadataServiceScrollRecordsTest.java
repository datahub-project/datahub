package com.linkedin.metadata.systemmetadata;

import static io.datahubproject.test.systemmetadata.SystemMetadataServiceTestUtils.elasticSearchService;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchAfterWrapper;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The Elasticsearch side of the store-neutral record scan used by entity consistency checks. It
 * must send the index the same query, scroll arguments and count that the checks sent before the
 * scan went through {@link SystemMetadataService}.
 */
public class ElasticSearchSystemMetadataServiceScrollRecordsTest {

  private static final Urn URN_1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)");
  private static final Urn URN_2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,b,PROD)");

  private ESSystemMetadataDAO dao;
  private ElasticSearchSystemMetadataService service;
  private OperationContext opContext;

  @BeforeMethod
  public void setUp() {
    dao = mock(ESSystemMetadataDAO.class);
    service = elasticSearchService(dao);
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
  }

  private static SystemMetadataScrollRequest.SystemMetadataScrollRequestBuilder request() {
    return SystemMetadataScrollRequest.builder().entityType("dataset").batchSize(100);
  }

  // ==========================================================================
  // Query: the same query the consistency checks built
  // ==========================================================================

  @Test
  public void testQueryMatchesTheQueryConsistencyChecksBuiltWithEveryCondition() {
    Set<Urn> urns = new LinkedHashSet<>(List.of(URN_1, URN_2));
    Set<String> aspects = new LinkedHashSet<>(List.of("datasetKey", "status"));

    BoolQueryBuilder query =
        SystemMetadataScrollQueries.toQuery(
            request()
                .urns(urns)
                .aspectNames(aspects)
                .minAspectTimeMs(1000L)
                .maxAspectTimeMs(2000L)
                .build());

    assertEquals(
        query.toString(), consistencyQueryBeforeTheSeam("dataset", urns, aspects, 1000L, 2000L));
  }

  @Test
  public void testQueryMatchesWithASingleAspectAndOneBound() {
    BoolQueryBuilder query =
        SystemMetadataScrollQueries.toQuery(
            request().aspectNames(Set.of("datasetKey")).minAspectTimeMs(1000L).build());

    assertEquals(
        query.toString(),
        consistencyQueryBeforeTheSeam("dataset", null, Set.of("datasetKey"), 1000L, null));
  }

  @Test
  public void testQueryMatchesWithoutOptionalConditions() {
    BoolQueryBuilder query = SystemMetadataScrollQueries.toQuery(request().build());

    assertEquals(
        query.toString(), consistencyQueryBeforeTheSeam("dataset", null, Set.of(), null, null));
  }

  /**
   * Copy of {@code ConsistencyService.buildSystemMetadataQuery} as it was before the scan moved
   * behind {@link SystemMetadataService}, with the aspects already resolved.
   */
  private static String consistencyQueryBeforeTheSeam(
      String entityType, Set<Urn> urns, Set<String> targetAspects, Long ge, Long le) {
    BoolQueryBuilder query = QueryBuilders.boolQuery();
    query.filter(QueryBuilders.prefixQuery("urn", "urn:li:" + entityType + ":"));
    if (urns != null && !urns.isEmpty()) {
      Set<String> urnStrings = urns.stream().map(Urn::toString).collect(Collectors.toSet());
      query.filter(QueryBuilders.termsQuery("urn", urnStrings));
    }
    if (!targetAspects.isEmpty()) {
      if (targetAspects.size() == 1) {
        query.filter(QueryBuilders.termQuery("aspect", targetAspects.iterator().next()));
      } else {
        query.filter(QueryBuilders.termsQuery("aspect", targetAspects));
      }
    }
    if (ge != null || le != null) {
      BoolQueryBuilder timestampQuery = QueryBuilders.boolQuery();
      BoolQueryBuilder modifiedTimeQuery = QueryBuilders.boolQuery();
      modifiedTimeQuery.must(QueryBuilders.existsQuery("aspectModifiedTime"));
      if (ge != null) {
        modifiedTimeQuery.must(QueryBuilders.rangeQuery("aspectModifiedTime").gte(ge));
      }
      if (le != null) {
        modifiedTimeQuery.must(QueryBuilders.rangeQuery("aspectModifiedTime").lte(le));
      }
      BoolQueryBuilder createdTimeQuery = QueryBuilders.boolQuery();
      createdTimeQuery.mustNot(QueryBuilders.existsQuery("aspectModifiedTime"));
      if (ge != null) {
        createdTimeQuery.must(QueryBuilders.rangeQuery("aspectCreatedTime").gte(ge));
      }
      if (le != null) {
        createdTimeQuery.must(QueryBuilders.rangeQuery("aspectCreatedTime").lte(le));
      }
      timestampQuery.should(modifiedTimeQuery);
      timestampQuery.should(createdTimeQuery);
      timestampQuery.minimumShouldMatch(1);
      query.filter(timestampQuery);
    }
    return query.toString();
  }

  // ==========================================================================
  // Scroll and count: same DAO calls, page read back
  // ==========================================================================

  @Test
  public void testScrollSendsTheConsistencyScanArguments() {
    // Nested mocks must be fully built before being handed to thenReturn().
    SearchResponse empty = page(new SearchHit[0]);
    when(dao.scroll(any(), any(), anyBoolean(), any(), any(), any(), any())).thenReturn(empty);
    SystemMetadataScrollRequest request =
        request().aspectNames(Set.of("datasetKey")).scrollId("cursor").batchSize(50).build();

    service.scrollRecords(opContext, request);

    ArgumentCaptor<BoolQueryBuilder> query = ArgumentCaptor.forClass(BoolQueryBuilder.class);
    verify(dao)
        .scroll(
            eq(opContext), query.capture(), eq(false), eq("cursor"), isNull(), eq("5m"), eq(50));
    assertEquals(
        query.getValue().toString(), SystemMetadataScrollQueries.toQuery(request).toString());
  }

  @Test
  public void testScrollReadsRecordsUrnsAndTheNextToken() {
    SearchHit first = hit(URN_1.toString(), new Object[] {URN_1.toString(), "datasetKey"});
    SearchHit unreadable = hit("not-a-urn", new Object[] {"not-a-urn", "status"});
    SearchHit last = hit(URN_2.toString(), new Object[] {URN_2.toString(), "status"});
    SearchResponse response = page(new SearchHit[] {first, unreadable, last});
    when(dao.scroll(any(), any(), anyBoolean(), any(), any(), any(), any())).thenReturn(response);

    SystemMetadataScrollResult result = service.scrollRecords(opContext, request().build());

    assertEquals(result.recordCount(), 3);
    assertEquals(result.urns(), Set.of(URN_1, URN_2));
    assertEquals(
        result.nextScrollId(),
        new SearchAfterWrapper(new Object[] {URN_2.toString(), "status"}, null, 0).toScrollId());
  }

  @Test
  public void testScrollThrowsWhenTheSearchFails() {
    // The DAO logs a failed search and returns null; that must not read as the end of the scan.
    when(dao.scroll(any(), any(), anyBoolean(), any(), any(), any(), any())).thenReturn(null);

    assertThrows(
        IllegalStateException.class, () -> service.scrollRecords(opContext, request().build()));
  }

  @Test
  public void testCountSendsTheSameQueryAndSoftDeleteFlag() {
    when(dao.count(any(), any(), anyBoolean())).thenReturn(Optional.of(42L));
    SystemMetadataScrollRequest request =
        request().aspectNames(Set.of("datasetKey")).includeSoftDeleted(true).build();

    assertEquals(service.countRecords(opContext, request), Optional.of(42L));

    ArgumentCaptor<BoolQueryBuilder> query = ArgumentCaptor.forClass(BoolQueryBuilder.class);
    verify(dao).count(eq(opContext), query.capture(), eq(true));
    assertEquals(
        query.getValue().toString(), SystemMetadataScrollQueries.toQuery(request).toString());
  }

  // ==========================================================================
  // Next token (moved from ConsistencyServiceTest)
  // ==========================================================================

  @Test
  public void testNextScrollIdWithSortValues() {
    SearchHit mockHit = mock(SearchHit.class);
    when(mockHit.getSortValues()).thenReturn(new Object[] {"value1", 12345L});

    String scrollId = SystemMetadataScrollQueries.nextScrollId(page(new SearchHit[] {mockHit}));

    assertNotNull(scrollId);
    assertFalse(scrollId.isEmpty());
  }

  @Test
  public void testNextScrollIdNoHits() {
    assertNull(SystemMetadataScrollQueries.nextScrollId(page(new SearchHit[0])));
  }

  @Test
  public void testNextScrollIdNoSortValues() {
    SearchHit mockHit = mock(SearchHit.class);
    when(mockHit.getSortValues()).thenReturn(null);

    assertNull(SystemMetadataScrollQueries.nextScrollId(page(new SearchHit[] {mockHit})));
  }

  @Test
  public void testNextScrollIdEmptySortValues() {
    SearchHit mockHit = mock(SearchHit.class);
    when(mockHit.getSortValues()).thenReturn(new Object[0]);

    assertNull(SystemMetadataScrollQueries.nextScrollId(page(new SearchHit[] {mockHit})));
  }

  @Test
  public void testNextScrollIdUsesLastHit() {
    SearchHit mockHit1 = mock(SearchHit.class);
    SearchHit mockHit2 = mock(SearchHit.class);
    SearchHit mockHit3 = mock(SearchHit.class);
    when(mockHit3.getSortValues()).thenReturn(new Object[] {"lastValue", 99999L});

    String scrollId =
        SystemMetadataScrollQueries.nextScrollId(
            page(new SearchHit[] {mockHit1, mockHit2, mockHit3}));

    assertNotNull(scrollId);
    verify(mockHit3).getSortValues();
    verify(mockHit1, never()).getSortValues();
    verify(mockHit2, never()).getSortValues();
  }

  private static SearchResponse page(SearchHit[] hits) {
    SearchHits searchHits = mock(SearchHits.class);
    when(searchHits.getHits()).thenReturn(hits);
    SearchResponse response = mock(SearchResponse.class);
    when(response.getHits()).thenReturn(searchHits);
    return response;
  }

  private static SearchHit hit(String urn, Object[] sortValues) {
    SearchHit hit = mock(SearchHit.class);
    when(hit.getSourceAsMap()).thenReturn(Map.of("urn", urn));
    when(hit.getSortValues()).thenReturn(sortValues);
    return hit;
  }
}

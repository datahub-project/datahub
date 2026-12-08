package com.linkedin.metadata.search.elasticsearch.query;

import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.HighlightCarry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFixtures;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.search.TotalHits;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.IdsQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchShardTarget;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ESSearchDAOMatchedFieldSourceTest {
  private SearchClientShim<?> client;
  private MetricUtils metrics;
  private OperationContext opContext;
  private ESSearchDAO dao;
  private String datasetIndex;
  private String userIndex;

  @BeforeMethod
  public void setUp() {
    client = mock(SearchClientShim.class);
    metrics = mock(MetricUtils.class);
    SearchTemplateFixtures.Harness harness = new SearchTemplateFixtures.Harness();
    harness.setup();
    OperationContext base = harness.opContext;
    OperationContext measured =
        base.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.TEST.toBuilder().metricUtils(metrics).build())
            .build(base.getSessionActorContext(), false);
    opContext = TestOperationContexts.withFixedSearchClient(measured, client);
    dao =
        new ESSearchDAO(
            false,
            harness.elastic(),
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG);
    datasetIndex = v3Index("dataset");
    userIndex = v3Index("corpuser");
  }

  @Test
  public void testOneRequestReadsThePageDocuments() throws IOException {
    HighlightCarry.DocumentKey first = new HighlightCarry.DocumentKey(datasetIndex, "d1");
    HighlightCarry.DocumentKey second = new HighlightCarry.DocumentKey(datasetIndex, "d2");
    HighlightCarry.DocumentKey user = new HighlightCarry.DocumentKey(userIndex, "u1");
    SearchResponse found =
        response(
            hit(datasetIndex, "d1", "{\"name\":\"orders\"}"),
            hit(userIndex, "u1", "{\"name\":\"order desk\"}"));
    when(client.search(any(OperationContext.class), any(), eq(RequestOptions.DEFAULT)))
        .thenReturn(found);

    Map<HighlightCarry.DocumentKey, Map<String, Object>> sources =
        dao.matchedFieldSources(
            opContext,
            new HighlightCarry.LateFetch(
                List.of(first, second, user), List.of("name", "description")));

    ArgumentCaptor<SearchRequest> sent = ArgumentCaptor.forClass(SearchRequest.class);
    verify(client).search(any(OperationContext.class), sent.capture(), eq(RequestOptions.DEFAULT));
    SearchRequest request = sent.getValue();
    Set<String> indices = Set.of(request.indices());
    assertEquals(indices, new HashSet<>(List.of(datasetIndex, userIndex)));
    assertEquals(request.indices().length, indices.size());
    assertEquals(request.source().size(), 3);
    BoolQueryBuilder query = (BoolQueryBuilder) request.source().query();
    Map<String, Set<String>> idsByIndex = new HashMap<>();
    for (QueryBuilder clause : query.should()) {
      BoolQueryBuilder perIndex = (BoolQueryBuilder) clause;
      String index = null;
      Set<String> ids = null;
      for (QueryBuilder filter : perIndex.filter()) {
        if (filter instanceof TermQueryBuilder term) {
          index = (String) term.value();
        } else if (filter instanceof IdsQueryBuilder idsQuery) {
          ids = idsQuery.ids();
        }
      }
      idsByIndex.put(index, ids);
    }
    assertEquals(idsByIndex, Map.of(datasetIndex, Set.of("d1", "d2"), userIndex, Set.of("u1")));
    assertEquals(
        List.of(request.source().fetchSource().includes()), List.of("name", "description"));
    assertEquals(sources.get(first), Map.of("name", "orders"));
    assertEquals(sources.get(user), Map.of("name", "order desk"));
    assertEquals(sources.size(), 2);
  }

  @Test
  public void testAFailedFetchReturnsNoSources() throws IOException {
    when(client.search(any(OperationContext.class), any(), eq(RequestOptions.DEFAULT)))
        .thenThrow(new IOException("unavailable"));

    Map<HighlightCarry.DocumentKey, Map<String, Object>> sources =
        dao.matchedFieldSources(
            opContext,
            new HighlightCarry.LateFetch(
                List.of(new HighlightCarry.DocumentKey(datasetIndex, "d1")), List.of("name")));

    assertTrue(sources.isEmpty());
    verify(metrics).increment(ESSearchDAO.class, "matchedFieldSourceFetchFailed", 1);
  }

  @Test
  public void testNoLateRowsSendsNoRequest() throws IOException {
    assertTrue(dao.matchedFieldSources(opContext, HighlightCarry.LateFetch.NONE).isEmpty());
    verify(client, never()).search(any(OperationContext.class), any(), any());
  }

  private String v3Index(String entityType) {
    return opContext
        .getSearchContext()
        .getIndexConvention()
        .getEntityIndexNameV3(
            opContext,
            V3IndexKeys.resolve(opContext.getEntityRegistry().getEntitySpec(entityType)));
  }

  private static SearchHit hit(String index, String id, String source) {
    SearchHit hit = new SearchHit(0, id, Map.of(), Map.of());
    hit.sourceRef(new BytesArray(source));
    hit.shard(new SearchShardTarget("node", new ShardId(index, "_na_", 0), null, null));
    return hit;
  }

  private static SearchResponse response(SearchHit... hits) {
    SearchResponse response = mock(SearchResponse.class);
    when(response.getHits())
        .thenReturn(
            new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1f));
    return response;
  }
}

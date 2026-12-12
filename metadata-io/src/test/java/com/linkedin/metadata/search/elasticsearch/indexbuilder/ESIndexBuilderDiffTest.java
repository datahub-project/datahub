package com.linkedin.metadata.search.elasticsearch.indexbuilder;

import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.config.search.BuildIndicesConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.RefreshIntervals;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.version.GitVersion;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.mockito.ArgumentCaptor;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** The post-failure diff of a small reindex: never sorts on _id, and never throws. */
public class ESIndexBuilderDiffTest {

  private SearchClientShim<?> searchClient;
  private OperationContext opContext;
  private ESIndexBuilder builder;

  @BeforeMethod
  public void setUp() {
    searchClient = mock(SearchClientShim.class);
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();

    ElasticSearchConfiguration config = mock(ElasticSearchConfiguration.class);
    when(config.getBuildIndices()).thenReturn(mock(BuildIndicesConfiguration.class));
    when(config.getIndex())
        .thenReturn(
            IndexConfiguration.builder()
                .numShards(1)
                .numReplicas(1)
                .numRetries(0)
                .refreshIntervalSeconds(1)
                .refreshIntervals(RefreshIntervals.allServices(1))
                .maxReindexHours(1)
                .build());
    GitVersion gitVersion = mock(GitVersion.class);
    when(gitVersion.getVersion()).thenReturn("1.0.0");

    builder =
        new ESIndexBuilder(
            searchClient,
            config,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient);
  }

  @Test
  public void testDiffSearchesWithoutSortingOnId() throws IOException {
    SearchResponse source = response("a", "b");
    SearchResponse dest = response("a");
    when(searchClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenReturn(source, dest);

    builder.diff(opContext, "src_index", "dest_index", 2);

    ArgumentCaptor<SearchRequest> requests = ArgumentCaptor.forClass(SearchRequest.class);
    verify(searchClient, times(2))
        .search(any(OperationContext.class), requests.capture(), any(RequestOptions.class));
    List<SearchRequest> sent = requests.getAllValues();
    for (SearchRequest request : sent) {
      assertTrue(
          request.source().sorts() == null || request.source().sorts().isEmpty(),
          "diff must not sort: Elasticsearch 8 rejects sorting on _id");
    }
  }

  @Test
  public void testDiffFailureDoesNotReplaceTheReindexError() throws IOException {
    // What Elasticsearch 8 returns for a sort on _id, or any other failed search.
    when(searchClient.search(
            any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class)))
        .thenThrow(
            new OpenSearchStatusException(
                "search_phase_execution_exception", RestStatus.BAD_REQUEST));

    builder.diff(opContext, "src_index", "dest_index", 2);
  }

  @Test
  public void testDiffSkipsIndicesOverOneHundredDocuments() throws IOException {
    builder.diff(opContext, "src_index", "dest_index", 101);

    verify(searchClient, never())
        .search(any(OperationContext.class), any(SearchRequest.class), any(RequestOptions.class));
  }

  private static SearchResponse response(String... ids) {
    SearchHit[] hits = new SearchHit[ids.length];
    for (int i = 0; i < ids.length; i++) {
      SearchHit hit = mock(SearchHit.class);
      when(hit.getId()).thenReturn(ids[i]);
      when(hit.getSourceAsString()).thenReturn("{\"urn\":\"" + ids[i] + "\"}");
      hits[i] = hit;
    }
    SearchHits searchHits = mock(SearchHits.class);
    when(searchHits.getHits()).thenReturn(hits);
    SearchResponse response = mock(SearchResponse.class);
    when(response.getHits()).thenReturn(searchHits);
    return response;
  }
}

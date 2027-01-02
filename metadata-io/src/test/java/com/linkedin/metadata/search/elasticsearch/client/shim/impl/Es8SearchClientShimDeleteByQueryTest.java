package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Conflicts;
import co.elastic.clients.elasticsearch._types.SlicesCalculation;
import co.elastic.clients.elasticsearch.core.DeleteByQueryRequest;
import co.elastic.clients.elasticsearch.core.DeleteByQueryResponse;
import com.datahub.context.OperationFingerprint;
import java.io.IOException;
import org.mockito.ArgumentCaptor;
import org.opensearch.client.RequestOptions;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.testng.annotations.Test;

public class Es8SearchClientShimDeleteByQueryTest {

  @Test
  public void aDeleteTaskKeepsItsSlicesThrottleAndConflictHandling() throws IOException {
    org.opensearch.index.reindex.DeleteByQueryRequest request =
        new org.opensearch.index.reindex.DeleteByQueryRequest("defaultindex_v3");
    request.setQuery(QueryBuilders.termQuery("_entityType", "dataJob"));
    request.setSlices(AbstractBulkByScrollRequest.AUTO_SLICES);
    request.setRequestsPerSecond(250f);
    request.setAbortOnVersionConflict(false);
    request.setBatchSize(500);

    DeleteByQueryRequest sent = submit(request).request();

    assertEquals(sent.conflicts(), Conflicts.Proceed);
    assertEquals(sent.slices().computed(), SlicesCalculation.Auto);
    assertEquals(sent.requestsPerSecond(), Float.valueOf(250f));
    assertEquals(sent.scrollSize(), Long.valueOf(500));
    assertFalse(sent.waitForCompletion());
  }

  @Test
  public void aSubmittedDeleteReturnsItsTaskId() throws IOException {
    org.opensearch.index.reindex.DeleteByQueryRequest request =
        new org.opensearch.index.reindex.DeleteByQueryRequest("defaultindex_v3");
    request.setQuery(QueryBuilders.matchAllQuery());

    assertEquals(submit(request).task(), "node-1:42");
  }

  @Test
  public void aDeleteWithTheDefaultsSendsTheEnginesDefaults() throws IOException {
    org.opensearch.index.reindex.DeleteByQueryRequest request =
        new org.opensearch.index.reindex.DeleteByQueryRequest("defaultindex_v3");
    request.setQuery(QueryBuilders.matchAllQuery());

    DeleteByQueryRequest sent = submit(request).request();

    assertEquals(sent.conflicts(), Conflicts.Abort);
    assertEquals(sent.slices().value(), Integer.valueOf(1));
    // No throttle: the parameter is left out, as the engine's default is unthrottled.
    assertNull(sent.requestsPerSecond());
  }

  private record Submitted(DeleteByQueryRequest request, String task) {}

  private static Submitted submit(org.opensearch.index.reindex.DeleteByQueryRequest request)
      throws IOException {
    ElasticsearchClient mockClient = mock(ElasticsearchClient.class);
    ArgumentCaptor<DeleteByQueryRequest> captor =
        ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    DeleteByQueryResponse response = mock(DeleteByQueryResponse.class);
    when(response.task()).thenReturn("node-1:42");
    when(mockClient.deleteByQuery(captor.capture())).thenReturn(response);

    String task =
        Es8SearchClientShim.forTest(mockClient)
            .submitDeleteByQueryTask(OperationFingerprint.EMPTY, request, RequestOptions.DEFAULT);

    return new Submitted(captor.getValue(), task);
  }
}

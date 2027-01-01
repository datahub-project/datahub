package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Conflicts;
import co.elastic.clients.elasticsearch.core.DeleteByQueryRequest;
import co.elastic.clients.elasticsearch.core.DeleteByQueryResponse;
import com.datahub.context.OperationFingerprint;
import java.io.IOException;
import org.mockito.ArgumentCaptor;
import org.opensearch.client.RequestOptions;
import org.opensearch.index.query.QueryBuilders;
import org.testng.annotations.Test;

public class Es8SearchClientShimDeleteByQueryTest {

  @Test
  public void proceedOnConflictsReachesElasticsearch() throws IOException {
    org.opensearch.index.reindex.DeleteByQueryRequest request = deleteRequest();
    request.setConflicts("proceed");

    assertEquals(sentFor(request).conflicts(), Conflicts.Proceed);
  }

  @Test
  public void conflictsStayUnsetWhenTheRequestDoesNotAskToProceed() throws IOException {
    assertNull(sentFor(deleteRequest()).conflicts());
  }

  private static org.opensearch.index.reindex.DeleteByQueryRequest deleteRequest() {
    return new org.opensearch.index.reindex.DeleteByQueryRequest("test_index")
        .setQuery(QueryBuilders.termQuery("status", "deleted"));
  }

  private static DeleteByQueryRequest sentFor(
      org.opensearch.index.reindex.DeleteByQueryRequest request) throws IOException {
    ElasticsearchClient client = mock(ElasticsearchClient.class);
    ArgumentCaptor<DeleteByQueryRequest> sent = ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    when(client.deleteByQuery(sent.capture())).thenReturn(DeleteByQueryResponse.of(r -> r));

    Es8SearchClientShim.forTest(client)
        .deleteByQuery(OperationFingerprint.EMPTY, request, RequestOptions.DEFAULT);

    return sent.getValue();
  }
}

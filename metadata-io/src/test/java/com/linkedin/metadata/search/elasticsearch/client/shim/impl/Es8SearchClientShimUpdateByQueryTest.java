package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Conflicts;
import co.elastic.clients.elasticsearch._types.SlicesCalculation;
import co.elastic.clients.elasticsearch.core.UpdateByQueryRequest;
import co.elastic.clients.elasticsearch.core.UpdateByQueryResponse;
import com.datahub.context.OperationFingerprint;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.mockito.ArgumentCaptor;
import org.opensearch.client.RequestOptions;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.testng.annotations.Test;

public class Es8SearchClientShimUpdateByQueryTest {

  private static final Script SCRIPT =
      new Script(
          ScriptType.INLINE,
          Script.DEFAULT_SCRIPT_LANG,
          "for (def field : params.fields) { ctx._source.remove(field); }",
          Map.of("fields", List.of("via", "viaRemoved")));

  @Test
  public void anUpdateTaskKeepsItsScriptSlicesThrottleAndConflictHandling() throws IOException {
    org.opensearch.index.reindex.UpdateByQueryRequest request =
        new org.opensearch.index.reindex.UpdateByQueryRequest("graph_service_v1");
    request.setQuery(QueryBuilders.prefixQuery("via", "urn:li:dataJob:"));
    request.setScript(SCRIPT);
    request.setSlices(AbstractBulkByScrollRequest.AUTO_SLICES);
    request.setRequestsPerSecond(250f);
    request.setAbortOnVersionConflict(false);
    request.setBatchSize(500);
    request.setRefresh(true);
    ElasticsearchClient client = mock(ElasticsearchClient.class);
    ArgumentCaptor<UpdateByQueryRequest> sent = ArgumentCaptor.forClass(UpdateByQueryRequest.class);
    UpdateByQueryResponse response = mock(UpdateByQueryResponse.class);
    when(response.task()).thenReturn("node-1:42");
    when(client.updateByQuery(sent.capture())).thenReturn(response);

    String task =
        Es8SearchClientShim.forTest(client)
            .submitUpdateByQueryTask(OperationFingerprint.EMPTY, request, RequestOptions.DEFAULT);

    assertEquals(task, "node-1:42");
    assertEquals(sent.getValue().index(), List.of("graph_service_v1"));
    assertEquals(sent.getValue().script().source(), SCRIPT.getIdOrCode());
    assertEquals(
        sent.getValue().script().params().get("fields").toJson().toString(),
        "[\"via\",\"viaRemoved\"]");
    assertEquals(sent.getValue().query().prefix().field(), "via");
    assertEquals(sent.getValue().query().prefix().value(), "urn:li:dataJob:");
    assertEquals(sent.getValue().conflicts(), Conflicts.Proceed);
    assertEquals(sent.getValue().slices().computed(), SlicesCalculation.Auto);
    assertEquals(sent.getValue().requestsPerSecond(), Float.valueOf(250f));
    assertEquals(sent.getValue().scrollSize(), Long.valueOf(500));
    assertTrue(sent.getValue().refresh());
    assertFalse(sent.getValue().waitForCompletion());
  }

  @Test
  public void aSynchronousUpdateWithTheDefaultsSendsTheEnginesDefaultsAndWaits()
      throws IOException {
    org.opensearch.index.reindex.UpdateByQueryRequest request =
        new org.opensearch.index.reindex.UpdateByQueryRequest("graph_service_v1");
    request.setQuery(QueryBuilders.matchAllQuery());
    request.setScript(SCRIPT);
    ElasticsearchClient client = mock(ElasticsearchClient.class);
    ArgumentCaptor<UpdateByQueryRequest> sent = ArgumentCaptor.forClass(UpdateByQueryRequest.class);
    when(client.updateByQuery(sent.capture())).thenReturn(mock(UpdateByQueryResponse.class));

    Es8SearchClientShim.forTest(client)
        .updateByQuery(OperationFingerprint.EMPTY, request, RequestOptions.DEFAULT);

    assertEquals(sent.getValue().conflicts(), Conflicts.Abort);
    assertEquals(sent.getValue().slices().value(), Integer.valueOf(1));
    assertEquals(sent.getValue().scrollSize(), Long.valueOf(1000));
    assertEquals(sent.getValue().timeout().time(), "1m");
    assertNull(sent.getValue().requestsPerSecond());
    assertFalse(sent.getValue().refresh());
    assertTrue(sent.getValue().waitForCompletion());
  }
}

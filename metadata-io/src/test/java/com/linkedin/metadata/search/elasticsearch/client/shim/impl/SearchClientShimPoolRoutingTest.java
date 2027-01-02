package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.cluster.ElasticsearchClusterClient;
import co.elastic.clients.elasticsearch.indices.ElasticsearchIndicesClient;
import co.elastic.clients.elasticsearch.indices.ExistsRequest;
import co.elastic.clients.elasticsearch.tasks.ElasticsearchTasksClient;
import co.elastic.clients.elasticsearch.tasks.ListRequest;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.shim.EmbeddingBatch;
import com.linkedin.metadata.utils.elasticsearch.shim.KnnSearchRequest;
import com.linkedin.metadata.utils.elasticsearch.shim.SemanticIndexSpec;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.ProtocolVersion;
import org.apache.http.RequestLine;
import org.apache.http.StatusLine;
import org.apache.http.entity.BasicHttpEntity;
import org.apache.http.message.BasicHeader;
import org.apache.http.message.BasicRequestLine;
import org.apache.http.message.BasicStatusLine;
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.opensearch.action.admin.cluster.settings.ClusterGetSettingsRequest;
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.explain.ExplainRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.client.RestClient;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.indices.AnalyzeRequest;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.client.indices.PutMappingRequest;
import org.opensearch.client.indices.ResizeRequest;
import org.opensearch.client.tasks.GetTaskRequest;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.index.reindex.ReindexRequest;
import org.opensearch.index.reindex.UpdateByQueryRequest;
import org.testng.annotations.Test;

/**
 * Verifies read vs write pool routing in both {@link OpenSearchSearchClientShim} and {@link
 * Es8SearchClientShim}, and guards against unclassified {@link SearchClientShim} methods.
 */
public class SearchClientShimPoolRoutingTest {

  private static final OperationFingerprint OP = OperationFingerprint.EMPTY;

  private static final Set<String> READ_METHODS =
      Set.of(
          "search",
          "scroll",
          "clearScroll",
          "count",
          "explain",
          "createPit",
          "deletePit",
          "searchKnn",
          "analyzeIndex",
          "indexExists",
          "getIndex",
          "getIndexMapping",
          "getIndexSettings",
          "getIndexAliases",
          "getClusterSettings",
          "clusterHealth",
          "getClusterInfo",
          "getEngineVersion");

  private static final Set<String> WRITE_METHODS =
      Set.of(
          "getDocument",
          "indexDocument",
          "deleteDocument",
          "deleteByQuery",
          "createIndex",
          "cloneIndex",
          "deleteIndex",
          "putIndexMapping",
          "updateIndexSettings",
          "refreshIndex",
          "updateIndexAliases",
          "putClusterSettings",
          "listTasks",
          "getTask",
          "performLowLevelRequest",
          "updateByQuery",
          "submitDeleteByQueryTask",
          "submitUpdateByQueryTask",
          "submitReindexTask",
          "addBulk",
          "createSemanticIndex",
          "indexEmbeddings",
          "getNativeClient");

  private static final Set<String> NO_POOL_METHODS =
      Set.of(
          "getShimConfiguration",
          "getEngineType",
          "partialNgramConfig",
          "supportsFeature",
          "generateAsyncBulkProcessor",
          "generateBulkProcessor",
          "flushBulkProcessor",
          "configureBulkProcessorWriteOptions",
          "flushAndAwaitBulkTransfer",
          "drainBulkTransferFailures",
          "flushBulkProcessorAndAwait",
          "closeBulkProcessor",
          "closeBulkProcessorWithin",
          "claimBulkProcessorClose",
          "hasReceivedBulkWrites",
          "pendingBulkWriteCount",
          "pendingBulkItems",
          "registerConnectionPoolMetrics");

  @Test
  public void everySearchClientShimMethodIsClassified() {
    Set<String> declared =
        Arrays.stream(SearchClientShim.class.getDeclaredMethods())
            .filter(m -> !m.isSynthetic())
            .map(Method::getName)
            .collect(Collectors.toSet());

    Set<String> classified = new HashSet<>();
    classified.addAll(READ_METHODS);
    classified.addAll(WRITE_METHODS);
    classified.addAll(NO_POOL_METHODS);

    Set<String> unclassified = new HashSet<>(declared);
    unclassified.removeAll(classified);
    assertTrue(
        unclassified.isEmpty(),
        "New SearchClientShim method(s) must be classified as READ, WRITE, or NO_POOL: "
            + unclassified);
  }

  private static Response jsonResponse(String json) {
    Response response = mock(Response.class);
    StatusLine status = new BasicStatusLine(new ProtocolVersion("HTTP", 1, 1), 200, "OK");
    RequestLine reqLine = new BasicRequestLine("GET", "/", new ProtocolVersion("HTTP", 1, 1));
    BasicHttpEntity entity = new BasicHttpEntity();
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    entity.setContent(new ByteArrayInputStream(bytes));
    entity.setContentLength(bytes.length);
    entity.setContentType(new BasicHeader("Content-Type", "application/json; charset=UTF-8"));
    when(response.getStatusLine()).thenReturn(status);
    when(response.getRequestLine()).thenReturn(reqLine);
    when(response.getHost()).thenReturn(new HttpHost("localhost", 9200, "http"));
    when(response.getEntity()).thenReturn((HttpEntity) entity);
    return response;
  }

  @Test
  public void openSearchReadMethodsUseReadClientOnly() throws Exception {
    assertOpenSearchUsesRead(
        shim -> shim.search(OP, new SearchRequest("idx"), RequestOptions.DEFAULT),
        "{\"took\":1,\"timed_out\":false,\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0},\"hits\":{\"total\":{\"value\":0,\"relation\":\"eq\"},\"hits\":[]}}");
    assertOpenSearchUsesRead(
        shim -> shim.scroll(OP, new SearchScrollRequest("s1"), RequestOptions.DEFAULT),
        "{\"took\":1,\"timed_out\":false,\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0},\"hits\":{\"total\":{\"value\":0,\"relation\":\"eq\"},\"hits\":[]}}");
    assertOpenSearchUsesRead(
        shim -> {
          ClearScrollRequest req = new ClearScrollRequest();
          req.addScrollId("s1");
          shim.clearScroll(OP, req, RequestOptions.DEFAULT);
        },
        "{\"succeeded\":true,\"num_freed\":1}");
    assertOpenSearchUsesRead(
        shim -> shim.count(OP, new CountRequest("idx"), RequestOptions.DEFAULT),
        "{\"count\":0,\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0}}");
    assertOpenSearchUsesRead(
        shim -> shim.explain(OP, new ExplainRequest("idx", "1"), RequestOptions.DEFAULT),
        "{\"_index\":\"idx\",\"_id\":\"1\",\"matched\":false}");
    assertOpenSearchUsesRead(
        shim ->
            shim.createPit(
                OP,
                new CreatePitRequest(TimeValue.timeValueMinutes(1), true, "idx"),
                RequestOptions.DEFAULT),
        "{\"pit_id\":\"p1\",\"creation_time\":1,\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0}}");
    assertOpenSearchUsesRead(
        shim -> shim.deletePit(OP, new DeletePitRequest(List.of("p1")), RequestOptions.DEFAULT),
        "{\"pits\":[{\"pit_id\":\"p1\",\"successful\":true}]}");
    assertOpenSearchUsesRead(
        shim -> shim.indexExists(OP, new GetIndexRequest("idx"), RequestOptions.DEFAULT), "{}");
    assertOpenSearchUsesRead(
        shim -> shim.getIndex(OP, new GetIndexRequest("idx"), RequestOptions.DEFAULT), "{}");
    assertOpenSearchUsesRead(
        shim ->
            shim.getIndexMapping(
                OP, new GetMappingsRequest().indices("idx"), RequestOptions.DEFAULT),
        "{}");
    assertOpenSearchUsesRead(
        shim ->
            shim.getIndexSettings(
                OP, new GetSettingsRequest().indices("idx"), RequestOptions.DEFAULT),
        "{}");
    assertOpenSearchUsesRead(
        shim ->
            shim.getIndexAliases(
                OP, new GetAliasesRequest().indices("idx"), RequestOptions.DEFAULT),
        "{}");
    assertOpenSearchUsesRead(
        shim ->
            shim.analyzeIndex(
                OP,
                AnalyzeRequest.withIndexAnalyzer("idx", "standard", "hello"),
                RequestOptions.DEFAULT),
        "{\"tokens\":[]}");
    assertOpenSearchUsesRead(
        shim -> shim.getClusterSettings(new ClusterGetSettingsRequest(), RequestOptions.DEFAULT),
        "{\"persistent\":{},\"transient\":{}}");
    assertOpenSearchUsesRead(
        shim -> shim.clusterHealth(new ClusterHealthRequest(), RequestOptions.DEFAULT),
        "{\"cluster_name\":\"test\",\"status\":\"green\",\"timed_out\":false,\"number_of_nodes\":1,\"number_of_data_nodes\":1,\"active_primary_shards\":1,\"active_shards\":1,\"relocating_shards\":0,\"initializing_shards\":0,\"unassigned_shards\":0,\"delayed_unassigned_shards\":0,\"number_of_pending_tasks\":0,\"number_of_in_flight_fetch\":0,\"task_max_waiting_in_queue_millis\":0,\"active_shards_percent_as_number\":100.0}");
    assertOpenSearchUsesRead(
        OpenSearchSearchClientShim::getClusterInfo,
        "{\"name\":\"n1\",\"cluster_name\":\"c1\",\"cluster_uuid\":\"u1\",\"version\":{\"number\":\"2.19.0\",\"build_type\":\"tar\",\"build_hash\":\"abc\",\"build_date\":\"2025-01-01\",\"build_snapshot\":false,\"lucene_version\":\"9.7.0\",\"minimum_wire_compatibility_version\":\"7.10.0\",\"minimum_index_compatibility_version\":\"7.0.0\"}}");
    assertOpenSearchUsesRead(
        shim ->
            shim.searchKnn(
                OP,
                KnnSearchRequest.builder()
                    .indexName("idx")
                    .vectorField("chunks.vector")
                    .queryVector(new float[] {0.1f, 0.2f})
                    .k(5)
                    .build()),
        "{\"hits\":{\"hits\":[]}}");
  }

  @Test
  public void openSearchWriteMethodsUseWriteClientOnly() throws Exception {
    assertOpenSearchUsesWrite(
        shim -> shim.getDocument(OP, new GetRequest("idx", "1"), RequestOptions.DEFAULT),
        "{\"_index\":\"idx\",\"_id\":\"1\",\"found\":false}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.indexDocument(
                OP,
                new IndexRequest("idx").id("1").source(Map.of("a", "b")),
                RequestOptions.DEFAULT),
        "{\"_index\":\"idx\",\"_id\":\"1\",\"_version\":1,\"result\":\"created\",\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0},\"_seq_no\":0,\"_primary_term\":1}");
    assertOpenSearchUsesWrite(
        shim -> shim.deleteDocument(OP, new DeleteRequest("idx", "1"), RequestOptions.DEFAULT),
        "{\"_index\":\"idx\",\"_id\":\"1\",\"_version\":1,\"result\":\"deleted\",\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0},\"_seq_no\":0,\"_primary_term\":1}");
    assertOpenSearchUsesWrite(
        shim -> shim.deleteByQuery(OP, new DeleteByQueryRequest("idx"), RequestOptions.DEFAULT),
        "{\"took\":1,\"timed_out\":false,\"total\":0,\"deleted\":0,\"batches\":0,\"version_conflicts\":0,\"noops\":0,\"retries\":{\"bulk\":0,\"search\":0},\"throttled_millis\":0,\"requests_per_second\":-1.0,\"throttled_until_millis\":0,\"failures\":[]}");
    assertOpenSearchUsesWrite(
        shim -> shim.createIndex(OP, new CreateIndexRequest("idx"), RequestOptions.DEFAULT),
        "{\"acknowledged\":true,\"shards_acknowledged\":true,\"index\":\"idx\"}");
    assertOpenSearchUsesWrite(
        shim -> shim.cloneIndex(OP, new ResizeRequest("dst", "src"), RequestOptions.DEFAULT),
        "{\"acknowledged\":true,\"shards_acknowledged\":true,\"index\":\"dst\"}");
    assertOpenSearchUsesWrite(
        shim -> shim.deleteIndex(OP, new DeleteIndexRequest("idx"), RequestOptions.DEFAULT),
        "{\"acknowledged\":true}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.putIndexMapping(
                OP,
                new PutMappingRequest("idx").source(Map.of("properties", Map.of())),
                RequestOptions.DEFAULT),
        "{\"acknowledged\":true}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.updateIndexSettings(
                OP,
                new UpdateSettingsRequest("idx").settings(Map.of("index.refresh_interval", "1s")),
                RequestOptions.DEFAULT),
        "{\"acknowledged\":true}");
    assertOpenSearchUsesWrite(
        shim -> shim.refreshIndex(OP, new RefreshRequest("idx"), RequestOptions.DEFAULT),
        "{\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0}}");
    assertOpenSearchUsesWrite(
        shim -> shim.updateIndexAliases(OP, new IndicesAliasesRequest(), RequestOptions.DEFAULT),
        "{\"acknowledged\":true}");
    assertOpenSearchUsesWrite(
        shim -> shim.putClusterSettings(new ClusterUpdateSettingsRequest(), RequestOptions.DEFAULT),
        "{\"acknowledged\":true,\"persistent\":{},\"transient\":{}}");
    assertOpenSearchUsesWrite(
        shim -> shim.listTasks(new ListTasksRequest(), RequestOptions.DEFAULT), "{\"nodes\":{}}");
    assertOpenSearchUsesWrite(
        shim -> shim.getTask(new GetTaskRequest("node1", 1L), RequestOptions.DEFAULT),
        "{\"completed\":true,\"task\":{\"node\":\"node1\",\"id\":1,\"type\":\"transport\",\"action\":\"indices:data/write/bulk\",\"start_time_in_millis\":1,\"running_time_in_nanos\":1,\"cancellable\":false}}");
    assertOpenSearchUsesWrite(
        shim -> shim.performLowLevelRequest(OP, new Request("GET", "/")), "{}");
    assertOpenSearchUsesWrite(
        shim -> shim.updateByQuery(OP, new UpdateByQueryRequest("idx"), RequestOptions.DEFAULT),
        "{\"took\":1,\"timed_out\":false,\"total\":0,\"updated\":0,\"created\":0,\"deleted\":0,\"batches\":0,\"version_conflicts\":0,\"noops\":0,\"retries\":{\"bulk\":0,\"search\":0},\"throttled_millis\":0,\"requests_per_second\":-1.0,\"throttled_until_millis\":0,\"failures\":[]}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.submitDeleteByQueryTask(
                OP, new DeleteByQueryRequest("idx"), RequestOptions.DEFAULT),
        "{\"task\":\"node1:1\"}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.submitUpdateByQueryTask(
                OP, new UpdateByQueryRequest("idx"), RequestOptions.DEFAULT),
        "{\"task\":\"node1:3\"}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.submitReindexTask(
                OP,
                new ReindexRequest().setSourceIndices("src").setDestIndex("dst"),
                RequestOptions.DEFAULT),
        "{\"task\":\"node1:2\"}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.createSemanticIndex(
                SemanticIndexSpec.builder()
                    .indexName("sem_idx")
                    .modelKey("model")
                    .vectorDimension(2)
                    .build()),
        "{\"acknowledged\":true,\"shards_acknowledged\":true,\"index\":\"sem_idx\"}");
    assertOpenSearchUsesWrite(
        shim ->
            shim.indexEmbeddings(
                OP,
                new EmbeddingBatch(
                    "sem_idx",
                    "doc1",
                    "model",
                    List.of(new EmbeddingBatch.Chunk(new float[] {0.1f, 0.2f}, "hi", 0, 0, 2, 1)))),
        "{\"_index\":\"sem_idx\",\"_id\":\"doc1\",\"_version\":1,\"result\":\"created\",\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0},\"_seq_no\":0,\"_primary_term\":1}");

    RestClient readClient = mock(RestClient.class);
    RestClient writeClient = mock(RestClient.class);
    OpenSearchSearchClientShim shim =
        OpenSearchSearchClientShim.forTest(readClient, writeClient, null);
    assertSame(shim.getNativeClient(), writeClient);
  }

  @Test
  public void es8ReadAndWriteMethodsUseExpectedClient() throws Exception {
    ElasticsearchClient readClient = mock(ElasticsearchClient.class);
    ElasticsearchClient writeClient = mock(ElasticsearchClient.class);
    ElasticsearchIndicesClient readIndices = mock(ElasticsearchIndicesClient.class);
    ElasticsearchIndicesClient writeIndices = mock(ElasticsearchIndicesClient.class);
    ElasticsearchClusterClient readCluster = mock(ElasticsearchClusterClient.class);
    ElasticsearchTasksClient writeTasks = mock(ElasticsearchTasksClient.class);
    RestClientTransport writeTransport = mock(RestClientTransport.class);
    org.elasticsearch.client.RestClient lowLevelWrite =
        mock(org.elasticsearch.client.RestClient.class);

    when(readClient.indices()).thenReturn(readIndices);
    when(writeClient.indices()).thenReturn(writeIndices);
    when(readClient.cluster()).thenReturn(readCluster);
    when(writeClient.tasks()).thenReturn(writeTasks);
    when(writeClient._transport()).thenReturn(writeTransport);
    when(writeTransport.restClient()).thenReturn(lowLevelWrite);

    Es8SearchClientShim shim = Es8SearchClientShim.forTest(readClient, writeClient);
    assertSame(shim.getNativeClient(), writeClient);

    // Spot-check key read methods (including direct-client ones: count, info, searchKnn)
    when(readClient.count(any(co.elastic.clients.elasticsearch.core.CountRequest.class)))
        .thenThrow(new IOException("sentinel-read"));
    assertThrowsSentinel(() -> shim.count(OP, new CountRequest("idx"), RequestOptions.DEFAULT));
    verify(readClient).count(any(co.elastic.clients.elasticsearch.core.CountRequest.class));
    verify(writeClient, never())
        .count(any(co.elastic.clients.elasticsearch.core.CountRequest.class));

    when(readClient.info()).thenThrow(new IOException("sentinel-read"));
    assertThrowsSentinel(shim::getClusterInfo);
    verify(readClient).info();
    verify(writeClient, never()).info();

    when(readIndices.exists(any(ExistsRequest.class))).thenThrow(new IOException("sentinel-read"));
    assertThrowsSentinel(
        () -> shim.indexExists(OP, new GetIndexRequest("idx"), RequestOptions.DEFAULT));
    verify(readIndices).exists(any(ExistsRequest.class));
    verify(writeIndices, never()).exists(any(ExistsRequest.class));

    // Spot-check key write methods (including getDocument and low-level request)
    when(writeClient.get(
            any(co.elastic.clients.elasticsearch.core.GetRequest.class), any(Class.class)))
        .thenThrow(new IOException("sentinel-write"));
    assertThrowsSentinel(
        () -> shim.getDocument(OP, new GetRequest("idx", "1"), RequestOptions.DEFAULT));
    verify(writeClient)
        .get(any(co.elastic.clients.elasticsearch.core.GetRequest.class), any(Class.class));
    verify(readClient, never())
        .get(any(co.elastic.clients.elasticsearch.core.GetRequest.class), any(Class.class));

    when(writeTasks.list(any(ListRequest.class))).thenThrow(new IOException("sentinel-write"));
    assertThrowsSentinel(() -> shim.listTasks(new ListTasksRequest(), RequestOptions.DEFAULT));
    verify(writeTasks).list(any(ListRequest.class));

    when(lowLevelWrite.performRequest(any(org.elasticsearch.client.Request.class)))
        .thenThrow(new IOException("sentinel-write"));
    assertThrowsSentinel(() -> shim.performLowLevelRequest(OP, new Request("GET", "/")));
    verify(lowLevelWrite).performRequest(any(org.elasticsearch.client.Request.class));
    verify(readClient, never())._transport();
  }

  @FunctionalInterface
  private interface ShimCall {
    void run(OpenSearchSearchClientShim shim) throws Exception;
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static void assertOpenSearchUsesRead(ShimCall call, String responseJson)
      throws Exception {
    RestClient readClient = mock(RestClient.class);
    RestClient writeClient = mock(RestClient.class);
    Response response = jsonResponse(responseJson);
    when(readClient.performRequest(any(Request.class))).thenReturn(response);
    OpenSearchSearchClientShim shim =
        OpenSearchSearchClientShim.forTest(readClient, writeClient, null);
    call.run(shim);
    verify(readClient).performRequest(any(Request.class));
    verify(writeClient, never()).performRequest(any(Request.class));
  }

  private static void assertOpenSearchUsesWrite(ShimCall call, String responseJson)
      throws Exception {
    RestClient readClient = mock(RestClient.class);
    RestClient writeClient = mock(RestClient.class);
    Response response = jsonResponse(responseJson);
    when(writeClient.performRequest(any(Request.class))).thenReturn(response);
    OpenSearchSearchClientShim shim =
        OpenSearchSearchClientShim.forTest(readClient, writeClient, null);
    call.run(shim);
    verify(writeClient).performRequest(any(Request.class));
    verify(readClient, never()).performRequest(any(Request.class));
  }

  private static void assertThrowsSentinel(ThrowingRunnable r) {
    try {
      r.run();
      throw new AssertionError("Expected IOException sentinel");
    } catch (IOException e) {
      assertEquals(
          e.getMessage().contains("sentinel")
              || (e.getCause() != null && e.getCause().getMessage().contains("sentinel")),
          true);
    } catch (Exception e) {
      throw new AssertionError("Unexpected exception", e);
    }
  }
}

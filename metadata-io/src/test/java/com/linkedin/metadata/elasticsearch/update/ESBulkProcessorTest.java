package com.linkedin.metadata.elasticsearch.update;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.client.RequestOptions;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.index.reindex.UpdateByQueryRequest;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ESBulkProcessorTest {

  @Mock private SearchClientShim<?> mockSearchClient;
  @Mock private MetricUtils mockMetricUtils;
  @Mock private BulkByScrollResponse mockBulkByScrollResponse;
  @Mock private BulkResponse mockBulkResponse;
  @Mock private OperationContext opContext;

  private AutoCloseable mocks;

  private String TEST_TASK_STRING = "nodeid123:1234";

  @BeforeMethod
  public void setup() throws IOException {
    mocks = MockitoAnnotations.openMocks(this);
    // Stub generateBulkProcessor and generateAsyncBulkProcessor to do nothing
    // This prevents any real BulkProcessor instances from being created
    doNothing()
        .when(mockSearchClient)
        .generateBulkProcessor(any(), any(), anyInt(), anyLong(), anyLong(), anyInt(), anyInt());
    doNothing()
        .when(mockSearchClient)
        .generateAsyncBulkProcessor(
            any(), any(), anyInt(), anyLong(), anyLong(), anyInt(), anyInt());
    doNothing()
        .when(mockSearchClient)
        .configureBulkProcessorWriteOptions(any(Boolean.class), anyInt());
    // Ensure closeBulkProcessor can be called without issues
    doNothing().when(mockSearchClient).closeBulkProcessor();
    doNothing().when(mockSearchClient).flushBulkProcessor();
  }

  @AfterMethod
  public void tearDown() throws Exception {
    if (mocks != null) {
      mocks.close();
    }
  }

  @Test
  public void testESBulkProcessorBuilder() {
    ESBulkProcessor test = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();
    assertNotNull(test);
  }

  @Test
  public void testESBulkProcessorBuilderWithNullMetrics() {
    // Test that processor works with null MetricUtils
    ESBulkProcessor test = ESBulkProcessor.builder(mockSearchClient, null).build();
    assertNotNull(test);
  }

  @Test
  public void testESBulkProcessorBuilderWithCustomParameters() {
    ESBulkProcessor test =
        ESBulkProcessor.builder(mockSearchClient, mockMetricUtils)
            .async(true)
            .batchDelete(true)
            .bulkRequestsLimit(1000)
            .bulkFlushPeriod(5)
            .numRetries(5)
            .retryInterval(2L)
            .defaultTimeout(TimeValue.timeValueMinutes(5))
            .writeRequestRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .build();

    assertNotNull(test);
    assertEquals(test.getWriteRequestRefreshPolicy(), WriteRequest.RefreshPolicy.IMMEDIATE);
  }

  @Test
  public void testFlushAndWaitSuccess() throws Exception {
    when(mockSearchClient.drainBulkTransferFailures()).thenReturn(0L);
    ESBulkProcessor processor =
        ESBulkProcessor.builder(mockSearchClient, mockMetricUtils)
            .ackAfterTransfer(true)
            .ackAfterTransferTimeoutSeconds(15)
            .build();

    processor.flushAndWait(java.time.Duration.ofSeconds(15));
    verify(mockSearchClient).flushAndAwaitBulkTransfer(15000L);
    verify(mockSearchClient).drainBulkTransferFailures();
    assertTrue(processor.isAckAfterTransfer());
    assertEquals(processor.getAckAfterTransferTimeoutSeconds(), 15);
  }

  @Test
  public void testFlushAndWaitThrowsOnTransferFailures() throws Exception {
    when(mockSearchClient.drainBulkTransferFailures()).thenReturn(3L);
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    expectThrows(
        com.linkedin.metadata.search.elasticsearch.update.BulkTransferException.class,
        () -> processor.flushAndWait(java.time.Duration.ofSeconds(5)));
  }

  @Test
  public void testAddRequest() {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    IndexRequest indexRequest = new IndexRequest("test-index").id("1");
    processor.add(opContext, "1", indexRequest);

    verify(mockMetricUtils, times(1))
        .increment(eq(processor.getClass()), eq("num_elasticSearch_writes"), eq(1d));
  }

  @Test
  public void testAddRequestWithNullMetrics() {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, null).build();

    IndexRequest indexRequest = new IndexRequest("test-index").id("1");
    // Should not throw exception even with null metrics
    processor.add(opContext, "1", indexRequest);
  }

  @Test
  public void testUpdateByQuerySuccess() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    when(mockBulkByScrollResponse.getTotal()).thenReturn(100L);
    when(mockSearchClient.updateByQuery(
            any(OperationContext.class),
            any(UpdateByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    Script script =
        new Script(ScriptType.INLINE, "painless", "ctx._source.field = 'value'", Map.of());
    QueryBuilder query = QueryBuilders.matchAllQuery();

    Optional<BulkByScrollResponse> result =
        processor.updateByQuery(opContext, script, query, "test-index");

    assertTrue(result.isPresent());
    assertEquals(result.get(), mockBulkByScrollResponse);
    verify(mockMetricUtils, times(1))
        .increment(eq(processor.getClass()), eq("num_elasticSearch_writes"), eq(100d));
  }

  @Test
  public void testUpdateByQueryFailure() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    IOException exception = new IOException("Update failed");
    when(mockSearchClient.updateByQuery(
            any(OperationContext.class),
            any(UpdateByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenThrow(exception);

    Script script =
        new Script(ScriptType.INLINE, "painless", "ctx._source.field = 'value'", Map.of());
    QueryBuilder query = QueryBuilders.matchAllQuery();

    Optional<BulkByScrollResponse> result =
        processor.updateByQuery(opContext, script, query, "test-index");

    assertFalse(result.isPresent());
    verify(mockMetricUtils, times(1))
        .exceptionIncrement(eq(ESBulkProcessor.class), eq("update_by_query"), eq(exception));
  }

  @Test
  public void testUpdateByQueryWithNullMetrics() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, null).build();

    when(mockBulkByScrollResponse.getTotal()).thenReturn(100L);
    when(mockSearchClient.updateByQuery(
            any(OperationContext.class),
            any(UpdateByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    Script script =
        new Script(ScriptType.INLINE, "painless", "ctx._source.field = 'value'", Map.of());
    QueryBuilder query = QueryBuilders.matchAllQuery();

    // Should not throw exception even with null metrics
    Optional<BulkByScrollResponse> result =
        processor.updateByQuery(opContext, script, query, "test-index");

    assertTrue(result.isPresent());
  }

  @Test
  public void testDeleteByQuerySuccess() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    when(mockBulkByScrollResponse.getTotal()).thenReturn(50L);
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    QueryBuilder query = QueryBuilders.termQuery("status", "deleted");

    Optional<BulkByScrollResponse> result = processor.deleteByQuery(opContext, query, "test-index");

    assertTrue(result.isPresent());
    assertEquals(result.get(), mockBulkByScrollResponse);
    verify(mockMetricUtils, times(1))
        .increment(eq(processor.getClass()), eq("num_elasticSearch_writes"), eq(50d));
  }

  @Test
  public void testDeleteByQueryFailure() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    IOException exception = new IOException("Delete failed");
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenThrow(exception);

    QueryBuilder query = QueryBuilders.termQuery("status", "deleted");

    Optional<BulkByScrollResponse> result = processor.deleteByQuery(opContext, query, "test-index");

    assertFalse(result.isPresent());
    verify(mockMetricUtils, times(1))
        .exceptionIncrement(eq(ESBulkProcessor.class), eq("delete_by_query"), eq(exception));
  }

  @Test
  public void testDeleteByQueryAsksToProceedOnVersionConflicts() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    processor.deleteByQuery(
        opContext, QueryBuilders.termQuery("status", "deleted"), false, "test-index");

    ArgumentCaptor<DeleteByQueryRequest> request =
        ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    verify(mockSearchClient)
        .deleteByQuery(any(OperationContext.class), request.capture(), eq(RequestOptions.DEFAULT));
    assertFalse(request.getValue().isAbortOnVersionConflict());
  }

  @Test
  public void testDeleteByQueryReturnsResponseWhenDocumentsWereAlreadyDeleted() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();
    when(mockBulkByScrollResponse.getDeleted()).thenReturn(0L);
    // Every matched document is already gone: the engine fails the request only if asked to abort.
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            call -> {
              DeleteByQueryRequest request = call.getArgument(1);
              if (request.isAbortOnVersionConflict()) {
                throw new IOException("version_conflict_engine_exception");
              }
              return mockBulkByScrollResponse;
            });

    Optional<BulkByScrollResponse> result =
        processor.deleteByQuery(
            opContext, QueryBuilders.termQuery("status", "deleted"), false, "test-index");

    assertTrue(result.isPresent());
    assertEquals(result.get().getDeleted(), 0L);
    verify(mockMetricUtils, never()).exceptionIncrement(any(), any(), any());
  }

  @Test
  public void testDeleteByQueryCountsVersionConflicts() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();
    when(mockBulkByScrollResponse.getVersionConflicts()).thenReturn(3L);
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    Optional<BulkByScrollResponse> result =
        processor.deleteByQuery(
            opContext, QueryBuilders.termQuery("status", "deleted"), false, "test-index");

    assertTrue(result.isPresent());
    assertEquals(result.get(), mockBulkByScrollResponse);
    verify(mockMetricUtils, times(1))
        .increment(eq(processor.getClass()), eq("delete_by_query_version_conflicts"), eq(3d));
  }

  @Test
  public void testDeleteByQueryWithoutVersionConflictsDoesNotCountThem() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();
    when(mockBulkByScrollResponse.getVersionConflicts()).thenReturn(0L);
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    Optional<BulkByScrollResponse> result =
        processor.deleteByQuery(
            opContext, QueryBuilders.termQuery("status", "deleted"), false, "test-index");

    assertTrue(result.isPresent());
    assertEquals(result.get(), mockBulkByScrollResponse);
    verify(mockMetricUtils, never())
        .increment(any(), eq("delete_by_query_version_conflicts"), anyDouble());
  }

  @Test
  public void testDeleteByQueryWithNullMetrics() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, null).build();

    when(mockBulkByScrollResponse.getTotal()).thenReturn(50L);
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    QueryBuilder query = QueryBuilders.termQuery("status", "deleted");

    // Should not throw exception even with null metrics
    Optional<BulkByScrollResponse> result = processor.deleteByQuery(opContext, query, "test-index");

    assertTrue(result.isPresent());
  }

  @Test
  public void testDeleteByQueryWithCustomParameters() throws IOException {
    ESBulkProcessor processor =
        ESBulkProcessor.builder(mockSearchClient, mockMetricUtils)
            .bulkRequestsLimit(200)
            .numRetries(5)
            .retryInterval(2L)
            .build();

    when(mockBulkByScrollResponse.getTotal()).thenReturn(75L);
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    QueryBuilder query = QueryBuilders.matchAllQuery();
    TimeValue timeout = TimeValue.timeValueMinutes(10);

    Optional<BulkByScrollResponse> result =
        processor.deleteByQuery(opContext, query, false, 200, timeout, "test-index");

    assertTrue(result.isPresent());
    verify(mockSearchClient)
        .deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT));
  }

  @Test
  public void testDeleteByQueryAsyncSuccess() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    when(mockSearchClient.submitDeleteByQueryTask(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(TEST_TASK_STRING);

    QueryBuilder query = QueryBuilders.termQuery("status", "deleted");

    Optional<String> result =
        processor.deleteByQueryAsync(opContext, query, true, 100, null, "test-index");

    assertTrue(result.isPresent());
    assertEquals(result.get(), TEST_TASK_STRING);
    verify(mockMetricUtils, times(1))
        .increment(eq(processor.getClass()), eq("num_elasticSearch_batches_submitted"), eq(1d));
  }

  @Test
  public void testDeleteByQueryAsyncFailure() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    IOException exception = new IOException("Submit task failed");
    when(mockSearchClient.submitDeleteByQueryTask(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenThrow(exception);

    QueryBuilder query = QueryBuilders.termQuery("status", "deleted");

    Optional<String> result =
        processor.deleteByQueryAsync(opContext, query, true, 100, null, "test-index");

    assertFalse(result.isPresent());
    verify(mockMetricUtils, times(1))
        .exceptionIncrement(
            eq(ESBulkProcessor.class), eq("submit_delete_by_query_task"), eq(exception));
  }

  @Test
  public void testDeleteByQueryAsyncWithNullMetrics() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, null).build();

    when(mockSearchClient.submitDeleteByQueryTask(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(TEST_TASK_STRING);

    QueryBuilder query = QueryBuilders.termQuery("status", "deleted");

    // Should not throw exception even with null metrics
    Optional<String> result =
        processor.deleteByQueryAsync(opContext, query, true, 100, null, "test-index");

    assertTrue(result.isPresent());
  }

  @Test
  public void testDeleteByQueryAsyncWithTimeout() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    when(mockSearchClient.submitDeleteByQueryTask(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(TEST_TASK_STRING);

    QueryBuilder query = QueryBuilders.matchAllQuery();
    TimeValue timeout = TimeValue.timeValueMinutes(30);

    Optional<String> result =
        processor.deleteByQueryAsync(
            opContext, query, false, 500, timeout, "test-index-1", "test-index-2");

    assertTrue(result.isPresent());
    verify(mockSearchClient)
        .submitDeleteByQueryTask(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT));
  }

  @Test
  public void testFlush() {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();
    processor.flush();
    // Verify flush doesn't throw exception
  }

  @Test
  public void testClose() throws IOException {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();
    processor.close();
    // Verify close doesn't throw exception
  }

  @Test
  public void testCloseWaitsForPendingWritesBeforeClosingProcessors() throws Exception {
    when(mockSearchClient.claimBulkProcessorClose()).thenReturn(true);
    ESBulkProcessor processor =
        ESBulkProcessor.builder(mockSearchClient, mockMetricUtils)
            .closeTimeout(java.time.Duration.ofSeconds(7))
            .build();

    processor.close();

    InOrder order = inOrder(mockSearchClient);
    order.verify(mockSearchClient).claimBulkProcessorClose();
    order.verify(mockSearchClient).closeBulkProcessorWithin(7000L);
    order.verify(mockSearchClient).drainBulkTransferFailures();
  }

  @Test
  public void testCloseTimeoutLogsUnconfirmedItemsAndStillDrainsFailures() throws Exception {
    when(mockSearchClient.claimBulkProcessorClose()).thenReturn(true);
    doThrow(new TimeoutException("pending"))
        .when(mockSearchClient)
        .closeBulkProcessorWithin(anyLong());
    when(mockSearchClient.pendingBulkItems()).thenReturn(List.of("my_index/doc-1"));
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    processor.close(java.time.Duration.ofMillis(10));

    verify(mockSearchClient).pendingBulkItems();
    verify(mockSearchClient).drainBulkTransferFailures();
  }

  @Test
  public void testCloseIsNoOpWhenAnotherProcessorAlreadyClaimedTheClient() throws Exception {
    when(mockSearchClient.claimBulkProcessorClose()).thenReturn(false);
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    processor.close();

    verify(mockSearchClient, never()).closeBulkProcessorWithin(anyLong());
    verify(mockSearchClient, never()).flushBulkProcessor();
    verify(mockSearchClient, never()).closeBulkProcessor();
  }

  @Test
  public void testMultipleOperationsWithMixedRequests() {
    ESBulkProcessor processor = ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).build();

    // Add various types of requests
    processor.add(opContext, "1", new IndexRequest("index1").id("1"));
    processor.add(opContext, "2", new UpdateRequest("index1", "2"));
    processor.add(opContext, "3", new DeleteRequest("index1", "3"));

    verify(mockMetricUtils, times(3))
        .increment(eq(processor.getClass()), eq("num_elasticSearch_writes"), eq(1d));
  }

  @Test
  public void testBatchDeleteBehavior() throws IOException {
    ESBulkProcessor processor =
        ESBulkProcessor.builder(mockSearchClient, mockMetricUtils).batchDelete(true).build();

    when(mockBulkByScrollResponse.getTotal()).thenReturn(25L);
    when(mockSearchClient.deleteByQuery(
            any(OperationContext.class),
            any(DeleteByQueryRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenReturn(mockBulkByScrollResponse);

    QueryBuilder query = QueryBuilders.matchAllQuery();

    Optional<BulkByScrollResponse> result = processor.deleteByQuery(opContext, query, "test-index");

    assertTrue(result.isPresent());
    // With batchDelete=true, flush should not be called before delete
  }
}

package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static com.linkedin.metadata.search.elasticsearch.client.shim.impl.BlockingTestBulkProcessorShim.CEILING_MILLIS;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import com.linkedin.metadata.search.elasticsearch.update.BulkListener;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.opensearch.action.index.IndexRequest;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Requeue runs off the bulk callback thread and keeps unrecovered accounting exact. */
public class AbstractBulkProcessorShimRequeueTest {

  private BlockingTestBulkProcessorShim shim;

  @BeforeMethod
  public void resetState() {
    shim = null;
  }

  @AfterMethod
  public void releaseBlockedThreads() {
    if (shim != null) {
      shim.releaseBlocked();
    }
  }

  @Test
  public void testRequeueReturnsWithoutWaitingForProcessorAdd() throws Exception {
    shim = new BlockingTestBulkProcessorShim();
    shim.blockAdd = true;
    shim.getBulkWriteResultTracker().recordEnqueued(1);

    long started = System.nanoTime();
    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-1"));

    assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < CEILING_MILLIS);
    assertTrue(shim.addStarted.await(CEILING_MILLIS, TimeUnit.MILLISECONDS));
  }

  @Test
  public void testFailedRequeueIsRecordedAsUnrecoveredFailure() throws Exception {
    shim = new BlockingTestBulkProcessorShim();
    shim.failAdd = true;
    shim.getBulkWriteResultTracker().recordEnqueued(1);

    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-1"));

    // The failed re-add resolves the item that was pending from the original add.
    shim.getBulkWriteResultTracker().awaitIdle(Duration.ofMillis(CEILING_MILLIS));
    assertEquals(shim.getBulkWriteResultTracker().drainUnrecoveredTransferFailures(), 1L);
  }

  @Test
  public void testErrorDuringRequeueIsRecordedAndWorkerKeepsRunning() throws Exception {
    shim = new BlockingTestBulkProcessorShim();
    shim.failAddWithError = true;
    shim.getBulkWriteResultTracker().recordEnqueued(2);

    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-1"));
    assertTrue(shim.errorThrown.await(CEILING_MILLIS, TimeUnit.MILLISECONDS));
    // The pool replaces the worker that died, so a later requeue is still processed.
    shim.failAddWithError = false;
    shim.failAdd = true;
    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-2"));

    shim.getBulkWriteResultTracker().awaitIdle(Duration.ofMillis(CEILING_MILLIS));
    assertEquals(shim.getBulkWriteResultTracker().drainUnrecoveredTransferFailures(), 2L);
  }

  @Test
  public void testQueueCapacityScalesWithBulkSizeAndProcessorCount() {
    assertEquals(AbstractBulkProcessorShim.requeueQueueCapacity(10, 1), 1000);
    assertEquals(AbstractBulkProcessorShim.requeueQueueCapacity(1000, 1), 2000);
    assertEquals(AbstractBulkProcessorShim.requeueQueueCapacity(1000, 4), 8000);
    assertEquals(
        AbstractBulkProcessorShim.requeueQueueCapacity(Integer.MAX_VALUE, 4), Integer.MAX_VALUE);
  }

  @Test
  public void testRequeueDeclinedWhenQueueIsFull() {
    MetricUtils metricUtils = mock(MetricUtils.class);
    // Capacity is 2 * 2000 = 4000, above the 1000 a fixed bound would have allowed.
    shim = new BlockingTestBulkProcessorShim(2000, metricUtils);
    shim.blockAdd = true;
    int accepted = 0;
    try {
      // The first re-add blocks on the worker, so the rest fill the queue until it is full.
      for (int i = 0; i < 10_000; i++) {
        shim.requeueFailedRequest(new IndexRequest("idx").id("doc-" + i));
        accepted++;
      }
      fail("Expected the requeue queue to fill");
    } catch (IllegalStateException expected) {
      assertTrue(accepted >= 4000, "accepted " + accepted);
    }
    verify(metricUtils).increment(eq(BulkListener.class), eq("bulk_item_requeue_rejected"), eq(1d));
  }

  @Test
  public void testWorkerFailureIncrementsTransferFailureMetric() throws Exception {
    MetricUtils metricUtils = mock(MetricUtils.class);
    shim = new BlockingTestBulkProcessorShim(10, metricUtils);
    shim.failAdd = true;
    shim.getBulkWriteResultTracker().recordEnqueued(1);

    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-1"));
    shim.getBulkWriteResultTracker().awaitIdle(Duration.ofMillis(CEILING_MILLIS));

    verify(metricUtils, timeout(CEILING_MILLIS))
        .increment(eq(BulkListener.class), eq("bulk_item_transfer_failure"), eq(1d));
  }

  @Test
  public void testQueuedRequeuesAreRecordedAsUnrecoveredWhenClosing() throws Exception {
    shim = new BlockingTestBulkProcessorShim();
    shim.blockAdd = true;
    shim.getBulkWriteResultTracker().recordEnqueued(3);
    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-1"));
    assertTrue(shim.addStarted.await(CEILING_MILLIS, TimeUnit.MILLISECONDS));
    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-2"));
    shim.requeueFailedRequest(new IndexRequest("idx").id("doc-3"));

    // The first item stays on the worker, so the drain times out and shutdown drops the queue.
    assertThrows(TimeoutException.class, () -> shim.closeBulkProcessorWithin(200));

    assertEquals(shim.getBulkWriteResultTracker().drainUnrecoveredTransferFailures(), 2L);
  }
}

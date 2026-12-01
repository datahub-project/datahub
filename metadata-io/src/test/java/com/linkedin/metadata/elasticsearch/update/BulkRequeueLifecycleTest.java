package com.linkedin.metadata.elasticsearch.update;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.search.elasticsearch.client.shim.impl.AbstractBulkProcessorShim;
import com.linkedin.metadata.search.elasticsearch.update.BulkListener;
import com.linkedin.metadata.search.elasticsearch.update.BulkProcessorCompletionTracker;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.WriteRequest;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class BulkRequeueLifecycleTest {
  private static final Duration TIMEOUT = Duration.ofSeconds(5);

  @Test
  public void testFailedAsyncAddSettlesPendingAndClearsAttempts() throws Exception {
    AtomicReference<Thread> worker = new AtomicReference<>();
    TestShim shim =
        new TestShim(
            request -> {
              worker.set(Thread.currentThread());
              throw new IllegalStateException("processor closed");
            },
            () -> {});
    try {
      assertFailuresSettleAndClearAttempts(shim);
      assertTrue(worker.get() != Thread.currentThread());
      assertTrue(worker.get().isDaemon());
    } finally {
      shim.closeBulkProcessor();
    }
  }

  @Test
  public void testClosedRequeueSettlesPendingAndClearsAttempts() throws Exception {
    TestShim shim =
        new TestShim(
            request -> {
              throw new AssertionError("add after close");
            },
            () -> {});
    shim.closeBulkProcessor();
    DocWriteRequest<?> request = new IndexRequest("idx").id("a").source(Collections.emptyMap());
    for (int i = 0; i < 2; i++) {
      shim.failRequest(request);
      assertEquals(shim.getBulkWriteResultTracker().getPendingItems(), 0);
      assertEquals(shim.drainBulkTransferFailures(), 1L);
    }
    verify(shim.metrics(), times(2)).increment(BulkListener.class, "bulk_item_transfer_failure", 1);
    verify(shim.metrics(), never()).increment(BulkListener.class, "bulk_item_requeue", 1);
  }

  @Test
  public void testFullQueueRejectsWithoutRunningOnCallbackThread() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    List<String> submitted = new CopyOnWriteArrayList<>();
    TestShim shim =
        new TestShim(
            request -> {
              entered.countDown();
              try {
                release.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
              }
              submitted.add(request.id());
            },
            () -> {});
    DocWriteRequest<?> rejected = new IndexRequest("idx").id("c").source(Collections.emptyMap());
    FutureTask<Void> rejecting =
        new FutureTask<>(
            () -> {
              shim.failRequest(rejected);
              return null;
            });
    Thread callback = new Thread(rejecting, "bulk-requeue-rejection-test");
    callback.setDaemon(true);
    try {
      shim.failRequest(new IndexRequest("idx").id("a").source(Collections.emptyMap()));
      assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
      shim.failRequest(new IndexRequest("idx").id("b").source(Collections.emptyMap()));
      // One running and one queued retry fill the test executor. A real listener now rejects c.
      // A bounded wait also detects an accidental caller-runs or blocking rejection policy.
      callback.start();
      rejecting.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      assertEquals(shim.getBulkWriteResultTracker().getPendingItems(), 2);
      assertEquals(shim.drainBulkTransferFailures(), 1L);
      assertTrue(submitted.isEmpty());
      verify(shim.metrics(), times(2)).increment(BulkListener.class, "bulk_item_requeue", 1);
      verify(shim.metrics()).increment(BulkListener.class, "bulk_item_transfer_failure", 1);

      release.countDown();
      await().atMost(TIMEOUT).until(() -> submitted.size() == 2);
      shim.getBulkWriteResultTracker().recordEnqueued(1);
      assertTrue(shim.retry(rejected), "rejection must clear the retry attempt");
      await().atMost(TIMEOUT).until(() -> submitted.size() == 3);
      assertEquals(submitted, List.of("a", "b", "c"));
    } finally {
      release.countDown();
      try {
        callback.join(TIMEOUT.toMillis());
      } finally {
        shim.closeBulkProcessor();
      }
    }
  }

  @Test
  public void testDirectCloseReachesNativeCloseWhenRetryIsBlocked() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch closed = new CountDownLatch(1);
    TestShim shim =
        new TestShim(
            request -> {
              entered.countDown();
              // Simulate a native add that cannot be interrupted and needs native close.
              while (release.getCount() != 0) {
                try {
                  release.await();
                } catch (InterruptedException ignored) {
                  // Native close is what releases this operation.
                }
              }
              throw new IllegalStateException("processor closed");
            },
            () -> {
              closed.countDown();
              release.countDown();
            },
            200);
    FutureTask<Void> closing =
        new FutureTask<>(
            () -> {
              shim.closeBulkProcessor();
              return null;
            });
    Thread closer = new Thread(closing, "bulk-requeue-direct-close-test");
    closer.setDaemon(true);
    try {
      shim.getBulkWriteResultTracker().recordEnqueued(2);
      assertTrue(shim.retry(new IndexRequest("idx").id("a")));
      assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
      assertTrue(shim.retry(new IndexRequest("idx").id("b")));
      closer.start();
      closing.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      assertEquals(closed.getCount(), 0L);
      shim.getBulkWriteResultTracker().awaitIdle(TIMEOUT);
      assertEquals(shim.drainBulkTransferFailures(), 2L);
    } finally {
      release.countDown();
      closer.join(TIMEOUT.toMillis());
      shim.closeBulkProcessor();
    }
  }

  private static void assertFailuresSettleAndClearAttempts(TestShim shim) throws Exception {
    DocWriteRequest<?> request = new IndexRequest("idx").id("a").source(Collections.emptyMap());
    // maxAttempts is one. Reusing the key proves the failed submission cleared its attempt state.
    for (int i = 0; i < 2; i++) {
      shim.getBulkWriteResultTracker().recordEnqueued(1);
      assertTrue(shim.retry(request));
      shim.getBulkWriteResultTracker().awaitIdle(TIMEOUT);
      assertEquals(shim.getBulkWriteResultTracker().getPendingItems(), 0);
      assertEquals(shim.drainBulkTransferFailures(), 1L);
    }
    await()
        .atMost(TIMEOUT)
        .untilAsserted(
            () ->
                verify(shim.metrics(), times(2))
                    .increment(BulkListener.class, "bulk_item_transfer_failure", 1));
  }

  @DataProvider
  public Object[][] interrupts() {
    return new Object[][] {{false}, {true}};
  }

  @Test(dataProvider = "interrupts")
  public void testCloseDrainsAcceptedRequeuesBeforeClosingProcessor(boolean interrupt)
      throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    List<String> events = new CopyOnWriteArrayList<>();
    TestShim shim =
        new TestShim(
            request -> {
              entered.countDown();
              try {
                assertTrue(release.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
              }
              events.add(request.id());
            },
            () -> events.add("close"));
    FutureTask<Boolean> closing =
        new FutureTask<>(
            () -> {
              shim.closeBulkProcessor();
              return Thread.currentThread().isInterrupted();
            });
    Thread closer = new Thread(closing, "bulk-requeue-close-test");
    closer.setDaemon(true);
    try {
      shim.getBulkWriteResultTracker().recordEnqueued(2);
      assertTrue(shim.retry(new IndexRequest("idx").id("a")));
      assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
      assertTrue(shim.retry(new IndexRequest("idx").id("b")));
      closer.start();
      await()
          .atMost(TIMEOUT)
          .until(() -> closing.isDone() || closer.getState() == Thread.State.TIMED_WAITING);
      assertFalse(closing.isDone(), "close must wait for accepted requeues");
      assertTrue(events.isEmpty(), "the processor must remain open while a retry is blocked");
      if (interrupt) {
        closer.interrupt();
      }
      release.countDown();
      assertEquals(
          closing.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).booleanValue(), interrupt);
      assertEquals(events, List.of("a", "b", "close"));
      // Enqueueing the retries does not count them a second time or prematurely complete them.
      assertEquals(shim.getBulkWriteResultTracker().getPendingItems(), 2);
    } finally {
      release.countDown();
      closer.join(TIMEOUT.toMillis());
      shim.closeBulkProcessor();
    }
  }

  @Test
  public void testBoundedCloseSettlesQueuedAndInterruptedRequeues() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch closed = new CountDownLatch(1);
    TestShim shim =
        new TestShim(
            request -> {
              entered.countDown();
              try {
                release.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
              }
            },
            closed::countDown);
    try {
      assertTrue(shim.claimBulkProcessorClose());
      // CLOSING must still permit retries while the shutdown flush drains pending writes.
      shim.getBulkWriteResultTracker().recordEnqueued(2);
      assertTrue(shim.retry(new IndexRequest("idx").id("a")));
      assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
      assertTrue(shim.retry(new IndexRequest("idx").id("b")));

      assertThrows(TimeoutException.class, () -> shim.closeBulkProcessorWithin(200));
      assertTrue(closed.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
      shim.getBulkWriteResultTracker().awaitIdle(TIMEOUT);
      assertEquals(shim.getBulkWriteResultTracker().getPendingItems(), 0);
      assertEquals(shim.drainBulkTransferFailures(), 2L);
      await()
          .atMost(TIMEOUT)
          .untilAsserted(
              () ->
                  verify(shim.metrics(), times(2))
                      .increment(BulkListener.class, "bulk_item_transfer_failure", 1));
    } finally {
      release.countDown();
      shim.closeBulkProcessor();
    }
  }

  private static class TestShim extends AbstractBulkProcessorShim<Object> {
    private final Consumer<DocWriteRequest<?>> add;
    private final Runnable close;
    private final long drainTimeoutMillis;

    TestShim(Consumer<DocWriteRequest<?>> add, Runnable close) {
      this(add, close, TIMEOUT.toMillis());
    }

    TestShim(Consumer<DocWriteRequest<?>> add, Runnable close, long drainTimeoutMillis) {
      this.add = add;
      this.close = close;
      this.drainTimeoutMillis = drainTimeoutMillis;
      configureBulkProcessorWriteOptions(true, 1);
      metricUtils = mock(MetricUtils.class);
      initBulkProcessors(1, completionTracker -> new Object());
    }

    @Override
    protected int requeueQueueCapacity() {
      return 1;
    }

    @Override
    protected long requeueDrainTimeoutMillis() {
      return drainTimeoutMillis;
    }

    void failRequest(DocWriteRequest<?> request) {
      bulkWriteResultTracker.recordEnqueued(1);
      BulkListener listener =
          BulkListener.create(
              WriteRequest.RefreshPolicy.NONE,
              metricUtils,
              bulkWriteResultTracker,
              bulkItemRequeueSupport);
      listener.afterBulk(1L, new BulkRequest().add(request), new SocketTimeoutException());
    }

    MetricUtils metrics() {
      return metricUtils;
    }

    boolean retry(DocWriteRequest<?> request) {
      return bulkItemRequeueSupport.tryRequeue(request);
    }

    @Override
    protected void addToProcessor(
        Object processor,
        DocWriteRequest<?> request,
        BulkProcessorCompletionTracker.Submission submission) {
      add.accept(request);
    }

    @Override
    protected void flushProcessor(Object processor) {}

    @Override
    protected void closeProcessor(Object processor) {
      close.run();
    }
  }
}

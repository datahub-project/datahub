package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.search.elasticsearch.update.BulkItemRequeueSupport;
import com.linkedin.metadata.search.elasticsearch.update.BulkListener;
import com.linkedin.metadata.search.elasticsearch.update.BulkProcessorCompletionTracker;
import com.linkedin.metadata.search.elasticsearch.update.BulkWriteResultTracker;
import com.linkedin.metadata.utils.elasticsearch.BulkProcessorFlushResult;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.action.DocWriteRequest;

/**
 * Abstract base class that provides common bulk processor functionality for search client shims.
 * This class handles the common patterns of managing multiple bulk processors with URN-based
 * consistent hashing.
 */
@Slf4j
public abstract class AbstractBulkProcessorShim<T> {

  private static final AtomicInteger REQUEUE_THREAD_ID = new AtomicInteger();
  private static final int DEFAULT_REQUEUE_QUEUE_CAPACITY = 10_000;
  private static final long DEFAULT_REQUEUE_DRAIN_TIMEOUT_MILLIS = 30_000;

  @Nullable private ExecutorService requeueExecutor;
  @Nullable protected MetricUtils metricUtils;

  protected int threadCount = 1;
  protected T[] bulkProcessors;
  protected BulkProcessorCompletionTracker[] completionTrackers;

  @Getter @Nonnull
  protected final BulkWriteResultTracker bulkWriteResultTracker = new BulkWriteResultTracker();

  protected boolean itemRequeueEnabled = true;
  protected int itemRequeueMaxAttempts = 3;

  @Nullable protected BulkItemRequeueSupport bulkItemRequeueSupport;

  private enum Lifecycle {
    OPEN,
    // A close owns the processors and is draining them; failed items may still be requeued.
    CLOSING,
    // Native processors are closed; any requeue would be dropped, so it is rejected instead.
    CLOSED
  }

  private final AtomicReference<Lifecycle> lifecycle = new AtomicReference<>(Lifecycle.OPEN);
  private volatile boolean receivedBulkWrites;

  /**
   * Initialize bulk processor infrastructure with common fields and build the processor array.
   * Subclasses should call this method with their processor supplier.
   */
  protected void initBulkProcessors(
      int threadCount, Function<BulkProcessorCompletionTracker, T> processorFactory) {
    this.threadCount = threadCount;
    // A listener still owns the native in-flight permit. Never run a retry on that thread,
    // including when the queue is full. Fail closed rather than growing the heap without bound.
    this.requeueExecutor =
        new ThreadPoolExecutor(
            1,
            1,
            0L,
            TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(requeueQueueCapacity()),
            task -> {
              Thread thread =
                  new Thread(task, "bulk-requeue-" + REQUEUE_THREAD_ID.incrementAndGet());
              thread.setDaemon(true);
              return thread;
            },
            new ThreadPoolExecutor.AbortPolicy());
    this.bulkItemRequeueSupport =
        new BulkItemRequeueSupport(
            itemRequeueEnabled, itemRequeueMaxAttempts, this::requeueFailedRequest);

    @SuppressWarnings("unchecked")
    T[] processors = (T[]) new Object[threadCount];
    BulkProcessorCompletionTracker[] trackers = new BulkProcessorCompletionTracker[threadCount];
    for (int i = 0; i < threadCount; i++) {
      trackers[i] = new BulkProcessorCompletionTracker();
      processors[i] = processorFactory.apply(trackers[i]);
    }
    this.bulkProcessors = processors;
    this.completionTrackers = trackers;
    lifecycle.set(Lifecycle.OPEN);
  }

  protected int requeueQueueCapacity() {
    return DEFAULT_REQUEUE_QUEUE_CAPACITY;
  }

  protected long requeueDrainTimeoutMillis() {
    return DEFAULT_REQUEUE_DRAIN_TIMEOUT_MILLIS;
  }

  public void configureBulkProcessorWriteOptions(
      boolean itemRequeueEnabled, int itemRequeueMaxAttempts) {
    this.itemRequeueEnabled = itemRequeueEnabled;
    this.itemRequeueMaxAttempts = itemRequeueMaxAttempts;
  }

  /**
   * Add a write request using URN-based consistent hashing for entity document consistency.
   * Subclasses must implement the actual processor-specific add logic.
   *
   * <p>The {@link OperationContext} is forwarded for wrapper-layer decoration (e.g. tenant routing
   * on the underlying write request). The base impl ignores it — bulk batching is intrinsically
   * cross-tenant, so per-request enrichment lives in the wrapper.
   */
  public void addBulk(
      @Nonnull OperationFingerprint opContext,
      @Nonnull String urn,
      @Nonnull DocWriteRequest<?> writeRequest) {
    receivedBulkWrites = true;
    bulkWriteResultTracker.recordEnqueued(1);
    int index = Math.floorMod(urn.hashCode(), threadCount);
    try {
      trackAndSubmit(index, writeRequest);
    } catch (RuntimeException | Error e) {
      bulkWriteResultTracker.recordUnrecoveredTransferFailure(1);
      throw e;
    }
  }

  /**
   * Flush all bulk processors. Subclasses must implement the actual processor-specific flush logic.
   */
  public void flushBulkProcessor() {
    if (bulkProcessors == null) {
      return;
    }
    for (T processor : bulkProcessors) {
      flushProcessor(processor);
    }
  }

  public void flushAndAwaitBulkTransfer(long timeoutMillis)
      throws InterruptedException, TimeoutException {
    flushBulkProcessor();
    bulkWriteResultTracker.awaitIdle(Duration.ofMillis(timeoutMillis));
  }

  public long drainBulkTransferFailures() {
    return bulkWriteResultTracker.drainUnrecoveredTransferFailures();
  }

  public int pendingBulkWriteCount() {
    return bulkWriteResultTracker.getPendingItems();
  }

  @Nonnull
  public List<String> pendingBulkItems() {
    if (completionTrackers == null) {
      return List.of();
    }
    List<String> keys = new ArrayList<>();
    for (BulkProcessorCompletionTracker completionTracker : completionTrackers) {
      keys.addAll(completionTracker.pendingItemKeys());
    }
    return keys;
  }

  @Nonnull
  public BulkProcessorFlushResult flushBulkProcessorAndAwait(
      final long timeout, @Nonnull final TimeUnit timeUnit) {
    long timeoutNanos = Math.max(0, timeUnit.toNanos(timeout));
    long startNanos = System.nanoTime();
    BulkProcessorCompletionTracker.DrainBoundary[] boundaries =
        new BulkProcessorCompletionTracker.DrainBoundary[bulkProcessors.length];
    try {
      for (int i = 0; i < bulkProcessors.length; i++) {
        boundaries[i] =
            completionTrackers[i].beginDrain(
                remainingNanos(startNanos, timeoutNanos), TimeUnit.NANOSECONDS);
      }

      Future<?>[] flushFutures = new Future<?>[bulkProcessors.length];
      for (int i = 0; i < bulkProcessors.length; i++) {
        boolean readyToFlush =
            completionTrackers[i].awaitSubmissions(
                boundaries[i], remainingNanos(startNanos, timeoutNanos), TimeUnit.NANOSECONDS);
        if (readyToFlush) {
          final T processor = bulkProcessors[i];
          flushFutures[i] =
              completionTrackers[i].submitFlush(boundaries[i], () -> flushProcessor(processor));
        }
      }

      for (int i = 0; i < bulkProcessors.length; i++) {
        if (flushFutures[i] == null) {
          continue;
        }
        completionTrackers[i].awaitFlush(
            boundaries[i],
            flushFutures[i],
            remainingNanos(startNanos, timeoutNanos),
            TimeUnit.NANOSECONDS);
      }

      BulkProcessorFlushResult result = BulkProcessorFlushResult.empty();
      for (int i = 0; i < bulkProcessors.length; i++) {
        result =
            result.plus(
                completionTrackers[i].awaitDrain(
                    boundaries[i], remainingNanos(startNanos, timeoutNanos), TimeUnit.NANOSECONDS));
      }
      return result;
    } finally {
      for (int i = 0; i < boundaries.length; i++) {
        if (boundaries[i] != null) {
          completionTrackers[i].abortDrain(boundaries[i]);
        }
      }
    }
  }

  /**
   * Claims the close of this shim's processors. Several {@code ESBulkProcessor}s can share one shim
   * (the Spring bean, the registry entry, aliased clusters); only the first claim drains them.
   *
   * @return false if another close already claimed or finished it
   */
  public boolean claimBulkProcessorClose() {
    return lifecycle.compareAndSet(Lifecycle.OPEN, Lifecycle.CLOSING);
  }

  public boolean hasReceivedBulkWrites() {
    return receivedBulkWrites;
  }

  /**
   * Close all bulk processors. Subclasses must implement the actual processor-specific close logic.
   */
  public void closeBulkProcessor() {
    lifecycle.set(Lifecycle.CLOSED);
    long deadlineNanos =
        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(requeueDrainTimeoutMillis());
    closeRequeuesAndNativeWithin(deadlineNanos);
  }

  /**
   * Shutdown drain within one budget. The flush and the native close can each block on a bulk still
   * on the wire, so each runs on a daemon thread and the caller waits only for what remains. Work
   * still running when the budget expires is left on its daemon thread; closing the client then
   * aborts it, and the failure is recorded as unrecovered.
   */
  public void closeBulkProcessorWithin(long timeoutMillis)
      throws InterruptedException, TimeoutException {
    long deadlineNanos =
        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0, timeoutMillis));
    try {
      flushAndAwaitWithin(deadlineNanos);
    } finally {
      lifecycle.set(Lifecycle.CLOSED);
      closeNativeWithin(deadlineNanos);
    }
  }

  private void flushAndAwaitWithin(long deadlineNanos)
      throws InterruptedException, TimeoutException {
    if (!runWithin(
        "bulk-processor-close-flush", this::flushBulkProcessor, millisUntil(deadlineNanos))) {
      throw new TimeoutException(
          "Flushing bulk processors did not finish within the shutdown budget");
    }
    bulkWriteResultTracker.awaitIdle(
        Duration.ofNanos(Math.max(0, deadlineNanos - System.nanoTime())));
  }

  private void closeNativeWithin(long deadlineNanos) {
    boolean closed;
    try {
      closed =
          runWithin(
              "bulk-processor-close",
              () -> closeRequeuesAndNativeWithin(deadlineNanos),
              millisUntil(deadlineNanos));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      closed = false;
    }
    if (!closed) {
      log.warn(
          "Bulk processor close did not finish within the shutdown budget; closing the client will"
              + " abort {} in-flight item(s)",
          bulkWriteResultTracker.getPendingItems());
    }
  }

  private void closeRequeuesAndNativeWithin(long deadlineNanos) {
    boolean interrupted = false;
    try {
      if (requeueExecutor != null) {
        requeueExecutor.shutdown();
        while (!requeueExecutor.isTerminated()) {
          long remainingNanos = deadlineNanos - System.nanoTime();
          if (remainingNanos <= 0) {
            break;
          }
          try {
            requeueExecutor.awaitTermination(remainingNanos, TimeUnit.NANOSECONDS);
          } catch (InterruptedException e) {
            interrupted = true;
          }
        }
        if (!requeueExecutor.isTerminated()) {
          // The same shutdown budget applies to requeues. Tasks that never started will not
          // receive native callbacks; settle them here. A running native add may still need the
          // upstream client close to unblock it.
          for (Runnable abandoned : requeueExecutor.shutdownNow()) {
            ((AbandonableRequeue) abandoned)
                .fail(new RejectedExecutionException("Bulk processor shutdown budget exhausted"));
          }
        }
      }
    } finally {
      try {
        closeNativeProcessors();
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  private void closeNativeProcessors() {
    if (completionTrackers != null) {
      for (BulkProcessorCompletionTracker completionTracker : completionTrackers) {
        completionTracker.shutdownFlushExecutor();
      }
    }
    if (bulkProcessors == null) {
      return;
    }
    for (T processor : bulkProcessors) {
      closeProcessor(processor);
    }
  }

  /**
   * Runs {@code action} on a daemon thread and waits up to {@code timeoutMillis}. Returns false if
   * it is still running so the caller can move on. A RuntimeException from the action is rethrown.
   */
  private static boolean runWithin(String name, Runnable action, long timeoutMillis)
      throws InterruptedException {
    AtomicReference<RuntimeException> failure = new AtomicReference<>();
    Thread thread =
        new Thread(
            () -> {
              try {
                action.run();
              } catch (RuntimeException e) {
                failure.set(e);
              }
            },
            name);
    thread.setDaemon(true);
    thread.start();
    // Thread.join(0) waits forever, so a spent budget still allows one millisecond.
    thread.join(Math.max(1, timeoutMillis));
    if (thread.isAlive()) {
      return false;
    }
    RuntimeException e = failure.get();
    if (e != null) {
      throw e;
    }
    return true;
  }

  private static long millisUntil(long deadlineNanos) {
    return Math.max(0, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
  }

  /**
   * Requeue without {@code recordEnqueued}: the item is already pending from the original add.
   * Rejection before acceptance is reported to the listener, which settles the item. Once the shim
   * accepts a retry, only the shim settles an asynchronous submission failure.
   */
  protected void requeueFailedRequest(@Nonnull DocWriteRequest<?> writeRequest) {
    if (lifecycle.get() == Lifecycle.CLOSED
        || requeueExecutor == null
        || bulkProcessors == null
        || bulkProcessors.length == 0
        || completionTrackers == null) {
      throw new RejectedExecutionException("Bulk processors closed or not initialized");
    }
    requeueExecutor.execute(new RequeueTask(writeRequest));
  }

  private interface AbandonableRequeue extends Runnable {
    void fail(Throwable failure);
  }

  private final class RequeueTask implements AbandonableRequeue {
    private final DocWriteRequest<?> request;

    private RequeueTask(DocWriteRequest<?> request) {
      this.request = request;
    }

    @Override
    public void run() {
      try {
        String routingKey =
            request.id() != null
                ? request.id()
                : String.valueOf(request.index()) + ":" + System.identityHashCode(request);
        int index = Math.floorMod(routingKey.hashCode(), threadCount);
        trackAndSubmit(index, request);
      } catch (RuntimeException e) {
        fail(e);
      } catch (Error e) {
        fail(e);
        throw e;
      }
    }

    @Override
    public void fail(Throwable failure) {
      log.warn(
          "Failed to requeue bulk item index [{}] id [{}]", request.index(), request.id(), failure);
      if (bulkItemRequeueSupport != null) {
        bulkItemRequeueSupport.clearAttempts(request);
      }
      bulkWriteResultTracker.recordUnrecoveredTransferFailure(1);
      if (metricUtils != null) {
        try {
          metricUtils.increment(BulkListener.class, "bulk_item_transfer_failure", 1);
        } catch (RuntimeException e) {
          // A metrics failure must not prevent other abandoned retries from being settled.
          log.warn("Failed to record bulk requeue transfer failure metric", e);
        }
      }
    }
  }

  private void trackAndSubmit(int index, @Nonnull DocWriteRequest<?> writeRequest) {
    completionTrackers[index].track(
        writeRequest,
        submission -> addToProcessor(bulkProcessors[index], writeRequest, submission));
  }

  private static long remainingNanos(long startNanos, long timeoutNanos) {
    return Math.max(0, timeoutNanos - (System.nanoTime() - startNanos));
  }

  /**
   * Add a write request to a specific processor. Subclasses must implement this method to handle
   * the specific processor type.
   */
  protected abstract void addToProcessor(
      T processor,
      DocWriteRequest<?> writeRequest,
      BulkProcessorCompletionTracker.Submission submission);

  /**
   * Flush a specific processor. Subclasses must implement this method to handle the specific
   * processor type.
   */
  protected abstract void flushProcessor(T processor);

  /**
   * Close a specific processor. Subclasses must implement this method to handle the specific
   * processor type.
   */
  protected abstract void closeProcessor(T processor);
}

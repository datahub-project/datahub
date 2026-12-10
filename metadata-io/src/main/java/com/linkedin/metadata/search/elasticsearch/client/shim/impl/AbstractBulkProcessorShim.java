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
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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

  protected int threadCount = 1;
  protected T[] bulkProcessors;
  protected BulkProcessorCompletionTracker[] completionTrackers;

  @Getter @Nonnull
  protected final BulkWriteResultTracker bulkWriteResultTracker = new BulkWriteResultTracker();

  protected boolean itemRequeueEnabled = true;
  protected int itemRequeueMaxAttempts = 3;

  @Nullable protected BulkItemRequeueSupport bulkItemRequeueSupport;

  // Bounds the re-adds waiting for the requeue worker. A full queue declines the requeue, so the
  // item is recorded as unrecovered instead of building up memory during an outage. The capacity
  // follows the bulk size (see requeueQueueCapacity) because one failed bulk requeues every item in
  // it at once.
  private static final int MIN_REQUEUE_QUEUE_CAPACITY = 1000;
  // Bulks per processor that can fail while the worker is still draining an earlier one: the bulk
  // on the wire and the one filling behind it.
  private static final int REQUEUE_HEADROOM_BULKS = 2;
  private static final String METRIC_REQUEUE_REJECTED = "bulk_item_requeue_rejected";
  // Same name and class as the listeners' metric so worker-side failures land in that series.
  private static final String METRIC_TRANSFER_FAILURE = "bulk_item_transfer_failure";
  @Nullable private volatile ThreadPoolExecutor requeueExecutor;
  @Nullable private volatile MetricUtils metricUtils;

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
      int threadCount,
      int bulkRequestsLimit,
      @Nullable MetricUtils metricUtils,
      Function<BulkProcessorCompletionTracker, T> processorFactory) {
    this.threadCount = threadCount;
    this.metricUtils = metricUtils;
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
    ThreadPoolExecutor previous = requeueExecutor;
    requeueExecutor = newRequeueExecutor(requeueQueueCapacity(bulkRequestsLimit, threadCount));
    if (previous != null) {
      // Re-initialisation can change the bulk size, so the old queue is retired rather than reused.
      // Tasks already queued still run.
      previous.shutdown();
    }
    lifecycle.set(Lifecycle.OPEN);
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
    shutdownRequeues();
    closeNativeProcessors();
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
      // Synchronous so queued re-adds are counted before the caller reads the failure count.
      shutdownRequeues();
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
              "bulk-processor-close", this::closeNativeProcessors, millisUntil(deadlineNanos));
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
   * Requeue without {@code recordEnqueued}: the item is already pending from the original add. The
   * re-add runs on a worker because this is called from a bulk callback. A processor add can wait
   * on a lock held by a flush that is waiting for this callback's bulk, so blocking here could
   * deadlock. A re-add that fails on the worker is recorded as unrecovered there. This throws only
   * when the item is not queued, and then the listener records it.
   */
  protected void requeueFailedRequest(@Nonnull DocWriteRequest<?> writeRequest) {
    if (lifecycle.get() == Lifecycle.CLOSED) {
      throw new IllegalStateException("Cannot requeue bulk item; bulk processors are closed");
    }
    ThreadPoolExecutor executor = requeueExecutor;
    if (bulkProcessors == null
        || bulkProcessors.length == 0
        || completionTrackers == null
        || executor == null) {
      throw new IllegalStateException("Cannot requeue bulk item; processors not initialized");
    }
    String routingKey =
        writeRequest.id() != null
            ? writeRequest.id()
            : String.valueOf(writeRequest.index()) + ":" + System.identityHashCode(writeRequest);
    int index = Math.floorMod(routingKey.hashCode(), threadCount);
    try {
      executor.execute(new RequeueTask(index, writeRequest));
    } catch (RejectedExecutionException e) {
      // The listener records the unrecovered failure and its metric; this one tells an operator the
      // cause is an undersized requeue queue rather than a failing cluster.
      incrementMetric(METRIC_REQUEUE_REJECTED);
      throw new IllegalStateException("Cannot requeue bulk item; requeue queue is full", e);
    }
  }

  /**
   * One failed bulk requeues up to {@code bulkRequestsLimit} items at once, and every processor can
   * fail a bulk concurrently, so the queue scales with both.
   */
  static int requeueQueueCapacity(int bulkRequestsLimit, int threadCount) {
    long capacity =
        (long) Math.max(1, bulkRequestsLimit) * Math.max(1, threadCount) * REQUEUE_HEADROOM_BULKS;
    return (int) Math.min(Integer.MAX_VALUE, Math.max(MIN_REQUEUE_QUEUE_CAPACITY, capacity));
  }

  private static ThreadPoolExecutor newRequeueExecutor(int queueCapacity) {
    ThreadPoolExecutor executor =
        new ThreadPoolExecutor(
            1,
            1,
            1,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(queueCapacity),
            runnable -> {
              Thread thread = new Thread(runnable, "bulk-processor-requeue");
              thread.setDaemon(true);
              return thread;
            },
            new ThreadPoolExecutor.AbortPolicy());
    executor.allowCoreThreadTimeOut(true);
    return executor;
  }

  /**
   * Stops accepting requeues. A re-add still queued is never run, so it is recorded as unrecovered
   * here. A re-add already running finishes on its own, the same as a bulk already on the wire.
   */
  private void shutdownRequeues() {
    ThreadPoolExecutor executor = requeueExecutor;
    if (executor == null) {
      return;
    }
    for (Runnable queued : executor.shutdownNow()) {
      if (queued instanceof RequeueWork) {
        ((RequeueWork) queued).abandon(new IllegalStateException("bulk processors are closed"));
      }
    }
  }

  /** A queued re-add that can be abandoned. Not generic, so the shim type does not leak into it. */
  private interface RequeueWork extends Runnable {
    void abandon(Throwable cause);
  }

  /** A re-add queued by {@link #requeueFailedRequest}. */
  private final class RequeueTask implements RequeueWork {
    private final int index;
    private final DocWriteRequest<?> writeRequest;

    RequeueTask(int index, @Nonnull DocWriteRequest<?> writeRequest) {
      this.index = index;
      this.writeRequest = writeRequest;
    }

    @Override
    public void run() {
      try {
        if (lifecycle.get() == Lifecycle.CLOSED) {
          throw new IllegalStateException("bulk processors are closed");
        }
        trackAndSubmit(index, writeRequest);
      } catch (RuntimeException e) {
        abandon(e);
      } catch (Error e) {
        // Account for the item first: nothing else resolves it, so a leaked pending count would
        // fail every later drain. Then rethrow so a fatal error is not swallowed.
        abandon(e);
        throw e;
      }
    }

    @Override
    public void abandon(@Nonnull Throwable cause) {
      log.warn(
          "Bulk item requeue failed for index [{}] id [{}]; recorded as unrecovered: {}",
          writeRequest.index(),
          writeRequest.id(),
          cause.toString());
      bulkWriteResultTracker.recordUnrecoveredTransferFailure(1);
      incrementMetric(METRIC_TRANSFER_FAILURE);
      if (bulkItemRequeueSupport != null) {
        bulkItemRequeueSupport.clearAttempts(writeRequest);
      }
    }
  }

  private void incrementMetric(String name) {
    MetricUtils metrics = metricUtils;
    if (metrics != null) {
      metrics.increment(BulkListener.class, name, 1);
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

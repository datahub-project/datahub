package com.linkedin.datahub.upgrade.system.retired;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * Runs the cleanup's per-aspect writes, such as removing a reference from one aspect or deleting
 * one record, on a fixed number of writers.
 *
 * <p>A handler opens a {@link Pass} for one tombstone and hands it one batch at a time, such as a
 * page of referrers ({@link Pass#writeAll}). The writers take the batch's items in order, and the
 * call returns once every item is written, so the handler's order between batches, and between
 * handlers, stays as it was. Before each write, a writer:
 *
 * <ol>
 *   <li>pauses for the pass's write delay, if it wrote before in this pass, and writes nothing more
 *       if the pass stopped meanwhile;
 *   <li>renews the lock if {@value #LOCK_RENEW_INTERVAL_MS} ms have passed since it was last
 *       renewed, by any writer or by the handler.
 * </ol>
 *
 * <p>The handler's thread renews the lock too while it waits for a batch, in case every writer is
 * in a long write. If the lock is lost, or a write throws what the handler doesn't catch, the pass
 * stops: no writer starts another write, and {@link Pass#writeAll} throws it once the writes
 * already under way have finished. Every later batch of that pass throws it too, without writing.
 *
 * <p>With one writer, the writes run on the handler's thread, one after the other.
 */
@Slf4j
public class RetiredWriterPool {

  /** Between two lock renewals, at least this long passes. */
  public static final long LOCK_RENEW_INTERVAL_MS = 10_000;

  @Getter private final int writers;
  private final RolloutFinishedCheck.Sleeper sleeper;
  private final LongSupplier clock;

  /**
   * @param writers how many writes run at once; at least 1
   */
  public RetiredWriterPool(
      final int writers,
      @Nonnull final RolloutFinishedCheck.Sleeper sleeper,
      @Nonnull final LongSupplier clock) {
    if (writers < 1) {
      throw new IllegalArgumentException("At least one writer, got " + writers);
    }
    this.writers = writers;
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Opens a pass for one handler's writes for one tombstone. Close it once the handler is done.
   *
   * @param writeDelayMs how long each writer pauses between two of its writes; not negative
   */
  @Nonnull
  public Pass open(@Nonnull final RetiredTombstoneRun run, final long writeDelayMs) {
    if (writeDelayMs < 0) {
      throw new IllegalArgumentException("The write delay can't be negative, got " + writeDelayMs);
    }
    return new Pass(run, writeDelayMs);
  }

  /** One handler's writes for one tombstone. */
  public final class Pass implements AutoCloseable {

    private final RetiredTombstoneRun run;
    private final long writeDelayMs;

    /** Whether each writer has written in this pass, by writer index. */
    private final boolean[] wrote = new boolean[writers];

    private final AtomicBoolean stopped = new AtomicBoolean();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private long lockRenewedAtMs;
    @Nullable private ExecutorService executor;

    private Pass(@Nonnull final RetiredTombstoneRun run, final long writeDelayMs) {
      this.run = Objects.requireNonNull(run, "run");
      this.writeDelayMs = writeDelayMs;
      this.lockRenewedAtMs = clock.getAsLong();
    }

    /**
     * Writes each item with {@code write}, on the pool's writers, and returns once every item is
     * written. Then calls {@code written}, on this thread and in the items' order, with each item
     * and what {@code write} returned for it.
     *
     * <p>{@code write} runs on several threads at once: what it counts must be thread-safe. It
     * should catch what a failed write throws and count it; what it throws stops the pass. If the
     * pass stops, {@code written} is called for the items written before it stopped, and then this
     * throws.
     *
     * @throws RetiredEntitiesLockLostException if the lock was lost; nothing more is written
     * @throws RuntimeException what {@code write} threw, or what {@code written} throws
     */
    public <T, R> void writeAll(
        @Nonnull final List<T> items,
        @Nonnull final Function<T, R> write,
        @Nonnull final BiConsumer<T, R> written) {
      throwIfStopped();
      if (items.isEmpty()) {
        return;
      }
      final Object[] results = new Object[items.size()];
      final boolean[] done = new boolean[items.size()];
      final AtomicInteger next = new AtomicInteger();
      final int concurrency = Math.min(writers, items.size());
      if (concurrency == 1) {
        work(0, items, next, write, results, done);
      } else {
        final List<Future<?>> futures = new ArrayList<>(concurrency);
        for (int slot = 0; slot < concurrency; slot++) {
          final int writer = slot;
          futures.add(executor().submit(() -> work(writer, items, next, write, results, done)));
        }
        awaitAll(futures);
      }
      try {
        for (int i = 0; i < items.size(); i++) {
          if (done[i]) {
            @SuppressWarnings("unchecked")
            final R result = (R) results[i];
            written.accept(items.get(i), result);
          }
        }
      } finally {
        // A lost lock goes before what written threw: the step must stop the run.
        throwIfStopped();
      }
    }

    /** Renews the lock from the handler's thread, so the writers needn't for a while. */
    public synchronized void renewLock() {
      run.renewLock();
      lockRenewedAtMs = clock.getAsLong();
    }

    @Override
    public void close() {
      if (executor != null) {
        executor.shutdownNow();
      }
    }

    @Nonnull
    private ExecutorService executor() {
      if (executor == null) {
        final AtomicInteger threads = new AtomicInteger();
        final String prefix = "retired-writer-" + run.getTombstone().key() + "-";
        final ThreadFactory factory =
            runnable -> {
              final Thread thread = new Thread(runnable, prefix + threads.incrementAndGet());
              thread.setDaemon(true);
              return thread;
            };
        executor = Executors.newFixedThreadPool(writers, factory);
      }
      return executor;
    }

    /** One writer: takes the batch's next item until none is left or the pass stops. */
    private <T, R> void work(
        final int writer,
        @Nonnull final List<T> items,
        @Nonnull final AtomicInteger next,
        @Nonnull final Function<T, R> write,
        @Nonnull final Object[] results,
        @Nonnull final boolean[] done) {
      try {
        while (!stopped.get()) {
          final int index = next.getAndIncrement();
          if (index >= items.size()) {
            return;
          }
          if (wrote[writer] && writeDelayMs > 0) {
            sleeper.sleep(writeDelayMs);
            // Another writer may have stopped the pass, such as on a lost lock, while this one
            // paused.
            if (stopped.get()) {
              return;
            }
          }
          renewLockIfDue();
          results[index] = write.apply(items.get(index));
          done[index] = true;
          wrote[writer] = true;
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        stop(new IllegalStateException("Interrupted between retired-entity cleanup writes", e));
      } catch (Throwable e) {
        stop(e);
      }
    }

    /**
     * Waits for every writer, renewing the lock while it waits. Each writer stops on its own once
     * the pass stops.
     */
    private void awaitAll(@Nonnull final List<Future<?>> futures) {
      for (Future<?> future : futures) {
        while (true) {
          try {
            future.get(LOCK_RENEW_INTERVAL_MS, TimeUnit.MILLISECONDS);
            break;
          } catch (TimeoutException e) {
            try {
              renewLockIfDue();
            } catch (RuntimeException lost) {
              stop(lost);
            }
          } catch (ExecutionException e) {
            stop(e.getCause());
            break;
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            stop(
                new IllegalStateException(
                    "Interrupted while retired-entity cleanup writes ran", e));
            close();
            throwIfStopped();
          }
        }
      }
    }

    private synchronized void renewLockIfDue() {
      final long now = clock.getAsLong();
      if (now - lockRenewedAtMs >= LOCK_RENEW_INTERVAL_MS) {
        run.renewLock();
        lockRenewedAtMs = now;
      }
    }

    /** Stops the pass. A lost lock wins over any other failure, so the step stops the run. */
    private void stop(@Nonnull final Throwable why) {
      failure.accumulateAndGet(
          why,
          (first, next) ->
              first == null
                      || (!(first instanceof RetiredEntitiesLockLostException)
                          && next instanceof RetiredEntitiesLockLostException)
                  ? next
                  : first);
      stopped.set(true);
    }

    private void throwIfStopped() {
      if (!stopped.get()) {
        return;
      }
      final Throwable why = failure.get();
      if (why instanceof RuntimeException runtime) {
        throw runtime;
      }
      if (why instanceof Error error) {
        throw error;
      }
      throw new IllegalStateException("Retired-entity cleanup writes stopped", why);
    }
  }

  /**
   * The first failure in the order the writes were handed out, among writes that may finish in any
   * order, so the record names the same one whatever the number of writers.
   */
  public static final class FirstFailure {

    private record Entry(long order, @Nonnull String message) {}

    private final AtomicReference<Entry> first = new AtomicReference<>();

    /**
     * @param order the write's place in the order it was handed out
     */
    public void record(final long order, @Nonnull final String message) {
      first.accumulateAndGet(
          new Entry(order, message),
          (current, candidate) ->
              current == null || candidate.order() < current.order() ? candidate : current);
    }

    /** The first failure's message, or null when none failed. */
    @Nullable
    public String message() {
      final Entry entry = first.get();
      return entry == null ? null : entry.message();
    }
  }
}

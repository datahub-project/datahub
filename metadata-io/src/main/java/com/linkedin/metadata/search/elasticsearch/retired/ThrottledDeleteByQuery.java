package com.linkedin.metadata.search.elasticsearch.retired;

import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.tasks.GetTaskRequest;
import org.opensearch.client.tasks.GetTaskResponse;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.opensearch.index.reindex.BulkByScrollTask;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.index.reindex.UpdateByQueryRequest;
import org.opensearch.tasks.RawTaskStatus;
import org.opensearch.tasks.Task;

/**
 * Changes the documents of a {@link DeleteByQueryTarget}, deleting them or updating them with a
 * script ({@link ByQueryChange}), with by-query tasks that run in slices, throttled, and carry on
 * past version conflicts. It waits for each task, calling back between polls so a caller can renew
 * a lock, and runs another task while the query still matches documents, up to the retry limit. A
 * task that runs past the timeout, or that the caller stops by throwing from the callback, is
 * cancelled. An update must leave a document unmatched, or every task will find it again.
 *
 * <p>Requests go to the cluster that serves the target's component, with the operation context, so
 * the client layer scopes them to the operation's tenant as it does every other request.
 */
@Slf4j
public class ThrottledDeleteByQuery {

  /** Pauses between polls; {@code Thread::sleep} outside tests. */
  @FunctionalInterface
  public interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  /**
   * @param batchSize documents per scroll batch of a task
   * @param slices parallel slices per task; {@link AbstractBulkByScrollRequest#AUTO_SLICES} lets
   *     the engine pick
   * @param requestsPerSecond documents per second for a task, across its slices; zero or less turns
   *     the throttle off
   * @param pollMs the longest time between looks at a running task; the first looks come sooner, so
   *     a task that finishes quickly isn't held for a whole interval
   * @param timeoutMs how long one task may run before it's cancelled and the change fails
   * @param retries how many more tasks may run while the query still matches documents
   */
  public record Settings(
      int batchSize,
      int slices,
      float requestsPerSecond,
      long pollMs,
      long timeoutMs,
      int retries) {

    public Settings {
      if (batchSize <= 0) {
        throw new IllegalArgumentException("The batch size must be positive, got " + batchSize);
      }
      if (slices < 0) {
        throw new IllegalArgumentException("Slices can't be negative, got " + slices);
      }
      if (pollMs <= 0) {
        throw new IllegalArgumentException("The poll interval must be positive, got " + pollMs);
      }
      if (timeoutMs <= 0) {
        throw new IllegalArgumentException("The timeout must be positive, got " + timeoutMs);
      }
      if (retries < 0) {
        throw new IllegalArgumentException("Retries can't be negative, got " + retries);
      }
    }
  }

  /**
   * @param changed documents the tasks reported as deleted, or as updated
   * @param remaining documents the query still matched after the last task
   * @param tasks tasks run
   */
  public record Outcome(long changed, long remaining, int tasks) {

    public boolean isComplete() {
      return remaining == 0;
    }
  }

  /**
   * Most tasks on a small or already cleaned index end within a few hundred ms, so the first look
   * comes after this long and the wait doubles up to {@link Settings#pollMs()}.
   */
  static final long FIRST_POLL_MS = 100;

  private final Settings settings;
  private final LongSupplier clock;
  private final Sleeper sleeper;

  public ThrottledDeleteByQuery(
      @Nonnull final Settings settings,
      @Nonnull final LongSupplier clock,
      @Nonnull final Sleeper sleeper) {
    this.settings = Objects.requireNonNull(settings, "settings");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
  }

  /** Counts the documents the target's query matches; 0 when the target has no index. */
  public long count(OperationContext opContext, @Nonnull final DeleteByQueryTarget target) {
    if (target.indices().isEmpty()) {
      return 0;
    }
    return count(opContext, SearchClients.forComponent(opContext, target.component()), target);
  }

  /**
   * Runs by-query tasks that make {@code change} until the query matches no document or the retries
   * run out. The count after each task checks the change; it never decides whether to start one, so
   * a stale or wrong count can't leave documents behind.
   *
   * @param betweenPolls called while a task runs, between looks at it; an exception it throws
   *     cancels the task and propagates
   * @throws IllegalStateException if a task can't be started or read, or runs past the timeout
   */
  @Nonnull
  public Outcome run(
      OperationContext opContext,
      @Nonnull final DeleteByQueryTarget target,
      @Nonnull final ByQueryChange change,
      @Nonnull final Runnable betweenPolls) {
    if (target.indices().isEmpty()) {
      return new Outcome(0, 0, 0);
    }
    final SearchClientShim<?> client = SearchClients.forComponent(opContext, target.component());
    long changed = 0;
    int tasks = 0;
    while (true) {
      changed += runTask(opContext, client, target, change, betweenPolls);
      tasks++;
      final long remaining = count(opContext, client, target);
      if (remaining > 0) {
        log.info(
            "{} document(s) still match in {} after {} task {} of at most {}",
            remaining,
            target.indices(),
            change.action(),
            tasks,
            settings.retries() + 1);
      }
      if (remaining == 0 || tasks > settings.retries()) {
        return new Outcome(changed, remaining, tasks);
      }
    }
  }

  /** Runs one task to its end, and returns how many documents it changed. */
  private long runTask(
      OperationContext opContext,
      @Nonnull final SearchClientShim<?> client,
      @Nonnull final DeleteByQueryTarget target,
      @Nonnull final ByQueryChange change,
      @Nonnull final Runnable betweenPolls) {
    final String task;
    try {
      task = submit(opContext, client, target, change);
    } catch (IOException e) {
      throw new IllegalStateException(
          "Couldn't start a " + change.action() + " task on " + target.indices(), e);
    }
    final int separator = task == null ? -1 : task.indexOf(':');
    if (separator <= 0) {
      throw new IllegalStateException(
          change.action() + " on " + target.indices() + " returned no task id, got '" + task + "'");
    }
    log.info("Started {} task {} on {}", change.action(), task, target.indices());
    final GetTaskRequest taskRequest =
        new GetTaskRequest(
            task.substring(0, separator), Long.parseLong(task.substring(separator + 1)));
    final long deadline = clock.getAsLong() + settings.timeoutMs();
    boolean ended = false;
    long waitMs = Math.min(FIRST_POLL_MS, settings.pollMs());
    try {
      while (true) {
        final Optional<GetTaskResponse> response =
            client.getTask(taskRequest, RequestOptions.DEFAULT);
        // A task the engine no longer knows has ended; the count that follows checks it.
        if (response.isEmpty() || response.get().isCompleted()) {
          ended = true;
          return response.map(finished -> changedCount(finished, change)).orElse(0L);
        }
        if (clock.getAsLong() >= deadline) {
          throw new IllegalStateException(
              change.action()
                  + " task "
                  + task
                  + " on "
                  + target.indices()
                  + " didn't finish within "
                  + settings.timeoutMs()
                  + " ms");
        }
        betweenPolls.run();
        sleeper.sleep(waitMs);
        waitMs = Math.min(waitMs * 2, settings.pollMs());
      }
    } catch (IOException e) {
      throw new IllegalStateException("Couldn't read " + change.action() + " task " + task, e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted while waiting for " + change.action() + " task " + task, e);
    } finally {
      if (!ended) {
        cancel(opContext, client, change, task);
      }
    }
  }

  private String submit(
      OperationContext opContext,
      @Nonnull final SearchClientShim<?> client,
      @Nonnull final DeleteByQueryTarget target,
      @Nonnull final ByQueryChange change)
      throws IOException {
    final String[] indices = target.indices().toArray(String[]::new);
    // Query and batch size have no setter on the shared base request, so each kind sets its own.
    if (change instanceof ByQueryChange.Update update) {
      final UpdateByQueryRequest request = configure(new UpdateByQueryRequest(indices));
      request.setQuery(target.query());
      request.setBatchSize(settings.batchSize());
      request.setScript(update.script());
      return client.submitUpdateByQueryTask(opContext, request, RequestOptions.DEFAULT);
    }
    final DeleteByQueryRequest request = configure(new DeleteByQueryRequest(indices));
    request.setQuery(target.query());
    request.setBatchSize(settings.batchSize());
    return client.submitDeleteByQueryTask(opContext, request, RequestOptions.DEFAULT);
  }

  /** Applies the settings every task shares, whatever it changes. */
  @Nonnull
  private <R extends AbstractBulkByScrollRequest<R>> R configure(@Nonnull final R request) {
    request.setSlices(settings.slices());
    request.setAbortOnVersionConflict(false);
    request.setRequestsPerSecond(
        settings.requestsPerSecond() > 0 ? settings.requestsPerSecond() : Float.POSITIVE_INFINITY);
    // The count that checks the change sees only what a refresh has made visible.
    request.setRefresh(true);
    return request;
  }

  private static long count(
      OperationContext opContext,
      @Nonnull final SearchClientShim<?> client,
      @Nonnull final DeleteByQueryTarget target) {
    final CountRequest request = new CountRequest(target.indices().toArray(String[]::new));
    request.query(target.query());
    try {
      return client.count(opContext, request, RequestOptions.DEFAULT).getCount();
    } catch (IOException e) {
      throw new IllegalStateException("Couldn't count documents in " + target.indices(), e);
    }
  }

  /**
   * The counter of a finished task that counts the documents it changed, deleted or updated, or 0
   * when the engine didn't report one.
   */
  static long changedCount(
      @Nonnull final GetTaskResponse response, @Nonnull final ByQueryChange change) {
    final boolean update = change instanceof ByQueryChange.Update;
    final Task.Status status =
        response.getTaskInfo() == null ? null : response.getTaskInfo().getStatus();
    if (status instanceof BulkByScrollTask.Status bulkStatus) {
      return update ? bulkStatus.getUpdated() : bulkStatus.getDeleted();
    }
    if (status instanceof RawTaskStatus rawStatus) {
      return asLong(rawStatus.toMap().get(update ? "updated" : "deleted"));
    }
    return 0;
  }

  private static long asLong(@Nullable final Object value) {
    return value instanceof Number number ? number.longValue() : 0;
  }

  /** Asks the engine to cancel the task. */
  private static void cancel(
      OperationContext opContext,
      @Nonnull final SearchClientShim<?> client,
      @Nonnull final ByQueryChange change,
      @Nonnull final String task) {
    try {
      client.performLowLevelRequest(opContext, new Request("POST", "/_tasks/" + task + "/_cancel"));
      log.info("Cancelled {} task {}", change.action(), task);
    } catch (Exception e) {
      log.warn("Couldn't cancel {} task {}; it may still be running", change.action(), task, e);
    }
  }
}

package com.linkedin.metadata.connectionregistry;

import com.google.common.annotations.VisibleForTesting;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Every platform instance claim, held in memory on each GMS node. The snapshot endpoint and the
 * claim lookup read it, so neither scans primary storage per request.
 *
 * <p>Refreshed on a fixed interval, like the policy cache. A stale copy is safe: a claim made since
 * the last refresh resolves on a later read, and an edge that misses it is emitted as before. Not
 * for finding claims to release: one missed there may never be looked for again.
 */
@Slf4j
public class PlatformInstanceRegistryCache implements AutoCloseable {

  /** Longest wait before a lookup retries a first load that failed. */
  private static final Duration MAX_LOAD_RETRY_BACKOFF = Duration.ofSeconds(10);

  /**
   * How old the claims may be when no refresh interval is set. Without a floor, every dataset
   * lookup in an OpenLineage event would scan every claim.
   */
  @VisibleForTesting static final Duration ON_DEMAND_MAX_AGE = Duration.ofSeconds(1);

  private final ConnectionClaimStore store;
  private final int refreshIntervalSeconds;
  @Nonnull private final Clock clock;
  @Nullable private final ScheduledExecutorService refreshExecutor;

  @Nonnull private final Duration loadRetryBackoff;

  @Nullable private volatile List<ConnectionClaim> claims;

  // Guarded by this. When the claims were last loaded on demand, with no refresh interval set.
  private long onDemandLoadedMillis;

  // Guarded by this. Set while the first load keeps failing, so lookups in between fail fast.
  @Nullable private Throwable lastLoadFailure;
  private long lastLoadFailureMillis;

  /**
   * @param refreshIntervalSeconds how often to reload; 0 or less reloads on demand instead, at most
   *     once per {@link #ON_DEMAND_MAX_AGE}.
   */
  public PlatformInstanceRegistryCache(
      @Nonnull ConnectionClaimStore store, int refreshIntervalSeconds, @Nonnull Clock clock) {
    this.store = store;
    this.refreshIntervalSeconds = refreshIntervalSeconds;
    this.clock = clock;
    Duration interval = Duration.ofSeconds(Math.max(refreshIntervalSeconds, 0));
    this.loadRetryBackoff =
        interval.compareTo(MAX_LOAD_RETRY_BACKOFF) < 0 ? interval : MAX_LOAD_RETRY_BACKOFF;
    if (refreshIntervalSeconds > 0) {
      refreshExecutor =
          Executors.newSingleThreadScheduledExecutor(
              runnable -> {
                Thread thread = new Thread(runnable, "platform-instance-registry-refresh");
                thread.setDaemon(true);
                return thread;
              });
      refreshExecutor.scheduleWithFixedDelay(
          this::refreshQuietly, refreshIntervalSeconds, refreshIntervalSeconds, TimeUnit.SECONDS);
    } else {
      refreshExecutor = null;
    }
  }

  /**
   * The claims as of the last refresh. The first call loads them. When that load fails, calls
   * within a short back-off rethrow the failure instead of reading storage again: every dataset
   * lookup would otherwise run a full scan while storage is unavailable. Rethrowing, rather than
   * answering with no claims, keeps an unloaded registry from looking like an empty one.
   */
  @Nonnull
  public List<ConnectionClaim> getClaims() {
    if (refreshIntervalSeconds <= 0) {
      return loadOnDemand();
    }
    List<ConnectionClaim> current = claims;
    if (current == null) {
      // Loaded on first use rather than at startup, so GMS starts even when storage is slow.
      synchronized (this) {
        current = claims;
        if (current == null) {
          current = loadFirst();
        }
      }
    }
    return current;
  }

  private synchronized List<ConnectionClaim> loadOnDemand() {
    long now = clock.millis();
    List<ConnectionClaim> current = claims;
    if (current == null || now - onDemandLoadedMillis >= ON_DEMAND_MAX_AGE.toMillis()) {
      current = store.load();
      claims = current;
      // Timed from before the load, so a slow load is not counted as fresh for longer.
      onDemandLoadedMillis = now;
    }
    return current;
  }

  private List<ConnectionClaim> loadFirst() {
    long now = clock.millis();
    if (lastLoadFailure != null && now - lastLoadFailureMillis < loadRetryBackoff.toMillis()) {
      throw new IllegalStateException(
          "The platform instance registry is not loaded; the last load failed", lastLoadFailure);
    }
    try {
      List<ConnectionClaim> loaded = store.load();
      claims = loaded;
      lastLoadFailure = null;
      return loaded;
    } catch (RuntimeException | Error e) {
      lastLoadFailure = e;
      // Timed from the failure, not the attempt: a load that takes longer than the back-off to
      // fail would otherwise let the next lookup start another full scan at once.
      lastLoadFailureMillis = clock.millis();
      throw e;
    }
  }

  public void refresh() {
    claims = store.load();
  }

  private void refreshQuietly() {
    try {
      refresh();
    } catch (RuntimeException | Error e) {
      log.warn("Failed to refresh the platform instance registry; keeping the previous copy", e);
    }
  }

  @Override
  public void close() {
    if (refreshExecutor != null) {
      refreshExecutor.shutdownNow();
    }
  }
}

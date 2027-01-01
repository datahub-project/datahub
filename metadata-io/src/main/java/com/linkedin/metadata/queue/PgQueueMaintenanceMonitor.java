package com.linkedin.metadata.queue;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Logs failing partition maintenance, at most once per minute and process, and keeps the last
 * result for health details. Maintenance usually runs inside the database (pg_cron), whose job
 * history shows a run with failed maintenance as successful.
 */
@Slf4j
public final class PgQueueMaintenanceMonitor {

  private static final long CHECK_INTERVAL_MS = 60_000L;
  private static final PgQueueMaintenanceMonitor INSTANCE = new PgQueueMaintenanceMonitor();

  private final AtomicLong nextCheckAtMs = new AtomicLong();
  private volatile Optional<PartitionMaintenanceFailure> lastFailure = Optional.empty();

  public static PgQueueMaintenanceMonitor getInstance() {
    return INSTANCE;
  }

  public void checkIfDue(@Nonnull MetadataQueueStore store) {
    long now = System.currentTimeMillis();
    long due = nextCheckAtMs.get();
    if (now < due || !nextCheckAtMs.compareAndSet(due, now + CHECK_INTERVAL_MS)) {
      return;
    }
    check(store);
  }

  public void check(@Nonnull MetadataQueueStore store) {
    try {
      lastFailure = store.partitionMaintenanceFailure();
    } catch (RuntimeException e) {
      log.warn("Could not read the pgQueue partition maintenance status", e);
      return;
    }
    lastFailure.ifPresent(
        f ->
            log.error(
                "pgQueue partition maintenance is failing: {} failures and {} skipped runs in a"
                    + " row, last at {} with SQLSTATE {}: {}. Last success: {}. Expired partitions are not dropped and"
                    + " new ones are not created (see docs/pgqueue-design.md).",
                f.consecutiveFailures(),
                f.consecutiveSkips(),
                f.lastAttemptAt(),
                f.sqlState(),
                f.message(),
                f.lastSuccessAt()));
  }

  @Nonnull
  public Optional<PartitionMaintenanceFailure> lastFailure() {
    return lastFailure;
  }

  private PgQueueMaintenanceMonitor() {}
}

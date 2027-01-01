package com.linkedin.metadata.queue;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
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
  private static final PgQueueMaintenanceMonitor INSTANCE =
      new PgQueueMaintenanceMonitor(System::currentTimeMillis);

  private final LongSupplier clock;
  private final AtomicLong nextCheckAtMs = new AtomicLong();
  private final AtomicLong nextLogAtMs = new AtomicLong();
  private volatile Optional<PartitionMaintenanceFailure> lastFailure = Optional.empty();

  public static PgQueueMaintenanceMonitor getInstance() {
    return INSTANCE;
  }

  public void checkIfDue(@Nonnull MetadataQueueStore store) {
    if (isDue(nextCheckAtMs)) {
      check(store);
    }
  }

  private boolean isDue(AtomicLong nextAtMs) {
    long now = clock.getAsLong();
    long due = nextAtMs.get();
    return now >= due && nextAtMs.compareAndSet(due, now + CHECK_INTERVAL_MS);
  }

  public void check(@Nonnull MetadataQueueStore store) {
    try {
      lastFailure = store.partitionMaintenanceFailure();
    } catch (RuntimeException e) {
      log.warn("Could not read the pgQueue partition maintenance status", e);
      return;
    }
    if (lastFailure.isEmpty() || !isDue(nextLogAtMs)) {
      return;
    }
    lastFailure.ifPresent(
        f ->
            log.error(
                "pgQueue partition maintenance is not working: {} failures and {} skipped runs in a"
                    + " row, since {}{}: {}. Last success: {}. Expired partitions are not"
                    + " dropped and new ones are not created (see docs/pgqueue-design.md).",
                f.consecutiveFailures(),
                f.consecutiveSkips(),
                f.occurredAt(),
                f.sqlState() == null ? "" : " (SQLSTATE " + f.sqlState() + ")",
                f.message(),
                f.lastSuccessAt()));
  }

  @Nonnull
  public Optional<PartitionMaintenanceFailure> lastFailure() {
    return lastFailure;
  }

  PgQueueMaintenanceMonitor(LongSupplier clock) {
    this.clock = clock;
  }
}

package com.linkedin.metadata.queue;

import java.time.Instant;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Partition maintenance that has failed, or was skipped several times in a row because the queue
 * was locked, since it last succeeded. Messages are still stored and consumed, but expired
 * partitions are kept and no new partitions are created. {@code occurredAt}, {@code sqlState} and
 * {@code message} describe the last failure, or the last skipped run if none has failed.
 */
public record PartitionMaintenanceFailure(
    int consecutiveFailures,
    int consecutiveSkips,
    @Nonnull Instant occurredAt,
    @Nullable Instant lastSuccessAt,
    @Nonnull String sqlState,
    @Nonnull String message) {}

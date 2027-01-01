package com.linkedin.metadata.queue;

import java.time.Instant;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Partition maintenance that has failed, was skipped several times in a row because the queue was
 * locked, or is overdue, since it last succeeded. Messages are still stored and consumed, but
 * expired partitions are kept and no new partitions are created. {@code occurredAt}, {@code
 * sqlState} and {@code message} describe the last failure, or the last skipped run if none has
 * failed. If it is only overdue, {@code occurredAt} is the last success (or the setup) and there is
 * no {@code sqlState}.
 */
public record PartitionMaintenanceFailure(
    int consecutiveFailures,
    int consecutiveSkips,
    @Nonnull Instant occurredAt,
    @Nullable Instant lastSuccessAt,
    @Nullable String sqlState,
    @Nonnull String message) {}

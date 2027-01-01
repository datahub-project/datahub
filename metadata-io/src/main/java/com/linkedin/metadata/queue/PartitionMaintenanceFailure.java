package com.linkedin.metadata.queue;

import java.time.Instant;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Partition maintenance that has failed since it last succeeded. Messages are still stored and
 * consumed, but expired partitions are kept and no new partitions are created.
 */
public record PartitionMaintenanceFailure(
    int consecutiveFailures,
    @Nonnull Instant lastFailureAt,
    @Nullable Instant lastSuccessAt,
    @Nonnull String sqlState,
    @Nonnull String message) {}

package com.linkedin.metadata.entity.versioning.snapshot;

/**
 * Size and load limits of createVersionSnapshot, from {@code entityVersioning.snapshot.*} in
 * application.yaml, which holds the defaults.
 *
 * @param maxColumns most schema fields a snapshot copies; more fails with SNAPSHOT_TOO_LARGE
 * @param maxAspects most aspect rows one create writes, column copies and HEAD's own row included;
 *     more fails with SNAPSHOT_TOO_LARGE
 * @param maxConcurrentAspectWrites aspect rows that creates on this server may be writing at once.
 *     A create takes permits for an estimate of its rows and waits in a queue when not enough are
 *     free; see {@code VersionSnapshotCreator.WritePermits}.
 * @param writeQueueTimeoutMillis how long a create waits in that queue before failing with the
 *     retryable CREATE_LIMIT_REACHED
 * @param cassandra true when primary storage is Cassandra, which can't give the single-transaction
 *     guarantee; creates fail with UNSUPPORTED_BACKEND
 */
public record VersionSnapshotLimits(
    int maxColumns,
    int maxAspects,
    int maxConcurrentAspectWrites,
    long writeQueueTimeoutMillis,
    boolean cassandra) {

  public VersionSnapshotLimits {
    // A create needs all of its permits at once, so one that may write maxAspects rows must fit.
    if (maxAspects > maxConcurrentAspectWrites) {
      throw new IllegalArgumentException(
          String.format(
              "entityVersioning.snapshot.maxAspects (%d) must not exceed maxConcurrentAspectWrites"
                  + " (%d)",
              maxAspects, maxConcurrentAspectWrites));
    }
  }
}

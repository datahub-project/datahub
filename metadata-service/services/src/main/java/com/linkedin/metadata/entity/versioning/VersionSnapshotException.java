package com.linkedin.metadata.entity.versioning;

import javax.annotation.Nonnull;
import lombok.Getter;

/** A createVersionSnapshot / resolveVersion call that broke a versioning rule. */
@Getter
public class VersionSnapshotException extends RuntimeException {

  public enum Code {
    NOT_SNAPSHOTTABLE,
    NOT_FOUND,
    NOT_LIVE,
    LABEL_EXISTS,
    LABEL_MODE_MISMATCH,
    RESERVED_LABEL,
    INVALID_LABEL,
    SORT_ID_NOT_ABOVE_LATEST,
    STALE_LATEST,
    /** Server-assigned labels need expectedLatest. */
    EXPECTED_LATEST_REQUIRED,
    /** HEAD (or a column) was modified after the caller's ifUnmodifiedSince. */
    HEAD_MODIFIED,
    /** The snapshot policy files are missing, unreadable or fail validation; a server error. */
    INVALID_SNAPSHOT_POLICY,
    /**
     * The live entity (HEAD) was removed (hard-deleted, or its set lost its HEAD) so the set can't
     * be extended or resolved; not retryable.
     */
    HEAD_REMOVED,
    /** The snapshot would exceed the configured column or aspect caps; not retryable. */
    SNAPSHOT_TOO_LARGE,
    /**
     * Too many snapshot creates are running on this server (per-pod limit); retryable after a short
     * backoff (HTTP 429 / 503 equivalent).
     */
    CREATE_LIMIT_REACHED,
    /** The snapshot URN or its longest column-copy URN would exceed the URN length limit. */
    URN_TOO_LONG,
    /** The supplied sortId is malformed (empty, whitespace, too long, wrong charset). */
    INVALID_SORT_ID,
    /** The storage backend can't give the single-transaction guarantee (Cassandra). */
    UNSUPPORTED_BACKEND,
    /** Hard delete of a HEAD that still has a version set was refused; use deleteVersionSet. */
    HEAD_DELETE_REFUSED,
    /** Version snapshots are turned off (ENTITY_SNAPSHOTTING_ENABLED is false); not retryable. */
    FEATURE_DISABLED
  }

  private final Code code;

  public VersionSnapshotException(@Nonnull Code code, @Nonnull String message) {
    super(code + ": " + message);
    this.code = code;
  }

  /**
   * True when a retry can succeed: CREATE_LIMIT_REACHED retries the same call after a short wait;
   * HEAD_MODIFIED and STALE_LATEST need the caller to re-read first (latest, or its own write time)
   * and then retry. Every other code is final.
   */
  public boolean isRetryable() {
    return code == Code.CREATE_LIMIT_REACHED
        || code == Code.HEAD_MODIFIED
        || code == Code.STALE_LATEST;
  }
}

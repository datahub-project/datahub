package com.linkedin.metadata.entity.versioning;

import javax.annotation.Nonnull;
import lombok.Getter;

/** A createVersionSnapshot / resolveVersion call that broke a versioning rule. */
@Getter
public class VersionSnapshotException extends RuntimeException {

  public enum Code {
    NOT_SNAPSHOTTABLE(400),
    NOT_FOUND(404),
    NOT_LIVE(400),
    LABEL_EXISTS(409),
    LABEL_MODE_MISMATCH(400),
    RESERVED_LABEL(400),
    INVALID_LABEL(400),
    SORT_ID_NOT_ABOVE_LATEST(409),
    STALE_LATEST(409),
    /** Server-assigned labels need expectedLatest. */
    EXPECTED_LATEST_REQUIRED(400),
    /** HEAD (or a column) was modified after the caller's ifUnmodifiedSince. */
    HEAD_MODIFIED(409),
    /**
     * The stored snapshot policy of the type no longer fits the entity registry, or can't be read;
     * a server error.
     */
    INVALID_SNAPSHOT_POLICY(500),
    /**
     * HEAD can't be snapshotted: it is soft-deleted, or it is labelled HEAD but its version set row
     * is gone; not retryable.
     */
    HEAD_REMOVED(409),
    /** The snapshot would exceed the configured column or aspect caps; not retryable. */
    SNAPSHOT_TOO_LARGE(413),
    /**
     * The snapshot's rows waited too long for write permits: too many snapshot rows are being
     * written on this server (per-pod limit). Retryable after a short backoff (HTTP 429 / 503
     * equivalent).
     */
    CREATE_LIMIT_REACHED(503),
    /** The snapshot URN or its longest column-copy URN would exceed the URN length limit. */
    URN_TOO_LONG(400),
    /** The supplied sortId is malformed (empty, whitespace, too long, wrong charset). */
    INVALID_SORT_ID(400),
    /** The storage backend can't give the single-transaction guarantee (Cassandra). */
    UNSUPPORTED_BACKEND(500),
    /** Hard delete of a HEAD that still has a version set was refused; use deleteVersionSet. */
    HEAD_DELETE_REFUSED(409),
    /** Version snapshots are turned off (ENTITY_SNAPSHOTTING_ENABLED is false); not retryable. */
    FEATURE_DISABLED(501);

    /** The HTTP status both the REST and GraphQL APIs report for this code. */
    private final int httpStatus;

    Code(final int httpStatus) {
      this.httpStatus = httpStatus;
    }

    public int getHttpStatus() {
      return httpStatus;
    }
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

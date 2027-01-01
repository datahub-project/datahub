package com.linkedin.datahub.upgrade.system.retired;

import javax.annotation.Nonnull;

/**
 * Thrown by a handler that must not go on with a tombstone in this run, such as one about to drop
 * indices after a rollback began. The step records the tombstone as skipped with the reason, not as
 * failed, runs no later handler for it, and the next run tries it again.
 */
public class RetiredTombstoneSkippedException extends RuntimeException {

  public RetiredTombstoneSkippedException(@Nonnull final String reason) {
    super(reason);
  }

  @Nonnull
  public String getReason() {
    return getMessage();
  }
}

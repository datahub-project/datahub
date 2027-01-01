package com.linkedin.datahub.upgrade.system.retired;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Another cleanup run took the lock over, or the lock couldn't be read, so this run must stop
 * before it changes anything else. Thrown by {@link RetiredTombstoneRun#renewLock()}; {@link
 * DeleteRetiredEntitiesStep} stops the run when it sees it.
 */
public class RetiredEntitiesLockLostException extends RuntimeException {

  /**
   * @param cause why the lock couldn't be read, or null if another run holds it
   */
  public RetiredEntitiesLockLostException(
      @Nonnull final RetiredTombstone tombstone, @Nullable final Throwable cause) {
    super(
        "Lost the retired-entity cleanup lock while processing tombstone " + tombstone.key(),
        cause);
  }
}

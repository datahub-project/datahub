package com.linkedin.datahub.upgrade.system.retired;

import javax.annotation.Nonnull;

/**
 * One part of the cleanup for a tombstone, such as deleting its rows. Handlers run in order after
 * every check has passed. If one throws, the rest are skipped for that tombstone, the failure is
 * recorded, and the next run starts again from the first handler, so a handler must be safe to run
 * again. A handler that must not go on in this run throws {@link RetiredTombstoneSkippedException},
 * which records the tombstone as skipped instead of failed. In report-only mode a handler records
 * what it would do and changes nothing. A handler that can run longer than the lock TTL calls
 * {@link RetiredTombstoneRun#renewLock()} between batches. Losing the lock is not a tombstone
 * failure: {@link RetiredEntitiesLockLostException} stops the whole run, and the tombstone's record
 * is not saved.
 */
public interface RetiredTombstoneHandler {

  @Nonnull
  String id();

  void handle(@Nonnull RetiredTombstoneRun run);
}

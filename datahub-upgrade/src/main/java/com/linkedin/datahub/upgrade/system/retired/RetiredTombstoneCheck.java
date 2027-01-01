package com.linkedin.datahub.upgrade.system.retired;

import java.util.Optional;
import javax.annotation.Nonnull;

/**
 * Decides whether a tombstone may be processed in this run. Checks run in order before any handler,
 * also in report-only mode. The first check that returns a reason skips the tombstone until the
 * next run. A check that throws fails the tombstone, which the step reports: a check that can't
 * decide is never a pass. A check that can run longer than the lock TTL calls {@link
 * RetiredTombstoneRun#renewLock()} as it goes.
 */
public interface RetiredTombstoneCheck {

  @Nonnull
  String id();

  /** Returns why the tombstone must be skipped in this run, or empty to let it through. */
  @Nonnull
  Optional<String> skipReason(@Nonnull RetiredTombstoneRun run);
}

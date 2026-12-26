package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;

/**
 * The run behind a reported connection.
 *
 * @param pipeline the recipe's pipeline name
 * @param actor who ran it
 * @param day the UTC day it ran, in epoch millis: a claim is rewritten when it changes, so keeping
 *     the time of each run would turn every run into a write
 */
public record ClaimReporter(@Nonnull String pipeline, @Nonnull Urn actor, long day) {

  private static final long DAY_MILLIS = TimeUnit.DAYS.toMillis(1);

  @Nonnull
  static ClaimReporter of(@Nonnull String pipeline, @Nonnull AuditStamp stamp) {
    return new ClaimReporter(
        pipeline, stamp.getActor(), Math.floorDiv(stamp.getTime(), DAY_MILLIS) * DAY_MILLIS);
  }
}

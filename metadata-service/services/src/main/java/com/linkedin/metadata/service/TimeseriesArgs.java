package com.linkedin.metadata.service;

import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Which timeseries aspect values a {@link DeleteKind#ENTITY_AND_TIMESERIES} delete removes.
 *
 * @param startTimeMillis the oldest value deleted; null deletes from the oldest
 * @param endTimeMillis the newest value deleted; null deletes up to the most recent
 */
public record TimeseriesArgs(
    @Nonnull List<String> aspects, @Nullable Long startTimeMillis, @Nullable Long endTimeMillis)
    implements KindSpecificArgs {

  public TimeseriesArgs {
    aspects = List.copyOf(aspects);
  }
}

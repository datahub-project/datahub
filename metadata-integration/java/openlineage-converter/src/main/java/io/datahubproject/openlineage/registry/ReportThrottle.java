package io.datahubproject.openlineage.registry;

import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;
import javax.annotation.Nonnull;

/**
 * Decides whether a warning is worth logging again: once per window for each distinct message, so a
 * long-running GMS repeats what is still true without logging it for every dataset.
 */
public final class ReportThrottle {

  private final long windowMillis;
  private final int maxTracked;
  private final LongSupplier clock;
  private final Map<String, Long> lastReported = new HashMap<>();

  public ReportThrottle(long windowMillis, int maxTracked, @Nonnull LongSupplier clock) {
    this.windowMillis = windowMillis;
    this.maxTracked = maxTracked;
    this.clock = clock;
  }

  /** True when {@code what} was not reported within the window; records it as reported now. */
  public synchronized boolean shouldReport(@Nonnull String what) {
    long now = clock.getAsLong();
    Long last = lastReported.get(what);
    if (last != null && now - last < windowMillis) {
      return false;
    }
    if (last == null && lastReported.size() >= maxTracked) {
      lastReported.values().removeIf(reported -> now - reported >= windowMillis);
      // Still full: too many distinct messages inside one window to track, so the rest wait.
      if (lastReported.size() >= maxTracked) {
        return false;
      }
    }
    lastReported.put(what, now);
    return true;
  }
}

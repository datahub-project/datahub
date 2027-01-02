package com.linkedin.metadata.ratelimit;

import com.linkedin.metadata.config.ratelimit.CapacityLimitConfig;
import com.netflix.concurrency.limits.Limiter;
import com.netflix.concurrency.limits.limit.Gradient2Limit;
import com.netflix.concurrency.limits.limit.WindowedLimit;
import com.netflix.concurrency.limits.limiter.SimpleLimiter;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

final class AdaptiveCapacityLimiter {

  private static final long MAX_WINDOW_SECONDS = 30;

  private final Map<String, Limiter<Void>> limiters = new HashMap<>();

  AdaptiveCapacityLimiter(@Nonnull Map<String, CapacityLimitConfig> configs) {
    configs.forEach(
        (ruleId, config) -> {
          Gradient2Limit gradientLimit =
              Gradient2Limit.newBuilder()
                  .initialLimit(config.getInitialLimit())
                  .minLimit(config.getMinLimit())
                  .maxConcurrency(config.getMaxLimit())
                  .build();
          // Fed single requests, Gradient2 takes ordinary latency differences for overload. Give it
          // averages instead; the window grows with latency so that slow pools can fill it.
          WindowedLimit windowedLimit =
              WindowedLimit.newBuilder()
                  .maxWindowTime(MAX_WINDOW_SECONDS, TimeUnit.SECONDS)
                  .build(gradientLimit);
          limiters.put(
              ruleId, SimpleLimiter.newBuilder().named(ruleId).limit(windowedLimit).build());
        });
  }

  @Nonnull
  Optional<Limiter.Listener> tryAcquire(@Nonnull String ruleId) {
    Limiter<Void> limiter = limiters.get(ruleId);
    if (limiter == null) {
      return Optional.empty();
    }
    return limiter.acquire(null);
  }

  void release(@Nullable Limiter.Listener listener, boolean success) {
    if (listener == null) {
      return;
    }
    if (success) {
      listener.onSuccess();
    } else {
      listener.onIgnore();
    }
  }

  int getLimit(@Nonnull String ruleId) {
    Limiter<Void> limiter = limiters.get(ruleId);
    if (limiter instanceof SimpleLimiter<?> simpleLimiter) {
      return simpleLimiter.getLimit();
    }
    return -1;
  }

  int getInflight(@Nonnull String ruleId) {
    Limiter<Void> limiter = limiters.get(ruleId);
    if (limiter instanceof SimpleLimiter<?> simpleLimiter) {
      return simpleLimiter.getInflight();
    }
    return -1;
  }
}

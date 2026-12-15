package com.linkedin.metadata.usage.flush;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.linkedin.metadata.config.usage.loader.UsageMetricRegistryLoader;
import com.linkedin.metadata.config.usage.loader.UsageOperationsLoader;
import com.linkedin.metadata.usage.identity.AspectCorpUserFlagsProvider;
import com.linkedin.metadata.usage.identity.UsageActorClassResolver;
import com.linkedin.metadata.usage.registry.metrics.UsageMetricRegistry;
import com.linkedin.metadata.usage.registry.operations.UsageOperationsRegistry;
import com.linkedin.metadata.usage.store.InMemoryUsageAggregationStore;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nonnull;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class AdaptiveFlushCoordinatorTest {

  private static final int MAX_CARDINALITY = 10_000;
  private static final int RETRY_ATTEMPTS = 1;
  private static final long RETRY_BACKOFF_MILLIS = 0L;

  private UsageOperationsRegistry usageRegistry;
  private UsageMetricRegistry metricRegistry;
  private UsageActorClassResolver actorClassResolver;

  @BeforeMethod
  public void setup() {
    YAMLMapper yamlMapper = yamlMapper();
    usageRegistry = UsageOperationsRegistry.loadOssOnly(new UsageOperationsLoader(yamlMapper));
    metricRegistry =
        UsageMetricRegistry.loadBundled(new UsageMetricRegistryLoader(yamlMapper), List.of());
    actorClassResolver = new UsageActorClassResolver(new AspectCorpUserFlagsProvider());
  }

  @Test
  public void testZeroIntervalDoesNotScheduleTicks() {
    RecordingUsageFlushSink sink = new RecordingUsageFlushSink();
    InMemoryUsageAggregationStore store = store(sink, 300, newClock());
    // Public constructor, so the real scheduling guard runs. scheduleAtFixedRate rejects a zero
    // period, so a regression that schedules here throws during construction and fails the test.
    try (AdaptiveFlushCoordinator coordinator =
        new AdaptiveFlushCoordinator(
            TestOperationContexts.systemContextNoSearchAuthorization(), store, 0)) {
      Assert.assertTrue(sink.batches().isEmpty());
    }
    Assert.assertEquals(sink.batches().size(), 1);
    Assert.assertEquals(sink.batches().get(0).trigger(), FlushTrigger.SHUTDOWN);
  }

  @Test
  public void testScheduledTickFlushesWhenWindowNotExpired() {
    AdaptiveFlushCoordinatorAlignmentTest.MutableClock clock = newClock();
    RecordingUsageFlushSink sink = new RecordingUsageFlushSink();
    InMemoryUsageAggregationStore store = store(sink, 300, clock);
    try (AdaptiveFlushCoordinator coordinator =
        new AdaptiveFlushCoordinator(
            TestOperationContexts.systemContextNoSearchAuthorization(), store, 1, clock, false)) {
      clock.advance(Duration.ofSeconds(1));
      coordinator.tick();
      Assert.assertTrue(
          sink.batches().stream().anyMatch(batch -> batch.trigger() == FlushTrigger.SCHEDULED));
    }
  }

  @Test
  public void testScheduledTickFlushesMaxWindowWhenExpired() {
    AdaptiveFlushCoordinatorAlignmentTest.MutableClock clock = newClock();
    RecordingUsageFlushSink sink = new RecordingUsageFlushSink();
    // Window is 1s and isWindowExpired uses >=, so advancing exactly 1s must expire it.
    InMemoryUsageAggregationStore store = store(sink, 1, clock);
    try (AdaptiveFlushCoordinator coordinator =
        new AdaptiveFlushCoordinator(
            TestOperationContexts.systemContextNoSearchAuthorization(), store, 1, clock, false)) {
      clock.advance(Duration.ofSeconds(1));
      coordinator.tick();
      Assert.assertTrue(
          sink.batches().stream().anyMatch(batch -> batch.trigger() == FlushTrigger.MAX_WINDOW));
    }
  }

  @Test
  public void testCloseFlushesOnShutdown() {
    AdaptiveFlushCoordinatorAlignmentTest.MutableClock clock = newClock();
    RecordingUsageFlushSink sink = new RecordingUsageFlushSink();
    InMemoryUsageAggregationStore store = store(sink, 300, clock);
    try (AdaptiveFlushCoordinator coordinator =
        new AdaptiveFlushCoordinator(
            TestOperationContexts.systemContextNoSearchAuthorization(), store, 0, clock, false)) {
      // close() triggers shutdown flush
    }
    Assert.assertEquals(sink.batches().size(), 1);
    Assert.assertEquals(sink.batches().get(0).trigger(), FlushTrigger.SHUTDOWN);
  }

  @Test
  public void testTickSurvivesFlushFailure() {
    AdaptiveFlushCoordinatorAlignmentTest.MutableClock clock = newClock();
    AtomicInteger flushAttempts = new AtomicInteger();
    InMemoryUsageAggregationStore store =
        new InMemoryUsageAggregationStore(
            usageRegistry,
            metricRegistry,
            actorClassResolver,
            new RecordingUsageFlushSink(),
            MAX_CARDINALITY,
            300,
            RETRY_ATTEMPTS,
            RETRY_BACKOFF_MILLIS,
            null,
            clock) {
          @Override
          public void flush(@Nonnull OperationContext opContext, @Nonnull FlushTrigger trigger) {
            flushAttempts.incrementAndGet();
            throw new RuntimeException("simulated flush failure");
          }
        };
    try (AdaptiveFlushCoordinator coordinator =
        new AdaptiveFlushCoordinator(
            TestOperationContexts.systemContextNoSearchAuthorization(), store, 1, clock, false)) {
      clock.advance(Duration.ofSeconds(1));
      coordinator.tick();
      Assert.assertEquals(flushAttempts.get(), 1);
    }
    Assert.assertEquals(flushAttempts.get(), 2);
  }

  private InMemoryUsageAggregationStore store(
      UsageFlushSink sink, long maxWindowSeconds, Clock clock) {
    return new InMemoryUsageAggregationStore(
        usageRegistry,
        metricRegistry,
        actorClassResolver,
        sink,
        MAX_CARDINALITY,
        maxWindowSeconds,
        RETRY_ATTEMPTS,
        RETRY_BACKOFF_MILLIS,
        null,
        clock);
  }

  private static AdaptiveFlushCoordinatorAlignmentTest.MutableClock newClock() {
    return new AdaptiveFlushCoordinatorAlignmentTest.MutableClock(
        Instant.parse("2026-07-10T10:00:00Z"));
  }

  private static YAMLMapper yamlMapper() {
    YAMLMapper yamlMapper = new YAMLMapper();
    yamlMapper.setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    return yamlMapper;
  }
}

package com.linkedin.metadata.kafka.hook;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;

/** For tests of hooks that skip writes to entities of a retired type a record names. */
public final class RetiredTargetsTestContexts {

  /** An entity of {@link RetiredNamesForTests#RETIRED_ENTITY_TYPE}. */
  public static final Urn RETIRED_URN = UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN);

  private RetiredTargetsTestContexts() {}

  /**
   * A system context whose registry holds {@link RetiredNamesForTests#TOMBSTONE}, reporting to
   * {@code metricUtils}. The tombstone also retires an aspect from datasets, which must not stop
   * writes to datasets.
   */
  public static OperationContext retiredNamesContext(MetricUtils metricUtils) {
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    return TestOperationContexts.Builder.builder()
        .entityRegistrySupplier(() -> registry)
        .systemTelemetryContextSupplier(
            () ->
                SystemTelemetryContext.builder()
                    .tracer(SystemTelemetryContext.TEST.getTracer())
                    .metricUtils(metricUtils)
                    .build())
        .buildSystemContext();
  }

  /** Verifies that {@code site} counted {@code skips} skips of a retired target as retired. */
  public static void verifyRetiredSkips(MetricUtils metricUtils, Class<?> site, int skips) {
    verify(metricUtils, times(skips)).increment(site, UnknownDataGuard.SKIPPED_METRIC, 1);
    verify(metricUtils, times(skips))
        .incrementMicrometer(
            UnknownDataGuard.SKIPPED_METRIC,
            1,
            UnknownDataGuard.SITE_TAG,
            site.getSimpleName(),
            UnknownDataGuard.REASON_TAG,
            UnknownDataGuard.REASON_RETIRED);
  }
}

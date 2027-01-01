package com.linkedin.gms.factory.entityregistry;

import static org.testng.Assert.*;

import com.linkedin.metadata.models.registry.RetiredNameConflictException;
import com.linkedin.metadata.models.registry.RetiredNameConflictListener;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.Test;

public class PluginEntityRegistryFactoryTest {

  private static final RetiredNameConflictException CONFLICT =
      new RetiredNameConflictException(List.of("a conflict"));

  @Test
  public void testRefusalIsCountedPerPluginVersion() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    RetiredNameConflictListener listener =
        PluginEntityRegistryFactory.retiredNameConflictCounter(
            MetricUtils.builder().registry(registry).build());

    listener.onConflict("my-plugin", new ComparableVersion("1.0.0"), CONFLICT);
    listener.onConflict("my-plugin", new ComparableVersion("1.0.0"), CONFLICT);
    listener.onConflict("my-plugin", new ComparableVersion("2.0.0"), CONFLICT);

    assertEquals(count(registry, "1.0.0"), 2.0);
    assertEquals(count(registry, "2.0.0"), 1.0);
  }

  @Test
  public void testRefusalWithoutMetricUtilsDoesNotFail() {
    RetiredNameConflictListener listener =
        PluginEntityRegistryFactory.retiredNameConflictCounter(null);

    listener.onConflict("my-plugin", new ComparableVersion("1.0.0"), CONFLICT);
  }

  private static double count(SimpleMeterRegistry registry, String version) {
    Counter counter =
        registry
            .find(PluginEntityRegistryFactory.RETIRED_NAME_CONFLICT_METRIC)
            .tags("plugin", "my-plugin", "version", version)
            .counter();
    assertNotNull(counter, version);
    return counter.count();
  }
}

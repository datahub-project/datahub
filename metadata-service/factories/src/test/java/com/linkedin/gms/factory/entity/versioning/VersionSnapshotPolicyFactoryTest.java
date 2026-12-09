package com.linkedin.gms.factory.entity.versioning;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertTrue;

import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.policy.VersionSnapshotPolicyDefaults;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.wiring.WiringCoverage;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.testng.annotations.Test;

/**
 * The snapshot policy beans load from the shipped YAML without any stored policy or plugin path.
 */
public class VersionSnapshotPolicyFactoryTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withInitializer(WiringCoverage.initializer())
          .withUserConfiguration(VersionSnapshotPolicyFactory.class, Dependencies.class);

  @Test
  public void testRegistersDefaultsAndRules() {
    runner.run(
        ctx -> {
          assertTrue(
              ctx.getBean(VersionSnapshotPolicyDefaults.class).get("dataset").isPresent(),
              "the shipped defaults include dataset");
          assertTrue(ctx.containsBean("versionSnapshotRules"));
          ctx.getBean(VersionSnapshotRules.class);
        });
  }

  @Configuration
  static class Dependencies {
    @Bean(name = "systemEntityClient")
    SystemEntityClient systemEntityClient() {
      return mock(SystemEntityClient.class);
    }

    @Bean(name = "entityRegistry")
    EntityRegistry entityRegistry() {
      return TestOperationContexts.defaultEntityRegistry();
    }

    @Bean(name = "systemOperationContext")
    OperationContext systemOperationContext() {
      return mock(OperationContext.class);
    }
  }
}

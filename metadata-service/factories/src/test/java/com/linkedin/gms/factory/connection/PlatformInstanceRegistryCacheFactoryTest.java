package com.linkedin.gms.factory.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.entity.EntityService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.wiring.WiringCoverage;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testng.annotations.Test;

/** Loads {@link PlatformInstanceRegistryCacheFactory} so the wiring ratchet records it. */
public class PlatformInstanceRegistryCacheFactoryTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withInitializer(WiringCoverage.initializer())
          .withUserConfiguration(PlatformInstanceRegistryCacheFactory.class)
          .withBean(EntityService.class, () -> mock(EntityService.class))
          .withBean(
              "systemOperationContext", OperationContext.class, () -> mock(OperationContext.class));

  @Test
  public void createsTheCacheWithTheConfiguredInterval() {
    runner
        .withPropertyValues("platformInstanceRegistry.cacheRefreshIntervalSeconds=0")
        .run(
            context ->
                assertThat(context)
                    .hasNotFailed()
                    .hasSingleBean(PlatformInstanceRegistryCache.class));
  }
}

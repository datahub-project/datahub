package com.linkedin.gms.factory.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.linkedin.metadata.connectionregistry.PlatformInstanceClaimService;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.entity.EntityService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.wiring.WiringCoverage;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testng.annotations.Test;

/** Loads {@link PlatformInstanceClaimServiceFactory} so the wiring ratchet records it. */
public class PlatformInstanceClaimServiceFactoryTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withInitializer(WiringCoverage.initializer())
          .withUserConfiguration(PlatformInstanceClaimServiceFactory.class)
          .withBean(EntityService.class, () -> mock(EntityService.class))
          .withBean(
              "platformInstanceRegistryCache",
              PlatformInstanceRegistryCache.class,
              () -> mock(PlatformInstanceRegistryCache.class))
          .withBean(
              "systemOperationContext", OperationContext.class, () -> mock(OperationContext.class));

  @Test
  public void createsTheClaimService() {
    runner.run(
        context ->
            assertThat(context).hasNotFailed().hasSingleBean(PlatformInstanceClaimService.class));
  }
}

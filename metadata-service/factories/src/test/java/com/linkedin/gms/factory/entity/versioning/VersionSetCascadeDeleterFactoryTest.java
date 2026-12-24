package com.linkedin.gms.factory.entity.versioning;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertNull;

import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.versioning.VersionSetCascadeDeleter;
import com.linkedin.metadata.graph.GraphService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.wiring.WiringCoverage;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testng.annotations.Test;

public class VersionSetCascadeDeleterFactoryTest {

  /** Needs no feature flag: a version set with a HEAD can't be deleted without it. */
  @Test
  public void testDeleterIsWiredWithoutAnyFlag() {
    new ApplicationContextRunner()
        .withInitializer(WiringCoverage.initializer())
        .withBean("entityService", EntityService.class, () -> mock(EntityService.class))
        .withBean("graphService", GraphService.class, () -> mock(GraphService.class))
        .withBean("hardDeleteService", HardDeleteService.class, () -> mock(HardDeleteService.class))
        .withBean(
            "systemOperationContext", OperationContext.class, () -> mock(OperationContext.class))
        .withUserConfiguration(VersionSetCascadeDeleterFactory.class)
        .run(
            context -> {
              assertNull(context.getStartupFailure());
              context.getBean(VersionSetCascadeDeleter.class);
            });
  }
}

package com.linkedin.datahub.upgrade.system.versioning;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import io.datahubproject.metadata.context.OperationContext;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.testng.annotations.Test;

public class RepairVersionSetLatestTest {

  private static RepairVersionSetLatest upgrade(boolean enabled) {
    return new RepairVersionSetLatest(
        mock(OperationContext.class),
        mock(EntityService.class),
        mock(AspectDao.class),
        enabled,
        100,
        1000,
        0,
        false);
  }

  @Test
  public void enabledHasOneStep() {
    final RepairVersionSetLatest upgrade = upgrade(true);
    assertEquals(upgrade.id(), "RepairVersionSetLatest");
    assertEquals(upgrade.steps().size(), 1);
    assertEquals(upgrade.steps().get(0).id(), RepairVersionSetLatestStep.UPGRADE_ID);
  }

  /** U18: an operator turns the repair off. */
  @Test
  public void disabledHasNoSteps() {
    assertTrue(upgrade(false).steps().isEmpty());
  }

  /** U18: with no override, application.yaml leaves the repair off, so it has no steps. */
  @Test
  public void disabledByDefault() throws Exception {
    final StandardEnvironment environment = new StandardEnvironment();
    // Only application.yaml's own defaults: no environment variable or system property override.
    environment
        .getPropertySources()
        .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
    environment
        .getPropertySources()
        .remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
    new YamlPropertySourceLoader()
        .load("application", new ClassPathResource("application.yaml"))
        .forEach(environment.getPropertySources()::addLast);

    final boolean enabled =
        environment.getRequiredProperty("systemUpdate.versionSetLatest.enabled", Boolean.class);
    assertEquals(enabled, false);
    assertEquals(
        environment.getRequiredProperty("systemUpdate.versionSetLatest.batchSize", Integer.class),
        Integer.valueOf(100));
    assertEquals(
        environment.getRequiredProperty("systemUpdate.versionSetLatest.delayMs", Long.class),
        Long.valueOf(1000));
    assertEquals(
        environment.getRequiredProperty(
            "systemUpdate.versionSetLatest.reprocess.enabled", Boolean.class),
        Boolean.FALSE);
    assertTrue(upgrade(enabled).steps().isEmpty());
  }
}

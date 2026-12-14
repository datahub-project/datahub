package com.linkedin.datahub.upgrade.cleanup;

import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.UpgradeCliApplication;
import com.linkedin.datahub.upgrade.UpgradeCliApplicationTestConfiguration;
import com.linkedin.datahub.upgrade.extension.TestCleanupExtensionConfiguration;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.Test;

/**
 * Boots the {@code -u Cleanup} context with the test {@code CleanupExtensions.imports} entry
 * enabled and checks that the listed extension configuration is loaded.
 */
@ActiveProfiles({"upgrade", "test"})
@SpringBootTest(
    classes = {UpgradeCliApplication.class, UpgradeCliApplicationTestConfiguration.class},
    args = {"-u", "Cleanup"},
    properties = TestCleanupExtensionConfiguration.ENABLED_PROPERTY + "=true")
public class CleanupExtensionContextTest extends AbstractTestNGSpringContextTests {

  @Autowired private ConfigurableApplicationContext context;

  @Test
  public void testExtensionConfigurationIsLoaded() {
    assertTrue(context.containsBean("cleanup"));
    assertTrue(context.containsBean(TestCleanupExtensionConfiguration.BEAN_NAME));
  }
}

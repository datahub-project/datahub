package com.linkedin.datahub.upgrade.sqlsetup;

import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.UpgradeCliApplication;
import com.linkedin.datahub.upgrade.UpgradeCliApplicationTestConfiguration;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.extension.TestCleanupExtensionConfiguration;
import com.linkedin.datahub.upgrade.extension.TestSqlSetupExtensionConfiguration;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.Test;

/**
 * Boots the {@code -u SqlSetup} context with the test {@code SqlSetupExtensions.imports} entry
 * enabled and checks that the contributed step reaches the {@code sqlSetup} upgrade. The test
 * configuration replaces {@code ebeanServer} with H2; building the steps opens no connection.
 */
@ActiveProfiles({"upgrade", "test"})
@SpringBootTest(
    classes = {UpgradeCliApplication.class, UpgradeCliApplicationTestConfiguration.class},
    args = {"-u", "SqlSetup"},
    properties = TestCleanupExtensionConfiguration.ENABLED_PROPERTY + "=true")
public class SqlSetupExtensionContextTest extends AbstractTestNGSpringContextTests {

  @Autowired private ConfigurableApplicationContext context;

  @Test
  public void testContributedStepRunsAfterCreateTables() {
    List<String> stepIds =
        context.getBean("sqlSetup", SqlSetup.class).steps().stream().map(UpgradeStep::id).toList();

    int contributed = stepIds.indexOf(TestSqlSetupExtensionConfiguration.STEP_ID);
    assertTrue(contributed > stepIds.indexOf("CreateTablesStep"), "Steps: " + stepIds);
  }
}

package com.linkedin.datahub.upgrade.extension;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgs;
import com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepContributor;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.ebean.Database;
import java.util.List;
import java.util.function.Function;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Listed in {@code META-INF/spring/...SqlSetupExtensions.imports} under test resources. Gated by
 * {@link TestCleanupExtensionConfiguration#ENABLED_PROPERTY} so other {@code -u SqlSetup} context
 * tests are unaffected.
 */
@Configuration
@ConditionalOnProperty(
    name = TestCleanupExtensionConfiguration.ENABLED_PROPERTY,
    havingValue = "true")
public class TestSqlSetupExtensionConfiguration {

  public static final String STEP_ID = "TestExtensionStep";

  @Bean
  public SqlSetupStepContributor testSqlSetupStepContributor() {
    return new SqlSetupStepContributor() {
      @Override
      public int order() {
        return 0;
      }

      @Override
      public List<UpgradeStep> steps(Database server, SqlSetupArgs args) {
        return List.of(
            new UpgradeStep() {
              @Override
              public String id() {
                return STEP_ID;
              }

              @Override
              public Function<UpgradeContext, UpgradeStepResult> executable() {
                return context -> new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
              }
            });
      }
    };
  }
}

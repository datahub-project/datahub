package com.linkedin.datahub.upgrade.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.system.retired.PreUpgradeCleanupAnalysis;
import com.linkedin.datahub.upgrade.system.retired.RetiredCleanupHistoryStore;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstone;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneRun;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneSource;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.upgrade.RetiredCleanupHistory;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.wiring.WiringCoverage;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.testng.annotations.Test;

/**
 * Loads {@link PreUpgradeCleanupAnalysisConfig} with the production {@code application.yaml} and
 * runs the upgrade it builds, checking which upgrade id turns it on, that the cleanup's handlers
 * run in it, and that the rollout check stays out of it.
 */
public class PreUpgradeCleanupAnalysisConfigTest {

  private static final RetiredTombstoneSource ONE_TOMBSTONE =
      opContext -> List.of(RetiredTombstone.ofEntityType("oldThing", false));

  private final AtomicInteger rowsHandled = new AtomicInteger();

  /** Counts two rows, as a handler does in a report-only run. */
  private final RetiredTombstoneHandler rows =
      new RetiredTombstoneHandler() {
        @Override
        public String id() {
          return "rows";
        }

        @Override
        public void handle(RetiredTombstoneRun run) {
          rowsHandled.incrementAndGet();
          run.report(RetiredRecordKeys.count("rows", Outcome.FOUND), "2");
        }
      };

  private static RetiredCleanupHistoryStore history() {
    RetiredCleanupHistoryStore store = mock(RetiredCleanupHistoryStore.class);
    when(store.read(org.mockito.ArgumentMatchers.any())).thenReturn(new RetiredCleanupHistory());
    return store;
  }

  private ApplicationContextRunner runnerFor(String upgradeId) {
    return new ApplicationContextRunner()
        // Bind the shipped defaults only: drop the host's env vars and system properties.
        .withInitializer(
            context -> {
              MutablePropertySources sources = context.getEnvironment().getPropertySources();
              sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
              sources.remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
            })
        .withInitializer(new ConfigDataApplicationContextInitializer())
        // A context built by hand has to opt in to the wiring-coverage recording.
        .withInitializer(WiringCoverage.initializer())
        .withBean(
            ApplicationArguments.class, () -> new DefaultApplicationArguments("-u", upgradeId))
        .withBean(RetiredTombstoneSource.class, () -> ONE_TOMBSTONE)
        .withBean(EntityService.class, () -> mock(EntityService.class))
        .withBean(RetiredCleanupHistoryStore.class, PreUpgradeCleanupAnalysisConfigTest::history)
        .withBean(GitVersion.class, () -> new GitVersion("v1.2.0", "123456", Optional.empty()))
        .withBean("rows", RetiredTombstoneHandler.class, () -> rows)
        .withUserConfiguration(ConfigurationProvider.class, PreUpgradeCleanupAnalysisConfig.class);
  }

  @Test
  public void testBuildsAnAnalysisThatLeavesTheRolloutCheckOut() {
    RolloutFinishedCheck rolloutCheck = mock(RolloutFinishedCheck.class);
    when(rolloutCheck.skipReason(org.mockito.ArgumentMatchers.any()))
        .thenReturn(Optional.of("the rollout check must not run in the analysis"));

    runnerFor("PreUpgradeCleanupAnalysis")
        .withBean(RolloutFinishedCheck.class, () -> rolloutCheck)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              PreUpgradeCleanupAnalysis upgrade =
                  context.getBean("preUpgradeCleanupAnalysis", PreUpgradeCleanupAnalysis.class);
              assertThat(upgrade.id()).isEqualTo("PreUpgradeCleanupAnalysis");
              assertThat(upgrade.steps()).hasSize(1);
              UpgradeStep step = upgrade.steps().get(0);

              UpgradeContext upgradeContext = mock(UpgradeContext.class);
              when(upgradeContext.opContext())
                  .thenReturn(TestOperationContexts.systemContextNoSearchAuthorization());
              // The rollout check would have skipped the tombstone before the handlers.
              assertThat(step.executable().apply(upgradeContext).result())
                  .isEqualTo(DataHubUpgradeState.SUCCEEDED);
              org.mockito.Mockito.verifyNoInteractions(rolloutCheck);
              assertThat(rowsHandled.get()).isEqualTo(1);
            });
  }

  @Test
  public void testOtherUpgradesDoNotGetTheAnalysis() {
    runnerFor("SystemUpdateNonBlocking")
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context).doesNotHaveBean(PreUpgradeCleanupAnalysis.class);
            });
  }
}

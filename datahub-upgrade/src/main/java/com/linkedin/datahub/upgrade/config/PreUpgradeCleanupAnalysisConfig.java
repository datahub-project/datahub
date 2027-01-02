package com.linkedin.datahub.upgrade.config;

import com.linkedin.datahub.upgrade.conditions.PreUpgradeCleanupAnalysisCondition;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredEntitiesStep;
import com.linkedin.datahub.upgrade.system.retired.PreUpgradeCleanupAnalysis;
import com.linkedin.datahub.upgrade.system.retired.PreUpgradeCleanupAnalysisStep;
import com.linkedin.datahub.upgrade.system.retired.RetiredCleanupHistoryStore;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneCheck;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneKeys;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneSource;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.datahub.upgrade.system.retired.TerminationMessage;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.version.GitVersion;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;

/** Wires the pre-upgrade analysis from the retired-entity cleanup's own checks and handlers. */
@Configuration
@Conditional(PreUpgradeCleanupAnalysisCondition.class)
public class PreUpgradeCleanupAnalysisConfig {

  @Bean(name = "preUpgradeCleanupAnalysis")
  public PreUpgradeCleanupAnalysis preUpgradeCleanupAnalysis(
      final RetiredTombstoneSource retiredTombstoneSource,
      final RetiredCleanupHistoryStore retiredCleanupHistoryStore,
      final GitVersion gitVersion,
      @Value("${systemUpdate.deleteRetiredEntities.immediateDeleteTombstones}")
          final String immediateDeleteTombstones,
      @Value("${systemUpdate.deleteRetiredEntities.forceRescanTombstones}")
          final String forceRescanTombstones,
      final EntityService<?> entityService,
      final ObjectProvider<RetiredTombstoneCheck> checks,
      final ObjectProvider<RetiredTombstoneHandler> handlers) {
    return new PreUpgradeCleanupAnalysis(
        new PreUpgradeCleanupAnalysisStep(
            retiredTombstoneSource,
            retiredCleanupHistoryStore,
            gitVersion.getVersion(),
            RetiredTombstoneKeys.parse(
                DeleteRetiredEntitiesConfig.SETTINGS + "immediateDeleteTombstones",
                immediateDeleteTombstones,
                false),
            RetiredTombstoneKeys.parse(
                DeleteRetiredEntitiesConfig.SETTINGS + "forceRescanTombstones",
                forceRescanTombstones,
                true),
            // The rollout check guards the cleanup's deletes. The analysis runs before the rollout
            // and deletes nothing, so it leaves the check out, and with it the Kubernetes calls.
            checks
                .orderedStream()
                .filter(check -> !(check instanceof RolloutFinishedCheck))
                .toList(),
            handlers.orderedStream().toList(),
            (opContext, tombstone) ->
                DeleteRetiredEntitiesStep.previousRecord(opContext, entityService, tombstone),
            () -> UUID.randomUUID().toString(),
            TerminationMessage.toFile(TerminationMessage.DEFAULT_PATH)));
  }
}

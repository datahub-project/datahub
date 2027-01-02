package com.linkedin.datahub.upgrade.system.migrations;

import com.google.common.collect.ImmutableList;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.models.AspectSpec;
import io.datahubproject.metadata.context.OperationContext;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * A {@link NonBlockingSystemUpgrade} that migrates all aspects registered with the {@link
 * AspectMigrationMutatorChain}.
 *
 * <p>Aspects are processed ordered by {@code createdon ASC} across all aspect types in a single
 * sweep. On {@code version=0} rows {@code createdon} is the last-write timestamp (updated on every
 * upsert), so least-recently-written aspects are migrated first.
 *
 * <p>The job is gated on the {@code systemUpdate.migrateAspects.enabled} flag. When the flag is
 * off, or the chain has no registered mutators, {@link #steps()} returns an empty list.
 */
@Slf4j
public class MigrateAspects implements NonBlockingSystemUpgrade {

  private final List<UpgradeStep> _steps;

  public MigrateAspects(
      @Nonnull OperationContext opContext,
      @Nonnull EntityService<?> entityService,
      @Nonnull AspectDao aspectDao,
      @Nonnull AspectMigrationMutatorChain chain,
      @Nonnull String upgradeVersion,
      boolean enabled,
      int batchSize,
      int batchDelayMs,
      int limit) {

    if (!enabled) {
      log.info("MigrateAspects: migrateAspects is disabled — skipping all migration steps.");
      _steps = ImmutableList.of();
      return;
    }

    Map<String, List<AspectMigrationMutator>> chainByAspect = chain.getChainByAspect();
    if (chainByAspect.isEmpty()) {
      log.info("MigrateAspects: no mutators registered — nothing to migrate.");
      _steps = ImmutableList.of();
      return;
    }

    // The mutators decide which aspects to sweep. The target is the version every write is stamped
    // with, so that migrated rows are not selected again.
    final Map<String, AspectSpec> aspectSpecs = opContext.getEntityRegistry().getAspectSpecs();
    Map<String, Long> aspectTargetVersions = new HashMap<>();
    for (String aspectName : chainByAspect.keySet()) {
      final AspectSpec aspectSpec = aspectSpecs.get(aspectName);
      if (aspectSpec == null) {
        log.warn(
            "MigrateAspects: aspect '{}' has a mutator but is not in the entity registry — skipping it.",
            aspectName);
        continue;
      }
      aspectTargetVersions.put(aspectName, aspectSpec.getSchemaVersion());
    }
    if (aspectTargetVersions.isEmpty()) {
      log.info("MigrateAspects: no registered aspects to migrate.");
      _steps = ImmutableList.of();
      return;
    }

    _steps =
        ImmutableList.of(
            new MigrateAspectsStep(
                opContext,
                entityService,
                aspectDao,
                aspectTargetVersions,
                upgradeVersion,
                batchSize,
                batchDelayMs,
                limit));

    log.info(
        "MigrateAspects initialised: {} aspect(s), upgradeVersion={}, aspects={}.",
        aspectTargetVersions.size(),
        upgradeVersion,
        aspectTargetVersions);
  }

  @Override
  public String id() {
    return this.getClass().getName();
  }

  @Override
  public List<UpgradeStep> steps() {
    return _steps;
  }
}

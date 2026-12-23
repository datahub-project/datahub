package com.linkedin.datahub.upgrade.system.versioning;

import com.google.common.collect.ImmutableList;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * A {@link NonBlockingSystemUpgrade} that repairs stored classic version sets once, so each one's
 * latest is its newest visible version. Opt-in: with {@code enabled=false} (the default) it has no
 * steps. See {@link RepairVersionSetLatestStep}.
 */
public class RepairVersionSetLatest implements NonBlockingSystemUpgrade {

  private final List<UpgradeStep> steps;

  public RepairVersionSetLatest(
      @Nonnull OperationContext opContext,
      @Nonnull EntityService<?> entityService,
      @Nonnull AspectDao aspectDao,
      boolean enabled,
      int batchSize,
      long delayMs,
      int limit,
      boolean reprocessEnabled) {
    if (enabled) {
      steps =
          ImmutableList.of(
              new RepairVersionSetLatestStep(
                  opContext,
                  entityService,
                  aspectDao,
                  new VersionSetLatestRepair(entityService, batchSize, delayMs),
                  batchSize,
                  delayMs,
                  limit,
                  reprocessEnabled));
    } else {
      steps = ImmutableList.of();
    }
  }

  @Override
  public String id() {
    return "RepairVersionSetLatest";
  }

  @Override
  public List<UpgradeStep> steps() {
    return steps;
  }
}

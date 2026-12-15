package com.linkedin.datahub.upgrade.system.lifecycle;

import com.google.common.collect.ImmutableList;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.metadata.entity.EntityService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * One-time addition of data contracts to the built-in lifecycle stages they use. See {@link
 * AddDataContractToLifecycleStagesStep}.
 */
public class AddDataContractToLifecycleStages implements NonBlockingSystemUpgrade {

  private final List<UpgradeStep> steps;

  public AddDataContractToLifecycleStages(
      @Nonnull OperationContext opContext,
      EntityService<?> entityService,
      boolean enabled,
      boolean reprocessEnabled) {
    steps =
        enabled
            ? ImmutableList.of(
                new AddDataContractToLifecycleStagesStep(
                    opContext, entityService, reprocessEnabled))
            : ImmutableList.of();
  }

  @Override
  public String id() {
    return this.getClass().getName();
  }

  @Override
  public List<UpgradeStep> steps() {
    return steps;
  }
}

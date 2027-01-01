package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.system.FirstNonBlockingSystemUpgrade;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Records this deployment's release and tombstones before anything else in the job. See {@link
 * RecordRetiredReleaseStep}.
 */
public class RecordRetiredRelease implements FirstNonBlockingSystemUpgrade {

  private final List<UpgradeStep> steps;

  public RecordRetiredRelease(@Nonnull final RecordRetiredReleaseStep step) {
    this.steps = List.of(step);
  }

  @Override
  public String id() {
    return "RecordRetiredRelease";
  }

  @Override
  public List<UpgradeStep> steps() {
    return steps;
  }
}

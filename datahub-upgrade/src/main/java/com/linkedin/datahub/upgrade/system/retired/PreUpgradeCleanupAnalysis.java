package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeCleanupStep;
import com.linkedin.datahub.upgrade.UpgradeStep;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Reports, before an upgrade, what the retired-entity cleanup of this release will delete in the
 * environment and what an admin has to remove first. It reads only: it runs while the previous
 * release still serves, and changes nothing.
 *
 * <p>Run it from this release's image against the environment that is about to be upgraded: {@code
 * datahub-upgrade -u PreUpgradeCleanupAnalysis}. The retired names come from this release's entity
 * registry, so the previous release can't produce the report.
 */
public class PreUpgradeCleanupAnalysis implements Upgrade {

  private final List<UpgradeStep> steps;

  public PreUpgradeCleanupAnalysis(@Nonnull final PreUpgradeCleanupAnalysisStep step) {
    this.steps = List.of(step);
  }

  @Override
  public String id() {
    return getClass().getSimpleName();
  }

  @Override
  public List<UpgradeStep> steps() {
    return steps;
  }

  @Override
  public List<UpgradeCleanupStep> cleanupSteps() {
    return List.of();
  }
}

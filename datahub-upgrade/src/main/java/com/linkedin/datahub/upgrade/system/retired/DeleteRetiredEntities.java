package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.system.LastNonBlockingSystemUpgrade;
import java.util.List;
import javax.annotation.Nullable;

/**
 * Deletes the data of entity types and aspects retired with a tombstone in the entity registry, and
 * reports on the ones it doesn't delete yet. See {@link DeleteRetiredEntitiesStep}. Deletes are
 * turned on with {@code systemUpdate.deleteRetiredEntities.enabled}; the report runs either way.
 */
public class DeleteRetiredEntities implements LastNonBlockingSystemUpgrade {

  private final List<UpgradeStep> steps;

  /**
   * @param step the cleanup step, or null when a setting the step can't run without is invalid
   */
  public DeleteRetiredEntities(@Nullable final DeleteRetiredEntitiesStep step) {
    this.steps = step == null ? List.of() : List.of(step);
  }

  /**
   * Also the name to pass to {@code -n} to select this upgrade from the non-blocking upgrades. The
   * non-blocking bootstrap MCP steps still run alongside it.
   */
  @Override
  public String id() {
    return "DeleteRetiredEntities";
  }

  @Override
  public List<UpgradeStep> steps() {
    return steps;
  }
}

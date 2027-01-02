package com.linkedin.datahub.upgrade.system.retired;

import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;

/** Supplies the tombstones {@link DeleteRetiredEntitiesStep} works through, in processing order. */
@FunctionalInterface
public interface RetiredTombstoneSource {

  /**
   * @param opContext the run's context; its entity registry is the one the tombstones come from
   */
  @Nonnull
  List<RetiredTombstone> tombstones(@Nonnull OperationContext opContext);
}

package com.linkedin.datahub.upgrade.system.retired;

import java.util.List;
import javax.annotation.Nonnull;

/** Supplies the tombstones {@link DeleteRetiredEntitiesStep} works through, in processing order. */
@FunctionalInterface
public interface RetiredTombstoneSource {

  @Nonnull
  List<RetiredTombstone> tombstones();
}

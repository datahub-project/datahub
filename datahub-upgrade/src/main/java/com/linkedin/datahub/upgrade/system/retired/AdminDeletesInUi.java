package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.utils.retired.ReferenceFix;
import javax.annotation.Nonnull;

/**
 * A {@link RetiredReferenceLookup.Level#STOP} lookup whose records an admin deletes on one page of
 * the UI. The check records that page as {@code <id>.fix}, so the report says where to go.
 */
public interface AdminDeletesInUi {

  /** The UI page where an admin deletes the records this lookup finds. */
  @Nonnull
  ReferenceFix fix();
}

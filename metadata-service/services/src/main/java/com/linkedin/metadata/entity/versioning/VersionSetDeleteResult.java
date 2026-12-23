package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What a version set cascade delete removed.
 *
 * @param versionSetUrn the deleted set
 * @param headUrn the live entity (HEAD) of the set, or null if the set had none recorded
 * @param deletedSnapshots snapshots hard-deleted (their column copies went with them)
 * @param deletedColumnCopies number of column-copy entities hard-deleted
 * @param headDeleted true when HEAD itself was deleted too (deleteHead = true); otherwise HEAD is
 *     left as an ordinary, unversioned entity
 */
public record VersionSetDeleteResult(
    @Nonnull Urn versionSetUrn,
    @Nullable Urn headUrn,
    @Nonnull List<Urn> deletedSnapshots,
    int deletedColumnCopies,
    boolean headDeleted) {

  public VersionSetDeleteResult {
    deletedSnapshots = List.copyOf(deletedSnapshots);
  }
}

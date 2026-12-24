package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * What a version set cascade delete removed.
 *
 * @param versionSetUrn the deleted set
 * @param headUrn the live entity (HEAD) the set recorded, which may have been gone already
 * @param deletedSnapshots snapshots hard-deleted (their column copies went with them)
 * @param deletedColumnCopies number of column-copy entities hard-deleted
 * @param headDeleted true when this call hard-deleted HEAD, or handed its delete to the
 *     deployment's hard delete dispatcher; false when HEAD was kept, unversioned, or no longer
 *     existed
 */
public record VersionSetDeleteResult(
    @Nonnull Urn versionSetUrn,
    @Nonnull Urn headUrn,
    @Nonnull List<Urn> deletedSnapshots,
    int deletedColumnCopies,
    boolean headDeleted) {

  public VersionSetDeleteResult {
    deletedSnapshots = List.copyOf(deletedSnapshots);
  }
}

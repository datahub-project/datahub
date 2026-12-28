package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * What a version set cascade delete removed.
 *
 * @param versionSetUrn the deleted set
 * @param headUrn the live entity (HEAD) the set recorded, which may have been gone already
 * @param deletedSnapshots snapshots hard-deleted
 * @param deletedColumnCopies number of column-copy entities hard-deleted; 0 unless {@code
 *     hardDelete.delete-columns-enabled} is on
 * @param headDeleted true when this call hard-deleted HEAD, or handed its delete off; false when
 *     HEAD was kept, unversioned, or no longer existed
 * @param queued true when a hard delete dispatcher took the whole cascade to run it later: nothing
 *     is deleted yet, so there are no snapshots or copies to report and {@code headDeleted} is
 *     false
 */
public record VersionSetDeleteResult(
    @Nonnull Urn versionSetUrn,
    @Nonnull Urn headUrn,
    @Nonnull List<Urn> deletedSnapshots,
    int deletedColumnCopies,
    boolean headDeleted,
    boolean queued) {

  public VersionSetDeleteResult {
    deletedSnapshots = List.copyOf(deletedSnapshots);
  }

  /** The cascade was handed over to run later. */
  @Nonnull
  public static VersionSetDeleteResult queued(@Nonnull Urn versionSetUrn, @Nonnull Urn headUrn) {
    return new VersionSetDeleteResult(versionSetUrn, headUrn, List.of(), 0, false, true);
  }
}

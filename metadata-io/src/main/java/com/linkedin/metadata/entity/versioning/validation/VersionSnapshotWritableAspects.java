package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Names the aspects a non-system caller may still write to an existing version snapshot. Anything
 * not named here (and not the key aspect) is read-only.
 */
@FunctionalInterface
public interface VersionSnapshotWritableAspects {

  /** Only {@code status}, so a snapshot can be soft-deleted and restored. */
  Set<String> STATUS_ONLY_ASPECTS = Set.of(STATUS_ASPECT_NAME);

  VersionSnapshotWritableAspects STATUS_ONLY = urn -> STATUS_ONLY_ASPECTS;

  /**
   * @param snapshotUrn a snapshot URN (never a column copy: those only ever accept {@code status})
   */
  @Nonnull
  Set<String> writableAspects(@Nonnull Urn snapshotUrn);
}

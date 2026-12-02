package com.linkedin.metadata.entity.versioning.validation;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotPolicy;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotPolicyProvider;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Writable aspects of a snapshot as the version snapshot policy defines them for its entity type.
 * The provider is supplied lazily because it reads through the entity client, which is built after
 * the plugins. A type the policy no longer covers gets the implicit set ({@code status}).
 */
@Slf4j
public class VersionSnapshotPolicyWritableAspects implements VersionSnapshotWritableAspects {

  private final Supplier<VersionSnapshotPolicyProvider> policyProvider;

  /**
   * @param policyProvider supplies the policy provider on first use
   */
  public VersionSnapshotPolicyWritableAspects(
      @Nonnull Supplier<VersionSnapshotPolicyProvider> policyProvider) {
    this.policyProvider = policyProvider;
  }

  /**
   * Falls back to the implicit set when the policy can't be read or doesn't resolve, so a broken
   * policy makes snapshots more read-only, never less.
   *
   * @param snapshotUrn a snapshot or column copy
   */
  @Nonnull
  @Override
  public Set<String> writableAspects(@Nonnull Urn snapshotUrn) {
    try {
      return policyProvider
          .get()
          .rule(snapshotUrn.getEntityType())
          .map(VersionSnapshotPolicy.EntityRule::writableAspects)
          .orElse(VersionSnapshotPolicy.IMPLICIT_WRITABLE_ASPECTS);
    } catch (RuntimeException e) {
      log.warn(
          "Could not resolve the version snapshot policy; only the implicit aspects are writable"
              + " on {}: {}",
          snapshotUrn,
          e.getMessage());
      return VersionSnapshotPolicy.IMPLICIT_WRITABLE_ASPECTS;
    }
  }
}

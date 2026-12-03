package com.linkedin.metadata.entity.versioning.validation;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Writable aspects of a snapshot as the version snapshot policy defines them for its entity type.
 * The rules are supplied lazily because it reads through the entity client, which is built after
 * the plugins. A type the policy no longer covers gets the implicit set ({@code status}).
 */
@Slf4j
public class VersionSnapshotPolicyWritableAspects implements VersionSnapshotWritableAspects {

  private final Supplier<VersionSnapshotRules> snapshotRules;

  /**
   * @param snapshotRules supplies the snapshot rules on first use
   */
  public VersionSnapshotPolicyWritableAspects(
      @Nonnull Supplier<VersionSnapshotRules> snapshotRules) {
    this.snapshotRules = snapshotRules;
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
      return snapshotRules
          .get()
          .rule(snapshotUrn.getEntityType())
          .map(SnapshotRule::writableAspects)
          .orElse(SnapshotRule.IMPLICIT_WRITABLE_ASPECTS);
    } catch (RuntimeException e) {
      log.warn(
          "Could not resolve the version snapshot policy; only the implicit aspects are writable"
              + " on {}: {}",
          snapshotUrn,
          e.getMessage());
      return SnapshotRule.IMPLICIT_WRITABLE_ASPECTS;
    }
  }
}

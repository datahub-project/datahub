package com.linkedin.metadata.entity.versioning;

import java.util.Optional;
import javax.annotation.Nonnull;

/**
 * The snapshot rules of each entity type, as the version snapshot policy defines them. This is the
 * only thing the snapshot engine and the snapshot write guard know about the policy: where the
 * policy is stored, its defaults and how it is validated stay behind this interface.
 */
public interface VersionSnapshotRules {

  /**
   * The rules in effect for {@code entityType}. A returned rule has been checked against the entity
   * registry: its {@code urnKeyField} is a plain string field of the key aspect, and its aspect
   * sets already include the implicit aspects.
   *
   * @param entityType the entity type to snapshot
   * @return the type's rules; empty when no policy covers the type, so it can't be snapshotted
   * @throws VersionSnapshotException with {@code INVALID_SNAPSHOT_POLICY} when the policy in effect
   *     doesn't fit the entity registry
   */
  @Nonnull
  Optional<SnapshotRule> rule(@Nonnull String entityType);
}

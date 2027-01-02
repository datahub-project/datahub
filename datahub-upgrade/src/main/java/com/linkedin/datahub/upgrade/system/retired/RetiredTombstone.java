package com.linkedin.datahub.upgrade.system.retired;

import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * An entity type, or one aspect of an entity type, that the entity registry marks as removed on
 * purpose. {@link DeleteRetiredEntitiesStep} deletes its data.
 *
 * @param entityType the retired entity type, or the entity type the retired aspect belonged to
 * @param aspectName the retired aspect, or null when the whole entity type is retired
 */
public record RetiredTombstone(@Nonnull String entityType, @Nullable String aspectName) {

  public RetiredTombstone {
    Objects.requireNonNull(entityType, "entityType");
  }

  @Nonnull
  public static RetiredTombstone ofEntityType(@Nonnull final String entityType) {
    return new RetiredTombstone(entityType, null);
  }

  @Nonnull
  public static RetiredTombstone ofAspect(
      @Nonnull final String entityType, @Nonnull final String aspectName) {
    return new RetiredTombstone(entityType, Objects.requireNonNull(aspectName, "aspectName"));
  }

  public boolean isAspect() {
    return aspectName != null;
  }

  /**
   * The name used in the pause list and in the tombstone's record: {@code constraint} for an entity
   * type, {@code dataset.oldAspect} for an aspect.
   */
  @Nonnull
  public String key() {
    return isAspect() ? entityType + "." + aspectName : entityType;
  }
}

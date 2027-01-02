package com.linkedin.datahub.upgrade.system.retired;

import java.util.List;
import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * An entity type, or one aspect of an entity type, that the entity registry marks as removed on
 * purpose. {@link DeleteRetiredEntitiesStep} deletes its data.
 *
 * @param entityType the retired entity type, or the entity type the retired aspect belonged to
 * @param aspectName the retired aspect, or null when the whole entity type is retired
 * @param cascade for an entity type, whether its registry entry sets {@code cascade: true}: a
 *     reference held in another entity's required single field, or in its key aspect, is then
 *     removed by deleting that aspect or entity, instead of stopping the cleanup. Always false for
 *     an aspect.
 * @param searchFields the search document fields the retired aspect wrote, which the registry can
 *     no longer derive once the aspect is gone; empty for an entity type
 * @param relationships the relationship names the retired aspect's graph edges carry; empty for an
 *     entity type
 * @param origins the registry files that retire it, as {@code core} or {@code plugin <name>
 *     <version>}; the step writes them into the tombstone's record and log line. Empty unless set
 *     with {@link #withOrigins}.
 */
public record RetiredTombstone(
    @Nonnull String entityType,
    @Nullable String aspectName,
    boolean cascade,
    @Nonnull List<String> searchFields,
    @Nonnull List<String> relationships,
    @Nonnull List<String> origins) {

  public RetiredTombstone {
    Objects.requireNonNull(entityType, "entityType");
    searchFields = List.copyOf(Objects.requireNonNull(searchFields, "searchFields"));
    relationships = List.copyOf(Objects.requireNonNull(relationships, "relationships"));
    origins = List.copyOf(Objects.requireNonNull(origins, "origins"));
    if (aspectName == null && (!searchFields.isEmpty() || !relationships.isEmpty())) {
      throw new IllegalArgumentException(
          "Entity type tombstone "
              + entityType
              + " can't list search fields or relationships; only an aspect tombstone does");
    }
    if (aspectName != null && cascade) {
      throw new IllegalArgumentException(
          "A retired aspect has no cascade; only an entity type's tombstone can set it");
    }
  }

  @Nonnull
  public static RetiredTombstone ofEntityType(
      @Nonnull final String entityType, final boolean cascade) {
    return new RetiredTombstone(entityType, null, cascade, List.of(), List.of(), List.of());
  }

  @Nonnull
  public static RetiredTombstone ofAspect(
      @Nonnull final String entityType,
      @Nonnull final String aspectName,
      @Nonnull final List<String> searchFields,
      @Nonnull final List<String> relationships) {
    return new RetiredTombstone(
        entityType,
        Objects.requireNonNull(aspectName, "aspectName"),
        false,
        searchFields,
        relationships,
        List.of());
  }

  /** This tombstone, listing the registry files that retire it. */
  @Nonnull
  public RetiredTombstone withOrigins(@Nonnull final List<String> origins) {
    return new RetiredTombstone(
        entityType, aspectName, cascade, searchFields, relationships, origins);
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

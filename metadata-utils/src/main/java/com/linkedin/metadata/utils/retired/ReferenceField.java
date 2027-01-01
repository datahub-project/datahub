package com.linkedin.metadata.utils.retired;

import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * One aspect field that can hold a reference to an entity type.
 *
 * @param aspect the aspect name
 * @param path the field path in the aspect, in {@link com.linkedin.data.schema.PathSpec} form
 * @param kind whether the field holds urns or type names
 * @param holds the entity types the field can hold, or {@link #ANY_TYPE}
 * @param shape what has to go when the field holds a retired reference
 * @param lookup how to find the records that hold a given reference
 * @param rule what to do with such a record
 * @param fix the UI page where an admin deletes the record; set exactly when {@code rule} is {@link
 *     ReferenceRule#STOP}
 */
public record ReferenceField(
    @Nonnull String aspect,
    @Nonnull String path,
    @Nonnull ReferenceKind kind,
    @Nonnull Set<String> holds,
    @Nonnull FieldShape shape,
    @Nonnull ReferenceLookup lookup,
    @Nonnull ReferenceRule rule,
    @Nullable ReferenceFix fix) {

  public static final String ANY_TYPE = "*";

  /** The entity whose urns name entity types. */
  public static final String ENTITY_TYPE_ENTITY = "entityType";

  public ReferenceField {
    holds = Set.copyOf(holds);
  }

  /**
   * Whether the field can name {@code entityType}. A field of entity-type urns ({@code
   * urn:li:entityType:datahub.dataset}) names whichever type its urn does.
   */
  public boolean canHold(@Nonnull final String entityType) {
    return holds.contains(ANY_TYPE)
        || holds.contains(entityType)
        || holds.contains(ENTITY_TYPE_ENTITY);
  }

  @Nonnull
  public ReferenceField withRule(
      @Nonnull final ReferenceRule newRule, @Nullable final ReferenceFix newFix) {
    return new ReferenceField(aspect, path, kind, holds, shape, lookup, newRule, newFix);
  }
}

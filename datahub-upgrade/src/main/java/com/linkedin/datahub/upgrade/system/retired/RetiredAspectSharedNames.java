package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.models.AspectIndexNames;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Splits an aspect tombstone's search fields and relationship names into the ones the cleanup may
 * remove and the ones another aspect of the same entity type, still in the registry, also declares.
 * A shared name stays: its search field or graph edge may hold that other aspect's data.
 *
 * <p>An aspect declares the names {@link AspectIndexNames#of} lists for it. The entity registry's
 * tombstone generator lists a retired aspect's names the same way, so a name can't be counted by
 * one side and not the other, and either left behind or removed while another aspect still writes
 * it.
 *
 * <p>Each list keeps the tombstone's order, without repeats. Names match exactly, as search fields
 * and relationship types are case-sensitive in the stores.
 *
 * @param ownSearchFields search fields no other aspect of the type declares
 * @param sharedSearchFields search fields another aspect of the type still declares
 * @param ownRelationships relationships no other aspect of the type declares
 * @param sharedRelationships relationships another aspect of the type still declares
 */
public record RetiredAspectSharedNames(
    @Nonnull List<String> ownSearchFields,
    @Nonnull List<String> sharedSearchFields,
    @Nonnull List<String> ownRelationships,
    @Nonnull List<String> sharedRelationships) {

  public RetiredAspectSharedNames {
    ownSearchFields = List.copyOf(ownSearchFields);
    sharedSearchFields = List.copyOf(sharedSearchFields);
    ownRelationships = List.copyOf(ownRelationships);
    sharedRelationships = List.copyOf(sharedRelationships);
  }

  /**
   * @throws IllegalArgumentException for an entity type tombstone, which has no names to split
   */
  @Nonnull
  public static RetiredAspectSharedNames of(
      @Nonnull final RetiredTombstone tombstone, @Nonnull final EntityRegistry registry) {
    if (!tombstone.isAspect()) {
      throw new IllegalArgumentException(
          "Only an aspect tombstone has search fields and relationships, got " + tombstone.key());
    }
    final Set<String> declaredSearchFields = new HashSet<>();
    final Set<String> declaredRelationships = new HashSet<>();
    for (AspectSpec aspect : otherAspects(tombstone, registry)) {
      final AspectIndexNames names = AspectIndexNames.of(aspect);
      declaredSearchFields.addAll(names.searchFields());
      declaredRelationships.addAll(names.relationships());
    }
    final List<String> ownSearchFields = new ArrayList<>();
    final List<String> sharedSearchFields = new ArrayList<>();
    split(tombstone.searchFields(), declaredSearchFields, ownSearchFields, sharedSearchFields);
    final List<String> ownRelationships = new ArrayList<>();
    final List<String> sharedRelationships = new ArrayList<>();
    split(tombstone.relationships(), declaredRelationships, ownRelationships, sharedRelationships);
    return new RetiredAspectSharedNames(
        ownSearchFields, sharedSearchFields, ownRelationships, sharedRelationships);
  }

  /**
   * The registered aspects of the tombstone's entity type other than the retired one. Entity types
   * and aspects match ignoring case, as the registry's tombstones do. None when the type isn't
   * registered, such as when it's retired too.
   */
  @Nonnull
  private static List<AspectSpec> otherAspects(
      @Nonnull final RetiredTombstone tombstone, @Nonnull final EntityRegistry registry) {
    return registry
        .findEntitySpec(tombstone.entityType())
        .map(
            entity ->
                entity.getAspectSpecs().stream()
                    .filter(aspect -> !aspect.getName().equalsIgnoreCase(tombstone.aspectName()))
                    .toList())
        .orElse(List.of());
  }

  private static void split(
      @Nonnull final List<String> names,
      @Nonnull final Set<String> declared,
      @Nonnull final List<String> own,
      @Nonnull final List<String> shared) {
    for (String name : new LinkedHashSet<>(names)) {
      (declared.contains(name) ? shared : own).add(name);
    }
  }
}

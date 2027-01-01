package com.linkedin.metadata.utils;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import java.util.function.Predicate;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Lookups of the names an entity registry retired (see {@link RetiredNames}), shared by the
 * unknown-data handlings: a retired name takes the tolerant path whatever the flags say.
 */
final class RetiredNameChecks {

  private RetiredNameChecks() {}

  /**
   * Whether the registry retired the entity type, or, when an aspect is named, that aspect from it.
   * A null entity type is never retired.
   */
  static boolean isRetired(
      @Nonnull final EntityRegistry registry,
      @Nullable final String entityType,
      @Nullable final String aspectName) {
    if (entityType == null) {
      return false;
    }
    final RetiredNames retiredNames = RetiredNames.ofRegistry(registry);
    // Gates on every write and read come through here, and most registries retire nothing.
    if (retiredNames.isEmpty()) {
      return false;
    }
    return aspectName == null
        ? retiredNames.isRetired(entityType)
        : retiredNames.isRetired(entityType, aspectName);
  }

  /**
   * Whether the registry retired any entity type. Only then can an aspect hold a reference to a
   * retired name: retiring an aspect leaves the urns of its entity type valid.
   */
  static boolean retiresEntityTypes(@Nonnull final EntityRegistry registry) {
    return !RetiredNames.ofRegistry(registry).getEntities().isEmpty();
  }

  /**
   * The entity types whose stored references a write may remove (see {@link
   * UnknownReferenceMerger#merge}): the retired ones when {@code removesRetiredReferences}, else
   * none.
   */
  @Nonnull
  static Predicate<String> removableEntityTypes(
      @Nonnull final EntityRegistry registry, final boolean removesRetiredReferences) {
    if (!removesRetiredReferences) {
      return UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE;
    }
    final RetiredNames retiredNames = RetiredNames.ofRegistry(registry);
    return retiredNames::isRetired;
  }

  /** Whether the urn's entity type, or one a urn-typed part of its key holds, is retired. */
  static boolean referencesRetiredEntityType(
      @Nonnull final EntityRegistry registry, @Nonnull final Urn urn) {
    final RetiredNames retiredNames = RetiredNames.ofRegistry(registry);
    if (retiredNames.getEntities().isEmpty()) {
      return false;
    }
    if (retiredNames.isRetired(urn.getEntityType())) {
      return true;
    }
    // A key is read only through its entity type's spec; an unregistered type that isn't retired
    // is left to the wrapped handling.
    return registry.findEntitySpec(urn.getEntityType()).isPresent()
        && RegistryKnowledge.referencesUnknownEntityType(registry, urn, retiredNames::isRetired);
  }
}

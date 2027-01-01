package com.linkedin.metadata.utils;

import static com.linkedin.metadata.Constants.URN_LI_PREFIX;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import java.net.URISyntaxException;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Finds references to the entity types a registry retired. A retired type is no longer registered,
 * but data written before it was retired can still reference it until the cleanup removes it. A
 * write may keep such a reference, never add one.
 */
public final class RetiredReferences {

  private RetiredReferences() {}

  /**
   * The urns in the aspect's urn fields that are of a retired entity type or nest a urn of one in
   * their key (e.g. a schema field of a retired type). Empty when nothing retired an entity type.
   */
  @Nonnull
  public static Set<String> inUrnFields(
      @Nullable final RecordTemplate aspect, @Nonnull final EntityRegistry registry) {
    final RetiredNames retiredNames = registry.getRetiredNames();
    if (aspect == null || retiredNames.getEntities().isEmpty()) {
      return Set.of();
    }
    return UnknownEntityUrnStripper.urns(
            aspect.data(), aspect.schema(), registry, retiredNames::isRetired)
        .stream()
        .filter(urn -> isRetiredReference(registry, retiredNames, urn))
        .collect(Collectors.toSet());
  }

  /**
   * Whether the value is a urn of a retired entity type, or a urn that nests one in its key. A urn
   * prefix such as {@code urn:li:<type>:}, as policies match urns by, counts too.
   */
  public static boolean isRetiredReference(
      @Nonnull final EntityRegistry registry,
      @Nonnull final RetiredNames retiredNames,
      @Nullable final String value) {
    if (value == null || !value.startsWith(URN_LI_PREFIX)) {
      return false;
    }
    final int end = value.indexOf(':', URN_LI_PREFIX.length());
    final String entityType =
        end < 0
            ? value.substring(URN_LI_PREFIX.length())
            : value.substring(URN_LI_PREFIX.length(), end);
    if (entityType.isEmpty()) {
      return false;
    }
    if (retiredNames.isRetired(entityType)) {
      return true;
    }
    // Only a urn of a registered type has key fields to nest another urn in.
    if (value.indexOf(URN_LI_PREFIX, URN_LI_PREFIX.length()) < 0
        || registry.findEntitySpec(entityType).isEmpty()) {
      return false;
    }
    try {
      return RegistryKnowledge.referencesUnknownEntityType(
          registry, Urn.createFromString(value), retiredNames::isRetired);
    } catch (URISyntaxException | IllegalArgumentException e) {
      // Malformed urns are left for validation to reject.
      return false;
    }
  }
}

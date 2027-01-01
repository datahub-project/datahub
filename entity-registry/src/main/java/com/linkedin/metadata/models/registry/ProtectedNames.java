package com.linkedin.metadata.models.registry;

import static com.linkedin.metadata.Constants.ASSERTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DOCUMENT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DOMAIN_ENTITY_NAME;
import static com.linkedin.metadata.Constants.FORM_ENTITY_NAME;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.ROLE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Names no tombstone may retire. A retired name's data is deleted without the normal delete path,
 * so its hooks and side effects don't run: entity types that need them stay registered, and so do
 * the types the platform depends on. An entity type's key aspect is protected too; it comes from
 * the registry, see {@link #isProtectedAspect}.
 */
public final class ProtectedNames {

  /** Aspects no tombstone may retire from any entity type. */
  public static final Set<String> ASPECTS = Set.of(STATUS_ASPECT_NAME);

  /** Lower case, because retired aspect names match without regard to case. */
  private static final Set<String> ASPECT_KEYS =
      ASPECTS.stream().map(RetiredNames::key).collect(Collectors.toUnmodifiableSet());

  /** Entity types the platform depends on. */
  public static final Set<String> PLATFORM_ENTITY_TYPES =
      Set.of(
          DATASET_ENTITY_NAME,
          STRUCTURED_PROPERTY_ENTITY_NAME,
          DATA_PRODUCT_ENTITY_NAME,
          DOMAIN_ENTITY_NAME,
          ASSERTION_ENTITY_NAME,
          FORM_ENTITY_NAME,
          DOCUMENT_ENTITY_NAME);

  /**
   * Entity types named by a mutation hook or side effect that supports {@code DELETE}. When you add
   * such a hook for a new entity type, add the type here: {@code DeleteHookProtectedNamesTest} next
   * to {@code SpringStandardPluginConfiguration} fails otherwise.
   */
  public static final Set<String> DELETE_HOOK_ENTITY_TYPES =
      Set.of(
          ASSERTION_ENTITY_NAME,
          DATASET_ENTITY_NAME,
          DATA_PRODUCT_ENTITY_NAME,
          DOMAIN_ENTITY_NAME,
          INGESTION_SOURCE_ENTITY_NAME,
          RELATIONSHIP_TYPE_ENTITY_NAME,
          ROLE_ENTITY_NAME,
          STRUCTURED_PROPERTY_ENTITY_NAME);

  /** Every entity type no tombstone may retire, in lower case: entity types match without case. */
  private static final Set<String> ENTITY_TYPE_KEYS =
      Stream.concat(PLATFORM_ENTITY_TYPES.stream(), DELETE_HOOK_ENTITY_TYPES.stream())
          .map(RetiredNames::key)
          .collect(Collectors.toUnmodifiableSet());

  private ProtectedNames() {}

  /** Whether no tombstone may retire this entity type. Matches without regard to case. */
  public static boolean isProtectedEntityType(@Nonnull final String entityType) {
    return ENTITY_TYPE_KEYS.contains(RetiredNames.key(entityType));
  }

  /**
   * Whether no tombstone may retire this aspect from an entity type whose key aspect is {@code
   * keyAspectName}, or {@code null} when the registry doesn't know the entity type. Matches without
   * regard to case, like {@link RetiredNames}.
   */
  public static boolean isProtectedAspect(
      @Nonnull final String aspectName, @Nullable final String keyAspectName) {
    return ASPECT_KEYS.contains(RetiredNames.key(aspectName))
        || aspectName.equalsIgnoreCase(keyAspectName);
  }
}

package com.linkedin.metadata.utils.retired;

import static com.linkedin.metadata.Constants.ENTITY_TYPE_URN_PREFIX;
import static com.linkedin.metadata.Constants.URN_LI_PREFIX;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.RetiredReferences;
import java.util.Locale;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Decides whether a value an aspect holds at a {@link ReferenceField} names a retired entity type.
 * The write check and the cleanup both use it, so a value one counts as a reference the other does
 * too.
 */
public final class RetiredReferenceValues {

  /** Criterion fields whose values are entity type names, compared in lower case. */
  private static final Set<String> TYPE_CRITERION_FIELDS =
      Set.of("type", "resource_type", "_entitytype", "entitytype", "_index");

  private static final String CRITERION_FIELD = "field";
  private static final String CRITERION_VALUES = "/values/*";
  private static final String DATAHUB_ENTITY_TYPE_PREFIX = "datahub.";

  private RetiredReferenceValues() {}

  /**
   * The retired type or reference the value is, or null. An entity type urn ({@code
   * urn:li:entityType:datahub.<type>}) or a type name gives the type in lower case, so differently
   * spelled names of one type match; a urn of a retired type, or one that nests one in its key,
   * gives the urn.
   */
  @Nullable
  public static String retiredReference(
      @Nonnull final ReferenceField field,
      @Nonnull final ReferenceValues.Value value,
      @Nonnull final EntityRegistry registry,
      @Nonnull final RetiredNames retiredNames) {
    final String string = value.value();
    if (string.startsWith(ENTITY_TYPE_URN_PREFIX)) {
      return retiredName(entityTypeUrnName(string), retiredNames);
    }
    if (string.startsWith(URN_LI_PREFIX)) {
      return RetiredReferences.isRetiredReference(registry, retiredNames, string) ? string : null;
    }
    if (field.kind() == ReferenceKind.TYPE_NAME && namesTypes(field, value)) {
      return retiredName(string, retiredNames);
    }
    return null;
  }

  /** Whether the value is an entity type urn, which a urn-typed field may hold too. */
  public static boolean isEntityTypeUrn(@Nonnull final ReferenceValues.Value value) {
    return value.value().startsWith(ENTITY_TYPE_URN_PREFIX);
  }

  /**
   * False for the values of a filter criterion whose field doesn't name entity types: there a plain
   * string such as a name or a tag isn't a type.
   */
  private static boolean namesTypes(
      @Nonnull final ReferenceField field, @Nonnull final ReferenceValues.Value value) {
    if (!field.path().endsWith(CRITERION_VALUES) || value.holder() == null) {
      return true;
    }
    final Object criterionField = value.holder().get(CRITERION_FIELD);
    return criterionField instanceof String name
        && TYPE_CRITERION_FIELDS.contains(name.toLowerCase(Locale.ROOT));
  }

  @Nullable
  private static String retiredName(
      @Nonnull final String name, @Nonnull final RetiredNames retiredNames) {
    return retiredNames.isRetired(name) ? RetiredNames.key(name) : null;
  }

  /** The entity type an entity type urn names, in its current or legacy form. */
  @Nonnull
  private static String entityTypeUrnName(@Nonnull final String entityTypeUrn) {
    final String id = entityTypeUrn.substring(ENTITY_TYPE_URN_PREFIX.length());
    return id.startsWith(DATAHUB_ENTITY_TYPE_PREFIX)
        ? id.substring(DATAHUB_ENTITY_TYPE_PREFIX.length())
        : id;
  }
}

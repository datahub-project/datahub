package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.utils.SearchUtil.AGGREGATION_SEPARATOR_CHAR;

import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Decides whether a stored search filter or entity-type list names a retired entity type, for the
 * lookups of stored filters and type lists. Each such place is a Stop place: removing a value can
 * widen what the filter matches, and an empty type list there means every type.
 *
 * <p>A value names the type when:
 *
 * <ul>
 *   <li>it is in a type list, or in a criterion on an entity-type field ({@code _entityType},
 *       {@code entityType}, {@code _index}, or the {@code _entityType␞typeNames} pair), and is the
 *       type's name. Names compare as search compares them: ignoring case and anything but letters
 *       and digits, so {@code GLOSSARY_TERM} names {@code glossaryTerm}; or
 *   <li>it is a urn of the type, also nested in another urn's key, or the type's own {@code
 *       urn:li:entityType:datahub.<type>}, in a criterion on any field.
 * </ul>
 *
 * <p>The condition doesn't matter: a negated criterion names the type as much as any other.
 */
final class StoredFilterMatching {

  private static final Pattern NOT_ALPHANUMERIC = Pattern.compile("[^A-Za-z0-9]");
  private static final String KEYWORD_SUFFIX = ".keyword";
  private static final String ENTITY_TYPE_FIELD = "_entitytype";
  private static final Set<String> TYPE_FIELDS = Set.of(ENTITY_TYPE_FIELD, "entitytype", "_index");
  private static final String ENTITY_TYPE_URN_PREFIX = "urn:li:entitytype:datahub.";

  private StoredFilterMatching() {}

  /** Whether {@code value} is the name of {@code entityType}, as search compares type names. */
  static boolean isTypeName(@Nullable final String value, @Nonnull final String entityType) {
    return value != null && normalized(value).equals(normalized(entityType));
  }

  /**
   * Whether {@code value} is a urn of {@code entityType}, holds one in its key, or is the type's
   * {@code urn:li:entityType:datahub.<type>}.
   */
  static boolean isUrnOf(@Nullable final String value, @Nonnull final String entityType) {
    if (value == null) {
      return false;
    }
    return holdsUrnOf(value, entityType)
        || value
            .trim()
            .toLowerCase(Locale.ROOT)
            .equals(ENTITY_TYPE_URN_PREFIX + entityType.toLowerCase(Locale.ROOT));
  }

  /**
   * Whether {@code value} is a urn of {@code entityType}, or holds one in its key, such as {@code
   * urn:li:schemaField:(urn:li:oldThing:a,col)}. A bare {@code urn:li:<type>} counts too, as a
   * {@code STARTS_WITH} value can be. Any case, since a mistyped case still shows the intent.
   */
  static boolean holdsUrnOf(@Nullable final String value, @Nonnull final String entityType) {
    if (value == null) {
      return false;
    }
    final String normalized = value.trim().toLowerCase(Locale.ROOT);
    final String prefix = "urn:li:" + entityType.toLowerCase(Locale.ROOT);
    return normalized.equals(prefix) || normalized.contains(prefix + ":");
  }

  /** Whether a criterion or test predicate on {@code field} compares values with entity types. */
  static boolean isTypeField(@Nullable final String field) {
    if (field == null) {
      return false;
    }
    final String name = withoutKeywordSuffix(field.trim()).toLowerCase(Locale.ROOT);
    return TYPE_FIELDS.contains(name) || isTypePairField(name);
  }

  /** The names in {@code names} that name {@code entityType}, by name or by urn. */
  @Nonnull
  static List<String> namesOf(
      @Nullable final List<String> names, @Nonnull final String entityType) {
    if (names == null) {
      return List.of();
    }
    return names.stream()
        .filter(name -> isTypeName(name, entityType) || isUrnOf(name, entityType))
        .toList();
  }

  /**
   * Adds a place to {@code places} for each criterion of {@code filter} that names {@code
   * entityType}, as {@code <path>.or[i].and[j]: <field> [NOT ]<condition> <values>}, or {@code
   * <path>.criteria[j]: ...} for the older flat list.
   */
  static void addFilterPlaces(
      @Nonnull final List<String> places,
      @Nonnull final String path,
      @Nullable final Filter filter,
      @Nonnull final String entityType) {
    if (filter == null) {
      return;
    }
    if (filter.hasOr()) {
      int i = 0;
      for (ConjunctiveCriterion conjunction : filter.getOr()) {
        int j = 0;
        for (Criterion criterion : conjunction.getAnd()) {
          addCriterionPlace(places, path + ".or[" + i + "].and[" + j + "]", criterion, entityType);
          j++;
        }
        i++;
      }
    }
    if (filter.hasCriteria()) {
      int j = 0;
      for (Criterion criterion : filter.getCriteria()) {
        addCriterionPlace(places, path + ".criteria[" + j + "]", criterion, entityType);
        j++;
      }
    }
  }

  /**
   * Adds {@code <path>: <names, comma-separated>} to {@code places}, unless {@code names} is empty.
   */
  static void addPlace(
      @Nonnull final List<String> places,
      @Nonnull final String path,
      @Nonnull final List<String> names) {
    if (!names.isEmpty()) {
      places.add(path + ": " + String.join(",", names));
    }
  }

  /** {@code [NOT ]<condition>}, as a place shows a criterion's condition. */
  @Nonnull
  static String condition(@Nonnull final Object condition, final boolean negated) {
    return (negated ? "NOT " : "") + condition;
  }

  private static void addCriterionPlace(
      @Nonnull final List<String> places,
      @Nonnull final String path,
      @Nonnull final Criterion criterion,
      @Nonnull final String entityType) {
    final String field = criterion.getField();
    final boolean typeField = isTypeField(field);
    final boolean typePair = isTypePairField(withoutKeywordSuffix(field.trim()));
    final List<String> naming = new ArrayList<>();
    for (String value : criterion.getValues()) {
      // A value of the type pair field is "<type>␞<subtype>".
      final String typeValue =
          typePair && value != null ? value.split(AGGREGATION_SEPARATOR_CHAR, 2)[0] : value;
      if ((typeField && isTypeName(typeValue, entityType)) || isUrnOf(value, entityType)) {
        naming.add(value);
      }
    }
    if (!naming.isEmpty()) {
      places.add(
          path
              + ": "
              + field
              + " "
              + condition(criterion.getCondition(), Boolean.TRUE.equals(criterion.isNegated()))
              + " "
              + String.join(",", naming));
    }
  }

  private static boolean isTypePairField(@Nonnull final String field) {
    return field
        .toLowerCase(Locale.ROOT)
        .startsWith(ENTITY_TYPE_FIELD + AGGREGATION_SEPARATOR_CHAR);
  }

  @Nonnull
  private static String withoutKeywordSuffix(@Nonnull final String field) {
    return field.endsWith(KEYWORD_SUFFIX)
        ? field.substring(0, field.length() - KEYWORD_SUFFIX.length())
        : field;
  }

  @Nonnull
  private static String normalized(@Nonnull final String name) {
    return NOT_ALPHANUMERIC.matcher(name).replaceAll("").toLowerCase(Locale.ROOT);
  }
}

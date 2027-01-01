package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.utils.SearchUtil.AGGREGATION_SEPARATOR_CHAR;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.utils.ESUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Decides whether a stored search filter or entity-type list names what a tombstone retires, for
 * the lookups of stored filters and type lists. Each such place is a Stop place: for an entity
 * type, removing a value can widen what the filter matches, and an empty type list there means
 * every type; for an aspect, the cleanup clears the search field the filter names, so the filter
 * quietly stops matching what it matched.
 *
 * <p>For an entity type tombstone, a value names the type when:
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
 * <p>For an aspect tombstone, a criterion names the aspect when its field is one of the search
 * fields the retired aspect wrote and no other aspect of the entity type still declares (see {@link
 * RetiredAspectSharedNames}), with or without a subfield such as {@code .keyword}. Field names
 * match exactly, as the search index does. A record whose own type list leaves out the aspect's
 * entity type never searches that type's documents, so its search fields aren't looked for there
 * (see {@link #scopedTo}).
 *
 * <p>The condition doesn't matter: a negated criterion names the type or field as much as any
 * other.
 */
final class StoredFilterMatching {

  private static final Pattern NOT_ALPHANUMERIC = Pattern.compile("[^A-Za-z0-9]");
  private static final String KEYWORD_SUFFIX = ".keyword";
  private static final String ENTITY_TYPE_FIELD = "_entitytype";
  private static final Set<String> TYPE_FIELDS = Set.of(ENTITY_TYPE_FIELD, "entitytype", "_index");
  private static final String ENTITY_TYPE_URN_PREFIX = "urn:li:entitytype:datahub.";

  private StoredFilterMatching() {}

  /**
   * What a stored filter has to name to reference a tombstone: the entity type, for an entity type
   * tombstone; for an aspect tombstone, the search fields only the retired aspect wrote.
   *
   * @param tombstone the tombstone looked up
   * @param searchFields the search fields the cleanup clears; empty for an entity type tombstone
   */
  record Target(@Nonnull RetiredTombstone tombstone, @Nonnull Set<String> searchFields) {

    Target {
      Objects.requireNonNull(tombstone, "tombstone");
      searchFields = Set.copyOf(searchFields);
      if (!tombstone.isAspect() && !searchFields.isEmpty()) {
        throw new IllegalArgumentException(
            "Entity type tombstone " + tombstone.key() + " has no search fields to look for");
      }
    }

    /**
     * The target of {@code tombstone}. For an aspect, the search fields another registered aspect
     * of the entity type still declares are left out: the cleanup keeps them, so a filter on one
     * keeps matching.
     */
    @Nonnull
    static Target of(
        @Nonnull final RetiredTombstone tombstone, @Nonnull final EntityRegistry registry) {
      if (!tombstone.isAspect()) {
        return new Target(tombstone, Set.of());
      }
      return new Target(
          tombstone,
          Set.copyOf(RetiredAspectSharedNames.of(tombstone, registry).ownSearchFields()));
    }

    /**
     * The same target without its search fields, for a filter that isn't run as a search, whose
     * fields aren't search fields.
     */
    @Nonnull
    Target withoutSearchFields() {
      return new Target(tombstone, Set.of());
    }

    /** Whether {@code value} is the retired type's name, as search compares type names. */
    boolean isTypeName(@Nullable final String value) {
      return !tombstone.isAspect()
          && StoredFilterMatching.isTypeName(value, tombstone.entityType());
    }

    /** Whether {@code value} is a urn of the retired type, or holds one. */
    boolean isUrn(@Nullable final String value) {
      return !tombstone.isAspect() && StoredFilterMatching.isUrnOf(value, tombstone.entityType());
    }

    /**
     * Whether a criterion on {@code field} reads a search field the cleanup clears. A subfield such
     * as {@code tags.keyword} reads its parent field.
     */
    boolean isSearchField(@Nullable final String field) {
      return field != null && searchFields.contains(ESUtils.replaceSuffix(field.trim()));
    }
  }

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

  /**
   * Whether the type list {@code names} names {@code entityType}, by name as search compares names,
   * or by urn (see {@link #isUrnOf}).
   */
  static boolean listsType(@Nullable final List<String> names, @Nonnull final String entityType) {
    return names != null
        && names.stream()
            .anyMatch(name -> isTypeName(name, entityType) || isUrnOf(name, entityType));
  }

  /**
   * The target as a record whose entity-type list is {@code types} sees it: without its search
   * fields when the list is set and leaves out the aspect's entity type, since the record then
   * never searches that type's documents. An unset or empty list means every type.
   */
  @Nonnull
  static Target scopedTo(@Nonnull final Target target, @Nullable final List<String> types) {
    return target.tombstone().isAspect()
            && types != null
            && !types.isEmpty()
            && !listsType(types, target.tombstone().entityType())
        ? target.withoutSearchFields()
        : target;
  }

  /** The names in the type list {@code names} that name the target's type, by name or by urn. */
  @Nonnull
  static List<String> namesOf(@Nullable final List<String> names, @Nonnull final Target target) {
    if (names == null) {
      return List.of();
    }
    return names.stream().filter(name -> target.isTypeName(name) || target.isUrn(name)).toList();
  }

  /**
   * Adds a place to {@code places} for each criterion of {@code filter} that names {@code target},
   * as {@code <path>.or[i].and[j]: <field> [NOT ]<condition> <values>}, or {@code
   * <path>.criteria[j]: ...} for the older flat list. The values are the ones that name the type,
   * or all of them when the field is a search field the cleanup clears.
   */
  static void addFilterPlaces(
      @Nonnull final List<String> places,
      @Nonnull final String path,
      @Nullable final Filter filter,
      @Nonnull final Target target) {
    if (filter == null) {
      return;
    }
    if (filter.hasOr()) {
      int i = 0;
      for (ConjunctiveCriterion conjunction : filter.getOr()) {
        int j = 0;
        for (Criterion criterion : conjunction.getAnd()) {
          addCriterionPlace(places, path + ".or[" + i + "].and[" + j + "]", criterion, target);
          j++;
        }
        i++;
      }
    }
    if (filter.hasCriteria()) {
      int j = 0;
      for (Criterion criterion : filter.getCriteria()) {
        addCriterionPlace(places, path + ".criteria[" + j + "]", criterion, target);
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
      @Nonnull final Target target) {
    final String field = criterion.getField();
    final boolean searchField = target.isSearchField(field);
    final boolean typeField = isTypeField(field);
    final boolean typePair = isTypePairField(withoutKeywordSuffix(field.trim()));
    final List<String> naming = new ArrayList<>();
    for (String value : criterion.getValues()) {
      // A value of the type pair field is "<type>␞<subtype>".
      final String typeValue =
          typePair && value != null ? value.split(AGGREGATION_SEPARATOR_CHAR, 2)[0] : value;
      if (searchField || (typeField && target.isTypeName(typeValue)) || target.isUrn(value)) {
        naming.add(value);
      }
    }
    if (searchField || !naming.isEmpty()) {
      final String described =
          field
              + " "
              + condition(criterion.getCondition(), Boolean.TRUE.equals(criterion.isNegated()));
      places.add(
          path
              + ": "
              + (naming.isEmpty() ? described : described + " " + String.join(",", naming)));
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

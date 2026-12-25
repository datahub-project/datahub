package com.linkedin.metadata.models;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_VERSIONED_FIELD;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_VERSIONED_FIELD_PREFIX;

import com.datahub.context.OperationFingerprint;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.GetMode;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.PropertyCardinality;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.util.Pair;
import java.math.BigDecimal;
import java.sql.Date;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class StructuredPropertyUtils {

  private StructuredPropertyUtils() {}

  static final Date MIN_DATE = Date.valueOf("1000-01-01");
  static final Date MAX_DATE = Date.valueOf("9999-12-31");

  // ES multi-field suffixes. Kept here (not imported from metadata-io) because this module
  // cannot depend on ESUtils / V2MappingsBuilder; keep in sync with those definitions.
  private static final String KEYWORD_SUBFIELD_SUFFIX = ".keyword";
  private static final String DELIMITED_SUBFIELD_SUFFIX = ".delimited";
  private static final String NGRAM_SUBFIELD_SUFFIX = ".ngram";
  private static final List<String> ES_SUBFIELD_SUFFIXES =
      List.of(KEYWORD_SUBFIELD_SUFFIX, DELIMITED_SUBFIELD_SUFFIX, NGRAM_SUBFIELD_SUFFIX);

  public static final String INVALID_SETTINGS_MESSAGE =
      "Cannot have property isHidden = true while other display location settings are also true.";
  public static final String ONLY_ONE_BADGE =
      "Cannot have more than one property set with show as badge. Property urns currently set: ";

  public static LogicalValueType getLogicalValueType(
      StructuredPropertyDefinition structuredPropertyDefinition) {
    return getLogicalValueType(structuredPropertyDefinition.getValueType());
  }

  public static LogicalValueType getLogicalValueType(@Nullable Urn valueType) {
    String valueTypeId = getValueTypeId(valueType);
    if ("string".equals(valueTypeId)) {
      return LogicalValueType.STRING;
    } else if ("date".equals(valueTypeId)) {
      return LogicalValueType.DATE;
    } else if ("number".equals(valueTypeId)) {
      return LogicalValueType.NUMBER;
    } else if ("urn".equals(valueTypeId)) {
      return LogicalValueType.URN;
    } else if ("rich_text".equals(valueTypeId)) {
      return LogicalValueType.RICH_TEXT;
    }
    return LogicalValueType.UNKNOWN;
  }

  @Nullable
  public static String getValueTypeId(@Nullable final Urn valueType) {
    if (valueType != null) {
      String valueTypeId = valueType.getId();
      if (valueTypeId.startsWith("datahub.")) {
        valueTypeId = valueTypeId.split("\\.")[1];
      }
      return valueTypeId.toLowerCase();
    } else {
      return null;
    }
  }

  /**
   * Extracts the entity type name from an entity type URN.
   *
   * <p>Entity type URNs may come in two formats:
   *
   * <ul>
   *   <li>{@code urn:li:entityType:dataset} - legacy format without datahub prefix
   *   <li>{@code urn:li:entityType:datahub.dataset} - current format with datahub prefix
   * </ul>
   *
   * <p>This method normalizes both formats to return just the entity type name (e.g., "dataset").
   *
   * @param entityTypeUrn the entity type URN to extract the name from
   * @return the entity type name (e.g., "dataset", "dataFlow"), or null if the URN is null
   */
  @Nullable
  public static String getEntityTypeId(@Nullable final Urn entityTypeUrn) {
    if (entityTypeUrn == null) {
      return null;
    }
    String entityTypeId = entityTypeUrn.getId();
    // Handle both "datahub.dataset" and "dataset" formats
    if (entityTypeId.startsWith("datahub.")) {
      entityTypeId = entityTypeId.substring("datahub.".length());
    }
    return entityTypeId;
  }

  /**
   * Checks if the given entity type URN matches the specified entity type name.
   *
   * <p>This method handles both URN formats:
   *
   * <ul>
   *   <li>{@code urn:li:entityType:dataset}
   *   <li>{@code urn:li:entityType:datahub.dataset}
   * </ul>
   *
   * @param entityTypeUrn the entity type URN to check
   * @param entityTypeName the entity type name to match against (e.g., "dataset")
   * @return true if the URN represents the specified entity type, false otherwise
   */
  public static boolean entityTypeMatches(
      @Nullable final Urn entityTypeUrn, @Nonnull final String entityTypeName) {
    String extractedType = getEntityTypeId(entityTypeUrn);
    return entityTypeName.equals(extractedType);
  }

  /**
   * Whether aggregations and exact-match filters should target {@code <field>.keyword} for this
   * value type. DATE / NUMBER / URN parents are already the typed exact-match field (date, double,
   * or keyword without a normalizer), so the {@code .keyword} suffix must not be appended.
   * STRING/RICH_TEXT parents use a normalizer; {@code .keyword} holds the un-normalized value.
   */
  public static boolean usesKeywordSubfield(@Nonnull LogicalValueType type) {
    return type != LogicalValueType.DATE
        && type != LogicalValueType.NUMBER
        && type != LogicalValueType.URN;
  }

  /**
   * When a filter/facet already uses the versioned ES field path produced by {@link
   * #toElasticsearchFieldName}, recover the logical value type from the trailing type segment. Used
   * when definition lookup cannot run against that path (FQN extraction would be wrong).
   */
  @Nonnull
  public static Optional<LogicalValueType> getLogicalValueTypeFromFieldName(
      @Nonnull String fieldOrFacetName) {
    if (!fieldOrFacetName.startsWith(STRUCTURED_PROPERTY_MAPPING_VERSIONED_FIELD_PREFIX)) {
      return Optional.empty();
    }
    String path = fieldOrFacetName;
    for (String suffix : ES_SUBFIELD_SUFFIXES) {
      if (path.endsWith(suffix)) {
        path = path.substring(0, path.length() - suffix.length());
        break;
      }
    }
    // Inverse of toElasticsearchFieldName: type is always the last '.' segment.
    int lastDot = path.lastIndexOf('.');
    if (lastDot < 0 || lastDot == path.length() - 1) {
      return Optional.empty();
    }
    try {
      return Optional.of(LogicalValueType.valueOf(path.substring(lastDot + 1).toUpperCase()));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /** A root structured-property field, including an analyzed subfield such as {@code .text}. */
  public static boolean isStructuredPropertyField(@Nullable String fieldName) {
    return fieldName != null && fieldName.startsWith(STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX);
  }

  /**
   * Given a structured property input field or facet name, return a valid structured property facet
   * name
   *
   * @param fieldOrFacetName input name
   * @param aspectRetriever aspect retriever
   * @return guaranteed facet name
   */
  public static Optional<String> toStructuredPropertyFacetName(
      @Nullable OperationFingerprint opContext,
      @Nonnull String fieldOrFacetName,
      @Nullable AspectRetriever aspectRetriever) {
    return lookupDefinitionFromFilterOrFacetName(opContext, fieldOrFacetName, aspectRetriever)
        .map(
            urnDefinition -> {
              String base =
                  STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX
                      + StructuredPropertyUtils.toElasticsearchFieldName(
                          urnDefinition.getFirst(), urnDefinition.getSecond());
              return usesKeywordSubfield(getLogicalValueType(urnDefinition.getSecond()))
                  ? base + KEYWORD_SUBFIELD_SUFFIX
                  : base;
            });
  }

  /**
   * Lookup structured property definition given the name used for the field in APIs such as a
   * search filter or aggregation query facet name.
   *
   * @param fieldOrFacetName the field name used in a filter or facet name in an aggregation query
   * @param aspectRetriever method to look up the definition aspect
   * @return the structured property definition if found
   */
  public static Optional<Pair<Urn, StructuredPropertyDefinition>>
      lookupDefinitionFromFilterOrFacetName(
          @Nullable OperationFingerprint opContext,
          @Nonnull String fieldOrFacetName,
          @Nullable AspectRetriever aspectRetriever) {
    if (isStructuredPropertyField(fieldOrFacetName)) {
      // Coming in from the UI this is structuredProperties.<FQN> + any particular specifier for
      // subfield (.keyword etc)
      String fqn = fieldOrFacetToFQN(fieldOrFacetName);

      // FQN Maps directly to URN with urn:li:structuredProperties:FQN
      Urn urn = toURNFromFQN(fqn);

      // Route through the OperationFingerprint-aware overload — tenant-scoped impls partition
      // by opContext; the default delegates to the legacy method when opContext is null.
      Map<Urn, Map<String, Aspect>> result =
          Objects.requireNonNull(aspectRetriever)
              .getLatestAspectObjects(
                  opContext,
                  Collections.singleton(urn),
                  Collections.singleton(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME));
      Optional<Aspect> definition =
          Optional.ofNullable(
              result
                  .getOrDefault(urn, Collections.emptyMap())
                  .getOrDefault(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, null));
      return definition.map(
          definitonAspect ->
              Pair.of(urn, new StructuredPropertyDefinition(definitonAspect.data())));
    }
    return Optional.empty();
  }

  /**
   * Given the structured property definition extract the Elasticsearch field name with nesting and
   * character replacement.
   *
   * <p>Sanitizes fully qualified name for use in an ElasticSearch field name Replaces `.`
   * characters
   *
   * @param definition The structured property definition
   * @return The sanitized version that can be used as a field name
   */
  public static String toElasticsearchFieldName(
      @Nonnull Urn propertyUrn, @Nullable StructuredPropertyDefinition definition) {
    String qualifiedName = definition != null ? definition.getQualifiedName() : propertyUrn.getId();

    if (qualifiedName.contains(" ")) {
      throw new IllegalArgumentException(
          "Fully qualified structured property name cannot contain spaces");
    }
    if (definition != null && definition.getVersion(GetMode.NULL) != null) {
      // includes type suffix
      return String.join(
          ".",
          STRUCTURED_PROPERTY_MAPPING_VERSIONED_FIELD,
          definition.getQualifiedName().replace('.', '_'),
          definition.getVersion(),
          getLogicalValueType(definition).name().toLowerCase());
    } else {
      // un-typed property
      return qualifiedName.replace('.', '_');
    }
  }

  /**
   * A structured-property field mapping entry used to resolve ES field-name collisions across
   * mapping builders with identical, deterministic semantics.
   */
  @Value
  public static class StructuredPropertyFieldMapping {
    @Nonnull String fieldName;
    @Nonnull Urn urn;
    @Nonnull Object mapping;
  }

  /**
   * Resolve duplicate Elasticsearch field names produced by structured properties whose qualified
   * names collapse under {@link #toElasticsearchFieldName}.
   *
   * <ul>
   *   <li>Same mapping value: keep the lexicographically smallest URN and warn.
   *   <li>Different mapping values: omit the field and error-log (do not pick a wrong ES type).
   * </ul>
   *
   * <p>V2 and V3 share the same key-selection and omit-on-conflict rules here. Note this only
   * aligns which field <em>keys</em> survive a collision; V2 and V3 may still emit different
   * mapping <em>payloads</em> for the same logical type (pre-existing), so this alone does not
   * guarantee {@code DelegatingMappingsBuilder} consistency checks pass in dual-index mode.
   */
  @Nonnull
  public static Map<String, Object> resolveStructuredPropertyMappingCollisions(
      @Nonnull Collection<StructuredPropertyFieldMapping> entries) {
    Map<String, List<StructuredPropertyFieldMapping>> byField =
        entries.stream()
            .collect(Collectors.groupingBy(StructuredPropertyFieldMapping::getFieldName));

    Map<String, Object> result = new HashMap<>();
    for (Map.Entry<String, List<StructuredPropertyFieldMapping>> entry : byField.entrySet()) {
      String fieldName = entry.getKey();
      List<StructuredPropertyFieldMapping> group = new ArrayList<>(entry.getValue());
      if (group.size() == 1) {
        result.put(fieldName, group.get(0).getMapping());
        continue;
      }

      group.sort(Comparator.comparing(m -> m.getUrn().toString()));
      Object firstMapping = group.get(0).getMapping();
      boolean allSame = group.stream().allMatch(m -> Objects.equals(m.getMapping(), firstMapping));
      List<Urn> urns =
          group.stream().map(StructuredPropertyFieldMapping::getUrn).collect(Collectors.toList());

      if (allSame) {
        Urn winner = group.get(0).getUrn();
        log.warn(
            "Duplicate structured property Elasticsearch field '{}' from URNs {}. Keeping {}.",
            fieldName,
            urns,
            winner);
        result.put(fieldName, firstMapping);
      } else {
        log.error(
            "Conflicting structured property Elasticsearch field '{}' from URNs {} with different"
                + " mappings. Omitting field to avoid incorrect index mapping.",
            fieldName,
            urns);
      }
    }
    return result;
  }

  /**
   * Return an elasticsearch type from structured property type
   *
   * @param fieldName filter or facet field name - must match actual FQN of structured prop
   * @param aspectRetriever aspect retriever
   * @return elasticsearch type
   */
  public static Set<String> toElasticsearchFieldType(
      @Nullable OperationFingerprint opContext,
      @Nonnull String fieldName,
      @Nullable AspectRetriever aspectRetriever) {
    LogicalValueType logicalValueType =
        lookupDefinitionFromFilterOrFacetName(opContext, fieldName, aspectRetriever)
            .map(definition -> getLogicalValueType(definition.getValue()))
            .orElse(LogicalValueType.STRING);

    switch (logicalValueType) {
      case NUMBER:
        return Collections.singleton("double");
      case DATE:
        return Collections.singleton("long");
      case RICH_TEXT:
        return Collections.singleton("text");
      case UNKNOWN:
      case STRING:
      case URN:
      default:
        return Collections.singleton("keyword");
    }
  }

  public static void validateStructuredPropertyFQN(
      @Nullable OperationFingerprint opContext,
      @Nonnull Collection<String> fullyQualifiedNames,
      @Nonnull AspectRetriever aspectRetriever) {
    Set<Urn> structuredPropertyUrns =
        fullyQualifiedNames.stream()
            .map(StructuredPropertyUtils::toURNFromFQN)
            .collect(Collectors.toSet());
    Set<Urn> removedUrns = getRemovedUrns(opContext, structuredPropertyUrns, aspectRetriever);
    if (!removedUrns.isEmpty()) {
      throw new IllegalArgumentException(
          String.format("Cannot filter on deleted Structured Property %s", removedUrns));
    }
  }

  /**
   * Given a Structured Property fqn, calculate the expected URN
   *
   * @param fqn structured property's fqn
   * @return the expected structured property urn
   */
  public static Urn toURNFromFQN(@Nonnull String fqn) {
    return UrnUtils.getUrn(String.join(":", "urn:li", STRUCTURED_PROPERTY_ENTITY_NAME, fqn));
  }

  public static void validateFilter(
      @Nullable OperationFingerprint opContext,
      @Nullable Filter filter,
      @Nullable AspectRetriever aspectRetriever) {

    if (filter == null) {
      return;
    }

    Set<String> fqns = new HashSet<>();

    if (filter.getCriteria() != null) {
      for (Criterion c : filter.getCriteria()) {
        if (isStructuredPropertyField(c.getField())) {
          String fqn = fieldOrFacetToFQN(c.getField());
          fqns.add(fqn);
        }
      }
    }

    if (filter.getOr() != null) {
      for (ConjunctiveCriterion cc : filter.getOr()) {
        for (Criterion c : cc.getAnd()) {
          if (isStructuredPropertyField(c.getField())) {
            String fqn = fieldOrFacetToFQN(c.getField());
            fqns.add(fqn);
          }
        }
      }
    }

    if (!fqns.isEmpty()) {
      validateStructuredPropertyFQN(opContext, fqns, Objects.requireNonNull(aspectRetriever));
    }
  }

  private static String fieldOrFacetToFQN(String fieldOrFacet) {
    String fqn = fieldOrFacet.substring(STRUCTURED_PROPERTY_MAPPING_FIELD.length() + 1);
    for (String suffix : ES_SUBFIELD_SUFFIXES) {
      fqn = fqn.replace(suffix, "");
    }
    return fqn;
  }

  public static Date toDate(PrimitivePropertyValue value) throws DateTimeParseException {
    return Date.valueOf(value.getString());
  }

  public static boolean isValidDate(PrimitivePropertyValue value) {
    if (value.getString() == null) {
      return false;
    }
    if (value.getString().length() != 10) {
      return false;
    }
    Date date;
    try {
      date = toDate(value);
    } catch (DateTimeParseException e) {
      return false;
    }
    return date.compareTo(MIN_DATE) >= 0 && date.compareTo(MAX_DATE) <= 0;
  }

  private static Set<Urn> getRemovedUrns(
      @Nullable OperationFingerprint opContext,
      Set<Urn> urns,
      @Nonnull AspectRetriever aspectRetriever) {
    return aspectRetriever
        .getLatestAspectObjects(opContext, urns, ImmutableSet.of(STATUS_ASPECT_NAME))
        .entrySet()
        .stream()
        .filter(
            entry ->
                entry.getValue().containsKey(STATUS_ASPECT_NAME)
                    && new Status(entry.getValue().get(STATUS_ASPECT_NAME).data()).isRemoved())
        .map(Map.Entry::getKey)
        .collect(Collectors.toSet());
  }

  /**
   * Returns property URNs with no {@code propertyDefinition} in a pre-fetched aspect map (entity
   * absent or definition aspect missing). Prefer this when definitions were already loaded in the
   * same request — avoids a second {@code entityExists} / {@code getLatestAspectObjects}
   * round-trip.
   */
  @Nonnull
  public static Set<Urn> getMissingPropertyDefinitionUrns(
      @Nonnull Set<Urn> propertyUrns, @Nonnull Map<Urn, Map<String, Aspect>> propertyAspects) {
    if (propertyUrns.isEmpty()) {
      return Collections.emptySet();
    }
    return propertyUrns.stream()
        .filter(
            propertyUrn ->
                !propertyAspects
                    .getOrDefault(propertyUrn, Collections.emptyMap())
                    .containsKey(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME))
        .collect(Collectors.toSet());
  }

  /**
   * Returns property URNs whose structured property entity does not exist (hard-deleted) or has no
   * {@code propertyDefinition} aspect.
   */
  @Nonnull
  public static Set<Urn> getMissingPropertyDefinitionUrns(
      @Nonnull OperationFingerprint opContext,
      @Nonnull Set<Urn> propertyUrns,
      @Nonnull AspectRetriever aspectRetriever) {
    if (propertyUrns.isEmpty()) {
      return Collections.emptySet();
    }

    final Map<Urn, Boolean> existsMap = aspectRetriever.entityExists(opContext, propertyUrns);
    final Set<Urn> existing =
        propertyUrns.stream()
            .filter(urn -> Boolean.TRUE.equals(existsMap.get(urn)))
            .collect(Collectors.toSet());

    final Map<Urn, Map<String, Aspect>> definitionAspects =
        existing.isEmpty()
            ? Collections.emptyMap()
            : aspectRetriever.getLatestAspectObjects(
                opContext, existing, ImmutableSet.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME));

    return getMissingPropertyDefinitionUrns(propertyUrns, definitionAspects);
  }

  /**
   * Removes assignments whose property definition is missing from a pre-fetched aspect map. Prefer
   * this when definitions were already loaded in the same request.
   */
  @Nonnull
  public static Pair<StructuredProperties, Set<Urn>> filterMissingPropertyDefinitions(
      @Nonnull StructuredProperties structuredProperties,
      @Nonnull Map<Urn, Map<String, Aspect>> propertyAspects) {
    if (!structuredProperties.hasProperties() || structuredProperties.getProperties().isEmpty()) {
      return Pair.of(structuredProperties, Collections.emptySet());
    }

    final Set<Urn> missingPropertyUrns =
        getMissingPropertyDefinitionUrns(
            structuredProperties.getProperties().stream()
                .map(StructuredPropertyValueAssignment::getPropertyUrn)
                .collect(Collectors.toSet()),
            propertyAspects);

    if (missingPropertyUrns.isEmpty()) {
      return Pair.of(structuredProperties, Collections.emptySet());
    }

    final Pair<StructuredPropertyValueAssignmentArray, Boolean> filtered =
        filterValueAssignment(structuredProperties.getProperties(), missingPropertyUrns);
    return Pair.of(structuredProperties.setProperties(filtered.getFirst()), missingPropertyUrns);
  }

  /**
   * Removes assignments whose property definition is missing. Returns the filtered aspect and the
   * dropped property URNs. Fetches definitions via {@code aspectRetriever}; callers that already
   * hold a definition map should use {@link #filterMissingPropertyDefinitions(StructuredProperties,
   * Map)} instead.
   */
  @Nonnull
  public static Pair<StructuredProperties, Set<Urn>> filterMissingPropertyDefinitions(
      @Nonnull OperationFingerprint opContext,
      @Nonnull StructuredProperties structuredProperties,
      @Nonnull AspectRetriever aspectRetriever) {
    if (!structuredProperties.hasProperties() || structuredProperties.getProperties().isEmpty()) {
      return Pair.of(structuredProperties, Collections.emptySet());
    }

    final Set<Urn> missingPropertyUrns =
        getMissingPropertyDefinitionUrns(
            opContext,
            structuredProperties.getProperties().stream()
                .map(StructuredPropertyValueAssignment::getPropertyUrn)
                .collect(Collectors.toSet()),
            aspectRetriever);

    if (missingPropertyUrns.isEmpty()) {
      return Pair.of(structuredProperties, Collections.emptySet());
    }

    final Pair<StructuredPropertyValueAssignmentArray, Boolean> filtered =
        filterValueAssignment(structuredProperties.getProperties(), missingPropertyUrns);
    return Pair.of(structuredProperties.setProperties(filtered.getFirst()), missingPropertyUrns);
  }

  /**
   * Given a collection of structured properties, return the structured properties with soft deleted
   * assignments removed
   *
   * @param properties collection of structured properties
   * @param aspectRetriever typically entity service or entity client + entity registry
   * @return structured properties object without value assignments for deleted structured
   *     properties and whether values were filtered
   */
  public static Map<Urn, Boolean> filterSoftDelete(
      @Nullable OperationFingerprint opContext,
      Map<Urn, StructuredProperties> properties,
      AspectRetriever aspectRetriever) {
    final Set<Urn> structuredPropertiesUrns =
        properties.values().stream()
            .flatMap(structuredProperties -> structuredProperties.getProperties().stream())
            .map(StructuredPropertyValueAssignment::getPropertyUrn)
            .collect(Collectors.toSet());

    final Set<Urn> removedUrns =
        getRemovedUrns(opContext, structuredPropertiesUrns, aspectRetriever);

    return properties.entrySet().stream()
        .map(
            entry ->
                Pair.of(
                    entry.getKey(), filterSoftDelete(entry.getValue(), removedUrns).getSecond()))
        .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
  }

  private static Pair<StructuredProperties, Boolean> filterSoftDelete(
      StructuredProperties structuredProperties, Set<Urn> softDeletedPropertyUrns) {

    Pair<StructuredPropertyValueAssignmentArray, Boolean> filtered =
        filterValueAssignment(structuredProperties.getProperties(), softDeletedPropertyUrns);

    if (filtered.getSecond()) {
      return Pair.of(structuredProperties.setProperties(filtered.getFirst()), true);
    } else {
      return Pair.of(structuredProperties, false);
    }
  }

  private static Pair<StructuredPropertyValueAssignmentArray, Boolean> filterValueAssignment(
      StructuredPropertyValueAssignmentArray in, Set<Urn> softDeletedPropertyUrns) {
    if (in.stream().noneMatch(p -> softDeletedPropertyUrns.contains(p.getPropertyUrn()))) {
      return Pair.of(in, false);
    } else {
      return Pair.of(
          new StructuredPropertyValueAssignmentArray(
              in.stream()
                  .filter(
                      assignment -> !softDeletedPropertyUrns.contains(assignment.getPropertyUrn()))
                  .collect(Collectors.toSet())),
          true);
    }
  }

  /*
   * We accept both ID and qualifiedName as inputs when creating a structured property. However,
   * these two fields should ALWAYS be the same. If they don't provide either, use a UUID for both.
   * If they provide both, ensure they are the same otherwise throw. Otherwise, use what is provided.
   */
  public static String getPropertyId(
      @Nullable final String inputId, @Nullable final String inputQualifiedName) {
    if (inputId != null && inputQualifiedName != null && !inputId.equals(inputQualifiedName)) {
      throw new IllegalArgumentException(
          "Qualified name and the ID of a structured property must match");
    }

    String id = UUID.randomUUID().toString();

    if (inputQualifiedName != null) {
      id = inputQualifiedName;
    } else if (inputId != null) {
      id = inputId;
    }

    return id;
  }

  /*
   * Ensure that a structured property settings aspect is valid by ensuring that if isHidden is true,
   * the other fields concerning display locations are false;
   */
  public static boolean validatePropertySettings(
      StructuredPropertySettings settings, boolean shouldThrow) {
    if (settings.isIsHidden()) {
      if (settings.isShowInSearchFilters()
          || settings.isShowInAssetSummary()
          || settings.isShowAsAssetBadge()
          || settings.isShowInColumnsTable()) {
        if (shouldThrow) {
          throw new IllegalArgumentException(INVALID_SETTINGS_MESSAGE);
        } else {
          return false;
        }
      }
    }
    return true;
  }

  /** The attribution source of values set in the UI. */
  public static final Urn UI_SOURCE_URN = UrnUtils.getUrn("urn:li:dataHubAction:__datahub_ui");

  private static final String PROPAGATED_KEY = "propagated";
  private static final String PROPAGATION_DEPTH_KEY = "propagation_depth";

  /**
   * Every value each attribution source assigned to the property of {@code entry}, one item per
   * value: its {@code allAttributedValues}, or for an entry written without them, one item per
   * value carrying its attribution when that has a source. Returns copies, so callers may change
   * them.
   */
  @Nonnull
  public static List<AttributedPropertyValue> getAllAttributedValues(
      @Nullable StructuredPropertyValueAssignment entry) {
    final List<AttributedPropertyValue> result = new ArrayList<>();
    if (entry == null) {
      return result;
    }
    if (entry.hasAllAttributedValues()) {
      entry.getAllAttributedValues().forEach(item -> result.add(copy(item)));
      return result;
    }
    final MetadataAttribution attribution =
        entry.hasAttribution() && entry.getAttribution().hasSource()
            ? entry.getAttribution()
            : null;
    for (PrimitivePropertyValue value : new LinkedHashSet<>(entry.getValues())) {
      final AttributedPropertyValue implied = new AttributedPropertyValue().setValue(value);
      if (attribution != null) {
        implied.setAttribution(copy(attribution));
      }
      result.add(implied);
    }
    return result;
  }

  /** The attribution source of {@code item}, or null when it has none. */
  @Nullable
  public static Urn getSource(@Nonnull AttributedPropertyValue item) {
    return item.hasAttribution() ? item.getAttribution().getSource() : null;
  }

  /** Whether {@code item} is the value {@code value} assigned by {@code source}. */
  public static boolean isItem(
      @Nonnull AttributedPropertyValue item,
      @Nullable Urn source,
      @Nonnull PrimitivePropertyValue value) {
    return Objects.equals(source, getSource(item)) && value.equals(item.getValue());
  }

  public static boolean isPropagated(@Nullable MetadataAttribution attribution) {
    if (attribution == null || !attribution.hasSourceDetail()) {
      return false;
    }
    final String propagated = attribution.getSourceDetail().get(PROPAGATED_KEY);
    return propagated != null && propagated.equalsIgnoreCase("true");
  }

  /**
   * What a patch path calls {@code value}, a string or a number, among the values of one source:
   * the string itself, or the number in plain decimal form without trailing zeros. The Python SDK
   * writes the same form.
   */
  @Nonnull
  public static String getValueKey(@Nonnull Object value) {
    return value instanceof Number number
        ? new BigDecimal(Double.toString(number.doubleValue())).stripTrailingZeros().toPlainString()
        : value.toString();
  }

  /**
   * Orders {@code items} by precedence: values set in the UI first, then others that were not
   * propagated, with or without a source, then propagated ones, those that came through the fewest
   * hops first; within each, the given order is kept.
   */
  @Nonnull
  public static List<AttributedPropertyValue> sortByPrecedence(
      @Nonnull Collection<AttributedPropertyValue> items) {
    final List<AttributedPropertyValue> sorted = new ArrayList<>(items);
    sorted.sort(
        Comparator.comparingInt(StructuredPropertyUtils::precedenceRank)
            .thenComparingInt(StructuredPropertyUtils::propagationDepth));
    return sorted;
  }

  private static int precedenceRank(@Nonnull AttributedPropertyValue item) {
    if (UI_SOURCE_URN.equals(getSource(item))) {
      return 1;
    }
    return isPropagated(item.getAttribution()) ? 3 : 2;
  }

  /** The hops a propagated value came through, or 0 for others. Unreadable depths sort last. */
  private static int propagationDepth(@Nonnull AttributedPropertyValue item) {
    if (!isPropagated(item.getAttribution())) {
      return 0;
    }
    final String depth = item.getAttribution().getSourceDetail().get(PROPAGATION_DEPTH_KEY);
    try {
      return depth == null ? Integer.MAX_VALUE : Integer.parseInt(depth.trim());
    } catch (NumberFormatException e) {
      return Integer.MAX_VALUE;
    }
  }

  public static long attributionTime(@Nonnull AttributedPropertyValue item) {
    return item.hasAttribution() ? item.getAttribution().getTime() : 0L;
  }

  public static boolean isMultiValued(@Nonnull StructuredPropertyDefinition definition) {
    return PropertyCardinality.MULTIPLE.equals(definition.getCardinality());
  }

  /**
   * The values that apply, given every value each source assigned: for a multi-valued property, all
   * of them; for a single-valued one, the value that takes precedence.
   */
  @Nonnull
  public static PrimitivePropertyValueArray getAppliedValues(
      @Nonnull Collection<AttributedPropertyValue> items, boolean multiValued) {
    final Set<PrimitivePropertyValue> applied = new LinkedHashSet<>();
    for (AttributedPropertyValue item : sortByPrecedence(items)) {
      applied.add(item.getValue());
      if (!multiValued) {
        break;
      }
    }
    return new PrimitivePropertyValueArray(new ArrayList<>(applied));
  }

  /** Whether two lists hold the same values with the same attribution, ignoring order. */
  public static boolean sameAttributedValues(
      @Nonnull Collection<AttributedPropertyValue> left,
      @Nonnull Collection<AttributedPropertyValue> right) {
    return itemKeys(left).equals(itemKeys(right));
  }

  /**
   * Moves the items not in {@code previous} to the front, so that the latest write wins among
   * equally ranked sources without comparing times that clients set.
   */
  @Nonnull
  public static List<AttributedPropertyValue> newItemsFirst(
      @Nonnull Collection<AttributedPropertyValue> items,
      @Nonnull Collection<AttributedPropertyValue> previous) {
    final Set<Pair<PrimitivePropertyValue, AttributionKey>> previousKeys = itemKeys(previous);
    final List<AttributedPropertyValue> sorted = new ArrayList<>(items);
    sorted.sort(Comparator.comparing(item -> previousKeys.containsAll(itemKeys(List.of(item)))));
    return sorted;
  }

  /** Whether {@code items} has {@code item}, with the same value and attribution. */
  public static boolean containsItem(
      @Nonnull Collection<AttributedPropertyValue> items, @Nonnull AttributedPropertyValue item) {
    return itemKeys(items).containsAll(itemKeys(List.of(item)));
  }

  private static Set<Pair<PrimitivePropertyValue, AttributionKey>> itemKeys(
      @Nonnull Collection<AttributedPropertyValue> items) {
    final Set<Pair<PrimitivePropertyValue, AttributionKey>> keys = new HashSet<>();
    for (AttributedPropertyValue item : items) {
      keys.add(
          Pair.of(
              item.getValue(),
              attributionKey(item.hasAttribution() ? item.getAttribution() : null)));
    }
    return keys;
  }

  /** Whether two attributions are the same, reading an absent sourceDetail as empty. */
  public static boolean sameAttribution(
      @Nullable MetadataAttribution left, @Nullable MetadataAttribution right) {
    return Objects.equals(attributionKey(left), attributionKey(right));
  }

  @Nullable
  private static AttributionKey attributionKey(@Nullable MetadataAttribution attribution) {
    if (attribution == null) {
      return null;
    }
    return new AttributionKey(
        attribution.getSource(),
        attribution.getActor(),
        attribution.getTime(),
        attribution.hasSourceDetail() ? new HashMap<>(attribution.getSourceDetail()) : Map.of());
  }

  private record AttributionKey(
      @Nullable Urn source, Urn actor, Long time, Map<String, String> sourceDetail) {}

  @Nonnull
  public static AttributedPropertyValue copy(@Nonnull AttributedPropertyValue item) {
    try {
      return item.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  @Nonnull
  public static MetadataAttribution copy(@Nonnull MetadataAttribution attribution) {
    try {
      return attribution.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }
}

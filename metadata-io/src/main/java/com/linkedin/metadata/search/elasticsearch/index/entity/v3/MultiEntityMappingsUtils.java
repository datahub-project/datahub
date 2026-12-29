package com.linkedin.metadata.search.elasticsearch.index.entity.v3;

import static com.linkedin.metadata.search.utils.ESUtils.ALIAS_FIELD_TYPE;
import static com.linkedin.metadata.search.utils.ESUtils.PATH;
import static com.linkedin.metadata.search.utils.ESUtils.TYPE;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.annotation.SearchableAnnotation.FieldType;
import com.linkedin.metadata.models.annotation.v3.FieldMapping;
import com.linkedin.metadata.search.elasticsearch.index.BaseConfigurationLoader;
import com.linkedin.metadata.search.utils.ESUtils;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Utility class for common mapping operations used across different mapping builders. This
 * consolidates shared functionality to avoid code duplication.
 */
@Slf4j
public class MultiEntityMappingsUtils {

  private MultiEntityMappingsUtils() {
    // Utility class - prevent instantiation
  }

  /**
   * Creates an alias mapping for _entityName that points to the root field {@code name}. This
   * consolidates the _entityName handling logic used in multiple places.
   *
   * @return Map containing the alias mapping for _entityName
   */
  public static Map<String, Object> createEntityNameAliasMapping() {
    Map<String, Object> aliasMapping = new HashMap<>();
    aliasMapping.put(TYPE, ALIAS_FIELD_TYPE);
    aliasMapping.put(PATH, V3SearchFields.path(V3SearchFields.ENTITY_NAME));
    return aliasMapping;
  }

  /**
   * Checks if a field name or alias is _entityName.
   *
   * @param fieldName the field name or alias to check
   * @return true if the field name is _entityName
   */
  public static boolean isEntityNameField(String fieldName) {
    return "_entityName".equals(fieldName);
  }

  /**
   * Creates an alias mapping for _qualifiedName that points to the root field {@code
   * qualifiedName}. This consolidates the _qualifiedName handling logic used in multiple places.
   *
   * @return Map containing the alias mapping for _qualifiedName
   */
  public static Map<String, Object> createQualifiedNameAliasMapping() {
    Map<String, Object> aliasMapping = new HashMap<>();
    aliasMapping.put(TYPE, ALIAS_FIELD_TYPE);
    aliasMapping.put(PATH, V3SearchFields.path(V3SearchFields.QUALIFIED_NAME));
    return aliasMapping;
  }

  /**
   * Checks if a field name or alias is _qualifiedName.
   *
   * @param fieldName the field name or alias to check
   * @return true if the field name is _qualifiedName
   */
  public static boolean isQualifiedNameField(String fieldName) {
    return "_qualifiedName".equals(fieldName);
  }

  /**
   * Creates a generic alias mapping that points to a specified path.
   *
   * @param targetPath the path the alias should point to
   * @return Map containing the alias mapping
   */
  public static Map<String, Object> createAliasMapping(String targetPath) {
    Map<String, Object> aliasMapping = new HashMap<>();
    aliasMapping.put(TYPE, ALIAS_FIELD_TYPE);
    aliasMapping.put(PATH, targetPath);
    return aliasMapping;
  }

  /**
   * Checks if a field has copy_to destinations.
   *
   * @param searchableFieldSpec the field specification to check
   * @return true if the field has other copy_to destinations
   */
  public static boolean hasOtherCopyToDestinations(SearchableFieldSpec searchableFieldSpec) {
    com.linkedin.metadata.models.annotation.SearchableAnnotation annotation =
        searchableFieldSpec.getSearchableAnnotation().resolvedForV3();
    if (!annotation.isV3Searchable()) {
      return false;
    }

    // Check for searchLabel
    if (annotation.getSearchLabel().isPresent()
        && annotation.getSearchLabel().get() != null
        && !annotation.getSearchLabel().get().isEmpty()) {
      return true;
    }

    // Check for entityFieldName
    if (annotation.getEntityFieldName().isPresent()
        && annotation.getEntityFieldName().get() != null
        && !annotation.getEntityFieldName().get().isEmpty()) {
      return true;
    }

    return false;
  }

  /**
   * Checks if a field has aliases that would require it to remain indexed.
   *
   * @param searchableFieldSpec the field specification to check
   * @return true if the field has aliases
   */
  public static boolean hasFieldAliases(SearchableFieldSpec searchableFieldSpec) {
    com.linkedin.metadata.models.annotation.SearchableAnnotation annotation =
        searchableFieldSpec.getSearchableAnnotation();

    // Check for fieldNameAliases
    if (annotation.getFieldNameAliases() != null && !annotation.getFieldNameAliases().isEmpty()) {
      return true;
    }

    return false;
  }

  /**
   * Finds the field type for a given field name and aspect name across entity specs.
   *
   * @param entitySpecs all entity specs
   * @param fieldName the field name to find
   * @param aspectName the aspect name to search in
   * @return the field type, or KEYWORD as default
   */
  public static FieldType findFieldTypeForFieldName(
      @Nonnull Collection<EntitySpec> entitySpecs,
      @Nonnull String fieldName,
      @Nonnull String aspectName) {

    for (EntitySpec entitySpec : entitySpecs) {
      for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
        if (aspectName.equals(aspectSpec.getName())) {
          for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
            if (fieldName.equals(fieldSpec.getSearchableAnnotation().getFieldName())) {
              return fieldSpec.getSearchableAnnotation().getFieldType();
            }
          }
        }
      }
    }

    log.warn(
        "Could not find field type for field '{}' in aspect '{}', defaulting to KEYWORD",
        fieldName,
        aspectName);
    return FieldType.KEYWORD;
  }

  /**
   * Checks if any of the fields with the given field name across all paths have eagerGlobalOrdinals
   * set to true.
   *
   * @param entitySpecs collection of entity specs to search
   * @param fieldName the field name to check
   * @param allPaths set of all paths for the field name
   * @return true if any field has eagerGlobalOrdinals set to true
   */
  public static boolean hasEagerGlobalOrdinals(
      @Nonnull Collection<EntitySpec> entitySpecs,
      @Nonnull String fieldName,
      @Nonnull java.util.Set<String> allPaths) {

    for (String path : allPaths) {
      String[] pathParts = path.split("\\.");
      if (pathParts.length >= 2) {
        String aspectName = pathParts[1];

        // Find the entity spec that contains this aspect
        for (EntitySpec entitySpec : entitySpecs) {
          AspectSpec aspectSpec = entitySpec.getAspectSpec(aspectName);
          if (aspectSpec != null) {
            // Check if any searchable field in this aspect has the field name and
            // eagerGlobalOrdinals set
            for (SearchableFieldSpec searchableFieldSpec : aspectSpec.getSearchableFieldSpecs()) {
              if (fieldName.equals(searchableFieldSpec.getSearchableAnnotation().getFieldName())) {
                if (searchableFieldSpec
                    .getSearchableAnnotation()
                    .getEagerGlobalOrdinals()
                    .orElse(false)) {
                  return true;
                }
              }
            }
          }
        }
      }
    }

    return false;
  }

  /**
   * Loads mapping configuration from a resource file.
   *
   * @param resourcePath the path to the resource file
   * @return Map containing the mapping configuration
   * @throws IOException if the resource cannot be read
   */
  public static Map<String, Object> loadMappingConfigurationFromResource(String resourcePath)
      throws IOException {
    Map<String, Object> config =
        BaseConfigurationLoader.loadConfigurationFromResource(resourcePath);
    return BaseConfigurationLoader.extractMappingsSection(config, resourcePath);
  }

  /**
   * Merges mapping configuration with existing mappings. This allows the configuration to override
   * or extend existing mappings.
   *
   * @param existingMappings existing mappings to merge with
   * @param configMappings configuration mappings to merge
   * @return merged mappings
   */
  public static Map<String, Object> mergeMappings(
      Map<String, Object> existingMappings, Map<String, Object> configMappings) {
    if (existingMappings == null) {
      return configMappings != null ? new HashMap<>(configMappings) : new HashMap<>();
    }

    if (configMappings == null) {
      return new HashMap<>(existingMappings);
    }

    Map<String, Object> mergedMappings = new HashMap<>(existingMappings);

    // Merge dynamic templates
    if (configMappings.containsKey("dynamic_templates")) {
      Object dynamicTemplates = configMappings.get("dynamic_templates");
      // The YAML structure is already correct for OpenSearch, so we can use it directly
      mergedMappings.put("dynamic_templates", dynamicTemplates);
    }

    // Merge dynamic setting
    if (configMappings.containsKey("dynamic")) {
      mergedMappings.put("dynamic", configMappings.get("dynamic"));
    }

    // Merge properties
    if (configMappings.containsKey("properties")) {
      @SuppressWarnings("unchecked")
      Map<String, Object> existingProperties =
          (Map<String, Object>) existingMappings.get("properties");
      @SuppressWarnings("unchecked")
      Map<String, Object> configProperties = (Map<String, Object>) configMappings.get("properties");

      if (existingProperties != null && configProperties != null) {
        Map<String, Object> mergedProperties = new HashMap<>(existingProperties);

        // _aspects and structuredProperties are assembled independently per entity and must retain
        // every child across a multi-entity search group. structuredProperties in particular is now
        // mapped dynamic:false, so a field left unmerged here would be dropped from _source rather
        // than dynamic-mapped — silently removing another entity's structured properties from
        // search. Deep-merge their child properties instead of overwriting.
        for (String mergedContainer : List.of("_aspects", "structuredProperties")) {
          if (!configProperties.containsKey(mergedContainer)) {
            continue;
          }
          if (!existingProperties.containsKey(mergedContainer)) {
            mergedProperties.put(mergedContainer, configProperties.get(mergedContainer));
            continue;
          }
          Object existingContainerValue = existingProperties.get(mergedContainer);
          Object configContainerValue = configProperties.get(mergedContainer);
          if (!(existingContainerValue instanceof Map) || !(configContainerValue instanceof Map)) {
            mergedProperties.put(mergedContainer, configContainerValue);
            continue;
          }
          @SuppressWarnings("unchecked")
          Map<String, Object> existingContainer = (Map<String, Object>) existingContainerValue;
          @SuppressWarnings("unchecked")
          Map<String, Object> configContainer = (Map<String, Object>) configContainerValue;
          Map<String, Object> mergedContainerValue = new HashMap<>(existingContainer);
          mergedContainerValue.putAll(configContainer);

          Object existingChildProperties = existingContainer.get("properties");
          Object configChildProperties = configContainer.get("properties");
          if (existingChildProperties instanceof Map && configChildProperties instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> existingContainerProperties =
                (Map<String, Object>) existingChildProperties;
            @SuppressWarnings("unchecked")
            Map<String, Object> configContainerProperties =
                (Map<String, Object>) configChildProperties;

            Map<String, Object> mergedContainerProperties =
                new HashMap<>(existingContainerProperties);
            mergedContainerProperties.putAll(configContainerProperties);
            mergedContainerValue.put("properties", mergedContainerProperties);
          }
          mergedProperties.put(mergedContainer, mergedContainerValue);
        }

        // Merge all other properties normally
        for (Map.Entry<String, Object> entry : configProperties.entrySet()) {
          if (!"_aspects".equals(entry.getKey())
              && !"structuredProperties".equals(entry.getKey())) {
            mergedProperties.put(entry.getKey(), entry.getValue());
          }
        }

        mergedMappings.put("properties", mergedProperties);
      } else if (configProperties != null) {
        mergedMappings.put("properties", configProperties);
      }
    }

    return mergedMappings;
  }

  /**
   * Gets the Elasticsearch type for a field based on its SearchableAnnotation.
   *
   * @param fieldSpec the field specification
   * @return the Elasticsearch type
   */
  public static String getElasticsearchTypeForField(SearchableFieldSpec fieldSpec) {
    com.linkedin.metadata.models.annotation.SearchableAnnotation annotation =
        fieldSpec.getSearchableAnnotation();
    FieldType fieldType = annotation.getFieldType();

    return FieldTypeMapper.getElasticsearchTypeForFieldType(fieldType);
  }

  /**
   * Builds the shared search fields. A model label is one resolved root plus the union of its
   * contributors' subfields. {@code other} and {@code structuredProperties} are built-in
   * destinations and keep a fixed mapping. The caller places these fields at the document root.
   *
   * @param entitySpecs collection of entity specs to analyze
   * @param mappings existing mappings to analyze for copy_to destinations
   * @param partialNgramConfig engine-specific shape of a declared partial ngram subfield
   * @return Map whose properties are the shared root fields
   */
  public static Map<String, Object> buildSearchSection(
      Collection<EntitySpec> entitySpecs,
      Map<String, Object> mappings,
      Map<String, String> partialNgramConfig) {
    Map<String, List<List<FieldMapping>>> byLabel = new HashMap<>();
    Map<String, SearchableFieldSpec> representative = new HashMap<>();

    for (EntitySpec entitySpec : entitySpecs) {
      for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
        for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
          SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation().resolvedForV3();
          if (!annotation.isV3Searchable()) {
            continue;
          }
          addLabelContributor(
              byLabel, representative, annotation.indexedFieldName(), fieldSpec, entitySpecs);
          addLabelContributor(
              byLabel, representative, annotation.getEntityFieldName(), fieldSpec, entitySpecs);
          addLabelContributor(
              byLabel,
              representative,
              V3SearchFields.fieldPathLeafDestination(annotation),
              fieldSpec,
              entitySpecs);
        }
      }
    }

    Map<String, Object> searchProperties = new HashMap<>();
    for (Map.Entry<String, List<List<FieldMapping>>> entry : byLabel.entrySet()) {
      String fieldName = entry.getKey();
      if (isBuiltinDestination(fieldName)) {
        continue;
      }
      searchProperties.put(
          fieldName,
          V3SearchFields.isParsedKeywordLabel(fieldName, entitySpecs)
              ? V3SearchFields.parsedUrnRootMapping(
                  V3SearchFields.urnRootHasAnalyzers(fieldName, entitySpecs))
              : FieldTypeMapper.composeLabelMapping(
                  FieldMapping.union(fieldName, entry.getValue()),
                  representative.get(fieldName),
                  partialNgramConfig));
      if (V3SearchFields.isParsedKeywordLabel(fieldName, entitySpecs)
          || V3SearchFields.labelKeepsFullUrn(fieldName, entitySpecs)) {
        searchProperties.put(
            V3SearchFields.fullUrnField(fieldName), V3SearchFields.fullUrnRootMapping());
      }
    }

    Set<String> copyToDestinations = rootCopyToSearchFields(mappings);
    if (copyToDestinations.contains(V3SearchFields.OTHER) || !entitySpecs.isEmpty()) {
      searchProperties.put(
          V3SearchFields.OTHER, V3SearchFields.mapping(V3SearchFields.OTHER, true));
    }
    if (V3SearchFields.isFed(entitySpecs, V3SearchFields.ENTITY_NAME)) {
      searchProperties.putIfAbsent(
          V3SearchFields.ENTITY_NAME,
          new HashMap<>(FieldTypeMapper.getMappingsForKeywordWithIgnoreAbove()));
    }
    for (String destination : copyToDestinations) {
      searchProperties.putIfAbsent(
          destination, new HashMap<>(FieldTypeMapper.getMappingsForKeywordWithIgnoreAbove()));
    }

    Map<String, Object> searchSection = new HashMap<>();
    searchSection.put("dynamic", true);
    searchSection.put("properties", searchProperties);
    return searchSection;
  }

  private static void addLabelContributor(
      Map<String, List<List<FieldMapping>>> byLabel,
      Map<String, SearchableFieldSpec> representative,
      Optional<String> label,
      SearchableFieldSpec fieldSpec,
      Collection<EntitySpec> entitySpecs) {
    label
        .filter(name -> name != null && !name.isEmpty())
        .ifPresent(
            name -> {
              byLabel
                  .computeIfAbsent(name, key -> new ArrayList<>())
                  .add(V3SearchFields.labelMappings(fieldSpec));
              representative.putIfAbsent(name, fieldSpec);
            });
  }

  private static boolean isBuiltinDestination(String fieldName) {
    return V3SearchFields.OTHER.equals(fieldName);
  }

  /** Names of the shared root fields that other fields copy into. */
  @SuppressWarnings("unchecked")
  private static Set<String> rootCopyToSearchFields(Map<String, Object> mappings) {
    Set<String> destinations = new HashSet<>();
    if (!(mappings.get("properties") instanceof Map<?, ?> properties)) {
      return destinations;
    }
    String prefix = "_search.";
    for (Object mapping : properties.values()) {
      if (!(mapping instanceof Map<?, ?> fieldMapping)) {
        continue;
      }
      // copy_to takes one field name or a list of them
      final Object copyTo = fieldMapping.get(ESUtils.COPY_TO);
      final Collection<?> copyToFields =
          copyTo instanceof Collection<?> list
              ? list
              : copyTo == null ? List.of() : List.of(copyTo);
      copyToFields.stream()
          .map(String::valueOf)
          .map(
              destination ->
                  destination.startsWith(prefix)
                      ? destination.substring(prefix.length())
                      : destination)
          .filter(destination -> !destination.isEmpty() && !destination.startsWith("_"))
          .forEach(destinations::add);
    }
    return destinations;
  }
}

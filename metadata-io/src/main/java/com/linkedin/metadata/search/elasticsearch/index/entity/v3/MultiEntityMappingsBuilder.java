package com.linkedin.metadata.search.elasticsearch.index.entity.v3;

import static com.linkedin.metadata.Constants.BUSINESS_ATTRIBUTE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD;
import static com.linkedin.metadata.models.StructuredPropertyUtils.getEntityTypeId;
import static com.linkedin.metadata.models.StructuredPropertyUtils.getLogicalValueType;
import static com.linkedin.metadata.models.StructuredPropertyUtils.toElasticsearchFieldName;
import static com.linkedin.metadata.models.annotation.SearchableAnnotation.OBJECT_FIELD_TYPES;
import static com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2LegacySettingsBuilder.NORMALIZER;
import static com.linkedin.metadata.search.utils.ESUtils.COPY_TO;
import static com.linkedin.metadata.search.utils.ESUtils.FIELDS;
import static com.linkedin.metadata.search.utils.ESUtils.KEYWORD_FIELD_TYPE;
import static com.linkedin.metadata.search.utils.ESUtils.PROPERTIES;
import static com.linkedin.metadata.search.utils.ESUtils.TYPE;

import com.google.common.collect.ImmutableMap;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.FieldSpecUtils;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.SearchableRefFieldSpec;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.annotation.SearchableAnnotation.FieldType;
import com.linkedin.metadata.models.annotation.SearchableRefAnnotation;
import com.linkedin.metadata.models.annotation.v3.FieldMapping;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.SemanticEmbeddingFieldConfigBuilder;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Builder for Elasticsearch mappings that supports multiple entities in a unified index structure.
 * This class implements the v3 search architecture where entities are grouped by search groups and
 * share common index mappings.
 *
 * <p>The MultiEntityMappingsBuilder creates mappings with the following structure:
 *
 * <ul>
 *   <li>Aspect-based field organization under {@code _aspects} object
 *   <li>Real root-level projected fields for the V2.5-compatible search surface
 *   <li>Root-level projected fields own copy_to into the shared root labels
 *   <li>Structured properties support under {@code structuredProperties} field
 *   <li>Search label organization at the document root
 * </ul>
 *
 * <p>Key features:
 *
 * <ul>
 *   <li>Conflict resolution for fields appearing in multiple aspects
 *   <li>Type conflict resolution using configurable strategies
 *   <li>Support for field name aliases
 *   <li>Dynamic structured properties handling
 *   <li>Search label organization
 *   <li>Eager global ordinals optimization
 * </ul>
 *
 * <p>Example mapping structure:
 *
 * <pre>{@code
 * {
 *   "properties": {
 *     "_aspects": {
 *       "properties": {
 *         "ownership": {
 *           "properties": {
 *             "owners": { "type": "keyword" }
 *           }
 *         }
 *       }
 *     },
 *     "owners": { "type": "keyword" },
 *     "name": { "type": "keyword" }
 *   }
 * }
 * }</pre>
 *
 * @see MappingsBuilder
 * @see EntityIndexConfiguration
 * @see ConflictResolver
 * @see AspectMappingBuilder
 * @see StructuredPropertyMappingBuilder
 */
@Slf4j
public class MultiEntityMappingsBuilder implements MappingsBuilder {
  static final String PRIMARY_SEARCH_GROUP = "primary";

  /** Configuration for entity indexing behavior and v3 search settings. */
  private final EntityIndexConfiguration entityIndexConfiguration;

  /** Base mapping configuration loaded from external resource if specified. */
  @Nullable private final Map<String, Object> mappingBaseConfiguration;

  private final int keywordMaxLength;

  /** Semantic model configuration used only for creation-time vector-capable DDL. */
  @Nullable private final SemanticSearchConfiguration semanticSearchConfiguration;

  /** Search engine shim used to choose the correct vector field type for the target engine. */
  @Nullable private final SearchClientShim<?> searchClientShim;

  /** Engine-specific shape of a declared partial ngram subfield. */
  @Nonnull private final Map<String, String> partialNgramConfig;

  @Nonnull private final List<V3MappingContributor> mappingContributors;

  /**
   * When false (default), {@code @SearchableRef} fields targeting {@code businessAttribute} are
   * mapped as keyword URNs rather than expanded objects, matching {@link
   * com.linkedin.metadata.search.transformer.SearchDocumentTransformer}.
   */
  private final boolean businessAttributeExpansionEnabled;

  /**
   * Constructs a new MultiEntityMappingsBuilder with business attribute expansion disabled.
   *
   * <p>Optionally loads base mapping configuration from a resource file if specified in the
   * configuration. The base configuration is merged with generated mappings. Callers pass {@code
   * null} for the search client, {@link ESUtils#KEYWORD_MAXLENGTH}, or {@link List#of()} when they
   * have no engine-specific ngram config, keyword limit, or extra mapping contributor.
   *
   * @param entityIndexConfiguration the configuration containing v3 search settings and optional
   *     mapping configuration resource path
   * @param searchClientShim engine client used for partial-ngram mapping, or null for the default
   * @param keywordMaxLength maximum keyword length, or a non-positive value for the default
   * @param mappingContributors extra V3 mapping contributors
   * @throws IOException if there's an error loading the mapping configuration resource
   */
  public MultiEntityMappingsBuilder(
      @Nonnull EntityIndexConfiguration entityIndexConfiguration,
      @Nullable SearchClientShim<?> searchClientShim,
      int keywordMaxLength,
      @Nonnull List<V3MappingContributor> mappingContributors)
      throws IOException {
    this(entityIndexConfiguration, searchClientShim, keywordMaxLength, mappingContributors, false);
  }

  /**
   * Constructs a new MultiEntityMappingsBuilder.
   *
   * @param entityIndexConfiguration the configuration containing v3 search settings and optional
   *     mapping configuration resource path
   * @param searchClientShim engine client used for partial-ngram mapping, or null for the default
   * @param keywordMaxLength maximum keyword length, or a non-positive value for the default
   * @param mappingContributors extra V3 mapping contributors
   * @param businessAttributeExpansionEnabled whether {@code businessAttribute} references expand
   *     into object mappings rather than plain keyword URN fields
   * @throws IOException if there's an error loading the mapping configuration resource
   */
  public MultiEntityMappingsBuilder(
      @Nonnull EntityIndexConfiguration entityIndexConfiguration,
      @Nullable SearchClientShim<?> searchClientShim,
      int keywordMaxLength,
      @Nonnull List<V3MappingContributor> mappingContributors,
      boolean businessAttributeExpansionEnabled)
      throws IOException {
    this.entityIndexConfiguration = entityIndexConfiguration;
    this.semanticSearchConfiguration = entityIndexConfiguration.getSemanticSearch();
    this.searchClientShim = searchClientShim;
    this.partialNgramConfig =
        searchClientShim != null
            ? searchClientShim.partialNgramConfig()
            : FieldTypeMapper.DEFAULT_PARTIAL_NGRAM_CONFIG;
    this.keywordMaxLength = keywordMaxLength > 0 ? keywordMaxLength : ESUtils.KEYWORD_MAXLENGTH;
    this.mappingContributors =
        mappingContributors == null ? List.of() : List.copyOf(mappingContributors);
    this.businessAttributeExpansionEnabled = businessAttributeExpansionEnabled;
    String mappingConfig = entityIndexConfiguration.getV3().getMappingConfig();
    if (mappingConfig != null && !mappingConfig.trim().isEmpty()) {
      this.mappingBaseConfiguration =
          MultiEntityMappingsUtils.loadMappingConfigurationFromResource(mappingConfig);
    } else {
      this.mappingBaseConfiguration = null;
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>Generates one index mapping per V3 index key. Every index receives the same mapping, built
   * from registry entities that declare at least one {@code @Searchable} field.
   *
   * @param opContext the operation context containing entity registry and search configuration
   * @return collection of index mappings, one per search group, or empty if v3 is disabled
   */
  @Override
  public Collection<IndexMapping> getIndexMappings(@Nonnull OperationContext opContext) {
    return getIndexMappings(opContext, List.of());
  }

  /**
   * {@inheritDoc}
   *
   * <p>Generates index mappings for all search groups with the specified structured properties.
   * This method creates mappings that include both entity fields and structured property fields for
   * comprehensive search capabilities.
   *
   * @param opContext the operation context containing entity registry and search configuration
   * @param structuredProperties collection of structured property definitions to include in
   *     mappings
   * @return collection of index mappings, one per search group, or empty if v3 is disabled
   */
  @Override
  public Collection<IndexMapping> getIndexMappings(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties) {
    if (!entityIndexConfiguration.getV3().isEnabled()) {
      return Collections.emptyList();
    }
    EntityRegistry entityRegistry = opContext.getEntityRegistry();
    return indexMappings(
        opContext,
        entityRegistry,
        getMappingsForSearchableEntities(entityRegistry, structuredProperties));
  }

  /**
   * Generates deterministic pre-build audit records for each V3 search group. The audit counts the
   * generated mapping tree and records field conflicts before index creation mutates cluster state.
   */
  public Collection<SearchGroupMappingAudit> getSearchGroupMappingAudits(
      @Nonnull OperationContext opContext,
      @Nonnull final Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties) {
    EntityRegistry entityRegistry = opContext.getEntityRegistry();
    // The live index uses one mapping built from every searchable entity. Audit that mapping for
    // every index key creation uses, including an entity whose search group is omitted.
    List<EntitySpec> sharedSpecs = searchableEntitySpecs(entityRegistry);
    Map<String, Object> sharedMappings =
        getMappingsForSearchableEntities(entityRegistry, structuredProperties);
    Integer maxFieldsLimit = entityIndexConfiguration.getV3().getMaxFieldsLimit();
    return V3IndexKeys.groupEntitySpecs(entityRegistry).keySet().stream()
        .map(
            indexKey ->
                SearchGroupMappingAudit.create(
                    indexKey, sharedSpecs, sharedMappings, maxFieldsLimit))
        .collect(Collectors.toList());
  }

  /** Generates deterministic pre-build audit records for each V3 search group. */
  public Collection<SearchGroupMappingAudit> getSearchGroupMappingAudits(
      @Nonnull OperationContext opContext) {
    return getSearchGroupMappingAudits(opContext, List.of());
  }

  /** Generates one deterministic pre-build registry audit report across all V3 search groups. */
  public SearchGroupMappingAuditReport getSearchGroupMappingAuditReport(
      @Nonnull OperationContext opContext,
      @Nonnull final Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties) {
    return SearchGroupMappingAuditReport.create(
        getSearchGroupMappingAudits(opContext, structuredProperties));
  }

  /** Generates one deterministic pre-build registry audit report across all V3 search groups. */
  public SearchGroupMappingAuditReport getSearchGroupMappingAuditReport(
      @Nonnull OperationContext opContext) {
    return getSearchGroupMappingAuditReport(opContext, List.of());
  }

  /**
   * {@inheritDoc}
   *
   * <p>Generates index mappings for a specific entity's search group when a new structured property
   * is added. This method is used for incremental updates when structured properties are created or
   * modified.
   *
   * @param opContext the operation context containing entity registry and search configuration
   * @param urn the URN of the entity for which to generate mappings
   * @param property the new structured property definition to include
   * @return the shared mapping for every V3 index, or empty if v3 is disabled or the property names
   *     no known entity type
   */
  @Override
  public Collection<IndexMapping> getIndexMappingsWithNewStructuredProperty(
      @Nonnull OperationContext opContext,
      @Nonnull Urn urn,
      @Nonnull StructuredPropertyDefinition property) {

    if (!entityIndexConfiguration.getV3().isEnabled()) {
      return Collections.emptyList();
    }

    if (property.getEntityTypes() == null || property.getEntityTypes().isEmpty()) {
      log.warn("Property {} has no entity types defined", urn);
      return Collections.emptyList();
    }

    EntityRegistry entityRegistry = opContext.getEntityRegistry();
    boolean knownEntityType = false;
    for (Urn entityTypeUrn : property.getEntityTypes()) {
      String entityTypeName = getEntityTypeId(entityTypeUrn);
      if (entityTypeName == null) {
        log.warn("Could not extract entity type from URN: {}", entityTypeUrn);
        continue;
      }
      // Registries throw for a type they do not know. A property that names one (added by a newer
      // build, then rolled back) still updates the types this registry does know.
      if (entityRegistry.findEntitySpec(entityTypeName).isPresent()) {
        knownEntityType = true;
      } else {
        log.warn("Missing entitySpec for entity type: {}", entityTypeName);
      }
    }
    if (!knownEntityType) {
      return Collections.emptyList();
    }

    return indexMappings(
        opContext,
        entityRegistry,
        getMappingsForSearchableEntities(entityRegistry, List.of(Pair.of(urn, property))));
  }

  private List<IndexMapping> indexMappings(
      @Nonnull OperationContext opContext,
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull Map<String, Object> sharedMappings) {
    return V3IndexKeys.groupEntitySpecs(entityRegistry).keySet().stream()
        .map(
            indexKey ->
                IndexMapping.builder()
                    .indexName(
                        opContext
                            .getSearchContext()
                            .getIndexConvention()
                            .getEntityIndexNameV3(opContext, indexKey))
                    .mappings(deepCopyMap(sharedMappings))
                    .build())
        .collect(Collectors.toList());
  }

  /**
   * {@inheritDoc}
   *
   * <p>Generates Elasticsearch field mappings for structured properties based on their value types.
   * This method maps structured property value types to appropriate Elasticsearch field types for
   * indexing and searching.
   *
   * @param properties collection of structured property definitions with their associated URNs
   * @return map of field names to their Elasticsearch mapping configurations
   */
  @Override
  public Map<String, Object> getIndexMappingsForStructuredProperty(
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties) {
    List<StructuredPropertyUtils.StructuredPropertyFieldMapping> entries =
        properties.stream()
            .map(
                urnProperty -> {
                  StructuredPropertyDefinition property = urnProperty.getSecond();
                  Map<String, Object> mappingForField = new HashMap<>();
                  LogicalValueType logicalType = getLogicalValueType(property.getValueType());

                  switch (logicalType) {
                    case STRING:
                    case RICH_TEXT:
                      mappingForField =
                          FieldTypeMapper.getMappingsForKeywordWithIgnoreAbove(keywordMaxLength);
                      break;
                    case DATE:
                      mappingForField.put(TYPE, ESUtils.DATE_FIELD_TYPE);
                      break;
                    case URN:
                      mappingForField = FieldTypeMapper.getMappingsForUrn();
                      break;
                    case NUMBER:
                      mappingForField.put(TYPE, ESUtils.DOUBLE_FIELD_TYPE);
                      break;
                    default:
                      mappingForField =
                          FieldTypeMapper.getMappingsForKeywordWithIgnoreAbove(keywordMaxLength);
                      break;
                  }

                  return new StructuredPropertyUtils.StructuredPropertyFieldMapping(
                      toElasticsearchFieldName(urnProperty.getFirst(), property),
                      urnProperty.getFirst(),
                      mappingForField);
                })
            .collect(Collectors.toList());
    return StructuredPropertyUtils.resolveStructuredPropertyMappingCollisions(entries);
  }

  /**
   * Builds one mapping from every registry entity that declares a searchable field. Entities with
   * none are not inputs. Contributor fields are unioned across every index key onto that mapping.
   *
   * @param entityRegistry entity registry containing all entity specifications
   * @param structuredProperties structured properties included in the shared mapping
   * @return the shared mapping applied to every V3 index
   */
  private Map<String, Object> getMappingsForSearchableEntities(
      @Nonnull EntityRegistry entityRegistry,
      Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties) {
    // The index mapping is shared. Embeddings stay on it when semantic search is enabled; index
    // settings decide which indices turn knn on.
    return buildMappings(
        entityRegistry,
        searchableEntitySpecs(entityRegistry),
        structuredProperties,
        PRIMARY_SEARCH_GROUP);
  }

  /**
   * Builds one mapping from the given entity specs. Contributor fields are unioned onto that
   * mapping. {@code embeddingSearchGroup} selects whether the primary embedding field is included.
   */
  private Map<String, Object> buildMappings(
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull List<EntitySpec> entitySpecs,
      Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties,
      @Nonnull String embeddingSearchGroup) {

    if (entitySpecs.isEmpty()) {
      log.warn("No searchable entities found for the shared V3 mapping");
      return new HashMap<>();
    }

    // Detect conflicts using ConflictResolver
    ConflictResolver.ConflictResult conflictResult = ConflictResolver.detectConflicts(entitySpecs);
    Map<String, Set<String>> fieldNameConflicts = conflictResult.getFieldNameConflicts();
    Map<String, Set<String>> fieldNameAliasConflicts = conflictResult.getFieldNameAliasConflicts();

    if (conflictResult.hasConflicts()) {
      log.debug(
          "Detected conflicts - field name conflicts: {}, field name alias conflicts: {}",
          fieldNameConflicts.size(),
          fieldNameAliasConflicts.size());
    }

    // Resolve field type conflicts by choosing the most appropriate type
    if (conflictResult.hasTypeConflicts()) {
      log.debug(
          "Resolving field type conflicts. Field name conflicts: {}, Alias conflicts: {}",
          conflictResult.getFieldNameTypeConflicts(),
          conflictResult.getFieldNameAliasTypeConflicts());

      // Try to resolve conflicts, but throw exception for non-resolvable conflicts
      try {
        // Log the resolution for each conflict
        for (Map.Entry<String, Set<String>> entry :
            conflictResult.getFieldNameTypeConflicts().entrySet()) {
          String fieldName = entry.getKey();
          Set<String> conflictingTypes = entry.getValue();
          String resolvedType = ConflictResolver.resolveTypeConflict(conflictingTypes);
          log.debug(
              "Resolved field '{}' type conflict {} -> {}",
              fieldName,
              conflictingTypes,
              resolvedType);
        }

        for (Map.Entry<String, Set<String>> entry :
            conflictResult.getFieldNameAliasTypeConflicts().entrySet()) {
          String alias = entry.getKey();
          Set<String> conflictingTypes = entry.getValue();
          String resolvedType = ConflictResolver.resolveTypeConflict(conflictingTypes);
          log.info(
              "Resolved alias '{}' type conflict {} -> {}", alias, conflictingTypes, resolvedType);
        }
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            String.format(
                "Non-resolvable field type conflicts detected across searchable entities. %s",
                e.getMessage()),
            e);
      }
    }

    Map<String, Object> combinedMappings = new HashMap<>();

    // Process each entity spec and combine their mappings
    for (EntitySpec entitySpec : entitySpecs) {
      Map<String, Object> entityMappings =
          getIndexMappings(
              entityRegistry,
              entitySpec,
              structuredProperties,
              fieldNameConflicts,
              fieldNameAliasConflicts,
              entitySpecs);
      combinedMappings = MultiEntityMappingsUtils.mergeMappings(combinedMappings, entityMappings);
    }

    Map<String, Object> rootProjectionFields =
        createRootProjectionFields(entitySpecs, fieldNameConflicts);
    if (!rootProjectionFields.isEmpty()) {
      @SuppressWarnings("unchecked")
      Map<String, Object> properties = (Map<String, Object>) combinedMappings.get("properties");
      if (properties != null) {
        properties.putAll(rootProjectionFields);
      }
    }

    // Merge with base configuration if available
    if (mappingBaseConfiguration != null) {
      combinedMappings =
          MultiEntityMappingsUtils.mergeMappings(combinedMappings, mappingBaseConfiguration);
    }

    applyGeneratedRootSystemMappings(combinedMappings);

    applyUnifiedMappingContributors(combinedMappings, entityRegistry);

    // Shared labels are root fields. The base mapping's _search object is not part of the index.
    Map<String, Object> searchSection =
        MultiEntityMappingsUtils.buildSearchSection(
            entitySpecs, combinedMappings, partialNgramConfig);
    if (!searchSection.isEmpty()) {
      @SuppressWarnings("unchecked")
      Map<String, Object> properties = (Map<String, Object>) combinedMappings.get("properties");
      if (properties != null) {
        placeSharedFieldsAtRoot(properties, searchSection, entitySpecs);
      }
    }

    addPrimaryEmbeddingMappings(embeddingSearchGroup, combinedMappings);

    return combinedMappings;
  }

  /**
   * Puts each shared label on the document root. When a source field has the label's name, that
   * document path is the label: the label mapping replaces the root projection and keeps {@code
   * copy_to} and {@code v3.lowercase}. Cross-aspect system metadata stays in the root {@code
   * _system} object.
   */
  @SuppressWarnings("unchecked")
  private static void placeSharedFieldsAtRoot(
      @Nonnull final Map<String, Object> properties,
      @Nonnull final Map<String, Object> searchSection,
      @Nonnull final Collection<EntitySpec> entitySpecs) {
    properties.remove("_search");
    final Map<String, Object> searchProperties =
        searchSection.get(PROPERTIES) instanceof Map
            ? new HashMap<>((Map<String, Object>) searchSection.get(PROPERTIES))
            : new HashMap<>();
    searchProperties.forEach(
        (name, mapping) -> {
          if (name.startsWith("_")
              || name.endsWith(V3SearchFields.FULL_URN_SUFFIX) && properties.containsKey(name)
              || isObjectMapping(properties.get(name))) {
            return;
          }
          final Map<String, Object> placed;
          if (properties.get(name) instanceof Map) {
            placed = withPreservedCopyTo(properties.get(name), mapping);
          } else if (properties.containsKey(name)) {
            return;
          } else if (mapping instanceof Map) {
            placed = new HashMap<>((Map<String, Object>) mapping);
          } else {
            properties.put(name, mapping);
            return;
          }
          applyLowercaseSubfield(placed, name, lowercaseContributors(name, entitySpecs));
          properties.put(name, placed);
        });
  }

  /**
   * An object mapping, such as the structured-property value object, cannot take analyzed
   * subfields.
   */
  private static boolean isObjectMapping(@Nullable final Object mapping) {
    return mapping instanceof Map<?, ?> field
        && ("object".equals(field.get(TYPE)) || field.get(PROPERTIES) instanceof Map);
  }

  /**
   * The label mapping replaces a same-named root projection. {@code copy_to} on the projection
   * still feeds other destinations, such as {@code autocomplete}.
   */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> withPreservedCopyTo(
      @Nonnull final Object existing, @Nonnull final Object mapping) {
    final Map<String, Object> replaced = new HashMap<>((Map<String, Object>) mapping);
    final Object copyTo = ((Map<String, Object>) existing).get(COPY_TO);
    if (copyTo != null) {
      replaced.put(COPY_TO, copyTo);
    }
    return replaced;
  }

  @SuppressWarnings("unchecked")
  private void applyGeneratedRootSystemMappings(@Nonnull final Map<String, Object> mappings) {
    final Object propertiesObject = mappings.get(PROPERTIES);
    if (!(propertiesObject instanceof Map)) {
      return;
    }

    final Map<String, Object> properties = (Map<String, Object>) propertiesObject;
    final Object existingUrnMapping = properties.get("urn");
    final Map<String, Object> urnMapping =
        existingUrnMapping instanceof Map
            ? new HashMap<>((Map<String, Object>) existingUrnMapping)
            : new HashMap<>(Map.of(TYPE, ESUtils.KEYWORD_FIELD_TYPE));
    // The document URN is an exact key. Case-insensitive match reads urn.lowercase. The parsed
    // identity is urn_name, in its original case, with urn_name.lowercase.
    urnMapping.remove(COPY_TO);
    urnMapping.remove(ESUtils.IGNORE_ABOVE);
    urnMapping.remove("normalizer");
    urnMapping.put(
        "fields", Map.of(V3SearchFields.LOWERCASE, V3SearchFields.lowercaseKeywordField()));
    properties.put("urn", urnMapping);
    properties.put(MappingConstants.URN_NAME_FIELD, V3SearchFields.fullUrnRootMapping());
    // The projector writes _entityType into every V3 document; without an explicit mapping,
    // dynamic mapping makes it analyzed text and the entity-type facet aggregation (and exact
    // filters on camelCase entity names) fail on the consolidated index.
    properties.putIfAbsent(
        V3SearchDocumentProjector.ENTITY_TYPE_FIELD,
        new HashMap<>(FieldTypeMapper.getMappingsForKeyword()));
  }

  @SuppressWarnings("unchecked")
  private void addPrimaryEmbeddingMappings(
      @Nonnull final String searchGroup, @Nonnull final Map<String, Object> combinedMappings) {
    if (!PRIMARY_SEARCH_GROUP.equals(searchGroup)
        || !SemanticEmbeddingFieldConfigBuilder.semanticIndexingEnabled(
            semanticSearchConfiguration)) {
      return;
    }

    final Object propertiesObject = combinedMappings.get(PROPERTIES);
    if (!(propertiesObject instanceof Map)) {
      return;
    }

    final Map<String, Object> properties = (Map<String, Object>) propertiesObject;
    Map<String, Object> built =
        searchClientShim == null
            ? Map.of()
            : V3EmbeddingMappings.explicit(
                SemanticEmbeddingFieldConfigBuilder.buildEmbeddingFieldConfig(
                    semanticSearchConfiguration, searchClientShim));
    Object existing = properties.get("embeddings");
    if (existing instanceof Map) {
      properties.put("embeddings", mergePreservingExisting((Map<String, Object>) existing, built));
    } else if (searchClientShim != null) {
      properties.put("embeddings", built);
    }
  }

  /** Keeps contributor keys such as sourceTextSha256 and fills in vector fields that are absent. */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> mergePreservingExisting(
      @Nonnull Map<String, Object> existing, @Nonnull Map<String, Object> incoming) {
    Map<String, Object> merged = new HashMap<>(existing);
    for (Map.Entry<String, Object> entry : incoming.entrySet()) {
      Object current = merged.get(entry.getKey());
      if (current instanceof Map && entry.getValue() instanceof Map) {
        merged.put(
            entry.getKey(),
            mergePreservingExisting(
                (Map<String, Object>) current, (Map<String, Object>) entry.getValue()));
      } else if (!merged.containsKey(entry.getKey())) {
        merged.put(entry.getKey(), entry.getValue());
      }
    }
    return merged;
  }

  /**
   * Registry entities that declare at least one {@code @Searchable} field, in name order so the
   * merged mapping does not depend on registry iteration order.
   */
  @Nonnull
  private static List<EntitySpec> searchableEntitySpecs(@Nonnull EntityRegistry entityRegistry) {
    return V3SearchFields.searchableEntitySpecs(entityRegistry);
  }

  /**
   * Unions contributor roots across every index key. An identical field is kept once. A different
   * mapping for the same name fails the build.
   */
  @SuppressWarnings("unchecked")
  private void applyUnifiedMappingContributors(
      @Nonnull Map<String, Object> combinedMappings, @Nonnull EntityRegistry entityRegistry) {
    if (mappingContributors.isEmpty()) {
      return;
    }
    Map<String, Object> properties = (Map<String, Object>) combinedMappings.get(PROPERTIES);
    if (properties == null) {
      properties = new HashMap<>();
      combinedMappings.put(PROPERTIES, properties);
    }
    for (String indexKey : V3IndexKeys.groupEntitySpecs(entityRegistry).keySet()) {
      for (V3MappingContributor contributor : mappingContributors) {
        for (Map.Entry<String, Object> extra :
            contributor.extraRootProperties(indexKey).entrySet()) {
          if (MappingConstants.STRATEGY_OWNED_ROOT_FIELDS.contains(extra.getKey())) {
            throw new IllegalArgumentException(
                "V3 mapping contributor attempted to overwrite existing property '"
                    + extra.getKey()
                    + "'");
          }
          Object existing = properties.get(extra.getKey());
          if (existing == null) {
            properties.put(extra.getKey(), extra.getValue());
          } else if (!existing.equals(extra.getValue())) {
            throw new IllegalArgumentException(
                "V3 mapping contributor field '" + extra.getKey() + "' differs across indexes");
          }
        }
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> deepCopyMap(@Nonnull Map<String, Object> source) {
    return (Map<String, Object>) deepCopy(source);
  }

  private static Object deepCopy(@Nullable Object value) {
    if (value instanceof Map<?, ?> map) {
      Map<String, Object> copy = new HashMap<>();
      map.forEach((key, child) -> copy.put(String.valueOf(key), deepCopy(child)));
      return copy;
    }
    if (value instanceof List<?> list) {
      List<Object> copy = new ArrayList<>();
      for (Object child : list) {
        copy.add(deepCopy(child));
      }
      return copy;
    }
    return value;
  }

  /**
   * Builds mappings from entity spec with aspect-based field structure. This is the main method
   * that handles all mapping generation scenarios for a single entity.
   *
   * <p>This method creates mappings with the following structure:
   *
   * <ul>
   *   <li>Aspect mappings under {@code _aspects} object using AspectMappingBuilder
   *   <li>Searchable reference field mappings for related entities
   *   <li>Structured property mappings under {@code structuredProperties} field
   *   <li>System fields from base configuration (merged separately)
   * </ul>
   *
   * @param entityRegistry entity registry containing entity specifications
   * @param entitySpec entity's specification containing aspect and field definitions
   * @param structuredProperties structured properties for the entity (optional)
   * @param fieldNameConflicts map of field names that have conflicts (optional)
   * @param fieldNameAliasConflicts map of field name aliases that have conflicts (optional)
   * @return mappings with aspect-based field structure
   */
  private Map<String, Object> getIndexMappings(
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull final EntitySpec entitySpec,
      @Nullable Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties,
      @Nullable Map<String, Set<String>> fieldNameConflicts,
      @Nullable Map<String, Set<String>> fieldNameAliasConflicts,
      @Nonnull Collection<EntitySpec> indexGroup) {

    // Use empty collections as defaults for null parameters
    if (structuredProperties == null) {
      structuredProperties = Collections.emptyList();
    }
    final Map<String, Set<String>> finalFieldNameConflicts =
        fieldNameConflicts != null ? fieldNameConflicts : Collections.emptyMap();
    if (fieldNameAliasConflicts == null) {
      fieldNameAliasConflicts = Collections.emptyMap();
    }
    Map<String, Object> mappings = new HashMap<>();

    // Create aspect mappings using AspectMappingBuilder
    Map<String, Object> aspectMappings =
        AspectMappingBuilder.createAspectMappings(
            entitySpec, finalFieldNameConflicts, fieldNameAliasConflicts, indexGroup);

    // Log aspect mappings
    for (Map.Entry<String, Object> entry : aspectMappings.entrySet()) {
      String aspectName = entry.getKey();
      @SuppressWarnings("unchecked")
      Map<String, Object> aspectFields =
          (Map<String, Object>) ((Map<String, Object>) entry.getValue()).get(PROPERTIES);
      log.debug(
          "Added aspect '{}' with {} fields to _aspects: {}",
          aspectName,
          aspectFields.size(),
          aspectFields.keySet());
    }

    final Map<String, Object> finalAspectsMappings = aspectMappings;

    // The projector writes each reference field at the root, where V2 queries and filters read it,
    // and with the rest of its aspect under _aspects.<aspect>, where it stays unanalyzed
    final Map<String, Object> refFieldMappings = new HashMap<>();
    for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
      for (SearchableRefFieldSpec searchableRefFieldSpec :
          aspectSpec.getSearchableRefFieldSpecs()) {
        final int depth = refDepth(searchableRefFieldSpec);
        refFieldMappings.putAll(
            getMappingForSearchableRefField(
                entityRegistry,
                searchableRefFieldSpec,
                depth,
                false,
                searchableRefFieldSpec.getSearchableRefAnnotation().isQueryByDefault()));
        // structuredProperties has no _aspects entry: the projector writes it at the root only
        final Object aspectMapping = finalAspectsMappings.get(aspectSpec.getName());
        if (aspectMapping instanceof Map) {
          @SuppressWarnings("unchecked")
          final Map<String, Object> aspectFields =
              new HashMap<>(
                  (Map<String, Object>) ((Map<String, Object>) aspectMapping).get(PROPERTIES));
          aspectFields.putAll(
              getMappingForSearchableRefField(
                  entityRegistry, searchableRefFieldSpec, depth, true, false));
          finalAspectsMappings.put(aspectSpec.getName(), ImmutableMap.of(PROPERTIES, aspectFields));
        }
      }
    }
    mappings.putAll(refFieldMappings);

    // Add _aspects object to root mappings
    if (!finalAspectsMappings.isEmpty()) {
      mappings.put(
          MappingConstants.ASPECTS_FIELD_NAME, ImmutableMap.of(PROPERTIES, finalAspectsMappings));
    }

    // Process structured properties using StructuredPropertyMappingBuilder
    Map<String, Object> structuredPropertyMappings =
        StructuredPropertyMappingBuilder.createStructuredPropertyMappings(
            entitySpec, structuredProperties);

    // Add structured properties from parameters under a structuredProperties container.
    // dynamic:false — a structured property value indexed before its mapping update must stay
    // in _source unindexed rather than be dynamic-mapped as text, which permanently poisons the
    // field type and breaks terms aggregations across multi-index searches.
    mappings.put(
        STRUCTURED_PROPERTY_MAPPING_FIELD,
        ImmutableMap.of(
            TYPE,
            ESUtils.OBJECT_FIELD_TYPE,
            "dynamic",
            false,
            PROPERTIES,
            structuredPropertyMappings.isEmpty() ? new HashMap<>() : structuredPropertyMappings));

    // Note: Root level system fields (urn, runId, systemCreated, systemIndexModified, _entityType,
    // _search)
    // are now defined in the base configuration YAML file and will be merged automatically

    return ImmutableMap.of(PROPERTIES, mappings);
  }

  /**
   * Gets mappings for a single entity spec without structured properties or conflicts. This method
   * is used by ESUtils.buildSearchableFieldTypes to extract field types from mappings for backward
   * compatibility and utility purposes.
   *
   * @param entityRegistry entity registry containing entity specifications
   * @param entitySpec entity specification to get mappings for
   * @return mappings for the entity spec with aspect-based field structure
   */
  public Map<String, Object> getIndexMappings(
      @Nonnull EntityRegistry entityRegistry, @Nonnull EntitySpec entitySpec) {
    return getIndexMappings(
        entityRegistry,
        entitySpec,
        null,
        null,
        null,
        V3SearchFields.indexGroupSpecs(entityRegistry, List.of(entitySpec)));
  }

  /**
   * Convenience method for building mappings with structured properties but no conflicts. This
   * method provides a simplified interface for cases where conflict resolution is not needed.
   *
   * @param entityRegistry entity registry containing entity specifications
   * @param entitySpec entity specification containing aspect and field definitions
   * @param structuredProperties structured properties for the entity
   * @return mappings with aspect-based field structure
   */
  private Map<String, Object> getIndexMappings(
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull final EntitySpec entitySpec,
      @Nullable Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties) {
    return getIndexMappings(
        entityRegistry,
        entitySpec,
        structuredProperties,
        null,
        null,
        V3SearchFields.indexGroupSpecs(entityRegistry, List.of(entitySpec)));
  }

  /**
   * Collects all field names and their paths from an entity spec. This method extracts field paths
   * for non-structuredProperties aspects, excluding MAP_ARRAY object fields that are handled
   * separately.
   *
   * @param entitySpec the entity specification to collect field paths from
   * @return map of field names to their aspect-based paths (e.g., "_aspects.ownership.owners")
   */
  private static Map<String, String> collectFieldPaths(@Nonnull final EntitySpec entitySpec) {
    Map<String, String> fieldPaths = new HashMap<>();

    for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
      if (!"structuredProperties".equals(aspectSpec.getName())) {
        collectFieldPathsFromAspect(aspectSpec, fieldPaths);
      }
    }

    return fieldPaths;
  }

  /**
   * Collects field paths from a single aspect specification. This helper method extracts field
   * names and their aspect-based paths, excluding object field types that are handled as root-level
   * aliases.
   *
   * <p>Note: If the same field name appears in multiple aspects within the same entity, only the
   * last occurrence is kept (overwrites previous). This is intentional behavior for conflict
   * detection - we only need one representative path per field name per entity. The actual conflict
   * detection happens at the multi-entity level in collectAllFieldPaths.
   *
   * @param aspectSpec the aspect specification to collect field paths from
   * @param fieldPaths map to populate with field names and their paths
   */
  private static void collectFieldPathsFromAspect(
      @Nonnull AspectSpec aspectSpec, @Nonnull Map<String, String> fieldPaths) {
    String aspectName = aspectSpec.getName();

    for (SearchableFieldSpec searchableFieldSpec : aspectSpec.getSearchableFieldSpecs()) {
      if (!searchableFieldSpec.getSearchableAnnotation().isV3Searchable()) {
        continue;
      }
      FieldType fieldType = searchableFieldSpec.getSearchableAnnotation().getFieldType();

      // Skip object field types from root projection unless handled through field aliases.
      if (OBJECT_FIELD_TYPES.contains(fieldType)) {
        continue;
      }

      String fieldName = searchableFieldSpec.getSearchableAnnotation().getFieldName();
      String aspectFieldPath = "_aspects." + aspectName + "." + fieldName;

      // Note: If the same field name appears in multiple aspects within the same entity,
      // this will overwrite the previous path. This is intentional behavior for conflict
      // detection - we only need one representative path per field name per entity.
      // The actual conflict detection happens at the multi-entity level in collectAllFieldPaths.
      fieldPaths.put(fieldName, aspectFieldPath);
    }
  }

  /**
   * Creates real root-level projected fields, the keyword and typed fields filters, facets and
   * sorts read, each copying into the shared {@code _search} fields its source fields feed (see
   * {@link V3SearchFields}). Aspect fields remain under {@code _aspects}; they do not copy into
   * these root fields.
   */
  private static Map<String, Object> createRootProjectionFields(
      @Nonnull Collection<EntitySpec> entitySpecs,
      @Nonnull Map<String, Set<String>> fieldNameConflicts) {

    Map<String, Object> rootFields = new HashMap<>();

    // Collect all field paths from all entities
    Map<String, Set<String>> fieldNameToAllPaths = collectAllFieldPaths(entitySpecs);
    Map<String, Set<String>> fieldNameAliasToAllPaths = collectAllFieldNameAliasPaths(entitySpecs);
    Set<SearchableFieldSpec> entityNameFallbacks = V3SearchFields.entityNameFallbacks(entitySpecs);

    createRootFieldsForFieldNames(
        rootFields, fieldNameToAllPaths, entitySpecs, entityNameFallbacks);

    createRootFieldsForFieldNameAliases(
        rootFields, fieldNameAliasToAllPaths, fieldNameConflicts, entitySpecs);

    createDerivedRootProjectionFields(rootFields, entitySpecs);

    return rootFields;
  }

  /**
   * Collects all field paths from all entity specifications in a search group. This method
   * aggregates field paths across all entities to identify which fields appear in multiple aspects
   * and require conflict resolution.
   *
   * @param entitySpecs collection of entity specifications in the search group
   * @return map of field names to sets of all paths where they appear
   */
  private static Map<String, Set<String>> collectAllFieldPaths(
      @Nonnull Collection<EntitySpec> entitySpecs) {
    Map<String, Set<String>> fieldNameToAllPaths = new HashMap<>();

    for (EntitySpec entitySpec : entitySpecs) {
      Map<String, String> entityFieldPaths = collectFieldPaths(entitySpec);
      for (Map.Entry<String, String> entry : entityFieldPaths.entrySet()) {
        String fieldName = entry.getKey();
        String fieldPath = entry.getValue();
        fieldNameToAllPaths.computeIfAbsent(fieldName, k -> new HashSet<>()).add(fieldPath);
      }
    }

    return fieldNameToAllPaths;
  }

  /**
   * Collects all field name alias paths from all entity specifications in a search group. This
   * method aggregates field name alias paths across all entities to identify which aliases appear
   * in multiple aspects and require conflict resolution.
   *
   * @param entitySpecs collection of entity specifications in the search group
   * @return map of field name aliases to sets of all paths where they appear
   */
  private static Map<String, Set<String>> collectAllFieldNameAliasPaths(
      @Nonnull Collection<EntitySpec> entitySpecs) {
    Map<String, Set<String>> fieldNameAliasToAllPaths = new HashMap<>();

    for (EntitySpec entitySpec : entitySpecs) {
      Map<String, Set<String>> entityFieldNameAliasPaths =
          ConflictResolver.collectFieldNameAliasPaths(entitySpec);
      for (Map.Entry<String, Set<String>> entry : entityFieldNameAliasPaths.entrySet()) {
        String alias = entry.getKey();
        Set<String> fieldPaths = entry.getValue();
        fieldNameAliasToAllPaths.computeIfAbsent(alias, k -> new HashSet<>()).addAll(fieldPaths);
      }
    }

    return fieldNameAliasToAllPaths;
  }

  /**
   * Creates real root fields for regular field names based on conflict analysis.
   *
   * @param rootFields map to populate with root field configurations
   * @param fieldNameToAllPaths map of field names to all their paths
   * @param entitySpecs all entity specifications for type resolution
   * @param entityNameFallbacks fields that feed the root field {@code name} without naming it
   */
  private static void createRootFieldsForFieldNames(
      @Nonnull Map<String, Object> rootFields,
      @Nonnull Map<String, Set<String>> fieldNameToAllPaths,
      @Nonnull Collection<EntitySpec> entitySpecs,
      @Nonnull Set<SearchableFieldSpec> entityNameFallbacks) {

    V3SearchFields.validateFullUrnSiblings(entitySpecs);
    final Map<String, List<SearchableFieldSpec>> sharedFieldSources =
        V3SearchFields.rootSourceFieldSpecs(entitySpecs);
    for (Map.Entry<String, Set<String>> entry : fieldNameToAllPaths.entrySet()) {
      String fieldName = entry.getKey();
      Set<String> allPaths = entry.getValue();

      createProjectedRootFieldMapping(
          rootFields,
          fieldName,
          allPaths,
          entitySpecs,
          entityNameFallbacks,
          sharedFieldSources.getOrDefault(fieldName, List.of()));
    }
  }

  /**
   * Creates root fields for field name aliases based on conflict analysis. Handles both conflicted
   * and non-conflicted aliases, with special handling for aliases that conflict with regular field
   * names.
   *
   * @param rootFields map to populate with root field configurations
   * @param fieldNameAliasToAllPaths map of field name aliases to all their paths
   * @param fieldNameConflicts map of field names that have conflicts (for overlap detection)
   * @param entitySpecs all entity specifications for type resolution
   */
  private static void createRootFieldsForFieldNameAliases(
      @Nonnull Map<String, Object> rootFields,
      @Nonnull Map<String, Set<String>> fieldNameAliasToAllPaths,
      @Nonnull Map<String, Set<String>> fieldNameConflicts,
      @Nonnull Collection<EntitySpec> entitySpecs) {

    for (Map.Entry<String, Set<String>> entry : fieldNameAliasToAllPaths.entrySet()) {
      String alias = entry.getKey();
      Set<String> allPaths = entry.getValue();

      if (fieldNameConflicts.containsKey(alias) || rootFields.containsKey(alias)) {
        log.debug(
            "Skipping field name alias '{}' as it conflicts with a field name already projected",
            alias);
        continue;
      }

      if (MultiEntityMappingsUtils.isEntityNameField(alias)) {
        // _entityName must stay an Elasticsearch field alias to a populated field so the term
        // suggester (ESUtils.buildNameSuggestions) resolves it. A concrete projected root field
        // here is never populated (nothing copies into it and the projector does not write it),
        // which silently breaks V3 name suggestions.
        rootFields.put(alias, createEntityNameAliasMapping(alias, allPaths, entitySpecs));
        continue;
      }

      // As on V2, an alias points at the root field it names: documents hold each value under the
      // field's own name, so a separate root field under the alias would stay empty
      final String aliasedField = aliasedFieldName(alias, allPaths);
      if (rootFields.containsKey(aliasedField)) {
        rootFields.put(alias, MultiEntityMappingsUtils.createAliasMapping(aliasedField));
        continue;
      }

      // Only an object field has no root field, and an engine alias cannot point at an object
      log.warn(
          "Field name alias '{}' names '{}', which has no root field, so filters on the alias match"
              + " nothing",
          alias,
          aliasedField);
      createProjectedRootFieldMapping(
          rootFields, alias, allPaths, entitySpecs, Set.of(), List.of());
    }
  }

  /**
   * Aliases {@code _entityName} to the root field {@code name} when a root field of the index
   * copies into it. Otherwise the alias points at the root field it names, as on V2: {@code name}
   * is only mapped as a shared field when a field feeds it, and an alias to an unmapped field makes
   * the index mapping invalid.
   */
  private static Map<String, Object> createEntityNameAliasMapping(
      @Nonnull String alias,
      @Nonnull Set<String> allPaths,
      @Nonnull Collection<EntitySpec> entitySpecs) {
    if (V3SearchFields.isFed(entitySpecs, V3SearchFields.ENTITY_NAME)) {
      return MultiEntityMappingsUtils.createEntityNameAliasMapping();
    }
    return MultiEntityMappingsUtils.createAliasMapping(aliasedFieldName(alias, allPaths));
  }

  /**
   * The field an alias names, from its {@code _aspects.<aspect>.<field>} paths. When entities of
   * the index alias different fields, the first in order is used, as V2 keeps one of them too
   * rather than failing every index build.
   */
  private static String aliasedFieldName(@Nonnull String alias, @Nonnull Set<String> allPaths) {
    final SortedSet<String> fieldNames =
        allPaths.stream()
            .map(path -> path.split("\\.", 3))
            .filter(pathParts -> pathParts.length == 3)
            .map(pathParts -> pathParts[2])
            .collect(Collectors.toCollection(TreeSet::new));
    if (fieldNames.size() > 1) {
      log.warn("'{}' aliases the fields {}; aliasing '{}'", alias, fieldNames, fieldNames.first());
    }
    return fieldNames.first();
  }

  private static void createDerivedRootProjectionFields(
      @Nonnull Map<String, Object> rootFields, @Nonnull Collection<EntitySpec> entitySpecs) {
    for (EntitySpec entitySpec : entitySpecs) {
      for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
        if (STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName())) {
          continue;
        }
        for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
          if (!fieldSpec.getSearchableAnnotation().isV3Searchable()) {
            continue;
          }
          SearchableAnnotation resolved = fieldSpec.getSearchableAnnotation().resolvedForV3();
          // A labeled has* boolean is shared: aspect copies copy_to it and only true is stored. A
          // field with no searchLabel owns its boolean, which the projector writes at the root.
          V3SearchFields.directHasValuesName(fieldSpec.getSearchableAnnotation())
              .ifPresent(
                  fieldName ->
                      rootFields.putIfAbsent(
                          fieldName, ImmutableMap.of(TYPE, ESUtils.BOOLEAN_FIELD_TYPE)));
          if (resolved.indexedFieldName().isPresent()) {
            resolved
                .indexedHasValuesFieldName()
                .ifPresent(
                    fieldName ->
                        rootFields.putIfAbsent(
                            fieldName, ImmutableMap.of(TYPE, ESUtils.BOOLEAN_FIELD_TYPE)));
            SearchableAnnotation.sharedHasValuesName(resolved)
                .ifPresent(
                    fieldName ->
                        rootFields.putIfAbsent(
                            fieldName, ImmutableMap.of(TYPE, ESUtils.BOOLEAN_FIELD_TYPE)));
          }
          fieldSpec
              .getSearchableAnnotation()
              .getNumValuesFieldName()
              .ifPresent(
                  fieldName ->
                      rootFields.putIfAbsent(
                          fieldName, ImmutableMap.of(TYPE, ESUtils.LONG_FIELD_TYPE)));
          if (fieldSpec.getSearchableAnnotation().resolvedForV3().isIncludeSystemModifiedAt()) {
            ESUtils.getSystemModifiedAtFieldName(fieldSpec)
                .ifPresent(
                    fieldName ->
                        rootFields.putIfAbsent(
                            fieldName, ImmutableMap.of(TYPE, ESUtils.DATE_FIELD_TYPE)));
          }
        }
      }
    }
  }

  /**
   * @param entityNameFallbacks fields that feed the root field {@code name} without naming it
   * @param sharedFieldSources every source field of the root field, whose shared {@code _search}
   *     fields it copies into (see {@link V3SearchFields#rootSourceFieldSpecs}); none for an alias
   */
  private static void createProjectedRootFieldMapping(
      @Nonnull Map<String, Object> rootFields,
      @Nonnull String rootFieldName,
      @Nonnull Set<String> allPaths,
      @Nonnull Collection<EntitySpec> entitySpecs,
      @Nonnull Set<SearchableFieldSpec> entityNameFallbacks,
      @Nonnull List<SearchableFieldSpec> sharedFieldSources) {

    if (V3SearchFields.omitsSourceRoot(rootFieldName, entitySpecs)) {
      log.debug(
          "Omitting root projection '{}' because every source uses a different search label",
          rootFieldName);
      return;
    }
    final List<SearchableFieldSpec> sourceFieldSpecs =
        findSearchableFieldSpecsForPaths(entitySpecs, allPaths);
    if (V3SearchFields.dedicatedParsedNameRoot(rootFieldName, entitySpecs)) {
      // The parsed name is not a shared label. Keep the full URN sibling only.
      putFullUrnSibling(rootFields, rootFieldName, sourceFieldSpecs);
      return;
    }
    final Map<String, Object> rootFieldMapping =
        resolveProjectedRootFieldMapping(rootFieldName, sourceFieldSpecs, entitySpecs, allPaths);

    addSearchCopyToDestinations(
        rootFieldMapping,
        sharedFieldSources.stream().filter(MultiEntityMappingsBuilder::writesRootField).toList(),
        rootFieldName,
        entityNameFallbacks);

    rootFields.put(rootFieldName, rootFieldMapping);
    if (V3SearchFields.isParsedUrnRoot(rootFieldName, entitySpecs)) {
      putFullUrnSibling(rootFields, rootFieldName, sourceFieldSpecs);
    }
    log.debug("Creating real root projection field '{}'", rootFieldName);
  }

  private static void putFullUrnSibling(
      @Nonnull Map<String, Object> rootFields,
      @Nonnull String rootFieldName,
      @Nonnull List<SearchableFieldSpec> sourceFieldSpecs) {
    final String sibling = V3SearchFields.fullUrnField(rootFieldName);
    if (rootFields.containsKey(sibling)) {
      throw new IllegalArgumentException(
          "Search V3 field '"
              + sibling
              + "' collides with the full URN sibling of '"
              + rootFieldName
              + "'");
    }
    final Map<String, Object> fullUrn = V3SearchFields.fullUrnRootMapping();
    applyProjectedRootFieldOptions(fullUrn, sourceFieldSpecs);
    rootFields.put(sibling, fullUrn);
  }

  private static List<SearchableFieldSpec> findSearchableFieldSpecsForPaths(
      @Nonnull Collection<EntitySpec> entitySpecs, @Nonnull Set<String> allPaths) {
    final List<SearchableFieldSpec> sourceFieldSpecs = new ArrayList<>();

    for (String path : allPaths) {
      final String[] pathParts = path.split("\\.", 3);
      if (pathParts.length < 3) {
        log.warn("Skipping malformed V3 projected root field path '{}'", path);
        continue;
      }

      final String aspectName = pathParts[1];
      final String fieldName = pathParts[2];
      for (EntitySpec entitySpec : entitySpecs) {
        for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
          if (!aspectName.equals(aspectSpec.getName())) {
            continue;
          }
          for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
            if (fieldName.equals(fieldSpec.getSearchableAnnotation().getFieldName())) {
              sourceFieldSpecs.add(fieldSpec);
            }
          }
        }
      }
    }

    return sourceFieldSpecs;
  }

  private static String describeProjectedRootContributor(
      @Nonnull EntitySpec entitySpec,
      @Nonnull AspectSpec aspectSpec,
      @Nonnull SearchableFieldSpec fieldSpec,
      @Nonnull FieldMapping root) {
    SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
    return String.format(
        "%s.%s %s fieldName=%s fieldType=%s %s index=%s docValues=%s",
        entitySpec.getName(),
        aspectSpec.getName(),
        fieldSpec.getPath(),
        annotation.getFieldName(),
        annotation.getFieldType(),
        root.getType(),
        root.isIndex(),
        root.isDocValues());
  }

  private static List<String> describeProjectedRootContributors(
      @Nonnull Collection<EntitySpec> entitySpecs, @Nonnull Set<String> allPaths) {
    final List<String> contributors = new ArrayList<>();
    FieldMapping reference = null;
    String referenceDescription = null;
    for (String path : allPaths) {
      final String[] pathParts = path.split("\\.", 3);
      if (pathParts.length < 3) {
        continue;
      }
      final String aspectName = pathParts[1];
      final String fieldName = pathParts[2];
      for (EntitySpec entitySpec : entitySpecs) {
        for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
          if (!aspectName.equals(aspectSpec.getName())) {
            continue;
          }
          for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
            if (!fieldName.equals(fieldSpec.getSearchableAnnotation().getFieldName())) {
              continue;
            }
            FieldMapping root =
                FieldMapping.rootOf(FieldMapping.of(fieldSpec.getSearchableAnnotation()));
            String description =
                describeProjectedRootContributor(entitySpec, aspectSpec, fieldSpec, root);
            if (reference == null) {
              reference = root;
              referenceDescription = description;
            } else if (!reference.sameRoot(root)) {
              contributors.add(description);
            }
          }
        }
      }
    }
    if (referenceDescription != null && !contributors.isEmpty()) {
      contributors.add(0, referenceDescription);
    }
    return contributors;
  }

  private static Map<String, Object> resolveProjectedRootFieldMapping(
      @Nonnull String rootFieldName,
      @Nonnull List<SearchableFieldSpec> sourceFieldSpecs,
      @Nonnull Collection<EntitySpec> entitySpecs,
      @Nonnull Set<String> allPaths) {
    if (sourceFieldSpecs.isEmpty()) {
      log.warn(
          "Could not find source fields for V3 root projection '{}', defaulting to keyword",
          rootFieldName);
      return new HashMap<>(FieldTypeMapper.getMappingsForKeyword());
    }

    final List<FieldMapping> roots =
        sourceFieldSpecs.stream()
            .map(
                fieldSpec ->
                    FieldMapping.rootOf(FieldMapping.of(fieldSpec.getSearchableAnnotation())))
            .collect(Collectors.toList());
    final FieldMapping root = roots.get(0);
    if (roots.stream().anyMatch(other -> !root.sameRoot(other))) {
      throw new IllegalArgumentException(
          String.format(
              "Projected root field '%s' contributors must resolve to the same V3 root: %s",
              rootFieldName,
              String.join("; ", describeProjectedRootContributors(entitySpecs, allPaths))));
    }
    if (sourceFieldSpecs.stream().allMatch(MultiEntityMappingsBuilder::isExactUrnValue)
        && V3SearchFields.isParsedUrnRoot(rootFieldName, entitySpecs)) {
      return V3SearchFields.parsedUrnRootMapping(
          V3SearchFields.urnRootHasAnalyzers(rootFieldName, entitySpecs));
    }
    // The source field stores the exact root. Analyzer subfields live on the shared label.
    final Map<String, Object> rootFieldMapping =
        new HashMap<>(FieldTypeMapper.mappingForRoot(root, sourceFieldSpecs.get(0)));

    applyProjectedRootFieldOptions(rootFieldMapping, sourceFieldSpecs);
    applyLowercaseSubfield(
        rootFieldMapping, rootFieldName, lowercaseContributors(rootFieldName, entitySpecs));
    return rootFieldMapping;
  }

  /** Fields whose Search V3 name is this root, including a field copied in by a label. */
  @Nonnull
  private static List<SearchableFieldSpec> lowercaseContributors(
      @Nonnull String rootFieldName, @Nonnull Collection<EntitySpec> entitySpecs) {
    List<SearchableFieldSpec> contributors = new ArrayList<>();
    Boolean lowercase = null;
    for (EntitySpec entitySpec : entitySpecs) {
      if (entitySpec.getAspectSpecs() == null) {
        continue;
      }
      for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
        if (aspectSpec.getSearchableFieldSpecs() == null) {
          continue;
        }
        for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
          SearchableAnnotation resolved = fieldSpec.getSearchableAnnotation().resolvedForV3();
          if (!resolved.isV3Searchable()) {
            continue;
          }
          String indexed = resolved.indexedFieldName().orElse(resolved.getFieldName());
          if (rootFieldName.equals(indexed)) {
            boolean value = resolved.isV3Lowercase();
            if (lowercase != null && lowercase != value) {
              throw new IllegalArgumentException(
                  "Search V3 field '"
                      + rootFieldName
                      + "' contributors disagree on v3.lowercase: "
                      + entitySpec.getName()
                      + "."
                      + aspectSpec.getName()
                      + " "
                      + fieldSpec.getPath()
                      + " fieldType="
                      + resolved.getFieldType()
                      + " lowercase="
                      + value);
            }
            lowercase = value;
            contributors.add(fieldSpec);
          }
        }
      }
    }
    return contributors;
  }

  /**
   * {@code v3.lowercase} adds {@code <field>.lowercase}. Every contributor of the root must agree.
   * The default leaves the keyword case-sensitive.
   */
  @SuppressWarnings("unchecked")
  static void applyLowercaseSubfield(
      @Nonnull Map<String, Object> rootFieldMapping,
      @Nonnull String rootFieldName,
      @Nonnull List<SearchableFieldSpec> sourceFieldSpecs) {
    Boolean lowercase = null;
    for (SearchableFieldSpec fieldSpec : sourceFieldSpecs) {
      SearchableAnnotation resolved = fieldSpec.getSearchableAnnotation().resolvedForV3();
      boolean value = resolved.isV3Lowercase();
      if (lowercase != null && lowercase != value) {
        throw new IllegalArgumentException(
            "Search V3 field '" + rootFieldName + "' contributors disagree on v3.lowercase");
      }
      lowercase = value;
    }
    if (!Boolean.TRUE.equals(lowercase)
        || !KEYWORD_FIELD_TYPE.equals(rootFieldMapping.get(TYPE))
        || rootFieldMapping.containsKey(NORMALIZER)) {
      return;
    }
    Map<String, Object> fields = new HashMap<>();
    if (rootFieldMapping.get(FIELDS) instanceof Map<?, ?> existing) {
      existing.forEach((key, value) -> fields.put(String.valueOf(key), value));
    }
    fields.put(V3SearchFields.LOWERCASE, V3SearchFields.lowercaseKeywordField());
    rootFieldMapping.put(FIELDS, fields);
  }

  private static void applyProjectedRootFieldOptions(
      @Nonnull Map<String, Object> rootFieldMapping,
      @Nonnull List<SearchableFieldSpec> sourceFieldSpecs) {
    final boolean hasEagerGlobalOrdinals =
        sourceFieldSpecs.stream()
            .anyMatch(
                fieldSpec ->
                    fieldSpec.getSearchableAnnotation().getEagerGlobalOrdinals().orElse(false)
                        && isEagerGlobalOrdinalsSupported(
                            fieldSpec.getSearchableAnnotation().getFieldType()));
    if (hasEagerGlobalOrdinals) {
      putEagerGlobalOrdinals(rootFieldMapping);
    }
  }

  /**
   * Turns on eager global ordinals on the keyword root that filters and facets read. An object
   * mapping takes them on its {@code keyword} property instead.
   */
  @SuppressWarnings("unchecked")
  private static void putEagerGlobalOrdinals(@Nonnull Map<String, Object> fieldMapping) {
    if (fieldMapping.get(PROPERTIES) instanceof Map<?, ?> properties
        && properties.get(ESUtils.KEYWORD) instanceof Map<?, ?> keywordProperty) {
      ((Map<String, Object>) keywordProperty).put("eager_global_ordinals", true);
      return;
    }
    fieldMapping.put("eager_global_ordinals", true);
  }

  /** A raw URN is stored exactly. Its full-text identity is projected separately. */
  private static boolean isExactUrnValue(@Nonnull SearchableFieldSpec fieldSpec) {
    SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation().resolvedForV3();
    FieldType fieldType = annotation.getFieldType();
    if (fieldType == FieldType.URN || fieldType == FieldType.URN_PARTIAL) {
      return true;
    }
    return FieldMapping.of(annotation).stream()
        .anyMatch(mapping -> mapping.isRoot() && mapping.getType() == FieldMapping.Type.URN);
  }

  private static boolean isEagerGlobalOrdinalsSupported(@Nonnull final FieldType fieldType) {
    return fieldType == FieldType.KEYWORD
        || fieldType == FieldType.URN
        || fieldType == FieldType.URN_PARTIAL;
  }

  /**
   * Whether this source's own value belongs in the shared root copy. A source labelled elsewhere
   * reaches its label through its aspect copy. A root-level {@code copy_to} applies to every
   * document of the index, so carrying that label would also copy the values of the other sources
   * of the same root, which have no such label, into it.
   */
  private static boolean writesRootField(@Nonnull final SearchableFieldSpec fieldSpec) {
    final String fieldName = fieldSpec.getSearchableAnnotation().getFieldName();
    return fieldSpec
        .getSearchableAnnotation()
        .resolvedForV3()
        .indexedFieldName()
        .filter(label -> !label.equals(fieldName))
        .isEmpty();
  }

  private static void addSearchCopyToDestinations(
      @Nonnull Map<String, Object> rootFieldMapping,
      @Nonnull List<SearchableFieldSpec> sourceFieldSpecs,
      @Nonnull String rootFieldName,
      @Nonnull Set<SearchableFieldSpec> entityNameFallbacks) {
    final boolean exactUrnValue =
        !sourceFieldSpecs.isEmpty()
            && sourceFieldSpecs.stream().allMatch(MultiEntityMappingsBuilder::isExactUrnValue);
    // The parsed-name keyword under the aspect copies a URN. The raw value stays exact.
    if (exactUrnValue) {
      return;
    }
    final List<String> copyToDestinations =
        V3SearchFields.destinations(sourceFieldSpecs, entityNameFallbacks).stream()
            .map(V3SearchFields::path)
            .filter(destination -> !destination.equals(rootFieldName))
            .collect(Collectors.toList());

    if (!copyToDestinations.isEmpty()) {
      rootFieldMapping.put(COPY_TO, copyToDestinations);
      log.debug(
          "Adding copy_to destinations for root projection field '{}': {}",
          rootFieldName,
          copyToDestinations);
    }
  }

  /**
   * Gets Elasticsearch mappings for a single searchable field specification. This method creates
   * field mappings with appropriate type, indexing, and copy_to configurations based on the field's
   * annotations and conflict status.
   *
   * <p>This is a convenience method that calls the full version with empty conflict maps.
   *
   * @param searchableFieldSpec the field specification to create mappings for
   * @param aspectName the aspect name where this field is located
   * @return map containing the field mapping configuration
   */
  public static Map<String, Object> getMappingsForField(
      @Nonnull final SearchableFieldSpec searchableFieldSpec, @Nonnull final String aspectName) {
    return getMappingsForField(searchableFieldSpec, aspectName, true);
  }

  /**
   * Gets Elasticsearch mappings for a single searchable field specification. This method creates
   * comprehensive field mappings including:
   *
   * <ul>
   *   <li>Field type mapping based on annotations
   *   <li>Eager global ordinals configuration
   *   <li>Optional search label and entity field name copy_to fields
   *   <li>numValues field creation. A has* boolean is added separately when it copies into a label
   *   <li>SystemModifiedAt field creation
   * </ul>
   *
   * @param searchableFieldSpec the field specification to create mappings for
   * @param aspectName the aspect name where this field is located
   * @param fieldNameConflicts map of field names that have conflicts (optional)
   * @param fieldNameAliasConflicts map of field name aliases that have conflicts (optional)
   * @return map containing the field mapping configuration
   */
  public static Map<String, Object> getMappingsForField(
      @Nonnull final SearchableFieldSpec searchableFieldSpec,
      @Nonnull final String aspectName,
      @Nullable final Map<String, Set<String>> fieldNameConflicts,
      @Nullable final Map<String, Set<String>> fieldNameAliasConflicts) {
    return getMappingsForField(searchableFieldSpec, aspectName, true);
  }

  public static Map<String, Object> getMappingsForField(
      @Nonnull final SearchableFieldSpec searchableFieldSpec,
      @Nonnull final String aspectName,
      final boolean includeSearchCopyTo) {
    // Use the enhanced mapping that considers the underlying PDL field type for more precise
    // numeric types
    return buildFieldMappings(
        searchableFieldSpec,
        aspectName,
        includeSearchCopyTo,
        FieldTypeMapper.getMappingsForFieldType(
            searchableFieldSpec.getSearchableAnnotation().getFieldType(), searchableFieldSpec));
  }

  /**
   * Gets the mappings for a field's copy under {@code _aspects.<aspect>}, which stays unanalyzed
   * (see {@link FieldTypeMapper#mappingForAspectRoot}). A field also projected to the document root
   * leaves this copy unindexed unless {@code v3.source} re-enables index or doc values. A field
   * whose search label differs from its source name carries {@code copy_to} into that label, even
   * when another entity keeps a root with the same source name.
   */
  public static Map<String, Object> getAspectMappingsForField(
      @Nonnull final SearchableFieldSpec searchableFieldSpec, @Nonnull final String aspectName) {
    if (!searchableFieldSpec.getSearchableAnnotation().isV3Searchable()) {
      return Map.of();
    }
    SearchableAnnotation annotation = searchableFieldSpec.getSearchableAnnotation().resolvedForV3();
    FieldMapping root = FieldMapping.rootOf(FieldMapping.of(annotation));
    boolean copyToLabel =
        annotation
            .indexedFieldName()
            .filter(label -> !label.equals(annotation.getFieldName()))
            .isPresent();
    return buildFieldMappings(
        searchableFieldSpec,
        aspectName,
        copyToLabel,
        FieldTypeMapper.mappingForAspectRoot(root, searchableFieldSpec));
  }

  private static Map<String, Object> buildFieldMappings(
      @Nonnull final SearchableFieldSpec searchableFieldSpec,
      @Nonnull final String aspectName,
      final boolean includeSearchCopyTo,
      @Nonnull final Map<String, Object> fieldTypeMapping) {
    if (!searchableFieldSpec.getSearchableAnnotation().isV3Searchable()) {
      return Map.of();
    }
    FieldType fieldType = searchableFieldSpec.getSearchableAnnotation().getFieldType();
    String baseFieldName = searchableFieldSpec.getSearchableAnnotation().getFieldName();

    String actualFieldName = baseFieldName;

    log.debug(
        "Processing field '{}' of type '{}' for aspect '{}'", baseFieldName, fieldType, aspectName);

    Map<String, Object> mappings = new HashMap<>();
    Map<String, Object> mappingForField = new HashMap<>(fieldTypeMapping);

    if (includeSearchCopyTo) {
      addSearchCopyToDestinations(
          mappingForField, List.of(searchableFieldSpec), baseFieldName, Set.of());
    }

    // An unindexed aspect copy has no ordinals. copy_to on that copy still reaches the label.
    if (!Boolean.FALSE.equals(mappingForField.get(ESUtils.INDEX))) {
      // Handle eagerGlobalOrdinals - set eager_global_ordinals to true if specified and field type
      // is appropriate
      searchableFieldSpec
          .getSearchableAnnotation()
          .getEagerGlobalOrdinals()
          .ifPresent(
              eagerGlobalOrdinals -> {
                if (eagerGlobalOrdinals) {
                  // Only apply eager_global_ordinals to appropriate field types
                  if (fieldType == FieldType.KEYWORD
                      || fieldType == FieldType.URN
                      || fieldType == FieldType.URN_PARTIAL) {
                    putEagerGlobalOrdinals(mappingForField);
                    log.debug("Setting eager_global_ordinals=true for field '{}'", baseFieldName);
                  } else {
                    log.debug(
                        "Skipping eager_global_ordinals for field '{}' with field type '{}' (not supported)",
                        baseFieldName,
                        fieldType);
                  }
                }
              });
      applyProjectedRootFieldOptions(mappingForField, List.of(searchableFieldSpec));
    }

    // Create field directly under aspect name (not prefixed)
    // For MAP_ARRAY fields with "/$key" field name, use the schema field name instead
    String fieldName = actualFieldName;
    if ("/$key".equals(actualFieldName)
        && searchableFieldSpec.getSearchableAnnotation().getFieldType() == FieldType.MAP_ARRAY) {
      fieldName = FieldSpecUtils.getSchemaFieldName(searchableFieldSpec.getPath());
    }
    mappings.put(fieldName, mappingForField);

    // A has* boolean is mapped under the aspect only by copySharedHasValues, and only when it
    // copy_to's a search label. A field with no label has no boolean.
    searchableFieldSpec
        .getSearchableAnnotation()
        .getNumValuesFieldName()
        .ifPresent(
            numValuesFieldName -> {
              mappings.put(numValuesFieldName, ImmutableMap.of(TYPE, ESUtils.LONG_FIELD_TYPE));
            });

    // Add systemModifiedAt field if V3 still searches the V2 sidecar
    if (searchableFieldSpec.getSearchableAnnotation().resolvedForV3().isIncludeSystemModifiedAt()
        && ESUtils.getSystemModifiedAtFieldName(searchableFieldSpec).isPresent()) {
      String modifiedAtFieldName = ESUtils.getSystemModifiedAtFieldName(searchableFieldSpec).get();
      mappings.put(modifiedAtFieldName, ImmutableMap.of(TYPE, ESUtils.DATE_FIELD_TYPE));
    }

    return mappings;
  }

  /**
   * Gets mappings for a searchable reference field that references other entities. This method
   * creates nested mappings for referenced entity fields up to the specified depth. For depth 0,
   * creates a simple URN field. For depth > 0, creates nested object mappings containing the
   * referenced entity's searchable fields.
   *
   * @param entityRegistry entity registry for resolving referenced entity specifications
   * @param searchableRefFieldSpec the reference field specification
   * @param depth the maximum depth of nested references to include
   * @param aspectCopy whether the mapping is for the unanalyzed copy under {@code _aspects}
   * @param queriedByDefault whether full-text search reads the reference, as V2 does when every
   *     reference on the way to it is queried by default
   * @return map containing the reference field mapping configuration
   */
  /**
   * Depth to map for a searchable reference. Mirrors {@link
   * com.linkedin.metadata.search.transformer.SearchDocumentTransformer}'s V3 projection: leaves a
   * business attribute reference as a keyword URN unless expansion is enabled.
   */
  private int refDepth(@Nonnull final SearchableRefFieldSpec searchableRefFieldSpec) {
    SearchableRefAnnotation annotation = searchableRefFieldSpec.getSearchableRefAnnotation();
    if (!businessAttributeExpansionEnabled
        && BUSINESS_ATTRIBUTE_ENTITY_NAME.equals(annotation.getRefType())) {
      return 0;
    }
    return annotation.getDepth();
  }

  private Map<String, Object> getMappingForSearchableRefField(
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull final SearchableRefFieldSpec searchableRefFieldSpec,
      @Nonnull final int depth,
      final boolean aspectCopy,
      final boolean queriedByDefault) {
    Map<String, Object> mappings = new HashMap<>();
    Map<String, Object> mappingForField = new HashMap<>();
    Map<String, Object> mappingForProperty = new HashMap<>();

    String baseFieldName = searchableRefFieldSpec.getSearchableRefAnnotation().getFieldName();

    // The reference URN stays exact. A referenced name that is queried by default still copies
    // into other; the raw URN does not.
    final Map<String, Object> urnMapping =
        aspectCopy ? FieldTypeMapper.getMappingsForUrn() : Map.of(TYPE, ESUtils.KEYWORD_FIELD_TYPE);
    if (depth == 0) {
      mappings.put(baseFieldName, urnMapping);
      return mappings;
    }

    String entityType = searchableRefFieldSpec.getSearchableRefAnnotation().getRefType();
    EntitySpec entitySpec = entityRegistry.getEntitySpec(entityType);

    entitySpec
        .getSearchableFieldSpecs()
        .forEach(
            searchableFieldSpec ->
                mappingForField.putAll(
                    aspectCopy
                        ? getAspectMappingsForField(searchableFieldSpec, "ref_" + entityType)
                        : getMappingsForReferencedField(
                            searchableFieldSpec, entityType, queriedByDefault)));
    // Process searchable reference fields recursively
    for (SearchableRefFieldSpec refFieldSpec : entitySpec.getSearchableRefFieldSpecs()) {
      int configuredDepth = refDepth(refFieldSpec);
      int remainingDepth = Math.min(depth - 1, configuredDepth);

      Map<String, Object> refFieldMappings =
          getMappingForSearchableRefField(
              entityRegistry,
              refFieldSpec,
              remainingDepth,
              aspectCopy,
              queriedByDefault && refFieldSpec.getSearchableRefAnnotation().isQueryByDefault());

      mappingForField.putAll(refFieldMappings);
    }

    mappingForField.put("urn", urnMapping);
    mappingForProperty.put("properties", mappingForField);

    mappings.put(baseFieldName, mappingForProperty);
    return mappings;
  }

  /**
   * A referenced entity's field under a reference field. When full-text search reads the reference,
   * its string values queried by default copy into the root field {@code other}, as V2 searches
   * them at the reference's boost; never into the shared fields that name the referencing entity.
   */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> getMappingsForReferencedField(
      @Nonnull final SearchableFieldSpec searchableFieldSpec,
      @Nonnull final String entityType,
      final boolean queriedByDefault) {
    final Map<String, Object> mappings =
        getMappingsForField(searchableFieldSpec, "ref_" + entityType, false);
    final SearchableAnnotation annotation = searchableFieldSpec.getSearchableAnnotation();
    if (queriedByDefault
        && annotation.isQueryByDefault()
        && V3SearchFields.isStringFieldType(annotation.getFieldType())
        && annotation.getFieldType() != FieldType.URN
        && annotation.getFieldType() != FieldType.URN_PARTIAL
        && mappings.get(annotation.getFieldName()) instanceof Map<?, ?> fieldMapping) {
      final Map<String, Object> withCopyTo = new HashMap<>((Map<String, Object>) fieldMapping);
      withCopyTo.put(COPY_TO, List.of(V3SearchFields.path(V3SearchFields.OTHER)));
      mappings.put(annotation.getFieldName(), withCopyTo);
    }
    return mappings;
  }
}

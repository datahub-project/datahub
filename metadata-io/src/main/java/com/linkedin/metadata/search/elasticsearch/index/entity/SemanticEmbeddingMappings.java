package com.linkedin.metadata.search.elasticsearch.index.entity;

import com.google.common.collect.ImmutableMap;
import com.linkedin.metadata.config.search.ModelEmbeddingConfig;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.elasticsearch.client.shim.builder.es8.Es8SemanticIndexMapper;
import com.linkedin.metadata.search.elasticsearch.client.shim.builder.opensearch2.OpenSearch2SemanticIndexMapper;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim.SearchEngineType;
import com.linkedin.metadata.utils.elasticsearch.shim.SemanticIndexSpec;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Shared embedding field mappings and kNN index-setting dispatch used by V2 semantic sidecar
 * indices and document V3 root embeddings. Engine type comes from the target cluster's {@link
 * SearchClientShim} so split-cluster deploys (V3 on ES, V2 on OpenSearch, or the reverse) stay
 * consistent with that cluster.
 */
public final class SemanticEmbeddingMappings {

  public static final String EMBEDDINGS_FIELD = "embeddings";
  public static final String RESOLVED_TEXT_SHA256_FIELD = "resolvedTextSha256";
  public static final String SKIP_REASON_FIELD = "skipReason";
  public static final String SKIPPED_AT_FIELD = "skippedAt";

  /**
   * Root fields that {@code semanticContent} projects into a search document and that only the V2
   * semantic sidecar (or a V3 index) may hold. A V2 base entity index must never carry them: on
   * Elasticsearch 8 the dynamic mapping types {@code embeddings} as a {@code dense_vector} under a
   * plain object and rejects a document with more than one chunk.
   */
  public static final List<String> V2_BASE_EXCLUDED_ROOT_FIELDS =
      List.of(EMBEDDINGS_FIELD, SKIP_REASON_FIELD, SKIPPED_AT_FIELD);

  private SemanticEmbeddingMappings() {}

  /**
   * True when semantic search is on, models are configured, and {@code entityName} is in {@code
   * enabledEntities}.
   */
  public static boolean isEnabledForEntity(
      @Nullable SemanticSearchConfiguration semanticConfig, @Nullable String entityName) {
    if (semanticConfig == null
        || !semanticConfig.isEnabled()
        || entityName == null
        || entityName.isEmpty()) {
      return false;
    }
    Set<String> enabledEntities = semanticConfig.getEnabledEntities();
    if (enabledEntities == null || !enabledEntities.contains(entityName)) {
      return false;
    }
    Map<String, ModelEmbeddingConfig> models = semanticConfig.getModels();
    return models != null && !models.isEmpty();
  }

  /**
   * Prefix-independent match for a V3 entity index whose search-group / entity key is {@code
   * entityName} (e.g. {@code documentindex_v3}, {@code prod_documentindex_v3}).
   */
  public static boolean isV3IndexForEntity(@Nullable String indexName, @Nonnull String entityName) {
    if (indexName == null) {
      return false;
    }
    String suffix = entityName + "index_v3";
    return indexName.equals(suffix) || indexName.endsWith("_" + suffix);
  }

  /**
   * True when semantic search is on for at least one entity and a model is configured. The V3
   * mapping is one document applied to every index, so that entity's vector field is on every
   * index, including entities that do not store vectors.
   */
  public static boolean enabledForAnyEntity(@Nullable SemanticSearchConfiguration semanticConfig) {
    if (semanticConfig == null || !semanticConfig.isEnabled()) {
      return false;
    }
    Set<String> enabledEntities = semanticConfig.getEnabledEntities();
    if (enabledEntities == null || enabledEntities.isEmpty()) {
      return false;
    }
    Map<String, ModelEmbeddingConfig> models = semanticConfig.getModels();
    return models != null && !models.isEmpty();
  }

  public static boolean isSemanticEnabledV3Index(
      @Nullable SemanticSearchConfiguration semanticConfig, @Nullable String indexName) {
    if (semanticConfig == null || indexName == null || !enabledForAnyEntity(semanticConfig)) {
      return false;
    }
    Set<String> enabledEntities = semanticConfig.getEnabledEntities();
    if (enabledEntities == null) {
      return false;
    }
    for (String entityName : enabledEntities) {
      if (isV3IndexForEntity(indexName, entityName)) {
        return true;
      }
    }
    return false;
  }

  /**
   * True when any of {@code entitySpecs}, the entity types stored in one V3 index, is enabled for
   * semantic search. Unlike {@link #isSemanticEnabledV3Index} this does not read the index name, so
   * it holds when a search group puts several entity types in one index.
   */
  public static boolean holdsSemanticEnabledEntity(
      @Nullable SemanticSearchConfiguration semanticConfig,
      @Nonnull Collection<EntitySpec> entitySpecs) {
    return entitySpecs.stream()
        .anyMatch(spec -> isEnabledForEntity(semanticConfig, spec.getName()));
  }

  /**
   * OpenSearch (including OS 3) uses index-level {@code knn: true}. Elasticsearch 8/9 reject that
   * setting because {@code dense_vector} handles kNN at the field level.
   */
  public static boolean shouldEnableIndexLevelKnn(@Nullable SearchClientShim<?> searchClientShim) {
    if (searchClientShim == null) {
      return true;
    }
    return searchClientShim.getEngineType().isOpenSearch();
  }

  @Nonnull
  public static Map<String, Object> provenanceRootMappings() {
    return ImmutableMap.of(
        RESOLVED_TEXT_SHA256_FIELD,
        ImmutableMap.of("type", "keyword"),
        SKIP_REASON_FIELD,
        ImmutableMap.of("type", "keyword"),
        SKIPPED_AT_FIELD,
        ImmutableMap.of("type", "date"),
        "refreshMarker",
        ImmutableMap.of("type", "object", "enabled", false));
  }

  /**
   * Builds the {@code embeddings} field mapping ({@code properties} keyed by model) using the same
   * mappers as the V2 semantic sidecar.
   */
  @Nonnull
  @SuppressWarnings("unchecked")
  public static Map<String, Object> buildEmbeddingFieldConfig(
      @Nonnull SemanticSearchConfiguration semanticConfig,
      @Nullable SearchClientShim<?> searchClientShim) {
    SearchEngineType engineType =
        searchClientShim != null ? searchClientShim.getEngineType() : SearchEngineType.OPENSEARCH_2;

    Map<String, Object> modelProperties = new HashMap<>();

    for (Map.Entry<String, ModelEmbeddingConfig> entry : semanticConfig.getModels().entrySet()) {
      String modelKey = entry.getKey();
      ModelEmbeddingConfig modelConfig = entry.getValue();

      String translatedSimilarity = translateSpaceType(modelConfig.getSpaceType(), engineType);

      SemanticIndexSpec spec =
          SemanticIndexSpec.builder()
              .indexName("semantic")
              .modelKey(modelKey)
              .vectorDimension(modelConfig.getVectorDimension())
              .similarity(translatedSimilarity)
              .hnswM(modelConfig.getM())
              .hnswEfConstruction(modelConfig.getEfConstruction())
              .knnEngine(modelConfig.getKnnEngine())
              .build();

      Map<String, Object> fullMapping;
      if (usesEs8VectorMappings(engineType)) {
        fullMapping = Es8SemanticIndexMapper.build(spec);
      } else {
        fullMapping = OpenSearch2SemanticIndexMapper.build(spec);
      }

      Map<String, Object> topProps = (Map<String, Object>) fullMapping.get("properties");
      Map<String, Object> embeddingsField = (Map<String, Object>) topProps.get("embeddings");
      Map<String, Object> embeddingsProps = (Map<String, Object>) embeddingsField.get("properties");
      Map<String, Object> modelEntry = (Map<String, Object>) embeddingsProps.get(modelKey);

      Map<String, Object> modelEntryProps =
          new HashMap<>((Map<String, Object>) modelEntry.get("properties"));
      modelEntryProps.put("sourceTextSha256", ImmutableMap.of("type", "keyword"));
      modelEntryProps.put("vectorState", ImmutableMap.of("type", "keyword"));
      modelEntryProps.put("workState", ImmutableMap.of("type", "keyword"));
      modelEntryProps.put("stateReason", ImmutableMap.of("type", "keyword"));
      modelEntryProps.put("policyVersion", ImmutableMap.of("type", "keyword"));
      modelEntryProps.put("contentHash", ImmutableMap.of("type", "keyword"));
      modelEntryProps.put("current", ImmutableMap.of("type", "boolean"));
      modelEntryProps.put("partial", ImmutableMap.of("type", "boolean"));
      modelEntryProps.put("dirty", ImmutableMap.of("type", "boolean"));
      modelEntryProps.put("generatedAt", ImmutableMap.of("type", "date"));
      modelEntryProps.put("refreshMarker", ImmutableMap.of("type", "object", "enabled", false));
      Map<String, Object> augmentedModelEntry = new HashMap<>(modelEntry);
      augmentedModelEntry.put("properties", modelEntryProps);
      // Writers retain model metadata in _source; only declared search fields should be indexed.
      augmentedModelEntry.put("dynamic", false);

      modelProperties.put(modelKey, augmentedModelEntry);
    }

    return ImmutableMap.of("properties", modelProperties);
  }

  static boolean usesEs8VectorMappings(@Nonnull SearchEngineType engine) {
    return engine.requiresEs8JavaClient();
  }

  /**
   * Translates a space-type string between OpenSearch and Elasticsearch 8 vocabulary.
   *
   * <p>OpenSearch uses {@code cosinesimil} / {@code l2} / {@code innerproduct}; ES 8 uses {@code
   * cosine} / {@code l2_norm} / {@code dot_product}. Because application.yaml ships model configs
   * for both engines, the configured value may be in either vocabulary — this method normalises it
   * for the target engine in both directions.
   */
  static String canonicalSpaceType(@Nonnull String spaceType) {
    String canonical = spaceType.trim().toLowerCase(Locale.ROOT);
    return switch (canonical) {
      case "cosinesimil", "cosine", "l2", "l2_norm", "innerproduct", "dotproduct", "dot_product" ->
          canonical;
      default ->
          throw new IllegalArgumentException("Unsupported semantic space type '" + spaceType + "'");
    };
  }

  static String translateSpaceType(@Nonnull String spaceType, @Nonnull SearchEngineType engine) {
    String canonical = canonicalSpaceType(spaceType);
    if (usesEs8VectorMappings(engine)) {
      return switch (canonical) {
        case "cosinesimil" -> "cosine";
        case "l2" -> "l2_norm";
        case "innerproduct", "dotproduct" -> "dot_product";
        default -> canonical;
      };
    }
    return switch (canonical) {
      case "cosine" -> "cosinesimil";
      case "l2_norm" -> "l2";
      case "dot_product", "dotproduct" -> "innerproduct";
      default -> canonical;
    };
  }
}

package com.linkedin.metadata.search.semantic;

import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.ModelEmbeddingConfig;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.AggregationMetadataArray;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.api.SearchDocFieldFetchConfig;
import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.Es8SearchClientShim;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.OpenSearchSearchClientShim;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.SemanticEmbeddingMappings;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.EntitySearchIndexResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.embedding.EmbeddingProvider;
import com.linkedin.metadata.search.embedding.EmbeddingTaskType;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.search.utils.SearchResultUtils;
import com.linkedin.metadata.utils.SearchUtil;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim.SearchEngineType;
import com.linkedin.metadata.utils.elasticsearch.shim.KnnSearchRequest;
import com.linkedin.metadata.utils.elasticsearch.shim.KnnSearchResponse;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.opensearch.index.query.BoolQueryBuilder;

/**
 * Semantic search service that issues approximate nearest-neighbour (kNN) queries against semantic
 * indices containing nested vector fields.
 *
 * <p>Engine support is provided through {@link SearchClientShim}: the concrete shim implementation
 * determines which search engine backs the deployment:
 *
 * <ul>
 *   <li><b>Elasticsearch 8</b> — uses the native {@code knn} clause inside a {@code nested} query.
 *       Filters are placed inside the {@code knn} block (pre-filtering). Index mappings use {@code
 *       dense_vector} with a similarity metric derived from the configured space type.
 *   <li><b>OpenSearch 2</b> — issues kNN requests via the low-level REST client, which is required
 *       because the high-level client does not natively support kNN with nested vector fields.
 *       Index mappings use {@code knn_vector} with the k-NN plugin method block.
 * </ul>
 *
 * <p>REQUIREMENTS:
 *
 * <ul>
 *   <li>Elasticsearch 8.18+, or OpenSearch 2.17.0+ (for pre-filtering support with nested kNN
 *       vectors). A model that uses faiss cosine needs OpenSearch 2.19+. {@link
 *       #requireSupportedV3Engine} enforces that floor on the Search V3 client when semantic reads
 *       are on V3. An unreadable engine version does not fail startup.
 *   <li>Semantic indices with nested vector fields at {@code
 *       embeddings.{modelEmbeddingKey}.chunks.vector}
 * </ul>
 *
 * <p>Implementation details:
 *
 * <ul>
 *   <li>No caching
 *   <li>No hybrid search (semantic only)
 *   <li>Filters pre-filter the kNN traversal (see below)
 *   <li>Oversamples candidates and slices in-memory for stable pagination (skip/take)
 * </ul>
 *
 * <p>Filter placement: both engines place filters inside the kNN clause ({@code filter} parameter).
 * There they apply to the parent documents of the nested vectors, before the approximate
 * nearest-neighbour traversal (pre-filtering), so non-matching documents cannot crowd matching ones
 * out of the top k.
 *
 * <p>Stable pagination note: We request {@code k >= ceil((from + pageSize) * oversampleFactor)} to
 * ensure that, after pre-filtering and any deduplication, there are at least {@code from +
 * pageSize} candidates available to slice {@code [from, from + pageSize)} without re-issuing the
 * query. With pre-filtering, a small oversampleFactor (e.g., 1.2) is typically sufficient.
 *
 * <p>Result shape parity: We intentionally populate {@link
 * com.linkedin.metadata.search.SearchEntity} fields similarly to the keyword path implemented by
 * {@code com.linkedin.metadata.search.elasticsearch.query.request.SearchRequestHandler#getResult}:
 * entity (URN), score (backend score), features (SEARCH_BACKEND_SCORE and QUERY_COUNT when
 * available), and extraFields (stringified copy of {@code _source}).
 *
 * <p>Index selection: kNN reads the same index family as keyword search. With keyword reads on V2
 * it uses the V2 semantic indices ({@code <entity>index_v2_semantic}). With keyword reads on V3 and
 * semantic search on, it uses the V3 index for each enabled entity. That mapping carries {@code
 * embeddings} on every index, including a shared search group. Hits in a shared index are limited
 * to the requested entity types.
 *
 * <p>Matched fields/highlighting are not set in semantic mode v1. The keyword path derives {@code
 * matchedFields} from highlight fragments, but we do not request highlighting for semantic queries
 * and clients are expected to suppress highlights in this mode. Facets are attached by the caller
 * (see {@code SearchService}) using a parallel keyword aggregation to maintain parity with existing
 * consumers.
 */
@Slf4j
public class SemanticEntitySearchService implements SemanticEntitySearch {

  private static final String EMBEDDINGS_PREFIX = "embeddings.";
  private static final String CHUNKS_SUFFIX = ".chunks";
  private static final String VECTOR_SUFFIX = ".vector";
  private static final double DEFAULT_OVERSAMPLE_FACTOR = 1.2d; // Lower for pre-filtering
  private static final int MAX_K = 500;
  private static final String DEFAULT_MODEL_EMBEDDING_KEY = "text_embedding_3_large";
  private final SearchClientShim<?> searchClient;
  private final EmbeddingProvider embeddingProvider;
  private final QueryFilterRewriteChain queryFilterRewriteChain;
  private final MappingsBuilder mappingsBuilder;
  private final String modelEmbeddingKey;
  private final String nestedPath;
  private final String vectorField;
  private final int expectedVectorDimension;
  @Nullable private final EntityIndexConfiguration entityIndexConfiguration;

  /**
   * Constructs a semantic entity search service with the default model embedding key.
   *
   * <p>The concrete {@link SearchClientShim} implementation determines which search engine is used
   * (Elasticsearch 8 or OpenSearch 2) and dispatches queries accordingly.
   *
   * @param searchClient shim abstraction over the underlying search cluster
   * @param embeddingProvider provider capable of generating query embeddings
   * @param mappingsBuilder mappings builder for the semantic indices
   */
  public SemanticEntitySearchService(
      @Nonnull SearchClientShim<?> searchClient,
      @Nonnull EmbeddingProvider embeddingProvider,
      @Nonnull MappingsBuilder mappingsBuilder) {
    this(searchClient, embeddingProvider, mappingsBuilder, DEFAULT_MODEL_EMBEDDING_KEY);
  }

  /**
   * Constructs a semantic entity search service with a custom model embedding key.
   *
   * <p>The concrete {@link SearchClientShim} implementation determines which search engine is used
   * (Elasticsearch 8 or OpenSearch 2) and dispatches queries accordingly.
   *
   * @param searchClient shim abstraction over the underlying search cluster
   * @param embeddingProvider provider capable of generating query embeddings
   * @param mappingsBuilder mappings builder for the semantic indices
   * @param modelEmbeddingKey the model embedding key (e.g., "cohere_embed_v3",
   *     "text_embedding_3_small")
   */
  public SemanticEntitySearchService(
      @Nonnull SearchClientShim<?> searchClient,
      @Nonnull EmbeddingProvider embeddingProvider,
      @Nonnull MappingsBuilder mappingsBuilder,
      @Nonnull String modelEmbeddingKey) {
    this(searchClient, embeddingProvider, mappingsBuilder, modelEmbeddingKey, 0, null);
  }

  /**
   * Constructs a semantic entity search service that validates query embedding dimensions.
   *
   * @param searchClient shim abstraction over the underlying search cluster
   * @param embeddingProvider provider capable of generating query embeddings
   * @param mappingsBuilder mappings builder for the semantic indices
   * @param modelEmbeddingKey the model embedding key (e.g., "cohere_embed_v3")
   * @param expectedVectorDimension configured mapping dimension for the model; 0 disables the check
   */
  public SemanticEntitySearchService(
      @Nonnull SearchClientShim<?> searchClient,
      @Nonnull EmbeddingProvider embeddingProvider,
      @Nonnull MappingsBuilder mappingsBuilder,
      @Nonnull String modelEmbeddingKey,
      int expectedVectorDimension) {
    this(
        searchClient,
        embeddingProvider,
        mappingsBuilder,
        modelEmbeddingKey,
        expectedVectorDimension,
        null);
  }

  /**
   * Constructs a semantic entity search service that can read Search V3 entity indices.
   *
   * @param searchClient shim for the V2 semantic indices (the {@code semantic} component)
   * @param embeddingProvider provider capable of generating query embeddings
   * @param mappingsBuilder mappings builder for the semantic indices
   * @param modelEmbeddingKey the model embedding key (e.g., "cohere_embed_v3")
   * @param entityIndexConfiguration V2/V3 index flags and semantic settings; null keeps every read
   *     on the V2 semantic indices
   */
  public SemanticEntitySearchService(
      @Nonnull SearchClientShim<?> searchClient,
      @Nonnull EmbeddingProvider embeddingProvider,
      @Nonnull MappingsBuilder mappingsBuilder,
      @Nonnull String modelEmbeddingKey,
      @Nullable EntityIndexConfiguration entityIndexConfiguration) {
    this(
        searchClient,
        embeddingProvider,
        mappingsBuilder,
        modelEmbeddingKey,
        0,
        entityIndexConfiguration);
  }

  /**
   * Constructs a semantic entity search service with both the embedding dimension guard and Search
   * V3 read support.
   *
   * @param searchClient shim for the V2 semantic indices (the {@code semantic} component)
   * @param embeddingProvider provider capable of generating query embeddings
   * @param mappingsBuilder mappings builder for the semantic indices
   * @param modelEmbeddingKey the model embedding key (e.g., "cohere_embed_v3")
   * @param expectedVectorDimension configured mapping dimension for the model; 0 disables the check
   * @param entityIndexConfiguration V2/V3 index flags and semantic settings; null keeps every read
   *     on the V2 semantic indices
   */
  public SemanticEntitySearchService(
      @Nonnull SearchClientShim<?> searchClient,
      @Nonnull EmbeddingProvider embeddingProvider,
      @Nonnull MappingsBuilder mappingsBuilder,
      @Nonnull String modelEmbeddingKey,
      int expectedVectorDimension,
      @Nullable EntityIndexConfiguration entityIndexConfiguration) {
    this.searchClient = Objects.requireNonNull(searchClient, "searchClientShim");
    this.embeddingProvider = Objects.requireNonNull(embeddingProvider, "embeddingProvider");
    // Initialize with empty chain for POC - in production this would be injected
    this.queryFilterRewriteChain = QueryFilterRewriteChain.EMPTY;
    this.mappingsBuilder = Objects.requireNonNull(mappingsBuilder, "mappingsBuilder");
    this.modelEmbeddingKey = Objects.requireNonNull(modelEmbeddingKey, "modelEmbeddingKey");
    this.expectedVectorDimension = expectedVectorDimension;
    this.nestedPath = EMBEDDINGS_PREFIX + modelEmbeddingKey + CHUNKS_SUFFIX;
    this.vectorField = nestedPath + VECTOR_SUFFIX;
    this.entityIndexConfiguration = entityIndexConfiguration;
    log.info(
        "SemanticEntitySearchService initialized with modelEmbeddingKey={}, nestedPath={}, vectorField={}",
        modelEmbeddingKey,
        nestedPath,
        vectorField);
  }

  /**
   * Execute semantic search against the semantic indices for the provided entities.
   *
   * @param opContext operation context (auth, flags, registries)
   * @param entityNames list of entity type names whose semantic indices should be searched
   * @param input raw query text to embed for kNN
   * @param postFilters optional document-level filters, applied inside the kNN clause
   * @param sortCriterion optional sort criterion (semantic v1 typically ignores custom sort)
   * @param from zero-based starting offset for pagination on the ranked candidate list
   * @param pageSize requested number of results per page; when null, defaults are applied
   *     internally
   * @return a {@link SearchResult} containing paginated, semantically ranked entities and metadata
   */
  @Nonnull
  @Override
  public SearchResult search(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nonnull String input,
      @Nullable Filter postFilters,
      @Nullable SortCriterion sortCriterion,
      int from,
      @Nullable Integer pageSize) {
    // 1) Map entity names to the indices holding their vectors: the V3 index for each enabled
    // entity when keyword reads use V3 (one shared index may hold several types), otherwise the
    // V2 semantic indices
    final boolean readV3 = shouldReadSemanticV3(entityIndexConfiguration);
    final Map<String, String> v3IndicesByEntity =
        readV3
            ? v3SemanticIndices(
                opContext,
                entityNames,
                Objects.requireNonNull(entityIndexConfiguration).getSemanticSearch())
            : Map.of();
    List<String> indices =
        readV3
            ? new ArrayList<>(new LinkedHashSet<>(v3IndicesByEntity.values()))
            : entityNames.stream()
                .map(
                    entity -> {
                      String baseIndex =
                          opContext
                              .getSearchContext()
                              .getIndexConvention()
                              .getEntityIndexName(opContext, entity);
                      return appendSemanticSuffix(baseIndex);
                    })
                .collect(Collectors.toList());

    if (indices.isEmpty()) {
      int normalizedPageSize = pageSize != null ? pageSize : 10;
      return emptyResult(from, normalizedPageSize);
    }

    // 2) Generate query embedding
    // TODO: Make model configurable
    float[] queryEmbedding = embeddingProvider.embed(input, null, EmbeddingTaskType.QUERY);
    if (expectedVectorDimension > 0 && queryEmbedding.length != expectedVectorDimension) {
      throw new IllegalStateException(
          "Embedding provider returned "
              + queryEmbedding.length
              + " dimensions for model '"
              + modelEmbeddingKey
              + "'; configured mapping expects "
              + expectedVectorDimension);
    }

    // 3) Get entity specs to extract field types
    List<EntitySpec> entitySpecs =
        entityNames.stream()
            .map(
                name -> {
                  try {
                    return opContext.getEntityRegistry().getEntitySpec(name);
                  } catch (Exception e) {
                    log.warn("Failed to get entity spec for {}, using empty field types", name, e);
                    return null;
                  }
                })
            .filter(Objects::nonNull)
            .collect(Collectors.toList());

    // 4) Build searchable field types from entity specs
    Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes =
        !entitySpecs.isEmpty()
            ? ESUtils.buildSearchableFieldTypes(opContext.getEntityRegistry(), mappingsBuilder)
            : new HashMap<>();

    if (searchableFieldTypes.isEmpty()) {
      log.warn(
          "No searchable field types found for entities {}. Numeric filters may not work correctly.",
          entityNames);
    }

    // 5) Transform virtual filters (like _entityType) to actual index fields: _index filters with
    // the _semantic suffix on V2, V3 entity index names on V3
    final IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    Filter transformedFilters = null;
    if (postFilters != null) {
      transformedFilters =
          readV3
              ? toV3Filter(opContext, postFilters)
              : SearchUtil.transformFilterForEntities(
                  opContext, postFilters, new SemanticIndexConvention(indexConvention));
    }

    // 6) Build filters using ESUtils with proper field types
    // Built even with no filter, so the latest-version/snapshot clause still applies. A query with
    // no clauses is left out, so an unfiltered kNN search stays unfiltered.
    final BoolQueryBuilder filterQuery =
        ESUtils.buildFilterQuery(
            transformedFilters,
            false, // not timeseries
            searchableFieldTypes,
            opContext,
            queryFilterRewriteChain,
            readV3 && !entitySpecs.isEmpty() ? new SearchFieldResolver(entitySpecs) : null);
    Map<String, Object> finalFilterMap =
        transformedFilters != null
            ? ESUtils.buildFilterMap(
                // Use the new method that delegates to buildFilterQuery
                transformedFilters, // Use transformed filters instead of raw postFilters
                false, // not timeseries
                searchableFieldTypes,
                opContext,
                queryFilterRewriteChain,
                readV3 && !entitySpecs.isEmpty() ? new SearchFieldResolver(entitySpecs) : null,
                entityNames)
            : null;
    // A shared V3 index holds every entity in its search group. The index name does not identify
    // the type, so restrict hits to the types this call asked for. An entity-named index already
    // identifies the type.
    if (readV3 && searchesSharedIndex(opContext, v3IndicesByEntity)) {
      finalFilterMap =
          andFilters(
              finalFilterMap,
              Map.of(
                  "terms",
                  Map.of(
                      SearchUtil.INDEX_VIRTUAL_FIELD,
                      new ArrayList<>(v3IndicesByEntity.keySet()))));
    }

    // Calculate k for oversampling
    int normalizedPageSize = pageSize != null ? pageSize : 10;
    int needed = from + normalizedPageSize;
    int k =
        Math.max(
            normalizedPageSize,
            Math.min(MAX_K, (int) Math.ceil(needed * DEFAULT_OVERSAMPLE_FACTOR)));

    // 7) Build field set using same logic as keyword search
    Set<String> fieldsToFetch =
        SearchDocFieldFetchConfig.resolve(
            SearchDocFieldFetchConfig.DEFAULT_FIELDS_TO_FETCH_ON_SEARCH,
            opContext.getSearchContext().getSearchFlags());

    // 8) Execute kNN query via the engine-specific SearchClientShim path. V3 indices live on the
    // Search V3 cluster, which may differ from the semantic component's cluster.
    SearchClientShim<?> client =
        readV3 ? SearchClients.forComponent(opContext, SearchComponent.SEARCH_V3) : searchClient;
    List<SearchEntity> hits =
        executeKnn(
            opContext,
            client,
            opContext.getObjectMapper(),
            indices,
            queryEmbedding,
            k,
            finalFilterMap,
            fieldsToFetch);

    // Apply relevance floor: drop hits scoring below minScore so a caller (e.g. an agent) can
    // abstain rather than surface weak matches. Post-kNN filtering keeps this engine-agnostic
    // across the ES8 and OpenSearch shims.
    final com.linkedin.metadata.query.SearchFlags searchFlags =
        opContext.getSearchContext().getSearchFlags();
    final Float minScore = searchFlags != null ? searchFlags.getMinScore() : null;
    if (minScore != null) {
      hits =
          hits.stream()
              .filter(h -> h.getScore() != null && h.getScore() >= minScore)
              .collect(Collectors.toList());
    }

    // 9) Slice [from, from+pageSize)
    if (from >= hits.size()) {
      return emptyResult(from, normalizedPageSize);
    }
    int to = Math.min(hits.size(), from + normalizedPageSize);
    List<SearchEntity> page = hits.subList(from, to);

    // 10) Build SearchResult following keyword search pattern
    // Note: For k-NN, numEntities represents the total candidates found (after filtering),
    // not total documents in index. With track_total_hits=false, hits.size() is our best estimate.
    SearchResultMetadata metadata =
        new SearchResultMetadata().setAggregations(new AggregationMetadataArray());
    return new SearchResult()
        .setEntities(new SearchEntityArray(page))
        .setMetadata(metadata)
        .setFrom(from)
        .setPageSize(normalizedPageSize)
        .setNumEntities(hits.size());
  }

  /**
   * Appends the semantic index suffix to the provided base index name.
   *
   * @param baseIndex base index name (e.g., datasetindex_v2)
   * @return semantic index name (e.g., datasetindex_v2_semantic)
   */
  private static String appendSemanticSuffix(String baseIndex) {
    return baseIndex + "_semantic";
  }

  /**
   * True when kNN reads V3 entity indices instead of the V2 semantic indices: semantic search is on
   * and keyword search reads V3. With both V2 and V3 on, that is {@code keywordReadEnabled}. With
   * V2 off and V3 on, keyword reads are already on V3.
   */
  public static boolean shouldReadSemanticV3(@Nullable EntityIndexConfiguration entityIndex) {
    return entityIndex != null
        && entityIndex.getSemanticSearch() != null
        && entityIndex.getSemanticSearch().isEnabled()
        && EntitySearchIndexResolver.shouldReadV3(entityIndex);
  }

  /**
   * Fails startup when semantic search is enabled but neither index family can serve it. V2
   * semantic indices need V2 on. V3 serves semantic reads when keyword search reads V3.
   */
  public static void requireSemanticIndexTarget(@Nullable EntityIndexConfiguration entityIndex) {
    if (entityIndex == null
        || entityIndex.getSemanticSearch() == null
        || !entityIndex.getSemanticSearch().isEnabled()) {
      return;
    }
    boolean v2Enabled = entityIndex.getV2() != null && entityIndex.getV2().isEnabled();
    if (v2Enabled || shouldReadSemanticV3(entityIndex)) {
      return;
    }
    throw new IllegalStateException(
        "elasticsearch.entityIndex.semanticSearch.enabled needs a semantic index to read: set"
            + " elasticsearch.entityIndex.v2.enabled=true, or turn on Search V3"
            + " (elasticsearch.entityIndex.v3.enabled=true, with V2 off or"
            + " elasticsearch.entityIndex.v3.keywordReadEnabled=true)");
  }

  /**
   * Refuses Search V3 semantic reads on an engine below the V2 semantic floor: OpenSearch 2.17+, or
   * 2.19+ when a model uses faiss cosine, and Elasticsearch 8.18+. The old OpenSearch 3.5 refusal
   * was for k-NN pre-filters under {@code _aspects}. Those filters are top-level fields now. An
   * unreadable version is skipped. {@code getEngineVersion} returns {@code "unknown"} when cluster
   * info is restricted, and that is not evidence of an old engine.
   */
  public static void requireSupportedV3Engine(
      @Nullable EntityIndexConfiguration entityIndex, @Nonnull SearchClientShim<?> v3Client) {
    if (v3Client == null || !shouldReadSemanticV3(entityIndex)) {
      return;
    }
    SearchEngineType engine = v3Client.getEngineType();
    if (engine == null || engine == SearchEngineType.UNKNOWN) {
      return;
    }
    String version = null;
    try {
      version = v3Client.getEngineVersion();
    } catch (IOException e) {
      version = null;
    }
    if (version == null || version.isBlank() || "unknown".equals(version)) {
      log.warn("Unable to read the Search V3 engine version; skipping the semantic version check");
      return;
    }
    if (engine.isOpenSearch()) {
      OpenSearchSearchClientShim.assertSemanticSearchSupported(
          version, faissCosineConfigured(entityIndex));
      return;
    }
    if (engine.isElasticsearch()) {
      Es8SearchClientShim.assertSemanticSearchSupported(version);
    }
  }

  /** True when any configured model stores faiss cosine vectors, which need OpenSearch 2.19+. */
  private static boolean faissCosineConfigured(@Nonnull EntityIndexConfiguration entityIndex) {
    SemanticSearchConfiguration semanticSearch = entityIndex.getSemanticSearch();
    if (semanticSearch == null || semanticSearch.getModels() == null) {
      return false;
    }
    for (ModelEmbeddingConfig model : semanticSearch.getModels().values()) {
      if (model == null || model.getKnnEngine() == null || model.getSpaceType() == null) {
        continue;
      }
      String spaceType = model.getSpaceType().trim();
      if ("faiss".equalsIgnoreCase(model.getKnnEngine().trim())
          && ("cosine".equalsIgnoreCase(spaceType) || "cosinesimil".equalsIgnoreCase(spaceType))) {
        return true;
      }
    }
    return false;
  }

  /** V3 facet and View filters are top-level, so they are not limited to OpenSearch 3.5+. */
  public static boolean supportsV3SemanticFilters(@Nonnull SearchClientShim<?> client) {
    return client != null;
  }

  /**
   * V3 indices that can serve kNN for {@code entityNames}, keyed by canonical entity name. The
   * embeddings mapping is on every V3 index when semantic search is enabled, so an entity in a
   * shared search group is searched there. An entity type that is not in {@code enabledEntities} is
   * omitted. Callers that query the index list should distinct it: several entity types can share
   * one index.
   */
  @Nonnull
  public static Map<String, String> v3SemanticIndices(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<String> entityNames,
      @Nullable SemanticSearchConfiguration semanticConfig) {
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    Map<String, String> indices = new LinkedHashMap<>();
    for (String entityName : entityNames) {
      EntitySpec entitySpec;
      try {
        entitySpec = opContext.getEntityRegistry().getEntitySpec(entityName);
      } catch (Exception e) {
        log.warn("Skipping unknown entity type {} for semantic search", entityName);
        continue;
      }
      if (!SemanticEmbeddingMappings.isEnabledForEntity(semanticConfig, entitySpec.getName())) {
        continue;
      }
      String indexKey = V3IndexKeys.resolve(entitySpec);
      indices.put(entitySpec.getName(), indexConvention.getEntityIndexNameV3(opContext, indexKey));
    }
    return indices;
  }

  /**
   * Adapts a filter to the V3 mapping. {@code _entityType} on an entity that has its own V3 index
   * becomes an {@code _index} filter, resolved like the V2 rewrite (underscores dropped, case
   * ignored), because GraphQL sends {@code DOCUMENT} while the index name is {@code document}. An
   * entity in a shared search group keeps {@code _entityType}: the index name is the group, and
   * several types share it. The stored value is the registry entity name. Other fields keep their
   * V2 names: the V3 filter builder resolves a {@code .keyword} name to the root field.
   */
  @Nonnull
  private static Filter toV3Filter(@Nonnull OperationContext opContext, @Nonnull Filter filter) {
    if (filter.getOr() == null) {
      if (filter.getCriteria() == null) {
        return filter;
      }
      // Deprecated single-conjunction form
      filter =
          new Filter()
              .setOr(
                  new ConjunctiveCriterionArray(
                      new ConjunctiveCriterion().setAnd(filter.getCriteria())));
    }
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    ConjunctiveCriterionArray or = new ConjunctiveCriterionArray();
    for (ConjunctiveCriterion conjunction : filter.getOr()) {
      CriterionArray and = new CriterionArray();
      for (Criterion criterion : conjunction.getAnd()) {
        if (!StringUtils.removeEnd(criterion.getField(), ESUtils.KEYWORD_SUFFIX)
            .equalsIgnoreCase(SearchUtil.INDEX_VIRTUAL_FIELD)) {
          and.add(criterion);
          continue;
        }
        List<String> indexNames = new ArrayList<>();
        List<String> entityTypeNames = new ArrayList<>();
        boolean sharedIndex = false;
        for (String value : criterion.getValues()) {
          try {
            EntitySpec entitySpec =
                opContext.getEntityRegistry().getEntitySpec(String.join("", value.split("_")));
            String indexKey = V3IndexKeys.resolve(entitySpec);
            sharedIndex = sharedIndex || !indexKey.equals(entitySpec.getName());
            indexNames.add(indexConvention.getEntityIndexNameV3(opContext, indexKey));
            entityTypeNames.add(entitySpec.getName());
          } catch (RuntimeException e) {
            // Unknown entity type: keep the value so the filter matches nothing, as on V2
            indexNames.add(value);
            entityTypeNames.add(value);
          }
        }
        and.add(
            buildCriterion(
                sharedIndex ? SearchUtil.INDEX_VIRTUAL_FIELD : SearchUtil.ES_INDEX_FIELD,
                Condition.EQUAL,
                criterion.isNegated(),
                sharedIndex ? entityTypeNames : indexNames));
      }
      or.add(new ConjunctiveCriterion().setAnd(and));
    }
    return new Filter().setOr(or);
  }

  /**
   * True when a requested entity is stored under a search-group index rather than an index named
   * for that entity.
   */
  private static boolean searchesSharedIndex(
      @Nonnull OperationContext opContext, @Nonnull Map<String, String> indicesByEntity) {
    if (indicesByEntity.isEmpty()) {
      return false;
    }
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    for (Map.Entry<String, String> entry : indicesByEntity.entrySet()) {
      String entityNamedIndex = indexConvention.getEntityIndexNameV3(opContext, entry.getKey());
      if (!entry.getValue().equals(entityNamedIndex)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Combines a caller filter with a filter this service always applies. Either side may be absent.
   */
  @Nonnull
  private static Map<String, Object> andFilters(
      @Nullable Map<String, Object> existing, @Nonnull Map<String, Object> required) {
    if (existing == null || existing.isEmpty()) {
      return required;
    }
    Map<String, Object> bool = new LinkedHashMap<>();
    bool.put("filter", List.of(existing, required));
    return Map.of("bool", bool);
  }

  @Nonnull
  /**
   * Builds an empty {@link SearchResult} with paging metadata.
   *
   * @param from starting offset
   * @param size requested page size
   * @return empty search result with metadata initialized
   */
  private SearchResult emptyResult(int from, int size) {
    return new SearchResult()
        .setEntities(new SearchEntityArray())
        .setNumEntities(0)
        .setFrom(from)
        .setPageSize(size)
        .setMetadata(new SearchResultMetadata().setAggregations(new AggregationMetadataArray()));
  }

  @Nonnull
  /**
   * Executes a kNN query via {@link SearchClientShim#searchKnn} so the correct engine-specific
   * query format (ES 8 or OpenSearch 2) is used.
   *
   * @param opContext operation context threaded to the shim
   * @param client shim for the cluster that hosts {@code indices}
   * @param objectMapper the operation context's configured mapper, used to serialize extra fields
   * @param indices list of semantic index names to search (comma-joined for multi-index)
   * @param vector query embedding vector
   * @param k number of nearest neighbors to retrieve
   * @param docLevelFilterMap optional document-level filter map to apply within the kNN filter
   * @param fieldsToFetch set of fields to fetch in the _source (supports fetchExtraFields)
   * @return list of {@link SearchEntity} constructed from kNN hits
   */
  private List<SearchEntity> executeKnn(
      @Nonnull OperationContext opContext,
      @Nonnull SearchClientShim<?> client,
      @Nonnull ObjectMapper objectMapper,
      @Nonnull List<String> indices,
      @Nonnull float[] vector,
      int k,
      @Nullable Map<String, Object> docLevelFilterMap,
      @Nonnull Set<String> fieldsToFetch) {
    if (docLevelFilterMap != null && !docLevelFilterMap.isEmpty()) {
      log.debug("Applied pre-filtering to kNN query: {}", docLevelFilterMap);
    }

    String commaJoinedIndices = String.join(",", indices);
    KnnSearchRequest request =
        KnnSearchRequest.builder()
            .indexName(commaJoinedIndices)
            .vectorField(vectorField)
            .queryVector(vector)
            .k(k)
            .fieldsToFetch(new ArrayList<>(fieldsToFetch))
            .filter(
                docLevelFilterMap != null && !docLevelFilterMap.isEmpty()
                    ? docLevelFilterMap
                    : null)
            .build();

    try {
      KnnSearchResponse response = client.searchKnn(opContext, request);
      log.info("kNN search returned {} hits", response.hits().size());

      List<SearchEntity> results = new ArrayList<>(response.hits().size());
      for (KnnSearchResponse.Hit hit : response.hits()) {
        String urn = (String) hit.source().get("urn");
        if (urn == null || urn.isEmpty()) {
          continue;
        }
        SearchEntity entity = new SearchEntity();
        try {
          entity.setEntity(com.linkedin.common.urn.Urn.createFromString(urn));
        } catch (java.net.URISyntaxException e) {
          log.warn("Invalid URN in search result: {}", urn);
          continue;
        }
        entity.setScore((float) hit.score());
        entity.setFeatures(SearchResultUtils.buildBaseFeatures(hit.score(), hit.source()));
        entity.setExtraFields(SearchResultUtils.toExtraFields(objectMapper, hit.source()));
        results.add(entity);
      }
      return results;
    } catch (IOException e) {
      throw new RuntimeException("Failed to execute semantic kNN search", e);
    }
  }
}

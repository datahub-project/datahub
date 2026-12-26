package com.linkedin.gms.factory.search;

import com.linkedin.gms.factory.common.IndexConventionFactory;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.search.semantic.SemanticEntitySearchServiceFactory;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.ModelEmbeddingConfig;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConcurrencyConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.config.search.custom.CustomSearchConfiguration;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.SettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.EntityDocumentIdHasher;
import com.linkedin.metadata.search.elasticsearch.query.ESBrowseDAO;
import com.linkedin.metadata.search.elasticsearch.query.ESSearchDAO;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.template.EmptyPostProcessComponent;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponent;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateDocumentSource;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateGates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSeeds;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.search.embedding.EmbeddingProfileRegistry;
import com.linkedin.metadata.search.embedding.EmbeddingProvider;
import com.linkedin.metadata.search.embedding.NoOpEmbeddingProvider;
import com.linkedin.metadata.search.hybrid.HybridCandidateMerger;
import com.linkedin.metadata.search.hybrid.HybridLexicalScoreNormalizer;
import com.linkedin.metadata.search.hybrid.HybridQueryEmbeddingService;
import com.linkedin.metadata.search.hybrid.HybridScoreCombiner;
import com.linkedin.metadata.search.hybrid.HybridScoreMapBuilder;
import com.linkedin.metadata.search.hybrid.HybridSearchResultReranker;
import com.linkedin.metadata.search.hybrid.HybridVectorScoreNormalizer;
import com.linkedin.metadata.search.hybrid.v3.V3HybridKnnRequestBuilder;
import com.linkedin.metadata.search.semantic.SemanticEntitySearchService;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.utils.metrics.MicrometerMetricsRegistry;
import io.datahubproject.metadata.context.ObjectMapperContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.ConfigurableEnvironment;

@Slf4j
@Configuration
@Import(EntityDocumentIdHasherFactory.class)
public class ElasticSearchServiceFactory {

  @Autowired
  @Qualifier("baseElasticSearchComponents")
  private BaseElasticSearchComponentsFactory.BaseElasticSearchComponents components;

  @Autowired
  @Qualifier("entityRegistry")
  private EntityRegistry entityRegistry;

  @Autowired(required = false)
  @Nullable
  private SearchTemplateLoader searchTemplateLoader;

  @Bean
  @Nonnull
  protected SearchV3ReadHold searchV3ReadHold(
      @Qualifier("searchClusterRegistry") final SearchClusterRegistry searchClusterRegistry,
      @Qualifier(IndexConventionFactory.INDEX_CONVENTION_BEAN)
          final IndexConvention indexConvention,
      final ConfigurableEnvironment environment,
      final ObjectProvider<SearchV3IndexRebuild> indexRebuild) {
    return new SearchV3ReadHold(
        searchClusterRegistry,
        indexConvention,
        entityRegistry,
        environment,
        indexRebuild.getIfAvailable() != null);
  }

  /**
   * Every search consumer depends on this bean, so the read hold is applied before any of them read
   * the V2 and V3 flags.
   */
  @Bean
  protected ElasticSearchConfiguration elasticSearchConfiguration(
      final ConfigurationProvider configurationProvider, final SearchV3ReadHold searchV3ReadHold) {
    ElasticSearchConfiguration elasticSearchConfiguration =
        configurationProvider.getElasticSearch();
    searchV3ReadHold.applyTo(elasticSearchConfiguration);
    // SearchConfiguration is bound by Spring Boot, not registered as a bean, so @PostConstruct
    // would never run its validation.
    if (elasticSearchConfiguration.getSearch() != null) {
      elasticSearchConfiguration.getSearch().validate();
    }
    log.info("Search configuration: {}", elasticSearchConfiguration.getSearch());
    return elasticSearchConfiguration;
  }

  @Bean
  @Nullable
  protected CustomSearchConfiguration customSearchConfiguration(
      final ElasticSearchConfiguration elasticSearchConfiguration) throws IOException {
    SearchConfiguration searchConfiguration = elasticSearchConfiguration.getSearch();
    return searchConfiguration.getCustom() == null
        ? null
        : searchConfiguration.getCustom().resolve(ObjectMapperContext.DEFAULT.getYamlMapper());
  }

  @Bean
  protected ESSearchDAO esSearchDAO(
      final ConfigurationProvider configurationProvider,
      final QueryFilterRewriteChain queryFilterRewriteChain,
      final ElasticSearchConfiguration elasticSearchConfiguration,
      @Nullable final CustomSearchConfiguration customSearchConfiguration,
      final EntityDocumentIdHasher entityDocumentIdHasher,
      @Qualifier("embeddingProvider")
          final ObjectProvider<EmbeddingProvider> embeddingProviderProvider,
      final SearchClusterRegistry searchClusterRegistry) {
    // One query embedding service, so a vector rung and the reranker share its recent embeddings
    final HybridQueryEmbeddingService queryEmbedding =
        vectorQueryEmbedding(
            elasticSearchConfiguration.getEntityIndex(), embeddingProviderProvider::getIfAvailable);
    // Autocomplete reads its template from configuration even with templates off, so a blank
    // setting fails here rather than on the first typeahead request.
    SearchTemplateSeeds.requireDefault(
        SearchTemplateSeeds.templates(elasticSearchConfiguration),
        SearchTemplateSeeds.AUTOCOMPLETE);
    return new ESSearchDAO(
        elasticSearchConfiguration.getSearch().isPointInTimeCreationEnabled(),
        searchV3ReadConfiguration(
            elasticSearchConfiguration, searchClusterRegistry.configFor(SearchComponent.SEARCH_V3)),
        customSearchConfiguration,
        queryFilterRewriteChain,
        false,
        configurationProvider.getSearchService(),
        entityDocumentIdHasher,
        hybridSearchResultReranker(
            elasticSearchConfiguration.getEntityIndex(),
            embeddingProviderProvider::getIfAvailable,
            () -> searchClusterRegistry.clientFor(SearchComponent.SEARCH_V3),
            queryEmbedding),
        queryEmbedding);
  }

  /**
   * The configuration the search and browse DAOs read with: the shared one, with the V3 block of
   * the cluster that serves Search V3. That cluster can name its own analyzer file ({@code
   * elasticsearch.clusters.<name>.index.analyzerConfig}) and builds its V3 indices with it, so the
   * matched-field scan has to drop the words those analyzers drop. The read hold sets the flags on
   * that block as well, so only the files differ from the shared block.
   */
  @Nonnull
  static ElasticSearchConfiguration searchV3ReadConfiguration(
      @Nonnull final ElasticSearchConfiguration shared,
      @Nonnull final ElasticSearchConfiguration searchV3Cluster) {
    final EntityIndexConfiguration entityIndex = shared.getEntityIndex();
    final EntityIndexConfiguration clusterEntityIndex = searchV3Cluster.getEntityIndex();
    if (entityIndex == null
        || clusterEntityIndex == null
        || clusterEntityIndex.getV3() == entityIndex.getV3()) {
      return shared;
    }
    return shared.toBuilder()
        .entityIndex(entityIndex.toBuilder().v3(clusterEntityIndex.getV3()).build())
        .build();
  }

  /**
   * The query embedding a search template vector rung uses, or null when this process cannot run
   * one: it needs V3 semantic read, semantic search, a real embedding provider, and the active
   * model's mapping. Hybrid read, which gates keywordRerank, does not gate it.
   */
  @Nullable
  static HybridQueryEmbeddingService vectorQueryEmbedding(
      @Nullable final EntityIndexConfiguration entityIndex,
      @Nonnull final Supplier<EmbeddingProvider> embeddingProvider) {
    if (!SemanticEntitySearchService.shouldReadSemanticV3(entityIndex)) {
      return null;
    }
    final SemanticSearchConfiguration semanticSearch = entityIndex.getSemanticSearch();
    final EmbeddingProvider provider = embeddingProvider.get();
    if (provider == null || provider instanceof NoOpEmbeddingProvider) {
      return null;
    }
    final String modelId =
        semanticSearch.getEmbeddingProvider() != null
            ? semanticSearch.getEmbeddingProvider().getModelId()
            : null;
    final String modelKey =
        SemanticEntitySearchServiceFactory.deriveModelEmbeddingKeyFromModelId(modelId);
    final ModelEmbeddingConfig model =
        semanticSearch.getModels() != null ? semanticSearch.getModels().get(modelKey) : null;
    return model == null || model.getVectorDimension() <= 0
        ? null
        : new HybridQueryEmbeddingService(provider, modelId, modelKey, model.getVectorDimension());
  }

  /**
   * The hybrid reranker when {@code elasticsearch.entityIndex.v3.hybridReadEnabled} is on with V3
   * enabled, else null. Hybrid read reranks V3 keyword results with the vectors semantic search
   * reads from V3, so startup fails unless semantic search reads V3, a real embedding provider is
   * configured, and the active model's mapping is configured.
   */
  @Nullable
  static HybridSearchResultReranker hybridSearchResultReranker(
      @Nullable final EntityIndexConfiguration entityIndex,
      @Nonnull final Supplier<EmbeddingProvider> embeddingProvider,
      @Nonnull final Supplier<SearchClientShim<?>> searchV3Client,
      @Nullable final HybridQueryEmbeddingService sharedQueryEmbedding) {
    if (entityIndex == null
        || entityIndex.getV3() == null
        || !entityIndex.getV3().isEnabled()
        || !entityIndex.getV3().isHybridReadEnabled()) {
      return null;
    }
    if (!SemanticEntitySearchService.shouldReadSemanticV3(entityIndex)) {
      throw hybridConfigurationError(
          "semantic search must read the V3 index"
              + " (elasticsearch.entityIndex.semanticSearch.enabled, with V3 keyword reads or V2"
              + " off)");
    }
    final SemanticSearchConfiguration semanticSearch = entityIndex.getSemanticSearch();
    final EmbeddingProvider provider = embeddingProvider.get();
    if (provider == null || provider instanceof NoOpEmbeddingProvider) {
      throw hybridConfigurationError("an embedding provider must be configured");
    }
    final String modelId =
        semanticSearch.getEmbeddingProvider() != null
            ? semanticSearch.getEmbeddingProvider().getModelId()
            : null;
    final String modelKey =
        SemanticEntitySearchServiceFactory.deriveModelEmbeddingKeyFromModelId(modelId);
    final ModelEmbeddingConfig model =
        semanticSearch.getModels() != null ? semanticSearch.getModels().get(modelKey) : null;
    if (model == null || model.getVectorDimension() <= 0) {
      throw hybridConfigurationError(
          "elasticsearch.entityIndex.semanticSearch.models must configure the active model key '"
              + modelKey
              + "' with a positive vectorDimension");
    }
    if (model.getSpaceType() == null
        || !HybridVectorScoreNormalizer.isSupportedMetric(model.getSpaceType())) {
      throw hybridConfigurationError(
          "elasticsearch.entityIndex.semanticSearch.models."
              + modelKey
              + ".spaceType must be cosine, L2 or inner product");
    }
    final SearchClientShim<?> client = searchV3Client.get();
    SemanticEntitySearchService.requireSupportedV3Engine(entityIndex, client);
    return new HybridSearchResultReranker(
        // Every check above implies the vector rung's, so the shared service exists here
        sharedQueryEmbedding != null
            ? sharedQueryEmbedding
            : new HybridQueryEmbeddingService(
                provider, modelId, modelKey, model.getVectorDimension()),
        new V3HybridKnnRequestBuilder(semanticSearch),
        new HybridScoreMapBuilder(
            new HybridVectorScoreNormalizer(client.getEngineType(), model.getSpaceType())),
        new HybridCandidateMerger(new HybridLexicalScoreNormalizer(), new HybridScoreCombiner()));
  }

  // The OSS hybrid read flag. keywordRerank reranks only with it, as today's reranker does.
  private static boolean hybridReadEnabled(@Nullable final EntityIndexConfiguration entityIndex) {
    return entityIndex != null
        && entityIndex.getV3() != null
        && entityIndex.getV3().isEnabled()
        && entityIndex.getV3().isHybridReadEnabled();
  }

  private static IllegalStateException hybridConfigurationError(@Nonnull final String detail) {
    return new IllegalStateException(
        "elasticsearch.entityIndex.v3.hybridReadEnabled is on, but " + detail);
  }

  @Bean
  protected SearchTemplateComponentRegistry searchTemplateComponentRegistry(
      final ObjectProvider<List<SearchTemplateComponent>> searchTemplateComponents) {
    List<SearchTemplateComponent> components =
        new ArrayList<>(searchTemplateComponents.getIfAvailable(List::of));
    boolean registered =
        components.stream()
            .anyMatch(
                component ->
                    EmptyPostProcessComponent.NAME.equals(component.name())
                        && component.version() == EmptyPostProcessComponent.VERSION);
    if (!registered) {
      components.add(new EmptyPostProcessComponent());
    }
    return new SearchTemplateComponentRegistry(components);
  }

  /**
   * Embedding profiles the semantic templates resolve. The Document default is the embeddings map
   * key that semantic search derives from the configured model, so it names the stored vectors.
   */
  @Bean
  protected EmbeddingProfileRegistry embeddingProfileRegistry(
      final ElasticSearchConfiguration elasticSearchConfiguration) {
    final SemanticSearchConfiguration semanticSearch =
        elasticSearchConfiguration.getEntityIndex() == null
            ? null
            : elasticSearchConfiguration.getEntityIndex().getSemanticSearch();
    final String modelId =
        semanticSearch == null || semanticSearch.getEmbeddingProvider() == null
            ? null
            : semanticSearch.getEmbeddingProvider().getModelId();
    return EmbeddingProfileRegistry.fromSemanticSearch(
        semanticSearch,
        SemanticEntitySearchServiceFactory.deriveModelEmbeddingKeyFromModelId(modelId));
  }

  @Bean
  @Nullable
  protected SearchTemplateCoordinator searchTemplateCoordinator(
      final ElasticSearchConfiguration elasticSearchConfiguration,
      @Nullable final CustomSearchConfiguration customSearchConfiguration,
      @Qualifier("searchTemplateLadderExecutor") final ExecutorService searchTemplateLadderExecutor,
      final SearchTemplateComponentRegistry searchTemplateComponentRegistry,
      final EmbeddingProfileRegistry embeddingProfileRegistry) {
    if (searchTemplateLoader == null) {
      return null;
    }
    searchTemplateLoader.installDocuments(
        new SearchTemplateDocumentSource(elasticSearchConfiguration.getEntityIndex()));
    return new SearchTemplateCoordinator(
        elasticSearchConfiguration,
        customSearchConfiguration,
        searchTemplateLoader,
        searchTemplateLadderExecutor,
        searchTemplateComponentRegistry,
        SearchTemplateGates.of(
            embeddingProfileRegistry,
            elasticSearchConfiguration.getEntityIndex() == null
                ? null
                : elasticSearchConfiguration.getEntityIndex().getSemanticSearch(),
            hybridReadEnabled(elasticSearchConfiguration.getEntityIndex())));
  }

  @Bean(name = "searchTemplateLadderExecutor", destroyMethod = "shutdown")
  protected ExecutorService searchTemplateLadderExecutor(
      final ElasticSearchConfiguration elasticSearchConfiguration,
      @Nullable final MetricUtils metricUtils) {
    SearchTemplateConfiguration templates =
        elasticSearchConfiguration.getSearch().getV3().getTemplates();
    if (!templates.isEnabled()) {
      return new CallerRunsExecutor();
    }
    SearchTemplateConcurrencyConfiguration concurrency = templates.getConcurrency();
    int corePoolSize = concurrency.resolveCorePoolSize();
    int maxPoolSize = concurrency.resolveMaxPoolSize();
    if (maxPoolSize < corePoolSize) {
      throw new IllegalArgumentException(
          "elasticsearch.search.v3.templates.concurrency.maxPoolSize must be >= corePoolSize");
    }
    if (concurrency.getKeepAlive() <= 0) {
      throw new IllegalArgumentException(
          "elasticsearch.search.v3.templates.concurrency.keepAlive must be positive");
    }
    AtomicInteger threadNumber = new AtomicInteger();
    ThreadFactory threadFactory =
        runnable -> {
          Thread thread =
              new Thread(runnable, "search-template-ladder-" + threadNumber.incrementAndGet());
          thread.setDaemon(true);
          return thread;
        };
    ThreadPoolExecutor executor =
        new ThreadPoolExecutor(
            corePoolSize,
            maxPoolSize,
            concurrency.getKeepAlive(),
            TimeUnit.SECONDS,
            concurrency.createWorkQueue(),
            threadFactory,
            new ThreadPoolExecutor.CallerRunsPolicy());
    executor.allowCoreThreadTimeOut(true);
    if (metricUtils != null) {
      MicrometerMetricsRegistry.registerExecutorMetrics(
          "search-template-ladder", executor, metricUtils.getRegistry());
    }
    return executor;
  }

  @Bean
  protected ESWriteDAO esWriteDAO(
      final ConfigurationProvider configurationProvider,
      final SearchClusterRegistry searchClusterRegistry) {
    ESWriteDAO esWriteDAO =
        new ESWriteDAO(
            components.getConfig(),
            components.getSearchClient(),
            components.getBulkProcessor(),
            searchClusterRegistry);
    if (configurationProvider.getDatahub().isReadOnly()) {
      esWriteDAO.setWritable(false);
    }
    return esWriteDAO;
  }

  @Bean(name = "elasticSearchService")
  @Nonnull
  protected ElasticSearchService getInstance(
      final ConfigurationProvider configurationProvider,
      final QueryFilterRewriteChain queryFilterRewriteChain,
      final ElasticSearchConfiguration elasticSearchConfiguration,
      @Nullable final CustomSearchConfiguration customSearchConfiguration,
      final ESSearchDAO esSearchDAO,
      final ESWriteDAO esWriteDAO,
      @Qualifier("mappingsBuilder") final MappingsBuilder mappingsBuilder,
      @Qualifier("settingsBuilder") final SettingsBuilder settingsBuilder,
      final SearchClusterRegistry searchClusterRegistry)
      throws IOException {

    warnOpenSearch3DocIdRisk(
        elasticSearchConfiguration, searchClusterRegistry.clientFor(SearchComponent.SEARCH_V2));

    return new ElasticSearchService(
        components.getIndexBuilder(),
        configurationProvider.getSearchService(),
        configurationProvider.getElasticSearch(),
        mappingsBuilder,
        settingsBuilder,
        // Null unless V2/V3/semantic are split across clusters, in which case each index family
        // must be built by the client that owns it.
        searchClusterRegistry.entityIndexBuilderResolver(components.getIndexConvention()),
        esSearchDAO,
        new ESBrowseDAO(
            searchV3ReadConfiguration(
                elasticSearchConfiguration,
                searchClusterRegistry.configFor(SearchComponent.SEARCH_V3)),
            customSearchConfiguration,
            queryFilterRewriteChain,
            configurationProvider.getSearchService()),
        esWriteDAO);
  }

  /**
   * OpenSearch 3.x enforces the 512-byte {@code _id} limit on bulk writes (2.x did not). Schema
   * field URNs are exempt from URN length validation and, with doc-ID hashing disabled, are used
   * URL-encoded as document ids, so long schema-field URNs that indexed fine on 2.x become rejected
   * bulk items on 3.x. Checked against the Search V2 cluster, because hashing is a V2-only setting.
   * Surfaced as a startup warning rather than a failure so existing 2.x-migrated deployments can
   * start; the rejected items themselves are logged at ERROR by the bulk listener.
   */
  /** Runs work on the caller. Used when template reads are off so no ladder threads start. */
  private static final class CallerRunsExecutor extends AbstractExecutorService {
    private volatile boolean shutdown;

    @Override
    public void shutdown() {
      shutdown = true;
    }

    @Override
    @Nonnull
    public List<Runnable> shutdownNow() {
      shutdown = true;
      return List.of();
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown;
    }

    @Override
    public boolean awaitTermination(long timeout, @Nonnull TimeUnit unit) {
      return true;
    }

    @Override
    public void execute(@Nonnull Runnable command) {
      command.run();
    }
  }

  static void warnOpenSearch3DocIdRisk(
      @Nonnull final ElasticSearchConfiguration configuration,
      @Nullable final SearchClientShim<?> searchClient) {
    // Null in Spring tests that mock the components holder; nothing to warn about.
    if (searchClient == null
        || searchClient.getEngineType() != SearchClientShim.SearchEngineType.OPENSEARCH_3) {
      return;
    }
    final boolean hashIdEnabled =
        configuration.getEntityIndex() != null
            && configuration.getEntityIndex().getV2() != null
            && configuration.getEntityIndex().getV2().isSchemaFieldDocIdHashEnabled();
    if (!hashIdEnabled) {
      log.warn(
          "OpenSearch 3.x enforces a 512-byte _id limit on bulk writes, and schema-field document"
              + " ids use the URL-encoded URN while"
              + " elasticsearch.entityIndex.v2.docIds.schemaField.hashIdEnabled is false. Long"
              + " schema-field URNs will be rejected at index time (logged as bulk failures). Enable"
              + " ELASTICSEARCH_INDEX_DOC_IDS_SCHEMA_FIELD_HASH_ID_ENABLED for new OpenSearch 3.x"
              + " deployments.");
    }
  }
}

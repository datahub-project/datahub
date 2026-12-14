package com.linkedin.datahub.upgrade.loadindices;

import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.shared.ElasticSearchIndexed;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetIndexRequest;

/**
 * Manages DataHub Elasticsearch indices during bulk loading operations. Discovers DataHub indices
 * and manages their refresh intervals and replica counts for optimal bulk loading performance. Uses
 * the same patterns as existing reindexing code with ReindexConfig and ESIndexBuilder.
 */
@Slf4j
public class LoadIndicesIndexManager {

  private static final String DISABLED_REFRESH_INTERVAL = "-1";
  private static final List<SearchComponent> MANAGED_COMPONENTS =
      List.of(
          SearchComponent.SEARCH_V2,
          SearchComponent.SEARCH_V3,
          SearchComponent.SEMANTIC,
          SearchComponent.GRAPH,
          SearchComponent.SYSTEM_METADATA);

  private final SearchClientShim<?> searchClient;
  private final IndexConvention indexConvention;
  private final ESIndexBuilder indexBuilder;
  private final List<ElasticSearchIndexed> indexedServices;
  @Nullable private final SearchClusterRegistry searchClusterRegistry;
  private List<ReindexConfig> managedIndexConfigs;

  /** -- GETTER -- Returns true if index settings are currently optimized for bulk operations. */
  @Getter private boolean settingsOptimized = false;

  // Effective prefixes the current managedIndexConfigs were discovered for. Keyed by actual naming
  // values rather than the search-context id, so any family changing prefix forces rediscovery.
  private List<String> discoveredForPrefixes = null;

  /**
   * @param indexedServices the active Elasticsearch-indexed services; the global indices they own
   *     (see {@link ElasticSearchIndexed#getGlobalIndexNames}) are managed with the entity indices
   */
  public LoadIndicesIndexManager(
      SearchClientShim<?> searchClient,
      IndexConvention indexConvention,
      ESIndexBuilder indexBuilder,
      @Nonnull List<ElasticSearchIndexed> indexedServices) {
    this(searchClient, indexConvention, indexBuilder, indexedServices, null);
  }

  public LoadIndicesIndexManager(
      SearchClientShim<?> searchClient,
      IndexConvention indexConvention,
      ESIndexBuilder indexBuilder,
      @Nonnull List<ElasticSearchIndexed> indexedServices,
      @Nullable SearchClusterRegistry searchClusterRegistry) {
    this.searchClient = searchClient;
    this.indexConvention = indexConvention;
    this.indexBuilder = indexBuilder;
    this.indexedServices = List.copyOf(indexedServices);
    this.searchClusterRegistry = searchClusterRegistry;
    // Delay index discovery until first use
    this.managedIndexConfigs = new ArrayList<>();
  }

  /**
   * Discovers all DataHub indices that should have settings managed during bulk operations. This
   * includes entity indices (V2/V3 and semantic) and the global indices (graph, system metadata) of
   * the services on Elasticsearch, since these are all stored in SQL and will be modified by load
   * indices operations. Timeseries indices are excluded since they are not stored in SQL.
   *
   * @param opContext the operation context
   * @return List of ReindexConfig objects for managed indices
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  public List<ReindexConfig> discoverDataHubIndexConfigs(@Nonnull OperationContext opContext)
      throws IOException {
    List<ReindexConfig> configs = new ArrayList<>();

    // Get entity indices using IndexConvention patterns
    List<String> entityPatterns = indexConvention.getAllEntityIndicesPatterns(opContext);
    log.debug("Querying entity indices with patterns: {}", entityPatterns);

    for (String entityPattern : entityPatterns) {
      GetIndexRequest entityRequest = new GetIndexRequest(entityPattern);
      GetIndexResponse entityResponse =
          clientFor(opContext, entityPattern)
              .getIndex(opContext, entityRequest, RequestOptions.DEFAULT);
      String[] entityIndices = entityResponse.getIndices();

      for (String indexName : entityIndices) {
        try {
          ReindexConfig config =
              builderFor(opContext, indexName)
                  .buildReindexState(
                      opContext, indexName, Map.<String, Object>of(), Map.<String, Object>of());
          configs.add(config);
          log.debug("Added entity index config: {}", indexName);
        } catch (IOException e) {
          log.warn(
              "Failed to build reindex config for entity index {}: {}", indexName, e.getMessage());
        }
      }
    }

    // Global indices (graph, system metadata) of the services that are on Elasticsearch. A store
    // on another backend owns no index here, so none is queried for it.
    for (String globalIndexName : globalIndexNames(opContext)) {
      log.debug("Querying global index: {}", globalIndexName);
      GetIndexRequest globalRequest = new GetIndexRequest(globalIndexName);
      try {
        GetIndexResponse globalResponse =
            clientFor(opContext, globalIndexName)
                .getIndex(opContext, globalRequest, RequestOptions.DEFAULT);
        for (String indexName : globalResponse.getIndices()) {
          try {
            ReindexConfig config =
                builderFor(opContext, indexName)
                    .buildReindexState(
                        opContext, indexName, Map.<String, Object>of(), Map.<String, Object>of());
            configs.add(config);
            log.debug("Added global index config: {}", indexName);
          } catch (IOException e) {
            log.warn(
                "Failed to build reindex config for global index {}: {}",
                indexName,
                e.getMessage());
          }
        }
      } catch (Exception e) {
        log.debug(
            "Global index {} does not exist or is not accessible: {}",
            globalIndexName,
            e.getMessage());
      }
    }

    // Semantic entity indices use *index_v2_semantic and live on the SEMANTIC client. They are
    // not covered by getAllEntityIndicesPatterns (*index_v2 / *index_v3).
    String semanticPattern = indexConvention.getAllSemanticEntityIndicesPattern(opContext);
    log.debug("Querying semantic entity indices: {}", semanticPattern);
    GetIndexRequest semanticRequest = new GetIndexRequest(semanticPattern);
    try {
      GetIndexResponse semanticResponse =
          clientFor(opContext, semanticPattern)
              .getIndex(opContext, semanticRequest, RequestOptions.DEFAULT);
      String[] semanticIndices = semanticResponse.getIndices();
      for (String indexName : semanticIndices) {
        try {
          ReindexConfig config =
              builderFor(opContext, indexName)
                  .buildReindexState(
                      opContext, indexName, Map.<String, Object>of(), Map.<String, Object>of());
          configs.add(config);
          log.debug("Added semantic entity index config: {}", indexName);
        } catch (IOException e) {
          log.warn(
              "Failed to build reindex config for semantic index {}: {}",
              indexName,
              e.getMessage());
        }
      }
    } catch (Exception e) {
      log.debug(
          "Semantic entity indices {} do not exist or are not accessible: {}",
          semanticPattern,
          e.getMessage());
    }

    return configs;
  }

  /**
   * Optimizes index settings for bulk operations by disabling refresh and setting replicas to zero.
   */
  public void optimizeForBulkOperations(@Nonnull OperationContext opContext) throws IOException {
    if (settingsOptimized) {
      log.warn("Index settings are already optimized for bulk operations");
      return;
    }

    // Discover indices lazily on first use (after BuildIndicesStep has run), re-discovering when
    // the
    // resolved index prefix changes so a prior operation's discovery is never reused for another.
    final List<String> currentPrefixes =
        MANAGED_COMPONENTS.stream()
            .map(component -> indexConvention.getPrefix(opContext, component).orElse(""))
            .toList();
    if (!Objects.equals(currentPrefixes, discoveredForPrefixes)) {
      log.info("Discovering DataHub indices for settings optimization...");
      this.managedIndexConfigs = discoverDataHubIndexConfigs(opContext);
      this.discoveredForPrefixes = currentPrefixes;
    }

    log.info("Optimizing settings for bulk operations on {} indices", managedIndexConfigs.size());

    for (ReindexConfig config : managedIndexConfigs) {
      try {
        ESIndexBuilder builder = builderFor(opContext, config.name());
        builder.setIndexRefreshInterval(opContext, config.name(), DISABLED_REFRESH_INTERVAL);
        builder.tweakReplicas(opContext, config, false);

        log.debug("Optimized settings for index: {}", config.name());
      } catch (IOException e) {
        throw new RuntimeException(
            "Failed to optimize settings for index: " + config.name() + ": " + e.getMessage(), e);
      }
    }

    settingsOptimized = true;
    log.info("Successfully optimized settings for bulk operations on all managed indices");
  }

  /** Restores index settings to configured values for all managed indices. */
  public void restoreFromConfiguration(@Nonnull OperationContext opContext) throws IOException {
    if (!settingsOptimized) {
      log.warn("Index settings are not currently optimized");
      return;
    }

    log.info("Restoring settings to configured values for {} indices", managedIndexConfigs.size());

    for (ReindexConfig config : managedIndexConfigs) {
      try {
        // Get target settings from ReindexConfig (includes per-index overrides)
        Map<String, Object> targetSettings = config.targetSettings();
        Map<String, Object> indexSettings = (Map<String, Object>) targetSettings.get("index");

        // Extract refresh interval and replica count from target settings
        String targetRefreshInterval = (String) indexSettings.get(ESIndexBuilder.REFRESH_INTERVAL);
        Integer targetReplicaCount = (Integer) indexSettings.get(ESIndexBuilder.NUMBER_OF_REPLICAS);

        // Restore refresh interval to target value (includes per-index overrides)
        ESIndexBuilder builder = builderFor(opContext, config.name());
        builder.setIndexRefreshInterval(opContext, config.name(), targetRefreshInterval);
        builder.setIndexReplicaCount(opContext, config.name(), targetReplicaCount);

        log.debug(
            "Restored settings for index: {} to refresh: {}, replicas: {}",
            config.name(),
            targetRefreshInterval,
            targetReplicaCount);
      } catch (IOException e) {
        throw new RuntimeException(
            "Failed to restore settings for index: " + config.name() + ": " + e.getMessage(), e);
      }
    }

    settingsOptimized = false;
    log.info("Successfully restored settings to configured values for all managed indices");
  }

  /** Union of the global indices of the active services, in service order. */
  @Nonnull
  private Set<String> globalIndexNames(@Nonnull OperationContext opContext) {
    Set<String> names = new LinkedHashSet<>();
    for (ElasticSearchIndexed service : indexedServices) {
      names.addAll(service.getGlobalIndexNames(opContext));
    }
    return names;
  }

  @Nonnull
  private SearchClientShim<?> clientFor(
      @Nonnull OperationContext opContext, @Nonnull String indexOrPattern) {
    if (searchClusterRegistry == null) {
      return searchClient;
    }
    return builderFor(opContext, indexOrPattern).getSearchClient();
  }

  @Nonnull
  private ESIndexBuilder builderFor(
      @Nonnull OperationContext opContext, @Nonnull String indexOrPattern) {
    if (searchClusterRegistry == null) {
      return indexBuilder;
    }
    SearchComponent component =
        SearchClients.componentForManagedIndex(opContext, indexConvention, indexOrPattern);
    return searchClusterRegistry.indexBuilderFor(component);
  }
}

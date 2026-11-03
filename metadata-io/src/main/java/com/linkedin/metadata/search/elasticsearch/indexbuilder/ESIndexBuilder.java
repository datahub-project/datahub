package com.linkedin.metadata.search.elasticsearch.indexbuilder;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.search.utils.ESUtils.PROPERTIES;

import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.config.StructuredPropertiesConfiguration;
import com.linkedin.metadata.config.search.BuildIndicesConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.SettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.SemanticEmbeddingMappings;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.EntitySearchIndexResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFields;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.exceptions.ReplicaHealthException;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.search.utils.RetryConfigUtils;
import com.linkedin.metadata.search.utils.SizeUtils;
import com.linkedin.metadata.timeseries.BatchWriteOperationsOptions;
import com.linkedin.metadata.utils.elasticsearch.EntityIndexVersion;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import com.linkedin.metadata.utils.elasticsearch.responses.RawResponse;
import com.linkedin.metadata.utils.metrics.LongRunningOperationMetrics;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.ObjectMapperContext;
import io.datahubproject.metadata.context.OperationContext;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import io.micrometer.core.instrument.Tags;
import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.conn.ConnectTimeoutException;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.*;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.core.CountResponse;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.client.indices.PutMappingRequest;
import org.opensearch.client.tasks.GetTaskRequest;
import org.opensearch.client.tasks.GetTaskResponse;
import org.opensearch.cluster.health.ClusterHealthStatus;
import org.opensearch.cluster.health.ClusterIndexHealth;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.functionscore.ScoreFunctionBuilders;
import org.opensearch.index.reindex.BulkByScrollTask;
import org.opensearch.index.reindex.ReindexRequest;
import org.opensearch.script.Script;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskInfo;

@Slf4j
public class ESIndexBuilder {

  static final String METRIC_PREFIX = "datahub.es.reindex";
  static final String OPERATION_TYPE = "esReindex";
  static final String PHASE_POLL = "poll";
  static final String REINDEX_BATCH_SIZE_KEY = "batchSize";

  //  this setting is not allowed to change as of now in AOS:
  // https://docs.aws.amazon.com/opensearch-service/latest/developerguide/supported-operations.html
  //  public static final String INDICES_MEMORY_INDEX_BUFFER_SIZE =
  // "indices.memory.index_buffer_size";
  private static final String INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE =
      "index.translog.flush_threshold_size";
  public static final String REFRESH_INTERVAL = "refresh_interval";
  public static final String INDEX_REFRESH_INTERVAL = "index." + REFRESH_INTERVAL;
  public static final String NUMBER_OF_REPLICAS = "number_of_replicas";
  private static final String INDEX_NUMBER_OF_REPLICAS = "index." + NUMBER_OF_REPLICAS;
  private static final String NUMBER_OF_SHARDS = "number_of_shards";
  private static final String ORIGINALPREFIX = "original";
  private static final Float MINJVMHEAP = 10.F;
  private static final Retry staticRetryer =
      Retry.of("common-static-retryer", RetryConfigUtils.EXPONENTIAL);

  // for debugging
  // private static final Float MINJVMHEAP = 0.1F;

  /**
   * -- GETTER -- Get the underlying search client.
   *
   * @return The SearchClientShim used for elasticsearch/opensearch operations
   */
  @Getter private final SearchClientShim<?> searchClient;

  /**
   * Client for the cluster that holds V2 entity indices. A V3 build runs on the V3 cluster, which
   * does not have those indices when the two families are split. Null falls back to {@link
   * #searchClient}.
   */
  private final SearchClientShim<?> v2Client;

  @Getter @VisibleForTesting private final ElasticSearchConfiguration config;

  private final IndexConfiguration indexConfig;

  @Getter @VisibleForTesting private final StructuredPropertiesConfiguration structPropConfig;

  /**
   * Per-index settings overrides. Values are strings for flat settings (e.g. {@code
   * number_of_shards}) or nested maps for grouped settings such as {@code analysis}; nested maps
   * are deep-merged into the generated settings, see {@link #mergeSettings}.
   */
  @Getter private final Map<String, Map<String, Object>> indexSettingOverrides;

  @Getter @VisibleForTesting private final GitVersion gitVersion;

  @Getter @VisibleForTesting private final OpenSearchJvmInfo jvminfo;

  /**
   * Extended socket timeout for slow operations (count, refresh, createIndex, reindex, listTasks).
   */
  private final RequestOptions requestOptionsLong;

  private final RetryRegistry retryRegistry;

  /**
   * Search V3 uses one mapping for every entity index. The rendered form is remembered so that
   * mapping is logged once per process instead of once per index.
   */
  private static final Set<String> LOGGED_V3_MAPPINGS = ConcurrentHashMap.newKeySet();

  private static RetryRegistry deletionRetryRegistry;
  private final int initialSecondsDelete = 10;
  private final int deleteMultiplier = 9;
  // would wait >3000s for the 5th retry
  private static final int deleteMaxAttempts = 5;

  // Retry instances for various operations
  private final Retry healthCheckRetry;
  private final Retry settingsUpdateRetry;
  private final Retry taskStatusRetry;
  private final Retry reindexSubmissionRetry;

  public ESIndexBuilder(
      SearchClientShim<?> searchClient,
      ElasticSearchConfiguration elasticSearchConfiguration,
      StructuredPropertiesConfiguration structuredPropertiesConfiguration,
      Map<String, ? extends Map<String, ?>> indexSettingOverrides,
      GitVersion gitVersion,
      @Nullable SearchClientShim<?> v2Client) {
    this.searchClient = searchClient;
    this.v2Client = v2Client != null ? v2Client : searchClient;
    this.config = elasticSearchConfiguration;
    this.indexConfig = elasticSearchConfiguration.getIndex();
    this.structPropConfig = structuredPropertiesConfiguration;
    Map<String, Map<String, Object>> overrides = new HashMap<>();
    indexSettingOverrides.forEach((index, value) -> overrides.put(index, new HashMap<>(value)));
    this.indexSettingOverrides = overrides;
    this.gitVersion = gitVersion;

    BuildIndicesConfiguration buildIndices =
        Objects.requireNonNull(
            elasticSearchConfiguration.getBuildIndices(), "buildIndices config is required");
    int slowTimeoutSec =
        buildIndices.getSlowOperationTimeoutSeconds() > 0
            ? buildIndices.getSlowOperationTimeoutSeconds()
            : BuildIndicesConfiguration.DEFAULT_SLOW_OPERATION_TIMEOUT_SECONDS;
    this.requestOptionsLong =
        RequestOptions.DEFAULT.toBuilder()
            .setRequestConfig(
                RequestConfig.custom().setSocketTimeout(slowTimeoutSec * 1000).build())
            .build();

    // Create a RetryRegistry with a custom global configuration
    RetryConfig config =
        RetryConfig.custom()
            .maxAttempts(Math.max(1, indexConfig.getNumRetries()))
            .waitDuration(Duration.ofSeconds(10))
            .retryOnException(e -> e instanceof OpenSearchException)
            .failAfterMaxAttempts(true)
            .build();
    this.retryRegistry = RetryRegistry.of(config);

    int countRetryAttempts =
        buildIndices.getCountRetryMaxAttempts() > 0
            ? Math.max(1, buildIndices.getCountRetryMaxAttempts())
            : BuildIndicesConfiguration.DEFAULT_COUNT_RETRY_MAX_ATTEMPTS;
    int countRetryWaitSec =
        buildIndices.getCountRetryWaitSeconds() > 0
            ? buildIndices.getCountRetryWaitSeconds()
            : BuildIndicesConfiguration.DEFAULT_COUNT_RETRY_WAIT_SECONDS;
    RetryConfig countRetryConfig =
        RetryConfig.custom()
            .maxAttempts(countRetryAttempts)
            .waitDuration(Duration.ofSeconds(countRetryWaitSec))
            .retryOnException(
                e ->
                    e instanceof OpenSearchException
                        || e instanceof SocketTimeoutException
                        || (e.getCause() != null
                            && (e.getCause() instanceof OpenSearchException
                                || e.getCause() instanceof SocketTimeoutException)))
            .failAfterMaxAttempts(true)
            .build();
    this.retryRegistry.addConfiguration("countRetry", countRetryConfig);

    // Configure delete retry behavior
    // this is hitting this issue: https://github.com/resilience4j/resilience4j/issues/1404
    // https://github.com/resilience4j/resilience4j/discussions/1854
    // when we go with jdk17, we can upgrade resilience4j to newer version and see if this is
    // fixed...
    //        RetryConfig deletionRetryConfig =
    //                RetryConfig.custom()
    //                        .maxAttempts(deleteMaxAttempts) // Maximum number of attempts
    //                        .waitDuration(Duration.ofSeconds(initialSecondsDelete))
    //                        .retryExceptions(IOException.class) // Retry on IOException
    //                        .retryOnException(
    //                                createElasticsearchRetryPredicate()) // Custom predicate for
    // other exceptions
    //                        .intervalFunction(
    //                                IntervalFunction.ofExponentialBackoff(
    //                                        Duration.ofSeconds(initialSecondsDelete),
    //                                        deleteMultiplier)) // Exponential backoff
    //                        .failAfterMaxAttempts(true) // Throw exception after max attempts
    //                        .build();
    RetryConfig deletionRetryConfig =
        RetryConfig.custom()
            .maxAttempts(deleteMaxAttempts) // Maximum number of attempts
            .waitDuration(Duration.ofSeconds(initialSecondsDelete))
            .retryExceptions(IOException.class) // Retry on IOException
            .retryExceptions(OpenSearchStatusException.class) // this is thrown if read only
            .retryExceptions(
                Exception.class) // not sure what is thrown when snapshots are being taken...be
            // aggressive
            // here, we won't try deleting forever anyway
            .retryOnException(
                createElasticsearchRetryPredicate()) // Custom predicate for other exceptions
            .failAfterMaxAttempts(true) // Throw exception after max attempts
            .build();
    this.deletionRetryRegistry = RetryRegistry.of(deletionRetryConfig);
    // Initialize Retry instances using shared configs
    this.healthCheckRetry = Retry.of("health-check", RetryConfigUtils.HEALTH_CHECK);
    this.settingsUpdateRetry = Retry.of("settings-update", RetryConfigUtils.SETTINGS_UPDATE);
    this.taskStatusRetry = Retry.of("task-status", RetryConfigUtils.TASK_STATUS);
    this.reindexSubmissionRetry = Retry.of("reindex-submission", RetryConfigUtils.COST_ESTIMATION);
    jvminfo = new OpenSearchJvmInfo(this.searchClient);
  }

  /** Creates a predicate to determine which Elasticsearch exceptions should be retried */
  private static Predicate<Throwable> createElasticsearchRetryPredicate() {
    return throwable -> {
      // Retry on connection issues
      if (throwable.getMessage() != null
          && (throwable.getMessage().contains("snapshotted")
              || throwable.getMessage().contains("Connection refused")
              || throwable.getMessage().contains("Connection reset")
              || throwable.getMessage().contains("Connection closed")
              || throwable.getMessage().contains("timeout")
              || throwable.getMessage().contains("temporarily unavailable"))) {
        return true;
      }
      // Retry on specific Elasticsearch errors that might be transient
      // Add any specific Elasticsearch error codes or messages that should be retried
      // Don't retry if the exception doesn't match any of the criteria
      return false;
    };
  }

  /**
   * Utility function to check if the connected server is OpenSearch 2.9 or higher. Returns false if
   * the server is Elasticsearch or OpenSearch below version 2.9.
   *
   * @return true if the server is running OpenSearch 2.9 or higher, false otherwise
   * @throws IOException if there's an error communicating with the server
   */
  @VisibleForTesting
  public boolean isOpenSearch29OrHigher(@Nonnull OperationContext opContext) throws IOException {
    try {
      // We need to use the low-level client to get version information
      RawResponse response =
          searchClient.performLowLevelRequest(opContext, new Request("GET", "/"));
      Map<String, Object> responseMap =
          ObjectMapperContext.defaultMapper.readValue(response.getEntity().getContent(), Map.class);
      // Check if this is Elasticsearch: "You Know, for Search"
      String tagline = (String) responseMap.get("tagline");
      if (tagline.toLowerCase().contains("you know")) {
        return false;
      }
      // Get the version information
      Map<String, Object> versionInfo = (Map<String, Object>) responseMap.get("version");
      String versionString = (String) versionInfo.get("number");
      // Parse the version string
      String[] versionParts = versionString.split("\\.");
      if (versionParts.length < 2) {
        throw new IOException("Invalid version format: " + versionString);
      }
      int majorVersion = Integer.parseInt(versionParts[0]);
      int minorVersion = Integer.parseInt(versionParts[1]);
      // Return true if version is OpenSearch 2.9 or higher
      return majorVersion > 2 || (majorVersion == 2 && minorVersion >= 9);
    } catch (Exception e) {
      // return defensive false
      return false;
    }
  }

  public List<ReindexConfig> buildReindexConfigs(
      @Nonnull OperationContext opContext,
      @Nonnull SettingsBuilder settingsBuilder,
      @Nonnull MappingsBuilder mappingsBuilder,
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties) {
    Collection<MappingsBuilder.IndexMapping> indexMappings =
        mappingsBuilder.getIndexMappings(opContext, properties);

    return indexMappings.stream()
        .map(
            indexMap -> {
              try {
                // Get settings for this specific index
                Map<String, Object> settings =
                    settingsBuilder.getSettings(indexConfig, indexMap.getIndexName());
                return buildReindexState(
                    opContext, indexMap.getIndexName(), indexMap.getMappings(), settings);
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            })
        .collect(Collectors.toList());
  }

  public List<ReindexConfig> buildReindexConfigsWithNewStructProp(
      @Nonnull OperationContext opContext,
      @Nonnull SettingsBuilder settingsBuilder,
      @Nonnull MappingsBuilder mappingsBuilder,
      Urn urn,
      StructuredPropertyDefinition property) {
    Collection<MappingsBuilder.IndexMapping> indexMappings =
        mappingsBuilder.getIndexMappingsWithNewStructuredProperty(opContext, urn, property);

    return indexMappings.stream()
        .map(
            indexMap -> {
              try {
                // Get settings for this specific index
                Map<String, Object> settings =
                    settingsBuilder.getSettings(indexConfig, indexMap.getIndexName());
                return buildReindexState(
                    opContext, indexMap.getIndexName(), indexMap.getMappings(), settings, true);
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            })
        .filter(Objects::nonNull)
        .filter(ReindexConfig::hasNewStructuredProperty)
        .collect(Collectors.toList());
  }

  public ReindexConfig buildReindexState(
      @Nonnull OperationContext opContext,
      String indexName,
      Map<String, Object> mappings,
      Map<String, Object> settings)
      throws IOException {
    return buildReindexState(opContext, indexName, mappings, settings, false);
  }

  public ReindexConfig buildReindexState(
      @Nonnull OperationContext opContext,
      String indexName,
      Map<String, Object> mappings,
      Map<String, Object> settings,
      boolean copyStructuredPropertyMappings)
      throws IOException {
    ReindexConfig.ReindexConfigBuilder builder =
        ReindexConfig.builder()
            .name(indexName)
            .enableIndexSettingsReindex(indexConfig.isEnableSettingsReindex())
            .enableIndexMappingsReindex(indexConfig.isEnableMappingsReindex())
            .enableStructuredPropertiesReindex(
                structPropConfig.isEnabled()
                    && structPropConfig.isSystemUpdateEnabled()
                    && !copyStructuredPropertyMappings)
            .enableStructuredPropertyTypeMismatchReindex(
                structPropConfig.isEnabled()
                    && structPropConfig.isSystemUpdateEnabled()
                    && structPropConfig.isTypeMismatchReindexEnabled()
                    && !copyStructuredPropertyMappings)
            .enableStructuredPropertyCopyToMismatchReindex(
                structPropConfig.isEnabled()
                    && structPropConfig.isSystemUpdateEnabled()
                    && structPropConfig.isCopyToMismatchReindexEnabled()
                    && !copyStructuredPropertyMappings)
            .version(gitVersion.getVersion())
            .settingsComparisonShim(searchClient);

    Map<String, Object> baseSettings = new HashMap<>(settings);
    baseSettings.put(NUMBER_OF_SHARDS, indexConfig.getNumShards());
    baseSettings.put(NUMBER_OF_REPLICAS, indexConfig.getNumReplicas());
    // Use zstd in OS only and only if KNN is not enabled (codec settings conflict with KNN)
    // In ES we can use it in the future with best_compression
    if (isOpenSearch29OrHigher(opContext) && !isKnnEnabled(baseSettings)) {
      baseSettings.put("codec", "zstd_no_dict");
    }
    // refresh_interval is owned by refreshIntervals, not the generic settings override map.
    // Remaining overrides are deep-merged so a nested key (for example analysis.filter) does not
    // replace the generated settings object.
    Map<String, Object> settingOverrides =
        new HashMap<>(indexSettingOverrides.getOrDefault(indexName, Map.of()));
    if (settingOverrides.containsKey(REFRESH_INTERVAL)) {
      log.warn(
          "Index {} ignores settingsOverrides refresh_interval={}. Set elasticsearch.index.refreshIntervals instead.",
          indexName,
          settingOverrides.get(REFRESH_INTERVAL));
    }
    settingOverrides.remove(REFRESH_INTERVAL);
    mergeSettings(baseSettings, settingOverrides);
    String refreshInterval =
        RefreshIntervalResolver.toSetting(
            RefreshIntervalResolver.resolveSeconds(
                indexConfig.getRefreshIntervals(),
                opContext.getSearchContext().getIndexConvention(),
                opContext,
                indexName));
    baseSettings.put(REFRESH_INTERVAL, refreshInterval);
    Map<String, Object> targetSetting = ImmutableMap.of("index", baseSettings);
    builder.targetSettings(targetSetting);

    // Check if index exists
    boolean exists =
        searchClient.indexExists(opContext, new GetIndexRequest(indexName), requestOptionsLong);
    builder.exists(exists);

    // If index doesn't exist, no reindex
    if (!exists) {
      log.info("Index {}: creating with refresh_interval={}", indexName, refreshInterval);
      builder.targetMappings(mappings);
      return builder.build();
    }

    Settings currentSettings =
        searchClient
            .getIndexSettings(
                opContext, new GetSettingsRequest().indices(indexName), requestOptionsLong)
            .getIndexToSettings()
            .values()
            .iterator()
            .next();
    builder.currentSettings(currentSettings);
    String currentRefresh = currentSettings.get(INDEX_REFRESH_INTERVAL);
    if (!RefreshIntervalResolver.sameDuration(refreshInterval, currentRefresh)) {
      log.info(
          "Index {}: refresh_interval desired={} current={}",
          indexName,
          refreshInterval,
          currentRefresh);
    }

    Map<String, Object> currentMappings =
        searchClient
            .getIndexMapping(
                opContext, new GetMappingsRequest().indices(indexName), requestOptionsLong)
            .mappings()
            .values()
            .stream()
            .findFirst()
            .get()
            .getSourceAsMap();
    builder.currentMappings(currentMappings);

    // A definition-driven target can declare more fields than the index's total-fields limit
    // allows; a reindex from it then fails to create its destination until the limit is raised.
    final Map<String, Object> targetMappings =
        shouldPreserveStructuredPropertyMappings(copyStructuredPropertyMappings)
            ? mergeStructuredPropertyMappings(mappings, currentMappings)
            : mappings;

    builder.targetMappings(targetMappings);
    return builder.build();
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> copyForStructuredPropertyMerge(Map<String, Object> mappings) {
    Map<String, Object> mutableMappings = new HashMap<>(mappings);
    Object properties = mutableMappings.get(PROPERTIES);
    if (properties instanceof Map) {
      Map<String, Object> mutableProperties = new HashMap<>((Map<String, Object>) properties);
      Object structuredProperties = mutableProperties.get(STRUCTURED_PROPERTY_MAPPING_FIELD);
      if (structuredProperties instanceof Map) {
        mutableProperties.put(
            STRUCTURED_PROPERTY_MAPPING_FIELD,
            new HashMap<>((Map<String, Object>) structuredProperties));
      }
      mutableMappings.put(PROPERTIES, mutableProperties);
    }
    return mutableMappings;
  }

  /**
   * Whether the current index's structured-property field mappings should be carried into the
   * target mappings. True when the caller explicitly asks for it: a definition upsert adds one
   * property and keeps the rest. Also true when structured properties are disabled: no definitions
   * are loaded then, so the target holds an empty dynamic:false structuredProperties container, and
   * a reindex from it would leave every existing value unindexed. When structured properties are
   * enabled, system-update builds the target from the active definitions, so a reindex converges
   * the index to them; systemUpdateEnabled only decides whether a structured-property difference
   * may trigger that reindex.
   */
  private boolean shouldPreserveStructuredPropertyMappings(boolean copyStructuredPropertyMappings) {
    return copyStructuredPropertyMappings || !structPropConfig.isEnabled();
  }

  private static boolean isKnnEnabled(Map<String, Object> baseSettings) {
    return baseSettings.get("knn") == Boolean.TRUE;
  }

  /**
   * Merges the current index's structured-property mappings into a shallow mutable copy of {@code
   * targetMappings} and returns that copy; returns {@code targetMappings} unchanged when the
   * current index has none to merge. The copy (rather than an in-place merge) keeps caller-supplied
   * maps untouched: V2SemanticSearchMappingsBuilder supplies the semantic index target as
   * ImmutableMaps, where an in-place merge throws a message-less UnsupportedOperationException.
   */
  @SuppressWarnings("unchecked")
  private Map<String, Object> mergeStructuredPropertyMappings(
      Map<String, Object> targetMappings, Map<String, Object> currentMappings) {
    // Extract current structured property mapping (entire object, not just properties)
    Map<String, Object> currentStructuredPropertyMapping =
        (Map<String, Object>)
            Optional.ofNullable(currentMappings.get(PROPERTIES))
                .map(props -> ((Map<String, Object>) props).get(STRUCTURED_PROPERTY_MAPPING_FIELD))
                .orElse(new HashMap<>());

    if (currentStructuredPropertyMapping.isEmpty()) {
      return targetMappings;
    }

    Map<String, Object> merged = copyForStructuredPropertyMerge(targetMappings);

    // computeIfAbsent (vs the previous detached orElse(new HashMap<>())) also makes a target
    // without a root "properties" entry merge correctly instead of into a discarded map.
    Map<String, Object> targetProperties =
        (Map<String, Object>)
            merged.computeIfAbsent(PROPERTIES, k -> new HashMap<String, Object>());

    Map<String, Object> targetStructuredPropertyMapping =
        (Map<String, Object>)
            targetProperties.computeIfAbsent(
                STRUCTURED_PROPERTY_MAPPING_FIELD, k -> new HashMap<>());

    // Merge top-level fields from current mapping (type, dynamic, etc.)
    mergeTopLevelFields(targetStructuredPropertyMapping, currentStructuredPropertyMapping);

    // Merge properties separately to handle nested field conflicts properly
    mergeStructuredProperties(targetStructuredPropertyMapping, currentStructuredPropertyMapping);

    return merged;
  }

  @SuppressWarnings("unchecked")
  // ES8+ includes additional top level fields that we don't want to wipe out or detect as
  // differences
  private void mergeTopLevelFields(Map<String, Object> target, Map<String, Object> current) {
    current.entrySet().stream()
        .filter(entry -> !PROPERTIES.equals(entry.getKey())) // Skip properties field
        .forEach(entry -> target.putIfAbsent(entry.getKey(), entry.getValue()));
  }

  @SuppressWarnings("unchecked")
  private void mergeStructuredProperties(Map<String, Object> target, Map<String, Object> current) {
    Map<String, Object> currentProperties =
        (Map<String, Object>) current.getOrDefault(PROPERTIES, new HashMap<>());

    if (currentProperties.isEmpty()) {
      return;
    }

    Map<String, Object> targetProperties =
        (Map<String, Object>) target.computeIfAbsent(PROPERTIES, k -> new HashMap<>());

    // Merge properties - current properties take precedence over target for conflicts
    Map<String, Object> mergedProperties = new HashMap<>(targetProperties);
    mergedProperties.putAll(currentProperties);

    target.put(PROPERTIES, mergedProperties);
  }

  public ReindexResult buildIndex(@Nonnull OperationContext opContext, ReindexConfig indexState)
      throws IOException {
    ReindexResult result;
    // If index doesn't exist, create index
    if (!indexState.exists()) {
      Map<String, Object> mappings = indexState.targetMappings();
      if (replacesRetiredV2(opContext, indexState.name())) {
        mappings = IndexMigrationStamp.stamped(mappings, IndexMigrationStamp.INCOMPLETE);
      }
      createIndex(opContext, indexState.name(), mappings, indexState.targetSettings());
      result = ReindexResult.CREATED_NEW;
      return result;
    }
    logIndexMappings(indexState);

    // If there are no updates to mappings and settings, return
    if (!indexState.requiresApplyMappings() && !indexState.requiresApplySettings()) {
      if (putUnmappedStructuredPropertyFields(opContext, indexState, true)) {
        return ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED;
      }
      log.info("No updates to index {}", indexState.name());
      result = ReindexResult.NOT_REINDEXED_NOTHING_APPLIED;
      return result;
    }

    if (!indexState.requiresReindex()) {
      // no need to reindex and only new mappings or dynamic settings
      result = ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED;

      // Just update the additional mappings
      applyMappings(opContext, indexState, true);
      failIfV3IndexServingReadsNeedsRebuild(opContext, indexState);

      if (indexState.requiresApplySettings()) {
        UpdateSettingsRequest request = new UpdateSettingsRequest(indexState.name());
        Map<String, Object> indexSettings =
            ((Map<String, Object>) indexState.targetSettings().get("index"))
                .entrySet().stream()
                    .filter(e -> ReindexConfig.SETTINGS_DYNAMIC.contains(e.getKey()))
                    .collect(Collectors.toMap(e -> "index." + e.getKey(), Map.Entry::getValue));
        request.settings(indexSettings);

        boolean ack =
            searchClient
                .updateIndexSettings(opContext, request, requestOptionsLong)
                .isAcknowledged();
        String currentRefresh =
            indexState.currentSettings() == null
                ? null
                : indexState.currentSettings().get(INDEX_REFRESH_INTERVAL);
        log.info(
            "Updated index {} settings. desired refresh_interval={} current refresh_interval={} settings={} acknowledged={}",
            indexState.name(),
            indexSettings.get(INDEX_REFRESH_INTERVAL),
            currentRefresh,
            ReindexConfig.OBJECT_MAPPER.writeValueAsString(indexSettings),
            ack);
      }
    } else {
      try {
        result = reindex(opContext, indexState);
      } catch (Throwable e) {
        throw new RuntimeException(e);
      }
    }
    return result;
  }

  /**
   * Check if a specific index has 0 replicas and >0 documents, then increase its replica count to
   * 1.
   *
   * @param indexName The name of the index to check
   * @param dryRun If true, report what would happen without making changes
   * @return Map containing operation details
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  private Map<String, Object> increaseReplicasForActiveIndices(
      @Nonnull OperationContext opContext, String indexName, boolean dryRun) throws IOException {
    Map<String, Object> result = new HashMap<>();
    result.put("indexName", indexName);
    result.put("changed", false);
    result.put("dryRun", dryRun);
    GetIndexRequest getIndexRequest = new GetIndexRequest(indexName);
    GetIndexResponse response =
        searchClient.getIndex(opContext, getIndexRequest, requestOptionsLong);
    Map<String, Settings> indexToSettings = response.getSettings();
    Optional<String> key = indexToSettings.keySet().stream().findFirst();
    String thekey = key.get();
    Settings indexSettings = indexToSettings.get(thekey);
    int replicaCount = Integer.parseInt(indexSettings.get("index.number_of_replicas", "1"));
    CountRequest countRequest = new CountRequest(indexName);
    CountResponse countResponse = searchClient.count(opContext, countRequest, requestOptionsLong);
    long docCount = countResponse.getCount();
    result.put("currentReplicas", replicaCount);
    result.put("documentCount", docCount);
    // Check if index has 0 replicas and >0 documents
    if (replicaCount == 0 && docCount > 0) {
      if (!dryRun) {
        // Update replica count to X
        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(indexName);
        Settings.Builder settingsBuilder =
            Settings.builder().put("index.number_of_replicas", indexConfig.getNumReplicas());
        updateSettingsRequest.settings(settingsBuilder);
        searchClient.updateIndexSettings(opContext, updateSettingsRequest, requestOptionsLong);
      }
      result.put("changed", true);
      result.put("action", "Increase replicas from 0 to " + indexConfig.getNumReplicas());
    } else {
      result.put("action", "No change needed");
    }
    return result;
  }

  /**
   * Check if a specific index has 0 documents and replicas > 0, then set its replica count to 0.
   *
   * @param indexName The name of the index to check
   * @param dryRun If true, report what would happen without making changes
   * @return Map containing operation details
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  private Map<String, Object> reduceReplicasForEmptyIndices(
      @Nonnull OperationContext opContext, String indexName, boolean dryRun) throws IOException {
    Map<String, Object> result = new HashMap<>();
    result.put("indexName", indexName);
    result.put("changed", false);
    result.put("dryRun", dryRun);
    GetIndexRequest getIndexRequest = new GetIndexRequest(indexName);
    if (!searchClient.indexExists(opContext, getIndexRequest, requestOptionsLong)) {
      result.put("skipped", true);
      result.put("reason", "Index does not exist");
      return result;
    }
    GetIndexResponse response =
        searchClient.getIndex(opContext, getIndexRequest, requestOptionsLong);
    Map<String, Settings> indexToSettings = response.getSettings();
    Optional<String> key = indexToSettings.keySet().stream().findFirst();
    String thekey = key.get();
    Settings indexSettings = indexToSettings.get(thekey);
    int replicaCount = Integer.parseInt(indexSettings.get("index.number_of_replicas", "1"));
    CountRequest countRequest = new CountRequest(indexName);
    CountResponse countResponse = searchClient.count(opContext, countRequest, requestOptionsLong);
    long docCount = countResponse.getCount();
    result.put("currentReplicas", replicaCount);
    result.put("documentCount", docCount);
    // Check if index has 0 documents and replicas > 0
    if (docCount == 0 && replicaCount > 0) {
      if (!dryRun) {
        // Set replica count to 0
        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(indexName);
        Settings.Builder settingsBuilder = Settings.builder().put("index.number_of_replicas", 0);
        updateSettingsRequest.settings(settingsBuilder);
        searchClient.updateIndexSettings(opContext, updateSettingsRequest, requestOptionsLong);
      }
      result.put("changed", true);
      result.put("action", "Decrease replicas from " + replicaCount + " to 0");
    } else {
      result.put("action", "No change needed");
    }
    return result;
  }

  public String createOperationSummary(
      Map<String, Object> increaseResult, Map<String, Object> reduceResult) {
    StringBuilder summary = new StringBuilder();
    String indexName = (String) increaseResult.get("indexName");
    boolean dryRun = (Boolean) increaseResult.get("dryRun");
    summary
        .append("Index: ")
        .append(indexName)
        .append(" (")
        .append(dryRun ? "DRY RUN" : "LIVE")
        .append(")\n");
    // Document count info
    long docCount = (long) increaseResult.get("documentCount");
    summary
        .append("Status: ")
        .append(docCount > 0 ? "Active" : "Empty")
        .append(" (")
        .append(docCount)
        .append(" docs)\n");
    // Replica changes summary
    int currentReplicas = (int) increaseResult.get("currentReplicas");
    summary.append("Replicas: ").append(currentReplicas).append(" → ");
    boolean increased =
        increaseResult.containsKey("changed") && (Boolean) increaseResult.get("changed");
    boolean reduced = reduceResult.containsKey("changed") && (Boolean) reduceResult.get("changed");
    if (increased) {
      summary.append("" + indexConfig.getNumReplicas() + " (increased)");
    } else if (reduced) {
      summary.append("0 (reduced)");
    } else {
      summary.append(currentReplicas).append(" (unchanged)");
    }
    // Add reason if no change
    if (!increased && !reduced) {
      if (docCount > 0 && currentReplicas > 0) {
        summary.append(" - already optimized");
      } else if (docCount == 0 && currentReplicas == 0) {
        summary.append(" - already optimized");
      }
    }
    return summary.toString();
  }

  public void tweakReplicas(
      @Nonnull OperationContext opContext, ReindexConfig indexState, boolean dryRun)
      throws IOException {
    Map<String, Object> result =
        increaseReplicasForActiveIndices(opContext, indexState.name(), dryRun);
    Map<String, Object> resultb =
        reduceReplicasForEmptyIndices(opContext, indexState.name(), dryRun);
    log.info(
        "Tweaked replicas index {}: {}",
        indexState.name(),
        createOperationSummary(result, resultb));
  }

  /**
   * Apply mappings changes if reindex is not required
   *
   * @param indexState the state of the current and target index settings/mappings
   * @param suppressError during reindex logic this is not an error, for structured properties it is
   *     an error
   * @throws IOException communication issues with ES
   */
  public void applyMappings(
      @Nonnull OperationContext opContext, ReindexConfig indexState, boolean suppressError)
      throws IOException {
    if (indexState.isPureMappingsAddition()
        || indexState.isPureStructuredPropertyAddition()
        || indexState.isInPlaceMappingParameterUpdate()) {
      Map<String, Object> mappingsToPut =
          ReindexConfig.mappingsWithoutMappedStructuredPropertyFields(
              indexState.targetMappings(), indexState.currentMappings());
      if (indexState.cannotApplyKnnVectorMappingInPlace()) {
        log.error(
            "Index: {} - Skipping knn_vector mapping update because index.knn is false and"
                + " settings reindex is disabled. OpenSearch cannot add knn_vector while"
                + " index.knn is false (the setting is final on k-NN 2.19+). Set"
                + " ELASTICSEARCH_INDEX_BUILDER_SETTINGS_REINDEX=true and rerun system-update,"
                + " or recreate the index (for example documentindex_v3).",
            indexState.name());
        mappingsToPut = ReindexConfig.mappingsWithoutKnnVectorFields(mappingsToPut);
        if (!ReindexConfig.mappingHasProperties(mappingsToPut)) {
          log.info(
              "Index: {} - No remaining mappings to apply in place after omitting knn_vector.",
              indexState.name());
          return;
        }
      }
      log.info("Updating index {} mappings in place.", indexState.name());
      // _meta is provenance written when an index is created (see V3DocumentIdScheme). A
      // put-mapping onto an existing index must not relabel it, so the stamp never travels here.
      Map<String, Object> mappings = new HashMap<>(mappingsToPut);
      mappings.remove(V3DocumentIdScheme.META);
      Set<String> newFields = new TreeSet<>(ReindexConfig.structuredPropertyFieldIds(mappings));
      try {
        searchClient.putIndexMapping(
            opContext,
            new PutMappingRequest(indexState.name()).source(mappings),
            requestOptionsLong);
        if (!newFields.isEmpty()) {
          logAddedStructuredPropertyFields(indexState, newFields, suppressError);
        }
      } catch (IOException | RuntimeException e) {
        // System-update sends new structured-property fields along with the index's other mapping
        // changes, and they can push the index past its total-fields limit. When the engine
        // rejects the put, the other changes go in without them, and they wait for the next
        // definition upsert or reindex. Any other failure, and any failure of a definition upsert
        // (suppressError=false), propagates, so the next run sends the full put again.
        if (!suppressError || newFields.isEmpty() || !isMappingRejection(e)) {
          throw e;
        }
        log.warn(
            "Index: {} - Put-mapping rejected, retrying without the new structured property fields"
                + " {}",
            indexState.name(),
            newFields,
            e);
        // Against itself every structured-property field counts as mapped, so this drops them all.
        Map<String, Object> withoutStructuredPropertyFields =
            ReindexConfig.mappingsWithoutMappedStructuredPropertyFields(mappings, mappings);
        try {
          searchClient.putIndexMapping(
              opContext,
              new PutMappingRequest(indexState.name()).source(withoutStructuredPropertyFields),
              requestOptionsLong);
        } catch (IOException | RuntimeException retryFailure) {
          if (retryFailure != e) {
            retryFailure.addSuppressed(e);
          }
          throw retryFailure;
        }
        log.error(
            "Index: {} - Applied the mapping changes without the new structured property fields {};"
                + " a definition upsert or a reindex adds them. If the rejection names the"
                + " total-fields limit, raise index.mapping.total_fields.limit on the index for an"
                + " upsert, or in the settings overrides for a reindex.",
            indexState.name(),
            newFields);
      }
      log.info("Updated index {} with new mappings", indexState.name());
    } else {
      // Reached when the mappings differ but put-mapping cannot express the diff: not a pure
      // field addition, not a pure structured-property addition, and not confined to an
      // in-place updatable parameter. buildIndex passes suppressError=true, so without this
      // warning the upgrade step reports success while the index mapping is silently left
      // untouched — the operator sees no reindex and no change.
      boolean addedStructuredPropertyFields =
          putUnmappedStructuredPropertyFields(opContext, indexState, suppressError);
      log.warn(
          "Index: {} - Mapping changes were NOT applied{}: put-mapping cannot express this diff,"
              + " so a reindex is required to pick them up."
              + " requiresReindex={}, enableIndexMappingsReindex={}."
              + " If reindexing is disabled, enable ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX"
              + " or the new mappings will keep being ignored.",
          indexState.name(),
          addedStructuredPropertyFields ? " beyond the new structured property fields" : "",
          indexState.requiresReindex(),
          indexState.enableIndexMappingsReindex());
      if (v3IndexNeedsRebuild(opContext, indexState)) {
        // Search V3 writes values for root fields an older V3 mapping declares as aliases, and the
        // engine rejects writes to an alias, so this index stops taking V3 writes; an older V3
        // mapping without the shared full-text fields leaves V3 search matching nothing. Other
        // unapplied changes keep only the warning above: Elasticsearch 8 can report spurious
        // mapping drift on every upgrade, so an error for each of them would also fire on healthy
        // indices.
        log.error(
            "Search V3 index {} keeps its previous mapping, so V3 writes to it can be rejected and"
                + " V3 reads can miss fields. Rebuild it: run system-update with"
                + " ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true, then RestoreIndices.",
            indexState.name());
      }
      // A definition upsert (suppressError=false) that added its fields did what it was for; the
      // warning above already reports the rest of the diff.
      if (!suppressError && !addedStructuredPropertyFields) {
        if (EntityIndexVersion.V3.matches(indexState.name())) {
          log.error(
              "Attempted to apply invalid mappings for {}.\n{}",
              indexState.name(),
              String.join(
                  "\n",
                  ReindexConfig.compactMappingDiff(
                      propertiesOf(indexState.currentMappings()),
                      propertiesOf(indexState.targetMappings()))));
        } else {
          log.error(
              "Attempted to apply invalid mappings. Current: {} Target: {}",
              indexState.currentMappings(),
              indexState.targetMappings());
        }
      }
    }
  }

  /**
   * Adds the structured property fields the index does not map yet, when nothing else on the index
   * changes or when the rest of the mapping change cannot be applied in place, such as a type or
   * analyzer change that waits for a reindex. The put carries only the structured property
   * container with those fields, so a pending change elsewhere cannot fail it; put-mapping merges,
   * and every other field keeps its live mapping. A definition upsert takes this path too when such
   * a change is pending on the index.
   *
   * @return whether the put added fields
   */
  private boolean putUnmappedStructuredPropertyFields(
      @Nonnull OperationContext opContext, @Nonnull ReindexConfig indexState, boolean suppressError)
      throws IOException {
    Map<String, Object> mappings =
        ReindexConfig.unmappedStructuredPropertyFieldsOnly(
            indexState.targetMappings(), indexState.currentMappings());
    if (mappings.isEmpty()) {
      return false;
    }
    Set<String> newFields = new TreeSet<>(ReindexConfig.structuredPropertyFieldIds(mappings));
    try {
      searchClient.putIndexMapping(
          opContext, new PutMappingRequest(indexState.name()).source(mappings), requestOptionsLong);
    } catch (IOException | RuntimeException e) {
      // As with the other in-place puts, only a rejection is logged and left for later. Any other
      // failure, such as a timeout, fails the step, and the next run sends the put again.
      if (!suppressError || !isMappingRejection(e)) {
        throw e;
      }
      log.error(
          "Index: {} - Put-mapping rejected the new structured property fields {}; a definition"
              + " upsert or a reindex adds them. If the rejection names the total-fields limit,"
              + " raise index.mapping.total_fields.limit on the index for an upsert, or in the"
              + " settings overrides for a reindex.",
          indexState.name(),
          newFields,
          e);
      return false;
    }
    logAddedStructuredPropertyFields(indexState, newFields, suppressError);
    return true;
  }

  /**
   * Adds the structured property fields the index does not map yet, before a fill writes into it.
   * Values written without their field would stay unsearchable, so a rejected put fails here
   * instead of only being logged.
   */
  public void addUnmappedStructuredPropertyFields(
      @Nonnull OperationContext opContext, @Nonnull ReindexConfig indexState) throws IOException {
    putUnmappedStructuredPropertyFields(opContext, indexState, false);
  }

  private static void logAddedStructuredPropertyFields(
      @Nonnull ReindexConfig indexState, @Nonnull Set<String> fields, boolean suppressError) {
    if (suppressError && !mapsStructuredPropertiesDynamically(indexState.currentMappings())) {
      // System-update adds fields the index was missing, possibly while values for them were
      // written; put-mapping does not index what documents already hold. Under a dynamic
      // container a written value would have mapped its field, so none can be unindexed there.
      log.warn(
          "Index: {} - Added structured property fields {}. Values that documents already held"
              + " for them stay unsearchable until RestoreIndices rewrites those documents.",
          indexState.name(),
          fields);
    } else {
      log.info("Index: {} - Added structured property fields {}", indexState.name(), fields);
    }
  }

  /** Whether the live structured property container maps new values dynamically. */
  private static boolean mapsStructuredPropertiesDynamically(
      @Nullable Map<String, Object> currentMappings) {
    if (currentMappings == null
        || !(currentMappings.get(PROPERTIES) instanceof Map<?, ?> properties)
        || !(properties.get(STRUCTURED_PROPERTY_MAPPING_FIELD) instanceof Map<?, ?> container)) {
      return false;
    }
    // A container without its own setting inherits the root's, which defaults to true.
    Object dynamic =
        container.containsKey("dynamic")
            ? container.get("dynamic")
            : currentMappings.getOrDefault("dynamic", true);
    return Boolean.TRUE.equals(dynamic) || "true".equals(dynamic);
  }

  /**
   * Error types an engine reports when it rejects a put-mapping body: a field past the total-fields
   * limit or a mapping the index cannot take. Both are a 400, but so is a closed index.
   */
  private static final Set<String> MAPPING_REJECTION_TYPES =
      Set.of("illegal_argument_exception", "mapper_parsing_exception", "mapper_exception");

  /**
   * Whether the engine rejected a put-mapping body. Anything else, such as a closed index, a
   * timeout, throttling, or a server or connection failure, may succeed on the next run.
   */
  private static boolean isMappingRejection(@Nonnull Exception e) {
    if (e instanceof ElasticsearchException elasticsearchException) {
      return elasticsearchException.status() == RestStatus.BAD_REQUEST.getStatus()
          && MAPPING_REJECTION_TYPES.contains(elasticsearchException.error().type());
    }
    // The OpenSearch client carries the error type only in the message.
    return e instanceof OpenSearchStatusException openSearchException
        && openSearchException.status() == RestStatus.BAD_REQUEST
        && openSearchException.getMessage() != null
        && MAPPING_REJECTION_TYPES.stream().anyMatch(openSearchException.getMessage()::contains);
  }

  /**
   * Stops system-update when a Search V3 index that serves reads still declares as aliases root
   * fields that are real fields now. Its writes are rejected and its reads miss those fields, so
   * search would quietly return wrong results. While V2 serves reads, the error applyMappings logs
   * is enough and the upgrade continues.
   */
  private void failIfV3IndexServingReadsNeedsRebuild(
      @Nonnull OperationContext opContext, @Nonnull ReindexConfig indexState) {
    if (v3IndexNeedsRebuild(opContext, indexState) && servesV3Reads(config.getEntityIndex())) {
      throw new IllegalStateException(
          String.format(
              "Search V3 index %s serves reads but keeps its previous mapping. Run system-update"
                  + " with ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true, then RestoreIndices,"
                  + " or turn V3 keyword and semantic reads off, with V2 on, until it is rebuilt.",
              indexState.name()));
    }
  }

  /**
   * Whether applyMappings leaves a Search V3 index declaring as aliases root fields that are real
   * fields now, or without the shared full-text fields V3 search reads. Only a rebuild fixes
   * either.
   */
  private static boolean v3IndexNeedsRebuild(
      @Nonnull OperationContext opContext, @Nonnull ReindexConfig indexState) {
    return !indexState.isPureMappingsAddition()
        && !indexState.isPureStructuredPropertyAddition()
        && !indexState.isInPlaceMappingParameterUpdate()
        && opContext.getSearchContext().getIndexConvention().isV3EntityIndexType(indexState.name())
        && (replacesRootAlias(indexState)
            || V3SearchFields.lacksSharedSearchFields(
                indexState.currentMappings(), indexState.targetMappings()));
  }

  private static boolean servesV3Reads(@Nullable EntityIndexConfiguration entityIndex) {
    return EntitySearchIndexResolver.shouldReadV3(entityIndex);
  }

  /** Whether a root field that the current mapping declares as an alias is a real field now. */
  private static boolean replacesRootAlias(@Nonnull ReindexConfig indexState) {
    Object current = indexState.currentMappings().get("properties");
    Object target = indexState.targetMappings().get("properties");
    if (!(current instanceof Map<?, ?> currentFields)
        || !(target instanceof Map<?, ?> targetFields)) {
      return false;
    }
    return currentFields.entrySet().stream()
        .anyMatch(
            field ->
                isAlias(field.getValue())
                    && targetFields.containsKey(field.getKey())
                    && !isAlias(targetFields.get(field.getKey())));
  }

  private static boolean isAlias(@Nullable Object mapping) {
    return mapping instanceof Map<?, ?> fieldMapping && "alias".equals(fieldMapping.get("type"));
  }

  public String reindexInPlaceAsync(
      @Nonnull OperationContext opContext,
      String indexAlias,
      @Nullable QueryBuilder filterQuery,
      BatchWriteOperationsOptions options,
      ReindexConfig config)
      throws Exception {
    GetAliasesResponse aliasesResponse =
        searchClient.getIndexAliases(
            opContext, new GetAliasesRequest(indexAlias), requestOptionsLong);
    if (aliasesResponse.getAliases().isEmpty()) {
      throw new IllegalArgumentException(
          String.format("Input to reindexInPlaceAsync should be an alias. %s is not", indexAlias));
    }

    // Point alias at new index. The destination receives this index's documents, so it keeps the
    // migration mark the target mappings do not carry.
    String nextIndexName = getNextIndexName(indexAlias, System.currentTimeMillis());
    createIndex(
        opContext,
        nextIndexName,
        IndexMigrationStamp.copyOnto(config.targetMappings(), config.currentMappings()),
        config.targetSettings());
    renameReindexedIndices(
        searchClient, opContext, indexAlias, null, nextIndexName, false, requestOptionsLong);
    int targetShards = extractTargetShards(config);

    Map<String, Object> reinfo =
        submitReindex(
            opContext,
            aliasesResponse.getAliases().keySet().toArray(new String[0]),
            nextIndexName,
            options.getBatchSize(),
            TimeValue.timeValueSeconds(options.getTimeoutSeconds()),
            filterQuery,
            targetShards);
    return (String) reinfo.get("taskId");
  }

  /**
   * Generate a unique index name based on timestamp. Used for creating temporary indices during
   * reindex operations.
   *
   * @param base The base index name
   * @param startTime The timestamp to use for uniqueness
   * @return A unique index name in the format base_timestamp
   */
  public static String getNextIndexName(String base, long startTime) {
    return base + "_" + startTime;
  }

  /**
   * Generates the name for a 'next' index used during incremental reindex. Uses a {@code _next_}
   * infix to distinguish from the standard {@code _<timestamp>} pattern used by in-place reindex.
   */
  /**
   * Generates the name for a 'next' index used during incremental reindex. Includes the upgrade
   * version so the backing index is identifiable after alias swap, and a timestamp for uniqueness.
   *
   * <p>ES index names cannot contain dots, so dots in the version are replaced with underscores.
   *
   * @param base the current index/alias name (e.g. "datasetindex_v2")
   * @param upgradeVersion the code version (e.g. "0.13.1-0")
   * @param startTime epoch millis for uniqueness
   */
  public static String getIncrementalNextIndexName(
      String base, String upgradeVersion, long startTime) {
    String sanitizedVersion = upgradeVersion.replace('.', '_');
    return base + "_" + sanitizedVersion + "_" + startTime;
  }

  /** Result of initiating an incremental reindex (Phase 1). */
  public record IncrementalReindexResult(
      String nextIndexName,
      long reindexStartTime,
      String taskId,
      boolean skippedEmpty,
      int targetShards,
      long sourceDocCount,
      Map<String, Object> reindexInfo) {}

  /**
   * Creates a 'next' index with the target mappings/settings and submits an async ES _reindex from
   * the current index, without blocking writes on the current index or swapping the alias.
   *
   * <p>This is Phase 1 of incremental reindex. The caller is responsible for persisting the
   * returned state (next index name, start time) and later triggering alias swap. After polling
   * completes, the caller should call {@link #undoReindexOptimalSettings} to restore normal index
   * settings.
   *
   * @param indexState the reindex config describing current vs target state
   * @param upgradeVersion the code version string for index naming (e.g. "0.13.1-0")
   * @return info about the created next index, including reindex metadata needed for polling
   */
  public IncrementalReindexResult buildIndexIncremental(
      @Nonnull OperationContext opContext, ReindexConfig indexState, String upgradeVersion)
      throws Throwable {
    final long startTime = System.currentTimeMillis();
    String nextIndexName =
        getIncrementalNextIndexName(indexState.name(), upgradeVersion, startTime);
    int targetShards = extractTargetShards(indexState);

    createReindexDestination(opContext, nextIndexName, indexState);

    long sourceDocCount = getSourceDocCount(opContext, indexState.name());
    if (sourceDocCount == 0) {
      log.info(
          "Incremental reindex: skipping _reindex for {} -> {} (0 docs in source)",
          indexState.name(),
          nextIndexName);
      return new IncrementalReindexResult(
          nextIndexName, startTime, null, true, targetShards, 0, Map.of());
    }

    Map<String, Object> reindexInfo =
        submitReindex(
            opContext,
            new String[] {indexState.name()},
            nextIndexName,
            reindexBatchSizeFor(opContext, nextIndexName, targetShards),
            null,
            null,
            targetShards);
    String taskId = (String) reindexInfo.get("taskId");

    log.info(
        "Incremental reindex: submitted _reindex task {} from {} to {} (source docs: {})",
        taskId,
        indexState.name(),
        nextIndexName,
        sourceDocCount);

    return new IncrementalReindexResult(
        nextIndexName, startTime, taskId, false, targetShards, sourceDocCount, reindexInfo);
  }

  /**
   * Restores index settings that were optimized for reindex (replicas, refresh interval, translog).
   * Should be called after {@link #pollReindexCompletion} succeeds.
   */
  public void undoReindexOptimalSettings(
      @Nonnull OperationContext opContext,
      String indexName,
      ReindexConfig indexState,
      Map<String, Object> reindexInfo)
      throws IOException {
    String targetReplicas =
        String.valueOf(((Map) indexState.targetSettings().get("index")).get(NUMBER_OF_REPLICAS));
    String targetRefresh =
        String.valueOf(((Map) indexState.targetSettings().get("index")).get(REFRESH_INTERVAL));
    setReindexOptimalSettingsUndo(opContext, indexName, targetReplicas, targetRefresh, reindexInfo);
  }

  /**
   * Result of polling a reindex to completion. {@code initialSourceDocCount} is the source count
   * sampled once before the equality retries. Callers that do not track a separate floor can omit
   * it; it then matches the live expected count. {@code taskLookup} is the last observed task
   * state, or null when the caller did not look one up.
   */
  public record PollReindexResult(
      boolean completed,
      Map<String, Object> latestReindexInfo,
      Pair<Long, Long> finalDocumentCounts,
      long initialSourceDocCount,
      ReindexTaskLookup taskLookup) {

    public PollReindexResult(
        boolean completed,
        Map<String, Object> latestReindexInfo,
        Pair<Long, Long> finalDocumentCounts) {
      this(completed, latestReindexInfo, finalDocumentCounts, finalDocumentCounts.getFirst(), null);
    }
  }

  /**
   * Outcome of looking up an ES {@code _reindex} task. Distinguishes blank ids and confirmed
   * not-found (safe for count-based completion) from transient lookup failures (must not complete
   * on counts alone — that reopens the mid-copy false-complete hole).
   */
  public enum ReindexTaskLookup {
    /** No usable task id (blank / malformed) — typical on some resume paths. */
    BLANK_TASK_ID,
    /** Task exists and is still running. */
    RUNNING,
    /** Task exists and reports completed. */
    COMPLETED,
    /** Task API returned empty (e.g. 404 after ES purged a finished task). */
    NOT_FOUND,
    /** Transient transport / API error fetching task status. */
    LOOKUP_ERROR
  }

  /**
   * Polls an in-progress reindex until document counts converge or timeout. Includes stall
   * detection with automatic reindex re-submission and progress estimation.
   *
   * <p>The {@code expectedCountSupplier} controls how the expected document count is resolved each
   * poll iteration. For the legacy blocked-writes path, pass {@code () -> getCount(sourceIndex)} to
   * re-query the live source (stable since writes are blocked). For incremental reindex where
   * writes continue to the source, pass a fixed snapshot: {@code () -> snapshotCount}.
   *
   * <p>Completion requires {@code dest >= expected} once the reindex task is known finished
   * (completed or confirmed not-found), or when there is no usable task id. A mid-copy sample where
   * counts already match while the task is still running does not complete. Transient task-status
   * lookup failures also do not complete on counts alone. Destination overshoot ({@code dest >
   * expected}) after the task finishes is accepted — writes between the launch-time snapshot and
   * scroll open are copied into the destination and are expected on busy indices.
   *
   * <p>When {@code allowDocCountMismatch} and {@code cloneIndices} are both enabled, the poll may
   * also finish once {@code dest} reaches the source count sampled once before {@code
   * getDocumentCounts} retries, and the task is {@code COMPLETED} or confirmed not-found. A blank
   * task id, a running task, or a failed status lookup does not take that exit. A poll that does
   * not finish is a hard failure for the caller: the alias is not swapped.
   *
   * @param sourceIndex the source index name (for logging and stall-retry resubmission)
   * @param destIndex the destination index name
   * @param expectedCountSupplier supplies the expected doc count; called each poll iteration
   * @param targetShards target shard count (needed if re-submitting reindex on stall)
   * @param reindexInfo mutable reindex info map from {@code submitReindex}; updated on stall-retry
   * @param taskId ES task ID for log correlation (may be empty if resuming a previous task)
   * @return poll result containing completion status, latest reindex info, and final doc counts
   */
  public PollReindexResult pollReindexCompletion(
      @Nonnull OperationContext opContext,
      String sourceIndex,
      String destIndex,
      Callable<Long> expectedCountSupplier,
      int targetShards,
      Map<String, Object> reindexInfo,
      String taskId)
      throws Throwable {
    final LongRunningOperationMetrics metrics =
        LongRunningOperationMetrics.begin(
            opContext.getMetricUtils().orElse(null),
            METRIC_PREFIX,
            Tags.of(
                LongRunningOperationMetrics.TAG_OPERATION,
                OPERATION_TYPE,
                LongRunningOperationMetrics.TAG_PHASE,
                PHASE_POLL));

    try {
      final long initialCheckIntervalMilli = 1000;
      final long finalCheckIntervalMilli = 60000;
      final long timeoutAt = computeTimeoutAt();

      Map<String, Object> latestReindexInfo = new HashMap<>(reindexInfo);
      final List<String> submittedTaskIds = new ArrayList<>();
      addTaskId(submittedTaskIds, taskId);
      addTaskId(submittedTaskIds, (String) reindexInfo.get("taskId"));
      int reindexCount = 1;
      // The batch size of the running task. Absent when the caller did not submit it (a resumed
      // run), in which case it is sized on the first retry only, so a reindex that never retries
      // does not look up mappings.
      Integer attemptBatchSize =
          reindexInfo.get(REINDEX_BATCH_SIZE_KEY) instanceof Integer recorded ? recorded : null;
      int count = 0;
      // The active ES task id changes each time we re-submit on stall; track it so status lookups
      // and diagnostics always reference the reindex that is currently running.
      String activeTaskId = taskId;
      // One successful sample, before getDocumentCounts re-reads the live supplier on every retry
      // and keeps the last value. That last read is tens of seconds after the scroll opened, so a
      // finished copy sits just under it and completedButShort resubmits. Transport failures use
      // the same count retry as the helper; a successful read is not repeated.
      final long initialSourceDocCount = sampleInitialSourceDocCount(expectedCountSupplier);
      final boolean allowDocCountMismatch =
          config.getBuildIndices().isAllowDocCountMismatch()
              && config.getBuildIndices().isCloneIndices();
      Pair<Long, Long> documentCounts =
          getDocumentCounts(opContext, expectedCountSupplier, destIndex);
      long documentCountsLastUpdated = System.currentTimeMillis();
      final long pollStartTimeMillis = documentCountsLastUpdated;
      final long pollStartDocCount = documentCounts.getSecond();
      long estimatedMinutesRemaining = 0;

      while (System.currentTimeMillis() < timeoutAt) {
        log.info(
            "Task: {} - Reindexing from {} to {} in progress...",
            activeTaskId,
            sourceIndex,
            destIndex);

        // Look up the task before counting: once it reports COMPLETED, every write is
        // acknowledged, so the (refreshed) count read afterwards is final.
        final ReindexTaskLookup taskLookup = lookupReindexTask(opContext, activeTaskId);
        Pair<Long, Long> latestCounts =
            getDocumentCounts(opContext, expectedCountSupplier, destIndex);
        long currentTime = System.currentTimeMillis();

        if (!latestCounts.equals(documentCounts)) {
          // Stall-detection bookkeeping only; the ETA below is computed unconditionally.
          documentCountsLastUpdated = currentTime;
          documentCounts = latestCounts;
        }

        estimatedMinutesRemaining =
            estimateMinutesRemaining(
                latestCounts.getSecond() - pollStartDocCount,
                currentTime - pollStartTimeMillis,
                latestCounts.getFirst() - latestCounts.getSecond());

        final long expectedCount = documentCounts.getFirst();
        final long destCount = documentCounts.getSecond();

        // dest >= expected: equality or overshoot after scroll captured writes past the launch
        // snapshot. Only accept when the task is known finished (or there is no usable task id) —
        // not while RUNNING, and not on LOOKUP_ERROR (transient getTask failures).
        if (destCount >= expectedCount && allowsCountBasedCompletion(taskLookup)) {
          log.info(
              "Reindex {} -> {} complete. expected={} dest={} taskLookup={} taskId={}",
              sourceIndex,
              destIndex,
              expectedCount,
              destCount,
              taskLookup,
              activeTaskId);
          // Volume for this family is destination documents (not entity URNs / aspect rows).
          recordReindexDocuments(metrics, destCount);
          metrics.recordPage();
          return new PollReindexResult(
              true, latestReindexInfo, documentCounts, initialSourceDocCount, taskLookup);
        }

        if (destCount >= expectedCount && taskLookup == ReindexTaskLookup.RUNNING) {
          log.info(
              "Document counts meet expected for {} -> {} (dest={} expected={}), but reindex task"
                  + " [{}] is still running. Continuing to poll.",
              sourceIndex,
              destIndex,
              destCount,
              expectedCount,
              activeTaskId);
        } else if (destCount >= expectedCount && taskLookup == ReindexTaskLookup.LOOKUP_ERROR) {
          log.warn(
              "Document counts meet expected for {} -> {} (dest={} expected={}), but task status"
                  + " lookup failed for [{}]. Continuing to poll (will not complete on counts alone).",
              sourceIndex,
              destIndex,
              destCount,
              expectedCount,
              activeTaskId);
        } else if (destCount < expectedCount) {
          float progressPercentage =
              expectedCount > 0 ? (100 * (1.0f * destCount)) / expectedCount : 0;

          log.warn(
              "Document counts do not match {} != {}. Complete: {}%. Estimated time remaining: {}"
                  + " minutes. Reindex task [{}]: {}",
              expectedCount,
              destCount,
              progressPercentage,
              estimatedMinutesRemaining,
              activeTaskId,
              taskLookup);
        }

        // Live expected count never settles while GMS is still writing. Measure those copies
        // against the pre-loop sample instead. Stricter than allowsCountBasedCompletion: a blank
        // task id is not evidence the copy finished, so a resumed reindex cannot swap early.
        if (allowDocCountMismatch
            && allowsSnapshotFloorCompletion(taskLookup)
            && destCount >= initialSourceDocCount) {
          log.info(
              "Reindex complete (initial-count match): {} -> {} dest={} initialSource={} expected={}"
                  + " taskLookup={} taskId={}",
              sourceIndex,
              destIndex,
              destCount,
              initialSourceDocCount,
              expectedCount,
              taskLookup,
              activeTaskId);
          recordReindexDocuments(metrics, destCount);
          metrics.recordPage();
          return new PollReindexResult(
              true, latestReindexInfo, documentCounts, initialSourceDocCount, taskLookup);
        }

        // A completed task whose destination is still short of the source dropped documents.
        // Waiting
        // out the no-progress timer is pointless, so re-trigger immediately; the retry (bounded by
        // numRetries) lets a transient shortfall converge on a fresh attempt, and a persistent one
        // fails loudly once retries are exhausted. Overshoot (dest > expected) is accepted above
        // once
        // the task is finished — it is not treated as a drop.
        final boolean completedButShort =
            taskLookup == ReindexTaskLookup.COMPLETED && destCount < expectedCount;

        final long lastUpdateDelta = System.currentTimeMillis() - documentCountsLastUpdated;
        final int noProgressRetryMinutes = getReindexNoProgressRetryMinutes();
        final boolean noProgressStall = lastUpdateDelta > (noProgressRetryMinutes * 60L * 1000);
        if (completedButShort || noProgressStall) {
          if (isWaitForUnresolvedReindexTaskEnabled() && isUnresolvedReindexTask(taskLookup)) {
            // Keep the in-flight ES task; stacking another _reindex into the same destination
            // causes version conflicts and retry-limit timeouts while dest already matches.
            log.warn(
                "Skipping reindex retry for {} because ES task [{}] is still {}. "
                    + "waitForUnresolvedReindexTask is enabled; would otherwise have retried due to"
                    + " no progress for {} minutes.",
                sourceIndex,
                activeTaskId,
                taskLookup,
                noProgressRetryMinutes);
            documentCountsLastUpdated = System.currentTimeMillis();
          } else if (reindexCount <= indexConfig.getNumRetries()) {
            log.warn(
                "Re-triggering reindex #{} for {} ({}). Prior task [{}]: {}",
                reindexCount,
                sourceIndex,
                completedButShort
                    ? "task completed but destination is short"
                    : String.format("no progress for %d minutes", noProgressRetryMinutes),
                activeTaskId,
                taskLookup);
            if (attemptBatchSize == null) {
              attemptBatchSize = reindexBatchSizeFor(opContext, destIndex, targetShards);
            }
            // A task that finished with documents missing most often lost whole bulks to the
            // node's indexing-pressure limit. Resubmitting at the same size fails the same way.
            attemptBatchSize =
                ReindexBatchSizer.retryBatchSize(
                    attemptBatchSize,
                    completedButShort,
                    getReindexBatchMinSize(),
                    getReindexBatchSize());
            if (completedButShort) {
              log.warn("Reindex retry for {} uses batch size {}", sourceIndex, attemptBatchSize);
            }
            latestReindexInfo =
                submitReindex(
                    opContext,
                    new String[] {sourceIndex},
                    destIndex,
                    attemptBatchSize,
                    null,
                    null,
                    targetShards);
            // Follow the newly submitted task so subsequent status lookups reference the live
            // reindex.
            final Object resubmittedTaskId = latestReindexInfo.get("taskId");
            if (resubmittedTaskId != null) {
              activeTaskId = (String) resubmittedTaskId;
              addTaskId(submittedTaskIds, activeTaskId);
            }
            reindexCount++;
            documentCountsLastUpdated = System.currentTimeMillis();
          } else {
            log.warn("Reindex retry limit reached for {}.", sourceIndex);
            metrics.recordPage();
            break;
          }
        }

        metrics.recordPage();
        count++;
        Thread.sleep(Math.min(finalCheckIntervalMilli, initialCheckIntervalMilli * count));
      }
      // Note: recordPage() above counts poll ticks (sleep iterations), not data pages. For a
      // multi-hour reindex this over-reports relative to chunks of work processed; acceptable as a
      // liveness signal (poll is making progress) but not a throughput counter.

      final ReindexTaskLookup finalLookup = lookupReindexTask(opContext, activeTaskId);
      if (allowDocCountMismatch) {
        log.error(
            "Reindex {} -> {} failed. {} Last reindex task [{}].",
            sourceIndex,
            destIndex,
            snapshotFloorFailureDetail(
                documentCounts.getSecond(),
                initialSourceDocCount,
                documentCounts.getFirst(),
                finalLookup),
            activeTaskId);
      } else {
        log.error(
            "Reindex {} -> {} timed out or exhausted retries at {}/{} docs. Last reindex task [{}]: {}",
            sourceIndex,
            destIndex,
            documentCounts.getSecond(),
            documentCounts.getFirst(),
            activeTaskId,
            finalLookup);
      }
      logReindexFailureDiagnostics(opContext, sourceIndex, destIndex, submittedTaskIds);
      metrics.failed("timeout");
      recordReindexDocuments(metrics, documentCounts.getSecond());
      return new PollReindexResult(
          false, latestReindexInfo, documentCounts, initialSourceDocCount, finalLookup);
    } catch (Throwable t) {
      metrics.failed("unexpected");
      throw t;
    } finally {
      metrics.finish();
    }
  }

  private static final int MAX_LOGGED_REINDEX_FAILURES = 20;
  private static final java.util.regex.Pattern FAILED_FIELD_PATTERN =
      java.util.regex.Pattern.compile("field(?: \\[([^\\]]+)\\]|=\"([^\"]+)\")");

  /** Diagnostics run after a failure is already decided; they must not hold up the job's exit. */
  private static final Duration DIAGNOSTICS_BUDGET = Duration.ofSeconds(60);

  private static final RequestOptions DIAGNOSTICS_REQUEST_OPTIONS =
      RequestOptions.DEFAULT.toBuilder()
          .setRequestConfig(
              RequestConfig.custom().setConnectTimeout(5000).setSocketTimeout(10000).build())
          .build();

  private static Request diagnosticsRequest(String endpoint) {
    Request request = new Request("GET", endpoint);
    request.setOptions(DIAGNOSTICS_REQUEST_OPTIONS);
    return request;
  }

  /** A blank id would turn {@code GET /_tasks/<id>} into a listing of every task in the cluster. */
  private static boolean isUsableTaskId(@Nullable String taskId) {
    return taskId != null && !taskId.isBlank() && taskId.contains(":");
  }

  private static void addTaskId(List<String> taskIds, @Nullable String taskId) {
    if (isUsableTaskId(taskId) && !taskIds.contains(taskId)) {
      taskIds.add(taskId);
    }
  }

  /**
   * Logs why a reindex stopped short, read from the stored results of its tasks. The high-level
   * get-task API returns only the status counters, so the failures (rejected documents, search
   * failures, task errors) are read from the raw {@code _tasks} response. Best effort: never
   * throws.
   */
  @VisibleForTesting
  public void logReindexFailureDiagnostics(
      @Nonnull OperationContext opContext,
      String sourceIndex,
      String destIndex,
      List<String> taskIds) {
    logReindexFailureDiagnostics(
        opContext, sourceIndex, destIndex, taskIds, System::currentTimeMillis);
  }

  @VisibleForTesting
  public void logReindexFailureDiagnostics(
      @Nonnull OperationContext opContext,
      String sourceIndex,
      String destIndex,
      List<String> taskIds,
      LongSupplier clock) {
    final long deadline = clock.getAsLong() + DIAGNOSTICS_BUDGET.toMillis();
    int logged = 0;
    for (String taskId : taskIds) {
      if (!isUsableTaskId(taskId)) {
        continue;
      }
      if (clock.getAsLong() > deadline) {
        log.warn("Reindex diagnostics stopped after {}s", DIAGNOSTICS_BUDGET.toSeconds());
        return;
      }
      try {
        RawResponse response =
            searchClient.performLowLevelRequest(opContext, diagnosticsRequest("/_tasks/" + taskId));
        Map<String, Object> task =
            ObjectMapperContext.defaultMapper.readValue(
                response.getEntity().getContent(), Map.class);
        Map<String, Object> result =
            (Map<String, Object>) task.getOrDefault("response", Collections.emptyMap());
        Map<String, Object> status =
            (Map<String, Object>)
                ((Map<String, Object>) task.getOrDefault("task", Collections.emptyMap()))
                    .getOrDefault("status", Collections.emptyMap());
        Map<String, Object> counts = result.isEmpty() ? status : result;
        log.warn(
            "Reindex {} -> {} task {}: completed={}, total={}, created={}, updated={}, "
                + "version_conflicts={}, retries={}, canceled={}",
            sourceIndex,
            destIndex,
            taskId,
            task.get("completed"),
            counts.get("total"),
            counts.get("created"),
            counts.get("updated"),
            counts.get("version_conflicts"),
            counts.get("retries"),
            counts.get("canceled"));
        if (task.get("error") != null) {
          log.error("Reindex task {} error: {}", taskId, task.get("error"));
        }
        List<Map<String, Object>> failures =
            new ArrayList<>((List<Map<String, Object>>) result.getOrDefault("failures", List.of()));
        for (Map<String, Object> slice :
            (List<Map<String, Object>>) result.getOrDefault("slices", List.of())) {
          if (slice != null) {
            failures.addAll((List<Map<String, Object>>) slice.getOrDefault("failures", List.of()));
          }
        }
        if (failures.isEmpty()) {
          log.warn("Reindex task {} reported no failures", taskId);
        }
        for (Map<String, Object> failure : failures) {
          if (logged++ >= MAX_LOGGED_REINDEX_FAILURES) {
            log.warn("More reindex failures not logged (limit {})", MAX_LOGGED_REINDEX_FAILURES);
            return;
          }
          logReindexFailure(
              opContext, sourceIndex, ReindexFailure.parse(taskId, failure), clock, deadline);
        }
      } catch (ConnectException
          | NoRouteToHostException
          | UnknownHostException
          | SocketTimeoutException
          | ConnectTimeoutException e) {
        log.warn(
            "Could not reach the search engine for reindex diagnostics, skipping the rest: {}",
            e.toString());
        return;
      } catch (Exception e) {
        // The engine answered with an error (e.g. 404 for a purged task) or the task JSON had an
        // unexpected shape; the other tasks may still be readable. Matched broadly on purpose: the
        // OpenSearch and Elasticsearch 8 clients throw unrelated ResponseException types.
        log.warn("Could not read reindex task {} for diagnostics: {}", taskId, e.toString());
      }
    }
  }

  /** One failure from a reindex task's stored result, with its cause chain flattened. */
  private record ReindexFailure(
      String taskId,
      @Nullable Object status,
      @Nullable String docId,
      @Nullable Object shard,
      @Nullable String field,
      String causes) {

    static ReindexFailure parse(String taskId, Map<String, Object> failure) {
      // Bulk (write) failures carry the document id and cause; search failures carry the shard
      // and reason.
      StringBuilder causes = new StringBuilder();
      Object cause = failure.containsKey("cause") ? failure.get("cause") : failure.get("reason");
      while (cause instanceof Map) {
        Map<String, Object> c = (Map<String, Object>) cause;
        if (causes.length() > 0) {
          causes.append(" <- ");
        }
        causes.append(c.get("type")).append(": ").append(shortenValuePreview(c.get("reason")));
        cause = c.get("caused_by");
      }
      if (cause != null) {
        causes.append(shortenValuePreview(cause));
      }
      String field = null;
      java.util.regex.Matcher m = FAILED_FIELD_PATTERN.matcher(causes);
      if (m.find()) {
        field = m.group(1) != null ? m.group(1) : m.group(2);
      }
      return new ReindexFailure(
          taskId,
          failure.get("status"),
          (String) failure.get("id"),
          failure.get("shard"),
          field,
          causes.toString());
    }
  }

  private void logReindexFailure(
      OperationContext opContext,
      String sourceIndex,
      ReindexFailure failure,
      LongSupplier clock,
      long deadline) {
    log.error(
        "Reindex task {} failure: status={}, document={}, field={}, cause={}",
        failure.taskId(),
        failure.status(),
        failure.docId() == null
            ? "shard " + failure.shard()
            : URLDecoder.decode(failure.docId(), StandardCharsets.UTF_8),
        failure.field(),
        failure.causes());
    if (failure.field() != null && failure.field().startsWith("structuredProperties.")) {
      log.error("  structured property: {}", describeStructuredPropertyField(failure.field()));
    }
    if (failure.docId() != null && clock.getAsLong() <= deadline) {
      logSourceValueSize(opContext, sourceIndex, failure.docId(), failure.field());
    }
  }

  /**
   * Names the structured property behind a search field. Field names are the qualifiedName with
   * dots replaced by underscores, so the qualifiedName itself may contain dots where this shows _.
   */
  @VisibleForTesting
  public static String describeStructuredPropertyField(String field) {
    String[] parts = field.split("\\.");
    if (parts.length == 5 && "_versioned".equals(parts[1])) {
      return String.format(
          "qualifiedName %s (any '_' may be '.'), version %s, value type %s",
          parts[2], parts[3], parts[4]);
    }
    return String.format(
        "qualifiedName %s (any '_' may be '.')", field.substring("structuredProperties.".length()));
  }

  private static final int VALUE_PREFIX_CHARS = 100;
  private static final int LUCENE_MAX_TERM_BYTES = 32766;
  private static final String VALUE_PREVIEW_MARKER = "Preview of field's value: '";
  private static final String IMMENSE_TERM_PREFIX_MARKER = "The prefix of the first immense term";

  /** Fields that identify a document whose id is not a URN (graph edges, timeseries events). */
  private static final List<String> IDENTIFYING_FIELDS =
      List.of("urn", "source.urn", "destination.urn", "relationshipType", "messageId");

  /**
   * OpenSearch quotes the rejected value in its reasons, sometimes in full, so the quote is cut to
   * its first {@value #VALUE_PREFIX_CHARS} characters, the immense-term byte dump is dropped, and
   * the reason is capped.
   */
  @VisibleForTesting
  public static String shortenValuePreview(@Nullable Object reason) {
    String text = String.valueOf(reason);
    int immense = text.indexOf(IMMENSE_TERM_PREFIX_MARKER);
    if (immense >= 0) {
      text = text.substring(0, immense).trim();
    }
    int preview = text.indexOf(VALUE_PREVIEW_MARKER);
    if (preview >= 0) {
      int valueStart = preview + VALUE_PREVIEW_MARKER.length();
      if (text.length() - valueStart > VALUE_PREFIX_CHARS) {
        text = text.substring(0, valueStart + VALUE_PREFIX_CHARS) + "...' (truncated)";
      }
    }
    return text.length() > 500 ? text.substring(0, 500) + "..." : text;
  }

  /**
   * Logs what identifies the source document and the size of the rejected value, read from the
   * source index. The value itself is user content and is not logged.
   */
  private void logSourceValueSize(
      OperationContext opContext, String sourceIndex, String docId, @Nullable String field) {
    try {
      List<String> includes = new ArrayList<>(IDENTIFYING_FIELDS);
      if (field != null) {
        includes.add(field);
      }
      Request request =
          diagnosticsRequest(
              String.format(
                  "/%s/_doc/%s", sourceIndex, URLEncoder.encode(docId, StandardCharsets.UTF_8)));
      request.addParameter("_source_includes", String.join(",", includes));
      RawResponse response = searchClient.performLowLevelRequest(opContext, request);
      Map<String, Object> doc =
          ObjectMapperContext.defaultMapper.readValue(response.getEntity().getContent(), Map.class);
      Map<String, Object> source = (Map<String, Object>) doc.get("_source");
      Map<String, Object> identity = new LinkedHashMap<>();
      for (String idField : IDENTIFYING_FIELDS) {
        Object idValue = sourceValue(source, idField);
        if (idValue != null) {
          identity.put(idField, idValue);
        }
      }
      if (!identity.isEmpty()) {
        log.error(
            "  source document {}: {}", URLDecoder.decode(docId, StandardCharsets.UTF_8), identity);
      }
      if (field == null) {
        return;
      }
      Object value = sourceValue(source, field);
      if (value == null) {
        log.error("  {} is not in the source document", field);
        return;
      }
      List<Object> values = value instanceof List ? (List<Object>) value : List.of(value);
      for (Object v : values) {
        if (v != null) {
          String s = String.valueOf(v);
          int bytes = s.getBytes(StandardCharsets.UTF_8).length;
          log.error(
              "  value of {}: {} characters, {} UTF-8 bytes{}",
              field,
              s.length(),
              bytes,
              bytes > LUCENE_MAX_TERM_BYTES ? " (over the 32766-byte keyword limit)" : "");
        }
      }
    } catch (Exception e) {
      log.warn("Could not read {} from source document {}: {}", field, docId, e.toString());
    }
  }

  /** Resolves a dotted field path in _source, whose keys may themselves contain dots. */
  @Nullable
  private static Object sourceValue(@Nullable Map<String, Object> source, String path) {
    if (source == null) {
      return null;
    }
    if (source.containsKey(path)) {
      return source.get(path);
    }
    for (int i = path.indexOf('.'); i > 0; i = path.indexOf('.', i + 1)) {
      Object child = source.get(path.substring(0, i));
      if (child instanceof Map) {
        Object found = sourceValue((Map<String, Object>) child, path.substring(i + 1));
        if (found != null) {
          return found;
        }
      }
    }
    return null;
  }

  /** Caps doc counts into {@link LongRunningOperationMetrics#recordEntities(int)}. */
  private static void recordReindexDocuments(
      final LongRunningOperationMetrics metrics, final long documents) {
    if (documents <= 0) {
      return;
    }
    metrics.recordEntities((int) Math.min(documents, Integer.MAX_VALUE));
  }

  /**
   * Whether count-based poll completion is allowed for this task-lookup outcome. Blank task ids
   * (resume) and finished/not-found tasks are safe; running or lookup-error are not.
   */
  static boolean allowsCountBasedCompletion(@Nonnull final ReindexTaskLookup lookup) {
    return lookup == ReindexTaskLookup.BLANK_TASK_ID
        || lookup == ReindexTaskLookup.COMPLETED
        || lookup == ReindexTaskLookup.NOT_FOUND;
  }

  /**
   * Whether the {@code allowDocCountMismatch} exit may complete for this task-lookup outcome.
   * Stricter than {@link #allowsCountBasedCompletion}: {@code BLANK_TASK_ID} is excluded.
   *
   * <p>That exit measures against the source count captured before the poll loop, so on a live
   * source it clears a lower bar and needs evidence the copy finished. {@code NOT_FOUND} supplies
   * it — a usable task id was resolved and ES reports no such task. {@code BLANK_TASK_ID} supplies
   * the opposite: no usable id was available. The legacy resume path used to pass a parent task id
   * that renders as {@code unset} and lands here.
   */
  static boolean allowsSnapshotFloorCompletion(@Nonnull final ReindexTaskLookup lookup) {
    return lookup == ReindexTaskLookup.COMPLETED || lookup == ReindexTaskLookup.NOT_FOUND;
  }

  /**
   * Failure text for a poll that ends with both mismatch flags on. A destination under the floor is
   * a short copy. A destination already at the floor ended because the task was not observed
   * finished ({@code RUNNING}, {@code LOOKUP_ERROR}, or {@code BLANK_TASK_ID}).
   */
  static String snapshotFloorFailureDetail(
      long destCount, long floor, long liveSourceCount, @Nullable ReindexTaskLookup taskLookup) {
    String lookup = taskLookup == null ? "unknown" : taskLookup.name();
    if (destCount < floor) {
      return String.format(
          "Destination %s is short of the source count sampled at poll start (%s). Live source"
              + " count %s. Task lookup: %s. The alias was not swapped.",
          destCount, floor, liveSourceCount, lookup);
    }
    return String.format(
        "Destination %s reached the source count sampled at poll start (%s), but the reindex task"
            + " was not observed finished. Live source count %s. Task lookup: %s. The alias was"
            + " not swapped.",
        destCount, floor, liveSourceCount, lookup);
  }

  /** Task is still in flight, or status could not be read — not safe to stack another _reindex. */
  static boolean isUnresolvedReindexTask(@Nonnull final ReindexTaskLookup lookup) {
    return lookup == ReindexTaskLookup.RUNNING || lookup == ReindexTaskLookup.LOOKUP_ERROR;
  }

  /**
   * Resolves the ES {@code _reindex} task state for poll gating. Never throws: transport errors
   * become {@link ReindexTaskLookup#LOOKUP_ERROR}.
   */
  private ReindexTaskLookup lookupReindexTask(
      @Nonnull OperationContext opContext, @Nullable final String taskId) {
    if (!isUsableTaskId(taskId)) {
      return ReindexTaskLookup.BLANK_TASK_ID;
    }
    try {
      final Optional<GetTaskResponse> status = getTaskStatus(opContext, taskId);
      if (status.isEmpty()) {
        return ReindexTaskLookup.NOT_FOUND;
      }
      return status.get().isCompleted() ? ReindexTaskLookup.COMPLETED : ReindexTaskLookup.RUNNING;
    } catch (Exception e) {
      log.debug("Unable to fetch reindex task status for {}: {}", taskId, e.getMessage());
      return ReindexTaskLookup.LOOKUP_ERROR;
    }
  }

  /**
   * Renders the counters from a reindex task status response into a compact log string. {@code
   * versionConflicts} together with {@code created} vs {@code total} are what reveal a reindex that
   * finished (or stalled) while dropping documents — information the doc-count-only monitoring is
   * blind to.
   *
   * <p>Note: per-document failure details ({@code failures[]}) live in the task <em>response</em>
   * body, which {@code GetTaskResponse} does not expose (it parses only the task {@code status}
   * counters). {@code versionConflicts} is the counter that surfaces the silent-drop case here;
   * when a reindex fails, {@link #logReindexFailureDiagnostics} reads {@code failures[]} from the
   * raw {@code GET _tasks/<taskId>} response and logs it.
   */
  // Package-private for direct unit testing of the counter formatting.
  static String describeReindexTaskStatus(@Nonnull final GetTaskResponse response) {
    final Task.Status status =
        response.getTaskInfo() != null ? response.getTaskInfo().getStatus() : null;
    if (status == null) {
      return String.format("completed=%s, status=<unavailable>", response.isCompleted());
    }
    if (status instanceof BulkByScrollTask.Status) {
      final BulkByScrollTask.Status s = (BulkByScrollTask.Status) status;
      return String.format(
          "completed=%s, total=%d, created=%d, updated=%d, deleted=%d, versionConflicts=%d, noops=%d, batches=%d, bulkRetries=%d, searchRetries=%d",
          response.isCompleted(),
          s.getTotal(),
          s.getCreated(),
          s.getUpdated(),
          s.getDeleted(),
          s.getVersionConflicts(),
          s.getNoops(),
          s.getBatches(),
          s.getBulkRetries(),
          s.getSearchRetries());
    }
    // Fallback for any non-reindex status type: Task.Status renders its counters via toString().
    return String.format("completed=%s, status=%s", response.isCompleted(), status);
  }

  // --- Shared helper methods used by both legacy reindex() and incremental path ---

  /**
   * Submits an async ES _reindex from source to destination with an optional filter query. Does not
   * swap aliases or block writes. Useful for copying a subset of documents (e.g. a time range) from
   * one index to another.
   *
   * @return the ES task ID for the submitted reindex
   */
  public String submitFilteredReindex(
      @Nonnull OperationContext opContext,
      @Nonnull String sourceIndex,
      @Nonnull String destIndex,
      @Nullable QueryBuilder filterQuery,
      int targetShards)
      throws IOException {
    Map<String, Object> reinfo =
        submitReindex(
            opContext,
            new String[] {sourceIndex},
            destIndex,
            reindexBatchSizeFor(opContext, destIndex, targetShards),
            null,
            filterQuery,
            targetShards);
    return (String) reinfo.get("taskId");
  }

  /**
   * Extract target shard count from a ReindexConfig's target settings. Handles both the nested
   * structure from {@code buildReindexConfig} ({@code {"index": {"number_of_shards": N}}}) and the
   * flat structure ({@code {"number_of_shards": N}}).
   */
  public static int extractTargetShards(ReindexConfig indexState) {
    Map<String, Object> settings = indexState.targetSettings();

    // Try nested: {"index": {"number_of_shards": N}}
    Optional<Integer> nested =
        Optional.ofNullable(settings.get("index"))
            .filter(Map.class::isInstance)
            .map(Map.class::cast)
            .map(indexMap -> indexMap.get(NUMBER_OF_SHARDS))
            .map(Object::toString)
            .map(Integer::parseInt);
    if (nested.isPresent()) {
      return nested.get();
    }

    // Try flat: {"number_of_shards": N}
    return Optional.ofNullable(settings.get(NUMBER_OF_SHARDS))
        .map(Object::toString)
        .map(Integer::parseInt)
        .orElseThrow(() -> new IllegalArgumentException("Number of shards not specified"));
  }

  /** Get doc count for a source index with retry. */
  public long getSourceDocCount(@Nonnull OperationContext opContext, String indexName)
      throws Throwable {
    return retryRegistry
        .retry("retryCurDocCount", "countRetry")
        .executeCheckedSupplier(() -> getCount(opContext, indexName));
  }

  /** Compute the timeout timestamp based on maxReindexHours config. */
  public long computeTimeoutAt() {
    return indexConfig.getMaxReindexHours() > 0
        ? System.currentTimeMillis() + (1000L * 60 * 60 * indexConfig.getMaxReindexHours())
        : Long.MAX_VALUE;
  }

  /**
   * Computes estimated minutes remaining for a reindex based on the cumulative average indexing
   * rate since the start of the current polling loop (not the most recent poll-to-poll delta). A
   * cumulative average smooths out bursty ES bulk-indexing throughput and the polling loop's own
   * growing sleep interval, both of which make a single-sample rate estimate very noisy.
   */
  public static long estimateMinutesRemaining(
      long docsIndexedSinceStart, long elapsedMillisSinceStart, long remainingDocs) {
    double indexingRate =
        elapsedMillisSinceStart > 0 ? (double) docsIndexedSinceStart / elapsedMillisSinceStart : 0;
    long estimatedMillisRemaining = indexingRate > 0 ? (long) (remainingDocs / indexingRate) : 0;
    return estimatedMillisRemaining / (1000 * 60);
  }

  private ReindexResult reindex(@Nonnull OperationContext opContext, ReindexConfig indexState)
      throws Throwable {
    ReindexResult result;
    final long startTime = System.currentTimeMillis();

    String tempIndexName = getNextIndexName(indexState.name(), startTime);
    Map<String, Object> reinfo = new HashMap<>();
    try {
      Optional<TaskInfo> previousTaskInfo =
          getTaskInfoByHeader(opContext, indexState.name(), false);

      int targetShards = extractTargetShards(indexState);
      String reindexTaskId = "";
      boolean reindexTaskCompleted = false;
      if (previousTaskInfo.isPresent()) {
        log.info(
            "Reindex task {} in progress with description {}. Attempting to continue task from breakpoint.",
            previousTaskInfo.get().getTaskId(),
            previousTaskInfo.get().getDescription());
        // Parent id stringifies as "unset" and the poll treats that as a blank task id. The floor
        // exit rejects a blank id, so resume must follow the task that is actually running.
        reindexTaskId = previousTaskInfo.get().getTaskId().toString();
        tempIndexName =
            ESUtils.extractTargetIndex(
                previousTaskInfo.get().getHeaders().get(ESUtils.OPAQUE_ID_HEADER));
        result = ReindexResult.REINDEXING_ALREADY;
      } else {
        // Create new index
        createReindexDestination(opContext, tempIndexName, indexState);
        long curDocCount = getSourceDocCount(opContext, indexState.name());
        if (curDocCount == 0) {
          reindexTaskCompleted = true;
          result = ReindexResult.REINDEXED_SKIPPED_0DOCS;
          log.info(
              "Reindex skipped for {} -> {} due to 0 docs .", indexState.name(), tempIndexName);
        } else {
          reinfo =
              submitReindex(
                  opContext,
                  new String[] {indexState.name()},
                  tempIndexName,
                  reindexBatchSizeFor(opContext, tempIndexName, targetShards),
                  null,
                  null,
                  targetShards);
          reindexTaskId = (String) reinfo.get("taskId");
          result = ReindexResult.REINDEXING;
        }
      }

      if (!reindexTaskCompleted) {
        PollReindexResult pollResult =
            pollReindexCompletion(
                opContext,
                indexState.name(),
                tempIndexName,
                () -> getCount(opContext, indexState.name()),
                targetShards,
                reinfo,
                reindexTaskId);
        reindexTaskCompleted = pollResult.completed();
        reinfo = pollResult.latestReindexInfo();
        Pair<Long, Long> documentCounts = pollResult.finalDocumentCounts();

        // completed=true is the only success, including a snapshot-floor match. completed=false
        // means the task was not observed finished or the destination is short of that floor.
        // Swapping here would promote a partial index.
        if (!reindexTaskCompleted) {
          long liveExpected = documentCounts.getFirst();
          long destCount = documentCounts.getSecond();
          diff(opContext, indexState.name(), tempIndexName, Math.max(liveExpected, destCount));
          if (config.getBuildIndices().isAllowDocCountMismatch()
              && config.getBuildIndices().isCloneIndices()) {
            String detail =
                snapshotFloorFailureDetail(
                    destCount,
                    pollResult.initialSourceDocCount(),
                    liveExpected,
                    pollResult.taskLookup());
            log.error("Index: {} - {}", indexState.name(), detail);
            throw new RuntimeException(
                String.format(
                    "Reindex from %s to %s failed. %s", indexState.name(), tempIndexName, detail));
          }
          log.error(
              "Index: {} - Post-reindex document count is different, source_doc_count: {} reindex_doc_count: {}",
              indexState.name(),
              liveExpected,
              destCount);
          throw new RuntimeException(
              String.format(
                  "Reindex from %s to %s failed. Document count %s != %s",
                  indexState.name(), tempIndexName, liveExpected, destCount));
        }
      }
    } catch (Throwable e) {
      log.error(
          "Failed to reindex {} to {}: Exception {}",
          indexState.name(),
          tempIndexName,
          e.toString());
      deleteActionWithRetry(searchClient, opContext, tempIndexName, requestOptionsLong);
      throw e;
    }

    log.info("Reindex from {} to {} succeeded", indexState.name(), tempIndexName);
    String targetReplicas =
        String.valueOf(((Map) indexState.targetSettings().get("index")).get(NUMBER_OF_REPLICAS));
    String targetRefresh =
        String.valueOf(((Map) indexState.targetSettings().get("index")).get(REFRESH_INTERVAL));
    if (result != ReindexResult.REINDEXED_SKIPPED_0DOCS) {
      setReindexOptimalSettingsUndo(
          opContext, tempIndexName, targetReplicas, targetRefresh, reinfo);
    }
    renameReindexedIndices(
        searchClient,
        opContext,
        indexState.name(),
        indexState.indexPattern(),
        tempIndexName,
        true,
        requestOptionsLong);
    log.info("Finished setting up {}", indexState.name());
    return result;
  }

  /**
   * Creates the destination of a reindex, which copies the documents of an index that still serves.
   * A target built from the definitions can declare more structured property fields than the
   * index's total-fields limit allows, and the engine then rejects the destination. Values for
   * fields the index does not map are already unsearchable there, so instead of failing, perhaps
   * with the index's writes blocked, the destination takes the structured property fields that
   * index maps now, as a reindex did before targets came from the definitions. That holds only
   * while the live fields' differences from the definitions cannot start a reindex: otherwise the
   * same reindex would start on every run, so the rejection fails it, as it did before. Any other
   * failure propagates.
   */
  void createReindexDestination(
      @Nonnull OperationContext opContext, String destination, ReindexConfig indexState)
      throws IOException {
    try {
      createIndex(
          opContext,
          destination,
          IndexMigrationStamp.copyOnto(indexState.targetMappings(), indexState.currentMappings()),
          indexState.targetSettings());
    } catch (IOException | RuntimeException e) {
      // The destination would keep the index's differences from the definitions; these are the
      // ones ReindexConfig starts a reindex for.
      boolean liveFieldsStartAReindex =
          indexState.enableIndexMappingsReindex()
              && ((indexState.hasRemovedStructuredProperty()
                      && indexState.enableStructuredPropertiesReindex())
                  || (indexState.hasStructuredPropertyTypeMismatch()
                      && indexState.enableStructuredPropertyTypeMismatchReindex())
                  || (indexState.hasStructuredPropertyCopyToMismatch()
                      && indexState.enableStructuredPropertyCopyToMismatchReindex()));
      if (liveFieldsStartAReindex || !isMappingRejection(e)) {
        throw e;
      }
      // Against itself every structured property field counts as mapped, so this empties the
      // container before the live fields go in.
      Map<String, Object> liveStructuredPropertyMappings =
          mergeStructuredPropertyMappings(
              ReindexConfig.mappingsWithoutMappedStructuredPropertyFields(
                  indexState.targetMappings(), indexState.targetMappings()),
              indexState.currentMappings());
      Set<String> leftOut =
          new TreeSet<>(ReindexConfig.structuredPropertyFieldIds(indexState.targetMappings()));
      leftOut.removeAll(ReindexConfig.structuredPropertyFieldIds(liveStructuredPropertyMappings));
      if (leftOut.isEmpty()) {
        throw e;
      }
      log.error(
          "Index: {} - The engine rejected reindex destination {}; creating it with the structured"
              + " property fields the index maps now, leaving out {}. If the rejection names the"
              + " total-fields limit, raise index.mapping.total_fields.limit on the index so the"
              + " next system-update adds them in place, and in the settings overrides so later"
              + " reindexes keep them.",
          indexState.name(),
          destination,
          leftOut,
          e);
      try {
        createIndex(
            opContext,
            destination,
            IndexMigrationStamp.copyOnto(
                liveStructuredPropertyMappings, indexState.currentMappings()),
            indexState.targetSettings());
      } catch (IOException | RuntimeException retryFailure) {
        if (retryFailure != e) {
          retryFailure.addSuppressed(e);
        }
        throw retryFailure;
      }
    }
  }

  public void deleteActionWithRetry(@Nonnull OperationContext opContext, String tempIndexName)
      throws Exception {
    deleteActionWithRetry(searchClient, opContext, tempIndexName, requestOptionsLong);
  }

  /**
   * Delete Elasticsearch index with exponential backoff retry using resilience4j
   *
   * @param searchClient
   * @param tempIndexName Index name to delete
   * @throws Exception If deletion ultimately fails after all retries
   */
  private static void deleteActionWithRetry(
      SearchClientShim<?> searchClient,
      @Nonnull OperationContext opContext,
      String tempIndexName,
      RequestOptions requestOptions)
      throws Exception {
    Retry retry = deletionRetryRegistry.retry("elasticsearchDeleteIndex");
    Callable<Void> deleteOperation =
        () -> {
          try {
            log.info("Attempting to delete index: {}", tempIndexName);
            // Check if index exists before deleting
            boolean indexExists =
                searchClient.indexExists(
                    opContext, new GetIndexRequest(tempIndexName), requestOptions);
            if (indexExists) {
              // Configure delete request with timeout
              DeleteIndexRequest request = new DeleteIndexRequest(tempIndexName);
              request.timeout(TimeValue.timeValueSeconds(30));
              // Execute delete
              searchClient.deleteIndex(opContext, request, requestOptions);
              log.info("Successfully deleted index: {}", tempIndexName);
            } else {
              log.info("Index {} does not exist, no need to delete", tempIndexName);
            }
            return null;
          } catch (Exception e) {
            log.warn("Failed to delete index: {}, error: {}", tempIndexName, e.getMessage());
            throw e;
          }
        };
    executeWithRetry(tempIndexName, retry, deleteOperation);
  }

  private static void updateAliasWithRetry(
      SearchClientShim<?> searchClient,
      @Nonnull OperationContext opContext,
      AliasActions removeAction,
      AliasActions addAction,
      String tempIndexName,
      RequestOptions requestOptions)
      throws Exception {
    Retry retry = deletionRetryRegistry.retry("elasticsearchDeleteIndex");
    Callable<Void> deleteOperation =
        () -> {
          try {
            log.info("Attempting to delete index/indices(behind alias): {}", tempIndexName);
            // Configure delete request with timeout
            IndicesAliasesRequest request;
            request =
                new IndicesAliasesRequest().addAliasAction(removeAction).addAliasAction(addAction);
            request.timeout(TimeValue.timeValueSeconds(30));
            // Execute delete
            searchClient.updateIndexAliases(opContext, request, requestOptions);
            log.info("Successfully deleted index/indices(behind alias): {}", tempIndexName);
            return null;
          } catch (Exception e) {
            log.warn(
                "Failed to deleted index/indices(behind alias): {}, error: {}",
                tempIndexName,
                e.getMessage());
            throw e;
          }
        };
    executeWithRetry(tempIndexName, retry, deleteOperation);
  }

  private static void executeWithRetry(String tempIndexName, Retry retry, Callable<Void> operation)
      throws Exception {
    // Execute with retry
    try {
      retry.executeCallable(operation);
    } catch (Exception e) {
      log.error(
          "Failed to delete index {} after {} attempts: {}",
          tempIndexName,
          deleteMaxAttempts,
          e.getMessage());
      throw e;
    }
  }

  private int getReindexBatchSize() {
    return Objects.requireNonNull(
        config.getBuildIndices().getReindexBatchSize(),
        "elasticsearch.buildIndices.reindexBatchSize must be set (e.g. in application.yaml)");
  }

  private int getReindexBatchMinSize() {
    Integer minSize = config.getBuildIndices().getReindexBatchMinSize();
    return minSize == null ? 1 : minSize;
  }

  private int getReindexBatchAssumedChunks() {
    Integer assumedChunks = config.getBuildIndices().getReindexBatchAssumedChunks();
    return assumedChunks == null ? 0 : assumedChunks;
  }

  /**
   * The scroll batch for a reindex into {@code destIndex}. A destination that can hold embedding
   * vectors gets a batch small enough for one bulk to fit the configured byte target, since a node
   * rejects a bulk by bytes and these documents are large. Anything else gets the configured batch.
   */
  private int reindexBatchSizeFor(
      @Nonnull OperationContext opContext, @Nonnull String destIndex, int targetShards) {
    final int configured = getReindexBatchSize();
    final Long targetBytes = config.getBuildIndices().getReindexBatchTargetBytes();
    if (targetBytes == null || targetBytes <= 0 || !semanticSearchEnabled()) {
      return configured;
    }
    if (holdsNoSemanticEnabledEntity(opContext, destIndex)) {
      return configured;
    }
    try {
      final Map<String, Object> destinationMappings =
          searchClient
              .getIndexMapping(
                  opContext, new GetMappingsRequest().indices(destIndex), requestOptionsLong)
              .mappings()
              .values()
              .stream()
              .findFirst()
              .map(metadata -> metadata.getSourceAsMap())
              .orElse(Map.of());
      final long documentBytes =
          ReindexBatchSizer.estimatedDocumentBytes(
              config.getEntityIndex().getSemanticSearch(),
              destinationMappings,
              getReindexBatchAssumedChunks());
      final int batchSize =
          ReindexBatchSizer.batchSize(
              configured,
              targetBytes,
              getReindexBatchMinSize(),
              calculateOptimalSlices(targetShards),
              documentBytes);
      if (batchSize < configured) {
        log.info(
            "Reindex into {} uses batch size {} instead of {}: estimated {} bytes per document"
                + " with embeddings, {} bytes per reindex",
            destIndex,
            batchSize,
            configured,
            documentBytes,
            targetBytes);
      }
      return batchSize;
    } catch (IOException | RuntimeException e) {
      log.warn(
          "Reindex into {} keeps batch size {}: could not size it for embeddings: {}",
          destIndex,
          configured,
          e.getMessage());
      return configured;
    }
  }

  /**
   * True when {@code destIndex} is a V3 index whose entity types are all outside semantic search.
   * Every V3 mapping carries the {@code embeddings} field once any entity is enabled, so the
   * mapping cannot tell an index that stores vectors from one that does not. The entities come from
   * the registry, not the index name, because a search group can put several entity types in one
   * index. False when the entities cannot be resolved, so the caller sizes from the mapping.
   */
  private boolean holdsNoSemanticEnabledEntity(
      @Nonnull OperationContext opContext, @Nonnull String destIndex) {
    final EntityRegistry entityRegistry = opContext.getEntityRegistry();
    if (entityRegistry == null) {
      return false;
    }
    final Optional<String> indexKey =
        opContext.getSearchContext().getIndexConvention().getEntityIndexKeyV3(opContext, destIndex);
    if (indexKey.isEmpty()) {
      return false;
    }
    final Collection<EntitySpec> entitySpecs =
        V3IndexKeys.entitySpecsForKey(entityRegistry, indexKey.get());
    return !entitySpecs.isEmpty()
        && !SemanticEmbeddingMappings.holdsSemanticEnabledEntity(
            config.getEntityIndex().getSemanticSearch(), entitySpecs);
  }

  private int getReindexNoProgressRetryMinutes() {
    return Objects.requireNonNull(
        config.getBuildIndices().getReindexNoProgressRetryMinutes(),
        "elasticsearch.buildIndices.reindexNoProgressRetryMinutes must be set (e.g. in application.yaml)");
  }

  private boolean isWaitForUnresolvedReindexTaskEnabled() {
    return config.getBuildIndices().isWaitForUnresolvedReindexTask();
  }

  private int calculateOptimalSlices(int targetShards) {
    int maxSlices =
        Objects.requireNonNull(
            config.getBuildIndices().getReindexMaxSlices(),
            "elasticsearch.buildIndices.reindexMaxSlices must be set (e.g. in application.yaml)");
    return Math.min(maxSlices, targetShards);
  }

  private Map<String, Object> setReindexOptimalSettings(
      @Nonnull OperationContext opContext, String tempIndexName, int targetShards)
      throws IOException {
    Map<String, Object> res = new HashMap<>();
    // When reindex optimization is disabled, skip all settings writes and the cluster-level
    // /_nodes/stats heap query. The latter fails in reduced-permission deployments (e.g.
    // non-blocking system upgrades) and would otherwise abort the reindex.
    if (!config.getBuildIndices().isReindexOptimizationEnabled()) {
      res.put("optimalSlices", calculateOptimalSlices(targetShards));
      return res;
    }
    setIndexSetting(opContext, tempIndexName, "0", INDEX_NUMBER_OF_REPLICAS);
    setIndexSetting(opContext, tempIndexName, "-1", INDEX_REFRESH_INTERVAL);
    // flush_threshold_size: 512MB by def. Increasing to 1gb, if heap at least 16gb (this is more
    // conservative than %25 mentioned
    // https://docs.opensearch.org/docs/2.11/tuning-your-cluster/performance/
    //    "index.translog.flush_threshold_size": "512mb",
    // The heap query hits the cluster-level /_nodes/stats endpoint which may fail in
    // reduced-permission deployments. Guard the whole flush_threshold optimization so a
    // failure here only skips this tuning rather than aborting the reindex.
    try {
      double jvmheapgb = jvminfo.getAverageDataNodeMaxHeapSizeGB(opContext);
      String setting = INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE;
      String optimValue = "1024mb";
      String curval = getIndexSetting(opContext, tempIndexName, setting);
      if (SizeUtils.isGreaterSize(optimValue, curval) && jvmheapgb >= MINJVMHEAP) {
        setIndexSetting(opContext, tempIndexName, optimValue, setting);
        res.put(ORIGINALPREFIX + setting, curval);
      }
    } catch (Exception e) {
      log.warn(
          "Failed to optimize translog.flush_threshold_size for {}, keeping current value: {}",
          tempIndexName,
          e.getMessage());
    }
    // this is a cluster setting "index_buffer_size": "10%",
    // GET _cluster/settings?include_defaults&filter_path=defaults.indices.memory
    //    setting = INDICES_MEMORY_INDEX_BUFFER_SIZE;
    //    optimValue = "25%";
    //    curval = getClusterSetting(setting);
    //    if (SizeUtils.isGreaterPercent(optimValue, curval) && jvmheapgb >= MINJVMHEAP) {
    //      setClusterSettings(setting, optimValue);
    //      res.put(ORIGINALPREFIX + setting, curval);
    //    }
    // calculate best slices number..., by def == primary shards
    int slices = calculateOptimalSlices(targetShards);
    res.put("optimalSlices", slices);
    return res;
  }

  private void setReindexOptimalSettingsUndo(
      @Nonnull OperationContext opContext,
      String tempIndexName,
      String targetReplicas,
      String refreshinterval,
      Map<String, Object> reinfo)
      throws IOException {
    // Symmetric with setReindexOptimalSettings: if optimization was disabled, nothing was
    // changed, so there is nothing to restore.
    if (!config.getBuildIndices().isReindexOptimizationEnabled()) {
      return;
    }
    // set the original values
    setIndexSetting(opContext, tempIndexName, targetReplicas, INDEX_NUMBER_OF_REPLICAS);
    setIndexSetting(opContext, tempIndexName, refreshinterval, INDEX_REFRESH_INTERVAL);
    // Restore translog settings if they were saved (may be empty if not originally set)
    String setting = INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE;
    if (reinfo.containsKey(ORIGINALPREFIX + setting)) {
      setIndexSetting(
          opContext, tempIndexName, (String) reinfo.get(ORIGINALPREFIX + setting), setting);
    }
    //    setting = INDICES_MEMORY_INDEX_BUFFER_SIZE;
    //    if (reinfo.containsKey(ORIGINALPREFIX + setting)) {
    //      setClusterSettings(setting, (String) reinfo.get(ORIGINALPREFIX + setting));
    //    }
  }

  /**
   * Returns the physical backing index name(s) that the given alias currently points to. Returns an
   * empty set if the name is not an alias.
   */
  public Set<String> getBackingIndices(
      @Nonnull OperationContext opContext, @Nonnull String aliasName) throws IOException {
    GetAliasesResponse response =
        searchClient.getIndexAliases(
            opContext, new GetAliasesRequest(aliasName), requestOptionsLong);
    return response.getAliases().keySet();
  }

  /**
   * Validates that the new backing index holds at least the documents the reindex set out to copy,
   * then atomically swaps the alias to point to the new index.
   *
   * <p>The comparison is against {@code expectedSourceDocCount} — the source count snapshotted when
   * the reindex was launched — and deliberately <b>not</b> against a live count read from the
   * alias. Reading the alias here compares "what the source holds right now" against "what the copy
   * captured a while ago"; on an index that keeps taking writes for the duration of the copy those
   * two can never agree, which makes the swap permanently unsatisfiable. The incremental (ZDU) path
   * does not block writes, and the writes landing during the copy window are replayed afterwards by
   * the Phase 2 catch-up step, so that residual gap is expected by design rather than an error.
   *
   * <p>The check requires {@code nextCount >= expectedSourceDocCount}: the destination must hold at
   * least the documents present when the reindex launched. Destination overshoot is accepted —
   * writes landing between the launch-time count and scroll open are copied into the destination on
   * busy indices. Undershoot (next below expected) fails the gate.
   *
   * <p>The count is the completeness check available to a server-side {@code _reindex}: the copy
   * runs outside this process, reports no per-document outcome, and the source keeps taking writes
   * while it runs, so a launch-time floor is all that can be asserted. A client-driven fill that
   * confirms each write as it goes has already established completeness and swaps with {@link
   * #swapAlias} instead.
   *
   * @param aliasName the alias to swap
   * @param newBackingIndex the physical index to point the alias to
   * @param expectedSourceDocCount source doc count snapshotted at reindex submission time
   * @return true if swapped, false if the destination doc count does not match
   * @throws Exception if the swap operation fails
   */
  public boolean validateAndSwapAlias(
      @Nonnull OperationContext opContext,
      @Nonnull String aliasName,
      @Nonnull String newBackingIndex,
      final long expectedSourceDocCount)
      throws Exception {
    final long nextCount = getCount(opContext, newBackingIndex);

    if (nextCount < expectedSourceDocCount) {
      log.warn(
          "Doc count mismatch for alias swap {} -> {}: expected>={} (source count at reindex"
              + " start), next={}",
          aliasName,
          newBackingIndex,
          expectedSourceDocCount,
          nextCount);
      return false;
    }

    log.info(
        "Doc counts acceptable for {} -> {}: expected>={}, next={}. Swapping alias.",
        aliasName,
        newBackingIndex,
        expectedSourceDocCount,
        nextCount);
    swapAlias(opContext, aliasName, newBackingIndex);
    return true;
  }

  /**
   * Starts copying the concrete index named by {@code indexState} into a physical index of its
   * family, before an alias takes its name. A V3 index created before indices were aliased owns the
   * convention name itself; the swap that gives that name to the alias has to delete the index, so
   * the copy is what the alias can be swapped back to. The copy takes the index's current mappings,
   * so an index built under an earlier document-id scheme stays recognisable as such, and the
   * configured settings; it runs through the same incremental copy a mapping change uses. Writes
   * that land on the index while the copy runs are not in it: catch-up replays them into the next
   * index, and only rollback fidelity is affected.
   *
   * <p>The result names the copy as soon as it exists, so the caller can record it before waiting
   * on it with {@link #finishRollbackCopy}; a run that dies in between leaves a row that names the
   * partial copy.
   */
  public IncrementalReindexResult startRollbackCopy(
      @Nonnull OperationContext opContext,
      @Nonnull ReindexConfig indexState,
      @Nonnull String upgradeVersion)
      throws Exception {
    @SuppressWarnings("unchecked")
    Map<String, Object> configuredSettings =
        (Map<String, Object>) indexState.targetSettings().get("index");
    ReindexConfig asIs =
        buildReindexState(
            opContext,
            indexState.name(),
            getCurrentMappings(opContext, indexState.name()),
            configuredSettings);
    try {
      return buildIndexIncremental(opContext, asIs, upgradeVersion);
    } catch (Exception e) {
      throw e;
    } catch (Throwable t) {
      throw new IllegalStateException("Copy of " + indexState.name() + " could not start", t);
    }
  }

  /** How long a cancelled copy's reindex task is given to stop before the copy is left in place. */
  private static final long REINDEX_CANCEL_CONFIRM_TIMEOUT_MS = 60_000L;

  private static final long REINDEX_CANCEL_CONFIRM_POLL_MS = 1_000L;

  /**
   * Stops the reindex behind a copy started by {@link #startRollbackCopy} and confirms it has
   * stopped, so the copy can be deleted without the task recreating it. A copy that skipped the
   * reindex has nothing to stop. Throws when the task cannot be confirmed stopped; the caller then
   * leaves the copy in place.
   */
  public void cancelRollbackCopy(
      @Nonnull OperationContext opContext, @Nonnull IncrementalReindexResult copy)
      throws InterruptedException {
    if (copy.skippedEmpty() || copy.taskId() == null || copy.taskId().isEmpty()) {
      return;
    }
    cancelReindexTaskAndConfirm(
        opContext,
        copy.taskId(),
        REINDEX_CANCEL_CONFIRM_TIMEOUT_MS,
        REINDEX_CANCEL_CONFIRM_POLL_MS);
  }

  /**
   * Requests cancellation of a reindex task and waits until the task is gone or reports completion.
   * The cancel request is best-effort: the confirmation poll is the source of truth, and it also
   * covers a task that has already stopped on its own.
   *
   * @throws IllegalStateException if the task is not confirmed stopped within {@code timeoutMs}
   */
  @VisibleForTesting
  public void cancelReindexTaskAndConfirm(
      @Nonnull OperationContext opContext, String taskId, long timeoutMs, long pollMs)
      throws InterruptedException {
    try {
      final Request request = new Request("POST", String.format("/_tasks/%s/_cancel", taskId));
      settingsUpdateRetry.executeRunnable(
          () -> {
            try {
              searchClient.performLowLevelRequest(opContext, request);
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          });
      log.info("Requested cancellation of reindex task {}", taskId);
    } catch (RuntimeException e) {
      log.warn("Cancel request for reindex task {} failed; verifying task state.", taskId, e);
    }

    final long deadline = System.currentTimeMillis() + timeoutMs;
    while (true) {
      try {
        final Optional<GetTaskResponse> status = getTaskStatus(opContext, taskId);
        if (status.isEmpty() || status.get().isCompleted()) {
          log.info("Confirmed reindex task {} is stopped.", taskId);
          return;
        }
      } catch (IOException | RuntimeException e) {
        // Both shims report a status error unchecked, and a cluster under enough load to reject a
        // task read is the one this wait exists for; the deadline, not this catch, ends the loop.
        log.warn("Transient error confirming cancellation of task {}; retrying.", taskId, e);
      }
      if (System.currentTimeMillis() >= deadline) {
        break;
      }
      try {
        Thread.sleep(pollMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw e;
      }
    }
    throw new IllegalStateException(
        String.format(
            "Failed to confirm cancellation of reindex task %s within %d ms; leaving its"
                + " destination in place to avoid concurrent reindexes into it.",
            taskId, timeoutMs));
  }

  /**
   * Waits for a copy started by {@link #startRollbackCopy} and applies the gate the alias swap
   * applies: the copy must hold at least the documents the source held when it was launched. The
   * copy's settings are restored afterwards. Throws when the copy did not complete or falls short;
   * the caller decides what becomes of the copy then.
   */
  public void finishRollbackCopy(
      @Nonnull OperationContext opContext,
      @Nonnull ReindexConfig indexState,
      @Nonnull IncrementalReindexResult copy)
      throws Exception {
    String indexName = indexState.name();
    String retainedIndexName = copy.nextIndexName();
    if (copy.skippedEmpty()) {
      log.info("Retained {} as {}: nothing to copy", indexName, retainedIndexName);
      return;
    }
    PollReindexResult poll;
    try {
      poll =
          pollReindexCompletion(
              opContext,
              indexName,
              retainedIndexName,
              () -> copy.sourceDocCount(),
              copy.targetShards(),
              copy.reindexInfo(),
              copy.taskId());
    } catch (Exception e) {
      throw e;
    } catch (Throwable t) {
      throw new IllegalStateException(
          "Copy of " + indexName + " into " + retainedIndexName + " failed", t);
    }
    if (!poll.completed()) {
      throw new IllegalStateException(
          "Copy of " + indexName + " into " + retainedIndexName + " did not complete");
    }
    long retainedDocCount = getCount(opContext, retainedIndexName);
    if (retainedDocCount < copy.sourceDocCount()) {
      throw new IllegalStateException(
          "Copy of "
              + indexName
              + " into "
              + retainedIndexName
              + " holds "
              + retainedDocCount
              + " documents, fewer than the "
              + copy.sourceDocCount()
              + " the source held when the copy was launched");
    }
    undoReindexOptimalSettings(opContext, retainedIndexName, indexState, poll.latestReindexInfo());
    log.info(
        "Retained {} as {} ({} documents) for rollback",
        indexName,
        retainedIndexName,
        copy.sourceDocCount());
  }

  /**
   * Points {@code aliasName} at {@code newBackingIndex}. An index the alias pointed at is left in
   * place. A concrete index that owns {@code aliasName} itself is removed, since the alias needs
   * its name; a caller that must keep it retains a copy first, see {@link #startRollbackCopy}.
   * Carries no document-count check; see {@link #validateAndSwapAlias} for when one is needed.
   */
  public void swapAlias(
      @Nonnull OperationContext opContext,
      @Nonnull String aliasName,
      @Nonnull String newBackingIndex)
      throws Exception {
    renameReindexedIndices(
        searchClient, opContext, aliasName, null, newBackingIndex, false, requestOptionsLong);
  }

  public static void renameReindexedIndices(
      SearchClientShim<?> searchClient,
      @Nonnull OperationContext opContext,
      String originalName,
      @Nullable String pattern,
      String newName,
      boolean deleteOld,
      RequestOptions requestOptions)
      throws Exception {
    GetAliasesRequest getAliasesRequest = new GetAliasesRequest(originalName);
    if (pattern != null) {
      getAliasesRequest.indices(pattern);
    }
    GetAliasesResponse aliasesResponse =
        staticRetryer.executeCallable(
            () -> searchClient.getIndexAliases(opContext, getAliasesRequest, requestOptions));

    // If not aliased, delete the original index
    final Collection<String> aliasedIndexDelete;
    String delinfo;
    if (aliasesResponse.getAliases().isEmpty()) {
      log.info("Deleting index {} to allow alias creation", originalName);
      aliasedIndexDelete = List.of(originalName);
      delinfo = originalName;
    } else {
      log.info(
          "Deleting old indices in existing alias {}: {}",
          originalName,
          aliasesResponse.getAliases().keySet());
      aliasedIndexDelete = aliasesResponse.getAliases().keySet();
      delinfo = String.join(",", aliasedIndexDelete);
    }

    // Add alias for the new index
    AliasActions removeAction =
        (deleteOld || aliasesResponse.getAliases().isEmpty())
            ? AliasActions.removeIndex()
            : AliasActions.remove().alias(originalName);
    removeAction.indices(aliasedIndexDelete.toArray(new String[0]));
    AliasActions addAction = AliasActions.add().alias(originalName).index(newName);
    updateAliasWithRetry(searchClient, opContext, removeAction, addAction, delinfo, requestOptions);
    log.info(
        "Successfully swapped alias {} to {}, deleted old indices: {}",
        originalName,
        newName,
        delinfo);
  }

  public static RequestOptions buildRequestOptionsLong(
      @Nullable ElasticSearchConfiguration elasticSearchConfiguration) {
    int timeoutSec = BuildIndicesConfiguration.DEFAULT_SLOW_OPERATION_TIMEOUT_SECONDS;
    if (elasticSearchConfiguration != null
        && elasticSearchConfiguration.getBuildIndices() != null
        && elasticSearchConfiguration.getBuildIndices().getSlowOperationTimeoutSeconds() > 0) {
      timeoutSec = elasticSearchConfiguration.getBuildIndices().getSlowOperationTimeoutSeconds();
    }
    return RequestOptions.DEFAULT.toBuilder()
        .setRequestConfig(RequestConfig.custom().setSocketTimeout(timeoutSec * 1000).build())
        .build();
  }

  /**
   * Get a specific setting value for an index. Package-private for cost estimation.
   *
   * @param indexName The name of the index
   * @param setting The setting key (e.g., "index.number_of_shards")
   * @return The setting value, or null if not found
   * @throws IOException If there's an error fetching index settings
   */
  String getIndexSetting(@Nonnull OperationContext opContext, String indexName, String setting)
      throws IOException {
    GetSettingsRequest request =
        new GetSettingsRequest()
            .indices(indexName)
            .includeDefaults(true) // Include default settings if not explicitly set
            .names(setting); // Optionally filter to just the setting we want
    GetSettingsResponse response =
        searchClient.getIndexSettings(opContext, request, requestOptionsLong);
    String indexSetting = response.getSetting(indexName, setting);
    return indexSetting;
  }

  /**
   * Set a specific setting value for an index. Package-private for cost estimation and destination
   * optimization.
   *
   * @param indexName The name of the index
   * @param value The setting value to set
   * @param setting The setting key (e.g., "index.number_of_shards")
   */
  void setIndexSetting(
      @Nonnull OperationContext opContext, String indexName, String value, String setting)
      throws IOException {
    UpdateSettingsRequest request = new UpdateSettingsRequest(indexName);
    Settings settings = Settings.builder().put(setting, value).build();
    request.settings(settings);
    try {
      retryRegistry
          .retry("retryIndexSetting", "countRetry")
          .executeCallable(
              () -> searchClient.updateIndexSettings(opContext, request, requestOptionsLong));
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Get primary shard count for an index or alias. Works with both aliases and physical indices.
   * When querying an alias, response keys contain the physical index names, allowing us to extract
   * shard count correctly.
   *
   * @param indexName The index name or alias
   * @return Number of primary shards (defaults to 1 if unable to determine)
   * @throws IOException If unable to fetch shard information
   */
  public int getPrimaryShardCount(@Nonnull OperationContext opContext, String indexName)
      throws IOException {
    try {
      GetSettingsRequest request =
          new GetSettingsRequest()
              .indices(indexName)
              .includeDefaults(true)
              .names("index.number_of_shards");
      GetSettingsResponse response =
          searchClient.getIndexSettings(opContext, request, RequestOptions.DEFAULT);

      // Response keys are physical index names even when querying an alias
      // Get the first entry's shard count
      if (!response.getIndexToSettings().isEmpty()) {
        Settings settings = response.getIndexToSettings().values().iterator().next();
        String shardCountStr = settings.get("index.number_of_shards");
        if (shardCountStr != null && !shardCountStr.isEmpty()) {
          int count = Integer.parseInt(shardCountStr);
          if (count > 0) {
            log.debug("Primary shard count for index {}: {}", indexName, count);
            return count;
          }
        }
      }

      log.warn("Could not determine shard count for index {}, defaulting to 1", indexName);
      return 1;
    } catch (Exception e) {
      log.warn(
          "Failed to get shard count for index {}, defaulting to 1: {}", indexName, e.getMessage());
      return 1;
    }
  }

  /**
   * Sets the refresh interval for an index.
   *
   * @param indexName the name of the index
   * @param refreshInterval the refresh interval value (e.g., "1s", "-1" for disabled)
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  public void setIndexRefreshInterval(
      @Nonnull OperationContext opContext, String indexName, String refreshInterval)
      throws IOException {
    setIndexSetting(opContext, indexName, refreshInterval, INDEX_REFRESH_INTERVAL);
  }

  /**
   * Sets the replica count for an index.
   *
   * @param indexName the name of the index
   * @param replicaCount the number of replicas
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  public void setIndexReplicaCount(
      @Nonnull OperationContext opContext, String indexName, int replicaCount) throws IOException {
    setIndexSetting(opContext, indexName, String.valueOf(replicaCount), INDEX_NUMBER_OF_REPLICAS);
  }

  /**
   * Get multiple index settings in a single API call (batch operation).
   *
   * @param indexName the name of the index
   * @param settingNames the names of the settings to fetch (e.g., "index.refresh_interval",
   *     "index.number_of_replicas")
   * @return Map of setting names to their values (includes defaults if not explicitly set)
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  public Map<String, String> getIndexSettings(
      @Nonnull OperationContext opContext, String indexName, String... settingNames)
      throws IOException {
    GetSettingsRequest request =
        new GetSettingsRequest()
            .indices(indexName)
            .includeDefaults(true); // Include default settings if not explicitly set

    if (settingNames != null && settingNames.length > 0) {
      request.names(settingNames); // Filter to requested settings for efficiency
    }

    try {
      GetSettingsResponse response =
          settingsUpdateRetry.executeCallable(
              () -> searchClient.getIndexSettings(opContext, request, RequestOptions.DEFAULT));
      Map<String, String> result = new HashMap<>();

      // Use response.getSetting() to correctly retrieve both explicit AND default settings
      // (avoid using getIndexToSettings() which loses defaults even with includeDefaults(true))
      if (settingNames != null) {
        for (String settingName : settingNames) {
          String value = response.getSetting(indexName, settingName);
          if (value != null) {
            result.put(settingName, value);
          }
        }
      }

      return result;
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Update multiple index settings in a single atomic API call using Settings object (batch
   * operation).
   *
   * @param indexName the name of the index
   * @param settings OpenSearch Settings object with all settings to apply
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  public void updateIndexSettings(
      @Nonnull OperationContext opContext, String indexName, Settings settings) throws IOException {
    if (settings == null || settings.isEmpty()) {
      log.debug("No settings to update for index {}", indexName);
      return;
    }

    UpdateSettingsRequest request = new UpdateSettingsRequest(indexName);
    request.settings(settings);
    try {
      settingsUpdateRetry.executeCallable(
          () -> {
            searchClient.updateIndexSettings(opContext, request, requestOptionsLong);
            return null;
          });
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Bulk update settings on multiple indices in a single atomic API call.
   *
   * <p>More efficient than individual updates when applying the same settings to many indices
   * (e.g., refresh_interval during health state changes).
   *
   * @param indexNames array of index names to update
   * @param settings OpenSearch Settings object with all settings to apply
   * @throws IOException if there's an error communicating with Elasticsearch
   */
  public void updateIndexSettings(
      @Nonnull OperationContext opContext, String[] indexNames, Settings settings)
      throws IOException {
    if (indexNames == null || indexNames.length == 0) {
      log.debug("No indices provided for settings update");
      return;
    }
    if (settings == null || settings.isEmpty()) {
      log.debug("No settings to update for {} indices", indexNames.length);
      return;
    }

    try {
      UpdateSettingsRequest request = new UpdateSettingsRequest(indexNames);
      request.settings(settings);
      retryRegistry
          .retry("retryIndexSetting", "countRetry")
          .executeCallable(
              () -> searchClient.updateIndexSettings(opContext, request, requestOptionsLong));
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    log.debug("Bulk updated settings on {} indices", indexNames.length);
  }

  /**
   * Submit a reindex task for parallel execution. Extracted for reuse by parallel reindex
   * orchestrator.
   *
   * @param sourceIndices Source index names to reindex from
   * @param destinationIndex Destination index name to reindex to
   * @param indexConfig The reindex configuration containing settings and mappings
   * @param requestsPerSecond
   * @return Map containing taskId and other reindex info
   * @throws IOException If there's an error submitting the reindex task
   */
  public Map<String, Object> submitReindexInternal(
      @Nonnull OperationContext opContext,
      String[] sourceIndices,
      String destinationIndex,
      ReindexConfig indexConfig,
      float requestsPerSecond)
      throws IOException {
    int targetShards = getTargetShards(indexConfig);
    return submitReindexWithoutOptimization(
        opContext,
        sourceIndices,
        destinationIndex,
        reindexBatchSizeFor(opContext, destinationIndex, targetShards),
        targetShards,
        requestsPerSecond);
  }

  /**
   * Extract target shard count from reindex configuration.
   *
   * @param indexConfig The reindex configuration
   * @return The target number of shards
   */
  public int getTargetShards(ReindexConfig indexConfig) {
    return Optional.ofNullable(indexConfig.targetSettings().get("index"))
        .filter(Map.class::isInstance)
        .map(Map.class::cast)
        .map(indexMap -> indexMap.get(NUMBER_OF_SHARDS))
        .map(Object::toString)
        .map(Integer::parseInt)
        .orElseThrow(
            () ->
                new IllegalArgumentException("Number of shards not specified in target settings"));
  }

  /**
   * Submit reindex task without optimal settings optimization.
   *
   * <p>This is used for the parallel reindex path to avoid double-optimization. It performs the
   * same reindex submission as submitReindex() but skips the setReindexOptimalSettings() call.
   *
   * @param sourceIndices Array of source index names to reindex from
   * @param destinationIndex Target index to reindex to
   * @param lBatchSize Batch size for reindex scroll operations
   * @param targetShards Number of target shards for optimal slices calculation
   * @param requestsPerSecond
   * @return Map containing reindex info including taskId
   * @throws IOException If there's an error communicating with Elasticsearch
   */
  private Map<String, Object> submitReindexWithoutOptimization(
      @Nonnull OperationContext opContext,
      String[] sourceIndices,
      String destinationIndex,
      int lBatchSize,
      int targetShards,
      float requestsPerSecond)
      throws IOException {

    // Refresh source index to ensure all documents are visible to reindex scroll reader
    // This is required for correctness - without refresh, uncommitted documents may be missed
    // Use SETTINGS_UPDATE retry config which handles both IOException and RuntimeException
    Retry.of("refreshSourceIndex", RetryConfigUtils.DOC_COUNT_REFRESH)
        .executeRunnable(
            () -> {
              try {
                searchClient.refreshIndex(
                    opContext, new RefreshRequest(sourceIndices), requestOptionsLong);
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            });

    int slices = calculateOptimalSlices(targetShards);

    Map<String, Object> reindexInfo = new HashMap<>();

    ReindexRequest reindexRequest =
        new ReindexRequest()
            .setSourceIndices(sourceIndices)
            .setDestIndex(destinationIndex)
            .setMaxRetries(indexConfig.getNumRetries())
            .setAbortOnVersionConflict(false)
            // Use fixed slices from config for consistent parallelism across all health states
            // Dynamic control is handled via RPS throttling, not slices
            .setSlices(slices)
            .setSourceBatchSize(lBatchSize)
            .setRequestsPerSecond(requestsPerSecond);
    applyRetiredEmbeddingRemoval(opContext, reindexRequest, sourceIndices, destinationIndex);

    RequestOptions requestOptions =
        ESUtils.buildReindexTaskRequestOptions(
            gitVersion.getVersion(), sourceIndices[0], destinationIndex);
    try {
      String reindexTask =
          this.reindexSubmissionRetry.executeCallable(
              () -> searchClient.submitReindexTask(opContext, reindexRequest, requestOptions));
      reindexInfo.put("taskId", reindexTask);
      return reindexInfo;
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Rethrottle an active reindex task to change its request rate.
   *
   * <p>Updates the request rate for an in-flight reindex task. This allows tuning performance
   * without stopping and restarting the task.
   *
   * @param taskId The reindex task ID in format "nodeId:taskId"
   * @param requestsPerSecond Desired request rate. Use -1 for unlimited, or any positive number for
   *     requests per second
   */
  public void rethrottleTask(
      @Nonnull OperationContext opContext, String taskId, float requestsPerSecond) {
    try {
      // Construct the rethrottle endpoint URL
      String endpoint = String.format("/_reindex/%s/_rethrottle", taskId);

      // Create a POST request with the requests_per_second parameter
      Request request = new Request("POST", endpoint);
      request.addParameter("requests_per_second", String.valueOf(requestsPerSecond));

      settingsUpdateRetry.executeRunnable(
          () -> {
            try {
              searchClient.performLowLevelRequest(opContext, request);
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          });
      // Execute the request

      log.info(
          "Successfully rethrottled reindex task {} to {} requests/sec", taskId, requestsPerSecond);
    } catch (RuntimeException e) {
      log.warn(
          "Failed to rethrottle reindex task {} to {} requests/sec. Task will continue at current rate. Error: {}",
          taskId,
          requestsPerSecond,
          e.getMessage(),
          e);
      // Non-fatal - task continues at current rate
    }
  }

  /**
   * Get the status of a reindex task using the Task API. Task ID format is "nodeId:taskId"
   *
   * @param taskId The full task ID in format "nodeId:taskId"
   * @return Optional containing GetTaskResponse if task exists
   * @throws IOException If there's an error communicating with Elasticsearch
   */
  public Optional<GetTaskResponse> getTaskStatus(
      @Nonnull OperationContext opContext, @Nonnull String taskId) throws IOException {
    // Validate input
    if (taskId == null || taskId.isEmpty()) {
      throw new IllegalArgumentException("Task ID cannot be null or empty");
    }
    if (!taskId.contains(":")) {
      throw new IllegalArgumentException("Invalid task ID format (missing ':'): " + taskId);
    }

    String[] parts = taskId.split(":");
    if (parts.length != 2) {
      throw new IllegalArgumentException(
          "Invalid task ID format. Expected 'nodeId:taskId', got: " + taskId);
    }

    String nodeId = parts[0];
    if (nodeId.isEmpty()) {
      throw new IllegalArgumentException("Task ID node part cannot be empty: " + taskId);
    }

    long numericTaskId;
    try {
      numericTaskId = Long.parseLong(parts[1]);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "Task ID must be numeric. Expected 'nodeId:taskId', got: " + taskId, e);
    }

    GetTaskRequest request = new GetTaskRequest(nodeId, numericTaskId);
    try {
      return taskStatusRetry.executeSupplier(
          () -> {
            try {
              return searchClient.getTask(request, RequestOptions.DEFAULT);
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          });
    } catch (RuntimeException e) {
      if (e.getCause() instanceof IOException) {
        throw (IOException) e.getCause();
      }
      throw e;
    }
  }

  /**
   * Result object for batch task status queries.
   *
   * <p>Distinguishes between: - Successfully fetched task statuses (responses) - Tasks with
   * transient fetch errors that should be retried (failedTaskIds) - Tasks legitimately not found
   * (not in either map/set)
   */
  @Data
  @AllArgsConstructor
  public static class TaskStatusResult {
    /** Map of taskId to GetTaskResponse for tasks that were successfully fetched */
    @Nonnull private final Map<String, GetTaskResponse> responses;

    /**
     * Set of taskIds that had transient fetch errors (network/timeout). These should NOT be treated
     * as missing tasks - they had communication failures and should be retried.
     */
    @Nonnull private final Set<String> failedTaskIds;
  }

  /**
   * Get status for multiple tasks in a single batch. Calls getTaskStatus for each task ID.
   *
   * <p>CRITICAL: This method distinguishes between three cases: - Task successfully fetched (in
   * responses map) - Task not found - 404 returned by ES (not in either map/set) - task completed
   * and removed - Transient fetch error - network/timeout (in failedTaskIds set) - should be
   * retried, not treated as missing
   *
   * <p>This distinction is crucial: if a task had a network error, it may still be running on ES.
   * Treating network errors as "task not found" would cause premature finalization while reindex is
   * still running.
   *
   * @param taskIds Collection of task IDs to query
   * @return TaskStatusResult with responses and failed task IDs
   */
  @Nonnull
  public TaskStatusResult getTaskStatusMultiple(
      @Nonnull OperationContext opContext, @Nonnull Collection<String> taskIds) {
    if (taskIds.isEmpty()) {
      return new TaskStatusResult(Collections.emptyMap(), Collections.emptySet());
    }

    Map<String, GetTaskResponse> results = new HashMap<>();
    Set<String> failedTaskIds = new HashSet<>();

    for (String taskId : taskIds) {
      try {
        Optional<GetTaskResponse> taskResponse = getTaskStatus(opContext, taskId);
        taskResponse.ifPresent(getTaskResponse -> results.put(taskId, getTaskResponse));
        // Task not found (404) - this is normal when task completes and is removed from active list
        // (not in results, not in failedTaskIds - caller treats as legitimately completed)
      } catch (IOException e) {
        // Transient network/timeout error - MUST track separately
        // Caller should NOT treat as "task missing" - it may still be running on ES
        log.warn(
            "Transient fetch error getting status for task {} (will NOT treat as missing): {}",
            taskId,
            e.getMessage());
        failedTaskIds.add(taskId);
      } catch (Exception e) {
        // Unexpected error - also track as failed to retry later
        log.debug(
            "Unexpected error getting status for task {} (will NOT treat as missing): {}",
            taskId,
            e.getMessage());
        failedTaskIds.add(taskId);
      }
    }

    if (!failedTaskIds.isEmpty()) {
      log.error(
          "GetTaskStatusMultiple: {} of {} tasks had fetch errors (network/transient issues), {} returned successfully, {} will be retried",
          failedTaskIds.size(),
          taskIds.size(),
          results.size(),
          failedTaskIds.size());
    }
    return new TaskStatusResult(results, failedTaskIds);
  }

  /**
   * Drops stored embedding data that the destination must not keep. A V2 base entity index never
   * holds the semantic-only fields: the semantic sidecar does, and a base index that maps them
   * dynamically rejects multi-chunk vectors on Elasticsearch 8. So a reindex from a V2 base index
   * removes them from every copied document.
   *
   * <p>For a V3 reindex it drops the embedding profiles of removed models. The destination is built
   * from the target mappings, so a profile the source maps and the destination does not is retired.
   * A reindex that does not run leaves those vectors in the live index until one does. Semantic
   * search off leaves {@code embeddings} out of the target, which is not a removed model: those
   * stored profiles stay in the copy.
   */
  private void applyRetiredEmbeddingRemoval(
      @Nonnull OperationContext opContext,
      @Nonnull ReindexRequest reindexRequest,
      @Nonnull String[] sourceIndices,
      @Nonnull String destinationIndex)
      throws IOException {
    if (applyV2BaseSemanticFieldRemoval(opContext, reindexRequest, sourceIndices)) {
      return;
    }
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    List<String> v3Sources = new ArrayList<>();
    for (String sourceIndex : sourceIndices) {
      // Backing indices (datasetindex_v3_<timestamp>) are what an in-place reindex copies. The
      // alias check alone misses them.
      if (indexConvention.isV3EntityIndexOrBackingType(sourceIndex)) {
        v3Sources.add(sourceIndex);
      }
    }
    if (v3Sources.isEmpty()) {
      return;
    }
    Map<String, Object> destinationMappings = indexMappings(opContext, destinationIndex);
    // An empty read is not a mapping that defines no profiles. Treating it as one would drop
    // every profile from the copy.
    if (!(destinationMappings.get(PROPERTIES) instanceof Map)) {
      log.warn(
          "Reindex to {} skips retired embedding removal because the destination mappings could"
              + " not be read",
          destinationIndex);
      return;
    }
    // Semantic search off omits embeddings from the target. That is not a list of removed models,
    // so the stored profiles stay. While it is on, a target with no embeddings object means every
    // model was removed, and those profiles are retired below.
    if (!RetiredEmbeddingProfiles.declaresEmbeddings(destinationMappings)
        && !semanticSearchEnabled()) {
      return;
    }
    Set<String> retired = new TreeSet<>();
    for (String sourceIndex : v3Sources) {
      retired.addAll(
          RetiredEmbeddingProfiles.retiredKeys(
              indexMappings(opContext, sourceIndex), destinationMappings));
    }
    Script removal = RetiredEmbeddingProfiles.removalScript(retired);
    if (removal != null) {
      log.info(
          "Reindex {} -> {} drops retired embedding profiles {}",
          v3Sources,
          destinationIndex,
          retired);
      reindexRequest.setScript(removal);
    }
  }

  /**
   * Returns true when the sources are V2 base entity indices, which the V3 profile logic must not
   * touch. The script is attached only when a source declares one of the semantic-only fields, so a
   * reindex of an index without them copies documents unchanged. Semantic sidecar names never match
   * {@link EntityIndexVersion#V2}.
   */
  private boolean applyV2BaseSemanticFieldRemoval(
      @Nonnull OperationContext opContext,
      @Nonnull ReindexRequest reindexRequest,
      @Nonnull String[] sourceIndices)
      throws IOException {
    List<String> v2Sources = new ArrayList<>();
    for (String sourceIndex : sourceIndices) {
      if (EntityIndexVersion.V2.matches(sourceIndex)) {
        v2Sources.add(sourceIndex);
      }
    }
    if (v2Sources.isEmpty()) {
      return false;
    }
    Set<String> declared = new TreeSet<>();
    for (String sourceIndex : v2Sources) {
      declared.addAll(
          RetiredEmbeddingProfiles.declaredV2BaseExcludedFields(
              indexMappings(opContext, sourceIndex)));
    }
    if (!declared.isEmpty()) {
      log.info(
          "Reindex {} drops semantic-only fields {} that the V2 base index must not hold",
          v2Sources,
          declared);
      reindexRequest.setScript(RetiredEmbeddingProfiles.v2BaseFieldRemovalScript());
    }
    return true;
  }

  private boolean semanticSearchEnabled() {
    if (config.getEntityIndex() == null || config.getEntityIndex().getSemanticSearch() == null) {
      return false;
    }
    return config.getEntityIndex().getSemanticSearch().isEnabled();
  }

  private Map<String, Object> indexMappings(
      @Nonnull OperationContext opContext, @Nonnull String indexName) throws IOException {
    return searchClient
        .getIndexMapping(opContext, new GetMappingsRequest().indices(indexName), requestOptionsLong)
        .mappings()
        .values()
        .stream()
        .findFirst()
        .map(MappingMetadata::getSourceAsMap)
        .orElse(Map.of());
  }

  private Map<String, Object> submitReindex(
      @Nonnull OperationContext opContext,
      String[] sourceIndices,
      String destinationIndex,
      int lBatchSize,
      @Nullable TimeValue timeout,
      @Nullable QueryBuilder sourceFilterQuery,
      int targetShards)
      throws IOException {
    // make sure we get all docs from source
    searchClient.refreshIndex(
        opContext,
        new org.opensearch.action.admin.indices.refresh.RefreshRequest(sourceIndices),
        requestOptionsLong);
    Map<String, Object> reindexInfo =
        setReindexOptimalSettings(opContext, destinationIndex, targetShards);
    ReindexRequest reindexRequest =
        new ReindexRequest()
            .setSourceIndices(sourceIndices)
            .setDestIndex(destinationIndex)
            .setMaxRetries(indexConfig.getNumRetries())
            .setAbortOnVersionConflict(false)
            // we cannot set to 'auto', so explicitely set to the number of target number_of_shards
            .setSlices((Integer) reindexInfo.get("optimalSlices"))
            .setSourceBatchSize(lBatchSize);
    if (timeout != null) {
      reindexRequest.setTimeout(timeout);
    }
    if (sourceFilterQuery != null) {
      reindexRequest.setSourceQuery(sourceFilterQuery);
    }
    applyRetiredEmbeddingRemoval(opContext, reindexRequest, sourceIndices, destinationIndex);
    RequestOptions requestOptions =
        requestOptionsLong.toBuilder()
            .addHeader(
                ESUtils.OPAQUE_ID_HEADER,
                ESUtils.getOpaqueIdHeaderValue(
                    gitVersion.getVersion(), sourceIndices[0], destinationIndex))
            .build();
    String reindexTask = searchClient.submitReindexTask(opContext, reindexRequest, requestOptions);
    reindexInfo.put("taskId", reindexTask);
    // A retry halves the size this attempt ran with; sizing it again would lose that when the
    // destination mapping cannot be read.
    reindexInfo.put(REINDEX_BATCH_SIZE_KEY, lBatchSize);
    return reindexInfo;
  }

  /**
   * First successful source count for the mismatch floor. Retries transport errors the same way
   * {@link #getDocumentCounts} does, and keeps that successful read. Repeating it after a sleep
   * would record writes that opened after the scroll.
   */
  private long sampleInitialSourceDocCount(Callable<Long> expectedCountSupplier) throws Throwable {
    return retryRegistry
        .retry("retryInitialSourceDocCount", "countRetry")
        .executeCheckedSupplier(expectedCountSupplier::call);
  }

  @VisibleForTesting
  protected Pair<Long, Long> getDocumentCounts(
      @Nonnull OperationContext opContext,
      Callable<Long> expectedCountSupplier,
      String destinationIndex)
      throws Throwable {
    // Check whether reindex succeeded by comparing document count
    // There can be some delay between the reindex finishing and count being fully up to date, so
    // try multiple times
    long expectedCount = 0;
    long reindexedCount = 0;
    for (int i = 0; i <= indexConfig.getNumRetries(); i++) {
      // Check if reindex succeeded by comparing document counts
      expectedCount =
          retryRegistry
              .retry("retrySourceIndexCount", "countRetry")
              .executeCheckedSupplier(expectedCountSupplier::call);
      reindexedCount =
          retryRegistry
              .retry("retryDestinationIndexCount", "countRetry")
              .executeCheckedSupplier(() -> getCount(opContext, destinationIndex));
      if (expectedCount == reindexedCount || i == indexConfig.getNumRetries()) {
        // The last attempt has no following read, so the post-mismatch sleep only delays the
        // caller.
        break;
      }
      try {
        // in the first step wait much less, for very small indices finish in a couple of seconds
        if (i == 0) {
          Thread.sleep(2 * 1000);
        } else {
          Thread.sleep(20 * 1000);
        }
      } catch (InterruptedException e) {
        log.warn("Sleep interrupted");
      }
    }

    return Pair.of(expectedCount, reindexedCount);
  }

  public Optional<TaskInfo> getTaskInfoByHeader(
      @Nonnull OperationContext opContext, String indexName, boolean requireCompleteList)
      throws Throwable {
    Retry retryWithDefaultConfig = retryRegistry.retry("getTaskInfoByHeader");

    return retryWithDefaultConfig.executeCheckedSupplier(
        () -> {
          ListTasksRequest listTasksRequest = new ListTasksRequest().setDetailed(true);
          ListTasksResponse response = searchClient.listTasks(listTasksRequest, requestOptionsLong);
          if (requireCompleteList
              && (!response.getNodeFailures().isEmpty() || !response.getTaskFailures().isEmpty())) {
            throw new IllegalStateException(
                "Task list for "
                    + indexName
                    + " is incomplete: "
                    + response.getNodeFailures().size()
                    + " node failure(s), "
                    + response.getTaskFailures().size()
                    + " task failure(s). Cannot rule out a live reindex.");
          }
          List<TaskInfo> taskInfos = response.getTasks();
          return taskInfos.stream()
              .filter(
                  info ->
                      ESUtils.prefixMatch(
                          info.getHeaders().get(ESUtils.OPAQUE_ID_HEADER),
                          gitVersion.getVersion(),
                          indexName))
              .findFirst();
        });
  }

  private void diff(
      @Nonnull OperationContext opContext, String indexA, String indexB, long maxDocs) {
    if (maxDocs <= 100) {
      SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
      searchSourceBuilder.size(100);
      searchSourceBuilder.sort(SortBuilders.fieldSort("_id").order(SortOrder.ASC));

      SearchRequest indexARequest = new SearchRequest(indexA);
      indexARequest.source(searchSourceBuilder);
      SearchRequest indexBRequest = new SearchRequest(indexB);
      indexBRequest.source(searchSourceBuilder);

      try {
        SearchResponse responseA =
            searchClient.search(opContext, indexARequest, requestOptionsLong);
        SearchResponse responseB =
            searchClient.search(opContext, indexBRequest, requestOptionsLong);

        Set<String> actual =
            Arrays.stream(responseB.getHits().getHits())
                .map(SearchHit::getId)
                .collect(Collectors.toSet());

        log.error(
            "Missing {}",
            Arrays.stream(responseA.getHits().getHits())
                .filter(doc -> !actual.contains(doc.getId()))
                .map(SearchHit::getSourceAsString)
                .collect(Collectors.toSet()));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  /**
   * Whether an existing reindex destination still carries this version's target mappings. A resumed
   * reindex skips {@link #createIndex}, so a destination that no longer matches must not be
   * adopted. Settings are deliberately not compared: a reindex destination runs with
   * reindex-optimal settings until the alias swap.
   *
   * <p>An absent or mapping-less destination is a mismatch — there is nothing worth resuming into.
   * A failure to read the destination is not: it is reported as such, because the caller resolves a
   * mismatch destructively (cancel, delete, restart from zero) and a cluster read timing out is no
   * evidence that the destination is bad.
   */
  @VisibleForTesting
  public boolean resumedReindexMatchesTarget(
      @Nonnull OperationContext opContext, ReindexConfig indexState, String destinationIndex)
      throws IOException {
    final Map<String, Object> currentMappings = getCurrentMappings(opContext, destinationIndex);
    if (currentMappings.isEmpty()) {
      log.warn(
          "Index: {} - reindex destination {} is missing or carries no mappings.",
          indexState.name(),
          destinationIndex);
      return false;
    }
    final boolean matches =
        ReindexConfig.mappingsMatchIgnoringDynamic(currentMappings, indexState.targetMappings());
    log.info(
        "Index: {} - reindex destination {} {} the target mappings.",
        indexState.name(),
        destinationIndex,
        matches ? "carries" : "does not carry");
    return matches;
  }

  /**
   * Current mappings of {@code indexName}, or an empty map if the index does not exist. Retried
   * like the neighbouring task and count lookups so a transient cluster error surfaces as an {@link
   * IOException} rather than as a bogus "no mappings" answer.
   */
  private Map<String, Object> getCurrentMappings(
      @Nonnull OperationContext opContext, String indexName) throws IOException {
    return getCurrentMappings(opContext, searchClient, indexName);
  }

  private Map<String, Object> getCurrentMappings(
      @Nonnull OperationContext opContext, SearchClientShim<?> client, String indexName)
      throws IOException {
    try {
      return retryRegistry
          .retry("getCurrentMappings", "countRetry")
          .executeSupplier(
              () -> {
                try {
                  // Checked rather than reading the 404 off getIndexMapping: the two client shims
                  // raise different exception types for a missing index, indexExists does not.
                  if (!client.indexExists(
                      opContext, new GetIndexRequest(indexName), requestOptionsLong)) {
                    return Collections.<String, Object>emptyMap();
                  }
                  return client
                      .getIndexMapping(
                          opContext,
                          new GetMappingsRequest().indices(indexName),
                          requestOptionsLong)
                      .mappings()
                      .values()
                      .stream()
                      .findFirst()
                      .map(MappingMetadata::getSourceAsMap)
                      .orElse(Collections.emptyMap());
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              });
    } catch (RuntimeException e) {
      if (e.getCause() instanceof IOException) {
        throw (IOException) e.getCause();
      }
      throw e;
    }
  }

  public long getCount(@Nonnull OperationContext opContext, @Nonnull String indexName)
      throws IOException {
    // we need to refreshIndex cause we are reindexing with refresh_interval=-1
    searchClient.refreshIndex(
        opContext,
        new org.opensearch.action.admin.indices.refresh.RefreshRequest(indexName),
        requestOptionsLong);
    return searchClient
        .count(
            opContext,
            new CountRequest(indexName).query(QueryBuilders.matchAllQuery()),
            requestOptionsLong)
        .getCount();
  }

  /**
   * Get document count without expensive refresh operation. Use this for monitoring where eventual
   * consistency is acceptable.
   *
   * @param indexName The name of the index to count
   * @return The number of documents in the index
   * @throws IOException If there's an error communicating with Elasticsearch
   */
  public long getCountWithoutRefresh(@Nonnull OperationContext opContext, @Nonnull String indexName)
      throws IOException {
    try {
      return this.taskStatusRetry.executeCallable(
          () ->
              searchClient
                  .count(
                      opContext,
                      new CountRequest(indexName).query(QueryBuilders.matchAllQuery()),
                      requestOptionsLong)
                  .getCount());
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Up to {@code size} documents of {@code indexName} chosen at random, as document id to the value
   * of {@code field}; documents without the field are left out.
   */
  @Nonnull
  public Map<String, String> sampleDocumentFieldById(
      @Nonnull OperationContext opContext,
      @Nonnull String indexName,
      @Nonnull String field,
      int size)
      throws IOException {
    SearchSourceBuilder source =
        new SearchSourceBuilder()
            .query(QueryBuilders.functionScoreQuery(ScoreFunctionBuilders.randomFunction()))
            .size(size)
            .fetchSource(new String[] {field}, null);
    SearchResponse response =
        searchClient.search(
            opContext, new SearchRequest(indexName).source(source), requestOptionsLong);
    Map<String, String> valuesById = new HashMap<>();
    for (SearchHit hit : response.getHits().getHits()) {
      Object value = hit.getSourceAsMap() == null ? null : hit.getSourceAsMap().get(field);
      if (value != null) {
        valuesById.put(hit.getId(), value.toString());
      }
    }
    return valuesById;
  }

  /**
   * Check if an index exists.
   *
   * @param indexName The name of the index to check
   * @return true if the index exists, false otherwise
   * @throws IOException If there's an error communicating with Elasticsearch
   */
  public boolean indexExists(@Nonnull OperationContext opContext, @Nonnull String indexName)
      throws IOException {
    return searchClient.indexExists(opContext, new GetIndexRequest(indexName), requestOptionsLong);
  }

  /**
   * Whether {@code indexName} exists on the V2 cluster. A builder whose own client is the V3
   * cluster still reaches a split V2 cluster through the client passed for that purpose.
   */
  public boolean indexExistsOnV2Cluster(
      @Nonnull OperationContext opContext, @Nonnull String indexName) throws IOException {
    return v2Client.indexExists(opContext, new GetIndexRequest(indexName), requestOptionsLong);
  }

  /**
   * Whether the V2 index is stamped retired. A missing index is not retired. A builder whose own
   * client is the V3 cluster still reads a split V2 cluster through the client passed for that
   * purpose.
   */
  public boolean v2CutoverRetired(@Nonnull OperationContext opContext, @Nonnull String indexName)
      throws IOException {
    return SearchV3CutoverStamp.retired(getCurrentMappings(opContext, v2Client, indexName));
  }

  /**
   * Check if an alias currently points to a specific index (lightweight safety check for cleanup).
   *
   * <p>Used to prevent accidental deletion of indices that are still live via alias reference
   * during failed reindex cleanup.
   *
   * @param aliasName The alias name to check (e.g., "dashboardindex_v2")
   * @param indexName The concrete index name to check against (e.g.,
   *     "dashboardindex_v2_1234567890")
   * @return true if the alias points to this index, false otherwise (safe default on errors)
   * @throws IOException If there's an error communicating with Elasticsearch
   */
  public boolean aliasPointsToIndex(
      @Nonnull OperationContext opContext, @Nonnull String aliasName, @Nonnull String indexName) {
    try {
      GetAliasesRequest request = new GetAliasesRequest().aliases(aliasName);

      // Use filter_path to limit response to only alias names, reducing ES load on clusters
      // with many aliases or heavy metadata
      RequestOptions options =
          requestOptionsLong.toBuilder().addParameter("filter_path", "*.aliases").build();

      GetAliasesResponse response =
          taskStatusRetry.executeCallable(
              () -> searchClient.getIndexAliases(opContext, request, options));

      // Check if target index is in the alias targets
      boolean found = response.getAliases().containsKey(indexName);
      log.debug(
          "Alias {} points to indices: {} (checking for {}, match={})",
          aliasName,
          response.getAliases().keySet(),
          indexName,
          found);
      return found;

    } catch (Exception e) {
      log.error(
          "Could not verify if alias {} points to {}: {} - safe default: true",
          aliasName,
          indexName,
          e.getMessage());
      return true;
    }
  }

  /**
   * Refresh an index to make all operations performed since the last refresh available for search.
   *
   * @param indexName The name of the index to refresh
   * @throws IOException If there's an error communicating with Elasticsearch
   */
  public void refreshIndex(@Nonnull OperationContext opContext, @Nonnull String indexName)
      throws IOException {
    searchClient.refreshIndex(
        opContext,
        new org.opensearch.action.admin.indices.refresh.RefreshRequest(indexName),
        requestOptionsLong);
  }

  /**
   * Get the number of data nodes in the cluster. Used for cost estimation.
   *
   * <p>This is an estimate based on cluster health since NodeStats API may not be directly
   * available. The exact node count is not critical for cost estimation - we use this to divide
   * cost across nodes, and a conservative estimate is safer.
   *
   * @return Estimated number of data nodes (defaults to 3 for medium cluster)
   */
  public int getDataNodeCount(@Nonnull OperationContext opContext) {
    try {
      ClusterHealthResponse health =
          searchClient.clusterHealth(new ClusterHealthRequest(), RequestOptions.DEFAULT);
      // Use getNumberOfDataNodes() to count only data nodes (not master/coordinating/ingest)
      // Cost estimation formula: (docCount * shards) / dataNodes
      // Using total nodes inflates denominator, misclassifying LARGE as NORMAL
      int dataNodeCount = health.getNumberOfDataNodes();
      if (dataNodeCount <= 0) {
        log.warn("Invalid cluster data node count: {}, defaulting to 3", dataNodeCount);
        return 3;
      }
      log.debug("Cluster has {} data nodes for cost estimation", dataNodeCount);
      return dataNodeCount;
    } catch (Exception e) {
      log.warn("Failed to fetch cluster node count: {}, defaulting to 3", e.getMessage());
      return 3; // Safe default for medium cluster
    }
  }

  /**
   * Get detailed cluster health information for monitoring and health checks.
   *
   * <p>Used by ClusterHealthMonitor to check cluster status, heap usage, and shard distribution
   * before submitting new reindex tasks.
   *
   * @return ClusterHealthResponse with cluster status, shards, and node information
   * @throws IOException If unable to reach cluster
   */
  public ClusterHealthResponse getClusterHealth(@Nonnull OperationContext opContext)
      throws IOException {
    try {
      return healthCheckRetry.executeCallable(
          () -> searchClient.clusterHealth(new ClusterHealthRequest(), RequestOptions.DEFAULT));
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Wait for index to reach readiness before promotion. Handles both multi-node and single-node
   * clusters.
   *
   * <p>Multi-node: Waits for GREEN status OR (all primaries active + all replicas synced + no
   * initializing shards).
   *
   * <p>Single-node: Waits for GREEN status OR (all primaries active + no initializing shards).
   * Single-node replicas can never assign to the same node as primaries, so we don't wait for
   * replica sync.
   *
   * @param indexName Index to check
   * @param timeoutSeconds Timeout for individual health check request
   */
  public void waitForIndexGreenHealth(
      @Nonnull OperationContext opContext, String indexName, int timeoutSeconds) {
    healthCheckRetry.executeSupplier(
        () -> {
          try {
            ClusterHealthRequest request = new ClusterHealthRequest(indexName);
            request.timeout(TimeValue.timeValueSeconds(timeoutSeconds));
            request.level(ClusterHealthRequest.Level.INDICES);

            ClusterHealthResponse health =
                searchClient.clusterHealth(request, RequestOptions.DEFAULT);

            ClusterIndexHealth indexHealth = health.getIndices().get(indexName);

            if (indexHealth == null) {
              throw new IOException("Index " + indexName + " not found in cluster health response");
            }

            int primaryShards = indexHealth.getNumberOfShards();
            int activePrimary = indexHealth.getActivePrimaryShards();
            int activeShards = indexHealth.getActiveShards();
            int expectedReplicas = indexHealth.getNumberOfReplicas() * primaryShards;
            int activeReplicas = activeShards - activePrimary;
            int initializing = indexHealth.getInitializingShards();

            if (isIndexHealthy(indexHealth)) {
              return null;
            }

            throw new IOException(
                String.format(
                    "Index %s not ready: status=%s, activePrimary=%d/%d, activeReplicas=%d/%d, initializing=%d, relocating=%d",
                    indexName,
                    indexHealth.getStatus(),
                    activePrimary,
                    primaryShards,
                    activeReplicas,
                    expectedReplicas,
                    initializing,
                    indexHealth.getRelocatingShards()));
          } catch (IOException e) {
            throw new ReplicaHealthException(
                "Failed to verify replica health for index " + indexName, e);
          }
        });
  }

  private boolean isIndexHealthy(ClusterIndexHealth indexHealth) {
    boolean green = indexHealth.getStatus() == ClusterHealthStatus.GREEN;
    boolean yellow = indexHealth.getStatus() == ClusterHealthStatus.YELLOW;

    // Minimum requirement: All primary shards must be active
    // (Replicas are redundancy and sync asynchronously - irrelevant to alias swap safety)
    boolean allPrimariesActive =
        indexHealth.getNumberOfShards() == indexHealth.getActivePrimaryShards();

    // Safe to promote if status is not RED and all primaries are active
    // YELLOW is fine - it just means replicas are still syncing (happens after swap anyway)
    return (green) || (yellow && allPrimariesActive);
  }

  /**
   * Delete an index. Handles both aliases and concrete indices.
   *
   * @param indexName The name of the index or alias to delete
   * @throws IOException If there's an error communicating with Elasticsearch
   */
  public void deleteIndex(@Nonnull OperationContext opContext, @Nonnull String indexName)
      throws IOException {
    IndexDeletionUtils.IndexResolutionResult resolution =
        IndexDeletionUtils.resolveIndexForDeletion(searchClient, opContext, indexName);
    if (resolution == null) {
      log.debug("Index {} does not exist, nothing to delete", indexName);
      return;
    }

    for (String concreteIndex : resolution.indicesToDelete()) {
      try {
        deleteActionWithRetry(searchClient, opContext, concreteIndex, requestOptionsLong);
      } catch (Exception e) {
        throw new IOException("Failed to delete index: " + concreteIndex, e);
      }
    }
  }

  /**
   * Swap alias from old index to new index. Used after reindexing to atomically switch to the new
   * index.
   *
   * @param aliasName The alias name to update
   * @param newIndexName The new index to point the alias to
   * @throws Exception If there's an error communicating with Elasticsearch
   */
  public void swapAliases(
      @Nonnull OperationContext opContext,
      @Nonnull String aliasName,
      @Nullable String indexPattern,
      @Nonnull String newIndexName)
      throws Exception {
    renameReindexedIndices(
        searchClient, opContext, aliasName, indexPattern, newIndexName, true, requestOptionsLong);
  }

  /**
   * Creates {@code physicalIndexName} from {@code mappings} and {@code state}'s settings and points
   * the alias {@code aliasName} at it, in one create request. For an alias that does not exist yet;
   * nothing is swapped or deleted. A failed request leaves no alias. The caller stamps {@code
   * mappings} before this runs, so the alias never points at an unstamped index.
   */
  public void createAliasedIndex(
      @Nonnull OperationContext opContext,
      @Nonnull String aliasName,
      @Nonnull String physicalIndexName,
      @Nonnull ReindexConfig state,
      @Nonnull Map<String, Object> mappings)
      throws IOException {
    createIndex(opContext, physicalIndexName, mappings, state.targetSettings(), aliasName);
    log.info("Created index {} behind alias {}", physicalIndexName, aliasName);
  }

  /**
   * Marks the migration of {@code indexName} as unfinished: its fill from primary storage, or the
   * catch-up that replays the fill window, has not completed. The mark lives in {@code _meta},
   * which a version-scoped upgrade row does not, so a later deploy can still see that the index is
   * not a complete copy of primary storage.
   */
  public void markMigrationIncomplete(
      @Nonnull OperationContext opContext, @Nonnull String indexName) throws IOException {
    markMigration(opContext, indexName, IndexMigrationStamp.INCOMPLETE);
  }

  /**
   * A legacy create has no fill of its own. When the new V3 index replaces one whose V2 pair is
   * already retired, the create carries the incomplete stamp, so the next incremental run rebuilds
   * the index from primary storage. The stamp does not keep readers down. It is part of the create
   * request rather than a second write: a failed create leaves no index behind, and a retry creates
   * the stamped index again. A V2 index that exists but whose stamp cannot be read, or that cannot
   * be listed, counts the same.
   */
  private boolean replacesRetiredV2(
      @Nonnull OperationContext opContext, @Nonnull String indexName) {
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    if (!indexConvention.isV3EntityIndexType(indexName)) {
      return false;
    }
    Optional<String> indexKey = indexConvention.getEntityIndexKeyV3(opContext, indexName);
    EntityRegistry entityRegistry = opContext.getEntityRegistry();
    if (indexKey.isEmpty() || entityRegistry == null) {
      return false;
    }
    for (EntitySpec spec : V3IndexKeys.entitySpecsForKey(entityRegistry, indexKey.get())) {
      String v2Index = indexConvention.getEntityIndexName(opContext, spec.getName());
      final boolean v2Exists;
      try {
        v2Exists =
            v2Client.indexExists(opContext, new GetIndexRequest(v2Index), requestOptionsLong);
      } catch (IOException e) {
        log.warn(
            "Index {}: cannot list V2 index {}; creating the new index incomplete. An empty"
                + " index is served until it is filled, with no automatic fallback to V2",
            indexName,
            v2Index,
            e);
        return true;
      }
      if (!v2Exists) {
        continue;
      }
      final boolean retired;
      try {
        retired = SearchV3CutoverStamp.retired(getCurrentMappings(opContext, v2Client, v2Index));
      } catch (IOException e) {
        log.warn(
            "Index {}: V2 index {} exists but its cutover stamp cannot be read; creating the new"
                + " index incomplete. An empty index is served until it is filled, with no"
                + " automatic fallback to V2",
            indexName,
            v2Index,
            e);
        return true;
      }
      if (retired) {
        log.info(
            "Index {}: created while V2 index {} is retired; migration marked incomplete."
                + " Readers serve the new index until it is filled. Catch-up marks it complete"
                + " only when incremental reindex replays the fill window",
            indexName,
            v2Index);
        return true;
      }
    }
    return false;
  }

  /** Marks the migration of {@code indexName} as finished: filled and caught up. */
  public void markMigrationComplete(@Nonnull OperationContext opContext, @Nonnull String indexName)
      throws IOException {
    markMigration(opContext, indexName, IndexMigrationStamp.COMPLETE);
  }

  private void markMigration(
      @Nonnull OperationContext opContext, @Nonnull String indexName, @Nonnull String state)
      throws IOException {
    Map<String, Object> stamped =
        IndexMigrationStamp.stamped(getCurrentMappings(opContext, indexName), state);
    // _meta is replaced as a whole by put-mapping, so the request carries every existing entry.
    // Properties are omitted: put-mapping merges them, and sending them would re-apply the live
    // mapping onto itself.
    PutMappingRequest request =
        new PutMappingRequest(indexName)
            .source(Map.of(V3DocumentIdScheme.META, stamped.get(V3DocumentIdScheme.META)));
    searchClient.putIndexMapping(opContext, request, requestOptionsLong);
    log.info("Index {}: migration marked {}", indexName, state);
  }

  /**
   * V2 logs the live and target mapping on every index. V3 indexes share one mapping, so that
   * mapping is logged once; a difference is logged separately as a leaf diff.
   */
  private void logIndexMappings(@Nonnull ReindexConfig indexState) {
    if (EntityIndexVersion.V3.matches(indexState.name())) {
      logV3MappingsOnce(indexState.targetMappings());
      return;
    }
    log.info("Current mappings for index {}", indexState.name());
    log.info("{}", indexState.currentMappings());
    log.info("Target mappings for index {}", indexState.name());
    log.info("{}", indexState.targetMappings());
  }

  private static void logV3MappingsOnce(@Nullable Map<String, Object> targetMappings) {
    String rendered =
        ReindexConfig.ReindexConfigBuilder.normalizeMapForComparison(
                targetMappings == null ? Map.of() : targetMappings)
            .toString();
    if (LOGGED_V3_MAPPINGS.add(rendered)) {
      log.info("Search V3 mappings: {}", rendered);
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> propertiesOf(@Nullable Map<String, Object> mappings) {
    if (mappings == null) {
      return Map.of();
    }
    Object properties = mappings.get(PROPERTIES);
    if (properties instanceof Map) {
      return (Map<String, Object>) properties;
    }
    return Map.of();
  }

  public void createIndex(
      @Nonnull OperationContext opContext, String indexName, ReindexConfig state)
      throws IOException {
    createIndex(opContext, indexName, state.targetMappings(), state.targetSettings());
  }

  private void createIndex(
      @Nonnull OperationContext opContext,
      String indexName,
      Map<String, Object> mappings,
      Map<String, Object> settings)
      throws IOException {
    createIndex(opContext, indexName, mappings, settings, null);
  }

  /**
   * @param aliasName alias to attach in the same request, or null when the index is created alone.
   *     A timeout that finds the index already exists is treated as success because the alias, when
   *     set, was part of that same request.
   */
  private void createIndex(
      @Nonnull OperationContext opContext,
      String indexName,
      Map<String, Object> mappings,
      Map<String, Object> settings,
      @Nullable String aliasName)
      throws IOException {
    log.info("Index {} does not exist. Creating", indexName);
    if (EntityIndexVersion.V3.matches(indexName)) {
      logV3MappingsOnce(mappings);
    } else {
      log.info("Creating index {} with targetMappings: {}", indexName, mappings);
    }
    log.info("Creating index {} with targetSettings: {}", indexName, settings);

    CreateIndexRequest createIndexRequest = new CreateIndexRequest(indexName);
    createIndexRequest.mapping(mappings);
    createIndexRequest.settings(settings);
    if (aliasName != null) {
      createIndexRequest.alias(new Alias(aliasName));
    }
    boolean createIndexRetryEnabled =
        config.getBuildIndices() == null || config.getBuildIndices().isCreateIndexRetryEnabled();
    try {
      searchClient.createIndex(opContext, createIndexRequest, requestOptionsLong);
    } catch (IOException e) {
      // Timeout or connection error may mean the index was created; check before retrying
      if (searchClient.indexExists(opContext, new GetIndexRequest(indexName), requestOptionsLong)) {
        log.info(
            "Create index {} timed out or failed but index exists, proceeding: {}",
            indexName,
            e.getMessage());
        return;
      }
      if (createIndexRetryEnabled) {
        log.warn("Create index {} failed ({}), retrying once", indexName, e.getMessage());
        searchClient.createIndex(opContext, createIndexRequest, requestOptionsLong);
      } else {
        throw e;
      }
    }
    log.info("Created index {}", indexName);
  }

  /**
   * Efficiently clear an index by deleting it and recreating it with the same configuration. This
   * is much more efficient than deleting all documents using deleteByQuery.
   *
   * @param indexName The name of the index to clear (can be an alias or concrete index)
   * @param config The ReindexConfig containing mappings and settings for the index
   * @throws IOException If the deletion or creation fails
   */
  public void clearIndex(
      @Nonnull OperationContext opContext, String indexName, ReindexConfig config)
      throws IOException {
    deleteIndex(opContext, indexName);
    log.info("Recreating index {} after clearing", indexName);
    createIndex(opContext, indexName, config);
    if (!indexExists(opContext, indexName)) {
      throw new IOException("Index " + indexName + " was not successfully created after clearing!");
    }
    refreshIndex(opContext, indexName);
    log.info("Successfully cleared and recreated index {}", indexName);
  }

  public static void cleanOrphanedIndices(
      SearchClientShim<?> searchClient,
      @Nonnull OperationContext opContext,
      ElasticSearchConfiguration esConfig,
      ReindexConfig indexState) {
    cleanOrphanedIndices(searchClient, opContext, esConfig, indexState, Set.of());
  }

  public static void cleanOrphanedIndices(
      SearchClientShim<?> searchClient,
      @Nonnull OperationContext opContext,
      ElasticSearchConfiguration esConfig,
      ReindexConfig indexState,
      @Nonnull Set<String> excludePhysicalIndices) {
    log.info(
        "Checking for orphan index pattern {} older than {} {}",
        indexState.indexPattern(),
        esConfig.getBuildIndices().getRetentionValue(),
        esConfig.getBuildIndices().getRetentionUnit());

    RequestOptions requestOptions = buildRequestOptionsLong(esConfig);
    getOrphanedIndices(searchClient, opContext, esConfig, indexState, excludePhysicalIndices)
        .forEach(
            orphanIndex -> {
              log.warn("Deleting orphan index {}.", orphanIndex);
              try {
                deleteActionWithRetry(searchClient, opContext, orphanIndex, requestOptions);
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
  }

  private static List<String> getOrphanedIndices(
      SearchClientShim<?> searchClient,
      @Nonnull OperationContext opContext,
      ElasticSearchConfiguration esConfig,
      ReindexConfig indexState,
      @Nonnull Set<String> excludePhysicalIndices) {
    List<String> orphanedIndices = new ArrayList<>();
    RequestOptions requestOptions = buildRequestOptionsLong(esConfig);
    final IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    try {
      Date retentionDate =
          Date.from(
              Instant.now()
                  .minus(
                      Duration.of(
                          esConfig.getBuildIndices().getRetentionValue(),
                          ChronoUnit.valueOf(esConfig.getBuildIndices().getRetentionUnit()))));

      GetIndexResponse response =
          searchClient.getIndex(
              opContext, new GetIndexRequest(indexState.indexCleanPattern()), requestOptions);

      for (String index : response.getIndices()) {
        if (excludePhysicalIndices.contains(index)) {
          log.info("Skipping protected index {} referenced by incremental reindex state", index);
          continue;
        }

        // The base entity clean pattern (e.g. "datasetindex_v2_*") also matches the semantic index
        // "datasetindex_v2_semantic". That is the live semantic search index itself (where the
        // embeddings live), addressed directly by its physical name - not an orphaned backing index
        // of the base entity index. The original semantic index has no alias, so this orphan sweep
        // (alias-less + past retention) would otherwise delete live data. The bare index is only
        // meant to be removed when a reindex converts it to an alias - renameReindexedIndices
        // deletes it and points the alias at the new "<base>_semantic_<ts>" backing; those backings
        // are then cleaned normally (they don't match isSemanticEntityIndex). So never delete the
        // bare name here.
        if (indexConvention.isSemanticEntityIndex(opContext, index)) {
          log.info(
              "Skipping semantic index {} matched by base clean pattern {}",
              index,
              indexState.indexCleanPattern());
          continue;
        }

        var creationDateStr = response.getSetting(index, "index.creation_date");
        var creationDateEpoch = Long.parseLong(creationDateStr);
        var creationDate = new Date(creationDateEpoch);

        if (creationDate.after(retentionDate)) {
          continue;
        }

        if (response.getAliases().containsKey(index)
            && response.getAliases().get(index).size() == 0) {
          log.info("Index {} is orphaned", index);
          orphanedIndices.add(index);
        }
      }
    } catch (Exception e) {
      if (e.getMessage().contains("index_not_found_exception")) {
        log.info("No orphaned indices found with pattern {}", indexState.indexCleanPattern());
      } else {
        log.error(
            "An error occurred when trying to identify orphaned indices. Exception: {}",
            e.getMessage());
      }
    }
    return orphanedIndices;
  }

  /**
   * Merges {@code overrides} into {@code target}. When both sides hold a map for the same key (for
   * example {@code analysis} or {@code analysis.filter}) the maps are merged recursively, so an
   * override only needs to name what it changes and keeps every other generated analyzer, filter
   * and tokenizer. Any other value replaces the generated one.
   */
  @SuppressWarnings("unchecked")
  private static void mergeSettings(Map<String, Object> target, Map<String, ?> overrides) {
    for (Map.Entry<String, ?> entry : overrides.entrySet()) {
      Object current = target.get(entry.getKey());
      Object override = entry.getValue();
      if (current instanceof Map && override instanceof Map) {
        Map<String, Object> merged = new HashMap<>((Map<String, Object>) current);
        mergeSettings(merged, (Map<String, ?>) override);
        target.put(entry.getKey(), merged);
      } else {
        target.put(entry.getKey(), override);
      }
    }
  }
}

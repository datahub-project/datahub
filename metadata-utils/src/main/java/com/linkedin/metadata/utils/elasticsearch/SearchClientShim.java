package com.linkedin.metadata.utils.elasticsearch;

import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.utils.arch.OperationContextExempt;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import com.linkedin.metadata.utils.elasticsearch.responses.RawResponse;
import com.linkedin.metadata.utils.elasticsearch.shim.EmbeddingBatch;
import com.linkedin.metadata.utils.elasticsearch.shim.KnnSearchRequest;
import com.linkedin.metadata.utils.elasticsearch.shim.KnnSearchResponse;
import com.linkedin.metadata.utils.elasticsearch.shim.SemanticIndexSpec;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.net.ssl.SSLContext;
import org.apache.http.util.EntityUtils;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.opensearch.action.admin.cluster.settings.ClusterGetSettingsRequest;
import org.opensearch.action.admin.cluster.settings.ClusterGetSettingsResponse;
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsResponse;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.opensearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.delete.DeleteResponse;
import org.opensearch.action.explain.ExplainRequest;
import org.opensearch.action.explain.ExplainResponse;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.ClearScrollResponse;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.CreatePitResponse;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.DeletePitResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.core.CountResponse;
import org.opensearch.client.indices.AnalyzeRequest;
import org.opensearch.client.indices.AnalyzeResponse;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.CreateIndexResponse;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.client.indices.GetMappingsResponse;
import org.opensearch.client.indices.PutMappingRequest;
import org.opensearch.client.indices.ResizeRequest;
import org.opensearch.client.indices.ResizeResponse;
import org.opensearch.client.tasks.GetTaskRequest;
import org.opensearch.client.tasks.GetTaskResponse;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.index.reindex.ReindexRequest;
import org.opensearch.index.reindex.UpdateByQueryRequest;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;

/**
 * Shim interface that abstracts different Elasticsearch/OpenSearch client implementations. This
 * allows DataHub to support ES 8.x, ES 9.x and OpenSearch 2.x/3.x through a common interface.
 */
public interface SearchClientShim<T> extends Closeable, IndexSettingsComparison {

  /** Enum representing the different search engine types supported by the shim */
  enum SearchEngineType {
    ELASTICSEARCH_8("elasticsearch", "8"),
    ELASTICSEARCH_9("elasticsearch", "9"),
    OPENSEARCH_2("opensearch", "2"),
    OPENSEARCH_3("opensearch", "3"),
    UNKNOWN("unsupported", "none");

    private final String engine;
    private final String majorVersion;

    SearchEngineType(String engine, String majorVersion) {
      this.engine = engine;
      this.majorVersion = majorVersion;
    }

    public String getEngine() {
      return engine;
    }

    public String getMajorVersion() {
      return majorVersion;
    }

    public boolean isElasticsearch() {
      return "elasticsearch".equals(engine);
    }

    public boolean isOpenSearch() {
      return "opensearch".equals(engine);
    }

    /** Determine if this engine type supports the ES 7.x REST high-level client */
    public boolean supportsEs7HighLevelClient() {
      return this == OPENSEARCH_2;
    }

    /** Determine if this engine type requires the new ES 8.x Java client */
    public boolean requiresEs8JavaClient() {
      return this == ELASTICSEARCH_8 || this == ELASTICSEARCH_9;
    }

    /**
     * Determine if this engine type is served by the unified OpenSearch shim (low-level RestClient
     * transport; the REST high-level client is retained only as a type library).
     */
    public boolean requiresOpenSearchClient() {
      return this == OPENSEARCH_2 || this == OPENSEARCH_3;
    }
  }

  /** Configuration for the shim client */
  interface ShimConfiguration {
    SearchEngineType getEngineType();

    String getHost();

    Integer getPort();

    String getUsername();

    String getPassword();

    boolean isUseSSL();

    String getPathPrefix();

    boolean isUseAwsIamAuth();

    String getRegion();

    Integer getThreadCount();

    /**
     * Connections a client keeps open to the cluster at once: the pool is sized from the thread
     * count with a floor of two. A caller that runs that many synchronous requests concurrently
     * waits for a lease past this, and fails after {@link #getConnectionRequestTimeout()}. The one
     * formula for both shims and for whatever paces itself by the pool.
     */
    static int maxConnectionsPerRoute(final int threadCount) {
      return Math.max(2, threadCount);
    }

    Integer getConnectionRequestTimeout();

    Integer getSocketTimeout();

    SSLContext getSSLContext();

    /** Shared AWS credentials for IAM request signing (OpenSearch). Null uses no IAM auth. */
    @Nullable
    default AwsCredentialsProvider getAwsCredentialsProvider() {
      return null;
    }

    /** Whether the engine type was auto-detected rather than explicitly configured. */
    default boolean isEngineTypeAutoDetected() {
      return false;
    }

    /**
     * Configured engine version (e.g. "2.19.0"). When set, it replaces the cluster info probe,
     * which needs cluster:monitor/main and is denied to restricted users. Null means probe.
     */
    @Nullable
    default String getEngineVersionOverride() {
      return null;
    }

    /** Explicit or JVM-resolved HTTP proxy host. Null means a direct connection. */
    @Nullable
    default String getProxyHost() {
      return null;
    }

    @Nullable
    default Integer getProxyPort() {
      return null;
    }

    @Nullable
    default String getProxyScheme() {
      return null;
    }

    @Nullable
    default String getProxyUsername() {
      return null;
    }

    @Nullable
    default String getProxyPassword() {
      return null;
    }

    /**
     * Resolved HTTP connection pool settings for dedicated read operations. When non-null on {@link
     * #getReadPoolSettings()}, the shim opens a separate HTTP client/pool for read operations.
     */
    record ReadPoolSettings(
        int threadCount, int maxConnections, int connectionRequestTimeout, int socketTimeout) {
      public ReadPoolSettings {
        if (threadCount <= 0) {
          throw new IllegalArgumentException(
              "readPool.threadCount must be positive: " + threadCount);
        }
        if (maxConnections <= 0) {
          throw new IllegalArgumentException(
              "readPool.maxConnections must be positive: " + maxConnections);
        }
        if (connectionRequestTimeout < 0) {
          throw new IllegalArgumentException(
              "readPool.connectionRequestTimeout must be non-negative: "
                  + connectionRequestTimeout);
        }
        if (socketTimeout < 0) {
          throw new IllegalArgumentException(
              "readPool.socketTimeout must be non-negative: " + socketTimeout);
        }
      }
    }

    /**
     * Dedicated read connection pool settings, or null when read/write pool separation is disabled.
     */
    @Nullable
    default ReadPoolSettings getReadPoolSettings() {
      return null;
    }
  }

  @OperationContextExempt(reason = "Local accessor, no I/O.")
  ShimConfiguration getShimConfiguration();

  // Core search operations
  //
  // Data-plane methods take an {@link OperationFingerprint} as their first argument so the wrapper
  // layer (e.g. cloud's EnrichingShim) can hand it to its registered enrichers without changing
  // what the raw impls do. The raw impls (Es8/OpenSearch/FaultInjecting) ignore
  // the context — they remain pure adapters over the native client. Per-event routing, tenant
  // filtering, doc-field stamping, etc. is decoration applied at the wrapper layer.
  @Nonnull
  SearchResponse search(
      @Nonnull OperationFingerprint opContext,
      @Nonnull SearchRequest searchRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  SearchResponse scroll(
      @Nonnull OperationFingerprint opContext,
      @Nonnull SearchScrollRequest searchScrollRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  ClearScrollResponse clearScroll(
      @Nonnull OperationFingerprint opContext,
      @Nonnull ClearScrollRequest clearScrollRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  CountResponse count(
      @Nonnull OperationFingerprint opContext,
      @Nonnull CountRequest countRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  ExplainResponse explain(
      @Nonnull OperationFingerprint opContext,
      @Nonnull ExplainRequest explainRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  // Document operations
  @Nonnull
  GetResponse getDocument(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetRequest getRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  IndexResponse indexDocument(
      @Nonnull OperationFingerprint opContext,
      @Nonnull IndexRequest indexRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  DeleteResponse deleteDocument(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteRequest deleteRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  BulkByScrollResponse deleteByQuery(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteByQueryRequest deleteByQueryRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  CreatePitResponse createPit(
      @Nonnull OperationFingerprint opContext,
      @Nonnull CreatePitRequest createPitRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  DeletePitResponse deletePit(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeletePitRequest deletePitRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  // Index management operations
  @Nonnull
  CreateIndexResponse createIndex(
      @Nonnull OperationFingerprint opContext,
      @Nonnull CreateIndexRequest createIndexRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  GetIndexResponse getIndex(
      @Nonnull OperationFingerprint opContext,
      GetIndexRequest getIndexRequest,
      RequestOptions options)
      throws IOException;

  @Nonnull
  ResizeResponse cloneIndex(
      @Nonnull OperationFingerprint opContext, ResizeRequest resizeRequest, RequestOptions options)
      throws IOException;

  @Nonnull
  AcknowledgedResponse deleteIndex(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteIndexRequest deleteIndexRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  boolean indexExists(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetIndexRequest getIndexRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  AcknowledgedResponse putIndexMapping(
      @Nonnull OperationFingerprint opContext,
      @Nonnull PutMappingRequest putMappingRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  GetMappingsResponse getIndexMapping(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetMappingsRequest getMappingsRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  GetSettingsResponse getIndexSettings(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetSettingsRequest getSettingsRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  AcknowledgedResponse updateIndexSettings(
      @Nonnull OperationFingerprint opContext,
      @Nonnull UpdateSettingsRequest updateSettingsRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  RefreshResponse refreshIndex(
      @Nonnull OperationFingerprint opContext,
      @Nonnull RefreshRequest refreshRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  GetAliasesResponse getIndexAliases(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetAliasesRequest getAliasesRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  AcknowledgedResponse updateIndexAliases(
      @Nonnull OperationFingerprint opContext,
      IndicesAliasesRequest indicesAliasesRequest,
      RequestOptions options)
      throws IOException;

  @Nonnull
  AnalyzeResponse analyzeIndex(
      @Nonnull OperationFingerprint opContext, AnalyzeRequest request, RequestOptions options)
      throws IOException;

  // Cluster operations
  @OperationContextExempt(
      reason =
          "Cluster-wide settings fetch; no tenant routing, no actor relevance, no per-request payload to enrich.")
  @Nonnull
  ClusterGetSettingsResponse getClusterSettings(
      ClusterGetSettingsRequest clusterGetSettingsRequest, RequestOptions options)
      throws IOException;

  @OperationContextExempt(
      reason =
          "Cluster-wide settings update; no tenant routing, no actor relevance, no per-request payload to enrich.")
  @Nonnull
  ClusterUpdateSettingsResponse putClusterSettings(
      ClusterUpdateSettingsRequest clusterUpdateSettingsRequest, RequestOptions options)
      throws IOException;

  @OperationContextExempt(
      reason = "Cluster-wide health probe — no tenant routing, no actor relevance")
  @Nonnull
  ClusterHealthResponse clusterHealth(ClusterHealthRequest healthRequest, RequestOptions options)
      throws IOException;

  // Async Task operations
  @OperationContextExempt(
      reason =
          "Cluster-wide task listing; no tenant routing, no actor relevance, no per-request payload to enrich.")
  @Nonnull
  ListTasksResponse listTasks(ListTasksRequest request, RequestOptions options) throws IOException;

  @OperationContextExempt(
      reason =
          "Cluster task status probe — pure introspection; no tenant routing, no actor relevance.")
  @Nonnull
  Optional<GetTaskResponse> getTask(GetTaskRequest request, RequestOptions options)
      throws IOException;

  // Metadata and introspection
  @OperationContextExempt(reason = "Local enum, no I/O.")
  @Nonnull
  SearchEngineType getEngineType();

  /**
   * Returns the base config for the {@code search_as_you_type} partial-ngram subfield.
   *
   * <p>OpenSearch 2.x persists {@code doc_values: false} on round-trip, while ES8+ silently strips
   * it. Each shim implementation supplies the variant that matches its engine, keeping
   * engine-version knowledge inside the shim layer.
   */
  @OperationContextExempt(reason = "Static per-engine constant, no I/O.")
  @Nonnull
  Map<String, String> partialNgramConfig();

  @OperationContextExempt(
      reason = "Cluster version probe — pure introspection; no tenant routing, no actor relevance.")
  @Nonnull
  String getEngineVersion() throws IOException;

  @OperationContextExempt(
      reason =
          "Cluster metadata probe — pure introspection; no tenant routing, no actor relevance.")
  @Nonnull
  Map<String, String> getClusterInfo() throws IOException;

  /** Check if the client supports a specific API feature */
  @OperationContextExempt(reason = "Local feature flag, no I/O.")
  boolean supportsFeature(@Nonnull String feature);

  /**
   * Fetches a task as the search engine stores it ({@code GET _tasks/<taskId>}), as raw JSON.
   * Unlike {@link #getTask}, this keeps the task's {@code response.failures[]}, which the typed
   * task APIs drop. Empty when the engine has no record of the task (404, e.g. purged from {@code
   * .tasks}).
   */
  @Nonnull
  default Optional<String> getRawTask(
      @Nonnull OperationFingerprint opContext,
      @Nonnull String taskId,
      @Nonnull RequestOptions options)
      throws IOException {
    Request request = new Request("GET", "/_tasks/" + taskId);
    request.setOptions(options);
    RawResponse response = performLowLevelRequest(opContext, request);
    return response.getEntity() == null
        ? Optional.empty()
        : Optional.of(EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
  }

  /**
   * WARNING: This breaks abstraction layers and should be considered an anti-pattern for usage,
   * likely candidate for removal.
   */
  @Nonnull
  RawResponse performLowLevelRequest(@Nonnull OperationFingerprint opContext, Request request)
      throws IOException;

  @Nonnull
  BulkByScrollResponse updateByQuery(
      @Nonnull OperationFingerprint opContext,
      @Nonnull UpdateByQueryRequest updateByQueryRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  String submitDeleteByQueryTask(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteByQueryRequest deleteByQueryRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  @Nonnull
  String submitReindexTask(
      @Nonnull OperationFingerprint opContext,
      @Nonnull ReindexRequest reindexRequest,
      @Nonnull RequestOptions options)
      throws IOException;

  // Bulk operations
  @OperationContextExempt(reason = "Bulk processor lifecycle setup, not a per-event call.")
  void generateAsyncBulkProcessor(
      WriteRequest.RefreshPolicy writeRequestRefreshPolicy,
      MetricUtils metricUtils,
      int bulkRequestsLimit,
      long bulkFlushPeriod,
      long retryInterval,
      int numRetries,
      int threadCount);

  @OperationContextExempt(reason = "Bulk processor lifecycle setup, not a per-event call.")
  void generateBulkProcessor(
      WriteRequest.RefreshPolicy writeRequestRefreshPolicy,
      MetricUtils metricUtils,
      int bulkRequestsLimit,
      long bulkFlushPeriod,
      long retryInterval,
      int numRetries,
      int threadCount);

  void addBulk(
      @Nonnull OperationFingerprint opContext,
      @Nonnull String urn,
      @Nonnull DocWriteRequest<?> writeRequest);

  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  void flushBulkProcessor();

  /** Optional write options for item requeue. Default no-op for shims without bulk processors. */
  @OperationContextExempt(reason = "Bulk processor lifecycle setup, not a per-event call.")
  default void configureBulkProcessorWriteOptions(
      boolean itemRequeueEnabled, int itemRequeueMaxAttempts) {}

  /**
   * Flush pending bulks and wait until tracked items reach a terminal outcome. Default flushes
   * only.
   */
  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  default void flushAndAwaitBulkTransfer(long timeoutMillis)
      throws InterruptedException, java.util.concurrent.TimeoutException {
    flushBulkProcessor();
  }

  /** Drain unrecovered transfer failure count since last drain. Default 0. */
  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  default long drainBulkTransferFailures() {
    return 0L;
  }

  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  BulkProcessorFlushResult flushBulkProcessorAndAwait(long timeout, @Nonnull TimeUnit timeUnit);

  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  void closeBulkProcessor();

  /**
   * Shutdown drain: flush, wait for tracked bulks, then close the native processors, all within one
   * budget. The default runs the steps unbounded; the bulk processor shim bounds each step.
   */
  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  default void closeBulkProcessorWithin(long timeoutMillis)
      throws InterruptedException, java.util.concurrent.TimeoutException {
    try {
      flushAndAwaitBulkTransfer(timeoutMillis);
    } finally {
      closeBulkProcessor();
    }
  }

  /**
   * Claims the close of this client's bulk processors. Several bulk processor wrappers can share
   * one client; only the first claim should drain and close. Default true for shims without state.
   */
  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  default boolean claimBulkProcessorClose() {
    return true;
  }

  /** Whether any write was ever added through {@link #addBulk}. Default false. */
  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  default boolean hasReceivedBulkWrites() {
    return false;
  }

  /** Items added but without a terminal bulk outcome yet. Default 0. */
  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  default int pendingBulkWriteCount() {
    return 0;
  }

  /**
   * {@code index/id} of items still awaiting a bulk outcome, for diagnostics. May be a subset of
   * {@link #pendingBulkWriteCount()}. Default empty.
   */
  @OperationContextExempt(reason = "Bulk processor lifecycle, not a per-event call.")
  @Nonnull
  default java.util.List<String> pendingBulkItems() {
    return java.util.List.of();
  }

  // -- Semantic search operations --------------------------------------------------

  default KnnSearchResponse searchKnn(
      @Nonnull OperationFingerprint opContext, @Nonnull KnnSearchRequest request)
      throws IOException {
    throw new UnsupportedOperationException(
        "searchKnn not supported by " + getEngineType() + " shim");
  }

  @OperationContextExempt(
      reason = "One-time index creation — infrastructure setup, no per-event tenant routing.")
  default void createSemanticIndex(@Nonnull SemanticIndexSpec spec) throws IOException {
    throw new UnsupportedOperationException(
        "createSemanticIndex not supported by " + getEngineType() + " shim");
  }

  default void indexEmbeddings(
      @Nonnull OperationFingerprint opContext, @Nonnull EmbeddingBatch batch) throws IOException {
    throw new UnsupportedOperationException(
        "indexEmbeddings not supported by " + getEngineType() + " shim");
  }

  /**
   * Get the native client instance for advanced operations that require direct access WARNING:
   * Using this breaks the abstraction and should be used sparingly
   */
  @OperationContextExempt(reason = "Escape-hatch accessor, no I/O.")
  @Nonnull
  T getNativeClient();

  /**
   * Register gauges for this client's HTTP connection pool (leased, waiting), tagged with {@code
   * clusterName}. No-op for implementations without a pool.
   */
  @OperationContextExempt(reason = "Metrics registration at startup, no I/O.")
  default void registerConnectionPoolMetrics(
      @Nonnull MeterRegistry registry, @Nonnull String clusterName) {}
}

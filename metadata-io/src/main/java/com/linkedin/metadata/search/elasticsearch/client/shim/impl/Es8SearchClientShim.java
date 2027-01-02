package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static com.linkedin.metadata.search.elasticsearch.client.shim.SearchClientShimUtil.X_CONTENT_REGISTRY;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._helpers.bulk.BulkIngester;
import co.elastic.clients.elasticsearch._types.Conflicts;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.ExpandWildcard;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch._types.Result;
import co.elastic.clients.elasticsearch._types.Retries;
import co.elastic.clients.elasticsearch._types.Script;
import co.elastic.clients.elasticsearch._types.ScriptField;
import co.elastic.clients.elasticsearch._types.SearchType;
import co.elastic.clients.elasticsearch._types.ShardStatistics;
import co.elastic.clients.elasticsearch._types.SlicedScroll;
import co.elastic.clients.elasticsearch._types.Slices;
import co.elastic.clients.elasticsearch._types.SlicesCalculation;
import co.elastic.clients.elasticsearch._types.SortOptions;
import co.elastic.clients.elasticsearch._types.Time;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.mapping.Property;
import co.elastic.clients.elasticsearch._types.mapping.TypeMapping;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.cluster.GetClusterSettingsRequest;
import co.elastic.clients.elasticsearch.cluster.GetClusterSettingsResponse;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.ClosePointInTimeRequest;
import co.elastic.clients.elasticsearch.core.ClosePointInTimeResponse;
import co.elastic.clients.elasticsearch.core.DeleteByQueryResponse;
import co.elastic.clients.elasticsearch.core.InfoResponse;
import co.elastic.clients.elasticsearch.core.OpenPointInTimeRequest;
import co.elastic.clients.elasticsearch.core.OpenPointInTimeResponse;
import co.elastic.clients.elasticsearch.core.ReindexResponse;
import co.elastic.clients.elasticsearch.core.UpdateByQueryResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import co.elastic.clients.elasticsearch.core.bulk.CreateOperation;
import co.elastic.clients.elasticsearch.core.bulk.DeleteOperation;
import co.elastic.clients.elasticsearch.core.bulk.IndexOperation;
import co.elastic.clients.elasticsearch.core.bulk.UpdateAction;
import co.elastic.clients.elasticsearch.core.bulk.UpdateOperation;
import co.elastic.clients.elasticsearch.core.reindex.Destination;
import co.elastic.clients.elasticsearch.core.reindex.Source;
import co.elastic.clients.elasticsearch.core.search.FieldSuggester;
import co.elastic.clients.elasticsearch.core.search.Highlight;
import co.elastic.clients.elasticsearch.core.search.HighlightField;
import co.elastic.clients.elasticsearch.core.search.HighlighterEncoder;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.elasticsearch.core.search.PointInTimeReference;
import co.elastic.clients.elasticsearch.core.search.Rescore;
import co.elastic.clients.elasticsearch.core.search.SourceConfig;
import co.elastic.clients.elasticsearch.core.search.SourceFilter;
import co.elastic.clients.elasticsearch.core.search.Suggester;
import co.elastic.clients.elasticsearch.core.search.TrackHits;
import co.elastic.clients.elasticsearch.indices.CloneIndexRequest;
import co.elastic.clients.elasticsearch.indices.CloneIndexResponse;
import co.elastic.clients.elasticsearch.indices.DeleteIndexResponse;
import co.elastic.clients.elasticsearch.indices.GetAliasRequest;
import co.elastic.clients.elasticsearch.indices.GetAliasResponse;
import co.elastic.clients.elasticsearch.indices.GetIndicesSettingsRequest;
import co.elastic.clients.elasticsearch.indices.GetIndicesSettingsResponse;
import co.elastic.clients.elasticsearch.indices.GetMappingRequest;
import co.elastic.clients.elasticsearch.indices.GetMappingResponse;
import co.elastic.clients.elasticsearch.indices.IndexSettings;
import co.elastic.clients.elasticsearch.indices.IndexState;
import co.elastic.clients.elasticsearch.indices.PutIndicesSettingsRequest;
import co.elastic.clients.elasticsearch.indices.PutIndicesSettingsResponse;
import co.elastic.clients.elasticsearch.indices.PutMappingResponse;
import co.elastic.clients.elasticsearch.indices.UpdateAliasesRequest;
import co.elastic.clients.elasticsearch.indices.UpdateAliasesResponse;
import co.elastic.clients.elasticsearch.indices.update_aliases.Action;
import co.elastic.clients.elasticsearch.tasks.GetTasksRequest;
import co.elastic.clients.elasticsearch.tasks.GetTasksResponse;
import co.elastic.clients.elasticsearch.tasks.ListRequest;
import co.elastic.clients.elasticsearch.tasks.ListResponse;
import co.elastic.clients.json.JsonData;
import co.elastic.clients.json.JsonpUtils;
import co.elastic.clients.json.LazyDeserializer;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.TransportOptions;
import co.elastic.clients.transport.rest_client.RestClientOptions;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import com.linkedin.metadata.search.elasticsearch.client.shim.AliasLookupRequests;
import com.linkedin.metadata.search.elasticsearch.client.shim.ElasticSearchClientShim;
import com.linkedin.metadata.search.elasticsearch.client.shim.SearchConnectionPoolMetrics;
import com.linkedin.metadata.search.elasticsearch.client.shim.SearchHttpProxyConfigurator;
import com.linkedin.metadata.search.elasticsearch.client.shim.WaitTrackingConnectionManager;
import com.linkedin.metadata.search.elasticsearch.client.shim.builder.es8.Es8KnnQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.client.shim.builder.es8.Es8SemanticIndexMapper;
import com.linkedin.metadata.search.elasticsearch.client.shim.builder.es8.Es8SemanticIndexSettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.v8.CustomQuery;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.v8.Es8BulkListener;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.v8.LegacyRangeQueryNormalizer;
import com.linkedin.metadata.search.elasticsearch.update.BulkProcessorCompletionTracker;
import com.linkedin.metadata.search.elasticsearch.update.V3BulkWriteAccounting;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import com.linkedin.metadata.utils.elasticsearch.responses.RawResponse;
import com.linkedin.metadata.utils.elasticsearch.shim.EmbeddingBatch;
import com.linkedin.metadata.utils.elasticsearch.shim.KnnSearchRequest;
import com.linkedin.metadata.utils.elasticsearch.shim.KnnSearchResponse;
import com.linkedin.metadata.utils.elasticsearch.shim.SemanticIndexSpec;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.json.JsonValue;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.net.ssl.SSLContext;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHost;
import org.apache.http.HttpStatus;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.config.RegistryBuilder;
import org.apache.http.conn.ssl.DefaultHostnameVerifier;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.conn.util.PublicSuffixMatcherLoader;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.nio.client.HttpAsyncClientBuilder;
import org.apache.http.impl.nio.reactor.DefaultConnectingIOReactor;
import org.apache.http.impl.nio.reactor.IOReactorConfig;
import org.apache.http.nio.conn.NoopIOSessionStrategy;
import org.apache.http.nio.conn.SchemeIOSessionStrategy;
import org.apache.http.nio.conn.ssl.SSLIOSessionStrategy;
import org.apache.http.nio.reactor.IOReactorException;
import org.apache.http.nio.reactor.IOReactorExceptionHandler;
import org.apache.http.ssl.SSLContexts;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.OriginalIndices;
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
import org.opensearch.action.bulk.BulkItemResponse;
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
import org.opensearch.action.search.DeletePitInfo;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.DeletePitResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.action.update.UpdateRequest;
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
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.BulkByScrollTask;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.index.reindex.ReindexRequest;
import org.opensearch.index.reindex.UpdateByQueryRequest;
import org.opensearch.search.SearchException;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.rescore.RescorerBuilder;
import org.opensearch.search.slice.SliceBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.suggest.SuggestBuilder;
import org.opensearch.search.suggest.SuggestionBuilder;

/**
 * Implementation of SearchClientShim using the Elasticsearch 8.x/9.x Java Client. This
 * implementation supports: - Elasticsearch 8.x clusters - Elasticsearch 9.x clusters Note: despite
 * requests allowing request options to be passed in per request, the new ES client does not support
 * this, since we always use the default this is likely not a concern, but something to keep in mind
 */
@Slf4j
public class Es8SearchClientShim extends AbstractBulkProcessorShim<BulkIngester<?>>
    implements ElasticSearchClientShim<ElasticsearchClient> {

  /**
   * ES8+ silently strips {@code doc_values: false} from {@code search_as_you_type} fields on
   * round-trip. Including it in the authored mapping creates a permanent diff against what the
   * cluster returns and triggers a reindex on every system update cycle, so we omit it here.
   */
  public static final Map<String, String> PARTIAL_NGRAM_CONFIG =
      ImmutableMap.of(
          "type", "search_as_you_type",
          "max_shingle_size", "4");

  /**
   * ES8 injects {@code type: custom} on custom analyzers when settings are persisted, but authored
   * V2 index settings omit {@code type} on analyzer definitions.
   */
  public static final String INJECTED_CUSTOM_ANALYZER_TYPE = "custom";

  @Getter private final ShimConfiguration shimConfiguration;
  private final SearchEngineType engineType;
  private final ElasticsearchClient readClient;
  private final ElasticsearchClient writeClient;
  private final ObjectMapper objectMapper;
  private final JacksonJsonpMapper jacksonJsonpMapper;

  /** Set while the clients are built; kept so pool stats can be exported as gauges. */
  @Nullable private final WaitTrackingConnectionManager readConnectionManager;

  @Nullable private final WaitTrackingConnectionManager writeConnectionManager;

  private record ClientWithPool(
      ElasticsearchClient client, @Nullable WaitTrackingConnectionManager connectionManager) {}

  static {
    try {
      Field deserializerField = LazyDeserializer.class.getDeclaredField("deserializer");
      deserializerField.setAccessible(true);
      LazyDeserializer<Query> lazyDeserializer = (LazyDeserializer<Query>) Query._DESERIALIZER;
      deserializerField.set(lazyDeserializer, CustomQuery._DESERIALIZER);
    } catch (NoSuchFieldException | IllegalAccessException e) {
      throw new RuntimeException(e);
    }
  }

  public Es8SearchClientShim(@Nonnull ShimConfiguration config, ObjectMapper objectMapper)
      throws IOException {
    this.shimConfiguration = config;
    this.engineType = config.getEngineType();

    ShimConfiguration.ReadPoolSettings readPool = config.getReadPoolSettings();
    int writeMaxConnections = ShimConfiguration.maxConnectionsPerRoute(config.getThreadCount());
    ClientWithPool write =
        createEs8Client(
            config,
            config.getThreadCount(),
            writeMaxConnections,
            config.getConnectionRequestTimeout(),
            config.getSocketTimeout(),
            readPool == null
                ? SearchConnectionPoolMetrics.POOL_SHARED
                : SearchConnectionPoolMetrics.POOL_WRITE);
    this.writeClient = write.client();
    this.writeConnectionManager = write.connectionManager();

    if (readPool != null) {
      ClientWithPool read;
      try {
        read =
            createEs8Client(
                config,
                readPool.threadCount(),
                readPool.maxConnections(),
                readPool.connectionRequestTimeout(),
                readPool.socketTimeout(),
                SearchConnectionPoolMetrics.POOL_READ);
      } catch (Throwable t) {
        try {
          this.writeClient.shutdown();
        } catch (Throwable closeEx) {
          t.addSuppressed(closeEx);
        }
        throw t;
      }
      this.readClient = read.client();
      this.readConnectionManager = read.connectionManager();
    } else {
      this.readClient = this.writeClient;
      this.readConnectionManager = null;
    }

    this.objectMapper = objectMapper;
    this.jacksonJsonpMapper = new JacksonJsonpMapper(objectMapper);

    log.info("Created ElasticSearch 8.x shim for engine type: {}", engineType);
  }

  /** Package-private constructor for testing; injects a pre-built client. */
  Es8SearchClientShim(ElasticsearchClient client, ObjectMapper objectMapper) {
    this(client, client, objectMapper);
  }

  /** Package-private constructor for testing read/write pool routing. */
  Es8SearchClientShim(
      ElasticsearchClient readClient, ElasticsearchClient writeClient, ObjectMapper objectMapper) {
    this.shimConfiguration = null;
    this.engineType = SearchEngineType.ELASTICSEARCH_8;
    this.readClient = readClient;
    this.writeClient = writeClient;
    this.readConnectionManager = null;
    this.writeConnectionManager = null;
    this.objectMapper = objectMapper;
    this.jacksonJsonpMapper = new JacksonJsonpMapper(objectMapper);
  }

  /** Package-private factory for tests; avoids spinning up a real ES connection. */
  static Es8SearchClientShim forTest(ElasticsearchClient client) {
    return new Es8SearchClientShim(client, new ObjectMapper());
  }

  /** Package-private factory for tests that verify read/write pool routing. */
  static Es8SearchClientShim forTest(
      ElasticsearchClient readClient, ElasticsearchClient writeClient) {
    return new Es8SearchClientShim(readClient, writeClient, new ObjectMapper());
  }

  @Nullable
  WaitTrackingConnectionManager getReadConnectionManager() {
    return readConnectionManager;
  }

  @Nullable
  WaitTrackingConnectionManager getWriteConnectionManager() {
    return writeConnectionManager;
  }

  boolean hasSeparateReadPool() {
    return readClient != writeClient;
  }

  private ClientWithPool createEs8Client(
      ShimConfiguration config,
      int threadCount,
      int maxConnections,
      int connectionRequestTimeout,
      int socketTimeout,
      String poolName)
      throws IOException {
    RestClientBuilder builder =
        createRestClientBuilder(config, connectionRequestTimeout, socketTimeout);
    final AtomicReference<WaitTrackingConnectionManager> managerRef = new AtomicReference<>();

    // Configure HTTP client
    builder.setHttpClientConfigCallback(
        httpAsyncClientBuilder -> {
          // SSL configuration
          if (config.isUseSSL()) {
            try {
              SSLContext sslContext =
                  config.getSSLContext() != null
                      ? config.getSSLContext() // custom certs
                      : SSLContexts.createDefault(); // fallback to JVM default
              httpAsyncClientBuilder
                  .setSSLContext(sslContext)
                  .setSSLHostnameVerifier(NoopHostnameVerifier.INSTANCE);
            } catch (Exception e) {
              throw new RuntimeException("Failed to configure SSL", e);
            }
          }

          // Connection manager configuration
          try {
            WaitTrackingConnectionManager cm =
                createConnectionManager(
                    config, threadCount, maxConnections, socketTimeout, poolName);
            managerRef.set(cm);
            httpAsyncClientBuilder.setConnectionManager(cm);
          } catch (IOReactorException e) {
            throw new IllegalStateException(
                "Unable to start ElasticSearch client. Please verify connection configuration.");
          }

          // IO Reactor configuration
          log.info(
              "Configuring Elasticsearch '{}' client with threadCount: {}", poolName, threadCount);
          httpAsyncClientBuilder.setDefaultIOReactorConfig(
              IOReactorConfig.custom().setIoThreadCount(threadCount).build());

          // Authentication
          configureAuthentication(httpAsyncClientBuilder, config);
          SearchHttpProxyConfigurator.apply(httpAsyncClientBuilder, config);

          return httpAsyncClientBuilder;
        });

    RestClientTransport restClientTransport =
        new RestClientTransport(builder.build(), new JacksonJsonpMapper());

    return new ClientWithPool(new ElasticsearchClient(restClientTransport), managerRef.get());
  }

  private RestClientBuilder createRestClientBuilder(
      ShimConfiguration config, int connectionRequestTimeout, int socketTimeout) {
    String scheme = config.isUseSSL() ? "https" : "http";
    HttpHost host = new HttpHost(config.getHost(), config.getPort(), scheme);

    RestClientBuilder builder = RestClient.builder(host);

    if (!StringUtils.isEmpty(config.getPathPrefix())) {
      builder.setPathPrefix(config.getPathPrefix());
    }

    builder.setRequestConfigCallback(
        requestConfigBuilder ->
            requestConfigBuilder
                .setConnectionRequestTimeout(connectionRequestTimeout)
                .setSocketTimeout(socketTimeout));

    return builder;
  }

  /**
   * Create connection manager with proper thread count and connection pool configuration. This
   * ensures optimal performance by matching connection pool size to thread count.
   */
  private WaitTrackingConnectionManager createConnectionManager(
      ShimConfiguration config,
      int threadCount,
      int maxConnections,
      int socketTimeout,
      String poolName)
      throws IOReactorException {
    SSLContext sslContext =
        config.getSSLContext() != null
            ? config.getSSLContext() // custom certs
            : SSLContexts.createDefault(); // fallback to JVM default
    javax.net.ssl.HostnameVerifier hostnameVerifier =
        new DefaultHostnameVerifier(PublicSuffixMatcherLoader.getDefault());
    SchemeIOSessionStrategy sslStrategy =
        new SSLIOSessionStrategy(sslContext, null, null, hostnameVerifier);

    log.info(
        "Creating IOReactorConfig for '{}' pool with threadCount: {}, socketTimeout: {}ms",
        poolName,
        threadCount,
        socketTimeout);
    IOReactorConfig ioReactorConfig =
        IOReactorConfig.custom().setIoThreadCount(threadCount).setSoTimeout(socketTimeout).build();
    DefaultConnectingIOReactor ioReactor = new DefaultConnectingIOReactor(ioReactorConfig);
    IOReactorExceptionHandler ioReactorExceptionHandler =
        new IOReactorExceptionHandler() {
          @Override
          public boolean handle(java.io.IOException ex) {
            log.error("IO Exception caught during ElasticSearch connection.", ex);
            return true;
          }

          @Override
          public boolean handle(RuntimeException ex) {
            log.error("Runtime Exception caught during ElasticSearch connection.", ex);
            return true;
          }
        };
    ioReactor.setExceptionHandler(ioReactorExceptionHandler);

    WaitTrackingConnectionManager connectionManager =
        new WaitTrackingConnectionManager(
            ioReactor,
            RegistryBuilder.<SchemeIOSessionStrategy>create()
                .register("http", NoopIOSessionStrategy.INSTANCE)
                .register("https", sslStrategy)
                .build());

    connectionManager.setMaxTotal(maxConnections);
    connectionManager.setDefaultMaxPerRoute(maxConnections);

    log.info(
        "Configured '{}' connection pool: maxTotal={}, maxPerRoute={} (threadCount={})",
        poolName,
        maxConnections,
        maxConnections,
        threadCount);

    return connectionManager;
  }

  private void configureAuthentication(
      HttpAsyncClientBuilder httpAsyncClientBuilder, ShimConfiguration config) {
    boolean clusterAuth = config.getUsername() != null && config.getPassword() != null;
    if (clusterAuth || SearchHttpProxyConfigurator.hasProxyCredentials(config)) {
      final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
      if (clusterAuth) {
        credentialsProvider.setCredentials(
            AuthScope.ANY,
            new UsernamePasswordCredentials(config.getUsername(), config.getPassword()));
      }
      SearchHttpProxyConfigurator.addProxyCredentials(credentialsProvider, config);
      httpAsyncClientBuilder.setDefaultCredentialsProvider(credentialsProvider);
    }

    // AWS IAM authentication
    if (config.isUseAwsIamAuth()) {
      if (config.getRegion() == null) {
        throw new IllegalArgumentException("Region must not be null when AWS IAM auth is enabled");
      }
      // TODO: Implement AWS IAM auth interceptor for ElasticSearch
      log.warn("AWS IAM authentication not yet implemented for ElasticSearch 8.x shim");
    }
  }

  // Core search operations

  /**
   * This only maps a subset of fields intentionally as some are more complicated to map across and
   * we don't actually use them
   */
  @Nonnull
  @Override
  public SearchResponse search(
      @Nonnull OperationFingerprint opContext,
      @Nonnull SearchRequest searchRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    SearchSourceBuilder searchSourceBuilder = searchRequest.source();
    Map<String, Aggregation> aggregationMap =
        convertAggregations(searchSourceBuilder.aggregations());
    List<SortOptions> sortOptions = convertSorts(searchSourceBuilder.sorts());
    SlicedScroll slicedScroll = convertSlice(searchSourceBuilder.slice());
    Highlight highlight = convertHighlights(searchSourceBuilder.highlighter());
    PointInTimeReference pointInTimeReference =
        convertPIT(searchSourceBuilder.pointInTimeBuilder());
    List<Rescore> rescores =
        Optional.ofNullable(searchSourceBuilder.rescores()).stream()
            .flatMap(List::stream)
            .map(this::convertRescore)
            .collect(Collectors.toList());
    Suggester suggester = convertSuggestions(searchSourceBuilder.suggest());
    SourceConfig sourceConfig = convertFetchSource(searchSourceBuilder.fetchSource());
    Double minScore =
        searchSourceBuilder.minScore() != null
            ? searchSourceBuilder.minScore().doubleValue()
            : null;
    co.elastic.clients.elasticsearch.core.SearchRequest.Builder esSearchRequest =
        new co.elastic.clients.elasticsearch.core.SearchRequest.Builder()
            .index(Arrays.asList(searchRequest.indices()))
            .aggregations(aggregationMap)
            .allowPartialSearchResults(searchRequest.allowPartialSearchResults())
            .explain(searchSourceBuilder.explain())
            // query_then_fetch is the engine default, so only DFS needs sending
            .searchType(
                searchRequest.searchType()
                        == org.opensearch.action.search.SearchType.DFS_QUERY_THEN_FETCH
                    ? SearchType.DfsQueryThenFetch
                    : null)
            .from(Math.max(searchSourceBuilder.from(), 0))
            .timeout(
                searchSourceBuilder.timeout() == null
                    ? null
                    : searchSourceBuilder.timeout().getStringRep())
            .version(searchSourceBuilder.version())
            .slice(slicedScroll)
            .scroll(
                searchRequest.scroll() == null
                    ? null
                    : new Time.Builder()
                        .time(searchRequest.scroll().keepAlive().getStringRep())
                        .build())
            // An unset size (-1) means the engine default, as on OpenSearch; sending 0 would
            // return no hits to callers that never set one.
            .size(searchSourceBuilder.size() < 0 ? null : searchSourceBuilder.size())
            .highlight(highlight)
            .trackTotalHits(
                searchSourceBuilder.trackTotalHitsUpTo() == null
                    ? null
                    : new TrackHits.Builder()
                        .enabled(searchSourceBuilder.trackTotalHitsUpTo() > 0)
                        .build())
            .batchedReduceSize((long) searchRequest.getBatchedReduceSize())
            .ccsMinimizeRoundtrips(
                searchRequest.isCcsMinimizeRoundtrips() && pointInTimeReference == null)
            .maxConcurrentShardRequests((long) searchRequest.getMaxConcurrentShardRequests())
            .minScore(minScore)
            .pit(pointInTimeReference)
            .postFilter(convertQuery(searchSourceBuilder.postFilter()))
            .preFilterShardSize(
                searchRequest.getPreFilterShardSize() == null
                    ? null
                    : searchRequest.getPreFilterShardSize().longValue())
            .preference(searchRequest.preference())
            .profile(searchSourceBuilder.profile())
            .query(convertQuery(searchSourceBuilder.query()))
            .requestCache(searchRequest.requestCache())
            .routing(searchRequest.routing())
            .seqNoPrimaryTerm(searchSourceBuilder.seqNoAndPrimaryTerm())
            .terminateAfter((long) searchSourceBuilder.terminateAfter())
            .trackScores(searchSourceBuilder.trackScores())
            .suggest(suggester)
            .source(sourceConfig);
    if (searchSourceBuilder.searchAfter() != null && searchSourceBuilder.searchAfter().length > 0) {
      esSearchRequest.searchAfter(
          Arrays.stream(searchSourceBuilder.searchAfter())
              .map(value -> value == null ? FieldValue.NULL : FieldValue.of(value))
              .collect(Collectors.toList()));
    }
    // Not valid alongside a point-in-time search on ES 8/9, so only forwarded without one.
    if (pointInTimeReference == null && searchRequest.indicesOptions() != null) {
      IndicesOptions indicesOptions = searchRequest.indicesOptions();
      esSearchRequest
          .allowNoIndices(indicesOptions.allowNoIndices())
          .ignoreUnavailable(indicesOptions.ignoreUnavailable())
          .expandWildcards(expandWildcards(indicesOptions));
    }
    if (sortOptions != null && !sortOptions.isEmpty()) {
      esSearchRequest.sort(sortOptions);
    }
    if (!rescores.isEmpty()) {
      esSearchRequest.rescore(rescores);
    }
    if (searchSourceBuilder.stats() != null && !searchSourceBuilder.stats().isEmpty()) {
      esSearchRequest.stats(searchSourceBuilder.stats());
    }
    if (searchSourceBuilder.scriptFields() != null
        && !searchSourceBuilder.scriptFields().isEmpty()) {
      esSearchRequest.scriptFields(
          searchSourceBuilder.scriptFields().stream()
              .collect(
                  Collectors.toMap(
                      SearchSourceBuilder.ScriptField::fieldName,
                      scriptField ->
                          new ScriptField.Builder()
                              .script(convertScript(scriptField.script()))
                              .ignoreFailure(scriptField.ignoreFailure())
                              .build())));
    }

    co.elastic.clients.elasticsearch.core.SearchResponse<JsonNode> esSearchResponse =
        withTransportOptions(readClient, options).search(esSearchRequest.build(), JsonNode.class);
    String json = JsonpUtils.toJsonString(esSearchResponse, jacksonJsonpMapper);
    return SearchResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(X_CONTENT_REGISTRY, LoggingDeprecationHandler.INSTANCE, json));
  }

  @Nonnull
  private Map<String, Aggregation> convertAggregations(
      @Nullable AggregatorFactories.Builder aggregations) throws JsonProcessingException {
    if (aggregations == null) {
      return Collections.emptyMap();
    }
    JsonNode mappings = objectMapper.readTree(normalizeQueryJson(aggregations.toString()));
    return mappings.properties().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry ->
                    Aggregation.of(
                        prop -> {
                          try {
                            return prop.withJson(
                                jacksonJsonpMapper
                                    .jsonProvider()
                                    .createParser(
                                        new StringReader(
                                            objectMapper.writeValueAsString(entry.getValue()))),
                                jacksonJsonpMapper);
                          } catch (JsonProcessingException e) {
                            throw new RuntimeException(e);
                          }
                        })));
  }

  @Nullable
  private List<SortOptions> convertSorts(List<SortBuilder<?>> sorts) {
    return sorts == null
        ? Collections.emptyList()
        : sorts.stream().map(this::convertSort).collect(Collectors.toList());
  }

  @Nullable
  private SlicedScroll convertSlice(@Nullable SliceBuilder sliceBuilder) {
    if (sliceBuilder == null) {
      return null;
    }
    SlicedScroll.Builder builder =
        new SlicedScroll.Builder()
            .id(String.valueOf(sliceBuilder.getId()))
            .max(sliceBuilder.getMax());
    // ElasticSearch doesn't allow slicing on _id
    if (!"_id".equals(sliceBuilder.getField())) {
      builder.field(sliceBuilder.getField());
    }
    return builder.build();
  }

  @Nullable
  private Highlight convertHighlights(@Nullable HighlightBuilder highlightBuilder) {
    // TODO: Fields should only be set if not empty
    if (highlightBuilder == null) {
      return null;
    }
    Highlight.Builder highlight = new Highlight.Builder();
    if (highlightBuilder.fields() != null && !highlightBuilder.fields().isEmpty()) {
      highlight.fields(
          highlightBuilder.fields().stream()
              .collect(
                  Collectors.toMap(
                      HighlightBuilder.Field::name,
                      field -> {
                        HighlightField.Builder fieldBuilder = new HighlightField.Builder();
                        fieldBuilder
                            .numberOfFragments(field.numOfFragments())
                            .numberOfFragments(field.numOfFragments())
                            .noMatchSize(field.noMatchSize())
                            .requireFieldMatch(field.requireFieldMatch())
                            .fragmentSize(field.fragmentSize())
                            .highlightFilter(field.highlightFilter());
                        if (field.preTags() != null) {
                          fieldBuilder.preTags(Arrays.asList(field.preTags()));
                        }
                        if (field.postTags() != null) {
                          fieldBuilder.postTags(Arrays.asList(field.postTags()));
                        }
                        return fieldBuilder.build();
                      })));
    }
    highlight
        .numberOfFragments(highlightBuilder.numOfFragments())
        .requireFieldMatch(highlightBuilder.requireFieldMatch())
        .fragmentSize(highlightBuilder.fragmentSize())
        .highlightFilter(highlightBuilder.highlightFilter())
        .encoder(
            HighlighterEncoder._DESERIALIZER.parse(
                Optional.ofNullable(highlightBuilder.encoder()).orElse("default")));
    if (highlightBuilder.preTags() != null) {
      highlight.preTags(Arrays.asList(highlightBuilder.preTags()));
    }
    if (highlightBuilder.postTags() != null) {
      highlight.postTags(Arrays.asList(highlightBuilder.postTags()));
    }
    return highlight.build();
  }

  @Nullable
  private PointInTimeReference convertPIT(PointInTimeBuilder pit) {
    return pit == null
        ? null
        : new PointInTimeReference.Builder()
            .id(pit.getId())
            .keepAlive(new Time.Builder().time(pit.getKeepAlive().getStringRep()).build())
            .build();
  }

  @Nullable
  private Suggester convertSuggestions(@Nullable SuggestBuilder suggestBuilder) {
    return suggestBuilder == null
        ? null
        : new Suggester.Builder()
            .text(suggestBuilder.getGlobalText())
            .suggesters(
                suggestBuilder.getSuggestions().entrySet().stream()
                    .collect(
                        Collectors.toMap(
                            Map.Entry::getKey, entry -> convertSuggestion(entry.getValue()))))
            .build();
  }

  @Nullable
  private SourceConfig convertFetchSource(@Nullable FetchSourceContext fetchSourceContext) {
    if (fetchSourceContext == null) {
      return null;
    }
    SourceConfig.Builder sourceConfig = new SourceConfig.Builder();
    String[] includes = ArrayUtils.nullToEmpty(fetchSourceContext.includes());
    String[] excludes = ArrayUtils.nullToEmpty(fetchSourceContext.excludes());
    if (includes.length > 0 || excludes.length > 0) {
      sourceConfig.filter(
          new SourceFilter.Builder()
              .includes(Arrays.asList(includes))
              .excludes(Arrays.asList(excludes))
              .build());
    } else {
      sourceConfig.fetch(fetchSourceContext.fetchSource());
    }
    return sourceConfig.build();
  }

  @Nonnull
  @Override
  public SearchResponse scroll(
      @Nonnull OperationFingerprint opContext,
      @Nonnull SearchScrollRequest searchScrollRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    throw new UnsupportedOperationException("Scroll is unused, not implemented for ES8 Shim.");
  }

  @Nonnull
  @Override
  public ClearScrollResponse clearScroll(
      @Nonnull OperationFingerprint opContext,
      @Nonnull ClearScrollRequest clearScrollRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    throw new UnsupportedOperationException("Scroll is unused, not implemented for ES8 Shim.");
  }

  @Nonnull
  @Override
  public CountResponse count(
      @Nonnull OperationFingerprint opContext,
      @Nonnull CountRequest countRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.core.CountRequest esCountRequest =
        new co.elastic.clients.elasticsearch.core.CountRequest.Builder()
            .index(Arrays.asList(countRequest.indices()))
            .query(convertQuery(countRequest.query()))
            .build();
    co.elastic.clients.elasticsearch.core.CountResponse esCountResponse =
        readClient.count(esCountRequest);
    ShardStatistics esShardStats = esCountResponse.shards();
    ShardSearchFailure[] shardFailures = convertShardFailures(esShardStats);

    return new CountResponse(
        esCountResponse.count(),
        false,
        new CountResponse.ShardStats(
            esShardStats.successful().intValue(),
            esShardStats.total().intValue(),
            Optional.ofNullable(esShardStats.skipped()).orElse(0).intValue(),
            shardFailures));
  }

  private ShardSearchFailure[] convertShardFailures(ShardStatistics esShardStats) {
    ShardSearchFailure[] shardFailures = new ShardSearchFailure[0];
    if (esShardStats == null) {
      return shardFailures;
    }
    try {
      // Try to map failures, but if we can't then at minimum log
      shardFailures =
          esShardStats.failures().stream()
              .map(
                  shardSearchFailure ->
                      new ShardSearchFailure(
                          new SearchException(
                              new SearchShardTarget(
                                  shardSearchFailure.node(),
                                  new ShardId(
                                      new Index(
                                          Optional.ofNullable(shardSearchFailure.index())
                                              .orElse(""),
                                          Optional.ofNullable(shardSearchFailure.index())
                                              .orElse("")),
                                      shardSearchFailure.shard()),
                                  null,
                                  OriginalIndices.NONE),
                              shardSearchFailure.reason().reason(),
                              null)))
              .toArray(ShardSearchFailure[]::new);
    } catch (Exception e) {
      log.error("Search failed to execute and could not map failures: {}", esShardStats.failures());
    }
    return shardFailures;
  }

  @Nonnull
  @Override
  public ExplainResponse explain(
      @Nonnull OperationFingerprint opContext,
      @Nonnull ExplainRequest explainRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.core.ExplainRequest esExplainRequest =
        new co.elastic.clients.elasticsearch.core.ExplainRequest.Builder()
            .id(explainRequest.id())
            .query(convertQuery(explainRequest.query()))
            .index(explainRequest.index())
            .routing(explainRequest.routing())
            .build();
    co.elastic.clients.elasticsearch.core.ExplainResponse<JsonNode> esExplainResponse =
        withTransportOptions(readClient, options).explain(esExplainRequest, JsonNode.class);
    String json = JsonpUtils.toJsonString(esExplainResponse, jacksonJsonpMapper);
    return ExplainResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(X_CONTENT_REGISTRY, LoggingDeprecationHandler.INSTANCE, json),
        esExplainResponse.matched());
  }

  // Document operations
  @Nonnull
  @Override
  public GetResponse getDocument(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetRequest getRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.core.GetRequest esGetRequest =
        new co.elastic.clients.elasticsearch.core.GetRequest.Builder()
            .id(getRequest.id())
            .index(getRequest.index())
            .build();
    co.elastic.clients.elasticsearch.core.GetResponse<JsonNode> esGetResponse =
        withTransportOptions(writeClient, options).get(esGetRequest, JsonNode.class);
    String json = JsonpUtils.toJsonString(esGetResponse, jacksonJsonpMapper);
    return GetResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(X_CONTENT_REGISTRY, LoggingDeprecationHandler.INSTANCE, json));
  }

  @Nonnull
  @Override
  public IndexResponse indexDocument(
      @Nonnull OperationFingerprint opContext,
      @Nonnull IndexRequest indexRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.core.IndexRequest<JsonNode> esIndexRequest =
        new co.elastic.clients.elasticsearch.core.IndexRequest.Builder<JsonNode>()
            .index(indexRequest.index())
            .document(
                objectMapper.readTree(
                    XContentHelper.convertToJson(indexRequest.source(), true, XContentType.JSON)))
            .id(indexRequest.id())
            .build();
    co.elastic.clients.elasticsearch.core.IndexResponse indexResponse =
        withTransportOptions(writeClient, options).index(esIndexRequest);
    String json = JsonpUtils.toJsonString(indexResponse, jacksonJsonpMapper);
    return IndexResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(X_CONTENT_REGISTRY, LoggingDeprecationHandler.INSTANCE, json));
  }

  @Nonnull
  @Override
  public DeleteResponse deleteDocument(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteRequest deleteRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.core.DeleteRequest esDeleteRequest =
        new co.elastic.clients.elasticsearch.core.DeleteRequest.Builder()
            .id(deleteRequest.id())
            .routing(deleteRequest.routing())
            .ifPrimaryTerm(deleteRequest.ifPrimaryTerm())
            .index(deleteRequest.index())
            .ifSeqNo(deleteRequest.ifSeqNo())
            .version(deleteRequest.version())
            .build();
    co.elastic.clients.elasticsearch.core.DeleteResponse esDeleteResponse =
        withTransportOptions(writeClient, options).delete(esDeleteRequest);
    String json = JsonpUtils.toJsonString(esDeleteResponse, jacksonJsonpMapper);
    return DeleteResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(X_CONTENT_REGISTRY, LoggingDeprecationHandler.INSTANCE, json));
  }

  @Nonnull
  @Override
  public BulkByScrollResponse deleteByQuery(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteByQueryRequest deleteByQueryRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.core.DeleteByQueryRequest esDeleteByQueryRequest =
        convertDeleteByQueryRequest(deleteByQueryRequest, true);
    DeleteByQueryResponse esDeleteByQueryResponse =
        withTransportOptions(writeClient, options).deleteByQuery(esDeleteByQueryRequest);
    BulkByScrollTask.Status status =
        new BulkByScrollTask.Status(
            esDeleteByQueryResponse.sliceId(),
            Optional.ofNullable(esDeleteByQueryResponse.total()).orElse(0L),
            0L,
            0L,
            Optional.ofNullable(esDeleteByQueryResponse.deleted()).orElse(0L),
            Optional.ofNullable(esDeleteByQueryResponse.batches()).orElse(0L).intValue(),
            Optional.ofNullable(esDeleteByQueryResponse.versionConflicts()).orElse(0L),
            Optional.ofNullable(esDeleteByQueryResponse.noops()).orElse(0L),
            Optional.ofNullable(esDeleteByQueryResponse.retries()).map(Retries::bulk).orElse(0L),
            Optional.ofNullable(esDeleteByQueryResponse.retries()).map(Retries::search).orElse(0L),
            new TimeValue(
                Optional.ofNullable(esDeleteByQueryResponse.throttledMillis()).orElse(0L),
                TimeUnit.MILLISECONDS),
            Optional.ofNullable(esDeleteByQueryResponse.requestsPerSecond()).orElse(0f),
            null,
            new TimeValue(
                Optional.ofNullable(esDeleteByQueryResponse.throttledUntilMillis()).orElse(0L),
                TimeUnit.MILLISECONDS));
    List<BulkItemResponse.Failure> bulkFailures =
        esDeleteByQueryResponse.failures().stream()
            .map(
                failure ->
                    new BulkItemResponse.Failure(
                        failure.index(), failure.id(), new Exception(failure.cause().reason())))
            .collect(Collectors.toList());
    return new BulkByScrollResponse(
        new TimeValue(
            Optional.ofNullable(esDeleteByQueryResponse.took()).orElse(0L), TimeUnit.MILLISECONDS),
        status,
        bulkFailures,
        Collections.emptyList(),
        Optional.ofNullable(esDeleteByQueryResponse.timedOut()).orElse(false));
  }

  @Nonnull
  @Override
  public CreatePitResponse createPit(
      @Nonnull OperationFingerprint opContext,
      @Nonnull CreatePitRequest createPitRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    OpenPointInTimeRequest esCreatePitRequest =
        new OpenPointInTimeRequest.Builder()
            .index(
                createPitRequest.indices() == null
                    ? Collections.emptyList()
                    : Arrays.asList(createPitRequest.indices()))
            .keepAlive(
                createPitRequest.getKeepAlive() == null
                    ? null
                    : new Time.Builder()
                        .time(createPitRequest.getKeepAlive().getStringRep())
                        .build())
            .routing(createPitRequest.getRouting())
            .preference(createPitRequest.getPreference())
            .build();

    // We disable required non null checks because ES-Java introduced a backwards incompatible
    // client side change
    OpenPointInTimeResponse esCreatePitResponse =
        withTransportOptions(readClient, options).openPointInTime(esCreatePitRequest);
    ShardStatistics esShardStats = esCreatePitResponse.shards();
    ShardSearchFailure[] searchFailures = convertShardFailures(esShardStats);
    return new CreatePitResponse(
        esCreatePitResponse.id(),
        System.currentTimeMillis(),
        esShardStats.total().intValue(),
        esShardStats.successful().intValue(),
        Optional.ofNullable(esShardStats.skipped()).map(Number::intValue).orElse(0),
        esShardStats.failed().intValue(),
        searchFailures);
  }

  @Nonnull
  @Override
  public DeletePitResponse deletePit(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeletePitRequest deletePitRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    List<String> pitIds = deletePitRequest.getPitIds();
    List<DeletePitInfo> deletePitInfos = new ArrayList<>();
    for (String pitId : pitIds) {
      ClosePointInTimeRequest esDeletePitRequest =
          new ClosePointInTimeRequest.Builder().id(pitId).build();

      ClosePointInTimeResponse esDeletePitResponse =
          withTransportOptions(readClient, options).closePointInTime(esDeletePitRequest);
      DeletePitInfo deletePitInfo = new DeletePitInfo(esDeletePitResponse.succeeded(), pitId);
      deletePitInfos.add(deletePitInfo);
    }

    return new DeletePitResponse(deletePitInfos);
  }

  private co.elastic.clients.elasticsearch.core.DeleteByQueryRequest convertDeleteByQueryRequest(
      DeleteByQueryRequest deleteByQueryRequest, boolean synchronous) throws IOException {
    // Forward conflicts, slices and the throttle as the OpenSearch client does. The request's
    // defaults (abort on conflict, one slice, no throttle) match the engine's, so callers that
    // set none of them send the same request as before.
    final co.elastic.clients.elasticsearch.core.DeleteByQueryRequest.Builder builder =
        new co.elastic.clients.elasticsearch.core.DeleteByQueryRequest.Builder()
            .query(convertQuery(deleteByQueryRequest.getSearchRequest().source().query()))
            .index(Arrays.asList(deleteByQueryRequest.indices()))
            .timeout(
                new Time.Builder().time(deleteByQueryRequest.getTimeout().getStringRep()).build())
            .refresh(deleteByQueryRequest.isRefresh())
            .scrollSize((long) deleteByQueryRequest.getBatchSize())
            .conflicts(convertConflicts(deleteByQueryRequest.isAbortOnVersionConflict()))
            .slices(convertSlices(deleteByQueryRequest.getSlices()))
            .waitForCompletion(synchronous);
    if (Float.isFinite(deleteByQueryRequest.getRequestsPerSecond())) {
      builder.requestsPerSecond(deleteByQueryRequest.getRequestsPerSecond());
    }
    return builder.build();
  }

  private static Conflicts convertConflicts(boolean abortOnVersionConflict) {
    return abortOnVersionConflict ? Conflicts.Abort : Conflicts.Proceed;
  }

  private static Slices convertSlices(int slices) {
    return slices == AbstractBulkByScrollRequest.AUTO_SLICES
        ? new Slices.Builder().computed(SlicesCalculation.Auto).build()
        : new Slices.Builder().value(slices).build();
  }

  // Index management operations
  @Nonnull
  @Override
  public CreateIndexResponse createIndex(
      @Nonnull OperationFingerprint opContext,
      @Nonnull CreateIndexRequest createIndexRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.indices.CreateIndexRequest.Builder esCreateIndex =
        new co.elastic.clients.elasticsearch.indices.CreateIndexRequest.Builder()
            .index(createIndexRequest.index())
            .mappings(
                createIndexRequest.mappings() != null
                    ? convertTypeMapping(createIndexRequest.mappings())
                    : null)
            .settings(
                createIndexRequest.settings() != null
                        && !Settings.EMPTY.equals(createIndexRequest.settings())
                    ? convertIndexSettings(createIndexRequest.settings())
                    : null);
    if (createIndexRequest.aliases() != null && !createIndexRequest.aliases().isEmpty()) {
      Map<String, co.elastic.clients.elasticsearch.indices.Alias> aliases = new LinkedHashMap<>();
      for (org.opensearch.action.admin.indices.alias.Alias alias : createIndexRequest.aliases()) {
        aliases.put(
            alias.name(), co.elastic.clients.elasticsearch.indices.Alias.of(builder -> builder));
      }
      esCreateIndex.aliases(aliases);
    }
    co.elastic.clients.elasticsearch.indices.CreateIndexRequest esCreateIndexRequest =
        esCreateIndex.build();
    co.elastic.clients.elasticsearch.indices.CreateIndexResponse esCreateResponse =
        withTransportOptions(writeClient, options).indices().create(esCreateIndexRequest);
    return new CreateIndexResponse(
        esCreateResponse.acknowledged(),
        esCreateResponse.shardsAcknowledged(),
        esCreateResponse.index());
  }

  @Nonnull
  @Override
  public GetIndexResponse getIndex(
      @Nonnull OperationFingerprint opContext,
      GetIndexRequest getIndexRequest,
      RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.indices.GetIndexRequest.Builder esGetIndex =
        new co.elastic.clients.elasticsearch.indices.GetIndexRequest.Builder()
            .index(Arrays.asList(getIndexRequest.indices()))
            .includeDefaults(getIndexRequest.includeDefaults());
    applyIndexOptions(esGetIndex, getIndexRequest.indicesOptions());
    co.elastic.clients.elasticsearch.indices.GetIndexRequest esGetIndexRequest = esGetIndex.build();
    co.elastic.clients.elasticsearch.indices.GetIndexResponse esGetIndexResponse =
        withTransportOptions(readClient, options).indices().get(esGetIndexRequest);
    Map<String, IndexState> result = esGetIndexResponse.result();
    Set<String> indices = result.keySet();
    return new GetIndexResponse(
        indices.toArray(new String[0]),
        result.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, entry -> convertMappings(entry.getValue().mappings()))),
        result.entrySet().stream()
            .collect(
                Collectors.toMap(Map.Entry::getKey, entry -> convertMetadata(entry.getValue()))),
        result.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, entry -> convertSettings(entry.getValue().settings()))),
        result.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, entry -> convertSettings(entry.getValue().defaults()))),
        result.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    entry ->
                        Optional.ofNullable(entry.getValue().dataStream())
                            .orElse(StringUtils.EMPTY))));
  }

  /**
   * Copies wildcard options from the shared request. The Elasticsearch client otherwise uses its
   * own defaults, and a pattern that matches nothing fails the call.
   */
  private static void applyIndexOptions(
      co.elastic.clients.elasticsearch.indices.GetIndexRequest.Builder builder,
      @Nullable IndicesOptions indicesOptions) {
    if (indicesOptions == null) {
      return;
    }
    builder
        .allowNoIndices(indicesOptions.allowNoIndices())
        .ignoreUnavailable(indicesOptions.ignoreUnavailable())
        .expandWildcards(expandWildcards(indicesOptions));
  }

  private static List<ExpandWildcard> expandWildcards(IndicesOptions indicesOptions) {
    List<ExpandWildcard> wildcards = new ArrayList<>();
    if (indicesOptions.expandWildcardsOpen()) {
      wildcards.add(ExpandWildcard.Open);
    }
    if (indicesOptions.expandWildcardsClosed()) {
      wildcards.add(ExpandWildcard.Closed);
    }
    if (indicesOptions.expandWildcardsHidden()) {
      wildcards.add(ExpandWildcard.Hidden);
    }
    return wildcards.isEmpty() ? List.of(ExpandWildcard.None) : wildcards;
  }

  private List<AliasMetadata> convertMetadata(IndexState state) {
    return state.aliases().entrySet().stream()
        .map(
            entry ->
                AliasMetadata.newAliasMetadataBuilder(entry.getKey())
                    .filter(
                        Optional.ofNullable(entry.getValue().filter())
                            .map(Query::toString)
                            .orElse(null))
                    .indexRouting(entry.getValue().indexRouting())
                    .searchRouting(entry.getValue().searchRouting())
                    .writeIndex(entry.getValue().isWriteIndex())
                    .isHidden(entry.getValue().isHidden())
                    .build())
        .collect(Collectors.toList());
  }

  @Nonnull
  private Settings convertSettings(IndexSettings settings) {
    Settings.Builder builder = Settings.builder();
    if (settings == null) {
      return builder.build();
    }
    String settingsString = JsonpUtils.toJsonString(settings, jacksonJsonpMapper);
    return builder.loadFromSource(settingsString, XContentType.JSON).build();
  }

  @Nonnull
  private MappingMetadata convertMappings(TypeMapping mapping) {
    if (mapping == null) {
      return MappingMetadata.EMPTY_MAPPINGS;
    }
    String mappingAsString = JsonpUtils.toJsonString(mapping, jacksonJsonpMapper);
    try {
      return new MappingMetadata(
          "_doc", objectMapper.readValue(mappingAsString, new TypeReference<>() {}));
    } catch (Exception e) {
      log.warn("Unable to convert mapping, since this is unused continuing: " + mappingAsString);
      return MappingMetadata.EMPTY_MAPPINGS;
    }
  }

  private SortOptions convertSort(SortBuilder<?> sortBuilder) {
    String jsonString = sortBuilder.toString();
    return SortOptions._DESERIALIZER.deserialize(
        jacksonJsonpMapper.jsonProvider().createParser(new StringReader(jsonString)),
        jacksonJsonpMapper);
  }

  @Nonnull
  @Override
  public ResizeResponse cloneIndex(
      @Nonnull OperationFingerprint opContext, ResizeRequest resizeRequest, RequestOptions options)
      throws IOException {
    CloneIndexRequest esCloneIndexRequest =
        new CloneIndexRequest.Builder()
            .index(resizeRequest.getSourceIndex())
            .target(resizeRequest.getTargetIndex())
            .build();
    CloneIndexResponse esCloneIndexResponse =
        withTransportOptions(writeClient, options).indices().clone(esCloneIndexRequest);
    return new ResizeResponse(
        esCloneIndexResponse.acknowledged(),
        esCloneIndexResponse.shardsAcknowledged(),
        esCloneIndexResponse.index());
  }

  @Nonnull
  @Override
  public AcknowledgedResponse deleteIndex(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteIndexRequest deleteIndexRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.indices.DeleteIndexRequest esDeleteIndexRequest =
        new co.elastic.clients.elasticsearch.indices.DeleteIndexRequest.Builder()
            .index(Arrays.asList(deleteIndexRequest.indices()))
            .timeout(
                new Time.Builder()
                    .time(
                        Optional.ofNullable(deleteIndexRequest.timeout())
                            .map(TimeValue::getStringRep)
                            .orElse(null))
                    .build())
            .build();
    DeleteIndexResponse esDeleteIndexResponse =
        withTransportOptions(writeClient, options).indices().delete(esDeleteIndexRequest);
    return new AcknowledgedResponse(esDeleteIndexResponse.acknowledged());
  }

  @Override
  public boolean indexExists(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetIndexRequest getIndexRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.indices.ExistsRequest esIndexRequest =
        new co.elastic.clients.elasticsearch.indices.ExistsRequest.Builder()
            .index(Arrays.asList(getIndexRequest.indices()))
            .build();
    return withTransportOptions(readClient, options).indices().exists(esIndexRequest).value();
  }

  @Nonnull
  @Override
  public AcknowledgedResponse putIndexMapping(
      @Nonnull OperationFingerprint opContext,
      @Nonnull PutMappingRequest putMappingRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    Map<String, Object> body =
        objectMapper.readValue(putMappingRequest.source().utf8ToString(), new TypeReference<>() {});
    Object meta = body.remove("_meta");
    Object nestedProperties = body.get("properties");
    Map<String, Object> fields =
        nestedProperties instanceof Map ? (Map<String, Object>) nestedProperties : body;

    var esPutMappingRequest =
        new co.elastic.clients.elasticsearch.indices.PutMappingRequest.Builder()
            .index(Arrays.asList(putMappingRequest.indices()));
    if (!fields.isEmpty()) {
      esPutMappingRequest.properties(toPropertyMap(fields));
    }
    if (meta instanceof Map) {
      esPutMappingRequest.meta(toMetaMap((Map<String, Object>) meta));
    }
    PutMappingResponse esPutMappingsResponse =
        withTransportOptions(writeClient, options)
            .indices()
            .putMapping(esPutMappingRequest.build());
    return new AcknowledgedResponse(esPutMappingsResponse.acknowledged());
  }

  private Map<String, Property> toPropertyMap(Map<String, Object> fields) {
    return fields.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry ->
                    Property.of(
                        prop -> {
                          try {
                            return prop.withJson(
                                jacksonJsonpMapper
                                    .jsonProvider()
                                    .createParser(
                                        new StringReader(
                                            objectMapper.writeValueAsString(entry.getValue()))),
                                jacksonJsonpMapper);
                          } catch (JsonProcessingException e) {
                            throw new RuntimeException(e);
                          }
                        })));
  }

  private Map<String, JsonData> toMetaMap(Map<String, Object> meta) {
    return meta.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry ->
                    JsonData.of(
                        entry.getValue() != null ? entry.getValue() : JsonValue.NULL,
                        jacksonJsonpMapper)));
  }

  @Nonnull
  @Override
  public GetMappingsResponse getIndexMapping(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetMappingsRequest getMappingsRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    GetMappingRequest esGetMappingRequest =
        new GetMappingRequest.Builder().index(Arrays.asList(getMappingsRequest.indices())).build();
    GetMappingResponse esGetMappingResponse =
        withTransportOptions(readClient, options).indices().getMapping(esGetMappingRequest);
    return new GetMappingsResponse(
        esGetMappingResponse.result().entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, entry -> convertMappings(entry.getValue().mappings()))));
  }

  @Nonnull
  @Override
  public GetSettingsResponse getIndexSettings(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetSettingsRequest getSettingsRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    GetIndicesSettingsRequest esGetSettingRequest =
        new GetIndicesSettingsRequest.Builder()
            .index(Arrays.asList(getSettingsRequest.indices()))
            .name(
                getSettingsRequest.names() != null
                    ? Arrays.asList(getSettingsRequest.names())
                    : null)
            .includeDefaults(getSettingsRequest.includeDefaults())
            .build();
    GetIndicesSettingsResponse esSettingsResponse =
        withTransportOptions(readClient, options).indices().getSettings(esGetSettingRequest);
    return new GetSettingsResponse(
        esSettingsResponse.result().entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, entry -> convertSettings(entry.getValue().settings()))),
        esSettingsResponse.result().entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey, entry -> convertSettings(entry.getValue().defaults()))));
  }

  @Nonnull
  @Override
  public AcknowledgedResponse updateIndexSettings(
      @Nonnull OperationFingerprint opContext,
      @Nonnull UpdateSettingsRequest updateSettingsRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    PutIndicesSettingsRequest esPutSettingsRequest =
        new PutIndicesSettingsRequest.Builder()
            .index(Arrays.asList(updateSettingsRequest.indices()))
            .settings(
                updateSettingsRequest.settings() != null
                        && !Settings.EMPTY.equals(updateSettingsRequest.settings())
                    ? convertIndexSettings(updateSettingsRequest.settings())
                    : null)
            .build();
    PutIndicesSettingsResponse esUpdatedSettingsResponse =
        withTransportOptions(writeClient, options).indices().putSettings(esPutSettingsRequest);
    return new AcknowledgedResponse(esUpdatedSettingsResponse.acknowledged());
  }

  @Nonnull
  @Override
  public RefreshResponse refreshIndex(
      @Nonnull OperationFingerprint opContext,
      @Nonnull RefreshRequest refreshRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.indices.RefreshRequest esRefreshRequest =
        new co.elastic.clients.elasticsearch.indices.RefreshRequest.Builder()
            .index(
                refreshRequest.indices() != null ? Arrays.asList(refreshRequest.indices()) : null)
            .build();
    co.elastic.clients.elasticsearch.indices.RefreshResponse esRefreshResponse =
        withTransportOptions(writeClient, options).indices().refresh(esRefreshRequest);
    return RefreshResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(
                X_CONTENT_REGISTRY,
                LoggingDeprecationHandler.INSTANCE,
                JsonpUtils.toJsonString(esRefreshResponse, jacksonJsonpMapper)));
  }

  @Nonnull
  @Override
  public GetAliasesResponse getIndexAliases(
      @Nonnull OperationFingerprint opContext,
      @Nonnull GetAliasesRequest getAliasesRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    GetAliasesRequest scoped = AliasLookupRequests.indexScoped(getAliasesRequest);
    GetAliasRequest esGetAliasRequest =
        new GetAliasRequest.Builder()
            .name(scoped.aliases() != null ? Arrays.asList(scoped.aliases()) : null)
            .index(scoped.indices() != null ? Arrays.asList(scoped.indices()) : null)
            .build();
    GetAliasResponse esGetAliasResponse;
    try {
      esGetAliasResponse =
          withTransportOptions(readClient, options).indices().getAlias(esGetAliasRequest);
    } catch (ElasticsearchException e) {
      if (e.status() == 404) {
        esGetAliasResponse = new GetAliasResponse.Builder().build();
      } else {
        throw e;
      }
    }
    return GetAliasesResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(
                X_CONTENT_REGISTRY,
                LoggingDeprecationHandler.INSTANCE,
                JsonpUtils.toJsonString(esGetAliasResponse, jacksonJsonpMapper)));
  }

  @Nonnull
  @Override
  public AcknowledgedResponse updateIndexAliases(
      @Nonnull OperationFingerprint opContext,
      IndicesAliasesRequest indicesAliasesRequest,
      RequestOptions options)
      throws IOException {
    UpdateAliasesRequest esUpdateAliasesRequest =
        new UpdateAliasesRequest.Builder()
            .actions(
                indicesAliasesRequest.getAliasActions().stream()
                    .map(this::convertAliasAction)
                    .collect(Collectors.toList()))
            .timeout(
                indicesAliasesRequest.timeout() != null
                    ? new Time.Builder()
                        .time(indicesAliasesRequest.timeout().getStringRep())
                        .build()
                    : null)
            .build();
    UpdateAliasesResponse esUpdateAliasResponse =
        withTransportOptions(writeClient, options).indices().updateAliases(esUpdateAliasesRequest);
    return new AcknowledgedResponse(esUpdateAliasResponse.acknowledged());
  }

  private Action convertAliasAction(IndicesAliasesRequest.AliasActions aliasAction) {
    String jsonString = Strings.toString(MediaTypeRegistry.JSON, aliasAction, true, true);
    return Action.of(
        q ->
            q.withJson(
                jacksonJsonpMapper.jsonProvider().createParser(new StringReader(jsonString)),
                jacksonJsonpMapper));
  }

  @Nonnull
  @Override
  public AnalyzeResponse analyzeIndex(
      @Nonnull OperationFingerprint opContext, AnalyzeRequest request, RequestOptions options)
      throws IOException {
    co.elastic.clients.elasticsearch.indices.AnalyzeRequest esAnalyzeRequest =
        new co.elastic.clients.elasticsearch.indices.AnalyzeRequest.Builder()
            .analyzer(request.analyzer())
            .index(request.index())
            .field(request.field())
            .attributes(request.attributes() != null ? Arrays.asList(request.attributes()) : null)
            .text(request.text() != null ? Arrays.asList(request.text()) : null)
            .build();
    co.elastic.clients.elasticsearch.indices.AnalyzeResponse esAnalyzeResponse =
        withTransportOptions(readClient, options).indices().analyze(esAnalyzeRequest);
    return AnalyzeResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(
                X_CONTENT_REGISTRY,
                LoggingDeprecationHandler.INSTANCE,
                JsonpUtils.toJsonString(esAnalyzeResponse, jacksonJsonpMapper)));
  }

  @Nonnull
  @Override
  public ClusterGetSettingsResponse getClusterSettings(
      ClusterGetSettingsRequest clusterGetSettingsRequest, RequestOptions options)
      throws IOException {
    GetClusterSettingsRequest esGetClusterSettingsRequest =
        new GetClusterSettingsRequest.Builder()
            .includeDefaults(clusterGetSettingsRequest.includeDefaults())
            .build();
    GetClusterSettingsResponse esClusterSettingsResponse =
        withTransportOptions(readClient, options)
            .cluster()
            .getSettings(esGetClusterSettingsRequest);
    return new ClusterGetSettingsResponse(
        convertClusterSettings(esClusterSettingsResponse.persistent()),
        convertClusterSettings(esClusterSettingsResponse.transient_()),
        convertClusterSettings(esClusterSettingsResponse.defaults()));
  }

  private Settings convertClusterSettings(Map<String, JsonData> clusterSettings)
      throws IOException {
    String json = objectMapper.writeValueAsString(clusterSettings);
    return Settings.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(X_CONTENT_REGISTRY, LoggingDeprecationHandler.INSTANCE, json));
  }

  @Nonnull
  @Override
  public ClusterUpdateSettingsResponse putClusterSettings(
      ClusterUpdateSettingsRequest clusterUpdateSettingsRequest, RequestOptions options)
      throws IOException {
    throw new UnsupportedOperationException(
        "Not implemented currently due to no usages for the ES8 shim.");
  }

  @Nonnull
  @Override
  public ClusterHealthResponse clusterHealth(
      ClusterHealthRequest healthRequest, RequestOptions options) throws IOException {
    throw new UnsupportedOperationException(
        "Not implemented currently due to no usages for the ES8 shim.");
  }

  @Nonnull
  @Override
  public ListTasksResponse listTasks(ListTasksRequest request, RequestOptions options)
      throws IOException {
    ListRequest esListRequest = new ListRequest.Builder().detailed(request.getDetailed()).build();
    ListResponse esListResponse =
        withTransportOptions(writeClient, options).tasks().list(esListRequest);
    String json = JsonpUtils.toJsonString(esListResponse, jacksonJsonpMapper);
    return ListTasksResponse.fromXContent(
        XContentType.JSON
            .xContent()
            .createParser(X_CONTENT_REGISTRY, LoggingDeprecationHandler.INSTANCE, json));
  }

  @Nonnull
  @Override
  public Optional<GetTaskResponse> getTask(GetTaskRequest request, RequestOptions options)
      throws IOException {
    String taskId = request.getNodeId() + ":" + request.getTaskId();
    GetTasksRequest esGetTaskRequest =
        new GetTasksRequest.Builder()
            .taskId(taskId)
            .waitForCompletion(request.getWaitForCompletion())
            .timeout(
                request.getTimeout() != null
                    ? new Time.Builder().time(request.getTimeout().getStringRep()).build()
                    : null)
            .build();
    GetTasksResponse esTaskResponse = null;
    try {
      esTaskResponse = withTransportOptions(writeClient, options).tasks().get(esGetTaskRequest);
    } catch (ElasticsearchException ee) {
      // ElasticSearch-Java refactored endpoints to throw exceptions instead of return optionals,
      // underlying logic
      // basically does this in HLRC
      if (ee.status() == HttpStatus.SC_NOT_FOUND) {
        return Optional.empty();
      }
      throw ee;
    }
    return Optional.of(
        GetTaskResponse.fromXContent(
            XContentType.JSON
                .xContent()
                .createParser(
                    X_CONTENT_REGISTRY,
                    LoggingDeprecationHandler.INSTANCE,
                    JsonpUtils.toJsonString(esTaskResponse, jacksonJsonpMapper))));
  }

  // Metadata and introspection
  @Nonnull
  @Override
  public SearchEngineType getEngineType() {
    return engineType;
  }

  /** ES8-specific index analysis settings comparison rules for reindex detection. */
  public static final class IndexSettingsComparison {
    private IndexSettingsComparison() {}

    @Nonnull
    public static Set<String> storedNamesForComparison(
        @Nonnull Map<String, Object> targetSettings, @Nonnull Settings storedSettings) {
      Set<String> names = new HashSet<>(storedSettings.names());
      if (!targetSettings.containsKey("type") && names.remove("type")) {
        String typeValue = storedSettings.get("type");
        if (typeValue == null || !INJECTED_CUSTOM_ANALYZER_TYPE.equalsIgnoreCase(typeValue)) {
          names.add("type");
        }
      }
      return names;
    }

    public static boolean valuesEqual(@Nullable Object targetValue, @Nullable String storedValue) {
      if (com.linkedin.metadata.utils.elasticsearch.IndexSettingsComparison.Strict.INSTANCE
          .indexSettingValuesEqual(targetValue, storedValue)) {
        return true;
      }
      if (targetValue == null || storedValue == null) {
        return false;
      }
      return targetValue.toString().equalsIgnoreCase(storedValue);
    }
  }

  @Nonnull
  @Override
  public Map<String, String> partialNgramConfig() {
    return PARTIAL_NGRAM_CONFIG;
  }

  @Nonnull
  @Override
  public String comparisonId() {
    return "elasticsearch-injected-analyzer-type";
  }

  @Nonnull
  @Override
  public Set<String> indexSettingNamesForComparison(
      @Nonnull Map<String, Object> targetSettings, @Nonnull Settings storedSettings) {
    return IndexSettingsComparison.storedNamesForComparison(targetSettings, storedSettings);
  }

  @Override
  public boolean indexSettingValuesEqual(
      @Nullable Object targetValue, @Nullable String storedValue) {
    return IndexSettingsComparison.valuesEqual(targetValue, storedValue);
  }

  @Nonnull
  @Override
  public String getEngineVersion() throws IOException {
    final String versionOverride =
        shimConfiguration != null ? shimConfiguration.getEngineVersionOverride() : null;
    if (versionOverride != null) {
      return versionOverride;
    }
    try {
      Map<String, String> clusterInfo = getClusterInfo();
      return clusterInfo.getOrDefault("version", "unknown");
    } catch (Exception e) {
      log.warn("Failed to get engine version", e);
      return "unknown";
    }
  }

  @Nonnull
  @Override
  public Map<String, String> getClusterInfo() throws IOException {
    try {
      // Use the info() API to get cluster information
      InfoResponse info = readClient.info();

      Map<String, String> clusterInfo = new HashMap<>();
      clusterInfo.put("cluster_name", info.clusterName());
      clusterInfo.put("cluster_uuid", info.clusterUuid());
      clusterInfo.put("version", info.version().number());
      clusterInfo.put("build_flavor", info.version().buildFlavor());
      clusterInfo.put("build_type", info.version().buildType());
      clusterInfo.put("build_hash", info.version().buildHash());
      clusterInfo.put("lucene_version", info.version().luceneVersion());
      clusterInfo.put("engine_type", "elasticsearch");

      return clusterInfo;
    } catch (Exception e) {
      log.error("Failed to get cluster info", e);
      throw new IOException("Failed to retrieve cluster information", e);
    }
  }

  @Override
  public boolean supportsFeature(@Nonnull String feature) {
    switch (feature) {
      case "scroll":
      case "bulk":
      case "point_in_time":
      case "async_search":
      case "runtime_fields":
        return true;
      case "mapping_types":
        // ES 8.x removed mapping types
        return false;
      default:
        log.warn("Unknown feature requested: {}", feature);
        return false;
    }
  }

  @Nonnull
  @Override
  public RawResponse performLowLevelRequest(
      @Nonnull OperationFingerprint opContext, Request request) throws IOException {
    Response esResponse =
        ElasticsearchRestClientAdapter.performRequest(
            ((RestClientTransport) writeClient._transport()).restClient(),
            new OpenSearchRestRequest(request));

    return new RawResponse(
        esResponse.getRequestLine(),
        esResponse.getHost(),
        esResponse.getEntity(),
        esResponse.getStatusLine());
  }

  @Nonnull
  @Override
  public BulkByScrollResponse updateByQuery(
      @Nonnull OperationFingerprint opContext,
      @Nonnull UpdateByQueryRequest updateByQueryRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    UpdateByQueryResponse esUpdateByQueryResponse =
        withTransportOptions(writeClient, options)
            .updateByQuery(convertUpdateByQueryRequest(updateByQueryRequest, true));
    BulkByScrollTask.Status status =
        new BulkByScrollTask.Status(
            null,
            Optional.ofNullable(esUpdateByQueryResponse.total()).orElse(0L),
            Optional.ofNullable(esUpdateByQueryResponse.updated()).orElse(0L),
            0L,
            Optional.ofNullable(esUpdateByQueryResponse.deleted()).orElse(0L),
            Optional.ofNullable(esUpdateByQueryResponse.batches()).orElse(0L).intValue(),
            Optional.ofNullable(esUpdateByQueryResponse.versionConflicts()).orElse(0L),
            Optional.ofNullable(esUpdateByQueryResponse.noops()).orElse(0L),
            Optional.ofNullable(esUpdateByQueryResponse.retries()).map(Retries::bulk).orElse(0L),
            Optional.ofNullable(esUpdateByQueryResponse.retries()).map(Retries::search).orElse(0L),
            new TimeValue(
                Optional.ofNullable(esUpdateByQueryResponse.throttledMillis()).orElse(0L),
                TimeUnit.MILLISECONDS),
            Optional.ofNullable(esUpdateByQueryResponse.requestsPerSecond()).orElse(0f),
            null,
            new TimeValue(
                Optional.ofNullable(esUpdateByQueryResponse.throttledUntilMillis()).orElse(0L),
                TimeUnit.MILLISECONDS));
    List<BulkItemResponse.Failure> bulkFailures =
        esUpdateByQueryResponse.failures().stream()
            .map(
                failure ->
                    new BulkItemResponse.Failure(
                        failure.index(), failure.id(), new Exception(failure.cause().reason())))
            .collect(Collectors.toList());
    return new BulkByScrollResponse(
        new TimeValue(
            Optional.ofNullable(esUpdateByQueryResponse.took()).orElse(0L), TimeUnit.MILLISECONDS),
        status,
        bulkFailures,
        Collections.emptyList(),
        Optional.ofNullable(esUpdateByQueryResponse.timedOut()).orElse(false));
  }

  private co.elastic.clients.elasticsearch.core.UpdateByQueryRequest convertUpdateByQueryRequest(
      UpdateByQueryRequest updateByQueryRequest, boolean synchronous) throws IOException {
    // Forward the request's conflict and refresh settings: without them, callers that set
    // abortOnVersionConflict(false) / refresh(true) silently get the ES8 defaults (conflicts=abort,
    // refresh=false), and a single concurrent write would abort the entire update_by_query.
    // Batch size, slices, the throttle and the timeout are forwarded as for delete-by-query; the
    // request's defaults match the engine's, so callers that set none of them send the same
    // request.
    final co.elastic.clients.elasticsearch.core.UpdateByQueryRequest.Builder builder =
        new co.elastic.clients.elasticsearch.core.UpdateByQueryRequest.Builder()
            .index(Arrays.asList(updateByQueryRequest.indices()))
            .script(convertScript(updateByQueryRequest.getScript()))
            .query(convertQuery(updateByQueryRequest.getSearchRequest().source().query()))
            .conflicts(convertConflicts(updateByQueryRequest.isAbortOnVersionConflict()))
            .refresh(updateByQueryRequest.isRefresh())
            .timeout(
                new Time.Builder().time(updateByQueryRequest.getTimeout().getStringRep()).build())
            .scrollSize((long) updateByQueryRequest.getBatchSize())
            .slices(convertSlices(updateByQueryRequest.getSlices()))
            .waitForCompletion(synchronous);
    if (Float.isFinite(updateByQueryRequest.getRequestsPerSecond())) {
      builder.requestsPerSecond(updateByQueryRequest.getRequestsPerSecond());
    }
    return builder.build();
  }

  private Script convertScript(org.opensearch.script.Script script) {
    Script esScript = null;
    if (script != null) {
      esScript =
          new Script.Builder()
              .lang(script.getLang())
              .options(script.getOptions())
              .params(
                  script.getParams().entrySet().stream()
                      .collect(
                          Collectors.toMap(
                              Map.Entry::getKey,
                              entry -> JsonData.of(entry.getValue(), jacksonJsonpMapper))))
              .source(script.getIdOrCode())
              .build();
    }
    return esScript;
  }

  @Nonnull
  @Override
  public String submitDeleteByQueryTask(
      @Nonnull OperationFingerprint opContext,
      @Nonnull DeleteByQueryRequest deleteByQueryRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    DeleteByQueryResponse deleteByQueryResponse =
        withTransportOptions(writeClient, options)
            .deleteByQuery(convertDeleteByQueryRequest(deleteByQueryRequest, false));
    return Optional.ofNullable(deleteByQueryResponse.task()).orElse(StringUtils.EMPTY);
  }

  @Nonnull
  @Override
  public String submitUpdateByQueryTask(
      @Nonnull OperationFingerprint opContext,
      @Nonnull UpdateByQueryRequest updateByQueryRequest,
      @Nonnull RequestOptions options)
      throws IOException {
    UpdateByQueryResponse updateByQueryResponse =
        withTransportOptions(writeClient, options)
            .updateByQuery(convertUpdateByQueryRequest(updateByQueryRequest, false));
    return Optional.ofNullable(updateByQueryResponse.task()).orElse(StringUtils.EMPTY);
  }

  @Nonnull
  @Override
  public String submitReindexTask(
      @Nonnull OperationFingerprint opContext,
      @Nonnull ReindexRequest reindexRequest,
      @Nonnull RequestOptions options)
      throws IOException {

    Query query = null;
    if (reindexRequest.getSearchRequest().source() != null
        && reindexRequest.getSearchRequest().source().query() != null) {
      query = convertQuery(reindexRequest.getSearchRequest().source().query());
    }
    Source sourceIndex =
        new Source.Builder()
            .index(Arrays.asList(reindexRequest.getSearchRequest().indices()))
            .size(reindexRequest.getSearchRequest().source().size())
            .query(query)
            .build();
    Destination destinationIndex =
        new Destination.Builder().index(reindexRequest.getDestination().index()).build();
    Slices slices = new Slices.Builder().value(reindexRequest.getSlices()).build();
    Time time = new Time.Builder().time(reindexRequest.getTimeout().getStringRep()).build();
    co.elastic.clients.elasticsearch.core.ReindexRequest esReindexRequest =
        new co.elastic.clients.elasticsearch.core.ReindexRequest.Builder()
            .source(sourceIndex)
            .dest(destinationIndex)
            .conflicts(Conflicts.Proceed)
            .slices(slices)
            .timeout(time)
            .script(convertScript(reindexRequest.getScript()))
            .waitForCompletion(false)
            .build();
    ReindexResponse esReindexResponse =
        withTransportOptions(writeClient, options).reindex(esReindexRequest);

    return Optional.ofNullable(esReindexResponse.task()).orElse(StringUtils.EMPTY);
  }

  // FIXME: Not really anything to fix, but ES8 doesn't support non-async bulk operations.
  // Everything goes through bulk
  //        with the async client
  @Override
  public void generateAsyncBulkProcessor(
      WriteRequest.RefreshPolicy writeRequestRefreshPolicy,
      MetricUtils metricUtils,
      int bulkRequestsLimit,
      long bulkFlushPeriod,
      long retryInterval,
      int numRetries,
      int threadCount) {
    // Es8BulkListener requeues item and request failures. A write the completion tracker already
    // counted on a drain is not requeued: that drain fails closed and the caller redelivers.
    Function<BulkProcessorCompletionTracker, BulkIngester<?>> processorFactory =
        completionTracker -> {
          final Refresh refresh;
          switch (writeRequestRefreshPolicy) {
            case NONE:
              refresh = Refresh.False;
              break;
            case IMMEDIATE:
              refresh = Refresh.True;
              break;
            case WAIT_UNTIL:
              refresh = Refresh.WaitFor;
              break;
            default:
              refresh = null;
          }

          BulkIngester.Builder<Object> builder =
              new BulkIngester.Builder<>()
                  .client(writeClient)
                  .flushInterval(bulkFlushPeriod, TimeUnit.SECONDS)
                  .maxOperations(bulkRequestsLimit)
                  .listener(
                      new Es8BulkListener(
                          metricUtils,
                          completionTracker,
                          bulkWriteResultTracker,
                          bulkItemRequeueSupport,
                          V3BulkWriteAccounting::classifyEs8Response));

          builder.globalSettings(new BulkRequest.Builder().refresh(refresh));
          return builder.build();
        };

    initBulkProcessors(threadCount, bulkRequestsLimit, metricUtils, processorFactory);

    log.info("Initialized {} async bulk processors for parallel execution", threadCount);
  }

  @Override
  public void generateBulkProcessor(
      WriteRequest.RefreshPolicy writeRequestRefreshPolicy,
      MetricUtils metricUtils,
      int bulkRequestsLimit,
      long bulkFlushPeriod,
      long retryInterval,
      int numRetries,
      int threadCount) {
    // ES8 uses async processors for both sync and async operations
    generateAsyncBulkProcessor(
        writeRequestRefreshPolicy,
        metricUtils,
        bulkRequestsLimit,
        bulkFlushPeriod,
        retryInterval,
        numRetries,
        threadCount);
  }

  @Override
  protected void addToProcessor(
      BulkIngester<?> processor,
      DocWriteRequest<?> writeRequest,
      BulkProcessorCompletionTracker.Submission submission) {
    BulkOperation operation;
    if (writeRequest instanceof UpdateRequest) {
      UpdateRequest update = (UpdateRequest) writeRequest;
      Script script = convertScript(update.script());

      @SuppressWarnings("rawtypes")
      UpdateAction.Builder actionBuilder =
          new UpdateAction.Builder()
              .detectNoop(update.detectNoop())
              .docAsUpsert(update.docAsUpsert())
              .scriptedUpsert(update.scriptedUpsert())
              .script(script);

      // upsert() on the OpenSearch request is a varargs setter, not a getter: calling it would give
      // every update an upsert body and let an update-only write create the document.
      if (update.upsertRequest() != null) {
        actionBuilder.upsert(
            XContentHelper.convertToMap(update.upsertRequest().source(), true, XContentType.JSON)
                .v2());
      }

      // Only set doc if it exists (not present for script-only updates)
      if (update.doc() != null) {
        actionBuilder.doc(
            XContentHelper.convertToMap(update.doc().source(), true, XContentType.JSON).v2());
      }

      operation =
          new BulkOperation(
              new UpdateOperation.Builder<>()
                  .id(writeRequest.id())
                  .ifSeqNo(writeRequest.ifSeqNo())
                  .ifPrimaryTerm(writeRequest.ifPrimaryTerm())
                  .retryOnConflict(((UpdateRequest) writeRequest).retryOnConflict())
                  .requireAlias(writeRequest.isRequireAlias())
                  .index(writeRequest.index())
                  .routing(writeRequest.routing())
                  .action(actionBuilder.build())
                  .build());
    } else if (writeRequest instanceof DeleteRequest) {
      DeleteRequest deleteRequest = (DeleteRequest) writeRequest;
      operation =
          new BulkOperation(
              new DeleteOperation.Builder()
                  .ifSeqNo(writeRequest.ifSeqNo())
                  .ifPrimaryTerm(writeRequest.ifPrimaryTerm())
                  .index(writeRequest.index())
                  .routing(writeRequest.routing())
                  .id(deleteRequest.id())
                  .build());
    } else { // writeRequest instanceof IndexRequest
      IndexRequest indexRequest = (IndexRequest) writeRequest;
      Map<String, Object> document =
          XContentHelper.convertToMap(indexRequest.source(), true, XContentType.JSON).v2();
      if (indexRequest.opType() == DocWriteRequest.OpType.CREATE) {
        // Data streams only allow create (append-only); use CreateOperation
        operation =
            new BulkOperation(
                new CreateOperation.Builder<>()
                    .ifSeqNo(writeRequest.ifSeqNo())
                    .ifPrimaryTerm(writeRequest.ifPrimaryTerm())
                    .requireAlias(writeRequest.isRequireAlias())
                    .index(writeRequest.index())
                    .routing(writeRequest.routing())
                    .id(indexRequest.id())
                    .document(document)
                    .build());
      } else {
        operation =
            new BulkOperation(
                new IndexOperation.Builder<>()
                    .ifSeqNo(writeRequest.ifSeqNo())
                    .ifPrimaryTerm(writeRequest.ifPrimaryTerm())
                    .requireAlias(writeRequest.isRequireAlias())
                    .index(writeRequest.index())
                    .routing(writeRequest.routing())
                    .id(indexRequest.id())
                    .document(document)
                    .build());
      }
    }
    // Pass DocWriteRequest as context so failed items can be requeued.
    @SuppressWarnings("unchecked")
    BulkIngester<Object> typedProcessor = (BulkIngester<Object>) processor;
    typedProcessor.add(operation, submission);
  }

  @Override
  protected void flushProcessor(BulkIngester<?> processor) {
    processor.flush();
  }

  @Override
  protected void closeProcessor(BulkIngester<?> processor) {
    processor.close();
  }

  @Override
  @Nonnull
  public ElasticsearchClient getNativeClient() {
    return writeClient;
  }

  @Override
  public void registerConnectionPoolMetrics(
      @Nonnull MeterRegistry registry, @Nonnull String clusterName) {
    if (readClient != writeClient) {
      if (readConnectionManager != null) {
        SearchConnectionPoolMetrics.register(
            registry, clusterName, SearchConnectionPoolMetrics.POOL_READ, readConnectionManager);
      }
      if (writeConnectionManager != null) {
        SearchConnectionPoolMetrics.register(
            registry, clusterName, SearchConnectionPoolMetrics.POOL_WRITE, writeConnectionManager);
      }
    } else if (writeConnectionManager != null) {
      SearchConnectionPoolMetrics.register(
          registry, clusterName, SearchConnectionPoolMetrics.POOL_SHARED, writeConnectionManager);
    }
  }

  @Override
  public void close() throws IOException {
    log.debug("Closing ES 8.x client shim");
    RuntimeException firstFailure = null;
    if (readClient != null && readClient != writeClient) {
      try {
        readClient.shutdown();
      } catch (RuntimeException e) {
        firstFailure = e;
      }
    }
    if (writeClient != null) {
      try {
        writeClient.shutdown();
      } catch (RuntimeException e) {
        if (firstFailure != null) {
          firstFailure.addSuppressed(e);
        } else {
          firstFailure = e;
        }
      }
    }
    if (firstFailure != null) {
      throw firstFailure;
    }
  }

  private ElasticsearchClient withTransportOptions(
      ElasticsearchClient targetClient, RequestOptions requestOptions) {
    // RequestOptions#equals ignores the request config, so per-request timeouts must be checked
    // separately or they would be dropped.
    if (RequestOptions.DEFAULT.equals(requestOptions)
        && requestOptions.getRequestConfig() == null) {
      return targetClient;
    }
    TransportOptions transportOptions =
        new RestClientOptions(
            ElasticsearchRestClientAdapter.toElasticsearchRequestOptions(
                new OpenSearchRestRequestOptions(requestOptions)),
            false);
    return targetClient.withTransportOptions(transportOptions);
  }

  /**
   * Maps OpenSearch {@link RequestOptions} (shim API) to Elasticsearch {@link
   * org.elasticsearch.client.RequestOptions} so per-request {@link
   * org.apache.http.client.config.RequestConfig} (e.g. socket timeout for bulk-by-scroll) is
   * honored by the ES Java API client.
   */
  private Query convertQuery(org.opensearch.index.query.QueryBuilder osQuery) {
    if (osQuery == null) {
      return null;
    }
    String jsonString = normalizeQueryJson(osQuery.toString());
    return Query.of(
        q ->
            q.withJson(
                jacksonJsonpMapper.jsonProvider().createParser(new StringReader(jsonString)),
                jacksonJsonpMapper));
  }

  private Rescore convertRescore(RescorerBuilder<?> rescorerBuilder) {
    String jsonString = normalizeQueryJson(rescorerBuilder.toString());
    return Rescore.of(
        q ->
            q.withJson(
                jacksonJsonpMapper.jsonProvider().createParser(new StringReader(jsonString)),
                jacksonJsonpMapper));
  }

  /**
   * Normalizes legacy OpenSearch HLRC JSON (queries, rescores, aggregations, kNN bodies) for ES
   * 8.18+.
   */
  private String normalizeQueryJson(String jsonString) {
    try {
      return LegacyRangeQueryNormalizer.normalize(jsonString, objectMapper);
    } catch (JsonProcessingException e) {
      return jsonString;
    }
  }

  private FieldSuggester convertSuggestion(SuggestionBuilder<?> suggestionBuilder) {
    String jsonString = Strings.toString(MediaTypeRegistry.JSON, suggestionBuilder, true, true);
    return FieldSuggester.of(
        q ->
            q.withJson(
                jacksonJsonpMapper.jsonProvider().createParser(new StringReader(jsonString)),
                jacksonJsonpMapper));
  }

  private TypeMapping convertTypeMapping(BytesReference mappings) {
    String jsonString = mappings.utf8ToString();
    return TypeMapping.of(
        q ->
            q.withJson(
                jacksonJsonpMapper.jsonProvider().createParser(new StringReader(jsonString)),
                jacksonJsonpMapper));
  }

  private IndexSettings convertIndexSettings(Settings settings) {
    String jsonString = settings.toString();
    return IndexSettings.of(
        q ->
            q.withJson(
                jacksonJsonpMapper.jsonProvider().createParser(new StringReader(jsonString)),
                jacksonJsonpMapper));
  }

  public static boolean assertSemanticSearchSupported(String versionNumber) {
    if (versionNumber == null || versionNumber.isBlank() || "unknown".equals(versionNumber)) {
      throw new IllegalStateException(
          "Cannot determine Elasticsearch version; semantic search requires ES 8.18+");
    }
    String[] parts = versionNumber.split("\\.");
    if (parts.length < 2) {
      throw new IllegalStateException(
          "Unrecognized Elasticsearch version format: " + versionNumber);
    }
    int major;
    int minor;
    try {
      major = Integer.parseInt(parts[0]);
      minor = Integer.parseInt(parts[1]);
    } catch (NumberFormatException e) {
      throw new IllegalStateException(
          "Unrecognized Elasticsearch version format: " + versionNumber, e);
    }
    if (major > 8 || (major == 8 && minor >= 18)) {
      return true;
    }
    throw new IllegalStateException(
        "Elasticsearch 8.18+ required for semantic search; cluster reports " + versionNumber);
  }

  public void verifySemanticSearchSupport() throws IOException {
    String version = readClient.info().version().number();
    assertSemanticSearchSupported(version);
    log.info("Verified Elasticsearch {} supports semantic search", version);
  }

  @Nonnull
  @Override
  public KnnSearchResponse searchKnn(
      @Nonnull OperationFingerprint opContext, @Nonnull KnnSearchRequest request)
      throws IOException {
    Map<String, Object> body = Es8KnnQueryBuilder.build(request);

    // withJson(Reader) below parses the kNN body strictly and rejects unknown fields, unlike the
    // lenient parse on the regular search path. The filter comes from OpenSearch query builders,
    // which emit legacy fields (e.g. bool.adjust_pure_negative) the typed BoolQuery model lacks,
    // so normalize them away here. A lenient parse would silently drop filter fields instead.
    final String bodyJson = normalizeQueryJson(objectMapper.writeValueAsString(body));

    // The ES8 typed client treats a comma-joined index string as a single index name and
    // URL-encodes the commas as %2C, breaking multi-entity searches. Split explicitly.
    List<String> indexList = Arrays.asList(request.indexName().split(","));

    boolean ignoreUnavailable = request.ignoreUnavailable();
    final Optional<Duration> timeout = request.timeout();
    co.elastic.clients.elasticsearch.core.SearchRequest searchReq =
        co.elastic.clients.elasticsearch.core.SearchRequest.of(
            b -> {
              b.index(indexList)
                  .ignoreUnavailable(ignoreUnavailable)
                  // Always allow zero-index resolution; semantic search on partial rollouts
                  // may target indices that do not yet exist on every node.
                  .allowNoIndices(true)
                  .withJson(new StringReader(bodyJson));
              timeout.ifPresent(t -> b.timeout(timeoutMillis(t) + "ms"));
              return b;
            });

    // A timeout bounds the shards' search and the client's wait, so the call ends by the deadline
    co.elastic.clients.elasticsearch.core.SearchResponse<Map> resp =
        (timeout.isPresent()
                ? readClient.withTransportOptions(timeoutOptions(timeout.get()))
                : readClient)
            .search(searchReq, Map.class);

    List<KnnSearchResponse.Hit> hits = new ArrayList<>(resp.hits().hits().size());
    for (Hit<Map> h : resp.hits().hits()) {
      String id = h.id();
      if (id == null || id.isEmpty()) {
        log.warn("Elasticsearch kNN hit missing _id; skipping");
        continue;
      }
      @SuppressWarnings("unchecked")
      Map<String, Object> source = h.source() == null ? Map.of() : (Map<String, Object>) h.source();
      double score;
      if (h.score() == null) {
        log.warn("Elasticsearch kNN hit {} missing _score; defaulting to 0.0", id);
        score = 0.0;
      } else {
        score = h.score();
      }
      hits.add(new KnnSearchResponse.Hit(id, score, source));
    }
    final boolean failedShards = resp.shards() != null && resp.shards().failed().intValue() > 0;
    return new KnnSearchResponse(hits, resp.timedOut() || failedShards);
  }

  private static int timeoutMillis(@Nonnull Duration timeout) {
    return (int) Math.max(1, Math.min(Integer.MAX_VALUE, timeout.toMillis()));
  }

  /**
   * Replaces the client's connect, connection-pool and socket timeouts for one request. Built
   * directly: {@link #withTransportOptions(RequestOptions)} would drop the request config, which
   * {@link RequestOptions#equals} ignores.
   */
  @Nonnull
  private static TransportOptions timeoutOptions(@Nonnull Duration timeout) {
    final int millis = timeoutMillis(timeout);
    return new RestClientOptions(
        org.elasticsearch.client.RequestOptions.DEFAULT.toBuilder()
            .setRequestConfig(
                RequestConfig.custom()
                    .setConnectTimeout(millis)
                    .setConnectionRequestTimeout(millis)
                    .setSocketTimeout(millis)
                    .build())
            .build(),
        false);
  }

  @Override
  public void createSemanticIndex(@Nonnull SemanticIndexSpec spec) throws IOException {
    Map<String, Object> mapping = Es8SemanticIndexMapper.build(spec);
    Map<String, Object> settings = Es8SemanticIndexSettingsBuilder.build(spec);

    co.elastic.clients.elasticsearch.indices.CreateIndexRequest req =
        co.elastic.clients.elasticsearch.indices.CreateIndexRequest.of(
            b ->
                b.index(spec.indexName())
                    .mappings(m -> m.withJson(toJsonReader(mapping)))
                    .settings(s -> s.withJson(toJsonReader(settings))));

    co.elastic.clients.elasticsearch.indices.CreateIndexResponse resp =
        writeClient.indices().create(req);
    if (!Boolean.TRUE.equals(resp.acknowledged())) {
      throw new IOException("Index create not acknowledged: " + spec.indexName());
    }
    log.info("Created semantic index {}", spec.indexName());
  }

  @Override
  public void indexEmbeddings(
      @Nonnull OperationFingerprint opContext, @Nonnull EmbeddingBatch batch) throws IOException {
    Map<String, Object> document = buildEmbeddingsDocument(batch);

    co.elastic.clients.elasticsearch.core.IndexRequest<Map<String, Object>> req =
        co.elastic.clients.elasticsearch.core.IndexRequest.of(
            b -> b.index(batch.indexName()).id(batch.documentId()).document(document));

    co.elastic.clients.elasticsearch.core.IndexResponse resp = writeClient.index(req);
    if (resp.result() != Result.Created && resp.result() != Result.Updated) {
      throw new IOException(
          "Embedding index for " + batch.documentId() + " returned " + resp.result());
    }
    log.debug(
        "Indexed {} chunks for {} in {}",
        batch.chunks().size(),
        batch.documentId(),
        batch.indexName());
  }

  private static Map<String, Object> buildEmbeddingsDocument(EmbeddingBatch batch) {
    List<Map<String, Object>> chunks = new ArrayList<>(batch.chunks().size());
    for (EmbeddingBatch.Chunk c : batch.chunks()) {
      Map<String, Object> chunk = new LinkedHashMap<>();
      chunk.put("vector", c.vector());
      chunk.put("text", c.text());
      chunk.put("position", c.position());
      chunk.put("characterOffset", c.characterOffset());
      chunk.put("characterLength", c.characterLength());
      chunk.put("tokenCount", c.tokenCount());
      chunks.add(chunk);
    }
    Map<String, Object> modelEntry = Map.of("chunks", chunks);
    Map<String, Object> embeddings = Map.of(batch.modelKey(), modelEntry);
    Map<String, Object> document = new LinkedHashMap<>();
    document.put("urn", batch.documentId());
    document.put("embeddings", embeddings);
    return document;
  }

  private Reader toJsonReader(Map<String, Object> body) {
    try {
      return new StringReader(objectMapper.writeValueAsString(body));
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize JSON body", e);
    }
  }
}

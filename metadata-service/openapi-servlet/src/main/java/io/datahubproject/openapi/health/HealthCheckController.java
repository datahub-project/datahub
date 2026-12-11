package io.datahubproject.openapi.health;

import com.datahub.context.OperationFingerprint;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.linkedin.gms.factory.common.IndexConventionFactory;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.gms.factory.search.SearchClusterRegistry.ClusterConnection;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.boot.BootstrapManager;
import com.linkedin.metadata.boot.GracefulShutdownHandler;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.client.RequestOptions;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/")
@Tag(name = "HealthCheck", description = "An API for checking health of GMS and its clients.")
public class HealthCheckController {

  private static final Logger log = LoggerFactory.getLogger(HealthCheckController.class);

  /**
   * Components whose index is probed, in preference order. The first one routed to a cluster names
   * the probe index for that cluster.
   */
  private static final List<SearchComponent> PROBE_COMPONENTS =
      List.of(
          SearchComponent.SYSTEM_METADATA,
          SearchComponent.GRAPH,
          SearchComponent.SEARCH_V2,
          SearchComponent.SEARCH_V3,
          SearchComponent.SEMANTIC,
          SearchComponent.TIMESERIES,
          SearchComponent.USAGE);

  private static final String PRIMARY_SEARCH_GROUP = "primary";

  @Autowired
  @Qualifier("searchClientShim")
  private SearchClientShim<?> elasticClient;

  @Autowired
  @Qualifier("searchClusterRegistry")
  private SearchClusterRegistry searchClusterRegistry;

  @Autowired
  @Qualifier("bootstrapManager")
  private BootstrapManager bootstrapManager;

  /**
   * Graceful shutdown handler for detecting when service is shutting down.
   *
   * <p>Only present when {@code server.shutdown=graceful} is configured (via @ConditionalOnProperty
   * in GracefulShutdownHandler). When null (immediate shutdown mode), the health endpoint does not
   * check shutdown state. This dual-mechanism design allows shutdown behavior to be toggled via
   * configuration.
   *
   * <p>Uses {@code required = false} to gracefully handle both enabled and disabled modes.
   */
  @Autowired(required = false)
  private GracefulShutdownHandler shutdownHandler;

  /**
   * Resolves the index names a probe targets, including per-cluster and per-operation prefixes.
   * Optional so that contexts without the search stack still start; without it the probe falls back
   * to the unprefixed system metadata index.
   */
  @Autowired(required = false)
  @Qualifier(IndexConventionFactory.INDEX_CONVENTION_BEAN)
  private IndexConvention indexConvention;

  /**
   * Operation context whose fingerprint reaches shim decorators (e.g. cloud enrichment) and
   * per-operation prefix resolvers. Optional; the probe falls back to {@link
   * OperationFingerprint#EMPTY}.
   */
  @Autowired(required = false)
  @Qualifier("systemOperationContext")
  private OperationContext systemOperationContext;

  private final Supplier<ResponseEntity<String>> memoizedSupplier;

  public HealthCheckController(ConfigurationProvider config) {

    this.memoizedSupplier =
        Suppliers.memoizeWithExpiration(
            this::getElasticHealth,
            config.getHealthCheck().getCacheDurationSeconds(),
            TimeUnit.SECONDS);
  }

  @GetMapping(path = "/check/ready", produces = MediaType.APPLICATION_JSON_VALUE)
  public ResponseEntity<Boolean> getCombinedHealthCheck(
      @RequestParam(name = "checks", defaultValue = "elasticsearch") List<String> checks) {
    return ResponseEntity.status(getCombinedDebug(checks).getStatusCode())
        .body(getCombinedDebug(checks).getStatusCode().is2xxSuccessful());
  }

  /**
   * Bootstrap-aware health endpoint that replaces the legacy /health servlet.
   *
   * <p>This endpoint implements proper readiness checking by waiting for critical bootstrap steps
   * to complete before marking the service as healthy. This prevents the race condition where
   * health checks pass before essential functionality (like admin authentication) is available.
   *
   * <p>Returns: - HTTP 503 during bootstrap (service starting, not ready for traffic) - HTTP 200
   * after bootstrap (service ready for traffic)
   *
   * <p>Response body is intentionally empty to maintain backward compatibility with existing health
   * check configurations (Docker Compose, load balancers, etc).
   *
   * <p>This endpoint is excluded from authentication via configuration:
   * authentication.excludedPaths: /health (see application.yaml)
   */
  @GetMapping(path = "/health")
  public ResponseEntity<Void> getBootstrapAwareHealth() {
    boolean isShuttingDown = shutdownHandler != null && shutdownHandler.isShutdownInProgress();
    if (!bootstrapManager.areBlockingStepsComplete() || isShuttingDown) {
      // Service is either still bootstrapping or shutting down - not ready for traffic
      return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
    }

    // Bootstrap complete and not shutting down - service ready for traffic
    return ResponseEntity.ok().build();
  }

  /**
   * Liveness check endpoint - returns 200 if the process is alive, regardless of bootstrap status.
   *
   * <p>This is useful for Kubernetes liveness probes or process monitors that need to distinguish
   * between "process crashed" (restart needed) vs "process starting up" (wait for readiness).
   *
   * <p>Use /health for readiness (traffic routing decisions) Use /health/live for liveness (restart
   * decisions)
   */
  @GetMapping(path = "/health/live")
  public ResponseEntity<Void> getLivenessCheck() {
    // Always return 200 if we can process the request - process is alive
    return ResponseEntity.ok().build();
  }

  /**
   * Detailed health endpoint that consolidates all health checks into a single JSON response.
   * Designed for agent tooling (datahub-dev status) to get a comprehensive view in one call.
   *
   * <p>Returns a JSON object with bootstrap status, elasticsearch health, and overall readiness.
   * Always returns HTTP 200 with the status in the body (so agents can parse the response even when
   * unhealthy).
   */
  @GetMapping(path = "/health/detailed", produces = MediaType.APPLICATION_JSON_VALUE)
  public ResponseEntity<Map<String, Object>> getDetailedHealth() {
    Map<String, Object> result = new LinkedHashMap<>();

    boolean bootstrapped = bootstrapManager.areBlockingStepsComplete();
    result.put("bootstrapped", bootstrapped);

    // Elasticsearch health
    ResponseEntity<String> esHealth;
    try {
      esHealth = getElasticDebugWithCache();
    } catch (Exception e) {
      log.error("Unexpected error getting Elasticsearch health", e);
      esHealth = ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(e.getMessage());
    }
    boolean esHealthy = esHealth.getStatusCode() == HttpStatus.OK;
    String esStatus = esHealthy ? "green" : "unhealthy";
    result.put("elasticsearch", esStatus);
    result.put("elasticsearch_detail", esHealth.getBody());

    boolean ready = bootstrapped && esHealthy;
    result.put("ready", ready);
    result.put("timestamp", System.currentTimeMillis());

    return ResponseEntity.ok(result);
  }

  /**
   * Combined health check endpoint for checking GMS clients. For now, just checks the health of the
   * ElasticSearch client
   *
   * @return A ResponseEntity with a Map of String (component name) to ResponseEntity (the health
   *     check status of that component). The status code will be 200 if all components are okay,
   *     and 500 if one or more components are not healthy.
   */
  @GetMapping(path = "/debug/ready", produces = MediaType.APPLICATION_JSON_VALUE)
  public ResponseEntity<Map<String, ResponseEntity<String>>> getCombinedDebug(
      @RequestParam(name = "checks", defaultValue = "elasticsearch") List<String> checks) {
    Map<String, Supplier<ResponseEntity<String>>> healthChecks = new HashMap<>();
    healthChecks.put("elasticsearch", this::getElasticDebugWithCache);
    // Add new components here

    List<String> componentsToCheck =
        checks != null && !checks.isEmpty() ? checks : new ArrayList<>(healthChecks.keySet());

    Map<String, ResponseEntity<String>> componentHealth = new HashMap<>();
    for (String check : componentsToCheck) {
      componentHealth.put(
          check,
          healthChecks
              .getOrDefault(
                  check,
                  () ->
                      ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                          .body("Unrecognized component " + check))
              .get());
    }

    boolean isHealthy =
        componentHealth.values().stream().allMatch(resp -> resp.getStatusCode() == HttpStatus.OK);
    if (isHealthy) {
      return ResponseEntity.ok(componentHealth);
    }
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(componentHealth);
  }

  @GetMapping(path = "/check/elastic", produces = MediaType.APPLICATION_JSON_VALUE)
  public ResponseEntity<Boolean> getElasticHealthWithCache() {
    return ResponseEntity.status(getElasticDebugWithCache().getStatusCode())
        .body(getElasticDebugWithCache().getStatusCode().is2xxSuccessful());
  }

  /**
   * Checks the memoized cache for the latest elastic health check result
   *
   * @return The ResponseEntity containing the health check result
   */
  @GetMapping(path = "/debug/elastic", produces = MediaType.APPLICATION_JSON_VALUE)
  public ResponseEntity<String> getElasticDebugWithCache() {
    return this.memoizedSupplier.get();
  }

  /**
   * Probes ElasticSearch by searching one DataHub index per cluster. Cached by {@link
   * #memoizedSupplier} so readiness polling does not hit the cluster on every request.
   * Split-cluster deploys probe each distinct connection once per cache window; names that share a
   * client are not pinged twice.
   *
   * <p>A search needs only {@code indices:data/read/search} on that index, unlike {@code GET
   * /_cluster/health}, which restricted roles are denied.
   */
  private ResponseEntity<String> getElasticHealth() {
    OperationFingerprint op = probeOperation();
    Collection<ClusterConnection> connections =
        searchClusterRegistry != null ? searchClusterRegistry.uniqueConnections() : List.of();
    if (connections.isEmpty()) {
      String probeIndex =
          indexConvention != null
              ? componentIndex(op, SearchComponent.SYSTEM_METADATA)
              : Constants.SYSTEM_METADATA_SERVICE_INDEX;
      return probeCluster(probeIndex, elasticClient, op);
    }

    List<String> details = new ArrayList<>();
    boolean allHealthy = true;
    for (ClusterConnection connection : connections) {
      ResponseEntity<String> result =
          probeCluster(probeIndexFor(op, connection), connection.getClient(), op);
      details.add(connection.getName() + "=" + result.getBody());
      if (!result.getStatusCode().is2xxSuccessful()) {
        allHealthy = false;
      }
    }
    String body = String.join("; ", details);
    if (allHealthy) {
      return ResponseEntity.ok(body);
    }
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(body);
  }

  private OperationFingerprint probeOperation() {
    return systemOperationContext != null ? systemOperationContext : OperationFingerprint.EMPTY;
  }

  /**
   * The index a probe of {@code connection} searches: the index of the first probed component
   * served by that connection's client, otherwise the connection's effective-prefixed system index.
   */
  private String probeIndexFor(OperationFingerprint op, ClusterConnection connection) {
    if (indexConvention != null && searchClusterRegistry != null) {
      for (SearchComponent component : PROBE_COMPONENTS) {
        if (searchClusterRegistry.clientFor(component) == connection.getClient()) {
          return componentIndex(op, component);
        }
      }
    }
    return fallbackProbeIndex(op, connection);
  }

  private String componentIndex(OperationFingerprint op, SearchComponent component) {
    switch (component) {
      case SYSTEM_METADATA:
        return indexConvention.getIndexName(op, component, Constants.SYSTEM_METADATA_SERVICE_INDEX);
      case GRAPH:
        return indexConvention.getIndexName(op, component, Constants.GRAPH_SERVICE_INDEX);
      case SEARCH_V2:
        return indexConvention.getEntityIndexName(op, Constants.CORP_USER_ENTITY_NAME);
      case SEARCH_V3:
        return indexConvention.getEntityIndexNameV3(op, PRIMARY_SEARCH_GROUP);
      case SEMANTIC:
        return indexConvention.getEntityIndexNameSemantic(op, Constants.DATASET_ENTITY_NAME);
      case TIMESERIES:
        return indexConvention.getTimeseriesAspectIndexName(
            op, Constants.DATASET_ENTITY_NAME, Constants.DATASET_PROFILE_ASPECT_NAME);
      case USAGE:
        return indexConvention.getIndexName(op, component, Constants.DATAHUB_USAGE_EVENT_INDEX);
      default:
        throw new IllegalArgumentException("No probe index for component " + component);
    }
  }

  /**
   * Prefixes the system index with the connection's effective index prefix (or {@link
   * IndexConvention#getPrefix(OperationFingerprint)} when blank). Used only for clusters that serve
   * no probed component, such as a migration target.
   */
  private String fallbackProbeIndex(OperationFingerprint op, ClusterConnection connection) {
    ElasticSearchConfiguration config = connection.getConfig();
    String prefix =
        config == null || config.getIndex() == null ? null : config.getIndex().getPrefix();
    if ((prefix == null || prefix.isBlank()) && indexConvention != null) {
      prefix = indexConvention.getPrefix(op).orElse(null);
    }
    String token =
        prefix == null || prefix.isBlank() ? "" : prefix.trim().toLowerCase(Locale.ROOT) + "_";
    return token + Constants.SYSTEM_METADATA_SERVICE_INDEX;
  }

  private static ResponseEntity<String> probeCluster(
      String probeIndex, SearchClientShim<?> client, OperationFingerprint op) {
    try {
      SearchResponse response = client.search(op, probeRequest(probeIndex), RequestOptions.DEFAULT);
      if (response == null) {
        return unhealthy("no search response from index " + probeIndex);
      }
      boolean healthy = !response.isTimedOut() && response.getFailedShards() == 0;
      String body =
          String.format(
              "index=%s, shards=%d/%d, failed=%d, timedOut=%s",
              probeIndex,
              response.getSuccessfulShards(),
              response.getTotalShards(),
              response.getFailedShards(),
              response.isTimedOut());
      return healthy ? ResponseEntity.ok(body) : unhealthy(body);
    } catch (Exception e) {
      return unhealthy(e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
    }
  }

  /**
   * Matches no documents, so the probe checks reachability, authorization and shard health without
   * reading data. Lenient index options make a not-yet-created index report zero shards instead of
   * failing, so the probe passes before bootstrap creates indices.
   */
  private static SearchRequest probeRequest(String probeIndex) {
    SearchSourceBuilder source =
        new SearchSourceBuilder()
            .query(new MatchNoneQueryBuilder())
            .size(0)
            .trackTotalHits(false)
            .fetchSource(false);
    return new SearchRequest(probeIndex)
        .source(source)
        .indicesOptions(IndicesOptions.lenientExpandOpen());
  }

  private static ResponseEntity<String> unhealthy(String body) {
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(body);
  }
}

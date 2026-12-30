package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.search.elasticsearch.client.shim.SearchClientShimUtil.ShimConfigurationBuilder;
import com.linkedin.metadata.search.elasticsearch.client.shim.SearchConnectionPoolMetrics;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim.SearchEngineType;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim.ShimConfiguration;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestClient;
import org.testng.annotations.Test;

/**
 * Verifies HTTP connection pool isolation, maxTotal sizing (>20), metrics registration, and close
 * lifecycle for split read/write pools.
 */
public class SearchClientShimPoolIsolationTest {

  private static final String EMPTY_SEARCH_RESPONSE =
      "{\"took\":1,\"timed_out\":false,\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0},\"hits\":{\"total\":{\"value\":0,\"relation\":\"eq\"},\"hits\":[]}}";
  private static final String EMPTY_BULK_RESPONSE = "{\"took\":1,\"errors\":false,\"items\":[]}";

  @Test
  public void readPoolIsolatesSearchesWhenWritePoolIsSaturated() throws Exception {
    CountDownLatch bulkEntered = new CountDownLatch(2);
    CountDownLatch releaseBulk = new CountDownLatch(1);
    HttpServer server = startBlockingBulkServer(bulkEntered, releaseBulk);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try {
      int port = server.getAddress().getPort();
      ShimConfiguration splitConfig =
          new ShimConfigurationBuilder()
              .withEngineType(SearchEngineType.OPENSEARCH_2)
              .withHost("127.0.0.1")
              .withPort(port)
              .withThreadCount(2)
              .withConnectionRequestTimeout(500)
              .withSocketTimeout(10_000)
              .withReadPoolSettings(new ShimConfiguration.ReadPoolSettings(2, 4, 500, 5_000))
              .build();

      try (OpenSearchSearchClientShim shim = new OpenSearchSearchClientShim(splitConfig)) {
        Future<?> b1 = callers.submit(() -> sendBlockingBulk(shim));
        Future<?> b2 = callers.submit(() -> sendBlockingBulk(shim));
        assertTrue(
            bulkEntered.await(5, TimeUnit.SECONDS), "Both bulk writes should occupy write pool");

        // Search uses the dedicated read pool and must succeed while the write pool is full.
        SearchResponse response =
            shim.search(
                OperationFingerprint.EMPTY, new SearchRequest("idx"), RequestOptions.DEFAULT);
        assertEquals(response.getHits().getTotalHits().value, 0L);

        releaseBulk.countDown();
        b1.get(5, TimeUnit.SECONDS);
        b2.get(5, TimeUnit.SECONDS);
      }
    } finally {
      releaseBulk.countDown();
      callers.shutdownNow();
      server.stop(0);
    }
  }

  @Test
  public void sharedPoolTimesOutSearchWhenWritePoolIsSaturated() throws Exception {
    CountDownLatch bulkEntered = new CountDownLatch(2);
    CountDownLatch releaseBulk = new CountDownLatch(1);
    HttpServer server = startBlockingBulkServer(bulkEntered, releaseBulk);
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try {
      int port = server.getAddress().getPort();
      ShimConfiguration sharedConfig =
          new ShimConfigurationBuilder()
              .withEngineType(SearchEngineType.OPENSEARCH_2)
              .withHost("127.0.0.1")
              .withPort(port)
              .withThreadCount(2)
              .withConnectionRequestTimeout(300)
              .withSocketTimeout(10_000)
              .build();

      try (OpenSearchSearchClientShim shim = new OpenSearchSearchClientShim(sharedConfig)) {
        Future<?> b1 = callers.submit(() -> sendBlockingBulk(shim));
        Future<?> b2 = callers.submit(() -> sendBlockingBulk(shim));
        assertTrue(
            bulkEntered.await(5, TimeUnit.SECONDS), "Both bulk writes should occupy shared pool");

        Throwable thrown =
            expectThrows(
                Throwable.class,
                () ->
                    shim.search(
                        OperationFingerprint.EMPTY,
                        new SearchRequest("idx"),
                        RequestOptions.DEFAULT));
        assertTrue(
            hasTimeoutCause(thrown),
            "Expected TimeoutException cause when shared pool is saturated, got: " + thrown);

        releaseBulk.countDown();
        b1.get(5, TimeUnit.SECONDS);
        b2.get(5, TimeUnit.SECONDS);
      }
    } finally {
      releaseBulk.countDown();
      callers.shutdownNow();
      server.stop(0);
    }
  }

  @Test
  public void maxTotalExceedsApacheDefaultOf20ForBothShims() throws Exception {
    ShimConfiguration osConfig =
        new ShimConfigurationBuilder()
            .withEngineType(SearchEngineType.OPENSEARCH_2)
            .withHost("localhost")
            .withPort(9200)
            .withThreadCount(25)
            .withConnectionRequestTimeout(1000)
            .withSocketTimeout(5000)
            .withReadPoolSettings(new ShimConfiguration.ReadPoolSettings(4, 32, 1000, 5000))
            .build();

    try (OpenSearchSearchClientShim osShim = new OpenSearchSearchClientShim(osConfig)) {
      assertTrue(osShim.hasSeparateReadPool());
      assertEquals(osShim.getWriteConnectionManager().getMaxTotal(), 25);
      assertEquals(osShim.getWriteConnectionManager().getDefaultMaxPerRoute(), 25);
      assertEquals(osShim.getReadConnectionManager().getMaxTotal(), 32);
      assertEquals(osShim.getReadConnectionManager().getDefaultMaxPerRoute(), 32);
    }

    ShimConfiguration es8Config =
        new ShimConfigurationBuilder(osConfig)
            .withEngineType(SearchEngineType.ELASTICSEARCH_8)
            .build();

    try (Es8SearchClientShim es8Shim = new Es8SearchClientShim(es8Config, new ObjectMapper())) {
      assertTrue(es8Shim.hasSeparateReadPool());
      assertEquals(es8Shim.getWriteConnectionManager().getMaxTotal(), 25);
      assertEquals(es8Shim.getWriteConnectionManager().getDefaultMaxPerRoute(), 25);
      assertEquals(es8Shim.getReadConnectionManager().getMaxTotal(), 32);
      assertEquals(es8Shim.getReadConnectionManager().getDefaultMaxPerRoute(), 32);
    }
  }

  @Test
  public void disabledReadPoolCreatesSingleClientAndSharedMetrics() throws Exception {
    ShimConfiguration config =
        new ShimConfigurationBuilder()
            .withEngineType(SearchEngineType.OPENSEARCH_2)
            .withHost("localhost")
            .withPort(9200)
            .withThreadCount(2)
            .withConnectionRequestTimeout(1000)
            .withSocketTimeout(5000)
            .build();

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try (OpenSearchSearchClientShim shim = new OpenSearchSearchClientShim(config)) {
      assertFalse(shim.hasSeparateReadPool());
      assertNull(shim.getReadConnectionManager());
      assertNotNull(shim.getWriteConnectionManager());

      shim.registerConnectionPoolMetrics(registry, "primary");
      for (String state : List.of("leased", "waiting")) {
        assertEquals(
            registry
                .get(SearchConnectionPoolMetrics.CONNECTIONS_METRIC)
                .tags(
                    "cluster",
                    "primary",
                    "pool",
                    SearchConnectionPoolMetrics.POOL_SHARED,
                    "state",
                    state)
                .gauge()
                .value(),
            0.0);
      }
      assertEquals(
          registry
              .get(SearchConnectionPoolMetrics.LEASE_WAIT_METRIC)
              .tags("cluster", "primary", "pool", SearchConnectionPoolMetrics.POOL_SHARED)
              .timer()
              .count(),
          0L);
    }
  }

  @Test
  public void enabledReadPoolRegistersReadAndWriteMetricsOnceEach() throws Exception {
    ShimConfiguration config =
        new ShimConfigurationBuilder()
            .withEngineType(SearchEngineType.OPENSEARCH_2)
            .withHost("localhost")
            .withPort(9200)
            .withThreadCount(2)
            .withConnectionRequestTimeout(1000)
            .withSocketTimeout(5000)
            .withReadPoolSettings(new ShimConfiguration.ReadPoolSettings(2, 4, 1000, 5000))
            .build();

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try (OpenSearchSearchClientShim shim = new OpenSearchSearchClientShim(config)) {
      shim.registerConnectionPoolMetrics(registry, "primary");
      for (String pool :
          List.of(SearchConnectionPoolMetrics.POOL_READ, SearchConnectionPoolMetrics.POOL_WRITE)) {
        for (String state : List.of("leased", "waiting")) {
          assertEquals(
              registry
                  .get(SearchConnectionPoolMetrics.CONNECTIONS_METRIC)
                  .tags("cluster", "primary", "pool", pool, "state", state)
                  .gauge()
                  .value(),
              0.0);
        }
        assertEquals(
            registry
                .get(SearchConnectionPoolMetrics.LEASE_WAIT_METRIC)
                .tags("cluster", "primary", "pool", pool)
                .timer()
                .count(),
            0L);
      }
    }
  }

  @Test
  public void closeClosesBothClientsEvenWhenFirstFailsAndClosesSharedOnce() throws Exception {
    // OpenSearch split: read throws, write still closes
    RestClient osRead = mock(RestClient.class);
    RestClient osWrite = mock(RestClient.class);
    doThrow(new IOException("read-close-fail")).when(osRead).close();
    OpenSearchSearchClientShim osSplit = OpenSearchSearchClientShim.forTest(osRead, osWrite, null);
    assertThrows(IOException.class, osSplit::close);
    verify(osRead, times(1)).close();
    verify(osWrite, times(1)).close();

    // OpenSearch shared: closes once
    RestClient osSharedClient = mock(RestClient.class);
    OpenSearchSearchClientShim osShared = OpenSearchSearchClientShim.forTest(osSharedClient);
    osShared.close();
    verify(osSharedClient, times(1)).close();

    // ES8 split: read throws, write still shuts down
    ElasticsearchClient esRead = mock(ElasticsearchClient.class);
    ElasticsearchClient esWrite = mock(ElasticsearchClient.class);
    doThrow(new RuntimeException("read-shutdown-fail")).when(esRead).shutdown();
    Es8SearchClientShim esSplit = Es8SearchClientShim.forTest(esRead, esWrite);
    assertThrows(RuntimeException.class, esSplit::close);
    verify(esRead, times(1)).shutdown();
    verify(esWrite, times(1)).shutdown();

    // ES8 shared: shuts down once
    ElasticsearchClient esSharedClient = mock(ElasticsearchClient.class);
    Es8SearchClientShim esShared = Es8SearchClientShim.forTest(esSharedClient);
    esShared.close();
    verify(esSharedClient, times(1)).shutdown();
  }

  private static boolean hasTimeoutCause(Throwable t) {
    Throwable cur = t;
    while (cur != null) {
      if (cur instanceof TimeoutException) {
        return true;
      }
      cur = cur.getCause();
    }
    return false;
  }

  private static void sendBlockingBulk(SearchClientShim<?> shim) {
    try {
      shim.performLowLevelRequest(OperationFingerprint.EMPTY, new Request("POST", "/_bulk"));
    } catch (IOException ignored) {
      // Expected if test tears down early
    }
  }

  private static HttpServer startBlockingBulkServer(
      CountDownLatch bulkEntered, CountDownLatch releaseBulk) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setExecutor(Executors.newCachedThreadPool());
    server.createContext(
        "/_bulk",
        exchange -> {
          bulkEntered.countDown();
          try {
            releaseBulk.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          byte[] body = EMPTY_BULK_RESPONSE.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json; charset=UTF-8");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.createContext(
        "/",
        exchange -> {
          byte[] body = EMPTY_SEARCH_RESPONSE.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json; charset=UTF-8");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.start();
    return server;
  }
}

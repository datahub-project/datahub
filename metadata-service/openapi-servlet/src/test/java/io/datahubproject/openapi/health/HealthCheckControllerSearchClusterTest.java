package io.datahubproject.openapi.health;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.config.HealthCheckConfiguration;
import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.gms.factory.search.SearchClusterRegistry.ClusterConnection;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import java.io.IOException;
import java.util.List;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.Test;

public class HealthCheckControllerSearchClusterTest {

  @Test
  public void uniqueConnectionsAreProbedAndUnhealthyClusterFailsTheCheck() throws Exception {
    SearchClientShim<?> primary = mock(SearchClientShim.class);
    SearchClientShim<?> secondary = mock(SearchClientShim.class);
    doReturn(response(false, 0, 1)).when(primary).search(any(), any(), any());
    doReturn(response(false, 1, 1)).when(secondary).search(any(), any(), any());

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections())
        .thenReturn(List.of(connection("primary", primary), connection("secondary", secondary)));

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);
    ReflectionTestUtils.setField(controller, "elasticClient", mock(SearchClientShim.class));

    ResponseEntity<String> response = controller.getElasticDebugWithCache();
    assertEquals(response.getStatusCode(), HttpStatus.SERVICE_UNAVAILABLE);
    assertTrue(response.getBody().contains("primary="));
    assertTrue(response.getBody().contains("secondary="));
    verify(primary, times(1)).search(any(), any(), any());
    verify(secondary, times(1)).search(any(), any(), any());
  }

  @Test
  public void sharedClientIsProbedOnce() throws Exception {
    SearchClientShim<?> shared = mock(SearchClientShim.class);
    doReturn(response(false, 0, 1)).when(shared).search(any(), any(), any());

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections()).thenReturn(List.of(connection("primary", shared)));

    SearchClientShim<?> unusedPrimaryBean = mock(SearchClientShim.class);
    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);
    ReflectionTestUtils.setField(controller, "elasticClient", unusedPrimaryBean);

    ResponseEntity<String> response = controller.getElasticDebugWithCache();
    assertEquals(response.getStatusCode(), HttpStatus.OK);
    verify(shared, times(1)).search(any(), any(), any());
    verify(unusedPrimaryBean, never()).search(any(), any(), any());
  }

  @Test
  public void emptyClusterBeforeBootstrapIsHealthy() throws Exception {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    doReturn(response(false, 0, 0)).when(client).search(any(), any(), any());

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections()).thenReturn(List.of(connection("primary", client)));

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);

    assertEquals(controller.getElasticDebugWithCache().getStatusCode(), HttpStatus.OK);
  }

  @Test
  public void shardFailureFailsTheCheck() throws Exception {
    assertUnhealthy(response(false, 1, 3));
  }

  @Test
  public void timedOutSearchFailsTheCheck() throws Exception {
    assertUnhealthy(response(true, 0, 1));
  }

  @Test
  public void nullSearchResponseFailsTheCheck() throws Exception {
    assertUnhealthy(null);
  }

  @Test
  public void ioExceptionFailsTheCheckWithClusterName() throws Exception {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    when(client.search(any(), any(), any())).thenThrow(new IOException("forbidden"));

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections()).thenReturn(List.of(connection("primary", client)));

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);

    ResponseEntity<String> response = controller.getElasticDebugWithCache();
    assertEquals(response.getStatusCode(), HttpStatus.SERVICE_UNAVAILABLE);
    assertTrue(response.getBody().contains("primary=forbidden"));
  }

  @Test
  public void probeSearchesOneIndexWithoutHitsUnderLenientOptions() throws Exception {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    doReturn(response(false, 0, 1)).when(client).search(any(), any(), any());

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections()).thenReturn(List.of(connection("primary", client)));

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);

    controller.getElasticDebugWithCache();

    SearchRequest sent = capturedRequest(client);
    assertEquals(sent.indices(), new String[] {Constants.SYSTEM_METADATA_SERVICE_INDEX});
    assertEquals(sent.source().size(), 0);
    assertFalse(sent.source().fetchSource().fetchSource());
    assertTrue(sent.indicesOptions().ignoreUnavailable());
    assertTrue(sent.indicesOptions().allowNoIndices());
  }

  @Test
  public void probeUsesRoutedComponentIndexWithPrefix() throws Exception {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    doReturn(response(false, 0, 1)).when(client).search(any(), any(), any());

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections()).thenReturn(List.of(connection("primary", client)));
    doReturn(client).when(registry).clientFor(SearchComponent.SYSTEM_METADATA);

    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getIndexName(
            any(OperationFingerprint.class),
            eq(SearchComponent.SYSTEM_METADATA),
            eq(Constants.SYSTEM_METADATA_SERVICE_INDEX)))
        .thenReturn("acme_system_metadata_service_v1");

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);
    ReflectionTestUtils.setField(controller, "indexConvention", indexConvention);

    controller.getElasticDebugWithCache();

    assertEquals(
        capturedRequest(client).indices(), new String[] {"acme_system_metadata_service_v1"});
  }

  @Test
  public void fallbackProbeNormalizesClusterPrefixAndUsesConventionWhenBlank() throws Exception {
    SearchClientShim<?> prefixedClient = mock(SearchClientShim.class);
    SearchClientShim<?> blankClient = mock(SearchClientShim.class);
    doReturn(response(false, 0, 1)).when(prefixedClient).search(any(), any(), any());
    doReturn(response(false, 0, 1)).when(blankClient).search(any(), any(), any());

    ElasticSearchConfiguration prefixedConfig =
        ElasticSearchConfiguration.builder()
            .index(
                com.linkedin.metadata.config.search.IndexConfiguration.builder()
                    .prefix("  Prod ")
                    .build())
            .build();
    ElasticSearchConfiguration blankConfig =
        ElasticSearchConfiguration.builder()
            .index(
                com.linkedin.metadata.config.search.IndexConfiguration.builder()
                    .prefix(" ")
                    .build())
            .build();

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections())
        .thenReturn(
            List.of(
                new ClusterConnection(
                    "targetA",
                    prefixedConfig,
                    prefixedClient,
                    mock(ESBulkProcessor.class),
                    mock(ESIndexBuilder.class)),
                new ClusterConnection(
                    "targetB",
                    blankConfig,
                    blankClient,
                    mock(ESBulkProcessor.class),
                    mock(ESIndexBuilder.class))));

    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getPrefix(any(OperationFingerprint.class)))
        .thenReturn(java.util.Optional.of("tenant"));

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);
    ReflectionTestUtils.setField(controller, "indexConvention", indexConvention);

    assertEquals(controller.getElasticDebugWithCache().getStatusCode(), HttpStatus.OK);
    assertEquals(
        capturedRequest(prefixedClient).indices(),
        new String[] {"prod_system_metadata_service_v1"});
    assertEquals(
        capturedRequest(blankClient).indices(), new String[] {"tenant_system_metadata_service_v1"});
  }

  @Test
  public void probePassesSystemOperationContextToSearchClient() throws Exception {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    doReturn(response(false, 0, 1)).when(client).search(any(), any(), any());

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections()).thenReturn(List.of(connection("primary", client)));

    io.datahubproject.metadata.context.OperationContext sysCtx =
        mock(io.datahubproject.metadata.context.OperationContext.class);

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);
    ReflectionTestUtils.setField(controller, "systemOperationContext", sysCtx);

    assertEquals(controller.getElasticDebugWithCache().getStatusCode(), HttpStatus.OK);
    verify(client).search(eq(sysCtx), any(SearchRequest.class), any());
  }

  private static void assertUnhealthy(SearchResponse searchResponse) throws Exception {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    when(client.search(any(), any(), any())).thenReturn(searchResponse);

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.uniqueConnections()).thenReturn(List.of(connection("primary", client)));

    HealthCheckController controller = controller();
    ReflectionTestUtils.setField(controller, "searchClusterRegistry", registry);

    assertEquals(
        controller.getElasticDebugWithCache().getStatusCode(), HttpStatus.SERVICE_UNAVAILABLE);
  }

  private static SearchRequest capturedRequest(SearchClientShim<?> client) throws IOException {
    ArgumentCaptor<SearchRequest> captor = ArgumentCaptor.forClass(SearchRequest.class);
    verify(client).search(any(), captor.capture(), any());
    return captor.getValue();
  }

  private static SearchResponse response(boolean timedOut, int failedShards, int totalShards) {
    SearchResponse response = mock(SearchResponse.class);
    when(response.isTimedOut()).thenReturn(timedOut);
    when(response.getFailedShards()).thenReturn(failedShards);
    when(response.getTotalShards()).thenReturn(totalShards);
    when(response.getSuccessfulShards()).thenReturn(totalShards - failedShards);
    return response;
  }

  private static HealthCheckController controller() {
    ConfigurationProvider config = mock(ConfigurationProvider.class);
    HealthCheckConfiguration healthCheck = mock(HealthCheckConfiguration.class);
    when(config.getHealthCheck()).thenReturn(healthCheck);
    when(healthCheck.getCacheDurationSeconds()).thenReturn(30);
    return new HealthCheckController(config);
  }

  private static ClusterConnection connection(String name, SearchClientShim<?> client) {
    return new ClusterConnection(
        name,
        mock(ElasticSearchConfiguration.class),
        client,
        mock(ESBulkProcessor.class),
        mock(ESIndexBuilder.class));
  }
}

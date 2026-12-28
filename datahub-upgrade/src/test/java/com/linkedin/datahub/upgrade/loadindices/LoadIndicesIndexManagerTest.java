package com.linkedin.datahub.upgrade.loadindices;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.metadata.config.SystemMetadataServiceConfig;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.shared.ElasticSearchIndexed;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.OngoingStubbing;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.core.rest.RestStatus;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LoadIndicesIndexManagerTest {

  private LoadIndicesIndexManager indexManager;
  private SearchClientShim<?> mockSearchClient;
  private IndexConvention mockIndexConvention;
  private ESIndexBuilder mockIndexBuilder;
  private OperationContext mockOpContext;

  @BeforeMethod
  public void setUp() {
    mockSearchClient = mock(SearchClientShim.class);
    mockIndexConvention = mock(IndexConvention.class);
    mockIndexBuilder = mock(ESIndexBuilder.class);
    mockOpContext = mock(OperationContext.class);
    when(mockIndexConvention.getPrefix(eq(mockOpContext))).thenReturn(Optional.of("datahub"));
    for (SearchComponent component : SearchComponent.values()) {
      when(mockIndexConvention.getPrefix(eq(mockOpContext), eq(component)))
          .thenReturn(Optional.of("datahub"));
    }
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(SearchComponent.GRAPH), eq(ElasticSearchGraphService.INDEX_NAME)))
        .thenReturn("datahub_graph_service_v1");
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext),
            eq(SearchComponent.SYSTEM_METADATA),
            eq(ElasticSearchSystemMetadataService.INDEX_NAME)))
        .thenReturn("datahub_system_metadata_service_v1");
    when(mockIndexConvention.getAllSemanticEntityIndicesPattern(eq(mockOpContext)))
        .thenReturn("datahub_*index_v2_semantic");

    // Create a fresh instance for each test to avoid state accumulation
    indexManager =
        new LoadIndicesIndexManager(
            mockSearchClient, mockIndexConvention, mockIndexBuilder, defaultIndexedServices());
  }

  /** The default deployment: graph and system metadata both on Elasticsearch. */
  private List<ElasticSearchIndexed> defaultIndexedServices() {
    return List.of(esGraphService(), esSystemMetadataService());
  }

  private ElasticSearchGraphService esGraphService() {
    return new ElasticSearchGraphService(
        mock(LineageRegistry.class),
        mock(ESBulkProcessor.class),
        mockIndexConvention,
        mock(ESGraphWriteDAO.class),
        mock(ESGraphQueryDAO.class),
        mockIndexBuilder,
        "MD5");
  }

  private ElasticSearchSystemMetadataService esSystemMetadataService() {
    return new ElasticSearchSystemMetadataService(
        mock(ESBulkProcessor.class),
        mockIndexConvention,
        mock(ESSystemMetadataDAO.class),
        mockIndexBuilder,
        "MD5",
        mock(SystemMetadataServiceConfig.class));
  }

  private static GetIndexResponse response(String... indices) {
    GetIndexResponse response = mock(GetIndexResponse.class);
    when(response.getIndices()).thenReturn(indices);
    return response;
  }

  private OngoingStubbing<GetIndexResponse> whenGetIndex(SearchClientShim<?> client)
      throws IOException {
    return when(
        client.getIndex(eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)));
  }

  private OngoingStubbing<ReindexConfig> whenReindexStateBuilt() throws IOException {
    return when(
        mockIndexBuilder.buildReindexState(
            any(OperationContext.class), any(String.class), any(Map.class), any(Map.class)));
  }

  private static void stubReindexState(
      ESIndexBuilder builder, String indexName, ReindexConfig config) throws IOException {
    when(builder.buildReindexState(any(OperationContext.class), eq(indexName), any(), any()))
        .thenReturn(config);
  }

  private static ReindexConfig reindexConfig(String name, String refreshInterval, int replicas) {
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.name()).thenReturn(name);
    when(config.targetSettings())
        .thenReturn(
            Map.of(
                "index",
                Map.of(
                    ESIndexBuilder.REFRESH_INTERVAL,
                    refreshInterval,
                    ESIndexBuilder.NUMBER_OF_REPLICAS,
                    replicas)));
    return config;
  }

  private void stubIndexConvention() {
    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchGraphService.INDEX_NAME)))
        .thenReturn("datahub_graph_service_v1");
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchSystemMetadataService.INDEX_NAME)))
        .thenReturn("datahub_system_metadata_service_v1");
  }

  /** Every lookup finds the dataset index, and every config built for it is the same one. */
  private void manageOnlyDatasetIndex() throws IOException {
    GetIndexResponse response = response("datahub_dataset_v2");
    whenGetIndex(mockSearchClient).thenReturn(response);
    ReindexConfig config = reindexConfig("datahub_dataset_v2", "3s", 1);
    whenReindexStateBuilt().thenReturn(config);
  }

  @Test
  public void testConstructor() {
    assertNotNull(indexManager);
    assertFalse(indexManager.isSettingsOptimized());
  }

  @Test
  public void testDiscoverDataHubIndexConfigs() throws IOException {
    // Mock entity indices response
    GetIndexResponse mockEntityResponse =
        response("datahub_datasetindex_v2", "datahub_dashboardindex_v2", "datahub_chartindex_v2");

    // Mock graph service index response
    GetIndexResponse mockGraphResponse = response("datahub_graph_service_v1");

    // Mock system metadata index response
    GetIndexResponse mockSystemMetadataResponse = response("datahub_system_metadata_service_v1");

    GetIndexResponse mockSemanticResponse = response("datahub_datasetindex_v2_semantic");

    // Mock the search client to return different responses for different indices
    whenGetIndex(mockSearchClient)
        .thenReturn(mockEntityResponse)
        .thenReturn(mockGraphResponse)
        .thenReturn(mockSystemMetadataResponse)
        .thenReturn(mockSemanticResponse);

    // Mock index convention patterns
    stubIndexConvention();

    // Mock ESIndexBuilder to return ReindexConfig objects
    ReindexConfig mockConfig1 = reindexConfig("datahub_datasetindex_v2", "3s", 1);
    ReindexConfig mockConfig2 = reindexConfig("datahub_dashboardindex_v2", "3s", 1);
    ReindexConfig mockConfig3 = reindexConfig("datahub_chartindex_v2", "3s", 1);
    ReindexConfig mockConfig4 = reindexConfig("datahub_graph_service_v1", "3s", 1);
    ReindexConfig mockConfig5 = reindexConfig("datahub_system_metadata_service_v1", "3s", 1);
    ReindexConfig mockConfig6 = reindexConfig("datahub_datasetindex_v2_semantic", "3s", 1);

    whenReindexStateBuilt()
        .thenReturn(mockConfig1)
        .thenReturn(mockConfig2)
        .thenReturn(mockConfig3)
        .thenReturn(mockConfig4)
        .thenReturn(mockConfig5)
        .thenReturn(mockConfig6);

    var result = indexManager.discoverDataHubIndexConfigs(mockOpContext);
    // Propagation: discovery must use the exact operation context it was given, not a fabricated
    // one.
    verify(mockIndexConvention).getAllEntityIndicesPatterns(eq(mockOpContext));
    verify(mockIndexConvention).getAllSemanticEntityIndicesPattern(eq(mockOpContext));

    assertNotNull(result);
    assertEquals(result.size(), 6);
    assertTrue(result.stream().anyMatch(c -> c.name().equals("datahub_datasetindex_v2")));
    assertTrue(result.stream().anyMatch(c -> c.name().equals("datahub_dashboardindex_v2")));
    assertTrue(result.stream().anyMatch(c -> c.name().equals("datahub_chartindex_v2")));
    assertTrue(result.stream().anyMatch(c -> c.name().equals("datahub_graph_service_v1")));
    assertTrue(
        result.stream().anyMatch(c -> c.name().equals("datahub_system_metadata_service_v1")));
    assertTrue(result.stream().anyMatch(c -> c.name().equals("datahub_datasetindex_v2_semantic")));

    // The global indices come from the Elasticsearch services, in the order previously hard-coded.
    ArgumentCaptor<GetIndexRequest> requests = ArgumentCaptor.forClass(GetIndexRequest.class);
    verify(mockSearchClient, times(4))
        .getIndex(eq(mockOpContext), requests.capture(), any(RequestOptions.class));
    assertEquals(
        requests.getAllValues().stream().map(r -> r.indices()[0]).toList(),
        List.of(
            "datahub_*index_v2",
            "datahub_graph_service_v1",
            "datahub_system_metadata_service_v1",
            "datahub_*index_v2_semantic"));
  }

  @Test
  public void testAMissingGlobalIndexDoesNotStopDiscoveryOfTheOthers() throws IOException {
    // The graph index is not created yet (first LoadIndices against a fresh cluster): the system
    // metadata index is still managed.
    stubGetIndex(null);
    ReindexConfig systemMetadataConfig = stubReindexState("datahub_system_metadata_service_v1");

    List<ReindexConfig> configs = indexManager.discoverDataHubIndexConfigs(mockOpContext);

    assertEquals(configs, List.of(systemMetadataConfig));
  }

  @Test
  public void testAGlobalIndexWhoseConfigCannotBeBuiltIsLeftUnmanaged() throws IOException {
    // Its settings are not touched, so there is nothing to restore; the other global index is.
    stubGetIndex(new String[] {"datahub_graph_service_v1"});
    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), eq("datahub_graph_service_v1"), any(), any()))
        .thenThrow(new IOException("mapping read failed"));
    ReindexConfig systemMetadataConfig = stubReindexState("datahub_system_metadata_service_v1");

    List<ReindexConfig> configs = indexManager.discoverDataHubIndexConfigs(mockOpContext);

    assertEquals(configs, List.of(systemMetadataConfig));
  }

  /**
   * Entity and semantic patterns match nothing and the system metadata index exists. The graph
   * lookup returns {@code graphIndices}; null means the graph index does not exist.
   */
  private void stubGetIndex(String[] graphIndices) throws IOException {
    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenAnswer(
            invocation -> {
              String requested = ((GetIndexRequest) invocation.getArgument(1)).indices()[0];
              if (requested.equals("datahub_graph_service_v1") && graphIndices == null) {
                throw new OpenSearchStatusException(
                    "index_not_found_exception", RestStatus.NOT_FOUND);
              }
              String[] indices =
                  switch (requested) {
                    case "datahub_graph_service_v1" -> graphIndices;
                    case "datahub_system_metadata_service_v1" -> new String[] {requested};
                    default -> new String[0];
                  };
              GetIndexResponse response = mock(GetIndexResponse.class);
              when(response.getIndices()).thenReturn(indices);
              return response;
            });
  }

  private ReindexConfig stubReindexState(String indexName) throws IOException {
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.name()).thenReturn(indexName);
    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), eq(indexName), any(), any()))
        .thenReturn(config);
    return config;
  }

  @Test
  public void testGraphIndexNotManagedWhenGraphServiceIsNotOnElasticsearch() throws IOException {
    // A graph on another backend (e.g. Neo4j) is not ElasticSearchIndexed, so only the system
    // metadata service contributes a global index.
    LoadIndicesIndexManager nonEsGraphManager =
        new LoadIndicesIndexManager(
            mockSearchClient,
            mockIndexConvention,
            mockIndexBuilder,
            List.of(esSystemMetadataService()));

    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));
    GetIndexResponse emptyResponse = response();
    whenGetIndex(mockSearchClient).thenReturn(emptyResponse);

    nonEsGraphManager.discoverDataHubIndexConfigs(mockOpContext);

    ArgumentCaptor<GetIndexRequest> requests = ArgumentCaptor.forClass(GetIndexRequest.class);
    verify(mockSearchClient, times(3))
        .getIndex(eq(mockOpContext), requests.capture(), any(RequestOptions.class));
    assertEquals(
        requests.getAllValues().stream().map(r -> r.indices()[0]).toList(),
        List.of(
            "datahub_*index_v2",
            "datahub_system_metadata_service_v1",
            "datahub_*index_v2_semantic"));
  }

  @Test
  public void testDiscoverDataHubIndexConfigsWithIOException() throws IOException {
    // Mock getAllEntityIndicesPatterns to return a pattern so the loop executes
    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));

    // Mock IOException
    whenGetIndex(mockSearchClient).thenThrow(new IOException("Connection failed"));

    assertThrows(IOException.class, () -> indexManager.discoverDataHubIndexConfigs(mockOpContext));
  }

  @Test
  public void testOptimizeForBulkOperations() throws IOException {
    // Mock discoverDataHubIndexConfigs behavior
    manageOnlyDatasetIndex();

    // Mock update settings
    when(mockSearchClient.updateIndexSettings(
            eq(mockOpContext), any(UpdateSettingsRequest.class), any(RequestOptions.class)))
        .thenReturn(null);

    indexManager.optimizeForBulkOperations(mockOpContext);

    assertTrue(indexManager.isSettingsOptimized());
  }

  @Test
  public void testOptimizeForBulkOperationsWithIOException() throws IOException {
    // Mock getAllEntityIndicesPatterns to return a pattern so the loop executes
    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));

    // Mock IOException during discovery
    whenGetIndex(mockSearchClient).thenThrow(new IOException("Discovery failed"));

    assertThrows(IOException.class, () -> indexManager.optimizeForBulkOperations(mockOpContext));
  }

  @Test
  public void testRestoreFromConfiguration() throws IOException {
    // First optimize settings to set up state
    manageOnlyDatasetIndex();

    // Mock update settings
    when(mockSearchClient.updateIndexSettings(
            eq(mockOpContext), any(UpdateSettingsRequest.class), any(RequestOptions.class)))
        .thenReturn(null);

    // Optimize settings first
    indexManager.optimizeForBulkOperations(mockOpContext);
    assertTrue(indexManager.isSettingsOptimized());

    // Now test restore
    indexManager.restoreFromConfiguration(mockOpContext);

    assertFalse(indexManager.isSettingsOptimized());
  }

  @Test
  public void testRestoreFromConfigurationWithIOException() throws IOException {
    // Set up state first
    manageOnlyDatasetIndex();

    // Mock ESIndexBuilder methods to throw IOException during restore
    doNothing()
        .when(mockIndexBuilder)
        .setIndexRefreshInterval(any(OperationContext.class), any(String.class), any(String.class));
    doNothing()
        .when(mockIndexBuilder)
        .tweakReplicas(any(OperationContext.class), any(ReindexConfig.class), any(Boolean.class));
    doThrow(new IOException("Update failed"))
        .when(mockIndexBuilder)
        .setIndexReplicaCount(any(OperationContext.class), any(String.class), any(Integer.class));

    // Optimize settings first
    indexManager.optimizeForBulkOperations(mockOpContext);
    assertTrue(indexManager.isSettingsOptimized());

    // Now test restore
    assertThrows(
        RuntimeException.class, () -> indexManager.restoreFromConfiguration(mockOpContext));
  }

  @Test
  public void testOptimizeForBulkOperationsManagesBothRefreshAndReplicas() throws IOException {
    // Mock responses for index discovery
    GetIndexResponse mockEntityResponse = response("datahub_datasetindex_v2");

    GetIndexResponse mockGraphResponse = response();
    GetIndexResponse mockSystemMetadataResponse = response();

    GetIndexResponse mockSemanticResponse = response();

    whenGetIndex(mockSearchClient)
        .thenReturn(mockEntityResponse)
        .thenReturn(mockGraphResponse)
        .thenReturn(mockSystemMetadataResponse)
        .thenReturn(mockSemanticResponse);

    // Mock index convention patterns
    stubIndexConvention();

    // Mock ESIndexBuilder to return ReindexConfig objects
    ReindexConfig mockConfig = reindexConfig("datahub_datasetindex_v2", "3s", 1);
    whenReindexStateBuilt().thenReturn(mockConfig);

    // Mock ESIndexBuilder methods instead of SearchClientShim
    doNothing()
        .when(mockIndexBuilder)
        .setIndexRefreshInterval(any(OperationContext.class), any(String.class), any(String.class));
    doNothing()
        .when(mockIndexBuilder)
        .tweakReplicas(any(OperationContext.class), any(ReindexConfig.class), any(Boolean.class));

    indexManager.optimizeForBulkOperations(mockOpContext);

    assertTrue(indexManager.isSettingsOptimized());

    // Verify that ESIndexBuilder methods were called
    verify(mockIndexBuilder, times(1))
        .setIndexRefreshInterval(mockOpContext, "datahub_datasetindex_v2", "-1");
    verify(mockIndexBuilder, times(1)).tweakReplicas(mockOpContext, mockConfig, false);
  }

  @Test
  public void testRestoreFromConfigurationWithPerIndexOverrides() throws IOException {
    // Mock entity indices response
    GetIndexResponse mockEntityResponse = response("datahub_dataset_v2", "datahub_dashboard_v2");

    // Mock graph service index response (empty)
    GetIndexResponse mockGraphResponse = response();

    // Mock system metadata index response (empty)
    GetIndexResponse mockSystemMetadataResponse = response();

    GetIndexResponse mockSemanticResponse = response();

    // Mock the search client to return different responses for different patterns
    whenGetIndex(mockSearchClient)
        .thenReturn(mockEntityResponse)
        .thenReturn(mockGraphResponse)
        .thenReturn(mockSystemMetadataResponse)
        .thenReturn(mockSemanticResponse);

    // Mock index convention patterns
    stubIndexConvention();

    // Mock ESIndexBuilder to return ReindexConfig with different per-index settings
    ReindexConfig mockConfig1 = reindexConfig("datahub_dataset_v2", "5s", 2);
    ReindexConfig mockConfig2 = reindexConfig("datahub_dashboard_v2", "10s", 0);

    whenReindexStateBuilt().thenReturn(mockConfig1).thenReturn(mockConfig2);

    // Mock ESIndexBuilder methods
    doNothing()
        .when(mockIndexBuilder)
        .setIndexRefreshInterval(any(OperationContext.class), any(String.class), any(String.class));
    doNothing()
        .when(mockIndexBuilder)
        .setIndexReplicaCount(any(OperationContext.class), any(String.class), any(Integer.class));
    doNothing()
        .when(mockIndexBuilder)
        .tweakReplicas(any(OperationContext.class), any(ReindexConfig.class), any(Boolean.class));

    // First optimize settings
    indexManager.optimizeForBulkOperations(mockOpContext);
    assertTrue(indexManager.isSettingsOptimized());

    // Now test restore with per-index overrides
    indexManager.restoreFromConfiguration(mockOpContext);

    assertFalse(indexManager.isSettingsOptimized());

    // Verify that ESIndexBuilder methods were called for both indices with their specific settings
    verify(mockIndexBuilder, times(1))
        .setIndexRefreshInterval(mockOpContext, "datahub_dataset_v2", "5s");
    verify(mockIndexBuilder, times(1)).setIndexReplicaCount(mockOpContext, "datahub_dataset_v2", 2);
    verify(mockIndexBuilder, times(1))
        .setIndexRefreshInterval(mockOpContext, "datahub_dashboard_v2", "10s");
    verify(mockIndexBuilder, times(1))
        .setIndexReplicaCount(mockOpContext, "datahub_dashboard_v2", 0);
  }

  @Test
  public void testDiscoverUsesOwningClusterClients() throws IOException {
    SearchClientShim<?> v2Client = mock(SearchClientShim.class);
    SearchClientShim<?> graphClient = mock(SearchClientShim.class);
    ESIndexBuilder v2Builder = mock(ESIndexBuilder.class);
    ESIndexBuilder graphBuilder = mock(ESIndexBuilder.class);
    ESIndexBuilder semanticBuilder = mock(ESIndexBuilder.class);
    doReturn(v2Client).when(v2Builder).getSearchClient();
    doReturn(graphClient).when(graphBuilder).getSearchClient();
    SearchClientShim<?> semanticClient = mock(SearchClientShim.class);
    doReturn(semanticClient).when(semanticBuilder).getSearchClient();

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.indexBuilderFor(SearchComponent.SEARCH_V2)).thenReturn(v2Builder);
    when(registry.indexBuilderFor(SearchComponent.GRAPH)).thenReturn(graphBuilder);
    when(registry.indexBuilderFor(SearchComponent.SYSTEM_METADATA)).thenReturn(mockIndexBuilder);
    when(registry.indexBuilderFor(SearchComponent.SEMANTIC)).thenReturn(semanticBuilder);
    doReturn(mockSearchClient).when(mockIndexBuilder).getSearchClient();

    GetIndexResponse entityResponse = response("datahub_datasetindex_v2");
    whenGetIndex(v2Client).thenReturn(entityResponse);

    GetIndexResponse graphResponse = response("datahub_graph_service_v1");
    whenGetIndex(graphClient).thenReturn(graphResponse);

    GetIndexResponse systemMetadataResponse = response();
    whenGetIndex(mockSearchClient).thenReturn(systemMetadataResponse);

    GetIndexResponse semanticResponse = response("datahub_datasetindex_v2_semantic");
    whenGetIndex(semanticClient).thenReturn(semanticResponse);

    stubIndexConvention();

    ReindexConfig entityConfig = mock(ReindexConfig.class);
    ReindexConfig graphConfig = mock(ReindexConfig.class);
    ReindexConfig semanticConfig = mock(ReindexConfig.class);
    stubReindexState(v2Builder, "datahub_datasetindex_v2", entityConfig);
    stubReindexState(graphBuilder, "datahub_graph_service_v1", graphConfig);
    stubReindexState(semanticBuilder, "datahub_datasetindex_v2_semantic", semanticConfig);

    LoadIndicesIndexManager splitManager =
        new LoadIndicesIndexManager(
            mockSearchClient,
            mockIndexConvention,
            mockIndexBuilder,
            defaultIndexedServices(),
            registry);

    List<ReindexConfig> configs = splitManager.discoverDataHubIndexConfigs(mockOpContext);
    assertEquals(configs.size(), 3);
    verify(v2Client)
        .getIndex(eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class));
    verify(graphClient)
        .getIndex(eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class));
    verify(semanticClient)
        .getIndex(eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class));
    verify(v2Builder)
        .buildReindexState(
            any(OperationContext.class), eq("datahub_datasetindex_v2"), any(), any());
    verify(graphBuilder)
        .buildReindexState(
            any(OperationContext.class), eq("datahub_graph_service_v1"), any(), any());
    verify(semanticBuilder)
        .buildReindexState(
            any(OperationContext.class), eq("datahub_datasetindex_v2_semantic"), any(), any());
  }

  @Test
  public void testUnrecognizedDiscoveredIndexIsAnError() throws IOException {
    SearchClientShim<?> v2Client = mock(SearchClientShim.class);
    ESIndexBuilder v2Builder = mock(ESIndexBuilder.class);
    doReturn(v2Client).when(v2Builder).getSearchClient();

    SearchClusterRegistry registry = mock(SearchClusterRegistry.class);
    when(registry.indexBuilderFor(SearchComponent.SEARCH_V2)).thenReturn(v2Builder);

    GetIndexResponse entityResponse = response("mystery_index");
    whenGetIndex(v2Client).thenReturn(entityResponse);

    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));

    LoadIndicesIndexManager splitManager =
        new LoadIndicesIndexManager(
            mockSearchClient,
            mockIndexConvention,
            mockIndexBuilder,
            defaultIndexedServices(),
            registry);

    assertThrows(
        IllegalArgumentException.class,
        () -> splitManager.discoverDataHubIndexConfigs(mockOpContext));
  }
}

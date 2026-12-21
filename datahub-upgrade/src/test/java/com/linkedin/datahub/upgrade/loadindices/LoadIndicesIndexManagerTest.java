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

  @Test
  public void testConstructor() {
    assertNotNull(indexManager);
    assertFalse(indexManager.isSettingsOptimized());
  }

  @Test
  public void testDiscoverDataHubIndexConfigs() throws IOException {
    // Mock entity indices response
    GetIndexResponse mockEntityResponse = mock(GetIndexResponse.class);
    String[] entityIndices = {
      "datahub_datasetindex_v2", "datahub_dashboardindex_v2", "datahub_chartindex_v2"
    };
    when(mockEntityResponse.getIndices()).thenReturn(entityIndices);

    // Mock graph service index response
    GetIndexResponse mockGraphResponse = mock(GetIndexResponse.class);
    String[] graphIndices = {"datahub_graph_service_v1"};
    when(mockGraphResponse.getIndices()).thenReturn(graphIndices);

    // Mock system metadata index response
    GetIndexResponse mockSystemMetadataResponse = mock(GetIndexResponse.class);
    String[] systemMetadataIndices = {"datahub_system_metadata_service_v1"};
    when(mockSystemMetadataResponse.getIndices()).thenReturn(systemMetadataIndices);

    GetIndexResponse mockSemanticResponse = mock(GetIndexResponse.class);
    String[] semanticIndices = {"datahub_datasetindex_v2_semantic"};
    when(mockSemanticResponse.getIndices()).thenReturn(semanticIndices);

    // Mock the search client to return different responses for different indices
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(mockEntityResponse)
        .thenReturn(mockGraphResponse)
        .thenReturn(mockSystemMetadataResponse)
        .thenReturn(mockSemanticResponse);

    // Mock index convention patterns
    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchGraphService.INDEX_NAME)))
        .thenReturn("datahub_graph_service_v1");
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchSystemMetadataService.INDEX_NAME)))
        .thenReturn("datahub_system_metadata_service_v1");

    // Mock ESIndexBuilder to return ReindexConfig objects
    ReindexConfig mockConfig1 = mock(ReindexConfig.class);
    ReindexConfig mockConfig2 = mock(ReindexConfig.class);
    ReindexConfig mockConfig3 = mock(ReindexConfig.class);
    ReindexConfig mockConfig4 = mock(ReindexConfig.class);
    ReindexConfig mockConfig5 = mock(ReindexConfig.class);
    ReindexConfig mockConfig6 = mock(ReindexConfig.class);

    when(mockConfig1.name()).thenReturn("datahub_datasetindex_v2");
    when(mockConfig2.name()).thenReturn("datahub_dashboardindex_v2");
    when(mockConfig3.name()).thenReturn("datahub_chartindex_v2");
    when(mockConfig4.name()).thenReturn("datahub_graph_service_v1");
    when(mockConfig5.name()).thenReturn("datahub_system_metadata_service_v1");
    when(mockConfig6.name()).thenReturn("datahub_datasetindex_v2_semantic");

    // Mock target settings for each config
    Map<String, Object> targetSettings1 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    Map<String, Object> targetSettings2 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    Map<String, Object> targetSettings3 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    Map<String, Object> targetSettings4 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    Map<String, Object> targetSettings5 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));

    when(mockConfig1.targetSettings()).thenReturn(targetSettings1);
    when(mockConfig2.targetSettings()).thenReturn(targetSettings2);
    when(mockConfig3.targetSettings()).thenReturn(targetSettings3);
    when(mockConfig4.targetSettings()).thenReturn(targetSettings4);
    when(mockConfig5.targetSettings()).thenReturn(targetSettings5);
    Map<String, Object> targetSettings6 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    when(mockConfig6.targetSettings()).thenReturn(targetSettings6);

    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), any(String.class), any(Map.class), any(Map.class)))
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
    GetIndexResponse emptyResponse = mock(GetIndexResponse.class);
    when(emptyResponse.getIndices()).thenReturn(new String[0]);
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(emptyResponse);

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
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenThrow(new IOException("Connection failed"));

    assertThrows(IOException.class, () -> indexManager.discoverDataHubIndexConfigs(mockOpContext));
  }

  @Test
  public void testOptimizeForBulkOperations() throws IOException {
    // Mock discoverDataHubIndexConfigs behavior
    GetIndexResponse mockResponse = mock(GetIndexResponse.class);
    String[] allIndices = {"datahub_dataset_v2"};
    when(mockResponse.getIndices()).thenReturn(allIndices);
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(mockResponse);

    // Mock ESIndexBuilder to return ReindexConfig objects
    ReindexConfig mockConfig = mock(ReindexConfig.class);
    when(mockConfig.name()).thenReturn("datahub_dataset_v2");
    Map<String, Object> targetSettings =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    when(mockConfig.targetSettings()).thenReturn(targetSettings);
    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), any(String.class), any(Map.class), any(Map.class)))
        .thenReturn(mockConfig);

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
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenThrow(new IOException("Discovery failed"));

    assertThrows(IOException.class, () -> indexManager.optimizeForBulkOperations(mockOpContext));
  }

  @Test
  public void testRestoreFromConfiguration() throws IOException {
    // First optimize settings to set up state
    GetIndexResponse mockResponse = mock(GetIndexResponse.class);
    String[] allIndices = {"datahub_dataset_v2"};
    when(mockResponse.getIndices()).thenReturn(allIndices);
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(mockResponse);

    // Mock ESIndexBuilder to return ReindexConfig objects
    ReindexConfig mockConfig = mock(ReindexConfig.class);
    when(mockConfig.name()).thenReturn("datahub_dataset_v2");
    Map<String, Object> targetSettings =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    when(mockConfig.targetSettings()).thenReturn(targetSettings);
    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), any(String.class), any(Map.class), any(Map.class)))
        .thenReturn(mockConfig);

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
    GetIndexResponse mockResponse = mock(GetIndexResponse.class);
    String[] allIndices = {"datahub_dataset_v2"};
    when(mockResponse.getIndices()).thenReturn(allIndices);
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(mockResponse);

    // Mock ESIndexBuilder to return ReindexConfig objects
    ReindexConfig mockConfig = mock(ReindexConfig.class);
    when(mockConfig.name()).thenReturn("datahub_dataset_v2");
    Map<String, Object> targetSettings =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    when(mockConfig.targetSettings()).thenReturn(targetSettings);
    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), any(String.class), any(Map.class), any(Map.class)))
        .thenReturn(mockConfig);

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
    GetIndexResponse mockEntityResponse = mock(GetIndexResponse.class);
    String[] entityIndices = {"datahub_datasetindex_v2"};
    when(mockEntityResponse.getIndices()).thenReturn(entityIndices);

    GetIndexResponse mockGraphResponse = mock(GetIndexResponse.class);
    GetIndexResponse mockSystemMetadataResponse = mock(GetIndexResponse.class);
    when(mockGraphResponse.getIndices()).thenReturn(new String[0]);
    when(mockSystemMetadataResponse.getIndices()).thenReturn(new String[0]);

    GetIndexResponse mockSemanticResponse = mock(GetIndexResponse.class);
    when(mockSemanticResponse.getIndices()).thenReturn(new String[0]);

    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(mockEntityResponse)
        .thenReturn(mockGraphResponse)
        .thenReturn(mockSystemMetadataResponse)
        .thenReturn(mockSemanticResponse);

    // Mock index convention patterns
    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchGraphService.INDEX_NAME)))
        .thenReturn("datahub_graph_service_v1");
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchSystemMetadataService.INDEX_NAME)))
        .thenReturn("datahub_system_metadata_service_v1");

    // Mock ESIndexBuilder to return ReindexConfig objects
    ReindexConfig mockConfig = mock(ReindexConfig.class);
    when(mockConfig.name()).thenReturn("datahub_datasetindex_v2");
    Map<String, Object> targetSettings =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "3s", ESIndexBuilder.NUMBER_OF_REPLICAS, 1));
    when(mockConfig.targetSettings()).thenReturn(targetSettings);
    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), any(String.class), any(Map.class), any(Map.class)))
        .thenReturn(mockConfig);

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
    GetIndexResponse mockEntityResponse = mock(GetIndexResponse.class);
    String[] entityIndices = {"datahub_dataset_v2", "datahub_dashboard_v2"};
    when(mockEntityResponse.getIndices()).thenReturn(entityIndices);

    // Mock graph service index response (empty)
    GetIndexResponse mockGraphResponse = mock(GetIndexResponse.class);
    when(mockGraphResponse.getIndices()).thenReturn(new String[0]);

    // Mock system metadata index response (empty)
    GetIndexResponse mockSystemMetadataResponse = mock(GetIndexResponse.class);
    when(mockSystemMetadataResponse.getIndices()).thenReturn(new String[0]);

    GetIndexResponse mockSemanticResponse = mock(GetIndexResponse.class);
    when(mockSemanticResponse.getIndices()).thenReturn(new String[0]);

    // Mock the search client to return different responses for different patterns
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(mockEntityResponse)
        .thenReturn(mockGraphResponse)
        .thenReturn(mockSystemMetadataResponse)
        .thenReturn(mockSemanticResponse);

    // Mock index convention patterns
    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchGraphService.INDEX_NAME)))
        .thenReturn("datahub_graph_service_v1");
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchSystemMetadataService.INDEX_NAME)))
        .thenReturn("datahub_system_metadata_service_v1");

    // Mock ESIndexBuilder to return ReindexConfig with different per-index settings
    ReindexConfig mockConfig1 = mock(ReindexConfig.class);
    ReindexConfig mockConfig2 = mock(ReindexConfig.class);

    when(mockConfig1.name()).thenReturn("datahub_dataset_v2");
    when(mockConfig2.name()).thenReturn("datahub_dashboard_v2");

    // Mock different target settings for each index (simulating per-index overrides)
    Map<String, Object> targetSettings1 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "5s", ESIndexBuilder.NUMBER_OF_REPLICAS, 2));
    Map<String, Object> targetSettings2 =
        Map.of(
            "index",
            Map.of(ESIndexBuilder.REFRESH_INTERVAL, "10s", ESIndexBuilder.NUMBER_OF_REPLICAS, 0));

    when(mockConfig1.targetSettings()).thenReturn(targetSettings1);
    when(mockConfig2.targetSettings()).thenReturn(targetSettings2);

    when(mockIndexBuilder.buildReindexState(
            any(OperationContext.class), any(String.class), any(Map.class), any(Map.class)))
        .thenReturn(mockConfig1)
        .thenReturn(mockConfig2);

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

    GetIndexResponse entityResponse = mock(GetIndexResponse.class);
    when(entityResponse.getIndices()).thenReturn(new String[] {"datahub_datasetindex_v2"});
    when(v2Client.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(entityResponse);

    GetIndexResponse graphResponse = mock(GetIndexResponse.class);
    when(graphResponse.getIndices()).thenReturn(new String[] {"datahub_graph_service_v1"});
    when(graphClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(graphResponse);

    GetIndexResponse systemMetadataResponse = mock(GetIndexResponse.class);
    when(systemMetadataResponse.getIndices()).thenReturn(new String[] {});
    when(mockSearchClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(systemMetadataResponse);

    GetIndexResponse semanticResponse = mock(GetIndexResponse.class);
    when(semanticResponse.getIndices())
        .thenReturn(new String[] {"datahub_datasetindex_v2_semantic"});
    when(semanticClient.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(semanticResponse);

    when(mockIndexConvention.getAllEntityIndicesPatterns(eq(mockOpContext)))
        .thenReturn(List.of("datahub_*index_v2"));
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchGraphService.INDEX_NAME)))
        .thenReturn("datahub_graph_service_v1");
    when(mockIndexConvention.getIndexName(
            eq(mockOpContext), eq(ElasticSearchSystemMetadataService.INDEX_NAME)))
        .thenReturn("datahub_system_metadata_service_v1");

    ReindexConfig entityConfig = mock(ReindexConfig.class);
    ReindexConfig graphConfig = mock(ReindexConfig.class);
    ReindexConfig semanticConfig = mock(ReindexConfig.class);
    when(v2Builder.buildReindexState(
            any(OperationContext.class), eq("datahub_datasetindex_v2"), any(), any()))
        .thenReturn(entityConfig);
    when(graphBuilder.buildReindexState(
            any(OperationContext.class), eq("datahub_graph_service_v1"), any(), any()))
        .thenReturn(graphConfig);
    when(semanticBuilder.buildReindexState(
            any(OperationContext.class), eq("datahub_datasetindex_v2_semantic"), any(), any()))
        .thenReturn(semanticConfig);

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

    GetIndexResponse entityResponse = mock(GetIndexResponse.class);
    when(entityResponse.getIndices()).thenReturn(new String[] {"mystery_index"});
    when(v2Client.getIndex(
            eq(mockOpContext), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(entityResponse);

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

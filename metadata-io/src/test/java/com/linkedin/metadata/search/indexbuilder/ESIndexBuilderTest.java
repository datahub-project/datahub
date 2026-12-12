package com.linkedin.metadata.search.indexbuilder;

import static com.linkedin.metadata.Constants.*;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.ErrorResponse;
import com.datahub.context.OperationFingerprint;
import com.google.common.collect.ImmutableMap;
import com.linkedin.metadata.config.search.BuildIndicesConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.RefreshIntervals;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.IndexMigrationStamp;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexResult;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexTaskReport;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.V3DocumentIdScheme;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.exceptions.ReplicaHealthException;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import com.linkedin.metadata.utils.elasticsearch.responses.RawResponse;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.http.HttpEntity;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest;
import org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.opensearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.opensearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.opensearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.core.CountResponse;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.CreateIndexResponse;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.client.indices.GetMappingsResponse;
import org.opensearch.client.indices.PutMappingRequest;
import org.opensearch.client.tasks.GetTaskRequest;
import org.opensearch.client.tasks.GetTaskResponse;
import org.opensearch.cluster.health.ClusterHealthStatus;
import org.opensearch.cluster.health.ClusterIndexHealth;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.reindex.ReindexRequest;
import org.opensearch.tasks.TaskInfo;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ESIndexBuilderTest {

  @Mock private SearchClientShim<?> searchClient;
  @Mock private ElasticSearchConfiguration elasticSearchConfiguration;
  @Mock private BuildIndicesConfiguration buildIndicesConfig;
  @Mock private GitVersion gitVersion;
  @Mock private RawResponse response;
  @Mock private HttpEntity httpEntity;

  private ESIndexBuilder indexBuilder;
  private OperationContext opContext;
  private static final String TEST_INDEX_NAME = "datasetindex_v2";
  private static final int NUM_SHARDS = 1;
  private static final int NUM_REPLICAS = 1;
  private static final int NUM_RETRIES = 3;
  private static final int REFRESH_INTERVAL_SECONDS = 1;

  @BeforeMethod
  void setUp() {
    MockitoAnnotations.openMocks(this);
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    try {
      // The default implementation fetches through performLowLevelRequest, which tests stub.
      when(searchClient.getRawTask(
              any(OperationFingerprint.class), any(String.class), any(RequestOptions.class)))
          .thenCallRealMethod();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    // Mock the JVM info response
    try {
      // Only mock JVM stats response, not the root endpoint
      RawResponse jvmResponse = mock(RawResponse.class);
      HttpEntity jvmEntity = mock(HttpEntity.class);
      String jvmJson =
          "{\"nodes\":{\"node1\":{\"roles\":[\"data\"],\"jvm\":{\"mem\":{\"heap_max_in_bytes\":17179869184}}}}}";
      when(jvmEntity.getContent()).thenReturn(new ByteArrayInputStream(jvmJson.getBytes()));
      when(jvmResponse.getEntity()).thenReturn(jvmEntity);

      // Only mock nodes stats endpoint
      when(searchClient.performLowLevelRequest(
              any(OperationFingerprint.class),
              argThat(req -> req != null && req.getEndpoint().contains("_nodes/stats"))))
          .thenReturn(jvmResponse);

      // A reindex from a V2 base index reads the source mappings to see whether it holds
      // semantic-only fields; tests that care stub their own.
      GetMappingsResponse emptyMappings = mappingResponse(TEST_INDEX_NAME, Map.of());
      when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
          .thenReturn(emptyMappings);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    when(gitVersion.getVersion()).thenReturn("1.0.0");
    when(elasticSearchConfiguration.getBuildIndices()).thenReturn(buildIndicesConfig);
    when(buildIndicesConfig.getRetentionValue()).thenReturn(7L);
    when(buildIndicesConfig.getRetentionUnit()).thenReturn(ChronoUnit.DAYS.name());
    when(buildIndicesConfig.isAllowDocCountMismatch()).thenReturn(false);
    when(buildIndicesConfig.isCloneIndices()).thenReturn(false);
    when(buildIndicesConfig.isReindexOptimizationEnabled()).thenReturn(true);
    when(buildIndicesConfig.getReindexBatchSize()).thenReturn(5000);
    when(buildIndicesConfig.getReindexMaxSlices()).thenReturn(256);
    when(buildIndicesConfig.getReindexNoProgressRetryMinutes()).thenReturn(5);

    // Create a configuration with the test values
    when(elasticSearchConfiguration.getIndex())
        .thenReturn(
            IndexConfiguration.builder()
                .numShards(NUM_SHARDS)
                .numReplicas(NUM_REPLICAS)
                .numRetries(NUM_RETRIES)
                .refreshIntervalSeconds(REFRESH_INTERVAL_SECONDS)
                .refreshIntervals(RefreshIntervals.allServices(REFRESH_INTERVAL_SECONDS))
                .maxReindexHours(0)
                .build());

    indexBuilder =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient);
  }

  @Test
  void testConstructor() {
    // Verify that the configuration objects are properly set
    Assert.assertNotNull(indexBuilder.getConfig());
    Assert.assertNotNull(indexBuilder.getGitVersion());
    Assert.assertNotNull(indexBuilder.getStructPropConfig());

    // Verify the configuration contains the expected values
    assertEquals(indexBuilder.getStructPropConfig(), TEST_ES_STRUCT_PROPS_DISABLED);
    assertEquals(indexBuilder.getGitVersion(), gitVersion);
    assertEquals(indexBuilder.getConfig().getIndex().getNumShards(), NUM_SHARDS);
    assertEquals(indexBuilder.getConfig().getIndex().getNumReplicas(), NUM_REPLICAS);
    assertEquals(indexBuilder.getConfig().getIndex().getNumRetries(), NUM_RETRIES);
    assertEquals(
        indexBuilder.getConfig().getIndex().getRefreshIntervalSeconds(), REFRESH_INTERVAL_SECONDS);
  }

  @Test
  void testConstructorWithMaxReindexHours() {
    int maxReindexHours = 24;

    // Create a configuration with the max reindex hours
    ElasticSearchConfiguration configWithTimeout =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .index(
                TEST_ES_SEARCH_CONFIG.getIndex().toBuilder()
                    .maxReindexHours(maxReindexHours)
                    .build())
            .build();

    ESIndexBuilder builderWithTimeout =
        new ESIndexBuilder(
            searchClient,
            configWithTimeout,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient);

    // Verify the configuration contains the expected max reindex hours
    assertEquals(configWithTimeout.getIndex().getMaxReindexHours(), maxReindexHours);
  }

  @Test
  void testIsOpenSearch29OrHigher_OpenSearch29() throws IOException {
    // Get the actual lowLevelClient used by indexBuilder

    // Create fresh mocks for this test
    RawResponse opensearchResponse = mock(RawResponse.class);
    HttpEntity opensearchEntity = mock(HttpEntity.class);

    // Mock OpenSearch 2.9 response
    String responseJson =
        "{"
            + "\"name\": \"node-1\","
            + "\"cluster_name\": \"opensearch\","
            + "\"cluster_uuid\": \"test\","
            + "\"version\": {"
            + "\"number\": \"2.9.0\","
            + "\"build_flavor\": \"default\""
            + "},"
            + "\"tagline\": \"The OpenSearch Project\""
            + "}";

    when(opensearchEntity.getContent())
        .thenReturn(new ByteArrayInputStream(responseJson.getBytes()));
    when(opensearchResponse.getEntity()).thenReturn(opensearchEntity);

    // Override the mock specifically for the root endpoint
    when(searchClient.performLowLevelRequest(
            any(OperationFingerprint.class),
            argThat(req -> req != null && req.getEndpoint().equals("/"))))
        .thenReturn(opensearchResponse);

    boolean result = indexBuilder.isOpenSearch29OrHigher(opContext);
    assertTrue(result);
  }

  @Test
  void testIsOpenSearch29OrHigher_Elasticsearch() throws IOException {
    // Mock Elasticsearch response
    String responseJson =
        "{"
            + "\"name\": \"node-1\","
            + "\"cluster_name\": \"elasticsearch\","
            + "\"cluster_uuid\": \"test\","
            + "\"version\": {"
            + "\"number\": \"7.17.0\","
            + "\"build_flavor\": \"default\""
            + "},"
            + "\"tagline\": \"You Know, for Search\""
            + "}";

    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(response);
    when(response.getEntity()).thenReturn(httpEntity);
    when(httpEntity.getContent()).thenReturn(new ByteArrayInputStream(responseJson.getBytes()));

    boolean result = indexBuilder.isOpenSearch29OrHigher(opContext);
    Assert.assertFalse(result);
  }

  @Test
  void testIsOpenSearch29OrHigher_OpenSearch28() throws IOException {
    // Mock OpenSearch 2.8 response (should return false)
    String responseJson =
        "{"
            + "\"name\": \"node-1\","
            + "\"cluster_name\": \"opensearch\","
            + "\"cluster_uuid\": \"test\","
            + "\"version\": {"
            + "\"number\": \"2.8.0\","
            + "\"build_flavor\": \"default\""
            + "},"
            + "\"tagline\": \"The OpenSearch Project\""
            + "}";

    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(response);
    when(response.getEntity()).thenReturn(httpEntity);
    when(httpEntity.getContent()).thenReturn(new ByteArrayInputStream(responseJson.getBytes()));

    boolean result = indexBuilder.isOpenSearch29OrHigher(opContext);
    Assert.assertFalse(result);
  }

  @Test
  void testIsOpenSearch29OrHigher_Exception() throws IOException {
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenThrow(new IOException("Network error"));

    boolean result = indexBuilder.isOpenSearch29OrHigher(opContext);
    Assert.assertFalse(result); // Should return false defensively
  }

  @Test
  void testBuildReindexState_IndexDoesNotExist() throws IOException {
    Map<String, Object> mappings = createTestMappings();
    Map<String, Object> settings = createTestSettings();

    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);

    ReindexConfig result =
        indexBuilder.buildReindexState(opContext, TEST_INDEX_NAME, mappings, settings);

    assertEquals(result.name(), TEST_INDEX_NAME);
    Assert.assertFalse(result.exists());
    assertEquals(result.targetMappings(), mappings);
    Assert.assertNotNull(result.targetSettings());
  }

  @Test
  void testBuildIndex_NewIndex() throws IOException {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(false);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(createResponse);

    ReindexResult result = indexBuilder.buildIndex(opContext, indexState);

    assertEquals(result, ReindexResult.CREATED_NEW);
    verify(searchClient)
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testBuildIndex_NewV3IndexWithRetiredV2IsMarkedIncomplete() throws IOException {
    IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    String v3 = convention.getEntityIndexNameV3(opContext, "dataset");
    String v2 = convention.getEntityIndexName(opContext, "dataset");
    stubCreate(v3);
    when(searchClient.indexExists(any(), any(GetIndexRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetIndexRequest) invocation.getArgument(1)).indices()[0];
              return name.equals(v2) || name.equals(v3);
            });
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetMappingsRequest) invocation.getArgument(1)).indices()[0];
              Map<String, Object> source =
                  name.equals(v2) ? Map.of("_meta", Map.of("v3Cutover", "retired")) : Map.of();
              return mappingResponse(name, source);
            });

    assertEquals(indexBuilder.buildIndex(opContext, newIndex(v3)), ReindexResult.CREATED_NEW);

    ArgumentCaptor<CreateIndexRequest> captor = ArgumentCaptor.forClass(CreateIndexRequest.class);
    verify(searchClient).createIndex(any(), captor.capture(), any());
    assertEquals(createdMigrationStamp(captor.getValue()), "incomplete");
    verify(searchClient, never()).putIndexMapping(any(), any(PutMappingRequest.class), any());
  }

  @Test
  void testBuildIndex_NewV3IndexWithRetiredV2RetryCreatesStampedIndex() throws IOException {
    when(buildIndicesConfig.isCreateIndexRetryEnabled()).thenReturn(true);
    IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    String v3 = convention.getEntityIndexNameV3(opContext, "dataset");
    String v2 = convention.getEntityIndexName(opContext, "dataset");
    stubCreate(v3);
    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(searchClient.createIndex(any(), any(CreateIndexRequest.class), any()))
        .thenThrow(new IOException("create timed out"))
        .thenReturn(createResponse);
    when(searchClient.indexExists(any(), any(GetIndexRequest.class), any()))
        .thenAnswer(
            invocation -> ((GetIndexRequest) invocation.getArgument(1)).indices()[0].equals(v2));
    GetMappingsResponse retired =
        mappingResponse(v2, Map.of("_meta", Map.of("v3Cutover", "retired")));
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenReturn(retired);

    assertEquals(indexBuilder.buildIndex(opContext, newIndex(v3)), ReindexResult.CREATED_NEW);

    ArgumentCaptor<CreateIndexRequest> captor = ArgumentCaptor.forClass(CreateIndexRequest.class);
    verify(searchClient, times(2)).createIndex(any(), captor.capture(), any());
    for (CreateIndexRequest attempt : captor.getAllValues()) {
      assertEquals(createdMigrationStamp(attempt), "incomplete");
    }
    verify(searchClient, never()).putIndexMapping(any(), any(PutMappingRequest.class), any());
  }

  @Test
  void testBuildIndex_NewV3IndexWithoutRetiredV2IsLeftUnmarked() throws IOException {
    IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    String v3 = convention.getEntityIndexNameV3(opContext, "dataset");
    String v2 = convention.getEntityIndexName(opContext, "dataset");
    stubCreate(v3);
    when(searchClient.indexExists(any(), any(GetIndexRequest.class), any()))
        .thenAnswer(
            invocation -> ((GetIndexRequest) invocation.getArgument(1)).indices()[0].equals(v2));
    GetMappingsResponse v2Mappings = mappingResponse(v2, Map.of());
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenReturn(v2Mappings);

    ArgumentCaptor<CreateIndexRequest> captor = ArgumentCaptor.forClass(CreateIndexRequest.class);
    assertEquals(indexBuilder.buildIndex(opContext, newIndex(v3)), ReindexResult.CREATED_NEW);

    verify(searchClient).createIndex(any(), captor.capture(), any());
    assertNull(createdMigrationStamp(captor.getValue()));
    verify(searchClient, never()).putIndexMapping(any(), any(PutMappingRequest.class), any());
  }

  @Test
  void testBuildIndex_NewV3IndexWithRetiredV2OnAnotherClientIsMarkedIncomplete()
      throws IOException {
    IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    String v3 = convention.getEntityIndexNameV3(opContext, "dataset");
    String v2 = convention.getEntityIndexName(opContext, "dataset");
    stubCreate(v3);
    SearchClientShim<?> v2Client = mock(SearchClientShim.class);
    when(v2Client.indexExists(any(), any(GetIndexRequest.class), any()))
        .thenAnswer(
            invocation -> ((GetIndexRequest) invocation.getArgument(1)).indices()[0].equals(v2));
    GetMappingsResponse retired =
        mappingResponse(v2, Map.of("_meta", Map.of("v3Cutover", "retired")));
    when(v2Client.getIndexMapping(any(), any(GetMappingsRequest.class), any())).thenReturn(retired);
    ESIndexBuilder splitBuilder =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            v2Client);

    assertEquals(splitBuilder.buildIndex(opContext, newIndex(v3)), ReindexResult.CREATED_NEW);

    ArgumentCaptor<CreateIndexRequest> captor = ArgumentCaptor.forClass(CreateIndexRequest.class);
    verify(searchClient).createIndex(any(), captor.capture(), any());
    assertEquals(createdMigrationStamp(captor.getValue()), "incomplete");
    verify(searchClient, never()).putIndexMapping(any(), any(PutMappingRequest.class), any());
    verify(v2Client, never()).putIndexMapping(any(), any(PutMappingRequest.class), any());
  }

  @Test
  void testBuildIndex_NewV3IndexIsMarkedIncompleteWhenV2CannotBeListed() throws IOException {
    IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    String v3 = convention.getEntityIndexNameV3(opContext, "dataset");
    String v2 = convention.getEntityIndexName(opContext, "dataset");
    stubCreate(v3);
    when(searchClient.indexExists(any(), any(GetIndexRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetIndexRequest) invocation.getArgument(1)).indices()[0];
              if (name.equals(v2)) {
                throw new IOException("cannot list");
              }
              return false;
            });

    assertEquals(indexBuilder.buildIndex(opContext, newIndex(v3)), ReindexResult.CREATED_NEW);

    ArgumentCaptor<CreateIndexRequest> captor = ArgumentCaptor.forClass(CreateIndexRequest.class);
    verify(searchClient).createIndex(any(), captor.capture(), any());
    assertEquals(createdMigrationStamp(captor.getValue()), "incomplete");
    verify(searchClient, never()).putIndexMapping(any(), any(PutMappingRequest.class), any());
  }

  @Test
  void testCreateAliasedIndex_StampsIncompleteAndAttachesTheAlias() throws IOException {
    String physical = TEST_INDEX_NAME + "_0_0_0-0_1";
    String alias = TEST_INDEX_NAME;
    stubCreate(physical);
    ReindexConfig state = newIndex(alias);
    Map<String, Object> mappings =
        IndexMigrationStamp.stamped(createTestMappings(), IndexMigrationStamp.INCOMPLETE);

    indexBuilder.createAliasedIndex(opContext, alias, physical, state, mappings);

    ArgumentCaptor<CreateIndexRequest> captor = ArgumentCaptor.forClass(CreateIndexRequest.class);
    verify(searchClient).createIndex(any(), captor.capture(), any());
    assertEquals(captor.getValue().index(), physical);
    assertEquals(createdMigrationStamp(captor.getValue()), "incomplete");
    assertEquals(
        captor.getValue().aliases().stream().map(Alias::name).collect(Collectors.toSet()),
        Set.of(alias));
    verify(searchClient, never()).updateIndexAliases(any(), any(), any());
    verify(searchClient, never()).putIndexMapping(any(), any(PutMappingRequest.class), any());
  }

  /** The {@code _meta.migration} value in the mappings a create request carries, or null. */
  private static String createdMigrationStamp(CreateIndexRequest request) throws IOException {
    Map<String, Object> mappings =
        ReindexConfig.OBJECT_MAPPER.readValue(request.mappings().utf8ToString(), Map.class);
    if (!(mappings.get("_meta") instanceof Map<?, ?> meta)) {
      return null;
    }
    Object migration = meta.get("migration");
    return migration == null ? null : migration.toString();
  }

  private void stubCreate(String indexName) throws IOException {
    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(any(), any(CreateIndexRequest.class), any()))
        .thenReturn(createResponse);
    AcknowledgedResponse putMappingResponse = mock(AcknowledgedResponse.class);
    when(putMappingResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.putIndexMapping(any(), any(PutMappingRequest.class), any()))
        .thenReturn(putMappingResponse);
  }

  private ReindexConfig newIndex(String indexName) {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(false);
    when(indexState.name()).thenReturn(indexName);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());
    return indexState;
  }

  private static GetMappingsResponse mappingResponse(String indexName, Map<String, Object> source) {
    GetMappingsResponse response = mock(GetMappingsResponse.class);
    MappingMetadata metadata = mock(MappingMetadata.class);
    when(metadata.getSourceAsMap()).thenReturn(source);
    when(response.mappings()).thenReturn(Map.of(indexName, metadata));
    return response;
  }

  @Test
  void testBuildIndex_NoChangesNeeded() throws IOException {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.requiresApplyMappings()).thenReturn(false);
    when(indexState.requiresApplySettings()).thenReturn(false);
    when(indexState.currentMappings()).thenReturn(createTestMappings());
    when(indexState.targetMappings()).thenReturn(createTestMappings());

    ReindexResult result = indexBuilder.buildIndex(opContext, indexState);

    assertEquals(result, ReindexResult.NOT_REINDEXED_NOTHING_APPLIED);
  }

  @Test
  void testApplyMappings_InvalidMappingsWithSuppressError() throws IOException {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.isPureMappingsAddition()).thenReturn(false);
    when(indexState.isPureStructuredPropertyAddition()).thenReturn(false);
    when(indexState.currentMappings()).thenReturn(createTestMappings());
    when(indexState.targetMappings()).thenReturn(createTestMappings());

    // Should not throw exception when suppressError is true
    indexBuilder.applyMappings(opContext, indexState, true);

    // Should not attempt to put mapping
    verify(searchClient, never())
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  /** A V3 index whose root alias is now a field cannot take V3 writes until it is rebuilt. */
  @Test
  void testApplyMappings_ReportsV3IndexThatNeedsRebuild() throws IOException {
    Map<String, Object> rootAlias =
        Map.of("type", "alias", "path", "_aspects.datasetProperties.name");
    assertEquals(rebuildErrors("datasetindex_v3", rootAlias, Map.of("type", "keyword")), 1);
    // Other changes put-mapping cannot apply only warn, as for every index
    assertEquals(
        rebuildErrors("datasetindex_v3", Map.of("type", "keyword"), Map.of("type", "text")), 0);
    assertEquals(rebuildErrors("datasetindex_v2", rootAlias, Map.of("type", "keyword")), 0);
  }

  /** system-update stops on such an index only while V3 serves reads. */
  @Test
  void testBuildIndex_FailsWhenV3IndexThatNeedsRebuildServesReads() throws IOException {
    Map<String, Object> rootAlias =
        Map.of("type", "alias", "path", "_aspects.datasetProperties.name");
    EntityIndexVersionConfiguration on =
        EntityIndexVersionConfiguration.builder().enabled(true).build();
    EntityIndexVersionConfiguration off =
        EntityIndexVersionConfiguration.builder().enabled(false).build();

    when(elasticSearchConfiguration.getEntityIndex())
        .thenReturn(EntityIndexConfiguration.builder().v2(on).v3(on).build());
    assertEquals(
        indexBuilder.buildIndex(opContext, staleIndexState("datasetindex_v3", rootAlias)),
        ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED);

    for (EntityIndexConfiguration v3Reads :
        List.of(
            EntityIndexConfiguration.builder()
                .v2(on)
                .v3(on.toBuilder().keywordReadEnabled(true).build())
                .build(),
            EntityIndexConfiguration.builder().v2(off).v3(on).build())) {
      when(elasticSearchConfiguration.getEntityIndex()).thenReturn(v3Reads);
      assertThrows(
          IllegalStateException.class,
          () -> indexBuilder.buildIndex(opContext, staleIndexState("datasetindex_v3", rootAlias)));
      // Other unapplied changes, and V2 indices, keep only the warning
      assertEquals(
          indexBuilder.buildIndex(
              opContext, staleIndexState("datasetindex_v3", Map.of("type", "text"))),
          ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED);
      assertEquals(
          indexBuilder.buildIndex(opContext, staleIndexState("datasetindex_v2", rootAlias)),
          ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED);
    }
  }

  /**
   * A V3 index from before the shared search fields has none of the text or ngram subfields V3
   * full-text search reads. Those subfields sit on the root field, and only a rebuild adds them.
   */
  @Test
  void testApplyMappings_ReportsV3IndexWithoutSharedFullTextFields() throws IOException {
    Map<String, Object> perField =
        rootField(
            "name",
            Map.of("type", "keyword", "fields", Map.of("delimited", Map.of("type", "text"))));
    Map<String, Object> shared =
        rootField(
            "name", Map.of("type", "keyword", "fields", Map.of("text", Map.of("type", "text"))));
    assertEquals(mappingRebuildErrors("datasetindex_v3", perField, shared), 1);
    assertEquals(mappingRebuildErrors("datasetindex_v2", perField, shared), 0);
    // Once the index has them, other unapplied changes only warn
    Map<String, Object> sharedWithOldRoot =
        rootField(
            "name",
            Map.of(
                "type",
                "keyword",
                "fields",
                Map.of("delimited", Map.of("type", "text"), "text", Map.of("type", "text"))));
    assertEquals(mappingRebuildErrors("datasetindex_v3", sharedWithOldRoot, shared), 0);

    when(elasticSearchConfiguration.getEntityIndex())
        .thenReturn(
            EntityIndexConfiguration.builder()
                .v2(EntityIndexVersionConfiguration.builder().enabled(true).build())
                .v3(
                    EntityIndexVersionConfiguration.builder()
                        .enabled(true)
                        .keywordReadEnabled(true)
                        .build())
                .build());
    assertThrows(
        IllegalStateException.class,
        () ->
            indexBuilder.buildIndex(
                opContext, staleMappingIndexState("datasetindex_v3", perField, shared)));
  }

  private static Map<String, Object> rootField(String name, Map<String, Object> mapping) {
    return Map.of("properties", Map.of(name, mapping));
  }

  private static ReindexConfig staleIndexState(String index, Object currentName) {
    return staleMappingIndexState(
        index,
        Map.of("properties", Map.of("name", currentName)),
        Map.of("properties", Map.of("name", Map.of("type", "keyword"))));
  }

  private static ReindexConfig staleMappingIndexState(
      String index, Map<String, Object> current, Map<String, Object> target) {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(index);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.currentMappings()).thenReturn(current);
    when(indexState.targetMappings()).thenReturn(target);
    return indexState;
  }

  private long rebuildErrors(String index, Object currentName, Object targetName)
      throws IOException {
    return mappingRebuildErrors(
        index,
        Map.of("properties", Map.of("name", currentName)),
        Map.of("properties", Map.of("name", targetName)));
  }

  private long mappingRebuildErrors(
      String index, Map<String, Object> current, Map<String, Object> target) throws IOException {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(index);
    when(indexState.currentMappings()).thenReturn(current);
    when(indexState.targetMappings()).thenReturn(target);
    ch.qos.logback.classic.Logger builderLogger =
        (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(ESIndexBuilder.class);
    ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> logAppender =
        new ch.qos.logback.core.read.ListAppender<>();
    logAppender.start();
    builderLogger.addAppender(logAppender);
    try {
      indexBuilder.applyMappings(opContext, indexState, true);
    } finally {
      builderLogger.detachAppender(logAppender);
    }
    return logAppender.list.stream()
        .filter(event -> event.getLevel() == ch.qos.logback.classic.Level.ERROR)
        .filter(event -> event.getFormattedMessage().contains(index))
        .count();
  }

  @Test
  void testGetCount() throws IOException {
    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(100L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    // Mock refreshIndex response
    org.opensearch.action.admin.indices.refresh.RefreshResponse refreshResponse =
        mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class),
            any(org.opensearch.action.admin.indices.refresh.RefreshRequest.class),
            any(RequestOptions.class)))
        .thenReturn(refreshResponse);

    long result = indexBuilder.getCount(opContext, TEST_INDEX_NAME);

    assertEquals(result, 100L);
  }

  @DataProvider(name = "replicaTestData")
  public Object[][] provideReplicaTestData() {
    return new Object[][] {
      // currentReplicas, docCount, expectedChanged, expectedAction, dryRun
      {0, 100, true, "Increase replicas from 0 to 1", false}, // Should increase
      {0, 100, true, "Increase replicas from 0 to 1", true}, // Dry run should increase
      {1, 100, false, "No change needed", false}, // No change needed
      {0, 0, false, "No change needed", false}, // Empty index, no change
      {2, 0, true, "Decrease replicas from 2 to 0", false}, // Should decrease
      {2, 0, true, "Decrease replicas from 2 to 0", true}, // Dry run should decrease
      {0, 0, false, "No change needed", false}, // Already optimized
    };
  }

  @Test
  void testCreateOperationSummary() throws IOException {
    Map<String, Object> increaseResult = new HashMap<>();
    increaseResult.put("indexName", TEST_INDEX_NAME);
    increaseResult.put("dryRun", false);
    increaseResult.put("documentCount", 100L);
    increaseResult.put("currentReplicas", 0);
    increaseResult.put("changed", true);

    Map<String, Object> reduceResult = new HashMap<>();
    reduceResult.put("changed", false);

    String summary = indexBuilder.createOperationSummary(increaseResult, reduceResult);

    assertTrue(summary.contains(TEST_INDEX_NAME));
    assertTrue(summary.contains("LIVE"));
    assertTrue(summary.contains("Active"));
    assertTrue(summary.contains("100 docs"));
    assertTrue(summary.contains("increased"));
  }

  @Test
  void testCleanIndex() {
    // Test static method behavior - should handle exceptions gracefully
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.indexPattern()).thenReturn(TEST_INDEX_NAME + "*");
    when(indexState.indexCleanPattern()).thenReturn(TEST_INDEX_NAME + "_*");

    // This should not throw an exception
    try {
      ESIndexBuilder.cleanOrphanedIndices(
          searchClient, opContext, elasticSearchConfiguration, indexState);
      // If we get here without exception, test passes
      assertTrue(true);
    } catch (Exception e) {
      // Expected for mocked environment, but shouldn't be a critical failure
      assertTrue(
          e.getMessage().contains("NullPointer")
              || e.getMessage().contains("Mock")
              || e.getMessage().contains("index_not_found"));
    }
  }

  @DataProvider(name = "indexOverrideData")
  public Object[][] provideIndexOverrideData() {
    return new Object[][] {
      {"datasetindex_v2", Map.of("refresh_interval", "10s", "number_of_replicas", "4"), "1s"},
      {"datasetindex_v2", Map.of(), String.format("%ss", REFRESH_INTERVAL_SECONDS)},
      {
        "chartindex_v2",
        Map.of("refresh_interval", "5s"),
        String.format("%ss", REFRESH_INTERVAL_SECONDS)
      },
    };
  }

  @Test
  void testBuildReindexState_WithShardCountChange() throws IOException {
    // Setup - existing index with 1 shard
    Map<String, Object> currentMappings = createTestMappings();
    Map<String, Object> targetSettings = createTestSettings();

    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);

    // Mock current settings with 1 shard
    Settings currentSettings =
        Settings.builder()
            .put("index.number_of_shards", "1")
            .put("index.number_of_replicas", "1")
            .build();

    GetSettingsResponse settingsResponse = mock(GetSettingsResponse.class);
    when(settingsResponse.getIndexToSettings())
        .thenReturn(Map.of(TEST_INDEX_NAME, currentSettings));
    when(searchClient.getIndexSettings(
            any(OperationFingerprint.class),
            any(GetSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsResponse);

    GetMappingsResponse mappingsResponse = mock(GetMappingsResponse.class);
    MappingMetadata mappingMetadata = mock(MappingMetadata.class);
    when(mappingMetadata.getSourceAsMap()).thenReturn(currentMappings);
    when(mappingsResponse.mappings()).thenReturn(Map.of(TEST_INDEX_NAME, mappingMetadata));
    when(searchClient.getIndexMapping(
            any(OperationFingerprint.class),
            any(GetMappingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mappingsResponse);

    // Execute with 6 shards configured
    ElasticSearchConfiguration configWith6Shards =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .index(
                TEST_ES_SEARCH_CONFIG.getIndex().toBuilder()
                    .numShards(6)
                    .numReplicas(NUM_REPLICAS)
                    .numRetries(NUM_RETRIES)
                    .refreshIntervalSeconds(REFRESH_INTERVAL_SECONDS)
                    .refreshIntervals(RefreshIntervals.allServices(REFRESH_INTERVAL_SECONDS))
                    .build())
            .build();

    ESIndexBuilder builderWith6Shards =
        new ESIndexBuilder(
            searchClient,
            configWith6Shards,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient);

    ReindexConfig result =
        builderWith6Shards.buildReindexState(
            opContext, TEST_INDEX_NAME, currentMappings, targetSettings);

    // Verify
    assertTrue(result.exists());
    assertTrue(result.requiresReindex());
    assertEquals(result.name(), TEST_INDEX_NAME);
    Map<String, Object> indexSettings = (Map<String, Object>) result.targetSettings().get("index");
    assertEquals(indexSettings.get("number_of_shards"), 6);
  }

  @Test
  void testBuildIndex_ReindexFailureWithTypeMismatch() throws Exception {
    // Setup reindex state that requires reindexing
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresApplySettings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetSettings()).thenReturn(Map.of("index", Map.of("number_of_shards", "6")));

    // Mock index creation
    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(createResponse);

    // Mock document counts
    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(100L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    // Test the failure case
    assertThrows(RuntimeException.class, () -> indexBuilder.buildIndex(opContext, indexState));
  }

  @Test
  void testTweakReplicas_IncreasesFor0ReplicasWithDocuments() throws IOException {
    // Setup
    GetIndexRequest getIndexRequest = new GetIndexRequest(TEST_INDEX_NAME);
    GetIndexResponse getIndexResponse = mock(GetIndexResponse.class);

    Settings settings = Settings.builder().put("index.number_of_replicas", "0").build();

    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);
    when(searchClient.getIndex(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(getIndexResponse);
    when(getIndexResponse.getSettings()).thenReturn(Map.of(TEST_INDEX_NAME, settings));

    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(100L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    AcknowledgedResponse updateResponse = mock(AcknowledgedResponse.class);
    when(updateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(updateResponse);

    // Execute
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    indexBuilder.tweakReplicas(opContext, indexState, false);

    // Verify replica increase was called
    verify(searchClient)
        .updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testTweakReplicas_DecreasesForEmptyIndices() throws IOException {
    // Setup
    Settings settings = Settings.builder().put("index.number_of_replicas", "2").build();

    GetIndexResponse getIndexResponse = mock(GetIndexResponse.class);
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);
    when(searchClient.getIndex(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(getIndexResponse);
    when(getIndexResponse.getSettings()).thenReturn(Map.of(TEST_INDEX_NAME, settings));

    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(0L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    AcknowledgedResponse updateResponse = mock(AcknowledgedResponse.class);
    when(updateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(updateResponse);

    // Execute
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    indexBuilder.tweakReplicas(opContext, indexState, false);

    // Verify replica decrease was called
    verify(searchClient)
        .updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testReindexInPlaceAsync() throws Exception {
    // Setup
    String indexAlias = "test_alias";
    GetAliasesResponse aliasesResponse = mock(GetAliasesResponse.class);
    when(aliasesResponse.getAliases()).thenReturn(Map.of("test_index_old", new HashSet<>()));
    when(searchClient.getIndexAliases(
            any(OperationFingerprint.class),
            any(GetAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(aliasesResponse);

    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(createResponse);

    AcknowledgedResponse aliasResponse = mock(AcknowledgedResponse.class);
    when(aliasResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(aliasResponse);

    // Mock refreshIndex
    org.opensearch.action.admin.indices.refresh.RefreshResponse refreshResponse =
        mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(refreshResponse);

    // Mock settings operations for reindex optimization
    GetSettingsResponse getSettingsResponse = mock(GetSettingsResponse.class);
    when(getSettingsResponse.getSetting(anyString(), eq("index.translog.flush_threshold_size")))
        .thenReturn("512mb");
    when(searchClient.getIndexSettings(
            any(OperationFingerprint.class),
            any(GetSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getSettingsResponse);

    AcknowledgedResponse settingsUpdateResponse = mock(AcknowledgedResponse.class);
    when(settingsUpdateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsUpdateResponse);

    when(searchClient.submitReindexTask(any(OperationContext.class), any(), any()))
        .thenReturn("task123");

    ReindexConfig config = mock(ReindexConfig.class);

    // Put number_of_shards directly in targetSettings
    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put("number_of_shards", 6);

    when(config.targetSettings()).thenReturn(targetSettings);
    when(config.targetMappings()).thenReturn(createTestMappings());

    // Execute
    String taskId =
        indexBuilder.reindexInPlaceAsync(
            opContext,
            indexAlias,
            null,
            new com.linkedin.metadata.timeseries.BatchWriteOperationsOptions(1000, 300),
            config);

    // Verify
    assertEquals(taskId, "task123");
    verify(searchClient)
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
    verify(searchClient).submitReindexTask(any(OperationContext.class), any(), any());
  }

  @Test
  void testReindexInPlaceAsync_DropsProfilesMissingFromEverySource() throws Exception {
    stubInPlaceReindex("datasetindex_v3");
    String kept = "model_a";
    String firstOnly = "model_b";
    String secondOnly = "model_c";
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetMappingsRequest) invocation.getArgument(1)).indices()[0];
              if (name.endsWith("_111")) {
                return mappingResponse(name, embeddingMappings(kept, firstOnly));
              }
              if (name.endsWith("_222")) {
                return mappingResponse(name, embeddingMappings(kept, secondOnly));
              }
              return mappingResponse(name, embeddingMappings(kept));
            });

    indexBuilder.reindexInPlaceAsync(
        opContext,
        "datasetindex_v3",
        null,
        new com.linkedin.metadata.timeseries.BatchWriteOperationsOptions(1000, 300),
        inPlaceReindexConfig());

    ArgumentCaptor<ReindexRequest> captor = ArgumentCaptor.forClass(ReindexRequest.class);
    verify(searchClient).submitReindexTask(any(), captor.capture(), any());
    assertEquals(
        captor.getValue().getScript().getParams().get("retired"), List.of(firstOnly, secondOnly));
  }

  @Test
  void testReindexInPlaceAsync_SkipsRemovalWhenDestinationMappingsAreMissing() throws Exception {
    stubInPlaceReindex("datasetindex_v3");
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetMappingsRequest) invocation.getArgument(1)).indices()[0];
              if (name.endsWith("_111") || name.endsWith("_222")) {
                return mappingResponse(name, embeddingMappings("model_a"));
              }
              return mappingResponse(name, Map.of());
            });

    indexBuilder.reindexInPlaceAsync(
        opContext,
        "datasetindex_v3",
        null,
        new com.linkedin.metadata.timeseries.BatchWriteOperationsOptions(1000, 300),
        inPlaceReindexConfig());

    ArgumentCaptor<ReindexRequest> captor = ArgumentCaptor.forClass(ReindexRequest.class);
    verify(searchClient).submitReindexTask(any(), captor.capture(), any());
    assertNull(captor.getValue().getScript());
  }

  @Test
  void testReindexInPlaceAsync_KeepsProfilesWhenSemanticSearchIsDisabled() throws Exception {
    stubInPlaceReindex("datasetindex_v3");
    stubSemanticSearch(false);
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetMappingsRequest) invocation.getArgument(1)).indices()[0];
              if (name.endsWith("_111") || name.endsWith("_222")) {
                return mappingResponse(name, embeddingMappings("model_a"));
              }
              return mappingResponse(name, propertiesWithoutEmbeddings());
            });

    indexBuilder.reindexInPlaceAsync(
        opContext,
        "datasetindex_v3",
        null,
        new com.linkedin.metadata.timeseries.BatchWriteOperationsOptions(1000, 300),
        inPlaceReindexConfig());

    ArgumentCaptor<ReindexRequest> captor = ArgumentCaptor.forClass(ReindexRequest.class);
    verify(searchClient).submitReindexTask(any(), captor.capture(), any());
    assertNull(captor.getValue().getScript());
  }

  @Test
  void testReindexInPlaceAsync_DropsEveryProfileWhenSemanticSearchStaysOnWithoutEmbeddings()
      throws Exception {
    stubInPlaceReindex("datasetindex_v3");
    stubSemanticSearch(true);
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetMappingsRequest) invocation.getArgument(1)).indices()[0];
              if (name.endsWith("_111") || name.endsWith("_222")) {
                return mappingResponse(name, embeddingMappings("model_a", "model_b"));
              }
              return mappingResponse(name, propertiesWithoutEmbeddings());
            });

    indexBuilder.reindexInPlaceAsync(
        opContext,
        "datasetindex_v3",
        null,
        new com.linkedin.metadata.timeseries.BatchWriteOperationsOptions(1000, 300),
        inPlaceReindexConfig());

    ArgumentCaptor<ReindexRequest> captor = ArgumentCaptor.forClass(ReindexRequest.class);
    verify(searchClient).submitReindexTask(any(), captor.capture(), any());
    assertEquals(
        captor.getValue().getScript().getParams().get("retired"), List.of("model_a", "model_b"));
  }

  @Test
  void testReindexInPlaceAsync_V2BaseSourceDropsSemanticOnlyFields() throws Exception {
    stubInPlaceReindex("datasetindex_v2");
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String name = ((GetMappingsRequest) invocation.getArgument(1)).indices()[0];
              if (name.endsWith("_111")) {
                return mappingResponse(name, embeddingMappings("model_a"));
              }
              return mappingResponse(name, propertiesWithoutEmbeddings());
            });

    indexBuilder.reindexInPlaceAsync(
        opContext,
        "datasetindex_v2",
        null,
        new com.linkedin.metadata.timeseries.BatchWriteOperationsOptions(1000, 300),
        inPlaceReindexConfig());

    ArgumentCaptor<ReindexRequest> captor = ArgumentCaptor.forClass(ReindexRequest.class);
    verify(searchClient).submitReindexTask(any(), captor.capture(), any());
    assertEquals(
        captor.getValue().getScript().getParams().get("fields"),
        List.of("embeddings", "skipReason", "skippedAt"));
  }

  @Test
  void testReindexInPlaceAsync_V2BaseSourceWithoutSemanticFieldsCopiesDocumentsUnchanged()
      throws Exception {
    stubInPlaceReindex("datasetindex_v2");
    when(searchClient.getIndexMapping(any(), any(GetMappingsRequest.class), any()))
        .thenAnswer(
            invocation ->
                mappingResponse(
                    ((GetMappingsRequest) invocation.getArgument(1)).indices()[0],
                    propertiesWithoutEmbeddings()));

    indexBuilder.reindexInPlaceAsync(
        opContext,
        "datasetindex_v2",
        null,
        new com.linkedin.metadata.timeseries.BatchWriteOperationsOptions(1000, 300),
        inPlaceReindexConfig());

    ArgumentCaptor<ReindexRequest> captor = ArgumentCaptor.forClass(ReindexRequest.class);
    verify(searchClient).submitReindexTask(any(), captor.capture(), any());
    assertNull(captor.getValue().getScript());
  }

  private void stubSemanticSearch(boolean enabled) {
    SemanticSearchConfiguration semanticSearch = new SemanticSearchConfiguration();
    semanticSearch.setEnabled(enabled);
    when(elasticSearchConfiguration.getEntityIndex())
        .thenReturn(EntityIndexConfiguration.builder().semanticSearch(semanticSearch).build());
  }

  private void stubInPlaceReindex(String alias) throws IOException {
    GetAliasesResponse aliasesResponse = mock(GetAliasesResponse.class);
    when(aliasesResponse.getAliases())
        .thenReturn(Map.of(alias + "_111", new HashSet<>(), alias + "_222", new HashSet<>()));
    when(searchClient.getIndexAliases(any(), any(GetAliasesRequest.class), any()))
        .thenReturn(aliasesResponse);
    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(any(), any(CreateIndexRequest.class), any()))
        .thenReturn(createResponse);
    AcknowledgedResponse aliasResponse = mock(AcknowledgedResponse.class);
    when(aliasResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(any(), any(IndicesAliasesRequest.class), any()))
        .thenReturn(aliasResponse);
    when(searchClient.refreshIndex(any(), any(RefreshRequest.class), any()))
        .thenReturn(mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class));
    GetSettingsResponse getSettingsResponse = mock(GetSettingsResponse.class);
    when(getSettingsResponse.getSetting(anyString(), eq("index.translog.flush_threshold_size")))
        .thenReturn("512mb");
    when(searchClient.getIndexSettings(any(), any(GetSettingsRequest.class), any()))
        .thenReturn(getSettingsResponse);
    AcknowledgedResponse settingsUpdateResponse = mock(AcknowledgedResponse.class);
    when(settingsUpdateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(any(), any(UpdateSettingsRequest.class), any()))
        .thenReturn(settingsUpdateResponse);
    when(searchClient.submitReindexTask(any(), any(), any())).thenReturn("task123");
  }

  private ReindexConfig inPlaceReindexConfig() {
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.targetSettings()).thenReturn(new HashMap<>(Map.of("number_of_shards", 6)));
    when(config.targetMappings()).thenReturn(createTestMappings());
    return config;
  }

  private static Map<String, Object> propertiesWithoutEmbeddings() {
    return Map.of("properties", Map.of("urn", Map.of("type", "keyword")));
  }

  private static Map<String, Object> embeddingMappings(String... profileKeys) {
    Map<String, Object> profiles = new java.util.TreeMap<>();
    for (String key : profileKeys) {
      profiles.put(key, Map.of("properties", Map.of()));
    }
    return Map.of("properties", Map.of("embeddings", Map.of("properties", profiles)));
  }

  @Test
  void testCleanIndex_DeletesOrphanedIndices() throws Exception {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.indexPattern()).thenReturn("test_index*");
    when(indexState.indexCleanPattern()).thenReturn("test_index_*");

    GetIndexResponse getIndexResponse = mock(GetIndexResponse.class);
    String orphanIndex = "test_index_1234567890";
    when(getIndexResponse.getIndices()).thenReturn(new String[] {orphanIndex});
    when(getIndexResponse.getSetting(orphanIndex, "index.creation_date"))
        .thenReturn(
            String.valueOf(System.currentTimeMillis() - 10L * 24 * 60 * 60 * 1000)); // 10 days old
    when(getIndexResponse.getAliases()).thenReturn(Map.of(orphanIndex, List.of()));

    when(searchClient.getIndex(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(getIndexResponse);

    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);

    AcknowledgedResponse deleteResponse = mock(AcknowledgedResponse.class);
    when(deleteResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.deleteIndex(
            any(OperationFingerprint.class),
            any(DeleteIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(deleteResponse);

    // Execute
    ESIndexBuilder.cleanOrphanedIndices(
        searchClient, opContext, elasticSearchConfiguration, indexState);

    // Verify deletion was attempted
    verify(searchClient, atLeastOnce())
        .deleteIndex(
            any(OperationFingerprint.class),
            any(DeleteIndexRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testCleanIndex_SkipsExcludedOrphanedIndices() throws Exception {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.indexPattern()).thenReturn("test_index*");
    when(indexState.indexCleanPattern()).thenReturn("test_index_*");

    GetIndexResponse getIndexResponse = mock(GetIndexResponse.class);
    String excludedOrphan = "test_index_excluded";
    String deletableOrphan = "test_index_deletable";
    when(getIndexResponse.getIndices()).thenReturn(new String[] {excludedOrphan, deletableOrphan});
    when(getIndexResponse.getSetting(excludedOrphan, "index.creation_date"))
        .thenReturn(String.valueOf(System.currentTimeMillis() - 10L * 24 * 60 * 60 * 1000));
    when(getIndexResponse.getSetting(deletableOrphan, "index.creation_date"))
        .thenReturn(String.valueOf(System.currentTimeMillis() - 10L * 24 * 60 * 60 * 1000));
    when(getIndexResponse.getAliases())
        .thenReturn(Map.of(excludedOrphan, List.of(), deletableOrphan, List.of()));

    when(searchClient.getIndex(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(getIndexResponse);

    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);

    AcknowledgedResponse deleteResponse = mock(AcknowledgedResponse.class);
    when(deleteResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.deleteIndex(
            any(OperationFingerprint.class),
            any(DeleteIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(deleteResponse);

    ESIndexBuilder.cleanOrphanedIndices(
        searchClient, opContext, elasticSearchConfiguration, indexState, Set.of(excludedOrphan));

    ArgumentCaptor<DeleteIndexRequest> deleteCaptor =
        ArgumentCaptor.forClass(DeleteIndexRequest.class);
    verify(searchClient)
        .deleteIndex(
            any(OperationContext.class), deleteCaptor.capture(), any(RequestOptions.class));
    assertEquals(deleteCaptor.getAllValues().size(), 1);
    assertEquals(deleteCaptor.getValue().indices()[0], deletableOrphan);
  }

  @Test
  void testCleanIndex_DoesNotDeleteSemanticSiblingIndex() throws Exception {
    // The base entity config's clean pattern (e.g. datasetindex_v2_*) also matches the live
    // semantic index (datasetindex_v2_semantic). The bare semantic index is alias-less and old, so
    // it otherwise satisfies the orphan condition, but it must NOT be deleted as an orphan of the
    // base entity config. Its own backing indices (datasetindex_v2_semantic_<ts>) are NOT semantic
    // per isSemanticEntityIndex (they end in a timestamp), so a stale, alias-less one must still be
    // deleted - the guard protects only the bare name, not the semantic index's backing churn.
    // Names are derived from the context's IndexConvention so the semantic suffix (and any
    // configured prefix) match what isSemanticEntityIndex expects.
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    String baseName = indexConvention.getEntityIndexName(opContext, "dataset");
    String semanticSibling = indexConvention.getEntityIndexNameSemantic(opContext, "dataset");
    String baseBackingOrphan = baseName + "_1700000000000";
    String semanticBackingOrphan = semanticSibling + "_1700000000000";

    ReindexConfig baseConfig = mock(ReindexConfig.class);
    when(baseConfig.name()).thenReturn(baseName);
    when(baseConfig.indexPattern()).thenReturn(baseName + "*");
    when(baseConfig.indexCleanPattern()).thenReturn(baseName + "_*");

    long tenDaysAgo = System.currentTimeMillis() - 10L * 24 * 60 * 60 * 1000;

    GetIndexResponse getIndexResponse = mock(GetIndexResponse.class);
    when(getIndexResponse.getIndices())
        .thenReturn(new String[] {baseBackingOrphan, semanticSibling, semanticBackingOrphan});
    when(getIndexResponse.getSetting(anyString(), eq("index.creation_date")))
        .thenReturn(String.valueOf(tenDaysAgo));
    // All alias-less: the two backing indices are genuine orphans; the bare semantic index is live
    // but addressed by physical name (no alias).
    when(getIndexResponse.getAliases())
        .thenReturn(
            Map.of(
                baseBackingOrphan,
                List.of(),
                semanticSibling,
                List.of(),
                semanticBackingOrphan,
                List.of()));

    when(searchClient.getIndex(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(getIndexResponse);
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);

    AcknowledgedResponse deleteResponse = mock(AcknowledgedResponse.class);
    when(deleteResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.deleteIndex(
            any(OperationFingerprint.class),
            any(DeleteIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(deleteResponse);

    ESIndexBuilder.cleanOrphanedIndices(
        searchClient, opContext, elasticSearchConfiguration, baseConfig, Set.of());

    ArgumentCaptor<DeleteIndexRequest> deleteCaptor =
        ArgumentCaptor.forClass(DeleteIndexRequest.class);
    verify(searchClient, times(2))
        .deleteIndex(
            any(OperationContext.class), deleteCaptor.capture(), any(RequestOptions.class));
    Set<String> deleted = new HashSet<>();
    for (DeleteIndexRequest request : deleteCaptor.getAllValues()) {
      deleted.add(request.indices()[0]);
    }
    assertTrue(deleted.contains(baseBackingOrphan), "Base backing orphan should be deleted");
    assertTrue(
        deleted.contains(semanticBackingOrphan), "Stale semantic backing orphan should be deleted");
    assertFalse(deleted.contains(semanticSibling), "Live bare semantic index must not be deleted");
  }

  @Test
  void testApplyMappings_WithStructuredProperties() throws IOException {
    Map<String, Object> currentMappings = createTestMappings();
    Map<String, Object> targetMappings =
        createTestMappingsWithStructuredProperties(Collections.emptyMap());

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.isPureMappingsAddition()).thenReturn(false);
    when(indexState.isPureStructuredPropertyAddition()).thenReturn(true);
    when(indexState.currentMappings()).thenReturn(currentMappings);
    when(indexState.targetMappings()).thenReturn(targetMappings);

    AcknowledgedResponse putMappingResponse = mock(AcknowledgedResponse.class);
    when(putMappingResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(putMappingResponse);

    // Execute
    indexBuilder.applyMappings(opContext, indexState, false);

    // Verify
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testApplyMappings_StripsKnnVectorWhenIndexKnnCannotBeEnabled() throws IOException {
    Map<String, Object> targetMappings = new HashMap<>();
    Map<String, Object> properties = new HashMap<>();
    properties.put("field1", ImmutableMap.of("type", "text"));
    properties.put("resolvedTextSha256", ImmutableMap.of("type", "keyword"));
    properties.put(
        "embeddings",
        ImmutableMap.of(
            "properties",
            ImmutableMap.of(
                "model_a",
                ImmutableMap.of(
                    "properties",
                    ImmutableMap.of(
                        "vector",
                        ImmutableMap.of(
                            "type",
                            ReindexConfig.KNN_VECTOR_TYPE,
                            "dimension",
                            8,
                            "method",
                            ImmutableMap.of("name", "hnsw")))))));
    targetMappings.put("properties", properties);

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.isPureMappingsAddition()).thenReturn(true);
    when(indexState.cannotApplyKnnVectorMappingInPlace()).thenReturn(true);
    when(indexState.targetMappings()).thenReturn(targetMappings);

    AcknowledgedResponse putMappingResponse = mock(AcknowledgedResponse.class);
    when(putMappingResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(putMappingResponse);

    indexBuilder.applyMappings(opContext, indexState, true);

    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));
    String source = captor.getValue().source().utf8ToString();
    assertFalse(source.contains(ReindexConfig.KNN_VECTOR_TYPE));
    assertTrue(source.contains("field1"));
    assertTrue(source.contains("resolvedTextSha256"));
    assertTrue(
        targetMappings.toString().contains(ReindexConfig.KNN_VECTOR_TYPE),
        "targetMappings must still include knn_vector for createIndex/reindex");
  }

  @Test
  @SuppressWarnings("unchecked")
  void testApplyMappings_LeavesMappedStructuredPropertiesOutOfThePut() throws IOException {
    // The live index mapped two properties dynamically as text: propA as a plain field, and a
    // versioned property as the nested objects the engine reports for it. Their definitions map
    // keyword, a type change put-mapping rejects. The target also adds a regular field and a new
    // property.
    Map<String, Object> current =
        Map.of(
            "properties",
            Map.of(
                "field1",
                Map.of("type", "text"),
                STRUCTURED_PROPERTY_MAPPING_FIELD,
                Map.of(
                    "dynamic",
                    "false",
                    "properties",
                    Map.of(
                        "propA",
                        Map.of("type", "text"),
                        "_versioned",
                        Map.of(
                            "properties",
                            Map.of(
                                "propB",
                                Map.of(
                                    "properties",
                                    Map.of(
                                        "v1",
                                        Map.of(
                                            "properties",
                                            Map.of("string", Map.of("type", "text")))))))))));
    Map<String, Object> target =
        Map.of(
            "properties",
            Map.of(
                "field1",
                Map.of("type", "text"),
                "field3",
                Map.of("type", "keyword"),
                STRUCTURED_PROPERTY_MAPPING_FIELD,
                Map.of(
                    "type",
                    "object",
                    "dynamic",
                    false,
                    "properties",
                    Map.of(
                        "propA",
                        Map.of("type", "keyword"),
                        "_versioned.propB.v1.string",
                        Map.of("type", "keyword"),
                        "propC",
                        Map.of("type", "double")))));
    ReindexConfig indexState =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .currentMappings(current)
            .targetMappings(target)
            .build();
    assertTrue(indexState.isPureMappingsAddition());
    assertTrue(indexState.hasStructuredPropertyTypeMismatch());
    assertFalse(indexState.requiresReindex());

    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mock(AcknowledgedResponse.class));

    indexBuilder.applyMappings(opContext, indexState, true);

    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));
    Map<String, Object> putProperties =
        (Map<String, Object>)
            ReindexConfig.OBJECT_MAPPER
                .readValue(captor.getValue().source().utf8ToString(), Map.class)
                .get("properties");
    assertTrue(putProperties.containsKey("field3"));
    Map<String, Object> putStructuredProperties =
        (Map<String, Object>) putProperties.get(STRUCTURED_PROPERTY_MAPPING_FIELD);
    assertEquals(
        ((Map<String, Object>) putStructuredProperties.get("properties")).keySet(),
        Set.of("propC"));
    // A reindex still builds the index from the definitions.
    assertTrue(indexState.targetMappings().toString().contains("propA={type=keyword}"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void testApplyMappings_RetriesWithoutNewStructuredPropertiesWhenThePutIsRejected()
      throws IOException {
    ReindexConfig indexState =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .currentMappings(
                Map.of(
                    "properties",
                    Map.of(
                        "field1",
                        Map.of("type", "text"),
                        STRUCTURED_PROPERTY_MAPPING_FIELD,
                        Map.of(
                            "dynamic",
                            "false",
                            "properties",
                            Map.of("propA", Map.of("type", "keyword"))))))
            .targetMappings(
                Map.of(
                    "properties",
                    Map.of(
                        "field1",
                        Map.of("type", "text"),
                        "field3",
                        Map.of("type", "keyword"),
                        STRUCTURED_PROPERTY_MAPPING_FIELD,
                        Map.of(
                            "type",
                            "object",
                            "dynamic",
                            false,
                            "properties",
                            Map.of(
                                "propA",
                                Map.of("type", "keyword"),
                                "propC",
                                Map.of("type", "double"))))))
            .build();
    // The new property would push the index past its total-fields limit; Elasticsearch 8 reports
    // the rejection this way.
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(
            new ElasticsearchException(
                "indices.put_mapping",
                ErrorResponse.of(
                    response ->
                        response
                            .status(400)
                            .error(
                                error ->
                                    error
                                        .type("illegal_argument_exception")
                                        .reason(
                                            "Limit of total fields [1000] has been exceeded")))))
        .thenReturn(mock(AcknowledgedResponse.class));

    indexBuilder.applyMappings(opContext, indexState, true);

    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient, times(2))
        .putIndexMapping(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));
    Map<String, Object> retried =
        (Map<String, Object>)
            ReindexConfig.OBJECT_MAPPER
                .readValue(captor.getAllValues().get(1).source().utf8ToString(), Map.class)
                .get("properties");
    assertTrue(retried.containsKey("field3"));
    assertTrue(
        ((Map<String, Object>)
                ((Map<String, Object>) retried.get(STRUCTURED_PROPERTY_MAPPING_FIELD))
                    .get("properties"))
            .isEmpty());
  }

  @Test
  void testApplyMappings_RetryFailurePropagates() throws IOException {
    ReindexConfig indexState =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .currentMappings(Map.of("properties", Map.of("field1", Map.of("type", "text"))))
            .targetMappings(
                Map.of(
                    "properties",
                    Map.of(
                        "field1",
                        Map.of("type", "text"),
                        "field3",
                        Map.of("type", "keyword"),
                        STRUCTURED_PROPERTY_MAPPING_FIELD,
                        Map.of(
                            "type",
                            "object",
                            "dynamic",
                            false,
                            "properties",
                            Map.of("propC", Map.of("type", "double"))))))
            .build();
    // The rejection is not about the new property, so the retry without it is rejected too.
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(
            mappingRejection("mapper [field3] cannot be changed from type [text] to [keyword]"));

    assertThrows(
        OpenSearchStatusException.class,
        () -> indexBuilder.applyMappings(opContext, indexState, true));
    verify(searchClient, times(2))
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  /** A put-mapping rejection as the OpenSearch shim reports it. */
  private static OpenSearchStatusException mappingRejection(String reason) {
    return new OpenSearchStatusException(
        "OpenSearch exception [type=illegal_argument_exception, reason=" + reason + "]",
        RestStatus.BAD_REQUEST);
  }

  @Test
  void testApplyMappings_BadRequestOtherThanAMappingRejectionIsNotRetried() throws IOException {
    // A closed index is also a 400, and dropping the new property would not help.
    ReindexConfig indexState = structuredPropertyAdditionState(Settings.EMPTY, new HashMap<>());
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(
            new OpenSearchStatusException(
                "OpenSearch exception [type=index_closed_exception, reason=closed]",
                RestStatus.BAD_REQUEST));

    assertThrows(
        OpenSearchStatusException.class,
        () -> indexBuilder.applyMappings(opContext, indexState, true));
    verify(searchClient, times(1))
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testApplyMappings_PutFailureOtherThanARejectionIsNotRetried() throws IOException {
    // The full put may succeed on the next run, so dropping the new property would lose it.
    ReindexConfig indexState = structuredPropertyAdditionState(Settings.EMPTY, new HashMap<>());
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(
            new OpenSearchStatusException(
                "process_cluster_event_timeout_exception", RestStatus.SERVICE_UNAVAILABLE));

    assertThrows(
        OpenSearchStatusException.class,
        () -> indexBuilder.applyMappings(opContext, indexState, true));
    verify(searchClient, times(1))
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testApplyMappings_DefinitionUpsertPutFailurePropagates() throws IOException {
    // A definition upsert passes suppressError=false; its put exists to add the new property.
    ReindexConfig indexState = structuredPropertyAdditionState(Settings.EMPTY, new HashMap<>());
    assertTrue(indexState.isPureStructuredPropertyAddition());
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(mappingRejection("Limit of total fields [1000] has been exceeded"));

    assertThrows(
        OpenSearchStatusException.class,
        () -> indexBuilder.applyMappings(opContext, indexState, false));
    verify(searchClient, times(1))
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testReindex_DestinationFailureOtherThanARejectionPropagates() throws Exception {
    // Only a rejection falls back to the structured property fields the index maps now.
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetSettings()).thenReturn(Map.of("index", Map.of("number_of_shards", "6")));
    org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse taskListResponse =
        mock(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse.class);
    when(taskListResponse.getTasks()).thenReturn(new ArrayList<>());
    when(searchClient.listTasks(
            any(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest.class), any()))
        .thenReturn(taskListResponse);
    OpenSearchStatusException unavailable =
        new OpenSearchStatusException(
            "process_cluster_event_timeout_exception", RestStatus.SERVICE_UNAVAILABLE);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenThrow(unavailable);

    RuntimeException thrown =
        assertThrows(RuntimeException.class, () -> indexBuilder.buildIndex(opContext, indexState));
    Assert.assertSame(thrown.getCause(), unavailable);
    verify(searchClient, times(1))
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testAddUnmappedStructuredPropertyFields_RejectionPropagates() throws IOException {
    // Before a fill, a rejected put fails instead of leaving the filled values unsearchable.
    ReindexConfig indexState = structuredPropertyAdditionState(Settings.EMPTY, new HashMap<>());
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(mappingRejection("Limit of total fields [1000] has been exceeded"));

    assertThrows(
        OpenSearchStatusException.class,
        () -> indexBuilder.addUnmappedStructuredPropertyFields(opContext, indexState));
  }

  @Test
  @SuppressWarnings("unchecked")
  void testBuildIndex_AddsNewStructuredPropertiesWhenNothingElseChanges() throws IOException {
    ReindexConfig indexState = structuredPropertyAdditionState(Settings.EMPTY, new HashMap<>());
    assertFalse(indexState.requiresApplyMappings());
    assertFalse(indexState.requiresApplySettings());
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mock(AcknowledgedResponse.class));

    assertEquals(
        indexBuilder.buildIndex(opContext, indexState),
        ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED);

    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));
    Map<String, Object> putStructuredProperties =
        (Map<String, Object>)
            ((Map<String, Object>)
                    ReindexConfig.OBJECT_MAPPER
                        .readValue(captor.getValue().source().utf8ToString(), Map.class)
                        .get("properties"))
                .get(STRUCTURED_PROPERTY_MAPPING_FIELD);
    assertEquals(
        ((Map<String, Object>) putStructuredProperties.get("properties")).keySet(),
        Set.of("propC"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void testBuildIndex_SettingsChangeAlsoAddsNewStructuredProperties() throws IOException {
    ReindexConfig indexState =
        structuredPropertyAdditionState(
            Settings.builder().put("index.refresh_interval", "3s").build(),
            Map.of("index", Map.of("refresh_interval", "1s")));
    assertFalse(indexState.requiresApplyMappings());
    assertTrue(indexState.requiresApplySettings());
    AcknowledgedResponse acknowledged = mock(AcknowledgedResponse.class);
    when(acknowledged.isAcknowledged()).thenReturn(true);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(acknowledged);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(acknowledged);

    assertEquals(
        indexBuilder.buildIndex(opContext, indexState),
        ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED);

    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));
    Map<String, Object> putStructuredProperties =
        (Map<String, Object>)
            ((Map<String, Object>)
                    ReindexConfig.OBJECT_MAPPER
                        .readValue(captor.getValue().source().utf8ToString(), Map.class)
                        .get("properties"))
                .get(STRUCTURED_PROPERTY_MAPPING_FIELD);
    assertEquals(
        ((Map<String, Object>) putStructuredProperties.get("properties")).keySet(),
        Set.of("propC"));
  }

  /** The index maps propA; the definitions add propC, and no other mapping changes. */
  private static ReindexConfig structuredPropertyAdditionState(
      Settings currentSettings, Map<String, Object> targetSettings) {
    return ReindexConfig.builder()
        .name(TEST_INDEX_NAME)
        .exists(true)
        .currentSettings(currentSettings)
        .targetSettings(targetSettings)
        .currentMappings(
            Map.of(
                "properties",
                Map.of(
                    STRUCTURED_PROPERTY_MAPPING_FIELD,
                    Map.of(
                        "dynamic",
                        "false",
                        "properties",
                        Map.of("propA", Map.of("type", "keyword"))))))
        .targetMappings(
            Map.of(
                "properties",
                Map.of(
                    STRUCTURED_PROPERTY_MAPPING_FIELD,
                    Map.of(
                        "type",
                        "object",
                        "dynamic",
                        false,
                        "properties",
                        Map.of(
                            "propA",
                            Map.of("type", "keyword"),
                            "propC",
                            Map.of("type", "double"))))))
        .build();
  }

  @Test
  @SuppressWarnings("unchecked")
  void testBuildIndex_AddsNewStructuredPropertiesAloneWhenOtherChangesWaitForReindex()
      throws IOException {
    ReindexConfig indexState =
        newStructuredPropertyBesideChangesThatWaitForReindex(
            Settings.builder().put("index.refresh_interval", "3s").build(),
            Map.of("index", Map.of("refresh_interval", "1s")),
            false);
    assertTrue(indexState.hasStructuredPropertyTypeMismatch());
    assertFalse(indexState.isPureStructuredPropertyAddition());
    assertFalse(indexState.requiresReindex());
    AcknowledgedResponse acknowledged = mock(AcknowledgedResponse.class);
    when(acknowledged.isAcknowledged()).thenReturn(true);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(acknowledged);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(acknowledged);

    assertEquals(
        indexBuilder.buildIndex(opContext, indexState),
        ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED);

    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));
    Map<String, Object> putProperties =
        (Map<String, Object>)
            ReindexConfig.OBJECT_MAPPER
                .readValue(captor.getValue().source().utf8ToString(), Map.class)
                .get("properties");
    // field1 and propA keep their live mappings until a reindex; sending either would fail the put.
    assertEquals(putProperties.keySet(), Set.of(STRUCTURED_PROPERTY_MAPPING_FIELD));
    assertEquals(
        ((Map<String, Object>)
                ((Map<String, Object>) putProperties.get(STRUCTURED_PROPERTY_MAPPING_FIELD))
                    .get("properties"))
            .keySet(),
        Set.of("propC"));
  }

  @Test
  void testApplyMappings_RejectedNewStructuredPropertiesDoNotFailSystemUpdate() throws IOException {
    ReindexConfig indexState =
        newStructuredPropertyBesideChangesThatWaitForReindex(
            Settings.EMPTY, new HashMap<>(), false);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(mappingRejection("Limit of total fields [1000] has been exceeded"));

    indexBuilder.applyMappings(opContext, indexState, true);

    verify(searchClient, times(1))
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void testApplyMappings_DefinitionUpsertAddsItsFieldWhileAReindexIsPending() throws IOException {
    // A definition upsert calls applyMappings directly, even when field1's change waits for a
    // reindex.
    ReindexConfig indexState =
        newStructuredPropertyBesideChangesThatWaitForReindex(Settings.EMPTY, new HashMap<>(), true);
    assertTrue(indexState.requiresReindex());
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mock(AcknowledgedResponse.class));

    indexBuilder.applyMappings(opContext, indexState, false);

    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));
    Map<String, Object> putProperties =
        (Map<String, Object>)
            ReindexConfig.OBJECT_MAPPER
                .readValue(captor.getValue().source().utf8ToString(), Map.class)
                .get("properties");
    assertEquals(putProperties.keySet(), Set.of(STRUCTURED_PROPERTY_MAPPING_FIELD));
    assertEquals(
        ((Map<String, Object>)
                ((Map<String, Object>) putProperties.get(STRUCTURED_PROPERTY_MAPPING_FIELD))
                    .get("properties"))
            .keySet(),
        Set.of("propC"));
  }

  @Test
  void testApplyMappings_DefinitionUpsertRejectionPropagates() throws IOException {
    ReindexConfig indexState =
        newStructuredPropertyBesideChangesThatWaitForReindex(Settings.EMPTY, new HashMap<>(), true);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(mappingRejection("Limit of total fields [1000] has been exceeded"));

    assertThrows(
        OpenSearchStatusException.class,
        () -> indexBuilder.applyMappings(opContext, indexState, false));
  }

  @Test
  void testApplyMappings_NewStructuredPropertiesPutFailureOtherThanARejectionPropagates()
      throws IOException {
    ReindexConfig indexState =
        newStructuredPropertyBesideChangesThatWaitForReindex(
            Settings.EMPTY, new HashMap<>(), false);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(new IOException("Connection reset"));

    assertThrows(IOException.class, () -> indexBuilder.applyMappings(opContext, indexState, true));
  }

  /**
   * The index maps field1 as text where the target maps keyword, and propA as text where its
   * definition maps keyword; neither can change in place. The definitions also add propC.
   */
  private static ReindexConfig newStructuredPropertyBesideChangesThatWaitForReindex(
      Settings currentSettings, Map<String, Object> targetSettings, boolean mappingsReindex) {
    return ReindexConfig.builder()
        .name(TEST_INDEX_NAME)
        .exists(true)
        .enableIndexMappingsReindex(mappingsReindex)
        .currentSettings(currentSettings)
        .targetSettings(targetSettings)
        .currentMappings(
            Map.of(
                "properties",
                Map.of(
                    "field1",
                    Map.of("type", "text"),
                    STRUCTURED_PROPERTY_MAPPING_FIELD,
                    Map.of(
                        "dynamic",
                        "false",
                        "properties",
                        Map.of("propA", Map.of("type", "text"))))))
        .targetMappings(
            Map.of(
                "properties",
                Map.of(
                    "field1",
                    Map.of("type", "keyword"),
                    STRUCTURED_PROPERTY_MAPPING_FIELD,
                    Map.of(
                        "type",
                        "object",
                        "dynamic",
                        false,
                        "properties",
                        Map.of(
                            "propA",
                            Map.of("type", "keyword"),
                            "propC",
                            Map.of("type", "double"))))))
        .build();
  }

  @Test
  void testApplyMappings_PutFailureWithoutNewStructuredPropertiesPropagates() throws IOException {
    ReindexConfig indexState =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .currentMappings(Map.of("properties", Map.of("field1", Map.of("type", "text"))))
            .targetMappings(
                Map.of(
                    "properties",
                    Map.of("field1", Map.of("type", "text"), "field3", Map.of("type", "keyword"))))
            .build();
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenThrow(new RuntimeException("mapper conflict"));

    assertThrows(
        RuntimeException.class, () -> indexBuilder.applyMappings(opContext, indexState, true));
    verify(searchClient, times(1))
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testBuildIndex_KnnMismatchWithSettingsReindexEnabledDoesNotPutMapping() throws IOException {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresApplySettings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.currentMappings()).thenReturn(createTestMappings());
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    assertTrue(indexState.requiresReindex());

    try {
      indexBuilder.buildIndex(opContext, indexState);
    } catch (RuntimeException ignored) {
      // reindex() needs more cluster mocks; we only care that put-mapping is not used
    }

    verify(searchClient, never())
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testApplyMappings_NeverSendsTheDocIdSchemeStamp() throws IOException {
    // _meta.docIdScheme is provenance written at creation; a put-mapping onto an existing index
    // must not relabel it as current (see V3DocumentIdScheme).
    Map<String, Object> targetMappings = new HashMap<>(createTestMappings());
    targetMappings.put(
        V3DocumentIdScheme.META, Map.of(V3DocumentIdScheme.DOC_ID_SCHEME, "sha256-urn"));
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.isPureMappingsAddition()).thenReturn(true);
    when(indexState.currentMappings()).thenReturn(createTestMappings());
    when(indexState.targetMappings()).thenReturn(targetMappings);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mock(AcknowledgedResponse.class));

    indexBuilder.applyMappings(opContext, indexState, false);

    ArgumentCaptor<PutMappingRequest> request = ArgumentCaptor.forClass(PutMappingRequest.class);
    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class), request.capture(), any(RequestOptions.class));
    String sent = request.getValue().source().utf8ToString();
    Assert.assertFalse(
        sent.contains(V3DocumentIdScheme.META), "put-mapping must not carry _meta: " + sent);
    assertTrue(sent.contains("properties"));
  }

  @Test
  void testApplyMappings_WithInPlaceMappingParameterUpdate() throws IOException {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.isPureMappingsAddition()).thenReturn(false);
    when(indexState.isPureStructuredPropertyAddition()).thenReturn(false);
    when(indexState.isInPlaceMappingParameterUpdate()).thenReturn(true);
    when(indexState.currentMappings()).thenReturn(createTestMappings());
    when(indexState.targetMappings()).thenReturn(createTestMappings());

    AcknowledgedResponse putMappingResponse = mock(AcknowledgedResponse.class);
    when(putMappingResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class)))
        .thenReturn(putMappingResponse);

    indexBuilder.applyMappings(opContext, indexState, false);

    verify(searchClient)
        .putIndexMapping(
            any(OperationFingerprint.class),
            any(PutMappingRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testBuildIndex_HandlesOpenSearchStatusException() throws IOException {
    // Setup
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(false);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    // Simulate OpenSearchStatusException
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenThrow(new OpenSearchStatusException("Index is read-only", RestStatus.FORBIDDEN));

    // Execute and verify exception
    assertThrows(
        OpenSearchStatusException.class, () -> indexBuilder.buildIndex(opContext, indexState));
  }

  @Test
  void testCreateIndex_TimeoutButIndexExists_ProceedsWithoutRetry() throws IOException {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(false);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenThrow(new IOException("Connection timed out"));
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);

    indexBuilder.buildIndex(opContext, indexState);

    verify(searchClient, times(1))
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
    verify(searchClient)
        .indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class));
  }

  @Test
  void testCreateIndex_FailsThenSucceedsOnRetry() throws IOException {
    when(buildIndicesConfig.isCreateIndexRetryEnabled()).thenReturn(true);

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(false);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenThrow(new IOException("Connection reset"))
        .thenReturn(createResponse);
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);

    ReindexResult result = indexBuilder.buildIndex(opContext, indexState);

    assertEquals(result, ReindexResult.CREATED_NEW);
    verify(searchClient, times(2))
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testCreateIndex_FailsTwice_ThrowsException() throws Exception {
    when(buildIndicesConfig.isCreateIndexRetryEnabled()).thenReturn(true);

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(false);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenThrow(new IOException("Connection reset"));
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);

    assertThrows(Exception.class, () -> indexBuilder.buildIndex(opContext, indexState));
    verify(searchClient, times(2))
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
  }

  @Test
  void testGetCount_WithRefresh() throws IOException {
    // Setup
    org.opensearch.action.admin.indices.refresh.RefreshResponse refreshResponse =
        mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(refreshResponse);

    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(42L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    // Execute
    long count = indexBuilder.getCount(opContext, TEST_INDEX_NAME);

    // Verify
    assertEquals(count, 42L);
    verify(searchClient)
        .refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class));
  }

  @Test
  void testCreateOperationSummary_ComplexScenarios() {
    // Test 1: Increased replicas
    Map<String, Object> increaseResult = new HashMap<>();
    increaseResult.put("indexName", TEST_INDEX_NAME);
    increaseResult.put("dryRun", false);
    increaseResult.put("documentCount", 100L);
    increaseResult.put("currentReplicas", 0);
    increaseResult.put("changed", true);

    Map<String, Object> reduceResult = new HashMap<>();
    reduceResult.put("changed", false);

    String summary = indexBuilder.createOperationSummary(increaseResult, reduceResult);

    assertTrue(summary.contains("LIVE"));
    assertTrue(summary.contains("Active"));
    assertTrue(summary.contains("100 docs"));
    assertTrue(summary.contains("increased"));

    // Test 2: Reduced replicas
    increaseResult.put("changed", false);
    increaseResult.put("documentCount", 0L);
    increaseResult.put("currentReplicas", 2);
    reduceResult.put("changed", true);

    summary = indexBuilder.createOperationSummary(increaseResult, reduceResult);

    assertTrue(summary.contains("Empty"));
    assertTrue(summary.contains("0 docs"));
    assertTrue(summary.contains("reduced"));
  }

  @Test(dataProvider = "settingsOverrideData")
  void testIndexSettingOverrides(
      String indexName, Map<String, String> overrides, String expectedRefreshInterval)
      throws IOException {
    // Setup
    Map<String, Map<String, String>> indexOverrides = new HashMap<>();
    indexOverrides.put("datasetindex_v2", overrides);

    ESIndexBuilder builderWithOverrides =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            indexOverrides,
            gitVersion,
            searchClient);

    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);

    // Execute
    ReindexConfig result =
        builderWithOverrides.buildReindexState(
            opContext, indexName, createTestMappings(), createTestSettings());

    // Verify
    Map<String, Object> targetSettings = result.targetSettings();
    Map<String, Object> indexSettings = (Map<String, Object>) targetSettings.get("index");
    // refresh_interval in settingsOverrides is ignored; the service interval wins.
    assertEquals(indexSettings.get("refresh_interval"), expectedRefreshInterval);
    if (overrides.containsKey("number_of_replicas")) {
      assertEquals(
          String.valueOf(indexSettings.get("number_of_replicas")),
          overrides.get("number_of_replicas"));
    }
  }

  @Test
  public void testExistingIndexRefreshChangeDoesNotRequireReindex() throws Exception {
    ReindexConfig changed =
        reindexStateWithCurrentRefresh(Settings.builder().put("index.refresh_interval", "10s"));
    assertFalse(changed.requiresReindex());
    assertTrue(changed.requiresApplySettings());
    Map<String, Object> indexSettings = (Map<String, Object>) changed.targetSettings().get("index");
    assertEquals(indexSettings.get("refresh_interval"), "1s");

    AcknowledgedResponse acknowledged = mock(AcknowledgedResponse.class);
    when(acknowledged.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(any(), any(), any())).thenReturn(acknowledged);
    assertEquals(
        indexBuilder.buildIndex(opContext, changed),
        ReindexResult.NOT_REQUIRED_MAPPINGS_SETTINGS_APPLIED);
    verify(searchClient).updateIndexSettings(any(), any(), any());
  }

  @Test
  public void testRefreshDurationEqualityIsNotASettingsChange() throws Exception {
    ReindexConfig same =
        reindexStateWithCurrentRefresh(Settings.builder().put("index.refresh_interval", "1000ms"));
    assertFalse(same.requiresReindex());
    assertFalse(same.requiresApplySettings());
  }

  private ReindexConfig reindexStateWithCurrentRefresh(Settings.Builder current) throws Exception {
    Map<String, Object> mappings = Map.of();
    when(searchClient.indexExists(any(), any(), any())).thenReturn(true);
    Settings currentSettings =
        current
            .put("index.number_of_shards", String.valueOf(NUM_SHARDS))
            .put("index.number_of_replicas", String.valueOf(NUM_REPLICAS))
            .build();
    GetSettingsResponse settingsResponse = mock(GetSettingsResponse.class);
    when(settingsResponse.getIndexToSettings())
        .thenReturn(Map.of(TEST_INDEX_NAME, currentSettings));
    when(searchClient.getIndexSettings(any(), any(), any())).thenReturn(settingsResponse);
    GetMappingsResponse mappingsResponse = mock(GetMappingsResponse.class);
    MappingMetadata mappingMetadata = mock(MappingMetadata.class);
    when(mappingMetadata.getSourceAsMap()).thenReturn(mappings);
    when(mappingsResponse.mappings()).thenReturn(Map.of(TEST_INDEX_NAME, mappingMetadata));
    when(searchClient.getIndexMapping(any(), any(), any())).thenReturn(mappingsResponse);
    return indexBuilder.buildReindexState(opContext, TEST_INDEX_NAME, mappings, Map.of());
  }

  @Test
  void testIndexSettingOverridesDeepMergeAnalysis() throws IOException {
    // Generated settings carry a full analysis block
    Map<String, Object> generated = new HashMap<>(createTestSettings());
    generated.put(
        "analysis",
        Map.of(
            "filter", Map.of("min_length", Map.of("type", "length", "min", "3")),
            "analyzer",
                Map.of(
                    "word_delimited",
                        Map.of("tokenizer", "main_tokenizer", "filter", List.of("min_length")),
                    "keyword", Map.of("tokenizer", "keyword"))));

    // Override names only what changes: a new filter and one analyzer's filter chain
    Map<String, Map<String, Object>> indexOverrides = new HashMap<>();
    indexOverrides.put(
        TEST_INDEX_NAME,
        Map.of(
            "number_of_shards",
            "3",
            "analysis",
            Map.of(
                "filter", Map.of("min_length_2", Map.of("type", "length", "min", "2")),
                "analyzer", Map.of("word_delimited", Map.of("filter", List.of("min_length_2"))))));

    ESIndexBuilder builderWithOverrides =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            indexOverrides,
            gitVersion,
            searchClient);
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);

    ReindexConfig result =
        builderWithOverrides.buildReindexState(
            opContext, TEST_INDEX_NAME, createTestMappings(), generated);

    Map<String, Object> index = (Map<String, Object>) result.targetSettings().get("index");
    assertEquals(index.get("number_of_shards"), "3");
    assertEquals(index.get("refresh_interval"), REFRESH_INTERVAL_SECONDS + "s");
    Map<String, Object> analysis = (Map<String, Object>) index.get("analysis");
    Map<String, Object> filters = (Map<String, Object>) analysis.get("filter");
    // generated filter kept, override filter added
    assertEquals(filters.get("min_length"), Map.of("type", "length", "min", "3"));
    assertEquals(filters.get("min_length_2"), Map.of("type", "length", "min", "2"));
    Map<String, Object> analyzers = (Map<String, Object>) analysis.get("analyzer");
    // untouched analyzer kept as generated
    assertEquals(analyzers.get("keyword"), Map.of("tokenizer", "keyword"));
    // overridden analyzer: list replaced, sibling keys kept
    Map<String, Object> wordDelimited = (Map<String, Object>) analyzers.get("word_delimited");
    assertEquals(wordDelimited.get("filter"), List.of("min_length_2"));
    assertEquals(wordDelimited.get("tokenizer"), "main_tokenizer");
    // generated maps are immutable Map.of: merging copied them instead of writing into them
    assertEquals(
        ((Map<String, Object>) generated.get("analysis")).get("filter"),
        Map.of("min_length", Map.of("type", "length", "min", "3")));
  }

  @Test
  void testIndexSettingOverridesExistingIndexUnchangedAnalysisNoReindex() throws IOException {
    mockExistingIndex(storedAnalysis("2"));

    ReindexConfig result =
        builderWithAnalysisOverride()
            .buildReindexState(
                opContext, TEST_INDEX_NAME, createTestMappings(), generatedAnalysis());

    assertTrue(result.exists());
    assertFalse(result.isSettingsReindex());
    assertFalse(result.requiresReindex());
  }

  @Test
  void testIndexSettingOverridesExistingIndexChangedAnalysisReindex() throws IOException {
    // Stored index still has the old filter value
    mockExistingIndex(storedAnalysis("3"));

    ReindexConfig result =
        builderWithAnalysisOverride()
            .buildReindexState(
                opContext, TEST_INDEX_NAME, createTestMappings(), generatedAnalysis());

    assertTrue(result.exists());
    assertTrue(result.isSettingsReindex());
  }

  private Map<String, Object> generatedAnalysis() {
    return Map.of(
        "analysis",
        Map.of(
            "filter", Map.of("min_length", Map.of("type", "length", "min", "3")),
            "analyzer",
                Map.of(
                    "word_delimited",
                    Map.of("tokenizer", "main", "filter", List.of("min_length")))));
  }

  private ESIndexBuilder builderWithAnalysisOverride() {
    Map<String, Map<String, Object>> overrides =
        Map.of(
            TEST_INDEX_NAME,
            Map.of(
                "analysis",
                Map.of(
                    "filter", Map.of("min_length_2", Map.of("type", "length", "min", "2")),
                    "analyzer",
                        Map.of("word_delimited", Map.of("filter", List.of("min_length_2"))))));
    return new ESIndexBuilder(
        searchClient,
        elasticSearchConfiguration,
        TEST_ES_STRUCT_PROPS_DISABLED,
        overrides,
        gitVersion,
        searchClient);
  }

  /** Stored settings as the engine returns them after the override was applied once. */
  private Settings storedAnalysis(String minLength2) {
    return Settings.builder()
        .put("index.number_of_shards", String.valueOf(NUM_SHARDS))
        .put("index.number_of_replicas", String.valueOf(NUM_REPLICAS))
        .put("index.refresh_interval", REFRESH_INTERVAL_SECONDS + "s")
        .put("index.analysis.filter.min_length.type", "length")
        .put("index.analysis.filter.min_length.min", "3")
        .put("index.analysis.filter.min_length_2.type", "length")
        .put("index.analysis.filter.min_length_2.min", minLength2)
        .put("index.analysis.analyzer.word_delimited.tokenizer", "main")
        .putList("index.analysis.analyzer.word_delimited.filter", "min_length_2")
        .build();
  }

  private void mockExistingIndex(Settings currentSettings) throws IOException {
    // searchClient is also the settings comparison; use its default (strict) comparison
    when(searchClient.indexSettingNamesForComparison(any(), any())).thenCallRealMethod();
    when(searchClient.indexSettingValuesEqual(any(), any())).thenCallRealMethod();
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(true);
    GetSettingsResponse settingsResponse = mock(GetSettingsResponse.class);
    when(settingsResponse.getIndexToSettings())
        .thenReturn(Map.of(TEST_INDEX_NAME, currentSettings));
    when(searchClient.getIndexSettings(
            any(OperationFingerprint.class),
            any(GetSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsResponse);
    GetMappingsResponse mappingsResponse = mock(GetMappingsResponse.class);
    MappingMetadata mappingMetadata = mock(MappingMetadata.class);
    when(mappingMetadata.getSourceAsMap()).thenReturn(createTestMappings());
    when(mappingsResponse.mappings()).thenReturn(Map.of(TEST_INDEX_NAME, mappingMetadata));
    when(searchClient.getIndexMapping(
            any(OperationFingerprint.class),
            any(GetMappingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mappingsResponse);
  }

  @DataProvider(name = "settingsOverrideData")
  public Object[][] provideSettingsOverrideData() {
    return new Object[][] {
      {"datasetindex_v2", Map.of("refresh_interval", "10s", "number_of_replicas", "4"), "1s"},
      {"datasetindex_v2", Map.of(), String.format("%ss", REFRESH_INTERVAL_SECONDS)},
      {
        "chartindex_v2",
        Map.of("refresh_interval", "5s"),
        String.format("%ss", REFRESH_INTERVAL_SECONDS)
      },
    };
  }

  @Test
  void testBuildReindexState_WithOpenSearch29() throws IOException {

    // Mock OpenSearch 2.9 response for root endpoint
    String responseJson =
        "{"
            + "\"name\": \"node-1\","
            + "\"cluster_name\": \"opensearch\","
            + "\"version\": {"
            + "\"number\": \"2.9.0\""
            + "},"
            + "\"tagline\": \"The OpenSearch Project\""
            + "}";

    RawResponse rootResponse = mock(RawResponse.class);
    HttpEntity rootEntity = mock(HttpEntity.class);
    when(rootEntity.getContent()).thenReturn(new ByteArrayInputStream(responseJson.getBytes()));
    when(rootResponse.getEntity()).thenReturn(rootEntity);

    // Override the mock to return OpenSearch 2.9 for root endpoint
    when(searchClient.performLowLevelRequest(
            any(OperationFingerprint.class),
            argThat(req -> req != null && req.getEndpoint().equals("/"))))
        .thenReturn(rootResponse);

    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);

    // Execute
    ReindexConfig result =
        indexBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, createTestMappings(), createTestSettings());

    // Verify codec is set for OpenSearch 2.9+
    Map<String, Object> indexSettings = (Map<String, Object>) result.targetSettings().get("index");
    assertEquals(indexSettings.get("codec"), "zstd_no_dict");
  }

  @Test
  void testReindexWithOptimizationDisabled() throws Exception {
    // Setup zone awareness enabled configuration
    when(buildIndicesConfig.isReindexOptimizationEnabled()).thenReturn(false);

    // Create index builder with zone awareness enabled
    ESIndexBuilder optimizationDisabledIndexBuilder =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient);

    // Setup index state that requires reindexing
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresApplySettings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());

    // Setup target settings with index structure
    Map<String, Object> indexSettings = new HashMap<>();
    indexSettings.put("number_of_shards", 6);
    indexSettings.put("number_of_replicas", 1);
    indexSettings.put("refresh_interval", "1s");
    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put("index", indexSettings);
    when(indexState.targetSettings()).thenReturn(targetSettings);

    // Mock index creation
    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(createResponse);

    // Mock document count to be 0 to trigger REINDEXED_SKIPPED_0DOCS path
    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(0L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    // Mock task list response - return empty list (no previous tasks)
    org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse taskListResponse =
        mock(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse.class);
    when(taskListResponse.getTasks()).thenReturn(new ArrayList<>());
    when(searchClient.listTasks(
            any(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest.class), any()))
        .thenReturn(taskListResponse);

    // Mock refreshIndex response
    org.opensearch.action.admin.indices.refresh.RefreshResponse refreshResponse =
        mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(refreshResponse);

    // Mock settings operations for reindex optimization
    GetSettingsResponse getSettingsResponse = mock(GetSettingsResponse.class);
    when(getSettingsResponse.getSetting(anyString(), eq("index.translog.flush_threshold_size")))
        .thenReturn("512mb");
    when(searchClient.getIndexSettings(
            any(OperationFingerprint.class),
            any(GetSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getSettingsResponse);

    AcknowledgedResponse settingsUpdateResponse = mock(AcknowledgedResponse.class);
    when(settingsUpdateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsUpdateResponse);

    // Mock alias operations for final rename
    GetAliasesResponse getAliasesResponse = mock(GetAliasesResponse.class);
    when(getAliasesResponse.getAliases()).thenReturn(Map.of());
    when(searchClient.getIndexAliases(
            any(OperationFingerprint.class),
            any(GetAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);

    AcknowledgedResponse aliasResponse = mock(AcknowledgedResponse.class);
    when(aliasResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(aliasResponse);

    // Execute the reindex
    ReindexResult result = optimizationDisabledIndexBuilder.buildIndex(opContext, indexState);

    // Verify the result
    assertEquals(result, ReindexResult.REINDEXED_SKIPPED_0DOCS);

    // Verify that replica settings were NOT modified during reindexing
    // When zone awareness is enabled, the number of replicas should not be set to 0
    verify(searchClient, never())
        .updateIndexSettings(
            any(OperationFingerprint.class),
            argThat(
                request ->
                    request.indices().length == 1
                        && request.indices()[0].contains(TEST_INDEX_NAME + "_")
                        && // temp index name pattern
                        request.settings().get("index.number_of_replicas") != null
                        && request.settings().get("index.number_of_replicas").equals("0")),
            any(RequestOptions.class));
  }

  /**
   * Exercises the non-zero-docs path (unlike the 0-docs test above which short-circuits before
   * submitReindex). When reindexOptimizationEnabled=false, setReindexOptimalSettings must skip all
   * settings writes AND the cluster-level /_nodes/stats heap query. The latter is the call that
   * fails in reduced-permission deployments (e.g. non-blocking system upgrades) and would otherwise
   * abort the reindex with an uncaught IOException.
   */
  @Test
  void testReindexWithOptimizationDisabled_SkipsNodeStatsAndSettingsWrites() throws Exception {
    when(buildIndicesConfig.isReindexOptimizationEnabled()).thenReturn(false);

    ESIndexBuilder optimizationDisabledIndexBuilder =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient);

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresApplySettings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());
    when(indexState.indexPattern()).thenReturn(null);

    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(createResponse);

    // Non-zero doc count drives execution through submitReindex -> setReindexOptimalSettings,
    // which is the code path guarded by the flag.
    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(100L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse taskListResponse =
        mock(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse.class);
    when(taskListResponse.getTasks()).thenReturn(new ArrayList<>());
    when(searchClient.listTasks(
            any(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest.class), any()))
        .thenReturn(taskListResponse);

    org.opensearch.action.admin.indices.refresh.RefreshResponse refreshResponse =
        mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(refreshResponse);

    AcknowledgedResponse settingsUpdateResponse = mock(AcknowledgedResponse.class);
    when(settingsUpdateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsUpdateResponse);

    when(searchClient.submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any()))
        .thenReturn("task1");

    GetAliasesResponse getAliasesResponse = mock(GetAliasesResponse.class);
    when(getAliasesResponse.getAliases()).thenReturn(Map.of());
    when(searchClient.getIndexAliases(
            any(OperationFingerprint.class),
            any(GetAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);

    AcknowledgedResponse aliasResponse = mock(AcknowledgedResponse.class);
    when(aliasResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(aliasResponse);

    ReindexResult result = optimizationDisabledIndexBuilder.buildIndex(opContext, indexState);

    // Reindex is still submitted - only the pre-reindex optimizations are skipped.
    assertEquals(result, ReindexResult.REINDEXING);
    verify(searchClient)
        .submitReindexTask(any(OperationContext.class), any(ReindexRequest.class), any());

    // Critical: the cluster-level /_nodes/stats heap query must not be issued. This is the
    // call that fails in reduced-permission deployments and was previously uncaught.
    verify(searchClient, never())
        .performLowLevelRequest(
            any(OperationFingerprint.class),
            argThat(req -> req != null && req.getEndpoint().contains("_nodes/stats")));

    // None of the optimization settings should be written to the temp index.
    verify(searchClient, never())
        .updateIndexSettings(
            any(OperationFingerprint.class),
            argThat(
                request ->
                    request != null
                        && request.indices().length == 1
                        && request.indices()[0].contains(TEST_INDEX_NAME + "_")
                        && "0".equals(request.settings().get("index.number_of_replicas"))),
            any(RequestOptions.class));
    verify(searchClient, never())
        .updateIndexSettings(
            any(OperationFingerprint.class),
            argThat(
                request ->
                    request != null
                        && request.indices().length == 1
                        && request.indices()[0].contains(TEST_INDEX_NAME + "_")
                        && "-1".equals(request.settings().get("index.refresh_interval"))),
            any(RequestOptions.class));
    verify(searchClient, never())
        .updateIndexSettings(
            any(OperationFingerprint.class),
            argThat(
                request ->
                    request != null
                        && request.indices().length == 1
                        && request.indices()[0].contains(TEST_INDEX_NAME + "_")
                        && request.settings().get("index.translog.flush_threshold_size") != null),
            any(RequestOptions.class));
  }

  /**
   * Defense-in-depth: even with reindexOptimizationEnabled=true, a failure of the cluster-level
   * /_nodes/stats call (used to pick an optimal translog.flush_threshold_size) must not abort the
   * reindex. The replica/refresh_interval tuning should still be applied, the flush_threshold
   * tuning should be skipped, and the reindex should still be submitted.
   */
  @Test
  void testReindexContinuesWhenNodeStatsFails() throws Exception {
    // Override the @BeforeMethod stub: /_nodes/stats now fails.
    when(searchClient.performLowLevelRequest(
            any(OperationFingerprint.class),
            argThat(req -> req != null && req.getEndpoint().contains("_nodes/stats"))))
        .thenThrow(new IOException("permission denied on cluster:monitor/nodes/stats"));

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresApplySettings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());
    when(indexState.indexPattern()).thenReturn(null);

    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(createResponse);

    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(100L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse taskListResponse =
        mock(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse.class);
    when(taskListResponse.getTasks()).thenReturn(new ArrayList<>());
    when(searchClient.listTasks(
            any(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest.class), any()))
        .thenReturn(taskListResponse);

    org.opensearch.action.admin.indices.refresh.RefreshResponse refreshResponse =
        mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(refreshResponse);

    GetSettingsResponse getSettingsResponse = mock(GetSettingsResponse.class);
    when(getSettingsResponse.getSetting(anyString(), eq("index.translog.flush_threshold_size")))
        .thenReturn("512mb");
    when(searchClient.getIndexSettings(
            any(OperationFingerprint.class),
            any(GetSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getSettingsResponse);

    AcknowledgedResponse settingsUpdateResponse = mock(AcknowledgedResponse.class);
    when(settingsUpdateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsUpdateResponse);

    when(searchClient.submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any()))
        .thenReturn("task1");

    GetAliasesResponse getAliasesResponse = mock(GetAliasesResponse.class);
    when(getAliasesResponse.getAliases()).thenReturn(Map.of());
    when(searchClient.getIndexAliases(
            any(OperationFingerprint.class),
            any(GetAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);

    AcknowledgedResponse aliasResponse = mock(AcknowledgedResponse.class);
    when(aliasResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(aliasResponse);

    ReindexResult result = indexBuilder.buildIndex(opContext, indexState);

    // Reindex is still submitted - the node-stats failure is swallowed.
    assertEquals(result, ReindexResult.REINDEXING);
    verify(searchClient)
        .submitReindexTask(any(OperationContext.class), any(ReindexRequest.class), any());

    // Replica/refresh_interval tuning is still applied (they don't depend on heap stats).
    verify(searchClient)
        .updateIndexSettings(
            any(OperationFingerprint.class),
            argThat(
                request ->
                    request != null
                        && request.indices().length == 1
                        && request.indices()[0].contains(TEST_INDEX_NAME + "_")
                        && "0".equals(request.settings().get("index.number_of_replicas"))),
            any(RequestOptions.class));
    verify(searchClient)
        .updateIndexSettings(
            any(OperationFingerprint.class),
            argThat(
                request ->
                    request != null
                        && request.indices().length == 1
                        && request.indices()[0].contains(TEST_INDEX_NAME + "_")
                        && "-1".equals(request.settings().get("index.refresh_interval"))),
            any(RequestOptions.class));

    // Flush threshold optimization should be skipped because the heap query failed.
    verify(searchClient, never())
        .updateIndexSettings(
            any(OperationFingerprint.class),
            argThat(
                request ->
                    request != null
                        && request.indices().length == 1
                        && request.indices()[0].contains(TEST_INDEX_NAME + "_")
                        && request.settings().get("index.translog.flush_threshold_size") != null),
            any(RequestOptions.class));
  }

  @Test
  void testBuildIndex_ReindexUsesConfigBatchSizeAndMaxSlices() throws Exception {
    when(buildIndicesConfig.getReindexBatchSize()).thenReturn(999);
    when(buildIndicesConfig.getReindexMaxSlices()).thenReturn(8);

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresApplySettings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());
    when(indexState.indexPattern()).thenReturn(null);

    CreateIndexResponse createResponse = mock(CreateIndexResponse.class);
    when(createResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(createResponse);

    org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse taskListResponse =
        mock(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksResponse.class);
    when(taskListResponse.getTasks()).thenReturn(new ArrayList<>());
    when(searchClient.listTasks(
            any(org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest.class), any()))
        .thenReturn(taskListResponse);

    org.opensearch.action.admin.indices.refresh.RefreshResponse refreshResponse =
        mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(refreshResponse);

    GetSettingsResponse getSettingsResponse = mock(GetSettingsResponse.class);
    when(getSettingsResponse.getSetting(anyString(), eq("index.translog.flush_threshold_size")))
        .thenReturn("512mb");
    when(searchClient.getIndexSettings(
            any(OperationFingerprint.class),
            any(GetSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getSettingsResponse);

    AcknowledgedResponse settingsUpdateResponse = mock(AcknowledgedResponse.class);
    when(settingsUpdateResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsUpdateResponse);

    when(searchClient.submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any()))
        .thenReturn("task1");

    GetAliasesResponse getAliasesResponse = mock(GetAliasesResponse.class);
    when(getAliasesResponse.getAliases()).thenReturn(Map.of());
    when(searchClient.getIndexAliases(
            any(OperationFingerprint.class),
            any(GetAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);

    AcknowledgedResponse aliasResponse = mock(AcknowledgedResponse.class);
    when(aliasResponse.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(aliasResponse);

    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(100L, 100L, 100L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    ReindexResult result = indexBuilder.buildIndex(opContext, indexState);

    assertEquals(result, ReindexResult.REINDEXING);
    verify(searchClient)
        .submitReindexTask(any(OperationContext.class), any(ReindexRequest.class), any());
    verify(buildIndicesConfig).getReindexBatchSize();
    verify(buildIndicesConfig).getReindexMaxSlices();
  }

  // Helper methods
  private Map<String, Object> createTestMappings() {
    return ImmutableMap.of(
        "properties",
        ImmutableMap.of(
            "field1", ImmutableMap.of("type", "text"),
            "field2", ImmutableMap.of("type", "keyword")));
  }

  private Map<String, Object> createTestMappingsWithStructuredProperties(
      Map<String, Object> structuredProps) {
    Map<String, Object> properties = new HashMap<>();
    properties.put("field1", ImmutableMap.of("type", "text"));
    properties.put("field2", ImmutableMap.of("type", "keyword"));

    Map<String, Object> structuredPropertyMapping = new HashMap<>();
    structuredPropertyMapping.put("properties", structuredProps);
    properties.put(STRUCTURED_PROPERTY_MAPPING_FIELD, structuredPropertyMapping);

    return ImmutableMap.of("properties", properties);
  }

  private Map<String, Object> createTestSettings() {
    return ImmutableMap.of(
        "number_of_shards", 1,
        "number_of_replicas", 1);
  }

  @Test
  public void testUpdateIndexSettings_RetriesOnOpenSearchException() throws IOException {
    Settings settings = Settings.builder().put("index.refresh_interval", "60s").build();

    AtomicInteger count = new AtomicInteger();
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            (e) -> {
              if (count.get() == 1) {
                return new AcknowledgedResponse(true);
              }
              count.getAndIncrement();
              throw new OpenSearchException("Circuit breaker");
            });
    // Should succeed on retry
    indexBuilder.updateIndexSettings(opContext, "test_index", settings);

    // Verify retry happened (called twice: first failed, second succeeded)
    verify(searchClient, times(2))
        .updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            eq(RequestOptions.DEFAULT));
  }

  @Test
  void testWaitForIndexGreenHealth_RetriesOnIOException() throws IOException {
    String indexName = "test-index";

    // Setup GREEN health response for the successful retry attempt
    ClusterHealthResponse healthResponse =
        createMockClusterHealthResponse(ClusterHealthStatus.GREEN, 0);
    Map<String, ClusterIndexHealth> healthMap = new HashMap<>();
    ClusterIndexHealth indexHealth = mock(ClusterIndexHealth.class);
    when(indexHealth.getInitializingShards()).thenReturn(0);
    when(indexHealth.getStatus()).thenReturn(ClusterHealthStatus.GREEN);
    healthMap.put(indexName, indexHealth);
    when(healthResponse.getIndices()).thenReturn(healthMap);

    AtomicInteger count = new AtomicInteger();
    when(searchClient.clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            inv -> {
              // Throw IOException on second call (index health check), not first (data node count)
              if (count.getAndIncrement() == 1) {
                throw new IOException("Transient network error");
              }
              return healthResponse;
            });

    indexBuilder.waitForIndexGreenHealth(opContext, indexName, 30);

    verify(searchClient, atLeast(1))
        .clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT));
  }

  @Test
  void testWaitForIndexGreenHealth_AcceptsYellowWithAllPrimariesActive() throws IOException {
    String indexName = "test-index";

    // Setup YELLOW response with all primaries active (1/1)
    ClusterHealthResponse healthResponse =
        createMockClusterHealthResponse(ClusterHealthStatus.YELLOW, 1);
    Map<String, ClusterIndexHealth> healthMap = new HashMap<>();
    ClusterIndexHealth indexHealth = mock(ClusterIndexHealth.class);
    when(indexHealth.getNumberOfShards()).thenReturn(1);
    when(indexHealth.getActivePrimaryShards()).thenReturn(1); // All primaries active ✓
    when(indexHealth.getInitializingShards()).thenReturn(1); // Replicas initializing (OK)
    when(indexHealth.getNumberOfReplicas()).thenReturn(1);
    when(indexHealth.getStatus()).thenReturn(ClusterHealthStatus.YELLOW);
    healthMap.put(indexName, indexHealth);
    when(healthResponse.getIndices()).thenReturn(healthMap);
    when(searchClient.clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(healthResponse);

    // Should NOT throw - YELLOW with all primaries active is acceptable
    // Replicas will sync asynchronously in background
    indexBuilder.waitForIndexGreenHealth(opContext, indexName, 30);

    // Verify clusterHealth was called
    verify(searchClient, atLeastOnce())
        .clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT));
  }

  private Map<String, Object> createTestTargetSettings() {
    return ImmutableMap.of(
        "index",
        ImmutableMap.of(
            "number_of_shards", NUM_SHARDS,
            "number_of_replicas", NUM_REPLICAS,
            "refresh_interval", REFRESH_INTERVAL_SECONDS + "s"));
  }

  @Test
  public void testSuccessOnFirstAttemptGreenStatus() throws Exception {
    String indexName = "test-index";
    ClusterHealthResponse healthResponse =
        createMockClusterHealthResponse(ClusterHealthStatus.GREEN, 0);
    Map<String, ClusterIndexHealth> healthMap = new HashMap<>();
    ClusterIndexHealth indexHealth = mock(ClusterIndexHealth.class);
    when(indexHealth.getInitializingShards()).thenReturn(0);
    when(indexHealth.getStatus()).thenReturn(ClusterHealthStatus.GREEN);
    healthMap.put(indexName, indexHealth);
    when(healthResponse.getIndices()).thenReturn(healthMap);
    when(searchClient.clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(healthResponse);

    // Should not throw
    indexBuilder.waitForIndexGreenHealth(opContext, indexName, 30);

    // Verify clusterHealth was called exactly once
    verify(searchClient, times(1))
        .clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT));
  }

  @Test
  public void testFailureOnRedStatusNoRetry() throws Exception {
    String indexName = "test-index";
    ClusterHealthResponse healthResponse =
        createMockClusterHealthResponse(ClusterHealthStatus.RED, 0);

    Map<String, ClusterIndexHealth> healthMap = new HashMap<>();
    ClusterIndexHealth indexHealth = mock(ClusterIndexHealth.class);
    when(indexHealth.getInitializingShards()).thenReturn(3);
    healthMap.put(indexName, indexHealth);
    when(healthResponse.getIndices()).thenReturn(healthMap);
    when(searchClient.clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(healthResponse);

    // Should throw IOException
    Exception exception = null;
    try {
      indexBuilder.waitForIndexGreenHealth(opContext, indexName, 30);
      fail("Expected RuntimeException to be thrown for RED status");
    } catch (ReplicaHealthException e) {
      exception = e;
      assertTrue(
          e.getMessage().contains("Failed to verify replica health for index test-index"),
          "Expected RED status message, got: " + e.getMessage());
    }

    assertNotNull(exception, "Expected ReplicaHealthException");

    // Verify clusterHealth was called at least once (retry logic may try multiple times)
    // But the first response already indicates RED, so we expect few retries
    verify(searchClient, atLeastOnce())
        .clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT));
  }

  @Test
  public void testFailureWithInitializingShards() throws Exception {
    String indexName = "test-index";
    int initializingShards = 2; // Non-zero initializing shards
    ClusterHealthResponse healthResponse =
        createMockClusterHealthResponse(ClusterHealthStatus.YELLOW, initializingShards);

    Map<String, ClusterIndexHealth> healthMap = new HashMap<>();
    ClusterIndexHealth indexHealth = mock(ClusterIndexHealth.class);
    when(indexHealth.getInitializingShards()).thenReturn(2);
    healthMap.put(indexName, indexHealth);
    when(healthResponse.getIndices()).thenReturn(healthMap);
    when(searchClient.clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT)))
        .thenReturn(healthResponse);

    // Should throw RuntimeException
    Exception exception = null;
    try {
      indexBuilder.waitForIndexGreenHealth(opContext, indexName, 30);
      fail("Expected RuntimeException to be thrown for initializing shards");
    } catch (ReplicaHealthException e) {
      exception = e;
      assertTrue(
          e.getCause().getMessage().contains("initializing shards")
              || e.getCause().getMessage().contains("initializing=2"),
          "Expected initializing shards message, got: " + e.getMessage());
    }

    assertNotNull(exception, "Expected ReplicaHealthException");

    // Verify clusterHealth was called
    verify(searchClient, atLeastOnce())
        .clusterHealth(any(ClusterHealthRequest.class), eq(RequestOptions.DEFAULT));
  }

  private ClusterHealthResponse createMockClusterHealthResponse(
      ClusterHealthStatus status, int initializingShards) {

    ClusterHealthResponse response = mock(ClusterHealthResponse.class);

    // Mock only the methods that are actually called by waitForIndexGreenHealth()
    when(response.getStatus()).thenReturn(status);
    when(response.getInitializingShards()).thenReturn(initializingShards);
    when(response.getClusterName()).thenReturn("test-cluster");
    when(response.getNumberOfNodes()).thenReturn(3);
    when(response.getNumberOfDataNodes()).thenReturn(3);

    return response;
  }

  @Test
  void testGetTaskStatusMultiple_DistinguishesNetworkErrorsFromTaskNotFound() throws IOException {

    GetTaskResponse taskResponse = mock(GetTaskResponse.class);
    when(taskResponse.isCompleted()).thenReturn(false);

    // Mock successful fetch for task1
    when(searchClient.getTask(any(GetTaskRequest.class), any(RequestOptions.class)))
        .thenAnswer(
            (in) -> {
              GetTaskRequest req = in.getArgument(0);
              long taskId = req.getTaskId();
              if (taskId == 1) {
                return Optional.of(mock(GetTaskResponse.class));
              } else if (taskId == 2) {
                throw new IOException("Connection timeout");
              }
              return Optional.empty();
            });
    // Execute: Get status for all three tasks
    ESIndexBuilder.TaskStatusResult result =
        indexBuilder.getTaskStatusMultiple(opContext, List.of("node1:1", "node2:2", "node3:3"));

    assertEquals(
        result.getResponses().size(), 1, "Should have exactly 1 successful response (node1:1)");
    assertTrue(result.getResponses().containsKey("node1:1"), "task1 should be in responses map");

    // Case 2: task2 should be in failedTaskIds (network error)
    assertEquals(
        result.getFailedTaskIds().size(),
        1,
        "Should have exactly 1 failed task due to network error (node2:2)");
    assertTrue(
        result.getFailedTaskIds().contains("node2:2"),
        "node2:2 (network error) should be in failedTaskIds, NOT treated as missing");

    // Case 3: task3 should be in neither map/set (legitimately not found)
    assertFalse(
        result.getResponses().containsKey("task3"), "task3 (not found) should NOT be in responses");
    assertFalse(
        result.getFailedTaskIds().contains("task3"),
        "task3 (not found) should NOT be in failedTaskIds");
  }

  // --- Incremental reindex tests ---

  /** Shared poll-completion fixture: fixed dest count for both indices. */
  private ESIndexBuilder setupPollReindexBuilder(long destDocCount) throws IOException {
    return setupPollReindexBuilder(destDocCount, 0);
  }

  private ESIndexBuilder setupPollReindexBuilder(long destDocCount, int numRetries)
      throws IOException {
    when(elasticSearchConfiguration.getIndex())
        .thenReturn(
            IndexConfiguration.builder()
                .numShards(NUM_SHARDS)
                .numReplicas(NUM_REPLICAS)
                .numRetries(numRetries)
                .refreshIntervalSeconds(REFRESH_INTERVAL_SECONDS)
                .refreshIntervals(RefreshIntervals.allServices(REFRESH_INTERVAL_SECONDS))
                .maxReindexHours(1)
                .build());
    when(buildIndicesConfig.getReindexNoProgressRetryMinutes()).thenReturn(0);
    when(buildIndicesConfig.getCountRetryMaxAttempts()).thenReturn(1);
    when(buildIndicesConfig.getCountRetryWaitSeconds()).thenReturn(0);

    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(destDocCount);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class),
            any(org.opensearch.action.admin.indices.refresh.RefreshRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class));

    return new ESIndexBuilder(
        searchClient,
        elasticSearchConfiguration,
        TEST_ES_STRUCT_PROPS_DISABLED,
        Map.of(),
        gitVersion,
        searchClient);
  }

  private void stubReindexTaskCompleted(boolean completed) throws IOException {
    GetTaskResponse task = mock(GetTaskResponse.class);
    when(task.isCompleted()).thenReturn(completed);
    when(searchClient.getTask(any(GetTaskRequest.class), any(RequestOptions.class)))
        .thenReturn(Optional.of(task));
  }

  /**
   * When the ES {@code _reindex} task has COMPLETED but the destination is still short of the
   * source, documents were dropped. With no retry budget left the poll loop must give up promptly
   * (returning not-completed) instead of silently spinning on doc counts until the reindex timeout.
   */
  @Test
  void testPollReindexCompletion_completedButShort_failsWithoutRetriggerWhenRetriesExhausted()
      throws Throwable {
    ESIndexBuilder builder = setupPollReindexBuilder(900L);
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:99");

    assertFalse(
        result.completed(), "A completed-but-short reindex must be reported as not completed");
    assertEquals(result.finalDocumentCounts().getFirst(), Long.valueOf(1000L));
    assertEquals(result.finalDocumentCounts().getSecond(), Long.valueOf(900L));
    verify(searchClient, never())
        .submitReindexTask(
            any(OperationFingerprint.class), any(ReindexRequest.class), any(RequestOptions.class));
  }

  /**
   * Mid-copy false positive: dest has already reached the expected count but the ES task is still
   * running. Poll must not complete — otherwise the launch-time swap gate would accept a partial
   * copy.
   */
  @Test
  void testPollReindexCompletion_countsMatchButTaskRunning_doesNotComplete() throws Throwable {
    ESIndexBuilder builder = setupPollReindexBuilder(1000L);
    stubReindexTaskCompleted(false);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:42");

    assertFalse(
        result.completed(),
        "Matching counts while the reindex task is still running must not complete");
  }

  /**
   * Stall detection would otherwise resubmit while the ES task is still running. With
   * waitForUnresolvedReindexTask enabled, skip that retry (retry budget is still available).
   */
  @Test
  void testPollReindexCompletion_unresolvedTask_skipsRetryWhenFeatureEnabled() throws Throwable {
    ESIndexBuilder builder = spy(setupPollReindexBuilder(1000L, NUM_RETRIES));
    when(buildIndicesConfig.isWaitForUnresolvedReindexTask()).thenReturn(true);
    doReturn(System.currentTimeMillis() + 200L).when(builder).computeTimeoutAt();
    stubReindexTaskCompleted(false);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:42");

    assertFalse(result.completed());
    verify(searchClient, never())
        .submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class));
  }

  /**
   * ZDU catch-up: dest is still short after the ES task COMPLETED, retry budget remains, and
   * waitForUnresolvedReindexTask is on. COMPLETED is not unresolved, so poll must still resubmit
   * {@code _reindex} rather than skipping.
   */
  @Test
  void testPollReindexCompletion_completedButShort_retriesWhenFeatureEnabled() throws Throwable {
    setupPollReindexBuilder(900L, NUM_RETRIES);
    when(buildIndicesConfig.isWaitForUnresolvedReindexTask()).thenReturn(true);
    when(buildIndicesConfig.isReindexOptimizationEnabled()).thenReturn(false);
    stubReindexTaskCompleted(true);
    when(searchClient.submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class)))
        .thenReturn("node1:100");

    ESIndexBuilder builder =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient) {
          @Override
          protected Pair<Long, Long> getDocumentCounts(
              OperationContext ctx, Callable<Long> expectedCountSupplier, String destinationIndex) {
            return Pair.of(1000L, 900L);
          }

          @Override
          public long computeTimeoutAt() {
            return System.currentTimeMillis() + 2_000L;
          }
        };

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:99");

    assertFalse(
        result.completed(),
        "Completed-but-short must not be treated as success even after a catch-up resubmit");
    verify(searchClient, atLeastOnce())
        .submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class));
  }

  /**
   * The ES task finishes right after a short count is read. That count must not be paired with the
   * COMPLETED status and treated as dropped documents, which would resubmit a full reindex.
   */
  @Test
  void testPollReindexCompletion_taskCompletesAfterShortCount_completesWithoutRetrigger()
      throws Throwable {
    setupPollReindexBuilder(0L, NUM_RETRIES);
    // A resubmit must only be reachable through the completed-but-short path: neither the
    // unresolved-task guard nor the no-progress timer may mask it.
    when(buildIndicesConfig.isWaitForUnresolvedReindexTask()).thenReturn(false);
    when(buildIndicesConfig.getReindexNoProgressRetryMinutes()).thenReturn(60);
    when(buildIndicesConfig.isReindexOptimizationEnabled()).thenReturn(false);
    when(searchClient.submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class)))
        .thenReturn("node1:100");

    // Count call 1 is the pre-loop read; the task finishes right after count call 2.
    AtomicInteger countCalls = new AtomicInteger();
    GetTaskResponse task = mock(GetTaskResponse.class);
    when(task.isCompleted()).thenAnswer(invocation -> countCalls.get() >= 2);
    when(searchClient.getTask(any(GetTaskRequest.class), any(RequestOptions.class)))
        .thenReturn(Optional.of(task));

    ESIndexBuilder builder =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient) {
          @Override
          protected Pair<Long, Long> getDocumentCounts(
              OperationContext ctx, Callable<Long> expectedCountSupplier, String destinationIndex) {
            return Pair.of(1000L, countCalls.incrementAndGet() <= 2 ? 900L : 1000L);
          }
        };

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:99");

    assertTrue(result.completed());
    assertEquals(result.finalDocumentCounts().getSecond(), Long.valueOf(1000L));
    verify(searchClient, never())
        .submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class));
  }

  /** Counts match and the ES task reports completed — poll succeeds. */
  @Test
  void testPollReindexCompletion_countsMatchAndTaskCompleted_completes() throws Throwable {
    ESIndexBuilder builder = setupPollReindexBuilder(1000L);
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:42");

    assertTrue(result.completed(), "Matching counts with a completed task must complete");
    assertEquals(result.finalDocumentCounts().getFirst(), Long.valueOf(1000L));
    assertEquals(result.finalDocumentCounts().getSecond(), Long.valueOf(1000L));
  }

  /**
   * Destination overshoot after the ES task finishes (writes between launch-time snapshot and
   * scroll open) must complete — otherwise busy-index ZDU Phase 1 times out forever.
   */
  @Test
  void testPollReindexCompletion_destOvershootAndTaskCompleted_completes() throws Throwable {
    ESIndexBuilder builder = setupPollReindexBuilder(1005L);
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:42");

    assertTrue(result.completed(), "Completed task with dest > expected must complete");
    assertEquals(result.finalDocumentCounts().getSecond(), Long.valueOf(1005L));
  }

  /**
   * Transient getTask failures must not complete on matching counts alone — that reopens the
   * mid-copy false-complete hole.
   */
  @Test
  void testPollReindexCompletion_countsMatchButTaskLookupError_doesNotComplete() throws Throwable {
    ESIndexBuilder builder = setupPollReindexBuilder(1000L);
    when(searchClient.getTask(any(GetTaskRequest.class), any(RequestOptions.class)))
        .thenThrow(new IOException("connection reset"));

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src_index", "dest_index", () -> 1000L, 1, new HashMap<>(), "node1:42");

    assertFalse(
        result.completed(),
        "Matching counts during a transient task-status lookup failure must not complete");
  }

  // --- allowDocCountMismatch snapshot-floor tests ---

  /** Well-formed task id, so lookupReindexTask consults the getTask mock. */
  private static final String RESOLVABLE_TASK_ID = "node1:99";

  /**
   * @param numRetries index retry budget. Also the number of extra {@code getDocumentCounts} reads
   *     after the first mismatch.
   * @param noProgressRetryMinutes 0 makes the no-progress re-trigger fire on the first iteration,
   *     which (with numRetries=0) breaks the loop immediately.
   */
  private ESIndexBuilder buildMismatchBuilder(int numRetries, int noProgressRetryMinutes) {
    when(elasticSearchConfiguration.getIndex())
        .thenReturn(
            IndexConfiguration.builder()
                .numShards(NUM_SHARDS)
                .numReplicas(NUM_REPLICAS)
                .numRetries(numRetries)
                .refreshIntervalSeconds(REFRESH_INTERVAL_SECONDS)
                .refreshIntervals(RefreshIntervals.allServices(REFRESH_INTERVAL_SECONDS))
                .maxReindexHours(1)
                .build());
    when(buildIndicesConfig.isAllowDocCountMismatch()).thenReturn(true);
    when(buildIndicesConfig.isCloneIndices()).thenReturn(true);
    when(buildIndicesConfig.getReindexNoProgressRetryMinutes()).thenReturn(noProgressRetryMinutes);
    when(buildIndicesConfig.getCountRetryMaxAttempts()).thenReturn(1);
    when(buildIndicesConfig.getCountRetryWaitSeconds()).thenReturn(0);
    return new ESIndexBuilder(
        searchClient,
        elasticSearchConfiguration,
        TEST_ES_STRUCT_PROPS_DISABLED,
        Map.of(),
        gitVersion,
        searchClient);
  }

  private void mockDestCount(long destCount) throws IOException {
    CountResponse destResp = mock(CountResponse.class);
    when(destResp.getCount()).thenReturn(destCount);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(destResp);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(mock(RefreshResponse.class));
  }

  /** Source reports {@code snapshot} once, then {@code grown} on every later read. */
  private static Callable<Long> liveSource(long snapshot, long grown) {
    AtomicInteger reads = new AtomicInteger();
    return () -> reads.getAndIncrement() == 0 ? snapshot : grown;
  }

  /**
   * Live source never equals the destination. The floor is the first supplier read, taken before
   * {@code getDocumentCounts} retries, so the copy still completes.
   */
  @Test
  void testPollReindexCompletion_liveSourceNeverEqualsDest_completesAtSnapshot() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 5);

    Iterator<Long> liveSource = List.of(13_923_058L, 13_923_068L, 13_923_071L).iterator();
    Iterator<Long> destCounts = List.of(13_625_285L, 13_923_058L, 13_923_058L).iterator();

    CountResponse destResp = mock(CountResponse.class);
    when(destResp.getCount()).thenAnswer(in -> destCounts.next());
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(destResp);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class), any(RefreshRequest.class), any(RequestOptions.class)))
        .thenReturn(mock(RefreshResponse.class));
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src", "dest", liveSource::next, 1, new HashMap<>(), RESOLVABLE_TASK_ID);

    assertTrue(result.completed(), "A live source that never equals the destination must complete");
    assertEquals(result.finalDocumentCounts().getSecond(), Long.valueOf(13_923_058L));
    Assert.assertNotEquals(
        result.finalDocumentCounts().getFirst(), result.finalDocumentCounts().getSecond());
  }

  /**
   * {@code index.numRetries >= 1} makes {@code getDocumentCounts} keep the last, grown source
   * count. The floor must stay the single sample taken before that helper, and the poll must not
   * resubmit.
   */
  @Test
  void testPollReindexCompletion_floorIsFirstSampleNotRetriedCount() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(1, 5);
    mockDestCount(13_923_058L);
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            RESOLVABLE_TASK_ID);

    assertTrue(result.completed(), "Floor must be the first source sample, not the retried count");
    assertEquals(result.finalDocumentCounts().getFirst(), Long.valueOf(13_923_071L));
    assertEquals(result.finalDocumentCounts().getSecond(), Long.valueOf(13_923_058L));
    verify(searchClient, never())
        .submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class));
  }

  /**
   * A transport error on the floor sample is retried. The floor stays the first successful read,
   * not a later grown count.
   */
  @Test
  void testPollReindexCompletion_floorSampleRetriesTransientCountError() throws Throwable {
    when(elasticSearchConfiguration.getIndex())
        .thenReturn(
            IndexConfiguration.builder()
                .numShards(NUM_SHARDS)
                .numReplicas(NUM_REPLICAS)
                .numRetries(0)
                .refreshIntervalSeconds(REFRESH_INTERVAL_SECONDS)
                .refreshIntervals(RefreshIntervals.allServices(REFRESH_INTERVAL_SECONDS))
                .maxReindexHours(1)
                .build());
    when(buildIndicesConfig.isAllowDocCountMismatch()).thenReturn(true);
    when(buildIndicesConfig.isCloneIndices()).thenReturn(true);
    when(buildIndicesConfig.getReindexNoProgressRetryMinutes()).thenReturn(5);
    when(buildIndicesConfig.getCountRetryMaxAttempts()).thenReturn(2);
    when(buildIndicesConfig.getCountRetryWaitSeconds()).thenReturn(1);
    ESIndexBuilder builder =
        new ESIndexBuilder(
            searchClient,
            elasticSearchConfiguration,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            searchClient);
    mockDestCount(13_923_058L);
    stubReindexTaskCompleted(true);

    AtomicInteger reads = new AtomicInteger();
    Callable<Long> source =
        () -> {
          int read = reads.getAndIncrement();
          if (read == 0) {
            throw new OpenSearchException("transient count failure");
          }
          return read == 1 ? 13_923_058L : 13_923_071L;
        };

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext, "src", "dest", source, 1, new HashMap<>(), RESOLVABLE_TASK_ID);

    assertTrue(
        result.completed(), "A retried floor sample must still complete at the first success");
    assertEquals(Long.valueOf(result.initialSourceDocCount()), Long.valueOf(13_923_058L));
    assertEquals(result.finalDocumentCounts().getFirst(), Long.valueOf(13_923_071L));
    assertEquals(result.finalDocumentCounts().getSecond(), Long.valueOf(13_923_058L));
  }

  @Test
  void testPollReindexCompletion_liveSourceTaskStillRunning_doesNotExit() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 0);
    mockDestCount(13_923_058L);
    stubReindexTaskCompleted(false);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            RESOLVABLE_TASK_ID);

    assertFalse(result.completed(), "A running reindex task must block the mismatch exit");
  }

  @Test
  void testPollReindexCompletion_liveSourceBlankTaskId_doesNotExit() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 0);
    mockDestCount(13_923_058L);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            "unset");

    assertFalse(result.completed(), "A blank task id must not take the snapshot-floor exit");
  }

  @Test
  void testPollReindexCompletion_liveSourceTaskLookupError_doesNotExit() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 0);
    mockDestCount(13_923_058L);
    when(searchClient.getTask(any(GetTaskRequest.class), any(RequestOptions.class)))
        .thenThrow(new IOException("task status unavailable"));

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            RESOLVABLE_TASK_ID);

    assertFalse(result.completed(), "A task-status lookup failure must block the mismatch exit");
  }

  @Test
  void testPollReindexCompletion_liveSourceTaskNotFound_exitsAtSnapshot() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 5);
    mockDestCount(13_923_058L);
    when(searchClient.getTask(any(GetTaskRequest.class), any(RequestOptions.class)))
        .thenReturn(Optional.empty());

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            RESOLVABLE_TASK_ID);

    assertTrue(result.completed(), "A missing finished task must not block the snapshot floor");
  }

  @Test
  void testPollReindexCompletion_destBelowSnapshot_doesNotExit() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 0);
    mockDestCount(13_900_000L);
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            RESOLVABLE_TASK_ID);

    assertFalse(result.completed(), "dest below the first source sample must not complete");
  }

  @Test
  void testPollReindexCompletion_allowMismatchFalse_doesNotExitEarly() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 0);
    when(buildIndicesConfig.isAllowDocCountMismatch()).thenReturn(false);
    when(buildIndicesConfig.isCloneIndices()).thenReturn(false);
    mockDestCount(13_923_058L);
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            RESOLVABLE_TASK_ID);

    assertFalse(result.completed(), "Mismatch exit must not fire when allowDocCountMismatch=false");
  }

  @Test
  void testPollReindexCompletion_cloneIndicesFalse_doesNotExitEarly() throws Throwable {
    ESIndexBuilder builder = buildMismatchBuilder(0, 0);
    when(buildIndicesConfig.isCloneIndices()).thenReturn(false);
    mockDestCount(13_923_058L);
    stubReindexTaskCompleted(true);

    ESIndexBuilder.PollReindexResult result =
        builder.pollReindexCompletion(
            opContext,
            "src",
            "dest",
            liveSource(13_923_058L, 13_923_071L),
            1,
            new HashMap<>(),
            RESOLVABLE_TASK_ID);

    assertFalse(result.completed(), "Mismatch exit must not fire when cloneIndices=false");
  }

  /**
   * Resume must poll with the in-flight task id. A short copy with both flags on fails, names the
   * task lookup, and does not swap the alias.
   */
  @Test
  void testReindexResume_usesTaskIdAndDoesNotSwapWhenPollFails() throws Throwable {
    RuntimeException thrown =
        failReindex(
            new ESIndexBuilder.PollReindexResult(
                false,
                new HashMap<>(),
                Pair.of(1000L, 900L),
                1000L,
                ESIndexBuilder.ReindexTaskLookup.COMPLETED));
    assertTrue(
        thrown
            .getCause()
            .getMessage()
            .contains("Destination 900 is short of the source count sampled at poll start (1000)"));
    assertTrue(thrown.getCause().getMessage().contains("Task lookup: COMPLETED"));
  }

  /**
   * A destination already at the floor, with the task still running, is not described as a short
   * copy.
   */
  @Test
  void testReindexResume_floorReachedTaskStillRunning_doesNotClaimShortCopy() throws Throwable {
    RuntimeException thrown =
        failReindex(
            new ESIndexBuilder.PollReindexResult(
                false,
                new HashMap<>(),
                Pair.of(1100L, 1000L),
                1000L,
                ESIndexBuilder.ReindexTaskLookup.RUNNING));
    String message = thrown.getCause().getMessage();
    assertTrue(
        message.contains("Destination 1000 reached the source count sampled at poll start (1000)"));
    assertTrue(message.contains("but the reindex task was not observed finished"));
    assertTrue(message.contains("Task lookup: RUNNING"));
    assertTrue(message.contains("Live source count 1100"));
    assertFalse(message.contains("is short of"));
  }

  /**
   * Resume with a stubbed failed poll. Asserts the task id passed to the poll and that the alias is
   * not swapped.
   */
  private RuntimeException failReindex(ESIndexBuilder.PollReindexResult pollResult)
      throws Throwable {
    when(buildIndicesConfig.isAllowDocCountMismatch()).thenReturn(true);
    when(buildIndicesConfig.isCloneIndices()).thenReturn(true);
    when(buildIndicesConfig.isReindexOptimizationEnabled()).thenReturn(false);

    TaskInfo previous = mock(TaskInfo.class);
    when(previous.getTaskId()).thenReturn(new TaskId("node1", 42L));
    when(previous.getParentTaskId()).thenReturn(TaskId.EMPTY_TASK_ID);
    when(previous.getDescription()).thenReturn("reindex");
    when(previous.getHeaders())
        .thenReturn(
            Map.of(
                ESUtils.OPAQUE_ID_HEADER,
                ESUtils.getOpaqueIdHeaderValue(
                    "1.0.0", TEST_INDEX_NAME, TEST_INDEX_NAME + "_resume")));

    ListTasksResponse taskListResponse = mock(ListTasksResponse.class);
    when(taskListResponse.getTasks()).thenReturn(List.of(previous));
    when(searchClient.listTasks(any(ListTasksRequest.class), any())).thenReturn(taskListResponse);

    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresApplyMappings()).thenReturn(true);
    when(indexState.requiresApplySettings()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    ESIndexBuilder builder =
        spy(
            new ESIndexBuilder(
                searchClient,
                elasticSearchConfiguration,
                TEST_ES_STRUCT_PROPS_DISABLED,
                Map.of(),
                gitVersion,
                searchClient));
    ArgumentCaptor<String> taskId = ArgumentCaptor.forClass(String.class);
    doReturn(pollResult)
        .when(builder)
        .pollReindexCompletion(
            any(), anyString(), anyString(), any(), anyInt(), any(), taskId.capture());

    RuntimeException thrown =
        assertThrows(RuntimeException.class, () -> builder.buildIndex(opContext, indexState));
    assertEquals(taskId.getValue(), "node1:42");
    verify(searchClient, never())
        .updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class));
    verify(searchClient, never())
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
    return thrown;
  }

  @Test
  void testExtractTargetShards() {
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.targetSettings())
        .thenReturn(ImmutableMap.of("index", ImmutableMap.of("number_of_shards", 3)));
    assertEquals(ESIndexBuilder.extractTargetShards(config), 3);
  }

  @Test
  void testExtractTargetShardsFromString() {
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.targetSettings())
        .thenReturn(ImmutableMap.of("index", ImmutableMap.of("number_of_shards", "5")));
    assertEquals(ESIndexBuilder.extractTargetShards(config), 5);
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  void testExtractTargetShardsMissingThrows() {
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.targetSettings()).thenReturn(ImmutableMap.of("index", ImmutableMap.of()));
    ESIndexBuilder.extractTargetShards(config);
  }

  @Test(dataProvider = "estimateMinutesRemainingData")
  void testEstimateMinutesRemaining(
      long docsIndexedSinceStart,
      long elapsedMillisSinceStart,
      long remainingDocs,
      long expectedMinutes) {
    assertEquals(
        ESIndexBuilder.estimateMinutesRemaining(
            docsIndexedSinceStart, elapsedMillisSinceStart, remainingDocs),
        expectedMinutes);
  }

  @DataProvider(name = "estimateMinutesRemainingData")
  public Object[][] provideEstimateMinutesRemainingData() {
    return new Object[][] {
      // docsIndexedSinceStart, elapsedMillisSinceStart, remainingDocs, expectedMinutes
      {1000L, 60_000L, 9000L, 9L}, // steady cumulative rate
      {100L, 0L, 500L, 0L}, // zero elapsed time guards divide-by-zero
      {0L, 30_000L, 1000L, 0L}, // no progress yet
      {1000L, 60_000L, 0L, 0L}, // already complete
      {10_000L, 60_000L, 100L, 0L}, // sub-minute ETA truncates to 0
    };
  }

  @Test
  void testGetIncrementalNextIndexNameSanitizesVersion() {
    String result = ESIndexBuilder.getIncrementalNextIndexName("datasetindex_v2", "1.2.3-4", 1000L);
    assertEquals(result, "datasetindex_v2_1_2_3-4_1000");
  }

  @Test
  void testGetIncrementalNextIndexName() {
    String result =
        ESIndexBuilder.getIncrementalNextIndexName("datasetindex_v2", "0.13.1-0", 1679000000000L);
    assertEquals(result, "datasetindex_v2_0_13_1-0_1679000000000");
  }

  @Test
  void testBuildIndexIncrementalCreatesNextIndex() throws Throwable {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    // Mock createIndex (the next index doesn't exist yet)
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(new CreateIndexResponse(true, true, "test_index_next_123"));

    // Mock getCount returning 0 (empty source index)
    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(0L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    ESIndexBuilder.IncrementalReindexResult result =
        indexBuilder.buildIndexIncremental(opContext, indexState, "0.13.1-0");

    assertTrue(result.nextIndexName().startsWith(TEST_INDEX_NAME + "_0_13_1-0_"));
    assertTrue(result.reindexStartTime() > 0);
    assertTrue(result.skippedEmpty());
    // Should have created the index
    verify(searchClient)
        .createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class));
    // Should NOT have submitted a reindex (0 docs)
    verify(searchClient, never())
        .submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class));
  }

  /**
   * Regression test for the concrete-index→alias migration bug. When the source index is a plain
   * concrete index (no alias), renameReindexedIndices must use REMOVE_INDEX (delete the index) so
   * that an alias of the same name can be created. Using REMOVE (remove alias relationship) causes
   * OpenSearch to reject the request with invalid_alias_name_exception.
   */
  @Test
  void testRenameReindexedIndices_ConcreteIndexUsesRemoveIndex() throws Exception {
    String originalName = "tagindex_v2";
    String newName = "tagindex_v2_v0_3_17_1000";

    // Empty aliases response → originalName is a concrete index, not an alias
    GetAliasesResponse emptyAliases = mock(GetAliasesResponse.class);
    when(emptyAliases.getAliases()).thenReturn(Map.of());
    when(searchClient.getIndexAliases(
            any(OperationFingerprint.class),
            any(GetAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(emptyAliases);

    AcknowledgedResponse ack = mock(AcknowledgedResponse.class);
    when(ack.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(ack);

    ESIndexBuilder.renameReindexedIndices(
        searchClient, opContext, originalName, null, newName, false, RequestOptions.DEFAULT);

    ArgumentCaptor<IndicesAliasesRequest> captor =
        ArgumentCaptor.forClass(IndicesAliasesRequest.class);
    verify(searchClient)
        .updateIndexAliases(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));

    List<org.opensearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions> actions =
        captor.getValue().getAliasActions();
    // Exactly one REMOVE_INDEX action (deletes the concrete index) + one ADD action (creates alias)
    long removeIndexCount =
        actions.stream()
            .filter(
                a ->
                    a.actionType()
                        == org.opensearch.action.admin.indices.alias.IndicesAliasesRequest
                            .AliasActions.Type.REMOVE_INDEX)
            .count();
    assertEquals(
        removeIndexCount, 1L, "Expected exactly one REMOVE_INDEX action for concrete index");
  }

  @Test
  void testRenameReindexedIndices_AliasedIndexUsesRemoveAlias() throws Exception {
    String aliasName = "tagindex_v2";
    String oldBacking = "tagindex_v2_v0_3_16_999";
    String newBacking = "tagindex_v2_v0_3_17_1000";

    // Non-empty aliases response → aliasName already points to a backing index
    GetAliasesResponse existingAlias = mock(GetAliasesResponse.class);
    when(existingAlias.getAliases()).thenReturn(Map.of(oldBacking, new HashSet<>()));
    when(searchClient.getIndexAliases(
            any(OperationFingerprint.class),
            any(GetAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(existingAlias);

    AcknowledgedResponse ack = mock(AcknowledgedResponse.class);
    when(ack.isAcknowledged()).thenReturn(true);
    when(searchClient.updateIndexAliases(
            any(OperationFingerprint.class),
            any(IndicesAliasesRequest.class),
            any(RequestOptions.class)))
        .thenReturn(ack);

    ESIndexBuilder.renameReindexedIndices(
        searchClient, opContext, aliasName, null, newBacking, false, RequestOptions.DEFAULT);

    ArgumentCaptor<IndicesAliasesRequest> captor =
        ArgumentCaptor.forClass(IndicesAliasesRequest.class);
    verify(searchClient)
        .updateIndexAliases(
            any(OperationFingerprint.class), captor.capture(), any(RequestOptions.class));

    List<org.opensearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions> actions =
        captor.getValue().getAliasActions();
    // Should use REMOVE (remove alias relationship), NOT REMOVE_INDEX (would delete backing data)
    long removeAliasCount =
        actions.stream()
            .filter(
                a ->
                    a.actionType()
                        == org.opensearch.action.admin.indices.alias.IndicesAliasesRequest
                            .AliasActions.Type.REMOVE)
            .count();
    assertEquals(removeAliasCount, 1L, "Expected exactly one REMOVE action for aliased index");
  }

  @Test
  void testBuildIndexIncrementalSubmitsReindex() throws Throwable {
    ReindexConfig indexState = mock(ReindexConfig.class);
    when(indexState.name()).thenReturn(TEST_INDEX_NAME);
    when(indexState.exists()).thenReturn(true);
    when(indexState.requiresReindex()).thenReturn(true);
    when(indexState.targetMappings()).thenReturn(createTestMappings());
    when(indexState.targetSettings()).thenReturn(createTestTargetSettings());

    // Mock createIndex
    when(searchClient.indexExists(
            any(OperationFingerprint.class), any(GetIndexRequest.class), any(RequestOptions.class)))
        .thenReturn(false);
    when(searchClient.createIndex(
            any(OperationFingerprint.class),
            any(CreateIndexRequest.class),
            any(RequestOptions.class)))
        .thenReturn(new CreateIndexResponse(true, true, "test_index_next_123"));

    // Mock getCount returning non-zero (has docs to reindex)
    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(1000L);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);

    // Mock refresh
    when(searchClient.refreshIndex(any(OperationFingerprint.class), any(), any())).thenReturn(null);

    // Mock settings for reindex optimization
    GetSettingsResponse settingsResponse = mock(GetSettingsResponse.class);
    when(settingsResponse.getSetting(anyString(), anyString())).thenReturn("512mb");
    when(searchClient.getIndexSettings(
            any(OperationFingerprint.class),
            any(GetSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(settingsResponse);

    // Mock settings update
    when(searchClient.updateIndexSettings(
            any(OperationFingerprint.class),
            any(UpdateSettingsRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mock(AcknowledgedResponse.class));

    // Mock submit reindex task
    when(searchClient.submitReindexTask(
            any(OperationContext.class), any(ReindexRequest.class), any(RequestOptions.class)))
        .thenReturn("node1:12345");

    ESIndexBuilder.IncrementalReindexResult result =
        indexBuilder.buildIndexIncremental(opContext, indexState, "0.13.1-0");

    assertTrue(result.nextIndexName().startsWith(TEST_INDEX_NAME + "_0_13_1-0_"));
    assertTrue(result.reindexStartTime() > 0);
    Assert.assertFalse(result.skippedEmpty());
  }

  @Test
  void testReindexFailureDiagnosticsReadsStoredTaskFailuresAndValueSize() throws IOException {
    String taskJson =
        "{\"completed\": true, \"task\": {\"status\": {}}, \"response\": {\"total\": 3,"
            + " \"created\": 2, \"updated\": 0, \"version_conflicts\": 0, \"failures\": [{\"index\":"
            + " \"dest\", \"id\": \"urn%3Ali%3Adataset%3Aa\", \"status\": 400, \"cause\": {\"type\":"
            + " \"document_parsing_exception\", \"reason\": \"failed to parse field"
            + " [structuredProperties._versioned.desc.10000000000000.string] of type [keyword]."
            + " Preview of field's value: 'xxxx'\", \"caused_by\": {\"type\":"
            + " \"illegal_argument_exception\", \"reason\": \"immense term\"}}}]}}";
    String docJson =
        "{\"_source\": {\"urn\": \"urn:li:dataset:a\", \"structuredProperties\": {\"_versioned\":"
            + " {\"desc\": {\"10000000000000\": {\"string\": [\""
            + "x".repeat(40000)
            + "\"]}}}}}}";
    RawResponse taskResponse = mock(RawResponse.class);
    HttpEntity taskEntity = mock(HttpEntity.class);
    when(taskResponse.getEntity()).thenReturn(taskEntity);
    when(taskEntity.getContent()).thenReturn(new ByteArrayInputStream(taskJson.getBytes()));
    RawResponse docResponse = mock(RawResponse.class);
    HttpEntity docEntity = mock(HttpEntity.class);
    when(docResponse.getEntity()).thenReturn(docEntity);
    when(docEntity.getContent()).thenReturn(new ByteArrayInputStream(docJson.getBytes()));
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(taskResponse)
        .thenReturn(docResponse);

    indexBuilder.logReindexFailureDiagnostics(opContext, "source", "dest", List.of("node:1"));

    ArgumentCaptor<Request> requests = ArgumentCaptor.forClass(Request.class);
    verify(searchClient, times(2))
        .performLowLevelRequest(any(OperationFingerprint.class), requests.capture());
    assertEquals(requests.getAllValues().get(0).getEndpoint(), "/_tasks/node:1");
    Request docRequest = requests.getAllValues().get(1);
    assertEquals(docRequest.getEndpoint(), "/source/_doc/urn%253Ali%253Adataset%253Aa");
    assertEquals(
        docRequest.getParameters().get("_source_includes"),
        "urn,source.urn,destination.urn,relationshipType,messageId,"
            + "structuredProperties._versioned.desc.10000000000000.string");
  }

  @Test
  void testReindexFailureDiagnosticsStopsWhenSearchEngineUnreachable() throws IOException {
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenThrow(new java.net.ConnectException("Connection refused"));

    indexBuilder.logReindexFailureDiagnostics(
        opContext, "source", "dest", List.of("node:1", "node:2"));

    // Does not throw, and does not keep trying the other tasks once the engine is unreachable.
    verify(searchClient, times(1))
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testReindexFailureDiagnosticsContinuesPastUnreadableTask() throws IOException {
    Response notFound = mock(Response.class, RETURNS_DEEP_STUBS);
    when(notFound.getStatusLine().getStatusCode()).thenReturn(404);
    when(notFound.getEntity()).thenReturn(null);
    String taskJson =
        "{\"completed\": true, \"error\": {\"type\": \"task_cancelled_exception\"},"
            + " \"response\": {\"total\": 3, \"created\": 3, \"failures\": []}}";
    ResponseException notFoundException = new ResponseException(notFound);
    RawResponse taskResponse = rawResponse(taskJson);
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenThrow(notFoundException)
        .thenReturn(taskResponse);

    indexBuilder.logReindexFailureDiagnostics(
        opContext, "source", "dest", List.of("node:1", "node:2"));

    // A task the search engine answers for but can't return (e.g. 404) doesn't stop the others.
    verify(searchClient, times(2))
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testReindexFailureDiagnosticsContinuesPastElasticsearch8ErrorResponse() throws IOException {
    // The ES8 shim surfaces the Elasticsearch client's ResponseException, not OpenSearch's.
    org.elasticsearch.client.Response notFound =
        mock(org.elasticsearch.client.Response.class, RETURNS_DEEP_STUBS);
    when(notFound.getStatusLine().getStatusCode()).thenReturn(404);
    when(notFound.getEntity()).thenReturn(null);
    org.elasticsearch.client.ResponseException notFoundException =
        new org.elasticsearch.client.ResponseException(notFound);
    RawResponse taskResponse =
        rawResponse("{\"completed\": true, \"response\": {\"total\": 3, \"failures\": []}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenThrow(notFoundException)
        .thenReturn(taskResponse);

    indexBuilder.logReindexFailureDiagnostics(
        opContext, "source", "dest", List.of("node:1", "node:2"));

    verify(searchClient, times(2))
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testReindexFailureDiagnosticsSkipsBlankTaskIds() throws IOException {
    RawResponse taskResponse =
        rawResponse("{\"completed\": true, \"response\": {\"total\": 3, \"failures\": []}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(taskResponse);

    indexBuilder.logReindexFailureDiagnostics(
        opContext, "source", "dest", java.util.Arrays.asList("", null, "node:1"));

    // A blank id would request GET /_tasks/, which lists every task in the cluster.
    ArgumentCaptor<Request> requests = ArgumentCaptor.forClass(Request.class);
    verify(searchClient, times(1))
        .performLowLevelRequest(any(OperationFingerprint.class), requests.capture());
    assertEquals(requests.getValue().getEndpoint(), "/_tasks/node:1");
  }

  @Test
  void testReindexFailureDiagnosticsCapsLoggedFailuresAcrossSlices() throws IOException {
    StringBuilder failures = new StringBuilder();
    for (int i = 0; i < 25; i++) {
      failures
          .append(i == 0 ? "" : ",")
          .append("{\"shard\": ")
          .append(i)
          .append(", \"reason\": \"search failed\"}");
    }
    String taskJson =
        "{\"completed\": true, \"response\": {\"total\": 50, \"created\": 25, \"slices\": [null,"
            + " {\"failures\": ["
            + failures
            + "]}]}}";
    RawResponse taskResponse = rawResponse(taskJson);
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(taskResponse);

    indexBuilder.logReindexFailureDiagnostics(
        opContext, "source", "dest", List.of("node:1", "node:2"));

    // Search failures have no document to look up, and once the cap is reached the remaining
    // tasks are not read.
    verify(searchClient, times(1))
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testReindexFailureDiagnosticsSurvivesSourceDocumentLookupFailure() throws IOException {
    String taskJson =
        "{\"completed\": true, \"response\": {\"total\": 2, \"created\": 0, \"failures\": ["
            + "{\"id\": \"a\", \"status\": 400, \"cause\": {\"type\": \"x\", \"reason\": \"bad\"}},"
            + "{\"id\": \"b\", \"status\": 400, \"cause\": {\"type\": \"x\", \"reason\": \"bad\"}}]}}";
    RawResponse taskResponse = rawResponse(taskJson);
    RawResponse docResponse = rawResponse("{\"_source\": {\"urn\": \"urn:li:dataset:b\"}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(taskResponse)
        .thenThrow(new IOException("timed out"))
        .thenReturn(docResponse);

    indexBuilder.logReindexFailureDiagnostics(opContext, "source", "dest", List.of("node:1"));

    verify(searchClient, times(3))
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testReindexFailureDiagnosticsStopsAtTimeBudget() throws IOException {
    RawResponse runningTask =
        rawResponse(
            "{\"completed\": false, \"task\": {\"status\": {\"total\": 5, \"created\": 1}}}");
    RawResponse failedTask =
        rawResponse(
            "{\"completed\": true, \"response\": {\"failures\": [{\"id\": \"a\", \"cause\":"
                + " {\"type\": \"x\", \"reason\": \"failed to parse field [name]\"}}]}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(runningTask)
        .thenReturn(failedTask);
    // Within budget for the first two tasks, then past it before the source document lookup.
    Iterator<Long> times = List.of(0L, 0L, 0L, 100_000L).iterator();

    indexBuilder.logReindexFailureDiagnostics(
        opContext,
        "source",
        "dest",
        List.of("node:1", "node:2", "node:3"),
        () -> times.hasNext() ? times.next() : 100_000L);

    verify(searchClient, times(2))
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testReindexFailureDiagnosticsHandlesSourceDocumentShapes() throws IOException {
    String field = "structuredProperties._versioned.desc.10000000000000.string";
    // Distinct documents, so each failure gets its own source lookup (repeats are logged once).
    List<String> failures = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      failures.add(
          "{\"id\": \"a"
              + i
              + "\", \"cause\": {\"type\": \"illegal_argument_exception\", \"reason\":"
              + " \"Document contains at least one immense term in field=\\\""
              + field
              + "\\\"\"}}");
    }
    RawResponse task =
        rawResponse(
            "{\"completed\": true, \"response\": {\"failures\": ["
                + String.join(",", failures)
                + "]}}");
    RawResponse noSource = rawResponse("{\"found\": true}");
    RawResponse fieldMissing =
        rawResponse("{\"_source\": {\"structuredProperties\": {\"other\": 1}}}");
    RawResponse dottedScalar = rawResponse("{\"_source\": {\"" + field + "\": \"short\"}}");
    RawResponse listWithNull =
        rawResponse(
            "{\"_source\": {\"structuredProperties\": {\"_versioned\": {\"desc\":"
                + " {\"10000000000000\": {\"string\": [\"s\", null]}}}}}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(task)
        .thenReturn(noSource)
        .thenReturn(fieldMissing)
        .thenReturn(dottedScalar)
        .thenReturn(listWithNull);

    indexBuilder.logReindexFailureDiagnostics(opContext, "source", "dest", List.of("node:1"));

    ArgumentCaptor<Request> requests = ArgumentCaptor.forClass(Request.class);
    verify(searchClient, times(5))
        .performLowLevelRequest(any(OperationFingerprint.class), requests.capture());
    // The field is parsed from the immense-term reason format as well as the [field] format.
    assertTrue(
        requests.getAllValues().get(1).getParameters().get("_source_includes").endsWith(field));
  }

  // ---------------------------------------------------------------------------------------------
  // Ported from #18570 (TaskFailureParserTest and its ESIndexBuilderTest poll cases): same
  // fixtures, asserted against logReindexFailureDiagnostics and pollReindexCompletion.
  // ---------------------------------------------------------------------------------------------

  private static final String PORTED_SAMPLE_TASK_JSON =
      "{"
          + "\"completed\":true,"
          + "\"task\":{\"node\":\"node1\",\"id\":123,\"type\":\"transport\","
          + "\"action\":\"indices:data/write/reindex\"},"
          + "\"response\":{"
          + "\"took\":100,"
          + "\"total\":5,"
          + "\"created\":3,"
          + "\"failures\":["
          + "{\"index\":\"my_index\",\"id\":\"doc1\",\"cause\":{\"type\":\"mapper_parsing_exception\","
          + "\"reason\":\"failed to parse field [foo]\"},\"status\":400,\"shard\":2}"
          + "]"
          + "}"
          + "}";

  private String diagnosticsLogs(List<String> taskIds) {
    ch.qos.logback.classic.Logger builderLogger =
        (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(ESIndexBuilder.class);
    ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> logAppender =
        new ch.qos.logback.core.read.ListAppender<>();
    logAppender.start();
    builderLogger.addAppender(logAppender);
    try {
      indexBuilder.logReindexFailureDiagnostics(opContext, "source", "dest", taskIds);
    } finally {
      builderLogger.detachAppender(logAppender);
    }
    return logAppender.list.stream()
        .map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
        .collect(java.util.stream.Collectors.joining("\n"));
  }

  @Test
  void testPortedDiagnosticsLogsSampleTaskFailure() throws IOException {
    RawResponse stubbed1 = rawResponse(PORTED_SAMPLE_TASK_JSON);
    RawResponse stubbed2 = rawResponse("{\"_source\": {}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1)
        .thenReturn(stubbed2);

    String logs = diagnosticsLogs(List.of("node1:123"));

    assertTrue(logs.contains("document=doc1"), logs);
    assertTrue(logs.contains("status=400"), logs);
    assertTrue(logs.contains("field=foo"), logs);
    assertTrue(logs.contains("mapper_parsing_exception: failed to parse field [foo]"), logs);
    assertFalse(logs.toLowerCase().contains("raw task response"), logs);
  }

  @Test
  void testPortedDiagnosticsEmptyTaskBodyMovesOn() throws IOException {
    RawResponse stubbed1 = rawResponse("");
    RawResponse stubbed2 = rawResponse(PORTED_SAMPLE_TASK_JSON);
    RawResponse stubbed3 = rawResponse("{\"_source\": {}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1)
        .thenReturn(stubbed2)
        .thenReturn(stubbed3);

    String logs = diagnosticsLogs(List.of("node1:1", "node1:2"));

    assertTrue(logs.contains("Could not parse reindex task node1:1"), logs);
    assertTrue(logs.contains("document=doc1"), logs);
  }

  @Test
  void testPortedDiagnosticsMissingFailuresNode() throws IOException {
    RawResponse stubbed1 =
        rawResponse("{\"completed\":true,\"response\":{\"took\":100,\"total\":5}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1);

    String logs = diagnosticsLogs(List.of("node1:123"));

    assertTrue(logs.contains("Reindex task node1:123 reported no failures"), logs);
  }

  @Test
  void testPortedDiagnosticsMalformedTaskJsonLogsRawSnippet() throws IOException {
    RawResponse stubbed1 = rawResponse("{not valid json");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1);

    String logs = diagnosticsLogs(List.of("node1:123"));

    assertTrue(logs.contains("{not valid json"), logs);
  }

  @Test
  void testPortedDiagnosticsRawSnippetIsTruncated() throws IOException {
    RawResponse stubbed1 = rawResponse("y".repeat(5000));
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1);

    String logs = diagnosticsLogs(List.of("node1:123"));

    assertTrue(logs.contains("y".repeat(100)), "raw snippet is logged");
    assertFalse(logs.contains("y".repeat(1001)), "raw snippet is capped");
  }

  @Test
  void testPortedDiagnosticsTruncatesLongReason() throws IOException {
    String json =
        "{\"response\":{\"failures\":[{\"index\":\"i\",\"shard\":0,\"cause\":{\"type\":\"t\","
            + "\"reason\":\""
            + "x".repeat(600)
            + "\"}}]}}";
    RawResponse stubbed1 = rawResponse(json);
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1);

    String logs = diagnosticsLogs(List.of("node1:123"));

    assertTrue(logs.contains("x".repeat(100)), logs.length() > 300 ? "reason logged" : logs);
    assertFalse(logs.contains("x".repeat(501)), "reason is capped");
  }

  @Test
  void testPortedDiagnosticsCapKeepsTotalCount() throws IOException {
    StringBuilder failures = new StringBuilder();
    for (int i = 0; i < 25; i++) {
      failures
          .append(i == 0 ? "" : ",")
          .append("{\"index\":\"i\",\"shard\":")
          .append(i)
          .append(",\"cause\":{\"type\":\"t\",\"reason\":\"r\"}}");
    }
    RawResponse stubbed1 = rawResponse("{\"response\":{\"failures\":[" + failures + "]}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1);

    String logs = diagnosticsLogs(List.of("node1:123"));

    assertTrue(logs.contains("shard 0"), logs);
    assertTrue(logs.contains("shard 19"), logs);
    assertFalse(logs.contains("shard 20,"), logs);
    assertTrue(logs.contains("20 of 25"), "the total count is reported when capped:\n" + logs);
  }

  // Shaped like the failure Elasticsearch 8 reported in a hydra run: an immense term is rejected
  // on the .keyword multi-field, which has no _source entry of its own.
  private static final String IMMENSE_KEYWORD_TASK_JSON =
      "{\"completed\":true,\"response\":{\"total\":1,\"created\":0,\"failures\":[{\"index\":\"d\","
          + "\"id\":\"urn%3Ali%3Adataset%3Abig\",\"status\":400,\"cause\":{"
          + "\"type\":\"document_parsing_exception\",\"reason\":\"[1:303] failed to parse field "
          + "[structuredProperties.e2e_big.keyword] of type [keyword] in document with id 'x'. "
          + "Preview of field's value: 'ZZZZ'\",\"caused_by\":{\"type\":\"illegal_argument_exception\","
          + "\"reason\":\"Document contains at least one immense term in "
          + "field=\\\"structuredProperties.e2e_big.keyword\\\" (whose UTF8 encoding is longer "
          + "than the max length 32766)\"}}}]}}";

  @Test
  void testDiagnosticsReadsSourceValueBehindKeywordSubfield() throws IOException {
    RawResponse task = rawResponse(IMMENSE_KEYWORD_TASK_JSON);
    RawResponse doc =
        rawResponse(
            "{\"_source\":{\"urn\":\"urn:li:dataset:big\","
                + "\"structuredProperties\":{\"e2e_big\":\""
                + "Z".repeat(40000)
                + "\"}}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(task)
        .thenReturn(doc);

    String logs = diagnosticsLogs(List.of("node1:1"));

    assertTrue(logs.contains("qualifiedName e2e_big (any '_' may be '.'), subfield keyword"), logs);
    assertTrue(
        logs.contains(
            "value of structuredProperties.e2e_big: 40000 characters, 40000 UTF-8 bytes"
                + " (over the 32766-byte keyword limit)"),
        logs);
    ArgumentCaptor<Request> requests = ArgumentCaptor.forClass(Request.class);
    verify(searchClient, times(2))
        .performLowLevelRequest(any(OperationFingerprint.class), requests.capture());
    assertTrue(
        requests
            .getAllValues()
            .get(1)
            .getParameters()
            .get("_source_includes")
            .endsWith(",structuredProperties.e2e_big"));
  }

  @Test
  void testDiagnosticsLogsAFailureRepeatedByRetriesOnce() throws IOException {
    RawResponse first = rawResponse(PORTED_SAMPLE_TASK_JSON);
    RawResponse doc = rawResponse("{\"_source\": {}}");
    RawResponse retry = rawResponse(PORTED_SAMPLE_TASK_JSON);
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(first)
        .thenReturn(doc)
        .thenReturn(retry);

    String logs = diagnosticsLogs(List.of("node1:1", "node1:2"));

    assertEquals(logs.split("document=doc1", -1).length - 1, 1, logs);
    assertTrue(
        logs.contains(
            "Reindex task node1:2: 1 failure(s) repeat an earlier task's and are not logged again"),
        logs);
    // Two task reads and one source document lookup; the repeat is not looked up again.
    verify(searchClient, times(3))
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testSourcePathStripsMultiFieldSuffix() {
    assertEquals(
        ESIndexBuilder.sourcePath("structuredProperties.e2e_big.keyword"),
        "structuredProperties.e2e_big");
    assertEquals(ESIndexBuilder.sourcePath("name.delimited"), "name");
    assertEquals(
        ESIndexBuilder.sourcePath("structuredProperties._versioned.q.1.string"),
        "structuredProperties._versioned.q.1.string");
  }

  private void stubPortedPollCounts(long destCount) throws IOException {
    CountResponse countResponse = mock(CountResponse.class);
    when(countResponse.getCount()).thenReturn(destCount);
    when(searchClient.count(
            any(OperationContext.class), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(countResponse);
    when(searchClient.refreshIndex(
            any(OperationFingerprint.class),
            any(org.opensearch.action.admin.indices.refresh.RefreshRequest.class),
            any(RequestOptions.class)))
        .thenReturn(mock(org.opensearch.action.admin.indices.refresh.RefreshResponse.class));
  }

  @Test
  void testPortedPollHappyPathDoesNotFetchTaskFailures() throws Throwable {
    stubPortedPollCounts(100L);
    ESIndexBuilder spyBuilder = org.mockito.Mockito.spy(indexBuilder);

    ESIndexBuilder.PollReindexResult pollResult =
        spyBuilder.pollReindexCompletion(
            opContext, "source_index", "dest_index", () -> 100L, 1, new HashMap<>(), "node1:999");

    assertTrue(pollResult.completed());
    verify(spyBuilder, org.mockito.Mockito.never())
        .logReindexFailureDiagnostics(any(OperationContext.class), any(), any(), any());
    verify(searchClient, org.mockito.Mockito.never())
        .performLowLevelRequest(any(OperationFingerprint.class), any(Request.class));
  }

  @Test
  void testPortedPollTimeoutFetchesFailuresOnce() throws Throwable {
    stubPortedPollCounts(50L);
    ESIndexBuilder spyBuilder = org.mockito.Mockito.spy(indexBuilder);
    org.mockito.Mockito.doReturn(System.currentTimeMillis() - 1000L)
        .when(spyBuilder)
        .computeTimeoutAt();
    RawResponse stubbed1 = rawResponse(PORTED_SAMPLE_TASK_JSON);
    RawResponse stubbed2 = rawResponse("{\"_source\": {}}");
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenReturn(stubbed1)
        .thenReturn(stubbed2);

    ESIndexBuilder.PollReindexResult pollResult =
        spyBuilder.pollReindexCompletion(
            opContext, "source_index", "dest_index", () -> 100L, 1, new HashMap<>(), "node1:999");

    assertFalse(pollResult.completed());
    verify(spyBuilder, times(1))
        .logReindexFailureDiagnostics(
            any(OperationContext.class),
            org.mockito.ArgumentMatchers.eq("source_index"),
            org.mockito.ArgumentMatchers.eq("dest_index"),
            org.mockito.ArgumentMatchers.argThat(ids -> ids.contains("node1:999")));
    ArgumentCaptor<Request> requests = ArgumentCaptor.forClass(Request.class);
    verify(searchClient, org.mockito.Mockito.atLeastOnce())
        .performLowLevelRequest(any(OperationFingerprint.class), requests.capture());
    assertEquals(
        requests.getAllValues().stream()
            .filter(r -> r.getEndpoint().equals("/_tasks/node1:999"))
            .count(),
        1L);
  }

  @Test
  void testPortedPollTimeoutLookupThrowStillReturnsIncomplete() throws Throwable {
    stubPortedPollCounts(50L);
    ESIndexBuilder spyBuilder = org.mockito.Mockito.spy(indexBuilder);
    org.mockito.Mockito.doReturn(System.currentTimeMillis() - 1000L)
        .when(spyBuilder)
        .computeTimeoutAt();
    when(searchClient.performLowLevelRequest(any(OperationFingerprint.class), any(Request.class)))
        .thenThrow(new RuntimeException("task status unavailable"));

    ESIndexBuilder.PollReindexResult pollResult =
        spyBuilder.pollReindexCompletion(
            opContext, "source_index", "dest_index", () -> 100L, 1, new HashMap<>(), "node1:888");

    assertFalse(
        pollResult.completed(),
        "timed-out poll stays incomplete; a throwing failure lookup must not abort it");
  }

  private static RawResponse rawResponse(String json) throws IOException {
    RawResponse response = mock(RawResponse.class);
    HttpEntity entity = mock(HttpEntity.class);
    when(response.getEntity()).thenReturn(entity);
    when(entity.getContent()).thenReturn(new ByteArrayInputStream(json.getBytes()));
    return response;
  }

  @Test
  void testShortenValuePreviewKeepsValuePrefix() {
    String reason =
        "failed to parse field [f]. Preview of field's value: '" + "x".repeat(150) + "'";
    assertEquals(
        ReindexTaskReport.shortenValuePreview(reason),
        "failed to parse field [f]. Preview of field's value: '"
            + "x".repeat(100)
            + "...' (truncated)");
    assertEquals(
        ReindexTaskReport.shortenValuePreview("Preview of field's value: 'short'"),
        "Preview of field's value: 'short'");
    assertEquals(
        ReindexTaskReport.shortenValuePreview(
            "immense term in field=\"f\". The prefix of the first immense term is: '[1, 2]'"),
        "immense term in field=\"f\".");
    assertEquals(ReindexTaskReport.shortenValuePreview("x".repeat(600)).length(), 503);
  }

  @Test
  void testDescribeStructuredPropertyField() {
    assertEquals(
        ESIndexBuilder.describeStructuredPropertyField(
            "structuredProperties._versioned.Schema_schemaAsStringText.10000000000000.string"),
        "qualifiedName Schema_schemaAsStringText (any '_' may be '.'), version 10000000000000,"
            + " value type string");
    assertEquals(
        ESIndexBuilder.describeStructuredPropertyField("structuredProperties.dataOwner"),
        "qualifiedName dataOwner (any '_' may be '.')");
    assertEquals(
        ESIndexBuilder.describeStructuredPropertyField("structuredProperties.a.b.c.d"),
        "qualifiedName a.b.c.d (any '_' may be '.')");
    assertEquals(
        ESIndexBuilder.describeStructuredPropertyField(
            "structuredProperties._versioned.Schema_schemaAsStringText.10000000000000.string.keyword"),
        "qualifiedName Schema_schemaAsStringText (any '_' may be '.'), version 10000000000000,"
            + " value type string, subfield keyword");
    assertEquals(
        ESIndexBuilder.describeStructuredPropertyField("structuredProperties.dataOwner.delimited"),
        "qualifiedName dataOwner (any '_' may be '.'), subfield delimited");
  }

  /** A property whose name is a multi-field suffix: the name is not stripped as a subfield. */
  @Test
  void testDescribeStructuredPropertyNamedLikeAMultiField() {
    for (String name : List.of("keyword", "delimited", "ngram")) {
      assertEquals(
          ESIndexBuilder.describeStructuredPropertyField("structuredProperties." + name),
          "qualifiedName " + name + " (any '_' may be '.')");
      assertEquals(
          ESIndexBuilder.describeStructuredPropertyField(
              "structuredProperties." + name + ".keyword"),
          "qualifiedName " + name + " (any '_' may be '.'), subfield keyword");
    }
  }

  @Test
  void testSourcePath() {
    // Multi-fields are indexed from their parent's _source entry.
    assertEquals(ESIndexBuilder.sourcePath("name.keyword"), "name");
    assertEquals(ESIndexBuilder.sourcePath("description.delimited"), "description");
    assertEquals(ESIndexBuilder.sourcePath("urn.ngram"), "urn");
    assertEquals(
        ESIndexBuilder.sourcePath("structuredProperties.dataOwner.keyword"),
        "structuredProperties.dataOwner");
    // Anything else is its own _source path.
    assertEquals(ESIndexBuilder.sourcePath("name"), "name");
    assertEquals(ESIndexBuilder.sourcePath("owners.urn"), "owners.urn");
    assertEquals(ESIndexBuilder.sourcePath(".keyword"), ".keyword");
    // A structured property named like a multi-field is the property itself.
    assertEquals(
        ESIndexBuilder.sourcePath("structuredProperties.keyword"), "structuredProperties.keyword");
    assertEquals(
        ESIndexBuilder.sourcePath("structuredProperties.ngram"), "structuredProperties.ngram");
  }
}

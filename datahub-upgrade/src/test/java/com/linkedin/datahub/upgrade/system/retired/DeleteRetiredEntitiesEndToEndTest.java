package com.linkedin.datahub.upgrade.system.retired;

import static io.datahubproject.test.search.BulkProcessorTestUtils.replaceBulkProcessorListener;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static io.datahubproject.test.search.SearchTestUtils.TEST_GRAPH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_OS_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SYSTEM_METADATA_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_TIMESERIES_ASPECT_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingMappingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingSettingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.syncAfterWrite;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.datahub.test.BatchType;
import com.datahub.test.ComplexNestedRecord;
import com.datahub.test.TestEntityComponentProfileArray;
import com.datahub.test.TestEntityProfile;
import com.datahub.test.TestReferenceInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.data.template.StringMapArray;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.config.DeleteRetiredEntitiesConfig;
import com.linkedin.datahub.upgrade.config.DeleteRetiredEntitiesSearchConfig;
import com.linkedin.datahub.upgrade.config.DeleteRetiredRowsConfig;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeContext;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeReport;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.SystemUpdateNonBlocking;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.kafka.throttle.KafkaThrottleFactory;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityServiceAspectRetriever;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.AspectTableResolver;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.ScopedTransactionFactory;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.graph.elastic.utils.GraphQueryConstants;
import com.linkedin.metadata.models.AspectIndexNames;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.SearchWriteAccess;
import com.linkedin.metadata.search.elasticsearch.client.shim.SearchClientShimUtil;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.OpenSearchSearchClientShim;
import com.linkedin.metadata.search.elasticsearch.index.DelegatingSettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.Sha256UrnEntityDocumentIdHasher;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.UpdateIndicesV3Strategy;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.query.ESBrowseDAO;
import com.linkedin.metadata.search.elasticsearch.query.ESSearchDAO;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.service.IncidentService;
import com.linkedin.metadata.service.UpdateGraphIndicesService;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.service.UpdateIndicesV2Strategy;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.timeseries.elastic.ElasticSearchTimeseriesAspectService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.PlatformEvent;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Runs the whole retired-entity cleanup step, wired as system-update wires it and with the shipped
 * settings, against H2 primary storage and an OpenSearch container.
 *
 * <p>Registry A registers {@code testRefEntity}, an entity type of the test models, and the test
 * aspect {@code testReferenceInfo} on {@code dataset} and {@code chart}; the aspect has
 * {@code @Relationship} and searchable fields. Everything is written through the entity service, so
 * each store holds what production writes: rows, Search V2 and V3 documents, graph edges, system
 * metadata and a timeseries index. The chart lists the {@code testRefEntity} urn in its {@code
 * targets} list, a Warn reference.
 *
 * <p>Registry B retires {@code testRefEntity} and {@code dataset.testReferenceInfo}; the chart
 * keeps the aspect. The step runs with a context that carries registry B, as a release that retires
 * them does.
 *
 * <p>The writes run on the shipped writer pool, several writers behind the write gate the job
 * builds. There is no message broker and no READ pool here, so the gate has no lag to wait on.
 */
public class DeleteRetiredEntitiesEndToEndTest {

  private static final String PREVIOUS_VERSION = "v1.0.0";
  private static final String VERSION = "v1.1.0";

  // Same override metadata-io's OpenSearch test container honors.
  private static final String IMAGE =
      Optional.ofNullable(System.getenv("OPENSEARCH_IMAGE_FULL_NAME"))
          .orElse("opensearchproject/opensearch:2.19.3");
  private static final long TIMEOUT_MS = 600_000;
  private static final String PREFIX = "retiredendtoend";
  private static final String SETTINGS = "systemUpdate.deleteRetiredEntities.";

  private static final String TYPE = "testRefEntity";
  private static final String ASPECT = "testReferenceInfo";
  private static final String PROFILE = "testEntityProfile";
  private static final Urn REF_ENTITY = UrnUtils.getUrn("urn:li:testRefEntity:r1");
  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.events,PROD)");
  private static final Urn CHART = UrnUtils.getUrn("urn:li:chart:(looker,events)");
  private static final Urn OWNER = UrnUtils.getUrn("urn:li:corpuser:owner");
  private static final Set<String> INDEXED_TYPES = Set.of(TYPE, "dataset", "chart");

  private static final String REGISTRY_A =
      """
      id: retired-end-to-end
      entities:
        - name: testRefEntity
          keyAspect: testRefEntityKey
          aspects:
            - testReferenceInfo
            - testEntityProfile
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - testReferenceInfo
        - name: chart
          keyAspect: chartKey
          aspects:
            - testReferenceInfo
      """;

  private GenericContainer<?> container;
  private SearchClientShim<?> searchClient;
  private ESBulkProcessor bulkProcessor;
  private ElasticSearchConfiguration config;
  private ESIndexBuilder indexBuilder;
  private IndexConvention convention;
  private MappingsBuilder mappingsBuilder;
  private Database database;
  private EbeanAspectDao aspectDao;
  private EntityServiceImpl entityService;
  private ElasticSearchGraphService graphService;
  private ESSystemMetadataDAO systemMetadataDAO;
  private ElasticSearchSystemMetadataService systemMetadataService;
  private ElasticSearchService entitySearchService;
  private ElasticSearchTimeseriesAspectService timeseriesService;
  private EntityRegistry registryB;
  private AspectIndexNames retiredNames;
  private OperationContext opContextA;
  private OperationContext opContextB;
  private String refEntityV2Index;
  private String refEntityTimeseriesIndex;
  private String datasetV2Index;
  private String datasetV3Index;
  private String chartV2Index;

  @BeforeClass(alwaysRun = true)
  public void setUp() throws Exception {
    container =
        new GenericContainer<>(DockerImageName.parse(IMAGE))
            .withExposedPorts(9200)
            .withEnv("discovery.type", "single-node")
            .withEnv("DISABLE_SECURITY_PLUGIN", "true")
            .withEnv("DISABLE_INSTALL_DEMO_CONFIG", "true")
            .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
            .waitingFor(Wait.forHttp("/").forPort(9200).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(3));
    container.start();
    searchClient =
        SearchClientShimUtil.createShimWithAutoDetection(
            new SearchClientShimUtil.ShimConfigurationBuilder()
                .withHost(container.getHost())
                .withPort(container.getMappedPort(9200))
                .withSSL(false)
                .withThreadCount(1)
                .withConnectionRequestTimeout(30000)
                .build(),
            new ObjectMapper());
    bulkProcessor =
        ESBulkProcessor.builder(searchClient, null)
            .async(true)
            .writeRequestRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .bulkRequestsLimit(1000)
            .bulkFlushPeriod(1)
            .retryInterval(1L)
            .numRetries(1)
            .build();
    // syncAfterWrite waits on the proxy listener this installs.
    replaceBulkProcessorListener(bulkProcessor);
    config =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .entityIndex(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION)
            .build();
    indexBuilder =
        new ESIndexBuilder(
            searchClient,
            config,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            searchClient);
    convention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver(PREFIX),
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION);
    mappingsBuilder =
        createDelegatingMappingsBuilder(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, searchClient);

    EntityRegistry registryA = registry(REGISTRY_A);
    // What the registry's tombstone generator lists for the aspect when it is retired.
    retiredNames = AspectIndexNames.of(registryA.getEntitySpec("dataset").getAspectSpec(ASPECT));
    registryB = registry(registryB(retiredNames));

    database = EbeanTestUtils.createTestServer(getClass().getSimpleName() + System.nanoTime());
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageResolver.forSingleEbeanDatabase(database),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(database));
    aspectDao.setConnectionValidated(true);
    InProcessChangeLogProducer producer = new InProcessChangeLogProducer();
    PreProcessHooks preProcessHooks = new PreProcessHooks();
    preProcessHooks.setUiEnabled(true);
    entityService =
        new EntityServiceImpl(
            aspectDao,
            producer,
            preProcessHooks,
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false).setEnableBrowseV2(true),
            null);

    graphService =
        new ElasticSearchGraphService(
            new LineageRegistry(registryA),
            bulkProcessor,
            convention,
            new ESGraphWriteDAO(convention, bulkProcessor, 1, config.getSearch().getGraph()),
            new ESGraphQueryDAO(searchClient, TEST_GRAPH_SERVICE_CONFIG, config, null),
            indexBuilder,
            "MD5");
    systemMetadataDAO =
        new ESSystemMetadataDAO(
            searchClient, convention, bulkProcessor, 1, TEST_SYSTEM_METADATA_SERVICE_CONFIG);
    systemMetadataService =
        new ElasticSearchSystemMetadataService(
            bulkProcessor,
            convention,
            systemMetadataDAO,
            indexBuilder,
            "MD5",
            TEST_SYSTEM_METADATA_SERVICE_CONFIG);
    timeseriesService =
        new ElasticSearchTimeseriesAspectService(
            searchClient,
            bulkProcessor,
            1,
            QueryFilterRewriteChain.EMPTY,
            TEST_TIMESERIES_ASPECT_SERVICE_CONFIG,
            registryA,
            convention,
            indexBuilder,
            null);
    producer.deliverTo(updateIndicesService());

    opContextA = opContext(registryA);
    opContextB = opContext(registryB);
    refEntityV2Index = convention.getEntityIndexName(opContextA, TYPE);
    refEntityTimeseriesIndex = convention.getTimeseriesAspectIndexName(opContextA, TYPE, PROFILE);
    datasetV2Index = convention.getEntityIndexName(opContextA, "dataset");
    datasetV3Index =
        convention.getEntityIndexNameV3(
            opContextA, V3IndexKeys.resolve(registryA.getEntitySpec("dataset")));
    chartV2Index = convention.getEntityIndexName(opContextA, "chart");
    buildIndices(registryA);
    seed();
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() throws IOException {
    if (database != null) {
      EbeanTestUtils.shutdownDatabase(database);
    }
    if (searchClient != null) {
      searchClient.close();
    }
    if (container != null) {
      container.stop();
    }
  }

  @Test(timeOut = TIMEOUT_MS)
  public void testReportOnlyFindsEverythingAndChangesNothing() throws Exception {
    Snapshot before = snapshot();

    assertEquals(runCleanup(true).result(), DataHubUpgradeState.SUCCEEDED);

    assertEquals(snapshot(), before);
    Map<String, String> type = record(refEntityTombstone(), true);
    assertEquals(type.get(DeleteRetiredEntitiesStep.STATUS_KEY), "REPORTED", type.toString());
    assertEquals(type.get(DeleteRetiredEntitiesStep.REPORT_ONLY_KEY), "true");
    assertEquals(type.get(DeleteRetiredEntitiesStep.ORIGINS_KEY), "core");
    Map<String, String> aspect = record(aspectTombstone(), true);
    assertEquals(aspect.get(DeleteRetiredEntitiesStep.STATUS_KEY), "REPORTED", aspect.toString());
    assertEquals(aspect.get(DeleteRetiredEntitiesStep.ORIGINS_KEY), "core");
    // The chart's reference is the one Warn reference, and nothing else refers to the type.
    assertRecordHas(
        type,
        Map.of(
            "count.rows.found", "2",
            "count.indices.found", "2",
            "count.systemMetadata.found", "2",
            "count.incomingEdges.found", "0",
            "count.relationships.found", "1",
            "relationships.wouldRemove", "1"));
    // A Warn store keeps only counts: the cleanup removes the chart's reference itself.
    assertFalse(type.containsKey("relationships.sample.0"), type.toString());
    assertRecordHas(
        aspect,
        Map.of(
            "count.rows.found", "1",
            "count.searchFields.found", "2",
            "searchFields.names", "testReferenceTarget,testReferenceText",
            "searchFields.sharedKept", "customProperties",
            "graphEdges.names", "testReferenceTo,testReferenceToMany",
            "count.graphEdges.found", "1",
            "count.systemMetadata.found", "1"));
  }

  @Test(timeOut = TIMEOUT_MS, dependsOnMethods = "testReportOnlyFindsEverythingAndChangesNothing")
  public void testDeletesTheTypeAndTheAspectFromEveryStore() throws Exception {
    assertEquals(runCleanup(false).result(), DataHubUpgradeState.SUCCEEDED);

    Map<String, String> type = record(refEntityTombstone(), false);
    assertEquals(type.get(DeleteRetiredEntitiesStep.STATUS_KEY), "DONE", type.toString());
    assertEquals(type.get(DeleteRetiredEntitiesStep.ORIGINS_KEY), "core");
    Map<String, String> aspect = record(aspectTombstone(), false);
    assertEquals(aspect.get(DeleteRetiredEntitiesStep.STATUS_KEY), "DONE", aspect.toString());
    assertEquals(aspect.get(DeleteRetiredEntitiesStep.ORIGINS_KEY), "core");
    // Removing the chart's reference skips the retired type when the graph is updated, so the
    // chart's edge to it is left for the graph cleanup with the type's own edge.
    assertRecordHas(
        type,
        Map.of(
            "count.relationships.deleted", "1",
            "count.rows.deleted", "2",
            "count.indices.deleted", "2",
            "count.searchDocuments.deleted", "1",
            "count.systemMetadata.deleted", "2",
            "count.graphEdges.deleted", "2"));
    assertRecordHas(
        aspect,
        Map.of(
            "count.rows.deleted", "1",
            "count.searchFields.deleted", "2",
            "count.graphEdges.deleted", "1",
            "count.systemMetadata.deleted", "1",
            "searchFields.sharedKept", "customProperties"));

    // Primary storage: the retired type's rows and the dataset's aspect row are gone.
    assertEquals(rows(REF_ENTITY, null), 0);
    assertEquals(rows(DATASET, ASPECT), 0);
    assertEquals(rows(DATASET, "datasetProperties"), 1);
    assertEquals(rows(CHART, ASPECT), 1);

    // The Warn reference is removed from the chart's stored aspect, which keeps the rest.
    String chartAspect = storedAspect(CHART, ASPECT);
    assertFalse(chartAspect.contains(REF_ENTITY.toString()), chartAspect);
    assertTrue(chartAspect.contains(DATASET.toString()), chartAspect);

    // Search: the retired type's own indices are dropped, and no document anywhere holds it.
    assertFalse(indexExists(refEntityV2Index));
    assertFalse(indexExists(refEntityTimeseriesIndex));
    assertEquals(count(mentions(REF_ENTITY)), 0);

    // The dataset's documents lose the aspect's own fields and keep the shared ones.
    Map<String, Object> datasetV2 = source(datasetV2Index, DATASET);
    assertFalse(datasetV2.containsKey("testReferenceText"), datasetV2.toString());
    assertTrue(datasetV2.containsKey("customProperties"), datasetV2.toString());
    Map<String, Object> datasetV3 = source(datasetV3Index, DATASET);
    assertFalse(aspectsOf(datasetV3).containsKey(ASPECT), datasetV3.toString());
    assertTrue(aspectsOf(datasetV3).containsKey("datasetProperties"), datasetV3.toString());
    // The chart keeps the aspect.
    assertEquals(source(chartV2Index, CHART).get("testReferenceText"), "stays");

    // Graph: the dataset's edges from the aspect are gone; the chart's stay.
    assertEquals(count(edges(DATASET, "testReferenceTo")), 0);
    assertEquals(count(edges(CHART, "testReferenceTo")), 1);

    // System metadata: the aspect's is gone, the type's other aspect and the chart's stay.
    assertEquals(count(systemMetadata(DATASET, ASPECT)), 0);
    assertEquals(count(systemMetadata(DATASET, "datasetProperties")), 1);
    assertEquals(count(systemMetadata(CHART, ASPECT)), 1);
  }

  @Test(timeOut = TIMEOUT_MS, dependsOnMethods = "testDeletesTheTypeAndTheAspectFromEveryStore")
  public void testASecondRunFindsNothing() throws Exception {
    Snapshot before = snapshot();

    assertEquals(runCleanup(false).result(), DataHubUpgradeState.SUCCEEDED);

    assertEquals(snapshot(), before);
    for (RetiredTombstone tombstone : List.of(refEntityTombstone(), aspectTombstone())) {
      Map<String, String> record = record(tombstone, false);
      assertEquals(record.get(DeleteRetiredEntitiesStep.STATUS_KEY), "DONE", record.toString());
      Map<String, Long> found = foundCounts(record);
      assertFalse(found.isEmpty(), record.toString());
      assertTrue(found.values().stream().allMatch(count -> count == 0), record.toString());
    }
  }

  /** What each store holds of the retired type and aspect, and of what stays. */
  private record Snapshot(
      long refEntityRows,
      long datasetAspectRows,
      String chartAspect,
      boolean refEntityIndex,
      boolean refEntityTimeseriesIndex,
      long refEntityDocuments,
      boolean datasetV2HasAspectField,
      boolean datasetV3HasAspect,
      long datasetEdges,
      long datasetAspectSystemMetadata) {}

  private Snapshot snapshot() throws IOException {
    return new Snapshot(
        rows(REF_ENTITY, null),
        rows(DATASET, ASPECT),
        storedAspect(CHART, ASPECT),
        indexExists(refEntityV2Index),
        indexExists(refEntityTimeseriesIndex),
        count(mentions(REF_ENTITY)),
        source(datasetV2Index, DATASET).containsKey("testReferenceText"),
        aspectsOf(source(datasetV3Index, DATASET)).containsKey(ASPECT),
        count(edges(DATASET, "testReferenceTo")),
        count(systemMetadata(DATASET, ASPECT)));
  }

  /**
   * Runs the step the way system-update does: the cleanup's configurations, the shipped {@code
   * application.yaml} with only the switches a test needs, and a context that carries registry B.
   * Primary storage, the entity service and the graph are real, and so are the writer pool and the
   * write gate. The search service the record lookups and places search through, and the timeseries
   * service the usage statistics lookup counts in, find nothing: the container has no usage
   * statistics indices.
   */
  private UpgradeStepResult runCleanup(boolean reportOnly) throws Exception {
    SearchService recordSearch = mock(SearchService.class);
    when(recordSearch.scrollAcrossEntities(any(), any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(new ScrollResult().setEntities(new SearchEntityArray()));
    AtomicReference<UpgradeStepResult> result = new AtomicReference<>();
    new ApplicationContextRunner()
        // The test aspect has no row in the shipped catalog, which leaves its urns in place; the
        // test gives it the rule that removes them, so the remove path runs end to end.
        .withAllowBeanDefinitionOverriding(true)
        .withInitializer(
            context -> {
              // Only the shipped defaults: nothing from the machine running the test.
              MutablePropertySources sources = context.getEnvironment().getPropertySources();
              sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
              sources.remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
              new ConfigDataApplicationContextInitializer().initialize(context);
            })
        .withPropertyValues(
            // With the cleanup off, every check and lookup runs in report-only mode.
            SETTINGS + "enabled=" + !reportOnly,
            // Not on Kubernetes: the job starts once the rollout is over.
            SETTINGS + "inCombinedJob=true",
            "kubernetes.serviceHost=",
            "graphService.type=elasticsearch",
            // No message broker: the change log is in-process. Without bootstrap servers the write
            // gate's consumer-lag sensor isn't started, rather than reading a broker on this
            // machine.
            "kafka.bootstrapServers=",
            "spring.kafka.bootstrap-servers=")
        .withBean(
            ApplicationArguments.class,
            () -> new DefaultApplicationArguments("-u", "SystemUpdateNonBlocking"))
        .withBean("entityService", EntityService.class, () -> entityService)
        .withBean(EntityRegistry.class, () -> registryB)
        .withBean(
            "retiredRelationshipFields",
            RelationshipFields.class,
            () -> {
              BiPredicate<String, String> leaves =
                  RelationshipFields.leavesByCatalog(ReferenceCatalog.load(registryB));
              return new RelationshipFields(
                  registryB, (aspect, path) -> !aspect.equals(ASPECT) && leaves.test(aspect, path));
            })
        .withBean("graphService", GraphService.class, () -> graphService)
        .withBean(AspectDao.class, () -> aspectDao)
        .withBean("ebeanServer", Database.class, () -> database)
        .withBean(AspectTableResolver.class, PlainAspectTableResolver::new)
        .withBean(
            ScopedTransactionFactory.class, () -> new PassThroughScopedTransactionFactory(database))
        .withBean("searchService", SearchService.class, () -> recordSearch)
        .withBean(TimeseriesAspectService.class, () -> mock(TimeseriesAspectService.class))
        // What the cleanup deletes records by urn from, outside the entity service.
        .withBean("esSystemMetadataDAO", ESSystemMetadataDAO.class, () -> systemMetadataDAO)
        .withBean(EntitySearchService.class, () -> entitySearchService)
        .withBean("incidentService", IncidentService.class, () -> mock(IncidentService.class))
        .withBean(
            "systemEntityClient", SystemEntityClient.class, () -> mock(SystemEntityClient.class))
        .withBean(GitVersion.class, () -> new GitVersion(VERSION, "123456", Optional.empty()))
        .withUserConfiguration(
            // What the write gate is built from, as in the job.
            ConfigurationProvider.class,
            KafkaThrottleFactory.class,
            DeleteRetiredEntitiesConfig.class,
            DeleteRetiredEntitiesSearchConfig.class,
            DeleteRetiredRowsConfig.class)
        .run(
            context -> {
              // The shipped pool: the writes run on several writers at once.
              assertTrue(context.getBean(RetiredWriterPool.class).getWriters() > 1);
              NonBlockingSystemUpgrade upgrade =
                  context.getBean("deleteRetiredEntities", NonBlockingSystemUpgrade.class);
              assertEquals(upgrade.steps().size(), 1);
              // The step deletes only inside the SystemUpdateNonBlocking job.
              Upgrade job = mock(Upgrade.class);
              when(job.id()).thenReturn(SystemUpdateNonBlocking.class.getSimpleName());
              DefaultUpgradeContext upgradeContext =
                  new DefaultUpgradeContext(
                      opContextB, job, new DefaultUpgradeReport(), List.of(), List.of());
              // The deployment came from a release that already had every tombstone, so the
              // cleanup may delete; then the job records this release first, as it does.
              RetiredCleanupHistoryStore history =
                  context.getBean(RetiredCleanupHistoryStore.class);
              if (history.read(opContextB).getReleases().isEmpty()) {
                List<RetiredTombstone> tombstones =
                    context.getBean(RetiredTombstoneSource.class).tombstones(opContextB);
                history.update(
                    opContextB,
                    h -> RetiredCleanupRules.withRelease(h, PREVIOUS_VERSION, tombstones, 0L));
              }
              NonBlockingSystemUpgrade record =
                  context.getBean("recordRetiredRelease", NonBlockingSystemUpgrade.class);
              assertEquals(
                  record.steps().get(0).executable().apply(upgradeContext).result(),
                  DataHubUpgradeState.SUCCEEDED);
              result.set(upgrade.steps().get(0).executable().apply(upgradeContext));
            });
    syncAfterWrite(bulkProcessor);
    return result.get();
  }

  /** Registry A writes everything the cleanup must find, through the entity service. */
  private void seed() throws Exception {
    ingest(REF_ENTITY, new TestReferenceInfo().setText("retired").setTarget(DATASET));
    TestEntityProfile profile =
        new TestEntityProfile()
            .setTimestampMillis(1_700_000_000_000L)
            .setStat(1L)
            .setStrStat("one")
            .setComponentProfiles(new TestEntityComponentProfileArray())
            .setAComplexNestedRecord(
                new ComplexNestedRecord()
                    .setType(BatchType.FULL_TABLE)
                    .setPartitions(new StringMapArray()));
    entityService.ingestProposal(
        opContextA,
        new MetadataChangeProposal()
            .setEntityUrn(REF_ENTITY)
            .setEntityType(TYPE)
            .setAspectName(PROFILE)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(profile)),
        AuditStampUtils.createDefaultAuditStamp(),
        false);
    ingest(DATASET, new TestReferenceInfo().setText("events").setTarget(OWNER));
    // Written after the retired aspect, so customProperties, which both declare, holds its value.
    ingest(
        DATASET,
        "datasetProperties",
        new DatasetProperties()
            .setName("events")
            .setCustomProperties(new StringMap(Map.of("team", "events"))));
    ingest(
        CHART,
        new TestReferenceInfo()
            .setText("stays")
            .setTarget(DATASET)
            .setTargets(new UrnArray(REF_ENTITY)));
    syncAfterWrite(bulkProcessor);
    refresh();

    // Every store holds what the cleanup must find.
    assertTrue(rows(REF_ENTITY, null) > 0);
    assertTrue(indexExists(refEntityTimeseriesIndex));
    assertTrue(count(QueryBuilders.termQuery("urn", REF_ENTITY.toString())) > 0);
    assertTrue(source(datasetV2Index, DATASET).containsKey("testReferenceText"));
    assertTrue(aspectsOf(source(datasetV3Index, DATASET)).containsKey(ASPECT));
    assertEquals(count(edges(DATASET, "testReferenceTo")), 1);
    assertEquals(count(edges(CHART, "testReferenceToMany")), 1);
    assertEquals(count(systemMetadata(DATASET, ASPECT)), 1);
  }

  private void ingest(Urn urn, RecordTemplate aspect) {
    ingest(urn, ASPECT, aspect);
  }

  private void ingest(Urn urn, String aspectName, RecordTemplate aspect) {
    entityService.ingestAspects(
        opContextA,
        urn,
        List.of(Pair.of(aspectName, aspect)),
        AuditStampUtils.createDefaultAuditStamp(),
        SystemMetadataUtils.createDefaultSystemMetadata());
  }

  /**
   * Builds, with registry A's mappings, the indices the seeded entities write to: the three types'
   * Search V2 indices and their V3 groups, the graph, the system metadata and the retired type's
   * timeseries index.
   */
  private void buildIndices(EntityRegistry registryA) throws IOException {
    Map<String, Map<String, Object>> mappings =
        mappingsBuilder.getIndexMappings(opContextA).stream()
            .collect(
                Collectors.toMap(
                    MappingsBuilder.IndexMapping::getIndexName,
                    MappingsBuilder.IndexMapping::getMappings,
                    (first, second) -> first));
    DelegatingSettingsBuilder settingsBuilder =
        createDelegatingSettingsBuilder(
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, config.getIndex(), convention);
    Set<String> names = new LinkedHashSet<>();
    for (String entityType : INDEXED_TYPES) {
      names.add(convention.getEntityIndexName(opContextA, entityType));
      names.add(
          convention.getEntityIndexNameV3(
              opContextA, V3IndexKeys.resolve(registryA.getEntitySpec(entityType))));
    }
    for (String name : names) {
      assertNotNull(mappings.get(name), name);
      indexBuilder.buildIndex(
          opContextA,
          indexBuilder.buildReindexState(
              opContextA,
              name,
              mappings.get(name),
              settingsBuilder.getSettings(config.getIndex(), name)));
    }
    graphService.reindexAll(opContextA, Set.of());
    systemMetadataService.reindexAll(opContextA, Set.of());
    ReindexConfig timeseries =
        timeseriesService.buildReindexConfigs(opContextA, Set.of()).stream()
            .filter(reindex -> reindex.name().equals(refEntityTimeseriesIndex))
            .findFirst()
            .orElseThrow();
    indexBuilder.buildIndex(opContextA, timeseries);
  }

  private UpdateIndicesService updateIndicesService() {
    ElasticSearchService searchService =
        new ElasticSearchService(
            indexBuilder,
            TEST_SEARCH_SERVICE_CONFIG,
            config,
            mappingsBuilder,
            createDelegatingSettingsBuilder(
                V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, config.getIndex(), convention),
            new ESSearchDAO(
                false, config, null, QueryFilterRewriteChain.EMPTY, TEST_SEARCH_SERVICE_CONFIG),
            new ESBrowseDAO(
                config, null, QueryFilterRewriteChain.EMPTY, TEST_SEARCH_SERVICE_CONFIG),
            new ESWriteDAO(
                config, searchClient, bulkProcessor, SearchWriteAccess.fixed(bulkProcessor)));
    entitySearchService = searchService;
    SearchDocumentTransformer transformer = new SearchDocumentTransformer(1000, 1000, 4096);
    return new UpdateIndicesService(
        new UpdateGraphIndicesService(graphService),
        searchService,
        systemMetadataService,
        List.of(
            new UpdateIndicesV2Strategy(
                config.getEntityIndex().getV2(),
                searchService,
                transformer,
                timeseriesService,
                "MD5",
                null,
                convention,
                false,
                new V2MappingsBuilder(
                    config.getEntityIndex(),
                    OpenSearchSearchClientShim.PARTIAL_NGRAM_CONFIG,
                    ESUtils.KEYWORD_MAXLENGTH),
                null),
            UpdateIndicesV3Strategy.builder()
                .v3Config(config.getEntityIndex().getV3())
                .elasticSearchService(searchService)
                .searchDocumentTransformer(transformer)
                .timeseriesAspectService(timeseriesService)
                .entityDocumentIdHasher(new Sha256UrnEntityDocumentIdHasher())
                .documentContributors(List.of())
                .v2Enabled(true)
                .searchClientShim(searchClient)
                .build()),
        null,
        true,
        true,
        true);
  }

  private OperationContext opContext(EntityRegistry registry) {
    OperationContext systemContext =
        TestOperationContexts.systemContext(
            null,
            null,
            null,
            () -> registry,
            () ->
                RetrieverContext.builder()
                    .aspectRetriever(
                        EntityServiceAspectRetriever.builder()
                            .entityService(entityService)
                            .entityRegistry(registry)
                            .build())
                    .cachingAspectRetriever(
                        TestOperationContexts.emptyActiveUsersAspectRetriever(() -> registry))
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(SearchRetriever.EMPTY)
                    .build(),
            () ->
                SearchContext.builder()
                    .indexConvention(convention)
                    .searchableFieldTypes(
                        ESUtils.buildSearchableFieldTypes(registry, mappingsBuilder))
                    .searchableFieldPaths(ESUtils.buildSearchableFieldPaths(registry))
                    .build(),
            context ->
                ((EntityServiceAspectRetriever) context.getAspectRetriever())
                    .setSystemOperationContext(context),
            null);
    return TestOperationContexts.withFixedSearchClient(systemContext, searchClient);
  }

  /** The core registry with the patch applied; each call starts from a fresh core registry. */
  private static EntityRegistry registry(String patch) throws Exception {
    try {
      return new MergedEntityRegistry(TestOperationContexts.constructNewEntityRegistry())
          .apply(
              new ConfigEntityRegistry(
                  new ByteArrayInputStream(patch.getBytes(StandardCharsets.UTF_8))));
    } catch (EntityRegistryException e) {
      // It extends Throwable, so throws Exception does not cover it.
      throw new IllegalStateException(e);
    }
  }

  /** Retires the entity type and the dataset's aspect, listing the names the aspect wrote. */
  private static String registryB(AspectIndexNames names) {
    return """
        id: retired-end-to-end
        entities:
          - name: chart
            keyAspect: chartKey
            aspects:
              - testReferenceInfo
        retired:
          entities:
            - testRefEntity
          aspects:
            - entity: dataset
              name: testReferenceInfo
              searchFields: %s
              relationships: %s
        """
        .formatted(yamlList(names.searchFields()), yamlList(names.relationships()));
  }

  private static String yamlList(List<String> values) {
    return values.stream()
        .map(value -> "\"" + value + "\"")
        .collect(Collectors.joining(", ", "[", "]"));
  }

  private static RetiredTombstone refEntityTombstone() {
    return RetiredTombstone.ofEntityType(TYPE, false);
  }

  private RetiredTombstone aspectTombstone() {
    return RetiredTombstone.ofAspect(
        "dataset", ASPECT, retiredNames.searchFields(), retiredNames.relationships());
  }

  private Map<String, String> record(RetiredTombstone tombstone, boolean reportOnly) {
    return BootstrapStep.getUpgradeResult(
            opContextB, DeleteRetiredEntitiesStep.recordUrn(tombstone, reportOnly), entityService)
        .orElseThrow(() -> new AssertionError("No record for " + tombstone.key()))
        .getResult();
  }

  private static void assertRecordHas(Map<String, String> record, Map<String, String> expected) {
    expected.forEach((key, value) -> assertEquals(record.get(key), value, key + " in " + record));
  }

  /** The record's {@code count.<store>.found} values, by store. */
  private static Map<String, Long> foundCounts(Map<String, String> record) {
    return record.entrySet().stream()
        .filter(entry -> entry.getKey().startsWith("count.") && entry.getKey().endsWith(".found"))
        .collect(Collectors.toMap(Map.Entry::getKey, entry -> Long.parseLong(entry.getValue())));
  }

  /** Rows of the urn, of one aspect or of any. */
  private long rows(Urn urn, @Nullable String aspectName) {
    String sql =
        "select count(*) as c from metadata_aspect_v2 where urn = :urn"
            + (aspectName == null ? "" : " and aspect = :aspect");
    io.ebean.SqlQuery query = database.sqlQuery(sql).setParameter("urn", urn.toString());
    if (aspectName != null) {
      query.setParameter("aspect", aspectName);
    }
    return query.findOne().getLong("c");
  }

  /** The aspect as stored, with the references reads drop. */
  private String storedAspect(Urn urn, String aspectName) {
    EntityAspect row = aspectDao.getAspect(opContextB, urn.toString(), aspectName, 0);
    assertNotNull(row, urn + " " + aspectName);
    return row.getMetadata();
  }

  private static QueryBuilder mentions(Urn urn) {
    return QueryBuilders.boolQuery()
        .should(QueryBuilders.termQuery("urn", urn.toString()))
        .should(QueryBuilders.termQuery(GraphQueryConstants.SOURCE_URN, urn.toString()))
        .should(QueryBuilders.termQuery(GraphQueryConstants.DESTINATION_URN, urn.toString()))
        .minimumShouldMatch(1);
  }

  private static QueryBuilder edges(Urn source, String relationship) {
    return QueryBuilders.boolQuery()
        .filter(QueryBuilders.termQuery(GraphQueryConstants.SOURCE_URN, source.toString()))
        .filter(QueryBuilders.termQuery(GraphQueryConstants.RELATIONSHIP_TYPE, relationship));
  }

  private static QueryBuilder systemMetadata(Urn urn, String aspectName) {
    return QueryBuilders.boolQuery()
        .filter(QueryBuilders.termQuery("urn", urn.toString()))
        .filter(QueryBuilders.termQuery("aspect", aspectName));
  }

  /** Documents matching the query in every index the test created. */
  private long count(QueryBuilder query) throws IOException {
    refresh();
    return search(query, 0).getHits().getTotalHits().value;
  }

  /** The source of the urn's document in the index. */
  private Map<String, Object> source(String index, Urn urn) throws IOException {
    refresh();
    SearchRequest request =
        new SearchRequest(index)
            .source(
                new SearchSourceBuilder()
                    .query(QueryBuilders.termQuery("urn", urn.toString()))
                    .size(2));
    SearchHit[] hits =
        searchClient.search(opContextA, request, RequestOptions.DEFAULT).getHits().getHits();
    assertEquals(hits.length, 1, index + " " + urn);
    return hits[0].getSourceAsMap();
  }

  private SearchResponse search(QueryBuilder query, int size) throws IOException {
    SearchRequest request =
        new SearchRequest(PREFIX + "_*")
            .indicesOptions(IndicesOptions.lenientExpandOpen())
            .source(new SearchSourceBuilder().query(query).size(size).trackTotalHits(true));
    return searchClient.search(opContextA, request, RequestOptions.DEFAULT);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> aspectsOf(Map<String, Object> source) {
    Object aspects = source.get(MappingConstants.ASPECTS_FIELD_NAME);
    return aspects instanceof Map ? (Map<String, Object>) aspects : Map.of();
  }

  private boolean indexExists(String index) throws IOException {
    return searchClient.indexExists(opContextA, new GetIndexRequest(index), RequestOptions.DEFAULT);
  }

  private void refresh() throws IOException {
    searchClient.performLowLevelRequest(
        opContextA, new Request("POST", "/" + PREFIX + "_*/_refresh"));
  }

  /**
   * Stands in for Kafka: the change logs of the three types the test indexes are applied to the
   * indices at once, so the stores hold what production writes. The cleanup's own records and lock
   * are entities of other types, which the test doesn't index.
   */
  private static final class InProcessChangeLogProducer extends EventProducer {

    private final AtomicReference<UpdateIndicesService> target = new AtomicReference<>();

    void deliverTo(@Nonnull UpdateIndicesService updateIndicesService) {
      target.set(updateIndicesService);
    }

    @Override
    public void flush() {}

    @Override
    public Future<?> produceMCL(
        @Nonnull OperationContext opContext,
        @Nonnull Urn urn,
        @Nullable AspectSpec aspectSpec,
        @Nonnull MetadataChangeLog metadataChangeLog) {
      if (INDEXED_TYPES.contains(urn.getEntityType())) {
        target.get().handleChangeEvents(opContext, List.of(metadataChangeLog));
      }
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public String getMetadataChangeLogTopicName(@Nonnull AspectSpec aspectSpec) {
      return "MetadataChangeLog_Versioned_v1";
    }

    @Override
    protected Future<?> doProduceMetadataChangeProposal(
        @Nonnull OperationContext opContext,
        @Nonnull Urn urn,
        @Nonnull MetadataChangeProposal metadataChangeProposal) {
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public String getMetadataChangeProposalTopicName() {
      return "MetadataChangeProposal_v1";
    }

    @Override
    public Future<?> produceFailedMetadataChangeProposalAsync(
        @Nonnull OperationContext opContext,
        @Nonnull MetadataChangeProposal mcp,
        @Nonnull Set<Throwable> throwables) {
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public Future<?> producePlatformEvent(
        @Nonnull OperationContext opContext,
        @Nonnull String name,
        @Nullable String key,
        @Nonnull PlatformEvent payload) {
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public String getPlatformEventTopicName() {
      return "PlatformEvent_v1";
    }
  }
}

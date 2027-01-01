package com.linkedin.metadata.search.opensearch;

import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static io.datahubproject.test.search.SearchTestUtils.TEST_GRAPH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SYSTEM_METADATA_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingMappingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingSettingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.syncAfterWrite;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.search.elasticsearch.SearchWriteAccess;
import com.linkedin.metadata.search.elasticsearch.index.DelegatingSettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchDocumentProjector;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeSearchTargets;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.search.config.SearchTestContainerConfiguration;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Deletes a retired entity type's search data against a real OpenSearch, written through the
 * production write paths, with a second tenant whose prefix starts with the first one's.
 */
@Import({OpenSearchSuite.class, SearchTestContainerConfiguration.class})
public class RetiredEntityTypeSearchOpenSearchTest extends AbstractTestNGSpringContextTests {

  private static final String PREFIX = "retiredtypes";
  private static final String OTHER_TENANT_PREFIX = "retiredtypes_corp";
  private static final String RETIRED = "dataJob";

  private static final Urn JOB_1 =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,flow_1,PROD),job_1)");
  private static final Urn JOB_2 =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,flow_1,PROD),job_2)");
  private static final Urn TABLE_1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_1,PROD)");
  private static final Urn TABLE_2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_2,PROD)");

  @Autowired private SearchClientShim<?> searchClient;
  @Autowired private ESBulkProcessor bulkProcessor;
  @Autowired private ESIndexBuilder esIndexBuilder;

  private EntityRegistry entityRegistry;
  private ElasticSearchConfiguration config;
  private ESIndexBuilder v3IndexBuilder;
  private ESWriteDAO writeDAO;
  private OperationContext opContext;
  private OperationContext otherTenant;
  private Tenant tenant;
  private Tenant other;
  private final ThrottledDeleteByQuery deleter =
      new ThrottledDeleteByQuery(
          new ThrottledDeleteByQuery.Settings(
              2, AbstractBulkByScrollRequest.AUTO_SLICES, 0f, 50, 60_000, 2),
          System::currentTimeMillis,
          Thread::sleep);

  /** One tenant's services, each built on the tenant's index convention as in production. */
  private record Tenant(
      IndexConvention convention,
      ElasticSearchGraphService graph,
      ElasticSearchSystemMetadataService systemMetadata,
      List<String> v3Indices) {}

  @BeforeClass
  public void setup() throws Exception {
    entityRegistry = TestOperationContexts.defaultEntityRegistry();
    config =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .entityIndex(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION)
            .build();
    v3IndexBuilder =
        new ESIndexBuilder(
            searchClient,
            config,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            searchClient);
    writeDAO =
        new ESWriteDAO(config, searchClient, bulkProcessor, SearchWriteAccess.fixed(bulkProcessor));

    opContext = context(PREFIX);
    otherTenant = context(OTHER_TENANT_PREFIX);
    tenant = tenant(opContext);
    other = tenant(otherTenant);

    // Documents of the retired type, and of a type that stays, in the same shared indices.
    writeV3Document(opContext, JOB_1);
    writeV3Document(opContext, JOB_2);
    writeV3Document(opContext, TABLE_1);
    writeV3Document(otherTenant, JOB_1);

    tenant.graph().addEdge(opContext, edge(JOB_1, TABLE_1, "Consumes"));
    tenant.graph().addEdge(opContext, edge(TABLE_2, JOB_2, "DownstreamOf"));
    tenant.graph().addEdge(opContext, edge(TABLE_2, TABLE_1, "DownstreamOf"));
    other.graph().addEdge(otherTenant, edge(JOB_1, TABLE_1, "Consumes"));

    SystemMetadata metadata = new SystemMetadata().setRunId("run-1").setLastObserved(1L);
    tenant.systemMetadata().insert(opContext, metadata, JOB_1.toString(), "dataJobInfo");
    tenant.systemMetadata().insert(opContext, metadata, JOB_2.toString(), "dataJobKey");
    tenant.systemMetadata().insert(opContext, metadata, TABLE_1.toString(), "datasetKey");
    // A type whose name starts with the retired one's.
    tenant.systemMetadata().insert(opContext, metadata, "urn:li:dataJobRun:abc", "key");
    other.systemMetadata().insert(otherTenant, metadata, JOB_1.toString(), "dataJobInfo");
    syncAfterWrite(bulkProcessor);
  }

  @AfterClass(alwaysRun = true)
  public void cleanup() throws IOException {
    GetIndexRequest request =
        new GetIndexRequest(PREFIX + "_*")
            .indicesOptions(IndicesOptions.fromOptions(true, true, true, true));
    for (String index :
        searchClient.getIndex(opContext, request, RequestOptions.DEFAULT).getIndices()) {
      searchClient.deleteIndex(opContext, new DeleteIndexRequest(index), RequestOptions.DEFAULT);
    }
  }

  @Test
  public void testTheV3DocumentHoldsTheRegistrysName() throws IOException {
    String index = v3Index(opContext, RETIRED);
    Map<String, Object> source =
        searchClient
            .getDocument(opContext, new GetRequest(index, JOB_1.toString()), RequestOptions.DEFAULT)
            .getSourceAsMap();

    assertEquals(source.get("_entityType"), RETIRED);
  }

  @Test(dependsOnMethods = "testTheV3DocumentHoldsTheRegistrysName")
  public void testDeletesOnlyTheRetiredTypesDocumentsOfThisTenant() throws Exception {
    DeleteByQueryTarget documents = RetiredEntityTypeSearchTargets.v3Documents(opContext, RETIRED);
    DeleteByQueryTarget edges = RetiredEntityTypeSearchTargets.graphEdges(opContext, RETIRED);
    DeleteByQueryTarget systemMetadata =
        RetiredEntityTypeSearchTargets.systemMetadata(opContext, RETIRED);

    assertEquals(Set.copyOf(documents.indices()), Set.copyOf(tenant.v3Indices()));
    assertTrue(
        documents.indices().stream().noneMatch(index -> index.startsWith(OTHER_TENANT_PREFIX)));
    assertEquals(deleter.count(opContext, documents), 2);
    // The match ignores case, as entity names are unique ignoring case.
    assertEquals(
        deleter.count(opContext, RetiredEntityTypeSearchTargets.v3Documents(opContext, "DATAJOB")),
        2);
    assertEquals(deleter.count(opContext, edges), 2);
    assertEquals(deleter.count(opContext, systemMetadata), 2);
    long otherTenantDocuments = otherTenantCounts();

    AtomicInteger renewals = new AtomicInteger();
    ThrottledDeleteByQuery.Outcome deletedDocuments =
        deleter.run(opContext, documents, ByQueryChange.DELETE, renewals::incrementAndGet);
    ThrottledDeleteByQuery.Outcome deletedEdges =
        deleter.run(opContext, edges, ByQueryChange.DELETE, renewals::incrementAndGet);
    ThrottledDeleteByQuery.Outcome deletedSystemMetadata =
        deleter.run(opContext, systemMetadata, ByQueryChange.DELETE, renewals::incrementAndGet);

    // The task's own counter reports what it deleted.
    assertEquals(deletedDocuments, new ThrottledDeleteByQuery.Outcome(2, 0, 1));
    assertEquals(deletedEdges, new ThrottledDeleteByQuery.Outcome(2, 0, 1));
    assertEquals(deletedSystemMetadata, new ThrottledDeleteByQuery.Outcome(2, 0, 1));

    // Other types' data stays.
    assertEquals(countAll(opContext, documents), 1);
    assertEquals(countAll(opContext, edges), 1);
    assertEquals(countAll(opContext, systemMetadata), 2);
    // The other tenant keeps everything, its retired-type data included.
    assertEquals(otherTenantCounts(), otherTenantDocuments);

    // A second run finds nothing and deletes nothing.
    assertEquals(deleter.count(opContext, documents), 0);
    assertEquals(
        deleter.run(opContext, edges, ByQueryChange.DELETE, () -> {}),
        new ThrottledDeleteByQuery.Outcome(0, 0, 1));
  }

  @Test
  public void testDropsOnlyTheTypesOwnIndices() throws IOException {
    createIndex("retiredtypes_fooindex_v2_1712345678901", "retiredtypes_fooindex_v2");
    createIndex("retiredtypes_fooindex_v2_2_5_0_1712345678902", null);
    createIndex("retiredtypes_fooindex_v2_semantic", null);
    createIndex("retiredtypes_fooindex_v2_semantic_1712345678903", null);
    createIndex("retiredtypes_foo_foostatsaspect_v1", null);
    createIndex("retiredtypes_foo_foostatsaspect_v1_1712345678904", null);
    // Another type whose name starts with this one's.
    createIndex("retiredtypes_foobarindex_v2", null);
    createIndex("retiredtypes_foobar_xaspect_v1", null);
    // Other tenants: one whose prefix starts with this one's, one whose prefix ends in the type.
    createIndex("retiredtypes_corp_fooindex_v2", null);
    createIndex("retiredtypes_foo_dataset_datasetprofileaspect_v1", null);
    RetiredEntityTypeIndices indices = new RetiredEntityTypeIndices();

    RetiredEntityTypeIndices.Found found = indices.find(opContext, "foo");

    List<String> own =
        List.of(
            "retiredtypes_foo_foostatsaspect_v1",
            "retiredtypes_foo_foostatsaspect_v1_1712345678904",
            "retiredtypes_fooindex_v2_1712345678901",
            "retiredtypes_fooindex_v2_2_5_0_1712345678902",
            "retiredtypes_fooindex_v2_semantic",
            "retiredtypes_fooindex_v2_semantic_1712345678903");
    assertEquals(
        found.indices().stream().map(RetiredEntityTypeIndices.OwnIndex::name).toList(), own);
    assertEquals(found.ignored(), List.of("retiredtypes_foo_dataset_datasetprofileaspect_v1"));

    RetiredEntityTypeIndices.Dropped dropped = indices.drop(opContext, found.indices());

    assertEquals(dropped.dropped(), own);
    assertTrue(dropped.failed().isEmpty());
    for (String index : own) {
      assertFalse(exists(index), index);
    }
    for (String index :
        List.of(
            "retiredtypes_foobarindex_v2",
            "retiredtypes_foobar_xaspect_v1",
            "retiredtypes_corp_fooindex_v2",
            "retiredtypes_foo_dataset_datasetprofileaspect_v1")) {
      assertTrue(exists(index), index);
    }
    // A second run finds nothing of the type, and dropping an index that's gone is fine.
    assertTrue(indices.find(opContext, "foo").indices().isEmpty());
    assertEquals(
        indices
            .drop(
                opContext,
                List.of(
                    new RetiredEntityTypeIndices.OwnIndex(
                        RetiredEntityTypeIndices.Family.ENTITY, own.get(2))))
            .dropped(),
        List.of(own.get(2)));
  }

  private OperationContext context(String prefix) {
    IndexConvention convention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver(prefix),
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION);
    return TestOperationContexts.withFixedSearchClient(
        TestOperationContexts.systemContextNoSearchAuthorization(
            entityRegistry, SearchContext.EMPTY.toBuilder().indexConvention(convention).build()),
        searchClient);
  }

  private Tenant tenant(OperationContext context) throws IOException {
    IndexConvention convention = context.getSearchContext().getIndexConvention();
    ElasticSearchGraphService graph =
        new ElasticSearchGraphService(
            new LineageRegistry(entityRegistry),
            bulkProcessor,
            convention,
            new ESGraphWriteDAO(convention, bulkProcessor, 1, config.getSearch().getGraph()),
            new ESGraphQueryDAO(searchClient, TEST_GRAPH_SERVICE_CONFIG, config, null),
            esIndexBuilder,
            "MD5");
    graph.reindexAll(context, Set.of());
    ElasticSearchSystemMetadataService systemMetadata =
        new ElasticSearchSystemMetadataService(
            bulkProcessor,
            convention,
            new ESSystemMetadataDAO(
                searchClient, convention, bulkProcessor, 1, TEST_SYSTEM_METADATA_SERVICE_CONFIG),
            esIndexBuilder,
            "MD5",
            TEST_SYSTEM_METADATA_SERVICE_CONFIG);
    systemMetadata.reindexAll(context, Set.of());
    return new Tenant(convention, graph, systemMetadata, buildV3Indices(context));
  }

  /** Builds, with the real mappings, the V3 indices that hold the retired type and dataset. */
  private List<String> buildV3Indices(OperationContext context) throws IOException {
    MappingsBuilder mappingsBuilder =
        createDelegatingMappingsBuilder(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, searchClient);
    Map<String, Map<String, Object>> mappings =
        mappingsBuilder.getIndexMappings(context).stream()
            .collect(
                Collectors.toMap(
                    MappingsBuilder.IndexMapping::getIndexName,
                    MappingsBuilder.IndexMapping::getMappings,
                    (first, second) -> first));
    DelegatingSettingsBuilder settingsBuilder =
        createDelegatingSettingsBuilder(
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION,
            config.getIndex(),
            context.getSearchContext().getIndexConvention());
    Set<String> indices = new LinkedHashSet<>();
    for (String entityType : List.of(RETIRED, "dataset")) {
      indices.add(v3Index(context, entityType));
    }
    for (String index : indices) {
      v3IndexBuilder.buildIndex(
          context,
          v3IndexBuilder.buildReindexState(
              context,
              index,
              mappings.get(index),
              settingsBuilder.getSettings(config.getIndex(), index)));
    }
    return new ArrayList<>(indices);
  }

  private String v3Index(OperationContext context, String entityType) {
    return context
        .getSearchContext()
        .getIndexConvention()
        .getEntityIndexNameV3(context, searchGroup(entityType));
  }

  private String searchGroup(String entityType) {
    return V3IndexKeys.resolve(entityRegistry.getEntitySpec(entityType));
  }

  private void writeV3Document(OperationContext context, Urn urn) {
    EntitySpec spec = entityRegistry.getEntitySpec(urn.getEntityType());
    V3SearchDocumentProjector projector =
        new V3SearchDocumentProjector(
            new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH));
    writeDAO.upsertDocumentBySearchGroup(
        context,
        searchGroup(urn.getEntityType()),
        projector.newEntityDocument(urn, spec).toString(),
        urn.toString());
  }

  private static Edge edge(Urn source, Urn destination, String relationship) {
    return new Edge(source, destination, relationship, null, null, null, null, null);
  }

  /** Every document in the target's indices, whatever the type. */
  private long countAll(OperationContext context, DeleteByQueryTarget target) {
    return deleter.count(
        context,
        new DeleteByQueryTarget(
            target.component(),
            target.indices(),
            org.opensearch.index.query.QueryBuilders.matchAllQuery()));
  }

  private long otherTenantCounts() {
    return deleter.count(
            otherTenant, RetiredEntityTypeSearchTargets.v3Documents(otherTenant, RETIRED))
        + deleter.count(
            otherTenant, RetiredEntityTypeSearchTargets.graphEdges(otherTenant, RETIRED))
        + deleter.count(
            otherTenant, RetiredEntityTypeSearchTargets.systemMetadata(otherTenant, RETIRED));
  }

  private void createIndex(String name, String alias) throws IOException {
    CreateIndexRequest request = new CreateIndexRequest(name);
    if (alias != null) {
      request.alias(new Alias(alias));
    }
    searchClient.createIndex(opContext, request, RequestOptions.DEFAULT);
  }

  private boolean exists(String index) throws IOException {
    return searchClient.indexExists(opContext, new GetIndexRequest(index), RequestOptions.DEFAULT);
  }
}

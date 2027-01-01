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
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.Deprecation;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.urn.CorpuserUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.EditableDatasetProperties;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.graph.elastic.utils.GraphQueryConstants;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.search.elasticsearch.SearchWriteAccess;
import com.linkedin.metadata.search.elasticsearch.index.DelegatingSettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchDocumentProjector;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryJob;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredAspectSearchTargets;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Removes a retired aspect's search data against a real OpenSearch, written through the production
 * write paths: its fields in the type's Search V2 and V3 documents and their rollback copies, its
 * graph edges, its system metadata and its timeseries index. {@code globalTags} on {@code dataset}
 * stands in for the retired aspect; {@code chart} keeps the same aspect, and {@code
 * datasetProperties} is another aspect of the type that stays.
 */
@Import({OpenSearchSuite.class, SearchTestContainerConfiguration.class})
public class RetiredAspectSearchOpenSearchTest extends AbstractTestNGSpringContextTests {

  private static final String PREFIX = "retiredaspects";
  private static final String TYPE = "dataset";
  private static final String ASPECT = "globalTags";

  /**
   * The aspect's search fields, as the registry's tombstone generator lists them for {@code
   * dataset.globalTags}; no other aspect of the type declares them.
   */
  private static final List<String> OWN_FIELDS =
      List.of(
          "hasTags",
          "tagAttributionActors",
          "tagAttributionDates",
          "tagAttributionSources",
          "tags");

  private static final String COPY = "_1712345678901";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final Urn TABLE_1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_1,PROD)");
  private static final Urn TABLE_2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_2,PROD)");
  private static final Urn CHART = UrnUtils.getUrn("urn:li:chart:(looker,orders)");
  private static final Urn JOB =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,flow_1,PROD),job_1)");
  private static final Urn TABLE_3 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_3,PROD)");
  private static final Urn TABLE_4 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_4,PROD)");
  private static final Urn CHART_2 = UrnUtils.getUrn("urn:li:chart:(looker,revenue)");
  private static final Urn TAG_1 = UrnUtils.getUrn("urn:li:tag:t1");
  private static final Urn TAG_2 = UrnUtils.getUrn("urn:li:tag:t2");
  private static final Urn TAG_3 = UrnUtils.getUrn("urn:li:tag:t3");

  private static final Edge OWN_COLUMN_LINEAGE =
      edge(field(TABLE_3, "a"), field(TABLE_4, "a"), "DownstreamOf", TABLE_3);
  private static final Edge OTHER_COLUMNS_LINEAGE =
      edge(field(TABLE_1, "b"), field(TABLE_2, "b"), "DownstreamOf", TABLE_3);
  private static final Edge JOB_COLUMN_LINEAGE =
      edge(field(TABLE_4, "c"), field(TABLE_3, "c"), "DownstreamOf", JOB);
  private static final Edge CHART_COLUMN_EDGE =
      edge(field(CHART_2, "amount"), field(TABLE_4, "a"), "DownstreamOf", null);

  @Autowired private SearchClientShim<?> searchClient;
  @Autowired private ESBulkProcessor bulkProcessor;
  @Autowired private ESIndexBuilder esIndexBuilder;

  private EntityRegistry entityRegistry;
  private ElasticSearchConfiguration config;
  private ESIndexBuilder entityIndexBuilder;
  private ESWriteDAO writeDAO;
  private OperationContext opContext;
  private IndexConvention convention;
  private final SearchDocumentTransformer transformer =
      new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
  private final V3SearchDocumentProjector projector = new V3SearchDocumentProjector(transformer);
  private final ThrottledDeleteByQuery runner =
      new ThrottledDeleteByQuery(
          new ThrottledDeleteByQuery.Settings(
              2, AbstractBulkByScrollRequest.AUTO_SLICES, 0f, 50, 60_000, 2),
          System::currentTimeMillis,
          Thread::sleep);

  private String v2Index;
  private String v3Index;
  private String chartV2Index;
  private String chartV3Index;

  @BeforeClass
  public void setup() throws Exception {
    entityRegistry = TestOperationContexts.defaultEntityRegistry();
    config =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .entityIndex(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION)
            .build();
    entityIndexBuilder =
        new ESIndexBuilder(
            searchClient,
            config,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            searchClient);
    writeDAO =
        new ESWriteDAO(config, searchClient, bulkProcessor, SearchWriteAccess.fixed(bulkProcessor));
    convention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver(PREFIX),
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION);
    opContext =
        TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization(
                entityRegistry,
                SearchContext.EMPTY.toBuilder().indexConvention(convention).build()),
            searchClient);

    v2Index = convention.getEntityIndexName(opContext, TYPE);
    v3Index = convention.getEntityIndexNameV3(opContext, searchGroup(TYPE));
    chartV2Index = convention.getEntityIndexName(opContext, "chart");
    chartV3Index = convention.getEntityIndexNameV3(opContext, searchGroup("chart"));
    buildEntityIndices();

    // The dataset documents hold the retired aspect and one that stays; the chart's the same
    // aspect, which stays. The rollback copies hold what the indices held when they were copied.
    for (Urn urn : List.of(TABLE_1, TABLE_2, CHART)) {
      writeDocuments(urn, aspects(urn, true));
    }
    writeDAO.upsertDocumentByIndexName(
        opContext, v2Index + COPY, v2Document(TABLE_1, aspects(TABLE_1, true)), docId(TABLE_1));
    writeDAO.upsertDocumentByIndexName(
        opContext,
        v3Index + COPY,
        v3Document(TABLE_1, aspects(TABLE_1, true)).toString(),
        TABLE_1.toString());

    ElasticSearchGraphService graph =
        new ElasticSearchGraphService(
            new LineageRegistry(entityRegistry),
            bulkProcessor,
            convention,
            new ESGraphWriteDAO(convention, bulkProcessor, 1, config.getSearch().getGraph()),
            new ESGraphQueryDAO(searchClient, TEST_GRAPH_SERVICE_CONFIG, config, null),
            esIndexBuilder,
            "MD5");
    graph.reindexAll(opContext, Set.of());
    graph.addEdge(opContext, edge(TABLE_1, TAG_1, "TaggedWith", null));
    graph.addEdge(opContext, edge(TABLE_1, TAG_2, "TaggedWith", TABLE_1));
    // Owned by another entity, such as an edge another entity's aspect writes.
    graph.addEdge(opContext, edge(TABLE_1, TAG_3, "TaggedWith", JOB));
    graph.addEdge(opContext, edge(CHART, TAG_1, "TaggedWith", null));
    graph.addEdge(opContext, edge(TABLE_1, TABLE_2, "DownstreamOf", null));
    // What upstreamLineage writes on TABLE_3: table lineage, and column lineage it owns, between
    // its own columns and between two other tables' columns. A job's column lineage stays.
    graph.addEdge(opContext, edge(TABLE_3, TABLE_4, "DownstreamOf", null));
    graph.addEdge(opContext, OWN_COLUMN_LINEAGE);
    graph.addEdge(opContext, OTHER_COLUMNS_LINEAGE);
    graph.addEdge(opContext, JOB_COLUMN_LINEAGE);
    // What a chart's inputFields writes: column edges from its columns, owned by no one. The tags
    // of the chart's column entity and another chart's column edges stay.
    graph.addEdge(opContext, CHART_COLUMN_EDGE);
    graph.addEdge(opContext, edge(field(CHART_2, "amount"), TAG_1, "TaggedWith", null));
    graph.addEdge(
        opContext, edge(field(CHART, "amount"), field(TABLE_4, "a"), "DownstreamOf", null));

    ElasticSearchSystemMetadataService systemMetadata =
        new ElasticSearchSystemMetadataService(
            bulkProcessor,
            convention,
            new ESSystemMetadataDAO(
                searchClient, convention, bulkProcessor, 1, TEST_SYSTEM_METADATA_SERVICE_CONFIG),
            esIndexBuilder,
            "MD5",
            TEST_SYSTEM_METADATA_SERVICE_CONFIG);
    systemMetadata.reindexAll(opContext, Set.of());
    SystemMetadata metadata = new SystemMetadata().setRunId("run-1").setLastObserved(1L);
    systemMetadata.insert(opContext, metadata, TABLE_1.toString(), ASPECT);
    systemMetadata.insert(opContext, metadata, TABLE_2.toString(), ASPECT);
    systemMetadata.insert(opContext, metadata, TABLE_1.toString(), "datasetProperties");
    systemMetadata.insert(opContext, metadata, CHART.toString(), ASPECT);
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
  public void testCountingChangesNothing() throws IOException {
    List<ByQueryJob> jobs = searchFieldJobs();

    assertEquals(
        jobs.stream().map(job -> job.target().component()).toList(),
        List.of(SearchComponent.SEARCH_V2, SearchComponent.SEMANTIC, SearchComponent.SEARCH_V3));
    // The index, or the backing index behind its name, and the rollback copy.
    assertEquals(jobs.get(0).target().indices().size(), 2);
    assertTrue(jobs.get(0).target().indices().contains(v2Index + COPY));
    // The test builds no semantic index, so that job has nothing to search.
    assertTrue(jobs.get(1).target().indices().isEmpty());
    assertTrue(jobs.get(2).target().indices().containsAll(List.of(v3Index, v3Index + COPY)));
    // Each index holds both tables; each copy holds one; the chart isn't the type.
    assertEquals(runner.count(opContext, jobs.get(0).target()), 3);
    assertEquals(runner.count(opContext, jobs.get(2).target()), 3);

    assertTrue(source(v2Index, docId(TABLE_1)).containsKey("tags"));
    assertTrue(aspectsOf(source(v3Index, TABLE_1.toString())).containsKey(ASPECT));
  }

  @Test(dependsOnMethods = "testCountingChangesNothing")
  public void testClearsTheAspectsFieldsInEveryIndexAndCopyAndNothingElse() throws IOException {
    for (ByQueryJob job : searchFieldJobs()) {
      ThrottledDeleteByQuery.Outcome outcome =
          runner.run(opContext, job.target(), job.change(), () -> {});
      assertEquals(outcome.remaining(), 0, job.target().indices().toString());
    }

    // What's left is what the type's other aspects wrote, in the indices and their copies.
    Map<String, Object> v2Expected = asMap(v2Document(TABLE_1, aspects(TABLE_1, false)));
    assertSource(v2Index, docId(TABLE_1), v2Expected);
    assertSource(v2Index + COPY, docId(TABLE_1), v2Expected);
    Map<String, Object> v3Expected = asMap(v3Document(TABLE_1, aspects(TABLE_1, false)).toString());
    assertSource(v3Index, TABLE_1.toString(), v3Expected);
    assertSource(v3Index + COPY, TABLE_1.toString(), v3Expected);
    assertEquals(
        source(v2Index, docId(TABLE_2)), asMap(v2Document(TABLE_2, aspects(TABLE_2, false))));

    // The same aspect on another type stays.
    assertEquals(
        source(chartV2Index, docId(CHART)), asMap(v2Document(CHART, aspects(CHART, true))));
    Map<String, Object> chart = source(chartV3Index, CHART.toString());
    assertTrue(aspectsOf(chart).containsKey(ASPECT), chart.toString());
    assertTrue(chart.containsKey("tags"), chart.toString());

    // A second run finds nothing to change.
    for (ByQueryJob job : searchFieldJobs()) {
      assertEquals(runner.count(opContext, job.target()), 0, job.target().indices().toString());
    }
  }

  @Test(dependsOnMethods = "testClearsTheAspectsFieldsInEveryIndexAndCopyAndNothingElse")
  public void testLeavesAFieldAnotherAspectStillWrites() throws Exception {
    Urn table = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.shared,PROD)");
    writeDocuments(table, aspects(table, true));
    syncAfterWrite(bulkProcessor);

    // As if datasetProperties also declared hasTags: only tags goes.
    List<ByQueryJob> jobs =
        RetiredAspectSearchTargets.searchFields(opContext, TYPE, ASPECT, List.of("tags"));
    for (ByQueryJob job : jobs) {
      runner.run(opContext, job.target(), job.change(), () -> {});
    }

    Map<String, Object> v2 = source(v2Index, docId(table));
    assertFalse(v2.containsKey("tags"), v2.toString());
    assertTrue(v2.containsKey("hasTags"), v2.toString());
    Map<String, Object> v3 = source(v3Index, table.toString());
    assertFalse(aspectsOf(v3).containsKey(ASPECT), v3.toString());
    assertFalse(v3.containsKey("tags"), v3.toString());
    assertTrue(v3.containsKey("hasTags"), v3.toString());
  }

  @Test(dependsOnMethods = "testLeavesAFieldAnotherAspectStillWrites")
  public void testFindsV3DocumentsByTheAspectNotByALabelAnotherAspectFills() throws Exception {
    // datasetProperties' name is the V3 name label, which an edited name also fills through
    // copy_to: the label stays once datasetProperties goes. Its fields are projected to the root,
    // so the document is found through customProperties, a root no other aspect fills.
    Urn table = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.edited_name,PROD)");
    Map<String, RecordTemplate> aspects = new LinkedHashMap<>();
    aspects.put(
        "datasetProperties",
        new DatasetProperties()
            .setName(table.getId())
            .setCustomProperties(new StringMap(Map.of("team", "core"))));
    aspects.put("editableDatasetProperties", new EditableDatasetProperties().setName("Edited"));
    writeDocuments(table, aspects);
    syncAfterWrite(bulkProcessor);
    List<ByQueryJob> jobs =
        RetiredAspectSearchTargets.searchFields(
            opContext, TYPE, "datasetProperties", List.of("customProperties", "name"));
    assertEquals(runner.count(opContext, jobs.get(2).target()), 1);

    for (ByQueryJob job : jobs) {
      ThrottledDeleteByQuery.Outcome outcome =
          runner.run(opContext, job.target(), job.change(), () -> {});
      assertEquals(outcome.remaining(), 0, job.target().indices().toString());
    }

    assertEquals(runner.count(opContext, jobs.get(2).target()), 0);
    Map<String, Object> source = source(v3Index, table.toString());
    assertFalse(aspectsOf(source).containsKey("datasetProperties"), source.toString());
    assertTrue(aspectsOf(source).containsKey("editableDatasetProperties"), source.toString());
    // The label still matches, through the edited name.
    assertEquals(
        runner.count(
            opContext,
            new DeleteByQueryTarget(
                SearchComponent.SEARCH_V3,
                jobs.get(2).target().indices(),
                QueryBuilders.boolQuery()
                    .filter(QueryBuilders.idsQuery().addIds(table.toString()))
                    .filter(QueryBuilders.existsQuery("name")))),
        1);
  }

  @Test(dependsOnMethods = "testFindsV3DocumentsByTheAspectNotByALabelAnotherAspectFills")
  public void testFindsAnAspectWithNoIndexedFieldThroughARootOnlyItFills() throws Exception {
    // deprecation's note is projected to the root, so _aspects.deprecation keeps no indexed field.
    Urn table = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.deprecated,PROD)");
    Map<String, RecordTemplate> aspects = aspects(table, false);
    aspects.put(
        "deprecation",
        new Deprecation()
            .setDeprecated(true)
            .setNote("Use another table")
            .setActor(new CorpuserUrn("someone")));
    writeDocuments(table, aspects);
    syncAfterWrite(bulkProcessor);
    List<ByQueryJob> jobs =
        RetiredAspectSearchTargets.searchFields(opContext, TYPE, "deprecation", List.of("note"));
    DeleteByQueryTarget v3 = jobs.get(2).target();
    assertEquals(
        runner.count(
            opContext,
            new DeleteByQueryTarget(
                SearchComponent.SEARCH_V3,
                v3.indices(),
                QueryBuilders.existsQuery("_aspects.deprecation"))),
        0);
    assertEquals(runner.count(opContext, v3), 1);

    ThrottledDeleteByQuery.Outcome outcome =
        runner.run(opContext, v3, jobs.get(2).change(), () -> {});

    assertEquals(outcome.remaining(), 0);
    Map<String, Object> source = source(v3Index, table.toString());
    assertFalse(aspectsOf(source).containsKey("deprecation"), source.toString());
    assertFalse(source.containsKey("note"), source.toString());
    assertTrue(aspectsOf(source).containsKey("datasetProperties"), source.toString());
  }

  @Test
  public void testDeletesTheEdgesTheAspectWroteAndNoOthers() {
    DeleteByQueryTarget edges = edges();
    long before = countAll(edges);
    assertEquals(runner.count(opContext, edges), 2);
    assertEquals(countAll(edges), before);

    ThrottledDeleteByQuery.Outcome outcome =
        runner.run(opContext, edges, ByQueryChange.DELETE, () -> {});

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(2, 0, 1));
    assertEquals(countAll(edges), before - 2);
    // The edge another entity owns, the chart's and the type's other relationship stay.
    assertEquals(countEdges(TABLE_1, "TaggedWith"), 1);
    assertEquals(countEdges(CHART, "TaggedWith"), 1);
    assertEquals(countEdges(TABLE_1, "DownstreamOf"), 1);
    // With no relationships of its own, the aspect has no edges to delete.
    assertTrue(
        RetiredAspectSearchTargets.graphEdges(opContext, TYPE, ASPECT, List.of())
            .indices()
            .isEmpty());
  }

  // After the TaggedWith test, which keeps TABLE_1's table lineage as another aspect's edge.
  @Test(dependsOnMethods = "testDeletesTheEdgesTheAspectWroteAndNoOthers")
  public void testDeletesTheColumnLineageTheAspectOwnsInTheIndexAndItsCopy() throws Exception {
    // A swap-back copy of the graph index still holds the edge.
    String graphCopy = graphIndex() + COPY;
    createIndexLike(graphIndex(), graphCopy);
    String copiedId = OTHER_COLUMNS_LINEAGE.toDocId("MD5");
    // The bulk writer only writes to known index names, so the copy is written directly.
    searchClient.indexDocument(
        opContext,
        new IndexRequest(graphCopy)
            .id(copiedId)
            .source(source(graphIndex(), copiedId))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE),
        RequestOptions.DEFAULT);
    DeleteByQueryTarget lineage =
        RetiredAspectSearchTargets.graphEdges(
            opContext, TYPE, "upstreamLineage", List.of("DownstreamOf"));
    assertTrue(lineage.indices().contains(graphCopy), lineage.indices().toString());

    ThrottledDeleteByQuery.Outcome outcome =
        runner.run(opContext, lineage, ByQueryChange.DELETE, () -> {});

    assertEquals(outcome.remaining(), 0);
    assertEquals(countEdges(TABLE_3, "DownstreamOf"), 0);
    assertFalse(edgeExists(graphIndex(), OWN_COLUMN_LINEAGE));
    assertFalse(edgeExists(graphIndex(), OTHER_COLUMNS_LINEAGE));
    assertFalse(edgeExists(graphCopy, OTHER_COLUMNS_LINEAGE));
    // Another type's column lineage stays, and so do the type's edges of other relationships.
    assertTrue(edgeExists(graphIndex(), JOB_COLUMN_LINEAGE));
    assertEquals(countEdges(TABLE_1, "TaggedWith"), 1);
  }

  @Test
  public void testDeletesTheColumnEdgesInputFieldsWroteAndNoOthers() throws IOException {
    DeleteByQueryTarget columnEdges =
        RetiredAspectSearchTargets.graphEdges(
            opContext, "chart", Constants.INPUT_FIELDS_ASPECT_NAME, List.of("consumesField"));
    assertEquals(runner.count(opContext, columnEdges), 2);

    runner.run(opContext, columnEdges, ByQueryChange.DELETE, () -> {});

    assertFalse(edgeExists(graphIndex(), CHART_COLUMN_EDGE));
    assertEquals(countEdges(field(CHART, "amount"), "DownstreamOf"), 0);
    // The tags of the chart's column entity aren't the aspect's.
    assertEquals(countEdges(field(CHART_2, "amount"), "TaggedWith"), 1);
    // Another aspect of the type writes no such edges.
    assertEquals(
        runner.count(
            opContext,
            RetiredAspectSearchTargets.graphEdges(
                opContext, "chart", "chartInfo", List.of("DownstreamOf"))),
        0);
  }

  @Test
  public void testDeletesTheAspectsSystemMetadataAndNoOthers() {
    DeleteByQueryTarget systemMetadata = systemMetadata();
    assertEquals(runner.count(opContext, systemMetadata), 2);
    assertEquals(countAll(systemMetadata), 4);

    ThrottledDeleteByQuery.Outcome outcome =
        runner.run(opContext, systemMetadata, ByQueryChange.DELETE, () -> {});

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(2, 0, 1));
    // The type's other aspect and the chart's same aspect stay.
    assertEquals(countAll(systemMetadata), 2);
    assertEquals(
        runner.count(
            opContext, RetiredAspectSearchTargets.systemMetadata(opContext, "chart", ASPECT)),
        1);
  }

  @Test
  public void testDropsTheAspectsTimeseriesIndexWithItsCopiesAndNoOthers() throws IOException {
    String timeseries = convention.getTimeseriesAspectIndexName(opContext, TYPE, "datasetProfile");
    // After a reindex the name is an alias of a backing index; a rollback keeps another copy.
    createIndex(timeseries + "_1712345678900", timeseries);
    createIndex(timeseries + COPY, null);
    // The same aspect on another type, and a name that only starts like the index.
    String chartTimeseries =
        convention.getTimeseriesAspectIndexName(opContext, "chart", "datasetProfile");
    createIndex(chartTimeseries, null);
    createIndex(timeseries + "_old", null);
    RetiredEntityTypeIndices indices = new RetiredEntityTypeIndices();

    RetiredEntityTypeIndices.Found found =
        indices.findTimeseries(opContext, TYPE, "datasetProfile");

    List<String> own = List.of(timeseries + "_1712345678900", timeseries + COPY);
    assertEquals(
        found.indices().stream().map(RetiredEntityTypeIndices.OwnIndex::name).toList(), own);
    assertTrue(
        found.indices().stream()
            .allMatch(index -> index.family() == RetiredEntityTypeIndices.Family.TIMESERIES));
    assertEquals(found.ignored(), List.of(timeseries + "_old"));

    RetiredEntityTypeIndices.Dropped dropped = indices.drop(opContext, found.indices());

    assertEquals(dropped.dropped(), own);
    for (String index : own) {
      assertFalse(exists(index), index);
    }
    assertTrue(exists(chartTimeseries));
    assertTrue(exists(timeseries + "_old"));
    assertTrue(indices.findTimeseries(opContext, TYPE, "datasetProfile").indices().isEmpty());
  }

  private List<ByQueryJob> searchFieldJobs() {
    return RetiredAspectSearchTargets.searchFields(opContext, TYPE, ASPECT, OWN_FIELDS);
  }

  private DeleteByQueryTarget edges() {
    return RetiredAspectSearchTargets.graphEdges(opContext, TYPE, ASPECT, List.of("TaggedWith"));
  }

  private DeleteByQueryTarget systemMetadata() {
    return RetiredAspectSearchTargets.systemMetadata(opContext, TYPE, ASPECT);
  }

  /** Builds, with the real mappings, the dataset's and the chart's indices and the copies. */
  private void buildEntityIndices() throws IOException {
    MappingsBuilder mappingsBuilder =
        createDelegatingMappingsBuilder(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, searchClient);
    Map<String, Map<String, Object>> mappings =
        mappingsBuilder.getIndexMappings(opContext).stream()
            .collect(
                Collectors.toMap(
                    MappingsBuilder.IndexMapping::getIndexName,
                    MappingsBuilder.IndexMapping::getMappings,
                    (first, second) -> first));
    DelegatingSettingsBuilder settingsBuilder =
        createDelegatingSettingsBuilder(
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, config.getIndex(), convention);
    Map<String, ReindexConfig> states = new LinkedHashMap<>();
    for (String index : List.of(v2Index, v3Index, chartV2Index, chartV3Index)) {
      assertNotNull(mappings.get(index), index);
      states.putIfAbsent(
          index,
          entityIndexBuilder.buildReindexState(
              opContext,
              index,
              mappings.get(index),
              settingsBuilder.getSettings(config.getIndex(), index)));
    }
    for (ReindexConfig state : states.values()) {
      entityIndexBuilder.buildIndex(opContext, state);
    }
    entityIndexBuilder.createIndex(opContext, v2Index + COPY, states.get(v2Index));
    entityIndexBuilder.createIndex(opContext, v3Index + COPY, states.get(v3Index));
  }

  private void writeDocuments(Urn urn, Map<String, RecordTemplate> aspects) {
    writeDAO.upsertDocument(opContext, urn.getEntityType(), v2Document(urn, aspects), docId(urn));
    writeDAO.upsertDocumentBySearchGroup(
        opContext,
        searchGroup(urn.getEntityType()),
        v3Document(urn, aspects).toString(),
        urn.toString());
  }

  /** The aspects the entity holds: its tags, if {@code withTags}, and a dataset's properties. */
  private static Map<String, RecordTemplate> aspects(Urn urn, boolean withTags) {
    Map<String, RecordTemplate> aspects = new LinkedHashMap<>();
    if (urn.getEntityType().equals(TYPE)) {
      aspects.put("datasetProperties", new DatasetProperties().setName(urn.getId()));
    }
    if (withTags) {
      aspects.put(
          ASPECT,
          new GlobalTags()
              .setTags(new TagAssociationArray(new TagAssociation().setTag(new TagUrn("t1")))));
    }
    return aspects;
  }

  /** The Search V2 document the transformer writes for the aspects. */
  private String v2Document(Urn urn, Map<String, RecordTemplate> aspects) {
    EntitySpec spec = entityRegistry.getEntitySpec(urn.getEntityType());
    ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put("urn", urn.toString());
    aspects.forEach(
        (name, aspect) -> {
          try {
            transformer
                .transformAspect(opContext, urn, aspect, spec.getAspectSpec(name), false, null)
                .ifPresent(document::setAll);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
    return document.toString();
  }

  /** The Search V3 document the projector writes for the aspects. */
  private ObjectNode v3Document(Urn urn, Map<String, RecordTemplate> aspects) {
    EntitySpec spec = entityRegistry.getEntitySpec(urn.getEntityType());
    ObjectNode document = projector.newEntityDocument(urn, spec);
    aspects.forEach(
        (name, aspect) ->
            projector
                .projectStoredAspect(opContext, urn, spec, spec.getAspectSpec(name), aspect, null)
                .ifPresent(projected -> projector.applyProjection(document, projected)));
    return document;
  }

  private String searchGroup(String entityType) {
    return V3IndexKeys.resolve(entityRegistry.getEntitySpec(entityType));
  }

  private static String docId(Urn urn) {
    return urn.toString();
  }

  private static Edge edge(Urn source, Urn destination, String relationship, Urn lifecycleOwner) {
    return new Edge(
        source, destination, relationship, null, null, null, null, null, lifecycleOwner, null);
  }

  private String graphIndex() {
    return convention.getIndexName(
        opContext, SearchComponent.GRAPH, ElasticSearchGraphService.INDEX_NAME);
  }

  private boolean edgeExists(String index, Edge edge) throws IOException {
    return searchClient
        .getDocument(opContext, new GetRequest(index, edge.toDocId("MD5")), RequestOptions.DEFAULT)
        .isExists();
  }

  /** Creates {@code copy} with the mappings of {@code index}, as a reindex copy has them. */
  private void createIndexLike(String index, String copy) throws IOException {
    Map<String, MappingMetadata> mappings =
        searchClient
            .getIndex(opContext, new GetIndexRequest(index), RequestOptions.DEFAULT)
            .getMappings();
    CreateIndexRequest request = new CreateIndexRequest(copy);
    request.mapping(mappings.values().iterator().next().sourceAsMap());
    searchClient.createIndex(opContext, request, RequestOptions.DEFAULT);
  }

  private static Urn field(Urn entity, String fieldPath) {
    return UrnUtils.getUrn("urn:li:schemaField:(" + entity + "," + fieldPath + ")");
  }

  private long countEdges(Urn source, String relationship) {
    QueryBuilder query =
        QueryBuilders.boolQuery()
            .filter(QueryBuilders.termQuery(GraphQueryConstants.SOURCE_URN, source.toString()))
            .filter(QueryBuilders.termQuery(GraphQueryConstants.RELATIONSHIP_TYPE, relationship));
    return runner.count(
        opContext, new DeleteByQueryTarget(SearchComponent.GRAPH, edges().indices(), query));
  }

  /** Every document in the target's indices, whatever it holds. */
  private long countAll(DeleteByQueryTarget target) {
    return runner.count(
        opContext,
        new DeleteByQueryTarget(
            target.component(), target.indices(), QueryBuilders.matchAllQuery()));
  }

  private void assertSource(String index, String id, Map<String, Object> expected)
      throws IOException {
    Map<String, Object> actual = source(index, id);
    assertEquals(actual, expected, index + ": " + actual + " != " + expected);
  }

  private Map<String, Object> source(String index, String id) throws IOException {
    return searchClient
        .getDocument(opContext, new GetRequest(index, id), RequestOptions.DEFAULT)
        .getSourceAsMap();
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> aspectsOf(Map<String, Object> source) {
    Object aspects = source.get(MappingConstants.ASPECTS_FIELD_NAME);
    return aspects instanceof Map ? (Map<String, Object>) aspects : Map.of();
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> asMap(String json) throws IOException {
    return MAPPER.readValue(json, Map.class);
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

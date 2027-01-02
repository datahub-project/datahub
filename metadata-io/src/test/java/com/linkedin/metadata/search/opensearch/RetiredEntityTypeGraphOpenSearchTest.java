package com.linkedin.metadata.search.opensearch;

import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_GRAPH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.syncAfterWrite;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeSearchTargets;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.search.config.SearchTestContainerConfiguration;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A retired entity type's graph edges against a real OpenSearch, written through the production
 * graph service: the edges it owns go, and the edges that pass through it stay without {@code via}.
 */
@Import({OpenSearchSuite.class, SearchTestContainerConfiguration.class})
public class RetiredEntityTypeGraphOpenSearchTest extends AbstractTestNGSpringContextTests {

  private static final String PREFIX = "retiredgraph";
  private static final String RETIRED = "dataJob";

  private static final Urn JOB_1 =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,flow_1,PROD),job_1)");
  private static final Urn JOB_2 =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,flow_1,PROD),job_2)");
  private static final Urn TABLE_1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_1,PROD)");
  private static final Urn TABLE_2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_2,PROD)");
  private static final Urn TABLE_3 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table_3,PROD)");
  private static final Urn QUERY = UrnUtils.getUrn("urn:li:query:query_1");
  // A type whose name starts with the retired one's.
  private static final Urn JOB_RUN = UrnUtils.getUrn("urn:li:dataJobRun:run_1");

  /** Column-level lineage between two other entities that a job of the retired type owns. */
  private static final Edge OWNED =
      edge(field(TABLE_2, "col_a"), field(TABLE_1, "col_a"), "DownstreamOf", JOB_1, null);

  /** Lineage between two datasets that passed through a job of the retired type. */
  private static final Edge VIA = edge(TABLE_2, TABLE_1, "DownstreamOf", TABLE_2, JOB_1);

  /** Goes with the type's edges; clearing its via would count it twice. */
  private static final Edge FROM_THE_TYPE_VIA_IT = edge(JOB_2, TABLE_1, "Produces", null, JOB_1);

  private static final Edge VIA_ANOTHER_TYPE =
      edge(TABLE_3, TABLE_1, "DownstreamOf", TABLE_3, QUERY);
  private static final Edge VIA_A_LONGER_TYPE_NAME =
      edge(TABLE_3, TABLE_2, "DownstreamOf", TABLE_3, JOB_RUN);
  private static final Edge UNRELATED = edge(TABLE_1, TABLE_3, "DownstreamOf", null, null);

  private static final List<Edge> EDGES =
      List.of(
          OWNED, VIA, FROM_THE_TYPE_VIA_IT, VIA_ANOTHER_TYPE, VIA_A_LONGER_TYPE_NAME, UNRELATED);

  @Autowired private SearchClientShim<?> searchClient;
  @Autowired private ESBulkProcessor bulkProcessor;
  @Autowired private ESIndexBuilder esIndexBuilder;

  private OperationContext opContext;
  private String graphIndex;
  private final Map<Edge, Map<String, Object>> written = new HashMap<>();
  private final ThrottledDeleteByQuery runner =
      new ThrottledDeleteByQuery(
          new ThrottledDeleteByQuery.Settings(
              2, AbstractBulkByScrollRequest.AUTO_SLICES, 0f, 50, 60_000, 2),
          System::currentTimeMillis,
          Thread::sleep);

  @BeforeClass
  public void setup() throws Exception {
    EntityRegistry entityRegistry = TestOperationContexts.defaultEntityRegistry();
    IndexConvention convention =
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
    ElasticSearchGraphService graph =
        new ElasticSearchGraphService(
            new LineageRegistry(entityRegistry),
            bulkProcessor,
            convention,
            new ESGraphWriteDAO(
                convention, bulkProcessor, 1, TEST_ES_SEARCH_CONFIG.getSearch().getGraph()),
            new ESGraphQueryDAO(
                searchClient, TEST_GRAPH_SERVICE_CONFIG, TEST_ES_SEARCH_CONFIG, null),
            esIndexBuilder,
            "MD5");
    graph.reindexAll(opContext, Set.of());
    graphIndex =
        convention.getIndexName(
            opContext, SearchComponent.GRAPH, ElasticSearchGraphService.INDEX_NAME);
    for (Edge edge : EDGES) {
      graph.addEdge(opContext, edge);
    }
    syncAfterWrite(bulkProcessor);
    for (Edge edge : EDGES) {
      written.put(edge, stored(edge).orElseThrow());
    }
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
  public void testTheWrittenEdgesCarryViaAndItsStatus() {
    assertEquals(written.get(VIA).get(Edge.EDGE_FIELD_VIA), JOB_1.toString());
    assertEquals(written.get(VIA).get(Edge.EDGE_FIELD_VIA_STATUS), false);
    assertEquals(written.get(OWNED).get(Edge.EDGE_FIELD_LIFECYCLE_OWNER), JOB_1.toString());
  }

  @Test(dependsOnMethods = "testTheWrittenEdgesCarryViaAndItsStatus")
  public void testReportOnlyCountsAndChangesNothing() throws IOException {
    DeleteByQueryTarget edges = RetiredEntityTypeSearchTargets.graphEdges(opContext, RETIRED);
    DeleteByQueryTarget via = RetiredEntityTypeSearchTargets.graphVia(opContext, RETIRED);

    assertEquals(edges.indices(), List.of(graphIndex));
    assertEquals(via.indices(), List.of(graphIndex));
    assertEquals(runner.count(opContext, edges), 2);
    assertEquals(runner.count(opContext, via), 1);
    // The match ignores case, as entity names are unique ignoring case.
    assertEquals(
        runner.count(opContext, RetiredEntityTypeSearchTargets.graphVia(opContext, "DATAJOB")), 1);
    for (Edge edge : EDGES) {
      assertEquals(stored(edge), Optional.of(written.get(edge)));
    }
  }

  @Test(dependsOnMethods = "testReportOnlyCountsAndChangesNothing")
  public void testDeletesOwnedEdgesAndClearsViaOnTheEdgesThatStay() throws IOException {
    DeleteByQueryTarget edges = RetiredEntityTypeSearchTargets.graphEdges(opContext, RETIRED);
    DeleteByQueryTarget via = RetiredEntityTypeSearchTargets.graphVia(opContext, RETIRED);
    AtomicInteger renewals = new AtomicInteger();

    ThrottledDeleteByQuery.Outcome deleted =
        runner.run(opContext, edges, ByQueryChange.DELETE, renewals::incrementAndGet);
    ThrottledDeleteByQuery.Outcome cleared =
        runner.run(
            opContext,
            via,
            RetiredEntityTypeSearchTargets.CLEAR_GRAPH_VIA,
            renewals::incrementAndGet);

    // The tasks' own counters report what they deleted and what they updated.
    assertEquals(deleted, new ThrottledDeleteByQuery.Outcome(2, 0, 1));
    assertEquals(cleared, new ThrottledDeleteByQuery.Outcome(1, 0, 1));
    assertEquals(stored(OWNED), Optional.empty());
    assertEquals(stored(FROM_THE_TYPE_VIA_IT), Optional.empty());
    // The lineage stays under the same id, with everything but via and its status.
    Map<String, Object> withoutVia = new HashMap<>(written.get(VIA));
    withoutVia.remove(Edge.EDGE_FIELD_VIA);
    withoutVia.remove(Edge.EDGE_FIELD_VIA_STATUS);
    assertEquals(stored(VIA), Optional.of(withoutVia));
    for (Edge edge : List.of(VIA_ANOTHER_TYPE, VIA_A_LONGER_TYPE_NAME, UNRELATED)) {
      assertEquals(stored(edge), Optional.of(written.get(edge)));
    }

    // A second run finds nothing and changes nothing.
    assertEquals(runner.count(opContext, edges), 0);
    assertEquals(runner.count(opContext, via), 0);
    assertEquals(
        runner.run(opContext, via, RetiredEntityTypeSearchTargets.CLEAR_GRAPH_VIA, () -> {}),
        new ThrottledDeleteByQuery.Outcome(0, 0, 1));
    assertTrue(stored(VIA).isPresent());
  }

  private Optional<Map<String, Object>> stored(Edge edge) throws IOException {
    GetResponse response =
        searchClient.getDocument(
            opContext, new GetRequest(graphIndex, edge.toDocId("MD5")), RequestOptions.DEFAULT);
    return response.isExists() ? Optional.of(response.getSourceAsMap()) : Optional.empty();
  }

  private static Urn field(Urn dataset, String fieldPath) {
    return UrnUtils.getUrn("urn:li:schemaField:(" + dataset + "," + fieldPath + ")");
  }

  /** An edge with {@code via}, if any, marked as not removed. */
  private static Edge edge(
      Urn source, Urn destination, String relationship, Urn lifecycleOwner, Urn via) {
    return new Edge(
        source,
        destination,
        relationship,
        null,
        null,
        null,
        null,
        null,
        lifecycleOwner,
        via,
        null,
        null,
        via == null ? null : false,
        null);
  }
}

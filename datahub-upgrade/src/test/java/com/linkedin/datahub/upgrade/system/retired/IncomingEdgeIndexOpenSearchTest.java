package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.IncomingEdge;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Pair;
import com.linkedin.metadata.graph.elastic.GraphRelationshipMappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.client.shim.SearchClientShimUtil;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/** Runs {@link IncomingEdgeIndex}'s queries against a graph index on a real OpenSearch. */
public class IncomingEdgeIndexOpenSearchTest {

  // Same override metadata-io's OpenSearch test container honors.
  private static final String IMAGE =
      Optional.ofNullable(System.getenv("OPENSEARCH_IMAGE_FULL_NAME"))
          .orElse("opensearchproject/opensearch:2.19.3");
  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String INDEX = "graph_service_v1";
  private static final long TIMEOUT_MS = 180_000;

  private GenericContainer<?> container;
  private SearchClientShim<?> searchClient;
  private IncomingEdgeIndex index;
  private final StringBuilder bulk = new StringBuilder();

  @BeforeClass(alwaysRun = true)
  public void start() throws IOException {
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
            MAPPER);
    request(
        "PUT",
        "/" + INDEX,
        MAPPER.writeValueAsString(
            Map.of("mappings", GraphRelationshipMappingsBuilder.getMappings())));
    index =
        new IncomingEdgeIndex(
            (opContext, source) ->
                searchClient.search(
                    opContext, new SearchRequest(INDEX).source(source), RequestOptions.DEFAULT),
            null,
            List.of(IncomingEdgeIndexTest.recordLookup("incident", Set.of("IncidentOn"))));

    edge("urn:li:dataset:a", "OwnedBy", "urn:li:oldThing:x");
    edge("urn:li:dataset:a", "OwnedBy", "urn:li:oldThing:y");
    edge("urn:li:dataset:b", "OwnedBy", "urn:li:oldThing:x");
    edge("urn:li:chart:c", "IsPartOf", "urn:li:oldThing:x");
    // Decided by the incident lookup, so not an incoming edge.
    edge("urn:li:incident:i", "IncidentOn", "urn:li:oldThing:x");
    // The type's own edges: outgoing, not incoming.
    edge("urn:li:oldThing:x", "RelatedTo", "urn:li:oldThing:y");
    edge("urn:li:oldThing:x", "OwnedBy", "urn:li:corpuser:u");
    // Into another type.
    edge("urn:li:dataset:d", "OwnedBy", "urn:li:otherThing:q");
    // Lineage whose via names a query, of the type and of another type.
    viaEdge("urn:li:dataset:e", "urn:li:dataset:u", "urn:li:oldThing:q");
    viaEdge("urn:li:dataset:f", "urn:li:dataset:u", "urn:li:query:kept");
    // The via's type in another case.
    viaEdge("urn:li:dataset:g", "urn:li:dataset:u", "urn:li:OLDTHING:q");
    // Into a schema field of the type: a nested urn. From the type's own schema field, or decided
    // by the incident lookup: not counted.
    edge("urn:li:dataset:n", "DownstreamOf", "urn:li:schemaField:(urn:li:oldThing:x,c)");
    edge(
        "urn:li:schemaField:(urn:li:oldThing:y,c)",
        "DownstreamOf",
        "urn:li:schemaField:(urn:li:oldThing:x,c)");
    edge("urn:li:incident:j", "IncidentOn", "urn:li:schemaField:(urn:li:oldThing:x,c)");
    // One edge, three documents that differ only by lifecycle owner.
    edge("urn:li:dataset:t", "OwnedBy", "urn:li:tiedThing:1", null);
    edge("urn:li:dataset:t", "OwnedBy", "urn:li:tiedThing:1", "urn:li:dataset:o1");
    edge("urn:li:dataset:t", "OwnedBy", "urn:li:tiedThing:1", "urn:li:dataset:o2");
    // More pairs than one aggregation page holds.
    for (int i = 0; i <= IncomingEdgeIndex.AGGREGATION_PAGE_SIZE; i++) {
      edge("urn:li:chart:m" + i, "Relationship" + i, "urn:li:manyThing:z");
    }
    request("POST", "/" + INDEX + "/_bulk", bulk.toString());
    request("POST", "/" + INDEX + "/_refresh", null);
  }

  @AfterClass(alwaysRun = true)
  public void stop() throws IOException {
    if (searchClient != null) {
      searchClient.close();
    }
    if (container != null) {
      container.stop();
    }
  }

  @Test(timeOut = TIMEOUT_MS)
  public void testCountsEveryIncomingEdgeByPair() {
    IncomingEdgeIndex.Counts counts = index.count(run("oldThing"));

    assertEquals(counts.total(), 4);
    assertEquals(
        counts.byPair(),
        Map.of(new Pair("chart", "IsPartOf"), 1L, new Pair("dataset", "OwnedBy"), 3L));
    assertEquals(counts.of(Map.of("dataset", Set.of("OwnedBy"))), 3);
    assertEquals(index.countOutgoing(run("oldThing")), 2);
  }

  @Test(timeOut = TIMEOUT_MS)
  public void testTheCountReadsEveryAggregationPage() {
    AtomicInteger renewals = new AtomicInteger();

    IncomingEdgeIndex.Counts counts = index.count(run("manyThing", renewals));

    assertEquals(counts.total(), IncomingEdgeIndex.AGGREGATION_PAGE_SIZE + 1);
    assertEquals(counts.byPair().size(), IncomingEdgeIndex.AGGREGATION_PAGE_SIZE + 1);
    assertEquals(renewals.get(), 1);
  }

  @Test(timeOut = TIMEOUT_MS)
  public void testSamplesThePairsOrEveryOtherEdgeInOrderOfSource() {
    Map<String, Set<String>> owners = Map.of("dataset", Set.of("OwnedBy"));

    assertEquals(
        index.sample(run("oldThing"), owners, true).stream().map(IncomingEdge::sourceUrn).toList(),
        List.of("urn:li:dataset:a", "urn:li:dataset:a", "urn:li:dataset:b"));
    assertEquals(
        index.sample(run("oldThing"), owners, false),
        List.of(new IncomingEdge("urn:li:chart:c", "chart", "IsPartOf")));
  }

  @Test(timeOut = TIMEOUT_MS)
  public void testPagesEveryEdgeInOrderOfSource() {
    AtomicInteger renewals = new AtomicInteger();
    List<List<String>> pages = new ArrayList<>();

    index.forEachPage(
        run("oldThing", renewals),
        Map.of("dataset", Set.of("OwnedBy"), "chart", Set.of("IsPartOf")),
        2,
        page -> pages.add(page.stream().map(IncomingEdge::sourceUrn).toList()));

    assertEquals(
        pages,
        List.of(
            List.of("urn:li:chart:c", "urn:li:dataset:a"),
            List.of("urn:li:dataset:a", "urn:li:dataset:b")));
    assertEquals(renewals.get(), 2);
  }

  @Test(timeOut = TIMEOUT_MS)
  public void testCountsAndSamplesTheEdgesIntoUrnsThatNestTheType() {
    assertEquals(index.countNested(run("oldThing")), 1);
    assertEquals(
        index.sampleNested(run("oldThing")),
        List.of(new IncomingEdge("urn:li:dataset:n", "dataset", "DownstreamOf")));
  }

  @Test(timeOut = TIMEOUT_MS)
  public void testPagesDocumentsThatTieOnEveryUrn() {
    List<IncomingEdge> edges = new ArrayList<>();

    index.forEachPage(run("tiedThing"), Map.of("dataset", Set.of("OwnedBy")), 1, edges::addAll);

    assertEquals(edges.size(), 3);
  }

  private static RetiredTombstoneRun run(String entityType) {
    return run(entityType, new AtomicInteger());
  }

  private static RetiredTombstoneRun run(String entityType, AtomicInteger renewals) {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        "run-1",
        RetiredTombstone.ofEntityType(entityType, false),
        false,
        Map.of(),
        () -> {
          renewals.incrementAndGet();
          return true;
        });
  }

  private void edge(String source, String relationship, String destination) throws IOException {
    edge(source, relationship, destination, null);
  }

  private void edge(
      String source, String relationship, String destination, @Nullable String lifecycleOwner)
      throws IOException {
    Map<String, Object> document = new HashMap<>();
    document.put("source", Map.of("urn", source, "entityType", entityType(source)));
    document.put("destination", Map.of("urn", destination, "entityType", entityType(destination)));
    document.put("relationshipType", relationship);
    if (lifecycleOwner != null) {
      document.put("lifecycleOwner", lifecycleOwner);
    }
    bulk.append("{\"index\":{}}\n").append(MAPPER.writeValueAsString(document)).append('\n');
  }

  private void viaEdge(String source, String destination, String via) throws IOException {
    bulk.append("{\"index\":{}}\n")
        .append(
            MAPPER.writeValueAsString(
                Map.of(
                    "source",
                    Map.of("urn", source, "entityType", entityType(source)),
                    "destination",
                    Map.of("urn", destination, "entityType", entityType(destination)),
                    "relationshipType",
                    "DownstreamOf",
                    "via",
                    via)))
        .append('\n');
  }

  private static String entityType(String urn) {
    return urn.split(":")[2];
  }

  private void request(String method, String endpoint, @Nullable String body) throws IOException {
    Request request = new Request(method, endpoint);
    if (body != null) {
      request.setJsonEntity(body);
    }
    searchClient.performLowLevelRequest(OP_CONTEXT, request);
  }
}

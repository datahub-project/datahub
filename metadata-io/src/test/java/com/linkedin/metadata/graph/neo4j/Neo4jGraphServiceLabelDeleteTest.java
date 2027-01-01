package com.linkedin.metadata.graph.neo4j;

import static io.datahubproject.test.search.SearchTestUtils.TEST_GRAPH_SERVICE_CONFIG;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService.LabelCounts;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService.LabelRelationship;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService.PairCount;
import com.linkedin.metadata.models.registry.LineageRegistry;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.neo4j.driver.Driver;
import org.neo4j.driver.SessionConfig;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Finding, counting and deleting an entity type's nodes by label, against a real Neo4j. */
public class Neo4jGraphServiceLabelDeleteTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final Urn DATASET_A =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)");
  private static final Urn DATASET_B =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,b,PROD)");

  private Neo4jTestServerBuilder serverBuilder;
  private Driver driver;
  private Neo4jGraphService service;

  @BeforeClass
  public void init() {
    serverBuilder = new Neo4jTestServerBuilder();
    serverBuilder.start();
    driver = serverBuilder.getDriver();
    service = newService();
  }

  @BeforeMethod
  public void wipe() {
    cypher("MATCH (n) DETACH DELETE n");
  }

  @AfterClass
  public void tearDown() {
    if (serverBuilder != null) {
      serverBuilder.shutdown();
    }
  }

  @Test
  public void testDeletesTheTypesNodesAndEdgesInBatchesAndKeepsTheRest() {
    for (int i = 1; i <= 5; i++) {
      addEdge(oldThing(i), DATASET_A, "Produces");
    }
    addEdge(DATASET_B, oldThing(1), "DownstreamOf");
    addEdge(oldThing(1), oldThing(2), "IsRelatedTo");
    addEdge(DATASET_A, DATASET_B, "DownstreamOf");
    // addEdge writes each edge with its reverse, so the type has 7 edges of 2 relationships each.
    assertEquals(service.countNodesWithLabels(List.of("oldThing")), new LabelCounts(5, 14));
    AtomicInteger batchesDone = new AtomicInteger();

    LabelCounts deleted = service.deleteNodesWithLabel("oldThing", 2, batchesDone::incrementAndGet);

    assertEquals(deleted, new LabelCounts(5, 14));
    assertEquals(batchesDone.get(), 3);
    assertEquals(count("MATCH (n:oldThing) RETURN count(n)"), 0);
    assertEquals(count("MATCH (n:dataset) RETURN count(n)"), 2);
    assertEquals(count("MATCH ()-[r]->() RETURN count(r)"), 2);
    assertEquals(
        count("MATCH (:dataset {urn: $a})-[r:DownstreamOf]->(:dataset) RETURN count(r)"), 1);
    assertEquals(service.countNodesWithLabels(List.of("oldThing")), new LabelCounts(0, 0));
  }

  @Test
  public void testFindsAndDeletesLabelsThatDifferOnlyInCase() {
    addEdge(oldThing(1), DATASET_A, "Produces");
    cypher("CREATE (:OldThing {urn: 'urn:li:OldThing:1'})-[:Produces]->(:dataset {urn: 'd'})");
    cypher("CREATE (:oldThingTwo {urn: 'urn:li:oldThingTwo:1'})");

    List<String> labels = service.findLabelsIgnoringCase("OLDTHING");

    assertEquals(labels, List.of("OldThing", "oldThing"));
    assertEquals(service.countNodesWithLabels(labels), new LabelCounts(2, 3));
    labels.forEach(label -> service.deleteNodesWithLabel(label, 10, () -> {}));
    assertEquals(service.countNodesWithLabels(labels), new LabelCounts(0, 0));
    assertEquals(count("MATCH (n:oldThingTwo) RETURN count(n)"), 1);
    assertEquals(count("MATCH (n:dataset) RETURN count(n)"), 2);
  }

  @Test
  public void testIgnoresALabelThatIsNotAPlainIdentifier() {
    cypher("CREATE (:oldLink {urn: 'l'})");
    // Equal to oldLink ignoring case only through Unicode folding (a Kelvin sign for the k), and
    // not a plain identifier: never taken for the type's label, so never put in a query.
    cypher("CREATE (:`oldLinK` {urn: 'k'})");

    assertEquals(service.findLabelsIgnoringCase("oldLink"), List.of("oldLink"));
    assertEquals(service.findLabelsIgnoringCase("oldLinK"), List.of());
    assertEquals(service.countNodesWithLabels(List.of()), new LabelCounts(0, 0));
  }

  @Test
  public void testCountsAnEdgeBetweenTwoOfTheLabelsOnce() {
    cypher(
        "CREATE (a:OldThing {urn: 'a'})-[:IsRelatedTo]->(b:oldThing {urn: 'b'}),"
            + " (b)-[:IsRelatedTo]->(b), (c:corpuser {urn: 'c'})-[:OwnedBy]->(a)");

    assertEquals(
        service.countNodesWithLabels(List.of("OldThing", "oldThing")), new LabelCounts(2, 3));
  }

  @Test
  public void testCountsAndPagesTheRelationshipsIntoTheLabelsFromOtherNodes() {
    addEdge(DATASET_B, oldThing(1), "DownstreamOf");
    addEdge(DATASET_A, oldThing(2), "OwnedBy");
    addEdge(DATASET_A, oldThing(1), "OwnedBy");
    // Edges out of the type and between two of its nodes are its own data.
    addEdge(oldThing(1), DATASET_A, "Produces");
    addEdge(oldThing(1), oldThing(2), "IsRelatedTo");
    // An incident's IncidentOn edge is excluded; its other relationships still count.
    cypher(
        "MATCH (o:oldThing {urn: 'urn:li:oldThing:1'})"
            + " CREATE (i:incident {urn: 'urn:li:incident:1'})-[:IncidentOn]->(o),"
            + " (i)-[:Mentions]->(o)");
    cypher("CREATE (:corpuser {urn: 'urn:li:corpuser:c'})-[:OwnedBy]->(:OldThing {urn: 'x'})");
    List<String> labels = service.findLabelsIgnoringCase("oldThing");
    Map<String, Set<String>> excluded = Map.of("incident", Set.of("IncidentOn"));

    assertEquals(
        service.countIncomingByLabelAndType(labels, excluded),
        List.of(
            new PairCount("corpuser", "OwnedBy", 1),
            new PairCount("dataset", "DownstreamOf", 1),
            new PairCount("dataset", "OwnedBy", 2),
            new PairCount("incident", "Mentions", 1)));
    assertEquals(service.countOutgoing(labels), 2);

    Map<String, Set<String>> owned = Map.of("dataset", Set.of("OwnedBy"));
    List<LabelRelationship> first = service.findIncoming(labels, excluded, owned, true, null, 1);
    assertEquals(destinations(first), List.of(DATASET_A + " dataset OwnedBy " + oldThing(1)));
    assertEquals(
        destinations(service.findIncoming(labels, excluded, owned, true, first.get(0), 10)),
        List.of(DATASET_A + " dataset OwnedBy " + oldThing(2)));
    assertEquals(
        service.findIncoming(labels, excluded, owned, false, null, 10).stream()
            .map(LabelRelationship::sourceUrn)
            .toList(),
        List.of("urn:li:corpuser:c", DATASET_B.toString(), "urn:li:incident:1"));
    assertEquals(service.countIncomingByLabelAndType(List.of(), excluded), List.of());
    assertEquals(service.findIncoming(labels, excluded, Map.of(), true, null, 10), List.of());
  }

  @Test
  public void testAReadOnlyServiceDeletesNothing() {
    addEdge(oldThing(1), DATASET_A, "Produces");
    Neo4jGraphService readOnly = newService();
    readOnly.setWritable(false);
    AtomicInteger batchesDone = new AtomicInteger();

    LabelCounts deleted =
        readOnly.deleteNodesWithLabel("oldThing", 10, batchesDone::incrementAndGet);

    assertEquals(deleted, new LabelCounts(0, 0));
    assertEquals(batchesDone.get(), 0);
    assertEquals(readOnly.countNodesWithLabels(List.of("oldThing")), new LabelCounts(1, 2));
  }

  @Test
  public void testRefusesALabelThatIsNotAPlainIdentifier() {
    addEdge(oldThing(1), DATASET_A, "Produces");

    expectThrows(
        IllegalArgumentException.class,
        () -> service.countNodesWithLabels(List.of("oldThing` OR true //")));
    expectThrows(
        IllegalArgumentException.class,
        () -> service.deleteNodesWithLabel("x`) DETACH DELETE m //", 10, () -> {}));
    expectThrows(
        IllegalArgumentException.class,
        () -> service.deleteNodesWithLabel("oldThing", 0, () -> {}));
    assertEquals(count("MATCH (n) RETURN count(n)"), 2);
  }

  /** Two nodes whose labels differ in case can share a urn; paging loses neither relationship. */
  @Test
  public void testPagesRelationshipsThatTieOnEveryUrn() {
    cypher(
        "CREATE (d:dataset {urn: 'urn:li:dataset:d'}),"
            + " (d)-[:OwnedBy]->(:oldThing {urn: 'urn:li:oldThing:1'}),"
            + " (d)-[:OwnedBy]->(:OldThing {urn: 'urn:li:oldThing:1'})");
    List<String> labels = service.findLabelsIgnoringCase("oldThing");
    Map<String, Set<String>> owned = Map.of("dataset", Set.of("OwnedBy"));

    List<LabelRelationship> first = service.findIncoming(labels, Map.of(), owned, true, null, 1);
    List<LabelRelationship> second =
        service.findIncoming(labels, Map.of(), owned, true, first.get(0), 1);

    assertEquals(first.size(), 1);
    assertEquals(second.size(), 1);
    assertNotEquals(second.get(0).id(), first.get(0).id());
    assertEquals(service.findIncoming(labels, Map.of(), owned, true, second.get(0), 1), List.of());
  }

  @Test
  public void testCountsAndFindsTheRelationshipsIntoUrnsThatNestTheType() {
    cypher(
        "CREATE (d:dataset {urn: 'urn:li:dataset:d'}),"
            + " (f:schemaField {urn: 'urn:li:schemaField:(urn:li:OLDTHING:1,col)'}),"
            + " (d)-[:DownstreamOf]->(f),"
            // The type's own schema fields and nodes: their edges are its data.
            + " (:schemaField {urn: 'urn:li:schemaField:(urn:li:oldThing:1,other)'})"
            + "-[:DownstreamOf]->(f),"
            + " (:oldThing {urn: 'urn:li:oldThing:2'})-[:DownstreamOf]->(f),"
            // Decided by a record lookup.
            + " (:incident {urn: 'urn:li:incident:1'})-[:IncidentOn]->(f),"
            // Into another type's schema field.
            + " (d)-[:DownstreamOf]->(:schemaField {urn: 'urn:li:schemaField:(urn:li:dataset:x,c)'})");
    Neo4jGraphService.UrnPrefixMatch match =
        new Neo4jGraphService.UrnPrefixMatch(
            List.of("urn:li:schemaField:(urn:li:oldThing:"),
            service.findLabelsIgnoringCase("oldThing"),
            "urn:li:schemaField:(urn:li:oldThing:",
            Map.of("incident", Set.of("IncidentOn")));

    assertEquals(service.countIncomingByUrnPrefix(match), 1);
    assertEquals(
        destinations(service.findIncomingByUrnPrefix(match, 10)),
        List.of(
            "urn:li:dataset:d dataset DownstreamOf urn:li:schemaField:(urn:li:OLDTHING:1,col)"));
  }

  @Test
  public void testStopsWhenTheCallbackThrows() {
    for (int i = 1; i <= 3; i++) {
      addEdge(oldThing(i), DATASET_A, "Produces");
    }

    expectThrows(
        IllegalStateException.class,
        () ->
            service.deleteNodesWithLabel(
                "oldThing",
                1,
                () -> {
                  throw new IllegalStateException("lock lost");
                }));

    assertEquals(count("MATCH (n:oldThing) RETURN count(n)"), 2);
  }

  private static List<String> destinations(List<LabelRelationship> relationships) {
    return relationships.stream()
        .map(r -> r.sourceUrn() + " " + r.sourceLabel() + " " + r.type() + " " + r.destinationUrn())
        .toList();
  }

  private Neo4jGraphService newService() {
    return new Neo4jGraphService(
        new LineageRegistry(OP_CONTEXT.getEntityRegistry()),
        driver,
        SessionConfig.defaultConfig(),
        TEST_GRAPH_SERVICE_CONFIG.toBuilder().type("neo4j").build());
  }

  private static Urn oldThing(int id) {
    return UrnUtils.getUrn("urn:li:oldThing:" + id);
  }

  private void addEdge(Urn source, Urn destination, String type) {
    service.addEdge(OP_CONTEXT, new Edge(source, destination, type, null, null, null, null, null));
  }

  private void cypher(String statement) {
    try (var session = driver.session()) {
      session.run(statement).consume();
    }
  }

  private long count(String statement) {
    try (var session = driver.session()) {
      return session.run(statement, Map.of("a", DATASET_A.toString())).single().get(0).asLong();
    }
  }
}

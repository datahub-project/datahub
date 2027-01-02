package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.run;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Counts;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.IncomingEdge;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Pair;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService.LabelRelationship;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService.PairCount;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.search.TotalHits;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Query shapes and failures; {@link IncomingEdgeIndexOpenSearchTest} runs the queries. */
public class IncomingEdgeIndexTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final List<SearchSourceBuilder> queries = new ArrayList<>();

  @BeforeMethod
  public void setup() {
    queries.clear();
  }

  @Test
  public void testLeavesOutTheTypesOwnEdgesAndTheEdgesARecordLookupDecides() throws Exception {
    IncomingEdgeIndex index =
        index(
            List.of(
                recordLookup("incident", Set.of("IncidentOn")),
                recordLookup("assertion", Set.of("Asserts")),
                // Decides on the urn alone, so its other edges, such as BusinessAttributeOf, count.
                recordLookup("schemaField", Set.of())));

    JsonNode query = json(index.incomingQuery("oldThing").toString());

    assertEquals(query.at("/bool/filter/0/term/destination.entityType/value").asText(), "oldThing");
    JsonNode mustNot = query.at("/bool/must_not");
    assertEquals(mustNot.size(), 2);
    assertEquals(mustNot.at("/0/term/source.entityType/value").asText(), "oldThing");
    JsonNode decided = mustNot.at("/1/bool/should");
    assertEquals(decided.size(), 2);
    assertEquals(decided.at("/0/bool/filter/0/term/source.entityType/value").asText(), "assertion");
    assertEquals(decided.at("/0/bool/filter/1/terms/relationshipType/0").asText(), "Asserts");
    assertEquals(decided.at("/1/bool/filter/0/term/source.entityType/value").asText(), "incident");
  }

  @Test
  public void testEdgesAreOfThePairsOrOfEveryOtherOne() throws Exception {
    IncomingEdgeIndex index = index(List.of());
    Map<String, Set<String>> pairs = Map.of("dataset", Set.of("OwnedBy"));

    JsonNode in = json(index.edgesQuery("oldThing", pairs, true).query().toString());
    JsonNode out = json(index.edgesQuery("oldThing", pairs, false).query().toString());
    JsonNode all = json(index.edgesQuery("oldThing", Map.of(), false).query().toString());

    assertEquals(
        in.at("/bool/filter/1/bool/should/0/bool/filter/0/term/source.entityType/value").asText(),
        "dataset");
    assertEquals(
        out.at("/bool/must_not/1/bool/should/0/bool/filter/1/terms/relationshipType/0").asText(),
        "OwnedBy");
    assertEquals(all.at("/bool/must_not").size(), 1);
  }

  @Test
  public void testTheCountPagesTheAggregationAfterTheLastKey() throws Exception {
    JsonNode first = json(index(List.of()).countQuery("oldThing", null).toString());
    JsonNode next =
        json(
            index(List.of())
                .countQuery("oldThing", Map.of("sourceType", "dataset", "relationshipType", "R"))
                .toString());

    JsonNode pairs = first.at("/aggregations/pairs/composite");
    assertEquals(pairs.at("/size").asInt(), IncomingEdgeIndex.AGGREGATION_PAGE_SIZE);
    assertEquals(pairs.at("/sources/0/sourceType/terms/field").asText(), "source.entityType");
    assertEquals(pairs.at("/sources/1/relationshipType/terms/field").asText(), "relationshipType");
    assertTrue(pairs.at("/after").isMissingNode());
    assertEquals(next.at("/aggregations/pairs/composite/after/sourceType").asText(), "dataset");
    assertEquals(first.at("/size").asInt(), 0);
    assertTrue(first.at("/track_total_hits").asBoolean());
  }

  @Test
  public void testAResponseWithoutThePairsFails() {
    SearchResponse response = mock(SearchResponse.class);
    when(response.getHits())
        .thenReturn(
            new SearchHits(new SearchHit[0], new TotalHits(3, TotalHits.Relation.EQUAL_TO), 1f));
    IncomingEdgeIndex index =
        new IncomingEdgeIndex((opContext, source) -> response, null, List.of());

    expectThrows(IllegalStateException.class, () -> index.count(run(false)));
  }

  @Test
  public void testAnInexactTotalFails() {
    SearchResponse response = mock(SearchResponse.class);
    when(response.getHits()).thenReturn(new SearchHits(new SearchHit[0], null, 1f));
    IncomingEdgeIndex index =
        new IncomingEdgeIndex((opContext, source) -> response, null, List.of());

    expectThrows(IllegalStateException.class, () -> index.countOutgoing(run(false)));
  }

  @Test
  public void testASearchThatCannotReachTheIndexFails() {
    IncomingEdgeIndex index =
        new IncomingEdgeIndex(
            (opContext, source) -> {
              throw new IOException("connection refused");
            },
            null,
            List.of());

    expectThrows(UncheckedIOException.class, () -> index.countOutgoing(run(false)));
  }

  @Test
  public void testNoPairsSearchNothing() {
    IncomingEdgeIndex index = index(List.of());

    assertTrue(index.sample(run(false), Map.of(), true).isEmpty());
    index.forEachPage(
        run(false),
        Map.of(),
        10,
        page -> {
          throw new AssertionError("no page");
        });

    assertTrue(queries.isEmpty());
  }

  @Test
  public void testReadsNeo4jWhenTheGraphIsStoredThere() {
    Neo4jGraphService graph = mock(Neo4jGraphService.class);
    List<String> labels = List.of("OldThing", "oldThing");
    Map<String, Set<String>> decided = Map.of("incident", Set.of("IncidentOn"));
    Map<String, Set<String>> owned = Map.of("dataset", Set.of("OwnedBy"));
    when(graph.findLabelsIgnoringCase("oldThing")).thenReturn(labels);
    when(graph.countIncomingByLabelAndType(labels, decided))
        .thenReturn(
            List.of(
                new PairCount("dataset", "OwnedBy", 3),
                new PairCount(null, "OwnedBy", 1),
                new PairCount("chart", "Consumes", 2)));
    LabelRelationship a = new LabelRelationship("urn:li:dataset:a", "dataset", "OwnedBy", "x", 1L);
    LabelRelationship b = new LabelRelationship("urn:li:dataset:b", "dataset", "OwnedBy", "y", 2L);
    LabelRelationship noUrn = new LabelRelationship(null, "dataset", "OwnedBy", "z", 3L);
    when(graph.findIncoming(labels, decided, owned, true, null, 2)).thenReturn(List.of(a, noUrn));
    when(graph.findIncoming(labels, decided, owned, true, noUrn, 2)).thenReturn(List.of(b));
    when(graph.findIncoming(labels, decided, owned, false, null, RetiredRecordKeys.MAX_SAMPLES))
        .thenReturn(List.of(new LabelRelationship("urn:li:chart:c", "chart", "Consumes", "x", 4L)));
    when(graph.countOutgoing(labels)).thenReturn(7L);
    IncomingEdgeIndex index =
        new IncomingEdgeIndex(null, graph, List.of(recordLookup("incident", Set.of("IncidentOn"))));
    List<List<IncomingEdge>> pages = new ArrayList<>();

    assertTrue(index.canRead());
    Counts counts = index.count(run(false));
    index.forEachPage(run(false), owned, 2, pages::add);

    assertEquals(counts.total(), 6);
    assertEquals(
        counts.byPair(),
        Map.of(new Pair("dataset", "OwnedBy"), 3L, new Pair("chart", "Consumes"), 2L));
    assertEquals(
        pages,
        List.of(
            List.of(new IncomingEdge("urn:li:dataset:a", "dataset", "OwnedBy")),
            List.of(new IncomingEdge("urn:li:dataset:b", "dataset", "OwnedBy"))));
    assertEquals(
        index.sample(run(false), owned, false),
        List.of(new IncomingEdge("urn:li:chart:c", "chart", "Consumes")));
    assertEquals(index.countOutgoing(run(false)), 7);
  }

  @Test
  public void testCannotReadWithoutTheSearchIndexOrNeo4j() {
    IncomingEdgeIndex index = new IncomingEdgeIndex(null, null, List.of());

    assertFalse(index.canRead());
  }

  /**
   * The two graph edge lookups of one tombstone share one count; the next tombstone counts again.
   */
  @Test
  public void testCountsOncePerRun() {
    Neo4jGraphService graph = mock(Neo4jGraphService.class);
    when(graph.findLabelsIgnoringCase("oldThing")).thenReturn(List.of("oldThing"));
    when(graph.countIncomingByLabelAndType(List.of("oldThing"), Map.of()))
        .thenReturn(List.of(new PairCount("dataset", "OwnedBy", 3)))
        .thenReturn(List.of(new PairCount("dataset", "OwnedBy", 5)));
    IncomingEdgeIndex index = new IncomingEdgeIndex(null, graph, List.of());
    RetiredTombstoneRun first = run(false);
    RetiredTombstoneRun second = run(false);

    assertEquals(index.countOnce(first).total(), 3);
    assertEquals(index.countOnce(first).total(), 3);
    assertEquals(index.countOnce(second).total(), 5);
  }

  @Test
  public void testNestingPrefixesAreOfTypesWhoseKeyHoldsAUrn() {
    List<String> prefixes =
        IncomingEdgeIndex.nestingPrefixes(
            GraphEdgeReferenceLookupTest.OP_CONTEXT.getEntityRegistry(), "oldThing");

    assertTrue(prefixes.contains("urn:li:schemaField:(urn:li:oldThing:"), prefixes.toString());
    assertTrue(prefixes.contains("urn:li:dataJob:(urn:li:oldThing:"), prefixes.toString());
    assertFalse(prefixes.contains("urn:li:corpuser:(urn:li:oldThing:"), prefixes.toString());
  }

  @Test
  public void testNestedEdgesComeIntoANestingUrnFromNeitherTheTypeNorANestingUrn()
      throws Exception {
    IncomingEdgeIndex index = index(List.of(recordLookup("incident", Set.of("IncidentOn"))));

    JsonNode query =
        json(
            index
                .nestedQuery("oldThing", List.of("urn:li:schemaField:(urn:li:oldThing:"))
                .toString());

    JsonNode into = query.at("/bool/filter/0/bool/should/0/prefix/destination.urn");
    assertEquals(into.at("/value").asText(), "urn:li:schemaField:(urn:li:oldThing:");
    assertTrue(into.at("/case_insensitive").asBoolean());
    JsonNode mustNot = query.at("/bool/must_not");
    assertEquals(mustNot.at("/0/term/source.entityType/value").asText(), "oldThing");
    assertEquals(
        mustNot.at("/1/prefix/source.urn/value").asText(), "urn:li:schemaField:(urn:li:oldThing:");
    assertEquals(
        mustNot
            .at("/2/bool/filter/1/bool/should/0/bool/filter/0/term/source.entityType/value")
            .asText(),
        "incident");
  }

  @Test
  public void testReadsNestedEdgesFromNeo4j() {
    Neo4jGraphService graph = mock(Neo4jGraphService.class);
    when(graph.findLabelsIgnoringCase("oldThing")).thenReturn(List.of("oldThing"));
    when(graph.countIncomingByUrnPrefix(any())).thenReturn(2L);
    when(graph.findIncomingByUrnPrefix(any(), eq(RetiredRecordKeys.MAX_SAMPLES)))
        .thenReturn(
            List.of(
                new LabelRelationship(
                    "urn:li:dataset:d", "dataset", "DownstreamOf", "urn:li:schemaField:x", 1L)));
    IncomingEdgeIndex index = new IncomingEdgeIndex(null, graph, List.of());

    assertEquals(index.countNested(run(false)), 2);
    assertEquals(
        index.sampleNested(run(false)),
        List.of(new IncomingEdge("urn:li:dataset:d", "dataset", "DownstreamOf")));
  }

  private IncomingEdgeIndex index(List<RetiredRecordLookup> recordLookups) {
    return new IncomingEdgeIndex(
        (opContext, source) -> {
          queries.add(source);
          throw new IOException("not searched in this test");
        },
        null,
        recordLookups);
  }

  private static JsonNode json(String query) throws Exception {
    return MAPPER.readTree(query);
  }

  static RetiredRecordLookup recordLookup(String recordEntity, Set<String> relationships) {
    return new RetiredRecordLookup(
        mock(SearchService.class), null, (opContext, urn) -> {}, null, recordEntity, null, null) {
      @Override
      public String id() {
        return recordEntity + "s";
      }

      @Override
      public List<CoveredField> coveredFields() {
        return List.of();
      }

      @Override
      public String place() {
        return recordEntity;
      }

      @Override
      public Set<String> decidedRelationships() {
        return relationships;
      }

      @Override
      Filter filter(String entityType) {
        return urnPrefixFilter("urn", entityType);
      }

      @Override
      List<Subject> subjects(
          OperationContext opContext, Urn record, RecordTemplate aspect, String entityType) {
        return List.of();
      }
    };
  }
}

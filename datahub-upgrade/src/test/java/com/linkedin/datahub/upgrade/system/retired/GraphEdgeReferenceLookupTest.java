package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookup.GraphIndexSearch;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.lucene.search.TotalHits;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class GraphEdgeReferenceLookupTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone OLD_THING = RetiredTombstone.ofEntityType("oldThing");
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final List<SearchSourceBuilder> queries = new ArrayList<>();
  private final Deque<SearchResponse> responses = new ArrayDeque<>();

  @BeforeMethod
  public void setup() {
    queries.clear();
    responses.clear();
  }

  @Test
  public void testFindsEdgesIntoTheTypeFromOtherTypes() throws Exception {
    responses.add(
        response(
            3,
            edge("urn:li:dataset:a", "dataset", "OwnedBy"),
            // A second edge from the same field of the same entity is one sample.
            edge("urn:li:dataset:a", "dataset", "OwnedBy"),
            edge("urn:li:chart:b", "chart", "NoSuchRelationship")));
    responses.add(response(7));
    RetiredTombstoneRun run = run();

    RetiredReferenceFindings findings = lookup(true).find(run);

    assertEquals(findings.found(), 3);
    assertEquals(
        findings.samples(),
        List.of(
            new RetiredReferenceFindings.Sample("urn:li:dataset:a", "ownership.owners.owner"),
            new RetiredReferenceFindings.Sample("urn:li:chart:b", null)));
    JsonNode incoming = query(0);
    assertEquals(
        incoming.at("/bool/filter/0/term/destination.entityType/value").asText(), "oldThing");
    assertEquals(incoming.at("/bool/must_not/0/term/source.entityType/value").asText(), "oldThing");
    assertTrue(
        incoming.at("/bool/filter/0/term/destination.entityType/case_insensitive").asBoolean());
    assertTrue(incoming.at("/bool/must_not/0/term/source.entityType/case_insensitive").asBoolean());
    assertEquals(queries.get(0).size(), RetiredRecordKeys.MAX_SAMPLES);
  }

  @Test
  public void testEdgesOutOfTheTypeAreCountedButAreNotReferences() throws Exception {
    responses.add(response(0));
    responses.add(response(5));
    RetiredTombstoneRun run = run();

    RetiredReferenceFindings findings = lookup(true).find(run);

    assertEquals(findings.found(), 0);
    assertEquals(run.getReport().get("count.outgoingEdges.found"), "5");
    JsonNode outgoing = query(1);
    assertEquals(outgoing.at("/bool/filter/0/term/source.entityType/value").asText(), "oldThing");
    assertEquals(queries.get(1).size(), 0);
    assertEquals(
        new RetiredReferenceLookupsCheck("referenceLookups", List.of(lookup(true)))
            .skipReason(runWith(response(0), response(5))),
        Optional.empty());
  }

  @Test
  public void testDoesNotCountTheEdgesARecordLookupDecides() throws Exception {
    responses.add(response(0));
    responses.add(response(0));
    GraphEdgeReferenceLookup lookup =
        lookup(
            true,
            List.of(
                recordLookup("incident", Set.of("IncidentOn")),
                recordLookup("assertion", Set.of("Asserts")),
                // Decides on the urn alone, so its other edges, such as BusinessAttributeOf, count.
                recordLookup("schemaField", Set.of())));

    lookup.find(run());

    JsonNode mustNot = query(0).at("/bool/must_not");
    assertEquals(mustNot.size(), 3);
    assertEquals(mustNot.at("/0/term/source.entityType/value").asText(), "oldThing");
    assertEquals(mustNot.at("/1/bool/filter/0/term/source.entityType/value").asText(), "assertion");
    assertEquals(mustNot.at("/1/bool/filter/1/terms/relationshipType/0").asText(), "Asserts");
    assertEquals(mustNot.at("/2/bool/filter/0/term/source.entityType/value").asText(), "incident");
    assertEquals(mustNot.at("/2/bool/filter/1/terms/relationshipType/0").asText(), "IncidentOn");
  }

  @Test
  public void testDoesNotLookWhenTheGraphIsNeitherOnElasticsearchNorNeo4j() {
    RetiredReferenceFindings findings = lookup(false).find(run());

    assertEquals(findings.skipReason(), GraphEdgeReferenceLookup.UNSUPPORTED_GRAPH_REASON);
    assertTrue(queries.isEmpty());
  }

  @Test
  public void testReadsTheGraphFromNeo4jWhenItIsStoredThere() {
    Neo4jGraphService graph = mock(Neo4jGraphService.class);
    when(graph.findLabelsIgnoringCase("oldThing")).thenReturn(List.of("OldThing", "oldThing"));
    when(graph.findRelationshipsOfLabels(
            List.of("OldThing", "oldThing"),
            Map.of("incident", Set.of("IncidentOn")),
            RetiredRecordKeys.MAX_SAMPLES))
        .thenReturn(
            new Neo4jGraphService.LabelRelationships(
                4,
                6,
                List.of(
                    new Neo4jGraphService.LabelRelationship(
                        "urn:li:dataset:a", "dataset", "OwnedBy"),
                    new Neo4jGraphService.LabelRelationship(null, "chart", "Consumes"))));
    RetiredTombstoneRun run = run();

    RetiredReferenceFindings findings =
        new GraphEdgeReferenceLookup(
                null, graph, List.of(recordLookup("incident", Set.of("IncidentOn"))))
            .find(run);

    assertEquals(findings.found(), 4);
    assertEquals(
        findings.samples(),
        List.of(new RetiredReferenceFindings.Sample("urn:li:dataset:a", "ownership.owners.owner")));
    assertEquals(run.getReport().get("count.outgoingEdges.found"), "6");
  }

  @Test
  public void testFieldIsKnownOnlyWhenOneFieldMakesTheRelationship() {
    assertEquals(
        GraphEdgeReferenceLookup.field(OP_CONTEXT.getEntityRegistry(), "dataset", "OwnedBy"),
        "ownership.owners.owner");
    assertNull(
        GraphEdgeReferenceLookup.field(
            OP_CONTEXT.getEntityRegistry(), "dataset", "NoSuchRelationship"));
    assertNull(
        GraphEdgeReferenceLookup.field(OP_CONTEXT.getEntityRegistry(), "noSuchType", "OwnedBy"));
  }

  private GraphEdgeReferenceLookup lookup(boolean onElasticsearch) {
    return lookup(onElasticsearch, List.of());
  }

  private GraphEdgeReferenceLookup lookup(
      boolean onElasticsearch, List<RetiredRecordLookup> recordLookups) {
    GraphIndexSearch search =
        (opContext, source) -> {
          queries.add(source);
          return responses.removeFirst();
        };
    return new GraphEdgeReferenceLookup(onElasticsearch ? search : null, null, recordLookups);
  }

  private static RetiredRecordLookup recordLookup(String recordEntity, Set<String> relationships) {
    return new RetiredRecordLookup(
        mock(SearchService.class), null, (opContext, urn) -> {}, null, recordEntity, null, null) {
      @Override
      public String id() {
        return recordEntity + "s";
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

  private RetiredTombstoneRun runWith(SearchResponse incoming, SearchResponse outgoing) {
    responses.add(incoming);
    responses.add(outgoing);
    return run();
  }

  private static RetiredTombstoneRun run() {
    return new RetiredTombstoneRun(OP_CONTEXT, "run-1", OLD_THING, false, () -> true);
  }

  private JsonNode query(int index) throws Exception {
    return MAPPER.readTree(queries.get(index).query().toString());
  }

  private static Map<String, Object> edge(
      String sourceUrn, String sourceType, String relationship) {
    return Map.of(
        "source",
        Map.of("urn", sourceUrn, "entityType", sourceType),
        "relationshipType",
        relationship);
  }

  @SafeVarargs
  private static SearchResponse response(long total, Map<String, Object>... edges)
      throws Exception {
    SearchHit[] hits = new SearchHit[edges.length];
    for (int i = 0; i < edges.length; i++) {
      hits[i] = new SearchHit(i);
      hits[i].sourceRef(new BytesArray(MAPPER.writeValueAsBytes(edges[i])));
    }
    SearchResponse response = mock(SearchResponse.class);
    when(response.getHits())
        .thenReturn(new SearchHits(hits, new TotalHits(total, TotalHits.Relation.EQUAL_TO), 1f));
    return response;
  }
}

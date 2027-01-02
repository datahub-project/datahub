package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Counts;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.IncomingEdge;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Pair;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class GraphEdgeReferenceLookupTest {

  static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  /** A list: removed. */
  static final Pair OWNED_BY = new Pair("dataset", "OwnedBy");

  /** The key aspect: removed only with cascade. */
  static final Pair FEATURE_TABLE_PLATFORMS = new Pair("mlFeatureTable", "SourcePlatform");

  /** No field makes it: stops. */
  static final Pair UNKNOWN = new Pair("chart", "NoSuchRelationship");

  /** An optional field that {@link #FIELDS} says means "all" when empty: stops. */
  static final Pair TERM_PARENT = new Pair("glossaryTerm", "IsPartOf");

  static final RelationshipFields FIELDS =
      new RelationshipFields(
          OP_CONTEXT.getEntityRegistry(),
          (aspect, path) -> aspect.equals("glossaryTermInfo") && path.equals("/parentNode"));

  private IncomingEdgeIndex index;

  @BeforeMethod
  public void setup() {
    index = mock(IncomingEdgeIndex.class);
    when(index.countOutgoing(any())).thenReturn(5L);
  }

  @Test
  public void testCountsEveryEdgeTheCleanupCannotRemove() {
    // Two edges have no source type or relationship, so no pair: they stop too.
    when(index.countOnce(any()))
        .thenReturn(
            counts(12, OWNED_BY, 4, FEATURE_TABLE_PLATFORMS, 3, UNKNOWN, 2, TERM_PARENT, 1));
    when(index.sample(any(), eq(Map.of("dataset", Set.of("OwnedBy"))), eq(false)))
        .thenReturn(
            List.of(
                edge("urn:li:mlFeatureTable:(urn:li:oldThing:f,a)", FEATURE_TABLE_PLATFORMS),
                // A second edge from the same field of the same entity is one sample.
                edge("urn:li:mlFeatureTable:(urn:li:oldThing:f,a)", FEATURE_TABLE_PLATFORMS),
                edge("urn:li:chart:b", UNKNOWN)));
    RetiredTombstoneRun run = run(false);

    GraphEdgeReferenceLookup lookup = lookup(true);
    RetiredReferenceFindings findings = lookup.find(run);

    assertEquals(lookup.level(), Level.SUPPORT);
    assertEquals(findings.found(), 8);
    assertEquals(
        findings.samples(),
        List.of(
            new RetiredReferenceFindings.Sample(
                "urn:li:mlFeatureTable:(urn:li:oldThing:f,a)", "mlFeatureTableKey.platform"),
            new RetiredReferenceFindings.Sample("urn:li:chart:b", null)));
    Map<String, String> report = run.getReport();
    assertTrue(
        report.get("incomingEdges.stopReason.0").startsWith("mlFeatureTable SourcePlatform (3): "));
    assertTrue(report.get("incomingEdges.stopReason.0").contains("key aspect"));
    assertTrue(
        report.get("incomingEdges.stopReason.1").startsWith("chart NoSuchRelationship (2): "));
    assertTrue(report.get("incomingEdges.stopReason.2").startsWith("glossaryTerm IsPartOf (1): "));
    assertEquals(report.get("count.outgoingEdges.found"), "5");
  }

  @Test
  public void testCascadeLetsKeyReferencesThrough() {
    when(index.countOnce(any()))
        .thenReturn(counts(9, OWNED_BY, 4, FEATURE_TABLE_PLATFORMS, 3, UNKNOWN, 2));

    RetiredReferenceFindings findings = lookup(true).find(run(true));

    assertEquals(findings.found(), 2);
    verify(index)
        .sample(
            any(),
            eq(Map.of("dataset", Set.of("OwnedBy"), "mlFeatureTable", Set.of("SourcePlatform"))),
            eq(false));
  }

  @Test
  public void testEdgesOutOfTheTypeAreCountedButAreNotReferences() {
    when(index.countOnce(any())).thenReturn(counts(4, OWNED_BY, 4));
    RetiredTombstoneRun run = run(false);

    RetiredReferenceFindings findings = lookup(true).find(run);

    assertEquals(findings.found(), 0);
    assertTrue(findings.samples().isEmpty());
    verify(index, never()).sample(any(), any(), anyBoolean());
    assertEquals(run.getReport().get("count.outgoingEdges.found"), "5");
    assertEquals(
        new RetiredReferenceLookupsCheck("referenceLookups", List.of(lookup(true)), Set.of())
            .skipReason(run(false)),
        Optional.empty());
  }

  /**
   * An edge into a schema field of an entity of the type holds a nested urn: no place removes it.
   */
  @Test
  public void testEdgesIntoUrnsThatNestTheTypeStop() {
    when(index.countOnce(any())).thenReturn(counts(4, OWNED_BY, 4));
    when(index.countNested(any())).thenReturn(2L);
    when(index.sampleNested(any()))
        .thenReturn(List.of(edge("urn:li:dataset:d", new Pair("dataset", "DownstreamOf"))));
    RetiredTombstoneRun run = run(false);

    RetiredReferenceFindings findings = lookup(true).find(run);

    assertEquals(findings.found(), 2);
    assertEquals(findings.samples().get(0).urn(), "urn:li:dataset:d");
    assertTrue(
        run.getReport()
            .get("incomingEdges.stopReason.0")
            .startsWith(GraphEdgeReferenceLookup.NESTED_PAIR + " (2): "));
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(run.getReport());
  }

  @Test
  public void testDoesNotLookWhenTheGraphIsNotOnElasticsearch() {
    RetiredReferenceFindings findings = lookup(false).find(run(false));

    assertEquals(findings.skipReason(), IncomingEdgeIndex.UNSUPPORTED_GRAPH_REASON);
    verify(index, never()).countOnce(any());
  }

  @Test
  public void testStopReasonsAreCapped() {
    Map<Pair, Long> byPair = new LinkedHashMap<>();
    for (int i = 0; i < RetiredRecordKeys.MAX_SAMPLES + 5; i++) {
      byPair.put(new Pair("chart", "NoSuchRelationship" + i), 1L);
    }
    when(index.countOnce(any())).thenReturn(new Counts(byPair.size(), byPair));
    RetiredTombstoneRun run = run(false);

    lookup(true).find(run);

    int last = RetiredRecordKeys.MAX_SAMPLES - 1;
    assertTrue(run.getReport().containsKey("incomingEdges.stopReason." + last));
    assertNull(run.getReport().get("incomingEdges.stopReason." + RetiredRecordKeys.MAX_SAMPLES));
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(run.getReport());
  }

  private GraphEdgeReferenceLookup lookup(boolean canRead) {
    when(index.canRead()).thenReturn(canRead);
    return new GraphEdgeReferenceLookup(index, FIELDS);
  }

  static RetiredTombstoneRun run(boolean cascade) {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        "run-1",
        RetiredTombstone.ofEntityType("oldThing", cascade),
        false,
        Map.of(),
        () -> true);
  }

  static IncomingEdge edge(String sourceUrn, Pair pair) {
    return new IncomingEdge(sourceUrn, pair.sourceType(), pair.relationshipType());
  }

  /** The total, then pairs and their counts, in order. */
  static Counts counts(long total, Object... pairsAndCounts) {
    Map<Pair, Long> byPair = new LinkedHashMap<>();
    for (int i = 0; i < pairsAndCounts.length; i += 2) {
      byPair.put((Pair) pairsAndCounts[i], ((Number) pairsAndCounts[i + 1]).longValue());
    }
    return new Counts(total, byPair);
  }
}

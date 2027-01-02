package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.FEATURE_TABLE_PLATFORMS;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.FIELDS;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.OWNED_BY;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.UNKNOWN;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.counts;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.edge;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.run;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RelationshipReferenceLookupTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private IncomingEdgeIndex index;

  @BeforeMethod
  public void setup() {
    index = mock(IncomingEdgeIndex.class);
    when(index.canRead()).thenReturn(true);
  }

  @Test
  public void testCountsTheEdgesTheCleanupRemoves() {
    when(index.countOnce(any()))
        .thenReturn(counts(10, OWNED_BY, 4, FEATURE_TABLE_PLATFORMS, 3, UNKNOWN, 2));
    when(index.sample(any(), eq(Map.of("dataset", Set.of("OwnedBy"))), eq(true)))
        .thenReturn(List.of(edge("urn:li:dataset:a", OWNED_BY)));

    RelationshipReferenceLookup lookup = lookup(true);
    RetiredReferenceFindings findings = lookup.find(run(false));

    assertEquals(lookup.level(), Level.WARN);
    assertEquals(lookup.id(), "relationships");
    assertEquals(findings.found(), 4);
    assertEquals(
        findings.samples(),
        List.of(new RetiredReferenceFindings.Sample("urn:li:dataset:a", "ownership.owners.owner")));
  }

  @Test
  public void testCascadeAddsTheKeyReferences() {
    when(index.countOnce(any()))
        .thenReturn(counts(10, OWNED_BY, 4, FEATURE_TABLE_PLATFORMS, 3, UNKNOWN, 2));

    assertEquals(lookup(true).find(run(true)).found(), 7);
  }

  @Test
  public void testNothingToRemoveIsNotSampled() {
    when(index.countOnce(any())).thenReturn(counts(2, UNKNOWN, 2));

    RetiredReferenceFindings findings = lookup(true).find(run(false));

    assertEquals(findings.found(), 0);
    verify(index, never()).sample(any(), any(), anyBoolean());
  }

  @Test
  public void testDoesNotLookWhenTheGraphIsNotOnElasticsearch() {
    RetiredReferenceFindings findings = lookup(false).find(run(false));

    assertEquals(findings.skipReason(), IncomingEdgeIndex.UNSUPPORTED_GRAPH_REASON);
    assertTrue(findings.samples().isEmpty());
    verify(index, never()).countOnce(any());
  }

  @Test
  public void testThePendingReferrersOfTheLastRunAreFoundOrKept() {
    when(index.countOnce(any())).thenReturn(counts(0));
    RemoveRetiredReferencesHandlerTest.FakePlace place =
        new RemoveRetiredReferencesHandlerTest.FakePlace("relationships")
            .known(
                referrer("urn:li:dataset:p1", Removal.EDIT, null),
                referrer("urn:li:dataset:p2", Removal.LEAVE, "required since the check"));
    Map<String, String> previous = new LinkedHashMap<>();
    previous.put("relationships.pending.0", "urn:li:dataset:p1 ownership");
    previous.put("relationships.pending.1", "urn:li:dataset:p2 ownership");
    // p3 no longer holds the type's urns.
    previous.put("relationships.pending.2", "urn:li:dataset:p3 ownership");
    previous.put("relationships.pending.3", "not a referrer");
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-2",
            RetiredTombstone.ofEntityType("oldThing", false),
            true,
            previous,
            () -> true);

    RetiredReferenceFindings findings =
        new RelationshipReferenceLookup(index, FIELDS, place).find(run);

    assertEquals(findings.found(), 1);
    assertEquals(
        findings.samples(),
        List.of(
            new RetiredReferenceFindings.Sample("urn:li:dataset:p1", "ownership.owners.owner")));
    assertEquals(findings.kept().found(), 2);
    assertEquals(
        findings.kept().samples(),
        List.of(
            new RetiredReferenceFindings.Sample("not a referrer", null),
            new RetiredReferenceFindings.Sample("urn:li:dataset:p2", "ownership.owners.owner")));
    assertEquals(
        run.getReport(),
        Map.of(
            "relationshipsKept.reason.0", "not a referrer: not <urn> <aspect>",
            "relationshipsKept.reason.1", "urn:li:dataset:p2 ownership: required since the check"));
  }

  @Test
  public void testWithNothingPendingNothingIsKept() {
    when(index.countOnce(any())).thenReturn(counts(0));

    RetiredReferenceFindings findings = lookup(true).find(run(false));

    assertEquals(findings.kept().found(), 0);
  }

  @Test
  public void testThePlaceMustHaveTheLookupsId() {
    expectThrows(
        IllegalArgumentException.class,
        () ->
            new RelationshipReferenceLookup(
                index, FIELDS, new RemoveRetiredReferencesHandlerTest.FakePlace("urnFields")));
  }

  private RelationshipReferenceLookup lookup(boolean canRead) {
    when(index.canRead()).thenReturn(canRead);
    return new RelationshipReferenceLookup(
        index, FIELDS, new RemoveRetiredReferencesHandlerTest.FakePlace("relationships"));
  }

  private static Referrer referrer(String urn, Removal removal, String reason) {
    return new Referrer(
        new AspectRef(UrnUtils.getUrn(urn), "ownership"),
        List.of("ownership.owners.owner"),
        List.of("/owners/*/owner"),
        removal,
        reason,
        null);
  }
}

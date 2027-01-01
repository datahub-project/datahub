package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class RetiredTombstoneRunTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone OLD_THING =
      RetiredTombstone.ofEntityType("oldThing", false);

  private static final Map<String, String> PREVIOUS =
      Map.of(
          "status", "REFERENCES_LEFT",
          "count.relationships.failed", "2",
          "relationships.pending.1", "urn:li:dataset:b ownership",
          "relationships.pending.0", "urn:li:dataset:a ownership",
          "urnFields.pending.0", "urn:li:chart:c chartInfo",
          // Not pending entries: a leading zero, and past the cap.
          "relationships.pending.01", "urn:li:dataset:x ownership",
          "relationships.pending.1000", "urn:li:dataset:y ownership");

  @Test
  public void testADeletingRunStartsWithTheLastRunsPendingReferrers() {
    RetiredTombstoneRun run = run(false);

    assertEquals(
        run.previousPending("relationships"),
        List.of("urn:li:dataset:a ownership", "urn:li:dataset:b ownership"));
    assertEquals(run.previousPending("urnFields"), List.of("urn:li:chart:c chartInfo"));
    assertTrue(run.previousPending("policies").isEmpty());
    assertEquals(
        run.getReport(),
        Map.of(
            "relationships.pending.0", "urn:li:dataset:a ownership",
            "relationships.pending.1", "urn:li:dataset:b ownership",
            "urnFields.pending.0", "urn:li:chart:c chartInfo"));
    assertTrue(run.hasPending());
  }

  @Test
  public void testAReportOnlyRunReadsThemButDoesNotCopyThem() {
    RetiredTombstoneRun run = run(true);

    assertEquals(run.previousPending("relationships").size(), 2);
    assertTrue(run.getReport().isEmpty());
    assertFalse(run.hasPending());
  }

  @Test
  public void testSetPendingReplacesOnlyItsStoresEntries() {
    RetiredTombstoneRun run = run(false);

    run.setPending("relationships", List.of("urn:li:dataset:b ownership"));

    assertEquals(
        run.getReport(),
        Map.of(
            "relationships.pending.0", "urn:li:dataset:b ownership",
            "urnFields.pending.0", "urn:li:chart:c chartInfo"));

    run.setPending("relationships", List.of());
    run.setPending("urnFields", List.of());

    assertTrue(run.getReport().isEmpty());
    assertFalse(run.hasPending());
  }

  @Test
  public void testTheRecordKeepsAtMostTheCap() {
    RetiredTombstoneRun run = run(false);
    List<String> tooMany =
        new ArrayList<>(
            Collections.nCopies(RetiredRecordKeys.MAX_PENDING + 1, "urn:li:dataset:a ownership"));

    expectThrows(IllegalArgumentException.class, () -> run.setPending("relationships", tooMany));
    expectThrows(
        IllegalArgumentException.class,
        () -> RetiredRecordKeys.pending("relationships", RetiredRecordKeys.MAX_PENDING));
    expectThrows(
        IllegalArgumentException.class, () -> RetiredRecordKeys.pending("relationships", -1));
  }

  @Test
  public void testAPendingEntryReadsBackAsTheAspectItNames() {
    AspectRef withSpaces =
        new AspectRef(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my table,PROD)"),
            "ownership");

    assertEquals(AspectRef.parse(withSpaces.toString()), withSpaces);
    assertNull(AspectRef.parse("urn:li:dataset:a"));
    assertNull(AspectRef.parse("urn:li:dataset:a "));
    assertNull(AspectRef.parse(" ownership"));
    assertNull(AspectRef.parse("not-a-urn ownership"));
  }

  private static RetiredTombstoneRun run(boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT, "run-2", OLD_THING, reportOnly, PREVIOUS, () -> true);
  }
}

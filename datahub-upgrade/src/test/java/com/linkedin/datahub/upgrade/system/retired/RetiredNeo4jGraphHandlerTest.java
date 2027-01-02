package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService.LabelCounts;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredNeo4jGraphHandlerTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final List<String> LABELS = List.of("OldThing", "oldThing");
  private static final LabelCounts NONE = new LabelCounts(0, 0);

  private Neo4jGraphService graphService;
  private final List<Long> pauses = new ArrayList<>();
  private int lockRenewals;
  private boolean lockHeld;

  @BeforeMethod
  public void setup() {
    graphService = mock(Neo4jGraphService.class);
    pauses.clear();
    lockRenewals = 0;
    lockHeld = true;
  }

  @Test
  public void testCountsThenDeletesEveryLabelAndCountsAgain() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(LABELS, List.of());
    when(graphService.countNodesWithLabels(LABELS)).thenReturn(new LabelCounts(5, 14));
    when(graphService.countNodesWithLabels(List.of())).thenReturn(NONE);
    when(graphService.deleteNodesWithLabel(eq("OldThing"), eq(2), any()))
        .thenReturn(new LabelCounts(2, 3));
    when(graphService.deleteNodesWithLabel(eq("oldThing"), eq(2), any()))
        .thenReturn(new LabelCounts(3, 11));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("oldThing", false), false);

    handler(2, 100).handle(run);

    assertEquals(
        run.getReport(),
        Map.of(
            "graphNodes.labels", "OldThing,oldThing",
            "count.graphNodes.found", "5",
            "count.graphEdges.found", "14",
            "count.graphNodes.deleted", "5",
            "count.graphEdges.deleted", "14",
            "count.graphNodes.failed", "0",
            "count.graphEdges.failed", "0"));
  }

  @Test
  public void testReportOnlyCountsAndDeletesNothing() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(LABELS);
    when(graphService.countNodesWithLabels(LABELS)).thenReturn(new LabelCounts(5, 14));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("oldThing", false), true);

    handler(2, 100).handle(run);

    verify(graphService, never()).deleteNodesWithLabel(any(), anyInt(), any());
    assertEquals(
        run.getReport(),
        Map.of(
            "graphNodes.labels", "OldThing,oldThing",
            "count.graphNodes.found", "5",
            "count.graphEdges.found", "14"));
  }

  @Test
  public void testATypeWithoutNodesRecordsZeros() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(List.of());
    when(graphService.countNodesWithLabels(List.of())).thenReturn(NONE);
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("oldThing", false), false);

    handler(2, 100).handle(run);

    verify(graphService, never()).deleteNodesWithLabel(any(), anyInt(), any());
    assertEquals(run.getReport().get("graphNodes.labels"), "none");
    assertEquals(run.getReport().get("count.graphNodes.deleted"), "0");
    assertEquals(run.getReport().get("count.graphEdges.failed"), "0");
  }

  @Test
  public void testFailsWhenNodesAreLeftAfterTheDelete() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(LABELS);
    when(graphService.countNodesWithLabels(LABELS))
        .thenReturn(new LabelCounts(5, 14), new LabelCounts(1, 2));
    when(graphService.deleteNodesWithLabel(any(), anyInt(), any()))
        .thenReturn(new LabelCounts(2, 6));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("oldThing", false), false);

    expectThrows(IllegalStateException.class, () -> handler(2, 100).handle(run));

    assertEquals(run.getReport().get("count.graphNodes.deleted"), "4");
    assertEquals(run.getReport().get("count.graphNodes.failed"), "1");
    assertEquals(run.getReport().get("count.graphEdges.failed"), "2");
  }

  @Test
  public void testPausesThenRenewsTheLockBetweenBatches() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(List.of("oldThing"));
    when(graphService.countNodesWithLabels(any())).thenReturn(NONE);
    when(graphService.deleteNodesWithLabel(eq("oldThing"), eq(2), any())).thenReturn(NONE);

    handler(2, 250).handle(run(RetiredTombstone.ofEntityType("oldThing", false), false));

    ArgumentCaptor<Runnable> betweenBatches = ArgumentCaptor.forClass(Runnable.class);
    verify(graphService).deleteNodesWithLabel(eq("oldThing"), eq(2), betweenBatches.capture());
    betweenBatches.getValue().run();
    betweenBatches.getValue().run();
    assertEquals(pauses, List.of(250L, 250L));
    assertEquals(lockRenewals, 2);
  }

  @Test
  public void testNoPauseWhenItIsZero() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(List.of("oldThing"));
    when(graphService.countNodesWithLabels(any())).thenReturn(NONE);
    when(graphService.deleteNodesWithLabel(eq("oldThing"), eq(2), any()))
        .thenAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(2).run();
              return new LabelCounts(2, 0);
            });

    handler(2, 0).handle(run(RetiredTombstone.ofEntityType("oldThing", false), false));

    assertTrue(pauses.isEmpty());
    assertEquals(lockRenewals, 1);
  }

  @Test
  public void testStopsWhenTheLockIsLostBetweenBatches() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(LABELS);
    when(graphService.countNodesWithLabels(LABELS)).thenReturn(new LabelCounts(5, 14));
    when(graphService.deleteNodesWithLabel(eq("OldThing"), eq(2), any()))
        .thenAnswer(
            invocation -> {
              // The first batch is done; another run takes the lock over before the second.
              lockHeld = false;
              invocation.<Runnable>getArgument(2).run();
              return new LabelCounts(4, 4);
            });
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("oldThing", false), false);

    expectThrows(RetiredEntitiesLockLostException.class, () -> handler(2, 100).handle(run));

    verify(graphService, never()).deleteNodesWithLabel(eq("oldThing"), anyInt(), any());
    assertEquals(lockRenewals, 1);
    assertFalse(run.getReport().containsKey("count.graphNodes.deleted"));
    assertFalse(run.getReport().containsKey("count.graphNodes.failed"));
  }

  @Test
  public void testAnInterruptedPauseStopsTheDelete() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(List.of("oldThing"));
    when(graphService.countNodesWithLabels(any())).thenReturn(NONE);
    when(graphService.deleteNodesWithLabel(eq("oldThing"), eq(2), any()))
        .thenAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(2).run();
              return NONE;
            });
    RetiredNeo4jGraphHandler handler =
        new RetiredNeo4jGraphHandler(
            graphService,
            2,
            100,
            millis -> {
              throw new InterruptedException();
            },
            run -> {});

    try {
      expectThrows(
          IllegalStateException.class,
          () -> handler.handle(run(RetiredTombstone.ofEntityType("oldThing", false), false)));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertEquals(lockRenewals, 0);
  }

  @Test
  public void testAnUnfinishedRolloutStopsTheDeleteBeforeAnyNode() {
    when(graphService.findLabelsIgnoringCase("oldThing")).thenReturn(List.of("oldThing"));
    when(graphService.countNodesWithLabels(any())).thenReturn(new LabelCounts(4, 4));
    RetiredNeo4jGraphHandler handler =
        new RetiredNeo4jGraphHandler(
            graphService,
            2,
            100,
            pauses::add,
            run -> {
              throw new RetiredTombstoneSkippedException("old pods are back");
            });
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("oldThing", false), false);

    expectThrows(RetiredTombstoneSkippedException.class, () -> handler.handle(run));

    verify(graphService, never()).deleteNodesWithLabel(any(), anyInt(), any());
    assertEquals(run.getReport().get("count.graphNodes.found"), "4");
  }

  @Test
  public void testAnAspectTombstoneLeavesTheGraphAlone() {
    RetiredTombstoneRun run =
        run(
            RetiredTombstone.ofAspect(
                "dataset", "oldAspect", List.of(), List.of("OldRelationship")),
            false);

    handler(2, 100).handle(run);

    verifyNoInteractions(graphService);
    assertTrue(run.getReport().isEmpty());
  }

  @Test
  public void testRejectsABatchSizeOrPauseOutOfRange() {
    expectThrows(IllegalArgumentException.class, () -> handler(0, 100));
    expectThrows(IllegalArgumentException.class, () -> handler(2, -1));
    assertEquals(handler(2, 0).id(), "deleteGraphEdges");
  }

  private RetiredNeo4jGraphHandler handler(int batchSize, long pauseMillis) {
    return new RetiredNeo4jGraphHandler(
        graphService, batchSize, pauseMillis, pauses::add, run -> {});
  }

  private RetiredTombstoneRun run(RetiredTombstone tombstone, boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        "run-1",
        tombstone,
        reportOnly,
        Map.of(),
        () -> {
          lockRenewals++;
          return lockHeld;
        });
  }
}

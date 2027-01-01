package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.mockito.ArgumentCaptor;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.core.CountResponse;
import org.opensearch.client.tasks.GetTaskResponse;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.BulkByScrollTask;
import org.opensearch.script.Script;
import org.opensearch.tasks.TaskInfo;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredSearchStoreHandlerTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final DeleteByQueryTarget TARGET =
      new DeleteByQueryTarget(
          SearchComponent.GRAPH,
          List.of("graph_service_v1"),
          QueryBuilders.termQuery("source.entityType", "constraint"));

  private ThrottledDeleteByQuery deleter;
  private final List<String> targetsAskedFor = new ArrayList<>();
  private int lockRenewals;
  private Consumer<RetiredTombstoneRun> rolloutRecheck;

  @BeforeMethod
  public void setup() {
    deleter = mock(ThrottledDeleteByQuery.class);
    targetsAskedFor.clear();
    lockRenewals = 0;
    rolloutRecheck = run -> {};
  }

  @Test
  public void testARolloutChangeSkipsTheTombstoneBeforeAnythingIsDeleted() {
    rolloutRecheck =
        run -> {
          throw new RetiredTombstoneSkippedException("a new rollout started");
        };
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), false);

    expectThrows(RetiredTombstoneSkippedException.class, () -> handler().handle(run));

    verify(deleter, never()).run(any(), any(), any(), any());
  }

  @Test
  public void testCountsThenDeletesAndRecordsTheCounts() {
    when(deleter.count(OP_CONTEXT, TARGET)).thenReturn(12L);
    when(deleter.run(eq(OP_CONTEXT), eq(TARGET), eq(ByQueryChange.DELETE), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(12, 0, 1));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), false);

    handler().handle(run);

    assertEquals(targetsAskedFor, List.of("constraint"));
    assertEquals(
        run.getReport(),
        Map.of(
            "graphEdges.indices", "graph_service_v1",
            "count.graphEdges.found", "12",
            "count.graphEdges.deleted", "12",
            "count.graphEdges.failed", "0"));
  }

  @Test
  public void testRenewsTheLockWhileTheDeleteRuns() {
    when(deleter.run(eq(OP_CONTEXT), eq(TARGET), eq(ByQueryChange.DELETE), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(0, 0, 1));

    handler().handle(run(RetiredTombstone.ofEntityType("constraint", false), false));

    ArgumentCaptor<Runnable> betweenPolls = ArgumentCaptor.forClass(Runnable.class);
    verify(deleter)
        .run(eq(OP_CONTEXT), eq(TARGET), eq(ByQueryChange.DELETE), betweenPolls.capture());
    betweenPolls.getValue().run();
    assertEquals(lockRenewals, 1);
  }

  @Test
  public void testDeletesEvenWhenTheCountFindsNothing() {
    when(deleter.count(OP_CONTEXT, TARGET)).thenReturn(0L);
    when(deleter.run(eq(OP_CONTEXT), eq(TARGET), eq(ByQueryChange.DELETE), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(3, 0, 1));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), false);

    handler().handle(run);

    assertEquals(run.getReport().get("count.graphEdges.found"), "0");
    assertEquals(run.getReport().get("count.graphEdges.deleted"), "3");
  }

  @Test
  public void testFailsWhenDocumentsStillMatchAfterTheRetries() {
    when(deleter.count(OP_CONTEXT, TARGET)).thenReturn(20L);
    when(deleter.run(eq(OP_CONTEXT), eq(TARGET), eq(ByQueryChange.DELETE), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(15, 5, 4));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), false);

    expectThrows(IllegalStateException.class, () -> handler().handle(run));

    assertEquals(run.getReport().get("count.graphEdges.deleted"), "15");
    assertEquals(run.getReport().get("count.graphEdges.failed"), "5");
  }

  @Test
  public void testReportOnlyCountsAndDeletesNothing() {
    when(deleter.count(OP_CONTEXT, TARGET)).thenReturn(7L);
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), true);

    handler().handle(run);

    verify(deleter, never()).run(any(), any(), any(), any());
    assertEquals(
        run.getReport(),
        Map.of("graphEdges.indices", "graph_service_v1", "count.graphEdges.found", "7"));
  }

  @Test
  public void testAnAspectTombstoneLeavesTheStoreAlone() {
    RetiredTombstoneRun run =
        run(
            RetiredTombstone.ofAspect("dataset", "oldAspect", List.of("oldField"), List.of()),
            false);

    handler().handle(run);

    verifyNoInteractions(deleter);
    assertTrue(targetsAskedFor.isEmpty());
    assertTrue(run.getReport().isEmpty());
  }

  @Test
  public void testATargetWithoutIndicesIsRecordedAsNone() {
    DeleteByQueryTarget none =
        new DeleteByQueryTarget(SearchComponent.GRAPH, List.of(), QueryBuilders.matchAllQuery());
    when(deleter.run(eq(OP_CONTEXT), eq(none), eq(ByQueryChange.DELETE), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(0, 0, 0));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), false);

    new RetiredSearchStoreHandler(
            "deleteGraphEdges",
            "graphEdges",
            (op, type) -> none,
            ByQueryChange.DELETE,
            deleter,
            rolloutRecheck)
        .handle(run);

    assertEquals(run.getReport().get("graphEdges.indices"), "none");
    assertEquals(run.getReport().get("count.graphEdges.found"), "0");
    assertEquals(run.getReport().get("count.graphEdges.deleted"), "0");
  }

  @Test
  public void testAnUpdateRunsItsChangeAndRecordsTheDocumentsItUpdated() {
    ByQueryChange clearVia = ByQueryChange.update(new Script("ctx._source.remove('via')"));
    when(deleter.count(OP_CONTEXT, TARGET)).thenReturn(4L);
    when(deleter.run(eq(OP_CONTEXT), eq(TARGET), eq(clearVia), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(4, 0, 1));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), false);

    new RetiredSearchStoreHandler(
            "clearGraphVia", "graphVia", (op, type) -> TARGET, clearVia, deleter, rolloutRecheck)
        .handle(run);

    verify(deleter, never()).run(any(), any(), eq(ByQueryChange.DELETE), any());
    assertEquals(
        run.getReport(),
        Map.of(
            "graphVia.indices", "graph_service_v1",
            "count.graphVia.found", "4",
            "count.graphVia.deleted", "4",
            "count.graphVia.failed", "0"));
  }

  private RetiredSearchStoreHandler handler(ThrottledDeleteByQuery runner) {
    return new RetiredSearchStoreHandler(
        "deleteGraphEdges",
        "graphEdges",
        (op, type) -> TARGET,
        ByQueryChange.DELETE,
        runner,
        rolloutRecheck);
  }

  private RetiredTombstoneRun run(SearchClientShim<?> client, RetiredTombstone tombstone) {
    return new RetiredTombstoneRun(
        TestOperationContexts.withFixedSearchClient(OP_CONTEXT, client),
        "run-1",
        tombstone,
        false,
        Map.of(),
        () -> true);
  }

  private static void counts(SearchClientShim<?> client, long first, long... rest)
      throws IOException {
    CountResponse firstResponse = countResponse(first);
    CountResponse[] others = new CountResponse[rest.length];
    for (int i = 0; i < rest.length; i++) {
      others[i] = countResponse(rest[i]);
    }
    when(client.count(any(), any(CountRequest.class), any())).thenReturn(firstResponse, others);
  }

  private static CountResponse countResponse(long count) {
    CountResponse response = mock(CountResponse.class);
    when(response.getCount()).thenReturn(count);
    return response;
  }

  /** A delete-by-query task that has deleted {@code deleted} documents. */
  private static GetTaskResponse task(boolean completed, long deleted) {
    BulkByScrollTask.Status status =
        new BulkByScrollTask.Status(
            null, deleted, 0, 0, deleted, 1, 0, 0, 0, 0, TimeValue.ZERO, -1f, null, TimeValue.ZERO);
    TaskInfo info =
        new TaskInfo(
            new TaskId("node-1", 42),
            "transport",
            "indices:data/write/delete/byquery",
            null,
            status,
            1,
            1,
            true,
            false,
            TaskId.EMPTY_TASK_ID,
            Map.of(),
            null);
    return new GetTaskResponse(completed, info);
  }

  private RetiredSearchStoreHandler handler() {
    return new RetiredSearchStoreHandler(
        "deleteGraphEdges",
        "graphEdges",
        (opContext, entityType) -> {
          targetsAskedFor.add(entityType);
          return TARGET;
        },
        ByQueryChange.DELETE,
        deleter,
        rolloutRecheck);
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
          return true;
        });
  }
}

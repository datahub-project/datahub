package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryJob;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.mockito.ArgumentCaptor;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.script.Script;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredAspectStoreHandlerTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final ByQueryChange CLEAR =
      ByQueryChange.update(new Script("ctx._source.remove('oldField')"));
  private static final DeleteByQueryTarget V2 =
      new DeleteByQueryTarget(
          SearchComponent.SEARCH_V2,
          List.of("datasetindex_v2", "datasetindex_v2_1712345678901"),
          QueryBuilders.existsQuery("oldField"));
  private static final DeleteByQueryTarget V3 =
      new DeleteByQueryTarget(
          SearchComponent.SEARCH_V3,
          List.of("primary_search_v3", "datasetindex_v2"),
          QueryBuilders.existsQuery("_aspects.oldAspect"));

  // The test registry's dataset declares the search field "name" (datasetProperties) and the
  // relationship "DownstreamOf" (upstreamLineage), so a retired aspect that lists them keeps them.
  private static final RetiredTombstone OLD_ASPECT =
      RetiredTombstone.ofAspect(
          "dataset", "oldAspect", List.of("oldField", "name"), List.of("OldRel", "DownstreamOf"));

  private ThrottledDeleteByQuery runner;
  private final List<List<String>> namesGiven = new ArrayList<>();
  private int lockRenewals;

  @BeforeMethod
  public void setup() {
    runner = mock(ThrottledDeleteByQuery.class);
    namesGiven.clear();
    lockRenewals = 0;
  }

  @Test
  public void testRunsEveryJobWithoutTheSharedNamesAndRecordsTheCounts() {
    when(runner.count(OP_CONTEXT, V2)).thenReturn(3L);
    when(runner.count(OP_CONTEXT, V3)).thenReturn(2L);
    when(runner.run(eq(OP_CONTEXT), eq(V2), eq(CLEAR), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(3, 0, 1));
    when(runner.run(eq(OP_CONTEXT), eq(V3), eq(CLEAR), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(2, 0, 2));
    RetiredTombstoneRun run = run(OLD_ASPECT, false);

    handler(RetiredAspectStoreHandler.Names.SEARCH_FIELDS, List.of(V2, V3)).handle(run);

    assertEquals(namesGiven.size(), 1);
    assertEquals(namesGiven.get(0), List.of("oldField"));
    assertEquals(
        run.getReport(),
        Map.of(
            "searchFields.names", "oldField",
            "searchFields.sharedKept", "name",
            "searchFields.indices",
                "datasetindex_v2,datasetindex_v2_1712345678901,primary_search_v3",
            "count.searchFields.found", "5",
            "count.searchFields.deleted", "5",
            "count.searchFields.failed", "0"));
  }

  @Test
  public void testRelationshipsAnotherAspectDeclaresAreKept() {
    RetiredTombstoneRun run = run(OLD_ASPECT, true);

    handler(RetiredAspectStoreHandler.Names.RELATIONSHIPS, List.of()).handle(run);

    assertEquals(namesGiven.get(0), List.of("OldRel"));
    assertEquals(run.getReport().get("graphEdges.names"), "OldRel");
    assertNull(run.getReport().get("count.graphEdges.skipped"));
    assertEquals(run.getReport().get("graphEdges.sharedKept"), "DownstreamOf");
  }

  @Test
  public void testReportOnlyCountsAndChangesNothing() {
    when(runner.count(OP_CONTEXT, V2)).thenReturn(4L);
    RetiredTombstoneRun run = run(OLD_ASPECT, true);

    handler(RetiredAspectStoreHandler.Names.SEARCH_FIELDS, List.of(V2)).handle(run);

    verify(runner, never()).run(any(), any(), any(), any());
    assertEquals(run.getReport().get("count.searchFields.found"), "4");
    assertFalse(run.getReport().containsKey("count.searchFields.deleted"));
    assertFalse(run.getReport().containsKey("count.searchFields.failed"));
  }

  @Test
  public void testRenewsTheLockWhileAJobRuns() {
    when(runner.run(eq(OP_CONTEXT), eq(V2), eq(CLEAR), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(0, 0, 1));

    handler(RetiredAspectStoreHandler.Names.SEARCH_FIELDS, List.of(V2))
        .handle(run(OLD_ASPECT, false));

    ArgumentCaptor<Runnable> betweenPolls = ArgumentCaptor.forClass(Runnable.class);
    verify(runner).run(eq(OP_CONTEXT), eq(V2), eq(CLEAR), betweenPolls.capture());
    betweenPolls.getValue().run();
    assertEquals(lockRenewals, 1);
  }

  @Test
  public void testRunsTheOtherJobsThenFailsWhenDocumentsStillMatch() {
    when(runner.run(eq(OP_CONTEXT), eq(V2), eq(CLEAR), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(6, 4, 4));
    when(runner.run(eq(OP_CONTEXT), eq(V3), eq(CLEAR), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(2, 0, 1));
    RetiredTombstoneRun run = run(OLD_ASPECT, false);

    expectThrows(
        IllegalStateException.class,
        () -> handler(RetiredAspectStoreHandler.Names.SEARCH_FIELDS, List.of(V2, V3)).handle(run));

    verify(runner).run(eq(OP_CONTEXT), eq(V3), eq(CLEAR), any());
    assertEquals(run.getReport().get("count.searchFields.deleted"), "8");
    assertEquals(run.getReport().get("count.searchFields.failed"), "4");
  }

  @Test
  public void testAStoreFoundByTheAspectNameRecordsNoNames() {
    when(runner.run(eq(OP_CONTEXT), eq(V2), eq(CLEAR), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(1, 0, 1));
    RetiredTombstoneRun run = run(OLD_ASPECT, false);

    handler(RetiredAspectStoreHandler.Names.NONE, List.of(V2)).handle(run);

    assertTrue(run.getReport().keySet().stream().noneMatch(key -> key.contains("names")));
    assertNull(run.getReport().get("count.systemMetadata.skipped"));
    assertEquals(run.getReport().get("count.systemMetadata.deleted"), "1");
  }

  @Test
  public void testNoJobsAndNoSharedNamesAreRecordedAsNone() {
    RetiredTombstoneRun run =
        run(RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of()), false);

    handler(RetiredAspectStoreHandler.Names.SEARCH_FIELDS, List.of()).handle(run);

    assertEquals(
        run.getReport(),
        Map.of(
            "searchFields.names", "none",
            "searchFields.indices", "none",
            "count.searchFields.found", "0",
            "count.searchFields.deleted", "0",
            "count.searchFields.failed", "0"));
  }

  @Test
  public void testAnEntityTypeTombstoneIsPassedOver() {
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("constraint", false), false);

    handler(RetiredAspectStoreHandler.Names.SEARCH_FIELDS, List.of(V2)).handle(run);

    verifyNoInteractions(runner);
    assertTrue(namesGiven.isEmpty());
    assertTrue(run.getReport().isEmpty());
  }

  private RetiredAspectStoreHandler handler(
      RetiredAspectStoreHandler.Names names, List<DeleteByQueryTarget> targets) {
    String store =
        switch (names) {
          case SEARCH_FIELDS -> "searchFields";
          case RELATIONSHIPS -> "graphEdges";
          case NONE -> "systemMetadata";
        };
    return new RetiredAspectStoreHandler(
        "clear",
        store,
        names,
        (opContext, tombstone, own) -> {
          namesGiven.add(own);
          return targets.stream().map(target -> new ByQueryJob(target, CLEAR)).toList();
        },
        runner,
        checked -> {});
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

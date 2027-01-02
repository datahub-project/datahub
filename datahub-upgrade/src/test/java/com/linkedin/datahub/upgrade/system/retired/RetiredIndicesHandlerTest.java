package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices.Family.ENTITY;
import static com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices.Family.TIMESERIES;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices.OwnIndex;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredIndicesHandlerTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final List<OwnIndex> OWN =
      List.of(
          new OwnIndex(TIMESERIES, "acme_constraint_statsaspect_v1"),
          new OwnIndex(ENTITY, "acme_constraintindex_v2_1712345678901"));

  private RetiredEntityTypeIndices indices;
  private RolloutFinishedCheck rolloutFinishedCheck;

  @BeforeMethod
  public void setup() {
    indices = mock(RetiredEntityTypeIndices.class);
    rolloutFinishedCheck = mock(RolloutFinishedCheck.class);
    when(rolloutFinishedCheck.recheck(any())).thenReturn(Optional.empty());
    // Turns the stubbed recheck's reason into the skip, as the real check does.
    doCallRealMethod().when(rolloutFinishedCheck).requireStillFinished(any());
  }

  @Test
  public void testDropsTheTypesIndicesAndRecordsThem() {
    when(indices.find(OP_CONTEXT, "constraint"))
        .thenReturn(new RetiredEntityTypeIndices.Found(OWN, List.of()));
    when(indices.drop(OP_CONTEXT, OWN))
        .thenReturn(
            new RetiredEntityTypeIndices.Dropped(
                List.of("acme_constraint_statsaspect_v1", "acme_constraintindex_v2_1712345678901"),
                Map.of()));
    RetiredTombstoneRun run = run(CONSTRAINT, false);

    handler().handle(run);

    verify(rolloutFinishedCheck).recheck(run);
    assertEquals(
        run.getReport(),
        Map.of(
            "count.indices.found", "2",
            "count.indices.deleted", "2",
            "count.indices.failed", "0",
            "indices.dropped",
                "acme_constraint_statsaspect_v1,acme_constraintindex_v2_1712345678901"));
  }

  @Test
  public void testStopsBeforeDroppingWhenTheRolloutChanged() {
    when(indices.find(OP_CONTEXT, "constraint"))
        .thenReturn(new RetiredEntityTypeIndices.Found(OWN, List.of()));
    RetiredTombstoneRun run = run(CONSTRAINT, false);
    when(rolloutFinishedCheck.recheck(run))
        .thenReturn(Optional.of("Deployment datahub-gms started a new rollout"));

    RetiredTombstoneSkippedException e =
        expectThrows(RetiredTombstoneSkippedException.class, () -> handler().handle(run));

    assertEquals(e.getReason(), "Deployment datahub-gms started a new rollout");
    // Rechecked right before the drop, so nothing is dropped.
    verify(indices, never()).drop(any(), any());
    assertFalse(run.getReport().containsKey("count.indices.deleted"));
  }

  @Test
  public void testReportOnlyListsWhatItWouldDropWithoutRechecking() {
    when(indices.find(OP_CONTEXT, "constraint"))
        .thenReturn(new RetiredEntityTypeIndices.Found(OWN, List.of("acme_foo_other")));
    RetiredTombstoneRun run = run(CONSTRAINT, true);

    handler().handle(run);

    verify(rolloutFinishedCheck, never()).recheck(any());
    verify(indices, never()).drop(any(), any());
    assertEquals(
        run.getReport(),
        Map.of(
            "count.indices.found", "2",
            "indices.ignored", "acme_foo_other",
            "indices.wouldDrop",
                "acme_constraint_statsaspect_v1,acme_constraintindex_v2_1712345678901"));
  }

  @Test
  public void testAnIndexThatCannotBeDroppedFailsTheTombstone() {
    when(indices.find(OP_CONTEXT, "constraint"))
        .thenReturn(new RetiredEntityTypeIndices.Found(OWN, List.of()));
    when(indices.drop(OP_CONTEXT, OWN))
        .thenReturn(
            new RetiredEntityTypeIndices.Dropped(
                List.of("acme_constraint_statsaspect_v1"),
                Map.of("acme_constraintindex_v2_1712345678901", "cluster blocked")));
    RetiredTombstoneRun run = run(CONSTRAINT, false);

    expectThrows(IllegalStateException.class, () -> handler().handle(run));

    assertEquals(run.getReport().get("count.indices.deleted"), "1");
    assertEquals(run.getReport().get("count.indices.failed"), "1");
    assertEquals(run.getReport().get("indices.dropped"), "acme_constraint_statsaspect_v1");
    assertEquals(
        run.getReport().get("indices.notDropped"),
        "acme_constraintindex_v2_1712345678901: cluster blocked");
  }

  @Test
  public void testNoIndexLeftIsRecordedAsNone() {
    when(indices.find(OP_CONTEXT, "constraint"))
        .thenReturn(new RetiredEntityTypeIndices.Found(List.of(), List.of()));
    when(indices.drop(OP_CONTEXT, List.of()))
        .thenReturn(new RetiredEntityTypeIndices.Dropped(List.of(), Map.of()));
    RetiredTombstoneRun run = run(CONSTRAINT, false);

    handler().handle(run);

    assertEquals(run.getReport().get("count.indices.found"), "0");
    assertEquals(run.getReport().get("count.indices.deleted"), "0");
    assertEquals(run.getReport().get("indices.dropped"), "none");
  }

  @Test
  public void testAnAspectTombstoneDropsTheAspectsTimeseriesIndex() {
    List<OwnIndex> own =
        List.of(
            new OwnIndex(TIMESERIES, "acme_dataset_oldaspectaspect_v1"),
            new OwnIndex(TIMESERIES, "acme_dataset_oldaspectaspect_v1_1712345678901"));
    when(indices.findTimeseries(OP_CONTEXT, "dataset", "oldAspect"))
        .thenReturn(new RetiredEntityTypeIndices.Found(own, List.of()));
    when(indices.drop(OP_CONTEXT, own))
        .thenReturn(
            new RetiredEntityTypeIndices.Dropped(
                List.of(
                    "acme_dataset_oldaspectaspect_v1",
                    "acme_dataset_oldaspectaspect_v1_1712345678901"),
                Map.of()));
    RetiredTombstoneRun run =
        run(RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of()), false);

    handler().handle(run);

    verify(rolloutFinishedCheck).recheck(run);
    verify(indices, never()).find(any(), any());
    assertEquals(run.getReport().get("count.indices.found"), "2");
    assertEquals(run.getReport().get("count.indices.deleted"), "2");
    assertEquals(
        run.getReport().get("indices.dropped"),
        "acme_dataset_oldaspectaspect_v1,acme_dataset_oldaspectaspect_v1_1712345678901");
  }

  @Test
  public void testAnAspectWhoseIndexCannotBeDroppedFailsTheTombstone() {
    List<OwnIndex> own = List.of(new OwnIndex(TIMESERIES, "acme_dataset_oldaspectaspect_v1"));
    when(indices.findTimeseries(OP_CONTEXT, "dataset", "oldAspect"))
        .thenReturn(new RetiredEntityTypeIndices.Found(own, List.of()));
    when(indices.drop(OP_CONTEXT, own))
        .thenReturn(
            new RetiredEntityTypeIndices.Dropped(
                List.of(), Map.of("acme_dataset_oldaspectaspect_v1", "cluster blocked")));
    RetiredTombstoneRun run =
        run(RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of()), false);

    expectThrows(IllegalStateException.class, () -> handler().handle(run));

    assertEquals(run.getReport().get("count.indices.deleted"), "0");
    assertEquals(run.getReport().get("count.indices.failed"), "1");
  }

  private RetiredIndicesHandler handler() {
    return new RetiredIndicesHandler(indices, rolloutFinishedCheck);
  }

  private static RetiredTombstoneRun run(RetiredTombstone tombstone, boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT, "run-1", tombstone, reportOnly, Map.of(), () -> true);
  }
}

package com.linkedin.datahub.upgrade.system.versioning;

import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PartitionedStream;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair.Outcome;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair.Result;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatcher;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** The scan, counters, checkpoints and completion marker of the version set latest repair. */
public class RepairVersionSetLatestStepTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private static final Urn SET_1 = UrnUtils.getUrn("urn:li:versionSet:(set-1,dataset)");
  private static final Urn SET_2 = UrnUtils.getUrn("urn:li:versionSet:(set-2,dataset)");
  private static final Urn SET_3 = UrnUtils.getUrn("urn:li:versionSet:(set-3,dataset)");

  private EntityService<?> entityService;
  private AspectDao aspectDao;
  private VersionSetLatestRepair repair;
  private UpgradeContext context;
  private Upgrade upgrade;
  private List<RestoreIndicesArgs> scans;

  @BeforeMethod
  public void setUp() {
    entityService = mock(EntityService.class);
    aspectDao = mock(AspectDao.class);
    repair = mock(VersionSetLatestRepair.class);
    context = mock(UpgradeContext.class);
    upgrade = mock(Upgrade.class);
    when(context.upgrade()).thenReturn(upgrade);
    when(context.report()).thenReturn(mock(UpgradeReport.class));
    when(context.opContext()).thenReturn(OP_CONTEXT);
    when(upgrade.getUpgradeResult(any(), any(), any())).thenReturn(Optional.empty());
    scans = new ArrayList<>();
  }

  private RepairVersionSetLatestStep step(int batchSize, boolean reprocess) {
    return new RepairVersionSetLatestStep(
        OP_CONTEXT, entityService, aspectDao, repair, batchSize, 0, 0, reprocess);
  }

  private RepairVersionSetLatestStep step() {
    return step(100, false);
  }

  /**
   * The SQL scan returns one versionSetProperties row per set, in this order, and, like the DAO,
   * resumes at the cursor: from {@code lastUrn} on, and past it when {@code lastAspect} is the
   * scanned aspect.
   */
  @SuppressWarnings("unchecked")
  private void rows(Urn... sets) {
    when(aspectDao.streamAspectBatches(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any(Function.class)))
        .thenAnswer(
            invocation -> {
              final RestoreIndicesArgs args = invocation.getArgument(1);
              scans.add(args);
              final List<EbeanAspectV2> rows = new ArrayList<>();
              for (Urn set : sets) {
                if (Boolean.TRUE.equals(args.urnBasedPagination())
                    && args.lastUrn() != null
                    && !args.lastUrn().isEmpty()) {
                  final int cmp = set.toString().compareTo(args.lastUrn());
                  final boolean pastLastAspect =
                      args.lastAspect() == null
                          || args.lastAspect().isEmpty()
                          || VERSION_SET_PROPERTIES_ASPECT_NAME.compareTo(args.lastAspect()) > 0;
                  if (cmp < 0 || (cmp == 0 && !pastLastAspect)) {
                    continue;
                  }
                }
                rows.add(
                    new EbeanAspectV2(
                        set.toString(),
                        VERSION_SET_PROPERTIES_ASPECT_NAME,
                        0,
                        "{}",
                        new Timestamp(0),
                        "urn:li:corpuser:datahub",
                        null,
                        null));
              }
              final Function<PartitionedStream<EbeanAspectV2>, Object> consumer =
                  invocation.getArgument(2);
              return consumer.apply(
                  PartitionedStream.<EbeanAspectV2>builder().delegateStream(rows.stream()).build());
            });
  }

  private static Result result(Outcome outcome) {
    return new Result(
        outcome,
        outcome == Outcome.REPAIRED,
        outcome == Outcome.REPAIRED ? 2 : 0,
        outcome == Outcome.FAILED ? "still inconsistent" : null);
  }

  @SuppressWarnings("unchecked")
  private Map<String, String> finalResult(DataHubUpgradeState state) {
    final ArgumentCaptor<Map<String, String>> captor = ArgumentCaptor.forClass(Map.class);
    verify(upgrade)
        .setUpgradeResult(
            any(), eq(step().getUpgradeIdUrn()), eq(entityService), eq(state), captor.capture());
    return captor.getValue();
  }

  @Test
  public void scansVersionSetPropertiesRows() {
    rows();

    final UpgradeStepResult result =
        new RepairVersionSetLatestStep(
                OP_CONTEXT, entityService, aspectDao, repair, 7, 0, 1000, false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(scans.size(), 1);
    final RestoreIndicesArgs args = scans.get(0);
    assertEquals(args.aspectNames(), List.of(VERSION_SET_PROPERTIES_ASPECT_NAME));
    assertEquals(args.urnLike(), "urn:li:versionSet:%");
    assertEquals(args.batchSize(), 7);
    assertEquals(args.limit(), 1000);
    assertFalse(args.urnBasedPagination());
  }

  /** H1: a HEAD set is counted, never failed. */
  @Test
  public void headSetIsSkippedAndCounted() {
    rows(SET_1, SET_2);
    when(repair.repair(any(), eq(SET_1))).thenReturn(result(Outcome.HEAD_SKIPPED));
    when(repair.repair(any(), eq(SET_2))).thenReturn(result(Outcome.HEALTHY));

    final UpgradeStepResult result = step().executable().apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    final Map<String, String> counters = finalResult(DataHubUpgradeState.SUCCEEDED);
    assertEquals(counters.get("scanned"), "2");
    assertEquals(counters.get("headSetsSkipped"), "1");
    assertEquals(counters.get("healthy"), "1");
    assertEquals(counters.get("failed"), "0");
  }

  /** U14: a set that throws is counted as failed and the scan goes on. */
  @Test
  public void failingSetDoesNotBlockOthers() {
    rows(SET_1, SET_2);
    when(repair.repair(any(), eq(SET_1))).thenThrow(new IllegalStateException("boom"));
    when(repair.repair(any(), eq(SET_2))).thenReturn(result(Outcome.REPAIRED));

    final UpgradeStepResult result = step().executable().apply(context);

    verify(repair).repair(any(), eq(SET_2));
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    final Map<String, String> counters = finalResult(DataHubUpgradeState.FAILED);
    assertEquals(counters.get("failed"), "1");
    assertEquals(counters.get("repaired"), "1");
    assertEquals(counters.get("pointerMoved"), "1");
    assertEquals(counters.get("flagsWritten"), "2");
  }

  /** U15: a set the repair could not fix leaves the step FAILED, so it reruns. */
  @Test
  public void verifyFailureCountsSetAsFailed() {
    rows(SET_1, SET_2, SET_3);
    when(repair.repair(any(), eq(SET_1))).thenReturn(result(Outcome.FAILED));
    when(repair.repair(any(), eq(SET_2))).thenReturn(result(Outcome.EMPTY));
    when(repair.repair(any(), eq(SET_3))).thenReturn(result(Outcome.HEALTHY));

    final UpgradeStepResult result = step().executable().apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    final Map<String, String> counters = finalResult(DataHubUpgradeState.FAILED);
    assertEquals(counters.get("failed"), "1");
    assertEquals(counters.get("emptySets"), "1");
    assertEquals(counters.get("healthy"), "1");
    verify(upgrade, never())
        .setUpgradeResult(any(), any(), any(), eq(DataHubUpgradeState.SUCCEEDED), any());
  }

  /** A saved checkpoint: the last set scanned and the counters so far. */
  private static ArgumentMatcher<Map<String, String>> checkpoint(
      Urn lastUrn, String scanned, String failed) {
    return map ->
        map != null
            && lastUrn.toString().equals(map.get("lastUrn"))
            && scanned.equals(map.get("scanned"))
            && failed.equals(map.get("failed"));
  }

  /** U13: progress is saved after each batch, and the next run resumes from it. */
  @Test
  public void checkpointsAndResumes() {
    rows(SET_1, SET_2);
    when(repair.repair(any(), any())).thenReturn(result(Outcome.HEALTHY));

    step(1, false).executable().apply(context);

    verify(upgrade)
        .setUpgradeResult(
            any(),
            eq(step().getUpgradeIdUrn()),
            eq(entityService),
            eq(DataHubUpgradeState.IN_PROGRESS),
            argThat(checkpoint(SET_1, "1", "0")));
    verify(upgrade)
        .setUpgradeResult(
            any(),
            eq(step().getUpgradeIdUrn()),
            eq(entityService),
            eq(DataHubUpgradeState.IN_PROGRESS),
            argThat(checkpoint(SET_2, "2", "0")));

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenReturn(
            Optional.of(
                new DataHubUpgradeResult()
                    .setState(DataHubUpgradeState.IN_PROGRESS)
                    .setResult(new StringMap(Map.of("lastUrn", SET_1.toString(), "failed", "1")))));
    final UpgradeStepResult resumedResult = step(1, false).executable().apply(context);

    final RestoreIndicesArgs resumed = scans.get(1);
    assertTrue(resumed.urnBasedPagination());
    assertEquals(resumed.lastUrn(), SET_1.toString());
    assertEquals(resumed.lastAspect(), VERSION_SET_PROPERTIES_ASPECT_NAME, "starts after SET_1");
    // A set that failed before the interruption still fails the resumed run, so it reruns.
    assertEquals(resumedResult.result(), DataHubUpgradeState.FAILED);
  }

  /**
   * A resumed run starts after the last set the interrupted run saved, so that set is neither
   * repaired nor counted again, and its counters continue the interrupted run's.
   */
  @Test
  public void resumeDoesNotRecountTheLastSavedSet() {
    rows(SET_1, SET_2);
    when(repair.repair(any(), eq(SET_1))).thenReturn(result(Outcome.FAILED));
    when(repair.repair(any(), eq(SET_2))).thenReturn(result(Outcome.HEALTHY));
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenReturn(
            Optional.of(
                new DataHubUpgradeResult()
                    .setState(DataHubUpgradeState.IN_PROGRESS)
                    .setResult(
                        new StringMap(
                            Map.of("lastUrn", SET_1.toString(), "scanned", "1", "failed", "1")))));

    final UpgradeStepResult result = step().executable().apply(context);

    verify(repair, never()).repair(any(), eq(SET_1));
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    final Map<String, String> counters = finalResult(DataHubUpgradeState.FAILED);
    assertEquals(counters.get("failed"), "1", counters.toString());
    assertEquals(counters.get("scanned"), "2", counters.toString());
    assertEquals(counters.get("healthy"), "1", counters.toString());
  }

  /** A failed run scans everything again; only IN_PROGRESS carries a cursor. */
  @Test
  public void failedRunRescansFromStart() {
    rows(SET_1);
    when(repair.repair(any(), any())).thenReturn(result(Outcome.HEALTHY));
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenReturn(
            Optional.of(
                new DataHubUpgradeResult()
                    .setState(DataHubUpgradeState.FAILED)
                    .setResult(new StringMap(Map.of("lastUrn", SET_1.toString())))));

    step().executable().apply(context);

    assertFalse(scans.get(0).urnBasedPagination());
    assertNull(scans.get(0).lastUrn());
  }

  /** Reprocess ignores the cursor. */
  @Test
  public void reprocessIgnoresCursor() {
    rows(SET_1);
    when(repair.repair(any(), any())).thenReturn(result(Outcome.HEALTHY));
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenReturn(
            Optional.of(
                new DataHubUpgradeResult()
                    .setState(DataHubUpgradeState.IN_PROGRESS)
                    .setResult(new StringMap(Map.of("lastUrn", SET_1.toString())))));

    step(100, true).executable().apply(context);

    assertFalse(scans.get(0).urnBasedPagination());
    assertNull(scans.get(0).lastUrn());
  }

  /** U17: only a SUCCEEDED run skips, unless reprocess is on. */
  @Test
  public void skipsAfterSucceededUnlessReprocess() {
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenReturn(
            Optional.of(new DataHubUpgradeResult().setState(DataHubUpgradeState.SUCCEEDED)));
    assertTrue(step().skip(context));
    assertFalse(step(100, true).skip(context));

    for (DataHubUpgradeState state :
        List.of(
            DataHubUpgradeState.FAILED,
            DataHubUpgradeState.IN_PROGRESS,
            DataHubUpgradeState.ABORTED)) {
      when(upgrade.getUpgradeResult(any(), any(), any()))
          .thenReturn(Optional.of(new DataHubUpgradeResult().setState(state)));
      assertFalse(step().skip(context), state.toString());
    }

    when(upgrade.getUpgradeResult(any(), any(), any())).thenReturn(Optional.empty());
    assertFalse(step().skip(context));
  }

  @Test
  public void isOptional() {
    assertTrue(step().isOptional());
  }

  @Test
  public void constructorRejectsBadSettings() {
    expectThrows(IllegalArgumentException.class, () -> step(0, false));
    expectThrows(
        IllegalArgumentException.class,
        () ->
            new RepairVersionSetLatestStep(
                OP_CONTEXT, entityService, aspectDao, repair, 100, -1, 0, false));
  }

  @Test
  public void noRowsSucceeds() {
    rows();

    final UpgradeStepResult result = step().executable().apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(repair, never()).repair(any(), any());
    verify(upgrade, times(1))
        .setUpgradeResult(any(), any(), any(), eq(DataHubUpgradeState.SUCCEEDED), any());
    verify(upgrade, never())
        .setUpgradeResult(any(), any(), any(), eq(DataHubUpgradeState.IN_PROGRESS), isNull());
  }
}

package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.upgrade.RetiredCleanupReport;
import com.linkedin.upgrade.RetiredCleanupStatus;
import com.linkedin.upgrade.RetiredTombstoneCleanupState;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DeleteRetiredEntitiesStepTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final String RUN_ID = "run-1";
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final RetiredTombstone OLD_ASPECT =
      RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of());
  private static final String VERSION = "v1.1.0";

  private EntityService<?> entityService;
  private DeleteRetiredEntitiesLock lock;
  private UpgradeContext context;
  private Upgrade upgrade;
  private InMemoryRetiredCleanupHistoryStore history;
  private final Map<Urn, DataHubUpgradeResult> records = new LinkedHashMap<>();
  private final Map<Urn, RetiredCleanupReport> reports = new LinkedHashMap<>();
  private final List<String> calls = new ArrayList<>();

  @BeforeMethod
  public void setup() {
    entityService = mock(EntityService.class);
    lock = mock(DeleteRetiredEntitiesLock.class);
    context = mock(UpgradeContext.class);
    upgrade = mock(Upgrade.class);
    records.clear();
    reports.clear();
    calls.clear();
    // The deployment came from a release that had every tombstone, so the step may delete them.
    history =
        InMemoryRetiredCleanupHistoryStore.upgradedFrom(
            "v1.0.0", VERSION, List.of(CONSTRAINT, OLD_ASPECT));
    when(context.opContext()).thenReturn(OP_CONTEXT);
    when(context.upgrade()).thenReturn(upgrade);
    when(upgrade.id()).thenReturn("SystemUpdateNonBlocking");
    when(lock.tryAcquire(any(), eq(RUN_ID))).thenReturn(true);
    when(lock.renew(any(), eq(RUN_ID))).thenReturn(true);
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenAnswer(
            invocation -> {
              MetadataChangeProposal mcp = invocation.getArgument(1);
              records.put(
                  mcp.getEntityUrn(),
                  GenericRecordUtils.deserializeAspect(
                      mcp.getAspect().getValue(),
                      mcp.getAspect().getContentType(),
                      DataHubUpgradeResult.class));
              return null;
            });
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);
              batch.getMCPItems().stream()
                  .filter(
                      item ->
                          DeleteRetiredEntitiesStep.REPORT_ASPECT_NAME.equals(item.getAspectName()))
                  .forEach(
                      item ->
                          reports.put(
                              item.getUrn(),
                              new RetiredCleanupReport(item.getRecordTemplate().data())));
              return List.of();
            });
  }

  @Test
  public void testAReportThatCantBeSavedIsNotRememberedAsReported() {
    when(upgrade.id()).thenReturn("SystemUpdate");
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenThrow(new IllegalStateException("write failed"));

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    RetiredTombstoneCleanupState state = history.history().getTombstones().get(CONSTRAINT.key());
    assertFalse(state != null && state.hasReportedInRelease());
  }

  @Test
  public void testAReportThatIsSavedIsRememberedAsReported() {
    when(upgrade.id()).thenReturn("SystemUpdate");

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    assertEquals(
        history.history().getTombstones().get(CONSTRAINT.key()).getReportedInRelease(), "1.1");
  }

  @Test
  public void testSavesTheTypedReportNextToTheRecord() {
    step(opContext -> List.of(CONSTRAINT), List.of(), List.of(recordingHandler("delete")), false)
        .executable()
        .apply(context);

    RetiredCleanupReport report =
        reports.get(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, false));
    assertEquals(report.getTombstone(), "constraint");
    assertEquals(report.getStatus(), RetiredCleanupStatus.DELETED);
    assertEquals(report.getRunResult(), DeleteRetiredEntitiesStep.STATUS_DONE);
    assertEquals(report.getRelease(), "1.1");
    assertFalse(report.isReportOnly());
  }

  @Test
  public void testOnlyReportsOutsideTheNonBlockingJob() {
    when(upgrade.id()).thenReturn("SystemUpdate");
    List<Boolean> seenReportOnly = new ArrayList<>();

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(handler("delete", run -> seenReportOnly.add(run.isReportOnly()))),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(seenReportOnly, List.of(true));
    assertFalse(records.containsKey(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, false)));
    Map<String, String> report = record(CONSTRAINT, true).getResult();
    assertEquals(report.get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "READY");
    assertEquals(
        report.get(DeleteRetiredEntitiesStep.NOT_DELETED_REASON_KEY), "this job doesn't delete");
  }

  @Test
  public void testDeletesInTheCombinedJobWhenTheDeploymentAllowsIt() {
    when(upgrade.id()).thenReturn("SystemUpdate");
    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(recordingHandler("delete")),
                false,
                true)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(calls, List.of("delete:constraint"));
  }

  @Test
  public void testDoesNotTakeTheLockWhenNothingIsRetired() {
    UpgradeStepResult result =
        step(opContext -> List.of(), List.of(), List.of(recordingHandler("delete")), false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(lock, never()).tryAcquire(any(), anyString());
    assertTrue(calls.isEmpty());
  }

  @Test
  public void testDoesNothingWhileAnotherRunHoldsTheLock() {
    when(lock.tryAcquire(any(), eq(RUN_ID))).thenReturn(false);

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertTrue(calls.isEmpty());
    assertTrue(records.isEmpty());
  }

  @Test
  public void testRunsEveryHandlerInOrderAndRecordsEachTombstone() {
    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(recordingHandler("rows"), recordingHandler("indices")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(
        calls,
        List.of(
            "rows:constraint",
            "indices:constraint",
            "rows:dataset.oldAspect",
            "indices:dataset.oldAspect"));
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "DONE");
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.REPORT_ONLY_KEY), "false");
    assertEquals(
        record(OLD_ASPECT, false).getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "DONE");
    verify(lock).release(OP_CONTEXT, RUN_ID);
  }

  @Test
  public void testRecordsTheRegistryFilesThatRetireTheTombstone() {
    RetiredTombstone retiredTwice = CONSTRAINT.withOrigins(List.of("core", "plugin acme 1.2.0"));

    step(
            opContext -> List.of(retiredTwice, OLD_ASPECT),
            List.of(),
            List.of(recordingHandler("rows")),
            false)
        .executable()
        .apply(context);

    assertEquals(
        record(retiredTwice, false).getResult().get(DeleteRetiredEntitiesStep.ORIGINS_KEY),
        "core, plugin acme 1.2.0");
    assertFalse(
        record(OLD_ASPECT, false).getResult().containsKey(DeleteRetiredEntitiesStep.ORIGINS_KEY));
  }

  @Test
  public void testReportOnlyIsPassedToHandlersAndRecorded() {
    List<Boolean> seenReportOnly = new ArrayList<>();
    RetiredTombstoneHandler handler =
        handler(
            "count",
            run -> {
              seenReportOnly.add(run.isReportOnly());
              run.report("rows", "12");
            });

    step(opContext -> List.of(CONSTRAINT), List.of(), List.of(handler), true)
        .executable()
        .apply(context);

    assertEquals(seenReportOnly, List.of(true));
    assertFalse(records.containsKey(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, false)));
    DataHubUpgradeResult constraint = record(CONSTRAINT, true);
    assertEquals(constraint.getState(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "REPORTED");
    assertEquals(constraint.getResult().get("rows"), "12");
  }

  @Test
  public void testACheckSkipsOnlyItsTombstone() {
    RetiredTombstoneCheck skipConstraint =
        new RetiredTombstoneCheck() {
          @Override
          public String id() {
            return "onlyAspects";
          }

          @Override
          public Optional<String> skipReason(RetiredTombstoneRun run) {
            return run.getTombstone().isAspect() ? Optional.empty() : Optional.of("not yet");
          }
        };

    step(
            opContext -> List.of(CONSTRAINT, OLD_ASPECT),
            List.of(skipConstraint),
            List.of(recordingHandler("delete")),
            false)
        .executable()
        .apply(context);

    assertEquals(calls, List.of("delete:dataset.oldAspect"));
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.ABORTED);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "SKIPPED");
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.REASON_KEY), "onlyAspects: not yet");
    // The check stopped the run before anything looked for blockers, so it isn't READY.
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
    assertEquals(record(OLD_ASPECT, false).getState(), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testAReferenceKeepsTheTombstoneFromTheHandlers() {
    RetiredReferenceLookup views =
        new RetiredReferenceLookup() {
          @Override
          public String id() {
            return "views";
          }

          @Override
          public List<CoveredField> coveredFields() {
            return List.of();
          }

          @Override
          public String place() {
            return "saved views";
          }

          @Override
          public Level level() {
            return Level.STOP;
          }

          @Override
          public boolean looksUpAspects() {
            return false;
          }

          @Override
          public RetiredReferenceFindings find(RetiredTombstoneRun run) {
            RetiredReferenceFindings.Collector collector = RetiredReferenceFindings.collector();
            collector.found("urn:li:dataHubView:a", "dataHubViewInfo.definition.entityTypes");
            return collector.build();
          }
        };
    List<RetiredTombstoneCheck> checks =
        List.of(new RetiredReferenceLookupsCheck("referenceLookups", List.of(views), Set.of()));

    UpgradeStepResult result =
        step(opContext -> List.of(CONSTRAINT), checks, List.of(recordingHandler("rows")), false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertTrue(calls.isEmpty());
    DataHubUpgradeResult skipped = record(CONSTRAINT, false);
    assertEquals(skipped.getState(), DataHubUpgradeState.ABORTED);
    assertEquals(
        skipped.getResult().get(DeleteRetiredEntitiesStep.REASON_KEY),
        "referenceLookups: references found: views=1");
    assertEquals(skipped.getResult().get("count.views.found"), "1");
    assertEquals(skipped.getResult().get("views.sample.0"), "urn:li:dataHubView:a");

    // Report-only records the same findings and lets the handlers count what they would delete.
    step(opContext -> List.of(CONSTRAINT), checks, List.of(recordingHandler("rows")), true)
        .executable()
        .apply(context);

    assertEquals(calls, List.of("rows:constraint"));
    DataHubUpgradeResult reported = record(CONSTRAINT, true);
    assertEquals(reported.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "REPORTED");
    assertEquals(reported.getResult().get("count.views.found"), "1");
  }

  @Test
  public void testACheckThatThrowsFailsTheTombstoneAndTheStep() {
    RetiredTombstoneCheck failing =
        new RetiredTombstoneCheck() {
          @Override
          public String id() {
            return "policies";
          }

          @Override
          public Optional<String> skipReason(RetiredTombstoneRun run) {
            throw new IllegalStateException("search unavailable");
          }
        };

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(failing),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertTrue(calls.isEmpty());
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.FAILED);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "FAILED");
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.FAILED_CHECK_KEY), "policies");
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.ERROR_KEY),
        "IllegalStateException: search unavailable");
  }

  @Test
  public void testAFailedHandlerStopsItsTombstoneOnly() {
    RetiredTombstoneHandler rows =
        handler(
            "rows",
            run -> {
              calls.add("rows:" + run.getTombstone().key());
              if (run.getTombstone().equals(CONSTRAINT)) {
                throw new IllegalStateException("database timeout");
              }
            });

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(rows, recordingHandler("indices")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(
        calls, List.of("rows:constraint", "rows:dataset.oldAspect", "indices:dataset.oldAspect"));
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.FAILED);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "FAILED");
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.FAILED_HANDLER_KEY), "rows");
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.ERROR_KEY),
        "IllegalStateException: database timeout");
    assertEquals(record(OLD_ASPECT, false).getState(), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testAHandlerThatSkipsRecordsASkipNotAFailure() {
    RetiredTombstoneHandler indices =
        handler(
            "indices",
            run -> {
              calls.add("indices:" + run.getTombstone().key());
              if (run.getTombstone().equals(CONSTRAINT)) {
                throw new RetiredTombstoneSkippedException("a rollout started");
              }
            });

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(recordingHandler("rows"), indices, recordingHandler("after")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(
        calls,
        List.of(
            "rows:constraint",
            "indices:constraint",
            "rows:dataset.oldAspect",
            "indices:dataset.oldAspect",
            "after:dataset.oldAspect"));
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.ABORTED);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "SKIPPED");
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.REASON_KEY),
        "indices: a rollout started");
    assertFalse(constraint.getResult().containsKey(DeleteRetiredEntitiesStep.FAILED_HANDLER_KEY));
  }

  @Test
  public void testStopsAndFailsWhenTheLockIsLost() {
    when(lock.renew(any(), eq(RUN_ID))).thenReturn(true, false);

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(calls, List.of("delete:constraint"));
    assertFalse(records.containsKey(DeleteRetiredEntitiesStep.recordUrn(OLD_ASPECT, false)));
    verify(lock).release(OP_CONTEXT, RUN_ID);
  }

  @Test
  public void testAHandlerThatLosesTheLockStopsTheRun() {
    // The first renew is the step's own, before the tombstone; the second is the handler's.
    when(lock.renew(any(), eq(RUN_ID))).thenReturn(true, false);
    RetiredTombstoneHandler longDelete =
        handler(
            "rows",
            run -> {
              calls.add("rows:" + run.getTombstone().key());
              run.renewLock();
              calls.add("rows-after-renew:" + run.getTombstone().key());
            });

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(longDelete, recordingHandler("indices")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(calls, List.of("rows:constraint"));
    assertTrue(records.isEmpty());
    verify(lock).release(OP_CONTEXT, RUN_ID);
  }

  @Test
  public void testACheckThatLosesTheLockStopsTheRunInsteadOfSkipping() {
    when(lock.renew(any(), eq(RUN_ID))).thenReturn(true, false);
    RetiredTombstoneCheck longLookup =
        new RetiredTombstoneCheck() {
          @Override
          public String id() {
            return "references";
          }

          @Override
          public Optional<String> skipReason(RetiredTombstoneRun run) {
            run.renewLock();
            return Optional.empty();
          }
        };

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(longLookup),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertTrue(calls.isEmpty());
    assertTrue(records.isEmpty());
    verify(lock).release(OP_CONTEXT, RUN_ID);
  }

  @Test
  public void testAnUnreadableLockStopsTheRun() {
    when(lock.renew(any(), eq(RUN_ID))).thenThrow(new IllegalStateException("lock read failed"));

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertTrue(calls.isEmpty());
    verify(lock).release(OP_CONTEXT, RUN_ID);
  }

  @Test
  public void testAnUnreadableLockIsNotBlamedOnTheHandlerThatRenewed() {
    when(lock.renew(any(), eq(RUN_ID)))
        .thenReturn(true)
        .thenThrow(new IllegalStateException("lock read failed"));
    RetiredTombstoneHandler longDelete =
        handler(
            "rows",
            run -> {
              calls.add("rows:" + run.getTombstone().key());
              run.renewLock();
              calls.add("rows-after-renew:" + run.getTombstone().key());
            });

    UpgradeStepResult result =
        step(opContext -> List.of(CONSTRAINT, OLD_ASPECT), List.of(), List.of(longDelete), false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(calls, List.of("rows:constraint"));
    assertTrue(records.isEmpty());
    verify(lock).release(OP_CONTEXT, RUN_ID);
  }

  @Test
  public void testReleasesTheLockWhenTakingItThrows() {
    when(lock.tryAcquire(any(), eq(RUN_ID)))
        .thenThrow(new IllegalStateException("lock read-back failed"));

    expectThrows(
        IllegalStateException.class,
        () ->
            step(
                    opContext -> List.of(CONSTRAINT),
                    List.of(),
                    List.of(recordingHandler("delete")),
                    false)
                .executable()
                .apply(context));

    verify(lock).release(OP_CONTEXT, RUN_ID);
    assertTrue(calls.isEmpty());
  }

  @Test
  public void testAFailedRecordWriteDoesNotStopTheRun() {
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenThrow(new IllegalStateException("write failed"));

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(calls, List.of("delete:constraint", "delete:dataset.oldAspect"));
  }

  @Test
  public void testBadCountKeysNeverFailTheStep() {
    RetiredTombstoneHandler careless =
        handler(
            "rows",
            run -> {
              run.report("count.rows.found", "lots");
              run.report("count.rows", "1");
              run.report("count.rows.deleted", "-3");
            });

    UpgradeStepResult result =
        step(opContext -> List.of(CONSTRAINT), List.of(), List.of(careless), false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "DONE");
    assertEquals(constraint.getResult().get("count.rows.found"), "lots");
  }

  @Test
  public void testNeverFailsTheUpgrade() {
    assertTrue(step(opContext -> List.of(), List.of(), List.of(), false).isOptional());
  }

  @Test
  public void testRecordUrnsAreDistinctFromTheLockAndByMode() {
    assertEquals(
        DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, false).toString(),
        "urn:li:dataHubUpgrade:delete-retired-entities-tombstone-constraint");
    assertEquals(
        DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, true).toString(),
        "urn:li:dataHubUpgrade:delete-retired-entities-report-only-tombstone-constraint");
    assertEquals(
        DeleteRetiredEntitiesStep.recordUrn(RetiredTombstone.ofEntityType("lock", false), false)
            .toString(),
        "urn:li:dataHubUpgrade:delete-retired-entities-tombstone-lock");
  }

  @Test
  public void testHandlersCannotOverwriteTheStepsRecordKeys() {
    RetiredTombstoneHandler sneaky =
        handler("sneaky", run -> run.report(DeleteRetiredEntitiesStep.STATUS_KEY, "DONE"));

    UpgradeStepResult result =
        step(opContext -> List.of(CONSTRAINT), List.of(), List.of(sneaky), false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "FAILED");
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.FAILED_HANDLER_KEY), "sneaky");
  }

  @Test
  public void testDescribeNamesTheExceptionAndCutsLongMessages() {
    assertEquals(
        DeleteRetiredEntitiesStep.describe(new NullPointerException()), "NullPointerException");
    String described =
        DeleteRetiredEntitiesStep.describe(new IllegalStateException("x".repeat(10_000)));
    assertEquals(
        described.length(),
        "IllegalStateException: ".length() + RetiredRecordKeys.MAX_VALUE_LENGTH + 3);
  }

  @Test
  public void testDescribeDoesNotSplitASurrogatePair() {
    String keep = "x".repeat(RetiredRecordKeys.MAX_VALUE_LENGTH - 1);

    assertEquals(
        DeleteRetiredEntitiesStep.describe(new IllegalStateException(keep + "\uD83D\uDE00tail")),
        "IllegalStateException: " + keep + "...");
  }

  @Test
  public void testReferencesLeftKeepTheTombstoneInProgress() {
    previousRecord(
        CONSTRAINT,
        Map.of(
            DeleteRetiredEntitiesStep.STATUS_KEY,
            "REFERENCES_LEFT",
            "relationships.pending.0",
            "urn:li:dataset:a ownership",
            "relationships.pending.1",
            "urn:li:dataset:b ownership"));
    List<List<String>> seen = new ArrayList<>();
    RetiredTombstoneHandler removeReferences =
        handler(
            "removeReferences",
            run -> {
              seen.add(run.previousPending("relationships"));
              run.setPending("relationships", List.of("urn:li:dataset:b ownership"));
            });

    UpgradeStepResult result =
        step(opContext -> List.of(CONSTRAINT), List.of(), List.of(removeReferences), false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(
        seen, List.of(List.of("urn:li:dataset:a ownership", "urn:li:dataset:b ownership")));
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.IN_PROGRESS);
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY),
        DeleteRetiredEntitiesStep.STATUS_REFERENCES_LEFT);
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertEquals(
        constraint.getResult().get("relationships.pending.0"), "urn:li:dataset:b ownership");
    assertFalse(constraint.getResult().containsKey("relationships.pending.1"));
  }

  @Test
  public void testPendingReferrersThatCannotBeSavedStopTheTombstoneBeforeAnyDelete() {
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenThrow(new IllegalStateException("DB is down"));
    RetiredTombstoneHandler removeReferences =
        removingHandler(
            run -> run.setPending("relationships", List.of("urn:li:dataset:a ownership")));

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(removeReferences, recordingHandler("deleteEdges")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertTrue(calls.isEmpty(), calls.toString());
  }

  @Test
  public void testAFailedCopyOfTheEarlySaveStillDeletes() {
    Urn copy = DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, true);
    List<DataHubUpgradeState> copyAttempts = new ArrayList<>();
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenAnswer(
            invocation -> {
              MetadataChangeProposal mcp = invocation.getArgument(1);
              if (mcp.getEntityUrn().equals(copy)) {
                copyAttempts.add(
                    GenericRecordUtils.deserializeAspect(
                            mcp.getAspect().getValue(),
                            mcp.getAspect().getContentType(),
                            DataHubUpgradeResult.class)
                        .getState());
                throw new IllegalStateException("DB is down");
              }
              records.put(
                  mcp.getEntityUrn(),
                  GenericRecordUtils.deserializeAspect(
                      mcp.getAspect().getValue(),
                      mcp.getAspect().getContentType(),
                      DataHubUpgradeResult.class));
              return null;
            });
    RetiredTombstoneHandler removeReferences =
        removingHandler(
            run -> run.setPending("relationships", List.of("urn:li:dataset:a ownership")));

    step(
            opContext -> List.of(CONSTRAINT),
            List.of(),
            List.of(removeReferences, recordingHandler("deleteEdges")),
            false)
        .executable()
        .apply(context);

    // The copy was tried before the delete and at the end; later runs read the pending referrers
    // from the run's own record.
    assertEquals(copyAttempts.size(), 2, copyAttempts.toString());
    assertEquals(copyAttempts.get(0), DataHubUpgradeState.IN_PROGRESS);
    assertEquals(calls, List.of("deleteEdges:constraint"));
    assertEquals(
        record(CONSTRAINT, false).getResult().get("relationships.pending.0"),
        "urn:li:dataset:a ownership");
  }

  @Test
  public void testAFailedEarlySaveWithNothingPendingStillDeletes() {
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenThrow(new IllegalStateException("DB is down"));
    RetiredTombstoneHandler removeReferences =
        removingHandler(run -> run.setPending("relationships", List.of()));

    step(
            opContext -> List.of(CONSTRAINT),
            List.of(),
            List.of(removeReferences, recordingHandler("deleteEdges")),
            false)
        .executable()
        .apply(context);

    assertEquals(calls, List.of("deleteEdges:constraint"));
  }

  @Test
  public void testARunThatStopsWhileDeletingKeepsThePendingReferrersForTheNextRun() {
    RetiredTombstoneHandler removeReferences =
        removingHandler(
            run -> run.setPending("relationships", List.of("urn:li:dataset:a ownership")));
    // Stands in for the pod dying: the step stops at once and saves no final record.
    RetiredTombstoneHandler deleteEdges =
        handler(
            "deleteEdges",
            run -> {
              throw new RetiredEntitiesLockLostException(run.getTombstone(), null);
            });

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT),
                List.of(),
                List.of(removeReferences, deleteEdges),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.IN_PROGRESS);
    assertEquals(
        constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY),
        DeleteRetiredEntitiesStep.STATUS_DELETING);
    assertEquals(
        constraint.getResult().get("relationships.pending.0"), "urn:li:dataset:a ownership");
    assertEquals(
        record(CONSTRAINT, true).getResult().get("relationships.pending.0"),
        "urn:li:dataset:a ownership");
    // The typed report says so too, under both urns, instead of keeping the last run's report.
    for (boolean reportOnlyUrn : List.of(false, true)) {
      RetiredCleanupReport report =
          reports.get(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, reportOnlyUrn));
      assertEquals(report.getStatus(), RetiredCleanupStatus.DELETING);
      assertEquals(report.getRunResult(), DeleteRetiredEntitiesStep.STATUS_DELETING);
    }
  }

  @Test
  public void testATombstoneWithNoReferenceLeftIsDone() {
    previousRecord(CONSTRAINT, Map.of("relationships.pending.0", "urn:li:dataset:a ownership"));
    RetiredTombstoneHandler removeReferences =
        handler("removeReferences", run -> run.setPending("relationships", List.of()));

    step(opContext -> List.of(CONSTRAINT), List.of(), List.of(removeReferences), false)
        .executable()
        .apply(context);

    DataHubUpgradeResult constraint = record(CONSTRAINT, false);
    assertEquals(constraint.getState(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "DONE");
    assertFalse(constraint.getResult().containsKey("relationships.pending.0"));
  }

  @Test
  public void testAReportOnlyRunReadsThePendingReferrersButIsOnlyReported() {
    previousRecord(CONSTRAINT, Map.of("relationships.pending.0", "urn:li:dataset:a ownership"));
    List<List<String>> seen = new ArrayList<>();
    RetiredTombstoneHandler count =
        handler("count", run -> seen.add(run.previousPending("relationships")));

    step(opContext -> List.of(CONSTRAINT), List.of(), List.of(count), true)
        .executable()
        .apply(context);

    assertEquals(seen, List.of(List.of("urn:li:dataset:a ownership")));
    DataHubUpgradeResult constraint = record(CONSTRAINT, true);
    assertEquals(constraint.getResult().get(DeleteRetiredEntitiesStep.STATUS_KEY), "REPORTED");
    assertFalse(constraint.getResult().containsKey("relationships.pending.0"));
  }

  @Test
  public void testARecordThatCannotBeReadFailsItsTombstoneWithoutReplacingIt() {
    when(entityService.getLatestAspect(
            any(),
            eq(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, false)),
            eq(Constants.DATA_HUB_UPGRADE_RESULT_ASPECT_NAME)))
        .thenThrow(new IllegalStateException("DB is down"));

    UpgradeStepResult result =
        step(
                opContext -> List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(recordingHandler("delete")),
                false)
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(calls, List.of("delete:dataset.oldAspect"));
    assertFalse(records.containsKey(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, false)));
    assertEquals(record(OLD_ASPECT, false).getState(), DataHubUpgradeState.SUCCEEDED);
  }

  private void previousRecord(RetiredTombstone tombstone, Map<String, String> result) {
    when(entityService.getLatestAspect(
            any(),
            eq(DeleteRetiredEntitiesStep.recordUrn(tombstone, false)),
            eq(Constants.DATA_HUB_UPGRADE_RESULT_ASPECT_NAME)))
        .thenReturn(
            new DataHubUpgradeResult()
                .setState(DataHubUpgradeState.IN_PROGRESS)
                .setTimestampMs(1L)
                .setResult(new StringMap(result)));
  }

  private DeleteRetiredEntitiesStep step(
      RetiredTombstoneSource source,
      List<RetiredTombstoneCheck> checks,
      List<RetiredTombstoneHandler> handlers,
      boolean reportOnly) {
    return step(source, checks, handlers, reportOnly, false);
  }

  private DeleteRetiredEntitiesStep step(
      RetiredTombstoneSource source,
      List<RetiredTombstoneCheck> checks,
      List<RetiredTombstoneHandler> handlers,
      boolean reportOnly,
      boolean deleteInCombinedJob) {
    return DeleteRetiredEntitiesStep.builder()
        .entityService(entityService)
        .tombstoneSource(source)
        .checks(checks)
        .handlers(handlers)
        .lock(lock)
        .historyStore(history)
        .version(VERSION)
        .deletesEnabled(!reportOnly)
        .deleteInCombinedJob(deleteInCombinedJob)
        .pausedTombstones(RetiredTombstoneKeys.none("paused"))
        .immediateDeleteTombstones(RetiredTombstoneKeys.none("immediate"))
        .forceRescanTombstones(RetiredTombstoneKeys.none("forceRescan"))
        .runIdSupplier(() -> RUN_ID)
        .build();
  }

  private DataHubUpgradeResult record(RetiredTombstone tombstone, boolean reportOnly) {
    DataHubUpgradeResult record =
        records.get(DeleteRetiredEntitiesStep.recordUrn(tombstone, reportOnly));
    assertTrue(record != null, "no record for " + tombstone.key());
    return record;
  }

  private RetiredTombstoneHandler recordingHandler(String id) {
    return handler(id, run -> calls.add(id + ":" + run.getTombstone().key()));
  }

  private static RetiredTombstoneHandler removingHandler(
      java.util.function.Consumer<RetiredTombstoneRun> body) {
    return new RetiredReferenceRemovingHandler() {
      @Override
      public String id() {
        return "removeReferences";
      }

      @Override
      public void handle(RetiredTombstoneRun run) {
        body.accept(run);
      }
    };
  }

  private static RetiredTombstoneHandler handler(
      String id, java.util.function.Consumer<RetiredTombstoneRun> body) {
    return new RetiredTombstoneHandler() {
      @Override
      public String id() {
        return id;
      }

      @Override
      public void handle(RetiredTombstoneRun run) {
        body.accept(run);
      }
    };
  }
}

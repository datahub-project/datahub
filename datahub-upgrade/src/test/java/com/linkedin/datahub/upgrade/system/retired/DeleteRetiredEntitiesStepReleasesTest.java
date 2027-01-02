package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.upgrade.RetiredCleanupHistory;
import com.linkedin.upgrade.RetiredTombstoneCleanupState;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Runs the job over a sequence of releases, as a deployment goes through them: each job records its
 * release first, then the cleanup step decides from the history whether to wait, report or delete.
 */
public class DeleteRetiredEntitiesStepReleasesTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final String KEY = CONSTRAINT.key();

  private EntityService<?> entityService;
  private DeleteRetiredEntitiesLock lock;
  private UpgradeContext context;
  private RetiredCleanupHistoryStore store;
  private InMemoryRetiredCleanupHistoryStore history;
  private final Map<Urn, DataHubUpgradeResult> records = new HashMap<>();
  private final List<String> calls = new ArrayList<>();
  private final Map<String, String> extraReport = new HashMap<>();
  private List<String> pending;
  private long rows;
  private boolean deletesEnabled;
  private String paused;
  private String immediate;
  private String forceRescan;
  private boolean failRecordWrites;
  private boolean failCopyWrites;
  private List<RetiredTombstoneCheck> checks;

  @BeforeMethod
  public void setup() {
    entityService = mock(EntityService.class);
    lock = mock(DeleteRetiredEntitiesLock.class);
    context = mock(UpgradeContext.class);
    Upgrade upgrade = mock(Upgrade.class);
    history = new InMemoryRetiredCleanupHistoryStore();
    store = history;
    records.clear();
    calls.clear();
    extraReport.clear();
    pending = List.of();
    rows = 10;
    deletesEnabled = true;
    paused = null;
    immediate = null;
    forceRescan = null;
    failRecordWrites = false;
    failCopyWrites = false;
    checks = List.of();
    when(context.opContext()).thenReturn(OP_CONTEXT);
    when(context.upgrade()).thenReturn(upgrade);
    when(upgrade.id()).thenReturn("SystemUpdateNonBlocking");
    when(lock.tryAcquire(any(), anyString())).thenReturn(true);
    when(lock.renew(any(), anyString())).thenReturn(true);
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenAnswer(
            invocation -> {
              MetadataChangeProposal mcp = invocation.getArgument(1);
              if (failRecordWrites
                  || (failCopyWrites
                      && mcp.getEntityUrn()
                          .equals(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, true)))) {
                throw new IllegalStateException("write failed");
              }
              records.put(
                  mcp.getEntityUrn(),
                  GenericRecordUtils.deserializeAspect(
                      mcp.getAspect().getValue(),
                      mcp.getAspect().getContentType(),
                      DataHubUpgradeResult.class));
              return null;
            });
    history.record("v1.0.0", List.of());
  }

  @Test
  public void testWaitsOneReleaseThenDeletesThenSettles() {
    job("v1.1.0");
    assertEquals(calls, List.of("count"));
    Map<String, String> waiting = report();
    assertEquals(waiting.get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
    assertEquals(waiting.get(DeleteRetiredEntitiesStep.DELETE_AFTER_RELEASE_KEY), "1.1");
    assertEquals(waiting.get(DeleteRetiredEntitiesStep.CAME_FROM_RELEASE_KEY), "1.0");
    assertEquals(state().getReportedInRelease(), "1.1");
    assertEquals(rows, 10);

    // A rerun of the same release keeps the report it saved.
    job("v1.1.0");
    assertEquals(calls, List.of("count"));

    job("v1.2.0");
    assertEquals(calls, List.of("count", "delete"));
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertEquals(state().getDeletedInRelease(), "1.2");
    assertEquals(rows, 0);

    // A rerun of the delete release finds nothing but doesn't settle.
    job("v1.2.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertFalse(state().hasSettledInRelease());

    job("v1.3.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "SETTLED");
    assertEquals(state().getSettledInRelease(), "1.3");
    assertEquals(state().getDeletedInRelease(), "1.2");

    calls.clear();
    job("v1.4.0");
    assertTrue(calls.isEmpty());
  }

  @Test
  public void testARollbackRecordsItsReleaseSoTheNextUpgradeWaits() {
    job("v1.1.0");
    job("v1.0.0", List.of());
    job("v1.1.0");

    // Back on 1.1 it came from 1.0 again, which lacks the tombstone: the 1.1 report stands.
    assertEquals(calls, List.of("count"));
    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
    assertEquals(rows, 10);
  }

  @Test
  public void testTheImmediateDeleteOverrideDeletesButSettlesOnlyAfterTheRollbackTargetHasIt() {
    immediate = "constraint";

    job("v1.1.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.DELETE_AFTER_RELEASE_KEY), "1.1");
    assertEquals(state().getDeletedInRelease(), "1.1");

    job("v1.1.1");
    assertFalse(state().hasSettledInRelease());

    job("v1.2.0");
    assertEquals(state().getSettledInRelease(), "1.2");
  }

  @Test
  public void testAForcedRescanFindingDataUnsettlesTheTombstone() {
    job("v1.1.0");
    job("v1.2.0");
    job("v1.3.0");
    assertEquals(state().getSettledInRelease(), "1.3");

    rows = 4;
    forceRescan = "all";
    job("v1.4.0");

    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertFalse(state().hasSettledInRelease());
    assertEquals(rows, 0);

    forceRescan = null;
    job("v1.5.0");
    assertEquals(state().getSettledInRelease(), "1.5");
  }

  @Test
  public void testARerunOfAReleaseThatDeletedAgainDoesNotSettle() {
    job("v1.1.0");
    job("v1.2.0");
    job("v1.3.0");
    assertEquals(state().getSettledInRelease(), "1.3");

    rows = 4;
    forceRescan = "all";
    job("v1.4.0");
    assertEquals(state().getDeletedInRelease(), "1.4");
    assertFalse(state().hasSettledInRelease());

    // The rerun finds nothing, but 1.4 is the release of the last delete: it doesn't settle.
    forceRescan = null;
    job("v1.4.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertFalse(state().hasSettledInRelease());

    job("v1.5.0");
    assertEquals(state().getSettledInRelease(), "1.5");
    assertEquals(state().getDeletedInRelease(), "1.4");
  }

  @Test
  public void testAForcedRescanThatOnlyReportsStillUnsettlesWhenItFindsData() {
    job("v1.1.0");
    job("v1.2.0");
    job("v1.3.0");
    assertEquals(state().getSettledInRelease(), "1.3");

    rows = 4;
    deletesEnabled = false;
    forceRescan = "constraint";
    job("v1.4.0");
    assertFalse(state().hasSettledInRelease());
    assertEquals(rows, 4);

    // Once the force is gone, the next upgrade with the cleanup on deletes what came back.
    deletesEnabled = true;
    forceRescan = null;
    job("v1.5.0");
    assertEquals(rows, 0);
    job("v1.6.0");
    assertEquals(state().getSettledInRelease(), "1.6");

    // A forced rescan with the cleanup off unsettles it too.
    rows = 2;
    deletesEnabled = false;
    forceRescan = "all";
    job("v1.7.0");
    assertFalse(state().hasSettledInRelease());
    assertEquals(rows, 2);
  }

  @Test
  public void testAReportThatWasNotSavedIsMadeAgainOnARerun() {
    failRecordWrites = true;
    job("v1.1.0");
    assertFalse(state() != null && state().hasReportedInRelease());

    failRecordWrites = false;
    job("v1.1.0");
    assertEquals(calls, List.of("count", "count"));
    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
    assertEquals(state().getReportedInRelease(), "1.1");
  }

  @Test
  public void testWhenTheCleanupIsOffItReportsOncePerRelease() {
    deletesEnabled = false;
    job("v1.1.0");
    job("v1.2.0");

    Map<String, String> ready = report();
    assertEquals(ready.get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "READY");
    assertEquals(ready.get(DeleteRetiredEntitiesStep.NOT_DELETED_REASON_KEY), "the cleanup is off");
    assertEquals(state().getReportedInRelease(), "1.2");
    assertFalse(state().hasDeletedInRelease());
    assertEquals(rows, 10);

    job("v1.2.0");
    assertEquals(calls, List.of("count", "count"));

    // Turning it on in the same release deletes, since the wait rule already passes.
    deletesEnabled = true;
    job("v1.2.0");
    assertEquals(rows, 0);
  }

  @Test
  public void testAPausedTombstoneIsReportedReady() {
    paused = "CONSTRAINT";
    job("v1.1.0");
    job("v1.2.0");

    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "READY");
    assertEquals(report().get(DeleteRetiredEntitiesStep.NOT_DELETED_REASON_KEY), "paused");
    assertEquals(rows, 10);
  }

  @Test
  public void testReferencesTheCleanupRemovesNeedNoAdmin() {
    extraReport.put("count.forms.found", "3");
    extraReport.put("forms.level", "WARN");

    job("v1.1.0");

    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
  }

  @Test
  public void testSupportReferencesNeedNoAdmin() {
    extraReport.put("count.supportOnly.found", "3");
    extraReport.put("supportOnly.level", "SUPPORT");

    job("v1.1.0");

    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
  }

  @Test
  public void testReferencesThatBlockTheDeleteNeedAnAdmin() {
    extraReport.put("count.views.found", "2");
    extraReport.put("views.level", "STOP");

    job("v1.1.0");

    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "NEEDS_ADMIN");
  }

  @Test
  public void testSupportReferencesNeitherNeedAnAdminNorKeepTheTombstoneFromSettling() {
    extraReport.put("count.supportOnly.found", "3");
    extraReport.put("supportOnly.level", "SUPPORT");

    job("v1.1.0");
    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");

    job("v1.2.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertEquals(rows, 0);

    job("v1.3.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "SETTLED");
  }

  @Test
  public void testAnUnreadableHistoryOnlyReports() {
    job("v1.1.0");
    job("v1.2.0");
    store = unreadableHistory();
    rows = 3;
    RetiredTombstoneCleanupState before = state();

    job("v1.3.0");

    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
    assertEquals(
        report().get(DeleteRetiredEntitiesStep.NOT_DELETED_REASON_KEY),
        DeleteRetiredEntitiesStep.HISTORY_UNREADABLE_REASON);
    assertEquals(rows, 3);
    // Worked out from no history, the report isn't stored as this release's.
    assertEquals(state(), before);
  }

  @Test
  public void testAnUnreadableHistoryKeepsTheImmediateDeleteOverrideFromDeleting() {
    immediate = "constraint";
    store = unreadableHistory();

    job("v1.1.0");

    assertEquals(calls, List.of("count"));
    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
    assertEquals(
        report().get(DeleteRetiredEntitiesStep.NOT_DELETED_REASON_KEY),
        DeleteRetiredEntitiesStep.HISTORY_UNREADABLE_REASON);
    assertEquals(rows, 10);
  }

  @Test
  public void testARunACheckStoppedIsNotReportedReady() {
    deletesEnabled = false;
    job("v1.1.0");
    checks =
        List.of(
            new RetiredTombstoneCheck() {
              @Override
              public String id() {
                return "rollout";
              }

              @Override
              public Optional<String> skipReason(RetiredTombstoneRun run) {
                return Optional.of("the rollout isn't finished");
              }
            });

    job("v1.2.0");

    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
  }

  @Test
  public void testADeletingRunAlsoBecomesTheLatestReport() {
    job("v1.1.0");
    job("v1.2.0");

    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertEquals(report(), deleted());
  }

  @Test
  public void testAnUnreadableVersionWaitsAndStoresNothing() {
    job("v1.1.0");
    RetiredTombstoneCleanupState before = state();

    job("0.0.0");

    Map<String, String> waiting = report();
    assertEquals(waiting.get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "WAITING");
    assertNull(waiting.get(DeleteRetiredEntitiesStep.RELEASE_KEY));
    assertEquals(state(), before);
  }

  @Test
  public void testAFailedStateWriteDoesNotFailTheStep() {
    job("v1.1.0");
    RetiredCleanupHistory recorded = history.history();
    store =
        new RetiredCleanupHistoryStore() {
          @Override
          public RetiredCleanupHistory read(OperationContext opContext) {
            return history.read(opContext);
          }

          @Override
          public RetiredCleanupHistory update(
              OperationContext opContext, UnaryOperator<RetiredCleanupHistory> change) {
            throw new IllegalStateException("write failed");
          }
        };
    history.record("v1.2.0", List.of(CONSTRAINT));

    assertEquals(job("v1.2.0"), DataHubUpgradeState.SUCCEEDED);

    assertEquals(rows, 0);
    assertNull(state().getDeletedInRelease());
    assertEquals(recorded.getTombstones(), history.history().getTombstones());
  }

  @Test
  public void testADeleteThatLeavesReferencesReportsDeleted() {
    job("v1.1.0");
    pending = List.of("urn:li:dataset:a ownership");

    job("v1.2.0");

    assertEquals(calls, List.of("count", "delete"));
    assertEquals(
        deleted().get(DeleteRetiredEntitiesStep.STATUS_KEY),
        DeleteRetiredEntitiesStep.STATUS_REFERENCES_LEFT);
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertEquals(rows, 0);
  }

  @Test
  public void testAScanThatLeavesReferencesDoesNotSettle() {
    job("v1.1.0");
    job("v1.2.0");
    assertEquals(state().getDeletedInRelease(), "1.2");
    pending = List.of("urn:li:dataset:a ownership");

    job("v1.3.0");

    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "DELETED");
    assertFalse(state().hasSettledInRelease());

    pending = List.of();
    job("v1.3.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "SETTLED");
  }

  @Test
  public void testAScanWhoseRecordCantBeSavedDoesNotSettle() {
    job("v1.1.0");
    job("v1.2.0");
    failRecordWrites = true;

    // The record is only logged as unsaved; the run itself succeeds.
    assertEquals(job("v1.3.0"), DataHubUpgradeState.SUCCEEDED);

    // A settled tombstone is skipped, so its report would never be written.
    assertFalse(state().hasSettledInRelease());

    failRecordWrites = false;
    job("v1.3.0");
    assertEquals(deleted().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "SETTLED");
    assertEquals(state().getSettledInRelease(), "1.3");
  }

  @Test
  public void testAScanWhoseCopyCantBeSavedDoesNotSettle() {
    job("v1.1.0");
    job("v1.2.0");
    failCopyWrites = true;

    job("v1.3.0");

    // The copy would keep the previous report once later runs skip the tombstone.
    assertFalse(state().hasSettledInRelease());

    failCopyWrites = false;
    job("v1.3.0");
    assertEquals(report().get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY), "SETTLED");
    assertEquals(state().getSettledInRelease(), "1.3");
  }

  /** One job of {@code version}: records the release, then runs the cleanup step. */
  private DataHubUpgradeState job(String version) {
    return job(version, List.of(CONSTRAINT));
  }

  /** A job of a release that ships {@code tombstones}; empty for one from before the tombstone. */
  private DataHubUpgradeState job(String version, List<RetiredTombstone> tombstones) {
    new RecordRetiredReleaseStep(store, opContext -> tombstones, version, () -> 0L)
        .executable()
        .apply(context);
    return DeleteRetiredEntitiesStep.builder()
        .entityService(entityService)
        .tombstoneSource(opContext -> tombstones)
        .checks(checks)
        .handlers(List.of(rowsHandler()))
        .lock(lock)
        .historyStore(store)
        .version(version)
        .deletesEnabled(deletesEnabled)
        .deleteInCombinedJob(false)
        .pausedTombstones(RetiredTombstoneKeys.parse("paused", paused, false))
        .immediateDeleteTombstones(RetiredTombstoneKeys.parse("immediate", immediate, false))
        .forceRescanTombstones(RetiredTombstoneKeys.parse("forceRescan", forceRescan, true))
        .runIdSupplier(() -> "run")
        .build()
        .executable()
        .apply(context)
        .result();
  }

  /** Counts the rows it finds, and deletes them unless the run only reports. */
  private RetiredTombstoneHandler rowsHandler() {
    return new RetiredTombstoneHandler() {
      @Override
      public String id() {
        return "rows";
      }

      @Override
      public void handle(RetiredTombstoneRun run) {
        extraReport.forEach(run::report);
        run.report("count.rows.found", String.valueOf(rows));
        if (run.isReportOnly()) {
          calls.add("count");
        } else {
          calls.add("delete");
          run.report("count.rows.deleted", String.valueOf(rows));
          rows = 0;
          run.setPending("relationships", pending);
        }
      }
    };
  }

  private Map<String, String> report() {
    return record(true);
  }

  private Map<String, String> deleted() {
    return record(false);
  }

  private Map<String, String> record(boolean reportOnly) {
    DataHubUpgradeResult record =
        records.get(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, reportOnly));
    assertTrue(record != null, "no record");
    return record.getResult();
  }

  private RetiredTombstoneCleanupState state() {
    return history.history().getTombstones().get(KEY);
  }

  /** A history store whose reads fail and whose updates go to {@link #history}. */
  private RetiredCleanupHistoryStore unreadableHistory() {
    return new RetiredCleanupHistoryStore() {
      @Override
      public RetiredCleanupHistory read(OperationContext opContext) {
        throw new IllegalStateException("read failed");
      }

      @Override
      public RetiredCleanupHistory update(
          OperationContext opContext, UnaryOperator<RetiredCleanupHistory> change) {
        return history.update(opContext, change);
      }
    };
  }
}

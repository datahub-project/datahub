package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.upgrade.RetiredCleanupHistory;
import com.linkedin.upgrade.RetiredTombstoneCleanupState;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Runs the retired-entity cleanup's checks and handlers for every tombstone in report-only mode and
 * logs one report line per tombstone and one for the run (see {@link
 * PreUpgradeCleanupAnalysisReport}). The run line is also the container's termination message, so a
 * caller reads the verdict from the pod status.
 *
 * <p>Unlike a report-only run of the cleanup step it takes no lock, saves no record, and doesn't
 * look at the rollout or the pause list: it has nothing to protect, since it writes nothing. Like
 * that run, it reads the record the last deleting run saved, since the referrers that run couldn't
 * remove are listed only there once the type's data is gone.
 *
 * <p>It reads the cleanup history and decides each tombstone as the upgrade to {@code version}
 * will: it adds {@code version} to a copy of the history, as that upgrade does, then applies the
 * wait rule and the immediate-delete override. A tombstone that settled is only listed, since the
 * cleanup skips it, unless the cleanup is set to scan it again. Without the history no tombstone's
 * decision is known, so the report is incomplete.
 *
 * <p>The step fails when a check or handler couldn't finish or skipped a tombstone, or the history
 * couldn't be read, since the report is then incomplete: the job exits 1, as for any other failure.
 */
@Slf4j
public class PreUpgradeCleanupAnalysisStep implements UpgradeStep {

  static final String STEP_ID = "pre-upgrade-cleanup-analysis";

  static final String UNREADABLE_RECORD_ERROR = "couldn't read the last deleting run's record";

  private final RetiredTombstoneSource tombstoneSource;
  private final RetiredCleanupHistoryStore historyStore;
  private final String version;
  private final RetiredTombstoneKeys immediateDeleteTombstones;
  private final RetiredTombstoneKeys forceRescanTombstones;
  private final BiFunction<OperationContext, RetiredTombstone, Map<String, String>> previousRecords;
  private final RetiredTombstoneProcessor processor;
  private final Supplier<String> runIdSupplier;
  private final Consumer<String> terminationMessage;

  /**
   * @param version the version being upgraded to, as {@code GitVersion} reports it
   * @param immediateDeleteTombstones tombstones the cleanup deletes without waiting for the release
   *     rule
   * @param forceRescanTombstones settled tombstones the cleanup scans again
   * @param checks the cleanup's checks, without the ones that guard its deletes (the rollout check
   *     and the pause list)
   * @param handlers the cleanup's handlers; in report-only mode each counts what it would delete
   * @param previousRecords reads the record the last deleting run saved for a tombstone, empty when
   *     there is none; throws if it can't be read
   * @param terminationMessage receives the run line, complete report or not
   */
  public PreUpgradeCleanupAnalysisStep(
      @Nonnull final RetiredTombstoneSource tombstoneSource,
      @Nonnull final RetiredCleanupHistoryStore historyStore,
      @Nonnull final String version,
      @Nonnull final RetiredTombstoneKeys immediateDeleteTombstones,
      @Nonnull final RetiredTombstoneKeys forceRescanTombstones,
      @Nonnull final List<RetiredTombstoneCheck> checks,
      @Nonnull final List<RetiredTombstoneHandler> handlers,
      @Nonnull
          final BiFunction<OperationContext, RetiredTombstone, Map<String, String>> previousRecords,
      @Nonnull final Supplier<String> runIdSupplier,
      @Nonnull final Consumer<String> terminationMessage) {
    this.tombstoneSource = tombstoneSource;
    this.historyStore = historyStore;
    this.version = version;
    this.immediateDeleteTombstones = immediateDeleteTombstones;
    this.forceRescanTombstones = forceRescanTombstones;
    this.previousRecords = previousRecords;
    this.processor =
        new RetiredTombstoneProcessor(
            checks,
            handlers,
            run -> {
              throw new IllegalStateException("The pre-upgrade analysis never deletes");
            });
    this.runIdSupplier = runIdSupplier;
    this.terminationMessage = terminationMessage;
  }

  @Override
  public String id() {
    return STEP_ID;
  }

  @Override
  public int retryCount() {
    return 0;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return context -> {
      final OperationContext opContext = Objects.requireNonNull(context.opContext());
      final List<RetiredTombstone> tombstones = tombstoneSource.tombstones(opContext);
      final String runId = runIdSupplier.get();
      final PreUpgradeCleanupAnalysisReport report = new PreUpgradeCleanupAnalysisReport(runId);
      log.info("{} run {}: {} tombstone(s)", id(), runId, tombstones.size());
      boolean incomplete = false;
      RetiredCleanupHistory history;
      boolean historyRead = true;
      try {
        history = historyStore.read(opContext);
      } catch (RuntimeException e) {
        log.warn("{}: couldn't read the cleanup history", id(), e);
        history = new RetiredCleanupHistory();
        historyRead = false;
        incomplete = true;
      }
      // A copy: the upgrade adds this version before it decides, and the analysis writes nothing.
      final RetiredCleanupHistory upgraded =
          RetiredCleanupRules.withRelease(
              new RetiredCleanupHistory().setReleases(history.getReleases()),
              version,
              tombstones,
              0L);
      for (RetiredTombstone tombstone : tombstones) {
        final RetiredTombstoneCleanupState state =
            history
                .getTombstones()
                .get(RetiredCleanupRules.stateKey(history.getTombstones(), tombstone));
        if (state != null
            && state.hasSettledInRelease()
            && !forceRescanTombstones.contains(tombstone)) {
          log.info(report.settledLine(tombstone, state.getSettledInRelease()));
          continue;
        }
        final RetiredCleanupRules.Decision decision =
            RetiredCleanupRules.decide(upgraded, version, tombstone);
        final String waitReason;
        if (!historyRead) {
          waitReason = DeleteRetiredEntitiesStep.HISTORY_UNREADABLE_REASON;
        } else if (decision.passes() || immediateDeleteTombstones.contains(tombstone)) {
          waitReason = null;
        } else {
          waitReason = decision.reason();
        }
        Map<String, String> previous = Map.of();
        RuntimeException unreadable = null;
        try {
          previous = previousRecords.apply(opContext, tombstone);
        } catch (RuntimeException e) {
          log.warn("{}: couldn't read the record of tombstone {}", id(), tombstone.key(), e);
          unreadable = e;
        }
        // Report-only, and a lock renewal that always holds: there is no lock.
        final RetiredTombstoneRun run =
            new RetiredTombstoneRun(opContext, runId, tombstone, true, previous, () -> true);
        boolean failed = !historyRead;
        if (unreadable == null) {
          // A skip, such as a lookup that couldn't look, means a deleting run wouldn't delete
          // either, and the report may miss references.
          failed |=
              processor.process(run) == DataHubUpgradeState.FAILED
                  || run.getReport().get(DeleteRetiredEntitiesStep.REASON_KEY) != null
                  || PreUpgradeCleanupAnalysisReport.hasUnknownLevel(run);
        } else {
          // Without the record the pending referrers are unknown, so the report would be partial.
          run.recordOutcome(
              DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_FAILED);
          run.recordOutcome(
              DeleteRetiredEntitiesStep.ERROR_KEY,
              UNREADABLE_RECORD_ERROR + ": " + DeleteRetiredEntitiesStep.describe(unreadable));
          failed = true;
        }
        incomplete |= failed;
        log.info(
            report.tombstoneLine(
                run,
                failed,
                waitReason,
                decision.deleteAfter() == null ? null : decision.deleteAfter().toString()));
      }
      final String runLine = report.runLine(incomplete);
      log.info(runLine);
      terminationMessage.accept(runLine);
      if (incomplete) {
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }
      return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
    };
  }
}

package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.datahub.upgrade.system.SystemUpdate;
import com.linkedin.datahub.upgrade.system.SystemUpdateNonBlocking;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.upgrade.RetiredCleanupHistory;
import com.linkedin.upgrade.RetiredCleanupReport;
import com.linkedin.upgrade.RetiredTombstoneCleanupState;
import com.linkedin.upgrade.RetiredTombstoneCleanupStateMap;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

/**
 * Deletes the data of retired entity types and aspects, one release after the tombstone ships, and
 * reports on every tombstone it doesn't delete yet. Runs last in {@link SystemUpdateNonBlocking},
 * on every upgrade, and last in the combined {@link SystemUpdate} job.
 *
 * <p>Each run:
 *
 * <ol>
 *   <li>does nothing when no name is retired;
 *   <li>takes the lock, or does nothing if another run holds it;
 *   <li>reads the {@link RetiredCleanupHistory} that {@link RecordRetiredReleaseStep} wrote at the
 *       start of the job, and skips each settled tombstone unless a forced re-scan names it;
 *   <li>decides for each tombstone whether this run deletes it. It does when the cleanup is on, the
 *       job deletes, the tombstone isn't paused, and {@link RetiredCleanupRules} lets it: this run
 *       is an upgrade from a release that also had the tombstone, or the immediate-delete override
 *       names it. Only {@link SystemUpdateNonBlocking} deletes, and a combined job that {@code
 *       deleteInCombinedJob} allows: on Kubernetes the combined system update runs before the
 *       rollout, while pods that still write the retired names may be running;
 *   <li>for each tombstone, in order: reads the record the last run that deleted saved for it,
 *       renews the lock, runs every check, then every handler, and saves what happened as the
 *       tombstone's record. A tombstone it doesn't delete runs in report-only mode, once per
 *       release: a rerun of the same release keeps the saved report;
 *   <li>works out the tombstone's status ({@value #STATUS_WAITING}, {@value #STATUS_NEEDS_ADMIN},
 *       {@value #STATUS_READY}, {@value #STATUS_DELETED} or {@value #STATUS_SETTLED}) and the
 *       earliest release it can delete after, adds them to the record, and stores how far its
 *       cleanup has come in the history.
 * </ol>
 *
 * <p>A check or handler that skips a tombstone, or a check or handler that fails, affects only that
 * tombstone; the next run tries it again. If the lock is lost or can't be read, before a tombstone
 * or while a check or handler renews it through {@link RetiredTombstoneRun#renewLock()}, the run
 * stops at once and doesn't save that tombstone's record, since another run may own the work. If
 * the previous record can't be read, the tombstone fails without saving a record, so the referrers
 * that record lists as not yet removed ({@link RetiredRecordKeys#pending}) aren't lost; the next
 * run reads them back. For the same reason a deleting run saves the record, as {@value
 * #STATUS_DELETING}, right after the {@link RetiredReferenceRemovingHandler} and before the
 * handlers that delete the type's data, such as the graph edges those referrers are found by; if
 * that save fails while referrers are pending, the tombstone fails before anything is deleted.
 * Every deleting run looks up and deletes again until the tombstone settles, which also removes
 * what older pods wrote after a rollback. A report-only run saves its records under their own urns,
 * so it never replaces the record of a run that deleted. A deleting run saves its record under both
 * urns, so the report-only urn always holds the latest run.
 *
 * <p>The step turns each record into metrics and a JSON log line, and logs one more line for the
 * run (see {@link RetiredRunTelemetry}). Checks, lookups and handlers only write the record.
 *
 * <p>The step reports FAILED when a check or handler failed for any tombstone, or when the run lost
 * the lock: that means it went longer than the lock TTL without renewing, or an operator reset the
 * lock, and another run may have worked on the same tombstone. It is optional, so the upgrade logs
 * that and carries on: the step never fails the upgrade.
 */
@Slf4j
public class DeleteRetiredEntitiesStep implements UpgradeStep {

  static final String STEP_ID = "delete-retired-entities";
  static final String RECORD_UPGRADE_ID_PREFIX = "delete-retired-entities-tombstone-";
  static final String REPORT_ONLY_RECORD_UPGRADE_ID_PREFIX =
      "delete-retired-entities-report-only-tombstone-";

  static final String STATUS_KEY = "status";
  static final String HISTORY_UNREADABLE_REASON = "the cleanup history couldn't be read";
  static final String REASON_KEY = "reason";
  static final String FAILED_CHECK_KEY = "failedCheck";
  static final String FAILED_HANDLER_KEY = "failedHandler";
  static final String ERROR_KEY = "error";
  static final String REPORT_ONLY_KEY = "reportOnly";
  static final String CLEANUP_STATUS_KEY = "cleanupStatus";

  /** The typed report saved next to each tombstone's record. */
  static final String REPORT_ASPECT_NAME = "retiredCleanupReport";

  static final String RELEASE_KEY = "release";
  static final String CAME_FROM_RELEASE_KEY = "cameFromRelease";
  static final String DELETE_AFTER_RELEASE_KEY = "deleteAfterRelease";
  static final String NOT_DELETED_REASON_KEY = "notDeletedReason";
  static final String ORIGINS_KEY = "origins";

  /** Separates the origins in {@link #ORIGINS_KEY}'s value. */
  static final String ORIGINS_SEPARATOR = ", ";

  /** Record keys only the step writes; checks and handlers can't report under them. */
  static final Set<String> RESERVED_KEYS =
      Set.of(
          STATUS_KEY,
          REASON_KEY,
          FAILED_CHECK_KEY,
          FAILED_HANDLER_KEY,
          ERROR_KEY,
          REPORT_ONLY_KEY,
          ORIGINS_KEY,
          CLEANUP_STATUS_KEY,
          RELEASE_KEY,
          CAME_FROM_RELEASE_KEY,
          DELETE_AFTER_RELEASE_KEY,
          NOT_DELETED_REASON_KEY);

  /** Every check passed and every handler finished. */
  static final String STATUS_DONE = "DONE";

  /** As {@link #STATUS_DONE}, in report-only mode: nothing was changed. */
  static final String STATUS_REPORTED = "REPORTED";

  /**
   * A check stopped the tombstone before any handler ran, or a handler stopped it with {@link
   * RetiredTombstoneSkippedException}, after the handlers before it ran. Saved with state ABORTED:
   * nothing more runs until the next run tries it again.
   */
  static final String STATUS_SKIPPED = "SKIPPED";

  /**
   * A check or handler threw. A failed check stops the tombstone before any handler runs; a failed
   * handler stops the handlers after it.
   */
  static final String STATUS_FAILED = "FAILED";

  /**
   * Every check passed and every handler finished, but a reference the cleanup removes is left,
   * listed as pending in the record. Saved with state IN_PROGRESS: the tombstone isn't done, and
   * the next run tries the left references again.
   */
  static final String STATUS_REFERENCES_LEFT = "REFERENCES_LEFT";

  /**
   * The references were handled and the run went on to delete the type's data. Saved with state
   * IN_PROGRESS before that delete starts, with the referrers not yet removed; a record that keeps
   * it means the run stopped while deleting.
   */
  static final String STATUS_DELETING = "DELETING";

  static final String PENDING_NOT_SAVED_ERROR =
      "the record with the referrers not yet removed couldn't be saved, so nothing of the type's"
          + " data is deleted";

  /**
   * The history doesn't let this run delete the tombstone yet, or a check or handler stopped the
   * run before it could tell: the record's reason, failed check or failed handler says why.
   */
  static final String STATUS_WAITING = "WAITING";

  /** References block the delete; an admin must remove them. */
  static final String STATUS_NEEDS_ADMIN = "NEEDS_ADMIN";

  /**
   * The history, or the immediate-delete override, lets the tombstone be deleted, every check
   * passed and found nothing that blocks it, but this run didn't delete: the cleanup is off or
   * paused, or the run isn't in a job that deletes.
   */
  static final String STATUS_READY = "READY";

  /** This run deleted the tombstone's data. */
  static final String STATUS_DELETED = "DELETED";

  /** A full scan after the delete found nothing; later runs skip the tombstone. */
  static final String STATUS_SETTLED = "SETTLED";

  private final EntityService<?> entityService;
  private final RetiredTombstoneSource tombstoneSource;
  private final RetiredTombstoneProcessor processor;
  private final DeleteRetiredEntitiesLock lock;
  private final RetiredCleanupHistoryStore historyStore;
  private final String version;
  private final boolean deletesEnabled;
  private final boolean deleteInCombinedJob;
  private final RetiredTombstoneKeys pausedTombstones;
  private final RetiredTombstoneKeys immediateDeleteTombstones;
  private final RetiredTombstoneKeys forceRescanTombstones;
  private final Supplier<String> runIdSupplier;

  /**
   * @param version this build's version, as {@code GitVersion} reports it; the history must show it
   *     as the newest entry for the step to delete
   * @param deletesEnabled whether the cleanup deletes at all; when false every tombstone is only
   *     reported
   * @param pausedTombstones tombstones that are only reported
   * @param immediateDeleteTombstones tombstones deleted without waiting for the release after the
   *     one that ships them
   * @param forceRescanTombstones tombstones processed even when settled or already reported
   */
  @Builder
  public DeleteRetiredEntitiesStep(
      @Nonnull final EntityService<?> entityService,
      @Nonnull final RetiredTombstoneSource tombstoneSource,
      @Nonnull final List<RetiredTombstoneCheck> checks,
      @Nonnull final List<RetiredTombstoneHandler> handlers,
      @Nonnull final DeleteRetiredEntitiesLock lock,
      @Nonnull final RetiredCleanupHistoryStore historyStore,
      @Nonnull final String version,
      final boolean deletesEnabled,
      final boolean deleteInCombinedJob,
      @Nonnull final RetiredTombstoneKeys pausedTombstones,
      @Nonnull final RetiredTombstoneKeys immediateDeleteTombstones,
      @Nonnull final RetiredTombstoneKeys forceRescanTombstones,
      @Nonnull final Supplier<String> runIdSupplier) {
    this.entityService = Objects.requireNonNull(entityService, "entityService");
    this.tombstoneSource = Objects.requireNonNull(tombstoneSource, "tombstoneSource");
    this.processor = new RetiredTombstoneProcessor(checks, handlers, this::saveBeforeDeleting);
    this.lock = Objects.requireNonNull(lock, "lock");
    this.historyStore = Objects.requireNonNull(historyStore, "historyStore");
    this.version = Objects.requireNonNull(version, "version");
    this.deletesEnabled = deletesEnabled;
    this.deleteInCombinedJob = deleteInCombinedJob;
    this.pausedTombstones = Objects.requireNonNull(pausedTombstones, "pausedTombstones");
    this.immediateDeleteTombstones =
        Objects.requireNonNull(immediateDeleteTombstones, "immediateDeleteTombstones");
    this.forceRescanTombstones =
        Objects.requireNonNull(forceRescanTombstones, "forceRescanTombstones");
    this.runIdSupplier = Objects.requireNonNull(runIdSupplier, "runIdSupplier");
  }

  @Override
  public String id() {
    return STEP_ID;
  }

  @Override
  public boolean isOptional() {
    return true;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return context -> {
      final boolean anyFailed = run(Objects.requireNonNull(context));
      return new DefaultUpgradeStepResult(
          id(), anyFailed ? DataHubUpgradeState.FAILED : DataHubUpgradeState.SUCCEEDED);
    };
  }

  /**
   * What this run does with one tombstone.
   *
   * @param state the tombstone's state in the history, or null when there is none
   * @param mayDelete whether the history, or the immediate-delete override, lets it be deleted
   * @param deletes whether the run deletes it; otherwise it only reports it
   * @param notDeletedReason why it doesn't delete it, or null when it does
   */
  private record Plan(
      @Nonnull RetiredTombstone tombstone,
      @Nullable RetiredTombstoneCleanupState state,
      @Nonnull RetiredCleanupRules.Decision decision,
      boolean mayDelete,
      boolean deletes,
      @Nullable String notDeletedReason) {}

  /**
   * How one tombstone ended in this run.
   *
   * @param recordSaved whether its record was written under every urn, so the report it holds can
   *     be kept
   * @param report the typed report saved with the record
   */
  private record Outcome(
      @Nonnull DataHubUpgradeState state,
      boolean foundNothing,
      boolean settles,
      boolean recordSaved,
      @Nonnull RetiredCleanupReport report) {}

  /** Returns true if a check or handler failed for any tombstone, or the run lost the lock. */
  private boolean run(@Nonnull final UpgradeContext context) {
    final String upgradeId = context.upgrade().id();
    final boolean jobDeletes =
        SystemUpdateNonBlocking.class.getSimpleName().equals(upgradeId)
            || (deleteInCombinedJob && SystemUpdate.class.getSimpleName().equals(upgradeId));
    final OperationContext opContext = Objects.requireNonNull(context.opContext());
    final List<RetiredTombstone> tombstones = tombstoneSource.tombstones(opContext);
    if (tombstones.isEmpty()) {
      log.info("{}: no entity type or aspect is retired", id());
      return false;
    }
    pausedTombstones.warnAboutUnmatched(tombstones);
    immediateDeleteTombstones.warnAboutUnmatched(tombstones);
    forceRescanTombstones.warnAboutUnmatched(tombstones);
    if (deletesEnabled && !jobDeletes) {
      // WARN: a deployment that runs only the combined job on Kubernetes never deletes anything,
      // and should see why.
      log.warn(
          "{} deletes only in {}, which runs after the rollout; only reporting in {}",
          id(),
          SystemUpdateNonBlocking.class.getSimpleName(),
          upgradeId);
    }
    final String runId = runIdSupplier.get();
    boolean anyFailed = false;
    // tryAcquire sits inside the try: if it throws after its write committed, release still frees
    // the lock. release does nothing when this run doesn't hold it.
    try {
      if (!lock.tryAcquire(opContext, runId)) {
        log.warn("{}: another cleanup run holds the lock; doing nothing in this run", id());
        return false;
      }
      final long lockedAtNanos = System.nanoTime();
      RetiredCleanupHistory history;
      boolean historyRead = true;
      try {
        history = historyStore.read(opContext);
      } catch (RuntimeException e) {
        // Without the history nothing may wait out its release, and nothing can be skipped as
        // settled or already reported, so every tombstone is reported again and none is deleted,
        // not even one the immediate-delete override names: its first delete couldn't be stored.
        log.warn("{}: couldn't read the cleanup history; only reporting in this run", id(), e);
        history = new RetiredCleanupHistory();
        historyRead = false;
      }
      final List<Plan> plans = new ArrayList<>();
      for (RetiredTombstone tombstone : tombstones) {
        plan(tombstone, history, historyRead, jobDeletes).ifPresent(plans::add);
      }
      if (plans.isEmpty()) {
        return false;
      }
      final boolean reportOnly = plans.stream().noneMatch(Plan::deletes);
      log.info(
          "{} run {}: {} of {} tombstone(s) to process{}",
          id(),
          runId,
          plans.size(),
          tombstones.size(),
          reportOnly ? ", report-only" : "");
      final RetiredRunTelemetry telemetry =
          new RetiredRunTelemetry(
              opContext.getMetricUtils().orElse(null),
              runId,
              reportOnly,
              plans.size(),
              lockedAtNanos);
      for (Plan plan : plans) {
        final Map<String, String> previous;
        try {
          previous = previousRecord(opContext, entityService, plan.tombstone());
        } catch (RuntimeException e) {
          log.warn(
              "{}: couldn't read the record of tombstone {}; skipping it without saving a record,"
                  + " so the references it lists as not yet removed are kept",
              id(),
              plan.tombstone().key(),
              e);
          anyFailed = true;
          continue;
        }
        final RetiredTombstoneRun run =
            new RetiredTombstoneRun(
                opContext,
                runId,
                plan.tombstone(),
                !plan.deletes(),
                previous,
                () -> lock.renew(opContext, runId));
        try {
          run.renewLock();
          final Outcome outcome = process(run, plan);
          telemetry.tombstoneFinished(run, outcome.report());
          anyFailed |= outcome.state() == DataHubUpgradeState.FAILED;
          if (historyRead) {
            saveState(run, plan, outcome);
          }
        } catch (RetiredEntitiesLockLostException e) {
          log.warn(
              "{} run {} lost the lock, or couldn't read it, at tombstone {}; stopping this run",
              id(),
              runId,
              plan.tombstone().key(),
              e);
          telemetry.runFinished(true, System.nanoTime());
          return true;
        }
      }
      telemetry.runFinished(false, System.nanoTime());
    } finally {
      lock.release(opContext, runId);
    }
    return anyFailed;
  }

  /** What this run does with {@code tombstone}, or empty when it skips it. */
  @Nonnull
  private Optional<Plan> plan(
      @Nonnull final RetiredTombstone tombstone,
      @Nonnull final RetiredCleanupHistory history,
      final boolean historyRead,
      final boolean jobDeletes) {
    final RetiredTombstoneCleanupState state =
        history
            .getTombstones()
            .get(RetiredCleanupRules.stateKey(history.getTombstones(), tombstone));
    final boolean forced = forceRescanTombstones.contains(tombstone);
    if (state != null && state.hasSettledInRelease() && !forced) {
      log.info(
          "{}: tombstone {} settled in release {}; skipping it",
          id(),
          tombstone.key(),
          state.getSettledInRelease());
      return Optional.empty();
    }
    final RetiredCleanupRules.Decision decision =
        RetiredCleanupRules.decide(history, version, tombstone);
    final boolean mayDelete =
        historyRead && (decision.passes() || immediateDeleteTombstones.contains(tombstone));
    final String notDeletedReason;
    if (!historyRead) {
      notDeletedReason = HISTORY_UNREADABLE_REASON;
    } else if (!deletesEnabled) {
      notDeletedReason = "the cleanup is off";
    } else if (!jobDeletes) {
      notDeletedReason = "this job doesn't delete";
    } else if (pausedTombstones.contains(tombstone)) {
      notDeletedReason = "paused";
    } else if (!mayDelete) {
      notDeletedReason = decision.reason();
    } else {
      notDeletedReason = null;
    }
    final boolean deletes = notDeletedReason == null;
    if (!deletes
        && !forced
        && state != null
        && decision.release() != null
        && decision.release().toString().equals(state.getReportedInRelease())) {
      log.info(
          "{}: tombstone {} was reported in release {} already; keeping that report",
          id(),
          tombstone.key(),
          decision.release());
      return Optional.empty();
    }
    return Optional.of(new Plan(tombstone, state, decision, mayDelete, deletes, notDeletedReason));
  }

  @Nonnull
  private Outcome process(@Nonnull final RetiredTombstoneRun run, @Nonnull final Plan plan) {
    run.recordOutcome(REPORT_ONLY_KEY, String.valueOf(run.isReportOnly()));
    final List<String> origins = run.getTombstone().origins();
    if (!origins.isEmpty()) {
      run.recordOutcome(ORIGINS_KEY, String.join(ORIGINS_SEPARATOR, origins));
    }
    final RetiredCleanupRules.Decision decision = plan.decision();
    if (decision.release() != null) {
      run.recordOutcome(RELEASE_KEY, decision.release().toString());
    }
    if (decision.cameFrom() != null) {
      run.recordOutcome(CAME_FROM_RELEASE_KEY, decision.cameFrom().toString());
    }
    if (decision.deleteAfter() != null) {
      run.recordOutcome(DELETE_AFTER_RELEASE_KEY, decision.deleteAfter().toString());
    }
    if (plan.notDeletedReason() != null) {
      run.recordOutcome(NOT_DELETED_REASON_KEY, plan.notDeletedReason());
    }
    final DataHubUpgradeState state = processor.process(run);
    final List<RetiredRecordStore> stores =
        RetiredRecordStore.readAll(run.getReport(), plan.tombstone().key());
    final boolean foundNothing = RetiredRecordStore.foundNothing(stores);
    final boolean finished = state == DataHubUpgradeState.SUCCEEDED && !run.isReportOnly();
    // References left: every handler ran and the data is deleted; only the pending referrers wait.
    final boolean deleted = finished || state == DataHubUpgradeState.IN_PROGRESS;
    final boolean settles =
        finished && RetiredCleanupRules.settles(plan.state(), decision, foundNothing);
    final String status;
    if (RetiredRecordStore.blockers(stores) > 0) {
      status = STATUS_NEEDS_ADMIN;
    } else if (deleted) {
      status = settles ? STATUS_SETTLED : STATUS_DELETED;
    } else if (plan.mayDelete() && state == DataHubUpgradeState.SUCCEEDED) {
      // Only when every check passed: a run a check stopped didn't look for blockers.
      status = STATUS_READY;
    } else {
      status = STATUS_WAITING;
    }
    run.recordOutcome(CLEANUP_STATUS_KEY, status);
    final RetiredCleanupReport report =
        RetiredCleanupReports.of(run.getTombstone(), run.getReport(), stores, run.isReportOnly());
    final boolean recordSaved = saveRecord(run, state, report);
    return new Outcome(state, foundNothing, settles, recordSaved, report);
  }

  /**
   * Stores how far the tombstone's cleanup has come: the release of its latest delete that found
   * data, the release it settled in, or the release whose report this run saved. Those need a
   * readable current release. A settled tombstone whose forced re-scan still found data is
   * unsettled, whether or not this run deleted: otherwise later runs would skip it for good. A
   * failure is logged: the next run works from the history as it was.
   */
  private void saveState(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Plan plan,
      @Nonnull final Outcome outcome) {
    final RetiredRelease release = plan.decision().release();
    final boolean failed = outcome.state() == DataHubUpgradeState.FAILED;
    final boolean deleted =
        release != null && outcome.state() == DataHubUpgradeState.SUCCEEDED && !run.isReportOnly();
    final boolean reported = release != null && !plan.deletes() && !failed && outcome.recordSaved();
    final boolean unsettles =
        !failed
            && !outcome.foundNothing()
            && plan.state() != null
            && plan.state().hasSettledInRelease();
    if (!deleted && !reported && !unsettles) {
      return;
    }
    final String tombstoneKey = plan.tombstone().key();
    try {
      historyStore.update(
          run.getOpContext(),
          history -> {
            final String key =
                RetiredCleanupRules.stateKey(history.getTombstones(), plan.tombstone());
            final RetiredTombstoneCleanupState state = copyOf(history.getTombstones().get(key));
            if (deleted) {
              // The latest release that deleted data, so a tombstone settles only in a release
              // after its last delete, and a rerun of that release never settles it.
              if (!state.hasDeletedInRelease() || !outcome.foundNothing()) {
                state.setDeletedInRelease(release.toString());
              }
              // Only once the record holds this run's report: a settled tombstone is skipped, so a
              // report that wasn't saved would never be written.
              if (outcome.settles() && outcome.recordSaved()) {
                state.setSettledInRelease(release.toString());
              }
            }
            if (reported) {
              state.setReportedInRelease(release.toString());
            }
            if (!outcome.foundNothing() && !failed) {
              state.removeSettledInRelease();
            }
            // A copy: a field left at its default holds a read-only map.
            final RetiredTombstoneCleanupStateMap tombstones =
                new RetiredTombstoneCleanupStateMap(history.getTombstones());
            tombstones.put(key, state);
            return history.setTombstones(tombstones);
          });
    } catch (RuntimeException e) {
      log.warn("{}: failed to store the cleanup state of tombstone {}", id(), tombstoneKey, e);
    }
  }

  @Nonnull
  private static RetiredTombstoneCleanupState copyOf(
      @Nullable final RetiredTombstoneCleanupState state) {
    if (state == null) {
      return new RetiredTombstoneCleanupState();
    }
    try {
      return state.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * The record the last run that deleted saved for {@code tombstone}, or an empty map when there is
   * none. A report-only run reads it too, so it reports the same pending referrers, and so does the
   * pre-upgrade analysis.
   *
   * @throws RuntimeException if the record can't be read
   */
  @Nonnull
  public static Map<String, String> previousRecord(
      @Nonnull final OperationContext opContext,
      @Nonnull final EntityService<?> entityService,
      @Nonnull final RetiredTombstone tombstone) {
    return BootstrapStep.getUpgradeResult(opContext, recordUrn(tombstone, false), entityService)
        .filter(DataHubUpgradeResult::hasResult)
        .<Map<String, String>>map(result -> Map.copyOf(result.getResult()))
        .orElse(Map.of());
  }

  /**
   * Saves the record under the run's own urn. A deleting run also saves it under the report-only
   * urn, so that urn always shows the latest run of either kind, while a report-only run never
   * replaces a deleting run's record. Returns whether every record was written, so a tombstone
   * settles, and later runs skip it, only once neither urn keeps an older report.
   */
  private boolean saveRecord(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final DataHubUpgradeState state,
      @Nonnull final RetiredCleanupReport report) {
    try {
      writeRecord(run, recordUrn(run.getTombstone(), run.isReportOnly()), state, report);
    } catch (RuntimeException e) {
      log.warn("{}: failed to save the record for tombstone {}", id(), run.getTombstone().key(), e);
      return false;
    }
    if (run.isReportOnly()) {
      return true;
    }
    try {
      writeRecord(run, recordUrn(run.getTombstone(), true), state, report);
    } catch (RuntimeException e) {
      log.warn(
          "{}: failed to save the latest-run copy of the record for tombstone {}",
          id(),
          run.getTombstone().key(),
          e);
      return false;
    }
    return true;
  }

  /** Writes the run's record and its typed report to {@code urn}, throwing if either fails. */
  private void writeRecord(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Urn urn,
      @Nonnull final DataHubUpgradeState state,
      @Nonnull final RetiredCleanupReport report) {
    BootstrapStep.setUpgradeResult(run.getOpContext(), urn, entityService, state, run.getReport());
    final RuntimeException failed =
        RetiredUpgradeAspects.write(
            entityService,
            run.getOpContext(),
            urn,
            REPORT_ASPECT_NAME,
            report,
            ChangeType.UPSERT,
            null,
            System.currentTimeMillis());
    if (failed != null) {
      throw failed;
    }
  }

  /**
   * Saves the record of a deleting run as in progress, under both urns, before the handlers that
   * delete the type's own data run, so its pending referrers outlive them. The record and the typed
   * report say {@value #STATUS_DELETING} until the final save replaces them, so a run that stops
   * while deleting doesn't leave the previous run's report in place. Returns whether the run's own
   * record was written; a copy or a report that can't be written is only logged.
   */
  private boolean saveBeforeDeleting(@Nonnull final RetiredTombstoneRun run) {
    // The cleanup status shares the run status's value: both say the delete has started.
    run.recordOutcome(CLEANUP_STATUS_KEY, STATUS_DELETING);
    final RetiredCleanupReport report =
        RetiredCleanupReports.of(
            run.getTombstone(),
            run.getReport(),
            RetiredRecordStore.readAll(run.getReport(), run.getTombstone().key()),
            false);
    try {
      saveInProgress(run, recordUrn(run.getTombstone(), false), report);
    } catch (RuntimeException e) {
      log.warn(
          "{}: failed to save the in-progress record for tombstone {}",
          id(),
          run.getTombstone().key(),
          e);
      return false;
    }
    // Later runs read the pending referrers from the run's own record, so a copy that can't be
    // written doesn't stop the delete.
    try {
      saveInProgress(run, recordUrn(run.getTombstone(), true), report);
    } catch (RuntimeException e) {
      log.warn(
          "{}: failed to save the latest-run copy of the in-progress record for tombstone {}",
          id(),
          run.getTombstone().key(),
          e);
    }
    return true;
  }

  /**
   * Writes the in-progress record to {@code urn}, throwing if it fails, then its typed report,
   * which is only logged if it fails.
   */
  private void saveInProgress(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Urn urn,
      @Nonnull final RetiredCleanupReport report) {
    BootstrapStep.setUpgradeResult(
        run.getOpContext(), urn, entityService, DataHubUpgradeState.IN_PROGRESS, run.getReport());
    final RuntimeException failed =
        RetiredUpgradeAspects.write(
            entityService,
            run.getOpContext(),
            urn,
            REPORT_ASPECT_NAME,
            report,
            ChangeType.UPSERT,
            null,
            System.currentTimeMillis());
    if (failed != null) {
      log.warn(
          "{}: failed to save the in-progress report for tombstone {}",
          id(),
          run.getTombstone().key(),
          failed);
    }
  }

  /**
   * The exception's class and its message, cut as {@link RetiredRecordKeys#cut} cuts a value, so a
   * huge message can't bloat or break the record.
   */
  @Nonnull
  static String describe(@Nonnull final Throwable e) {
    final String message = e.getMessage();
    if (message == null) {
      return e.getClass().getSimpleName();
    }
    return e.getClass().getSimpleName() + ": " + RetiredRecordKeys.cut(message);
  }

  @Nonnull
  static Urn recordUrn(@Nonnull final RetiredTombstone tombstone, final boolean reportOnly) {
    final String prefix =
        reportOnly ? REPORT_ONLY_RECORD_UPGRADE_ID_PREFIX : RECORD_UPGRADE_ID_PREFIX;
    return Objects.requireNonNull(BootstrapStep.getUpgradeUrn(prefix + tombstone.key()));
  }
}

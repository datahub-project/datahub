package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.upgrade.DataHubUpgradeState;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Runs every check, then every handler, for one tombstone, and writes the outcome into the run's
 * record. Shared by the cleanup step and the pre-upgrade analysis, so both look in the same places.
 */
@Slf4j
final class RetiredTombstoneProcessor {

  private final List<RetiredTombstoneCheck> checks;
  private final List<RetiredTombstoneHandler> handlers;
  private final Predicate<RetiredTombstoneRun> saveBeforeDeleting;

  /**
   * @param saveBeforeDeleting saves a deleting run's record right after the {@link
   *     RetiredReferenceRemovingHandler}, before the handlers that delete the type's own data, and
   *     returns whether it was saved
   */
  RetiredTombstoneProcessor(
      @Nonnull final List<RetiredTombstoneCheck> checks,
      @Nonnull final List<RetiredTombstoneHandler> handlers,
      @Nonnull final Predicate<RetiredTombstoneRun> saveBeforeDeleting) {
    this.checks = List.copyOf(checks);
    this.handlers = List.copyOf(handlers);
    this.saveBeforeDeleting = saveBeforeDeleting;
  }

  @Nonnull
  DataHubUpgradeState process(@Nonnull final RetiredTombstoneRun run) {
    for (RetiredTombstoneCheck check : checks) {
      final Optional<String> skipReason;
      try {
        skipReason = check.skipReason(run);
      } catch (RetiredEntitiesLockLostException e) {
        throw e;
      } catch (RuntimeException e) {
        // A failure, not a skip: a check that can't answer, for example because search is down,
        // must show up in the step's result, not pass as a deliberate skip.
        log.warn(
            "{}: check {} failed for tombstone {}; the next run tries again",
            DeleteRetiredEntitiesStep.STEP_ID,
            check.id(),
            run.getTombstone().key(),
            e);
        run.recordOutcome(
            DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_FAILED);
        run.recordOutcome(DeleteRetiredEntitiesStep.FAILED_CHECK_KEY, check.id());
        run.recordOutcome(
            DeleteRetiredEntitiesStep.ERROR_KEY, DeleteRetiredEntitiesStep.describe(e));
        return DataHubUpgradeState.FAILED;
      }
      if (skipReason.isPresent()) {
        run.recordOutcome(
            DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_SKIPPED);
        run.recordOutcome(
            DeleteRetiredEntitiesStep.REASON_KEY, check.id() + ": " + skipReason.get());
        return DataHubUpgradeState.ABORTED;
      }
    }
    for (RetiredTombstoneHandler handler : handlers) {
      try {
        handler.handle(run);
        if (handler instanceof RetiredReferenceRemovingHandler && !run.isReportOnly()) {
          // The pending referrers are found only through the type's graph edges and its other
          // data, which the handlers after this one delete; once that's gone, only this record
          // holds them, so it must be stored before.
          run.recordOutcome(
              DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_DELETING);
          if (!saveBeforeDeleting.test(run) && run.hasPending()) {
            run.recordOutcome(
                DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_FAILED);
            run.recordOutcome(DeleteRetiredEntitiesStep.FAILED_HANDLER_KEY, handler.id());
            run.recordOutcome(
                DeleteRetiredEntitiesStep.ERROR_KEY,
                DeleteRetiredEntitiesStep.PENDING_NOT_SAVED_ERROR);
            return DataHubUpgradeState.FAILED;
          }
        }
      } catch (RetiredEntitiesLockLostException e) {
        throw e;
      } catch (RetiredTombstoneSkippedException e) {
        run.recordOutcome(
            DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_SKIPPED);
        run.recordOutcome(
            DeleteRetiredEntitiesStep.REASON_KEY, handler.id() + ": " + e.getReason());
        return DataHubUpgradeState.ABORTED;
      } catch (RuntimeException e) {
        log.warn(
            "{}: handler {} failed for tombstone {}; the next run tries again",
            DeleteRetiredEntitiesStep.STEP_ID,
            handler.id(),
            run.getTombstone().key(),
            e);
        run.recordOutcome(
            DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_FAILED);
        run.recordOutcome(DeleteRetiredEntitiesStep.FAILED_HANDLER_KEY, handler.id());
        run.recordOutcome(
            DeleteRetiredEntitiesStep.ERROR_KEY, DeleteRetiredEntitiesStep.describe(e));
        return DataHubUpgradeState.FAILED;
      }
    }
    if (!run.isReportOnly() && run.hasPending()) {
      run.recordOutcome(
          DeleteRetiredEntitiesStep.STATUS_KEY, DeleteRetiredEntitiesStep.STATUS_REFERENCES_LEFT);
      return DataHubUpgradeState.IN_PROGRESS;
    }
    run.recordOutcome(
        DeleteRetiredEntitiesStep.STATUS_KEY,
        run.isReportOnly()
            ? DeleteRetiredEntitiesStep.STATUS_REPORTED
            : DeleteRetiredEntitiesStep.STATUS_DONE);
    return DataHubUpgradeState.SUCCEEDED;
  }
}

package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordLookup.Candidate;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordLookup.Decision;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Deletes the records that exist only for entities of a retired type, such as incidents and
 * assertions on them, before the type's own data. Runs first among the handlers, once the lookups
 * check has passed, so no record it deletes is also a Stop reference.
 *
 * <p>For each {@link RetiredRecordLookup}, in order, it searches the records again, a page at a
 * time, and deletes each one that every entity it is about is of the type, through the lookup's
 * {@link RetiredRecordLookup#delete}: the product's normal hard delete for the kind, so the
 * record's delete hooks run. A record that also names an entity of another type is left alone. It
 * renews the lock between pages.
 *
 * <p>A failed delete, or a record it can't read, is logged and counted, and the handler carries on
 * with the other records. Once every lookup has run, it fails the tombstone if any did, so the
 * type's own data, including the graph edges that may be the only way a later run finds the record
 * again, stays until a later run deletes every record. A search that fails, or a page it can't
 * read, fails the tombstone at once, as any handler failure does.
 *
 * <p>The record gets, for each lookup that ran, {@code count.<id>.deleted} and {@code
 * count.<id>.failed}: the deletes that failed and the records it couldn't read on this pass,
 * replacing the lookup's count, and {@code <id>.deleteError} with the first failed record and why.
 *
 * <p>Before its first delete in a run, it rechecks that the rollout is still finished, since a
 * deleted record can't be brought back, and skips the tombstone if not. In report-only mode, and
 * for an aspect tombstone, it does nothing: the lookups check has already recorded what would be
 * deleted.
 */
@Slf4j
public class DeleteRetiredRecordsHandler implements RetiredTombstoneHandler {

  static final String ID = "deleteRecords";
  static final String DELETE_ERROR = "deleteError";

  private final List<RetiredRecordLookup> lookups;
  private final RolloutFinishedCheck rolloutFinishedCheck;

  public DeleteRetiredRecordsHandler(
      @Nonnull final List<RetiredRecordLookup> lookups,
      @Nonnull final RolloutFinishedCheck rolloutFinishedCheck) {
    this.lookups = List.copyOf(lookups);
    this.rolloutFinishedCheck =
        Objects.requireNonNull(rolloutFinishedCheck, "rolloutFinishedCheck");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  /**
   * @throws RetiredTombstoneSkippedException if the rollout changed before the first delete
   */
  @Override
  public void handle(@Nonnull final RetiredTombstoneRun run) {
    if (run.isReportOnly() || run.getTombstone().isAspect()) {
      return;
    }
    final AtomicBoolean rolloutRechecked = new AtomicBoolean();
    long failedTotal = 0;
    boolean first = true;
    for (RetiredRecordLookup lookup : lookups) {
      if (!first) {
        run.renewLock();
      }
      first = false;
      final AtomicLong deleted = new AtomicLong();
      final AtomicLong failed = new AtomicLong();
      final AtomicReference<String> firstError = new AtomicReference<>();
      try {
        lookup.forEachPage(
            run,
            page -> {
              for (Candidate candidate : page) {
                if (candidate.decision() == Decision.UNREADABLE) {
                  failed.incrementAndGet();
                  firstError.compareAndSet(null, candidate.urn() + ": unreadable");
                  continue;
                }
                if (candidate.decision() != Decision.DELETE) {
                  continue;
                }
                if (rolloutRechecked.compareAndSet(false, true)) {
                  rolloutFinishedCheck.requireStillFinished(run);
                }
                try {
                  lookup.delete(run.getOpContext(), candidate.urn());
                  deleted.incrementAndGet();
                } catch (Exception e) {
                  failed.incrementAndGet();
                  log.warn(
                      "{}: couldn't delete {} for retired entity type {}; the next run tries again",
                      lookup.id(),
                      candidate.urn(),
                      run.getTombstone().entityType(),
                      e);
                  firstError.compareAndSet(
                      null, candidate.urn() + ": " + DeleteRetiredEntitiesStep.describe(e));
                }
              }
            });
      } finally {
        run.report(
            RetiredRecordKeys.count(lookup.id(), Outcome.DELETED), String.valueOf(deleted.get()));
        run.report(
            RetiredRecordKeys.count(lookup.id(), Outcome.FAILED), String.valueOf(failed.get()));
        if (firstError.get() != null) {
          run.report(
              RetiredRecordKeys.detail(lookup.id(), DELETE_ERROR),
              RetiredRecordKeys.cut(firstError.get()));
        }
      }
      failedTotal += failed.get();
      if (deleted.get() > 0 || failed.get() > 0) {
        log.info(
            "{}: deleted {} and failed {} {} record(s) for retired entity type {}",
            ID,
            deleted.get(),
            failed.get(),
            lookup.recordEntityName(),
            run.getTombstone().entityType());
      }
    }
    if (failedTotal > 0) {
      throw new IllegalStateException(
          failedTotal
              + " record(s) for retired entity type "
              + run.getTombstone().entityType()
              + " couldn't be deleted or read; the type's own data stays until they are");
    }
  }
}

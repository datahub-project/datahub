package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordLookup.Candidate;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordLookup.Decision;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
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
 * <p>A page's deletes run on the {@link RetiredWriterPool}'s writers at once, and the page is done
 * before the next one is read. Lookups run one after the other, in order, since a later kind's
 * delete may depend on an earlier one's: incidents go before the assertions whose delete also
 * touches them.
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
  private final RetiredWriterPool writerPool;

  /**
   * @param writerPool the writers that delete the records
   */
  public DeleteRetiredRecordsHandler(
      @Nonnull final List<RetiredRecordLookup> lookups,
      @Nonnull final RolloutFinishedCheck rolloutFinishedCheck,
      @Nonnull final RetiredWriterPool writerPool) {
    this.lookups = List.copyOf(lookups);
    this.rolloutFinishedCheck =
        Objects.requireNonNull(rolloutFinishedCheck, "rolloutFinishedCheck");
    this.writerPool = Objects.requireNonNull(writerPool, "writerPool");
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
    try (RetiredWriterPool.Pass writes = writerPool.open(run, 0)) {
      boolean first = true;
      for (RetiredRecordLookup lookup : lookups) {
        if (!first) {
          writes.renewLock();
        }
        first = false;
        failedTotal += deleteAll(run, lookup, writes, rolloutRechecked);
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

  /** Deletes the lookup's records and returns how many couldn't be deleted or read. */
  private long deleteAll(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final RetiredRecordLookup lookup,
      @Nonnull final RetiredWriterPool.Pass writes,
      @Nonnull final AtomicBoolean rolloutRechecked) {
    final LongAdder deleted = new LongAdder();
    final LongAdder failed = new LongAdder();
    final RetiredWriterPool.FirstFailure firstError = new RetiredWriterPool.FirstFailure();
    final AtomicLong nextOrder = new AtomicLong();
    try {
      lookup.forEachPage(
          run,
          page -> {
            final List<Deleting> deletes = new ArrayList<>();
            for (Candidate candidate : page) {
              if (candidate.decision() == Decision.UNREADABLE) {
                failed.increment();
                firstError.record(nextOrder.getAndIncrement(), candidate.urn() + ": unreadable");
              } else if (candidate.decision() == Decision.DELETE) {
                deletes.add(new Deleting(candidate.urn(), nextOrder.getAndIncrement()));
              }
            }
            if (!deletes.isEmpty() && rolloutRechecked.compareAndSet(false, true)) {
              rolloutFinishedCheck.requireStillFinished(run);
            }
            writes.writeAll(
                deletes,
                deleting -> {
                  delete(run, lookup, deleting, deleted, failed, firstError);
                  return null;
                },
                (deleting, nothing) -> {});
          });
    } finally {
      run.report(
          RetiredRecordKeys.count(lookup.id(), Outcome.DELETED), String.valueOf(deleted.sum()));
      run.report(
          RetiredRecordKeys.count(lookup.id(), Outcome.FAILED), String.valueOf(failed.sum()));
      if (firstError.message() != null) {
        run.report(
            RetiredRecordKeys.detail(lookup.id(), DELETE_ERROR),
            RetiredRecordKeys.cut(firstError.message()));
      }
    }
    if (deleted.sum() > 0 || failed.sum() > 0) {
      log.info(
          "{}: deleted {} and failed {} {} record(s) for retired entity type {}",
          ID,
          deleted.sum(),
          failed.sum(),
          lookup.recordEntityName(),
          run.getTombstone().entityType());
    }
    return failed.sum();
  }

  /** Deletes one record. Runs on a writer. */
  private static void delete(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final RetiredRecordLookup lookup,
      @Nonnull final Deleting deleting,
      @Nonnull final LongAdder deleted,
      @Nonnull final LongAdder failed,
      @Nonnull final RetiredWriterPool.FirstFailure firstError) {
    try {
      lookup.delete(run.getOpContext(), deleting.urn());
      deleted.increment();
    } catch (Exception e) {
      failed.increment();
      log.warn(
          "{}: couldn't delete {} for retired entity type {}; the next run tries again",
          lookup.id(),
          deleting.urn(),
          run.getTombstone().entityType(),
          e);
      firstError.record(
          deleting.order(), deleting.urn() + ": " + DeleteRetiredEntitiesStep.describe(e));
    }
  }

  /**
   * One record handed to the writers.
   *
   * @param order its place among the lookup's deletes, so the first failure is the same whatever
   *     the number of writers
   */
  private record Deleting(@Nonnull Urn urn, long order) {}
}

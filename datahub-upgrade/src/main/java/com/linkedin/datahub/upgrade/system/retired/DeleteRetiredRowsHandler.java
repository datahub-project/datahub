package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.DELETED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FOUND;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.SKIP_REASON;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.count;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.detail;

import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Deletes a retired entity type's rows from one {@link RetiredUrnRows} store, in batches of urns.
 * Each batch is found after the last urn of the one before, by the urn prefix {@code
 * urn:li:<entityType>:}, so a name that only starts with the type's name, such as {@code foobar}
 * for {@code foo}, is never matched. A run that stops part way leaves whole urns behind, and the
 * next run lists what is left.
 *
 * <p>Record keys, for store {@code s}:
 *
 * <ul>
 *   <li>{@code count.s.found}: rows there before this run acted, which in report-only mode is what
 *       it would delete. Left out when the store can count only by reading the whole table; {@code
 *       s.notCountedReason} says so.
 *   <li>{@code s.urnScan}: {@code fullTable} when the store's urn column doesn't sort by code
 *       point, such as PostgreSQL's {@code en_US.utf8}, so the urn prefix can't use the index and
 *       every batch of the delete reads the whole table. The step counts these in a metric.
 *   <li>{@code count.s.deleted}: rows deleted, in a run that deletes, also when it fails part way.
 *   <li>{@code s.deletedUrns}: how many urns those rows belonged to.
 *   <li>{@code s.skipReason}: why the store wasn't looked at, for an aspect tombstone or a table
 *       that doesn't exist.
 * </ul>
 *
 * <p>Before its first delete the handler asks the rollout check to look again, since deleted rows
 * can't be brought back. If the rollout changed since the check passed, the handler skips the
 * tombstone without deleting and the next run tries again.
 */
@Slf4j
public final class DeleteRetiredRowsHandler implements RetiredTombstoneHandler {

  static final String DELETED_URNS_KEY = "deletedUrns";
  static final String NOT_COUNTED_REASON_KEY = "notCountedReason";

  static final String ASPECT_TOMBSTONE_REASON =
      "retired aspects aren't deleted from this store yet; nothing was looked up or deleted";
  static final String URN_SCAN_KEY = "urnScan";
  static final String FULL_TABLE_URN_SCAN = "fullTable";

  static final String NOT_COUNTED_REASON =
      "this store can count the type's rows only by reading the whole table";

  private final String id;
  private final RetiredUrnRows rows;
  private final Consumer<RetiredTombstoneRun> rolloutRecheck;
  private final int batchSize;
  private final long batchDelayMs;
  private final RolloutFinishedCheck.Sleeper sleeper;

  /**
   * @param rolloutRecheck throws {@link RetiredTombstoneSkippedException} if the rollout changed
   *     since the check passed; {@link RolloutFinishedCheck#requireStillFinished} outside tests
   * @param batchSize urns per batch; must be positive
   * @param batchDelayMs pause between batches; 0 for none
   */
  public DeleteRetiredRowsHandler(
      @Nonnull final String id,
      @Nonnull final RetiredUrnRows rows,
      @Nonnull final Consumer<RetiredTombstoneRun> rolloutRecheck,
      final int batchSize,
      final long batchDelayMs,
      @Nonnull final RolloutFinishedCheck.Sleeper sleeper) {
    if (batchSize <= 0) {
      throw new IllegalArgumentException("The batch size must be positive, got " + batchSize);
    }
    if (batchDelayMs < 0) {
      throw new IllegalArgumentException("The batch delay can't be negative, got " + batchDelayMs);
    }
    this.id = Objects.requireNonNull(id, "id");
    this.rows = Objects.requireNonNull(rows, "rows");
    this.rolloutRecheck = Objects.requireNonNull(rolloutRecheck, "rolloutRecheck");
    this.batchSize = batchSize;
    this.batchDelayMs = batchDelayMs;
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
  }

  @Nonnull
  @Override
  public String id() {
    return id;
  }

  @Override
  public void handle(@Nonnull final RetiredTombstoneRun run) {
    final String store = rows.store();
    final RetiredTombstone tombstone = run.getTombstone();
    if (tombstone.isAspect()) {
      run.report(detail(store, SKIP_REASON), ASPECT_TOMBSTONE_REASON);
      return;
    }
    final OperationContext opContext = run.getOpContext();
    final Optional<String> missingReason = rows.missingReason(opContext);
    if (missingReason.isPresent()) {
      run.report(detail(store, SKIP_REASON), missingReason.get());
      return;
    }
    final String entityType = tombstone.entityType();
    final OptionalLong found = rows.count(opContext, entityType);
    if (found.isPresent()) {
      run.report(count(store, FOUND), Long.toString(found.getAsLong()));
    } else {
      run.report(detail(store, NOT_COUNTED_REASON_KEY), NOT_COUNTED_REASON);
      // The urn listing uses the same prefix filter as the count, so each batch reads the whole
      // table too. Recorded so a slow cleanup on such a collation shows why.
      run.report(detail(store, URN_SCAN_KEY), FULL_TABLE_URN_SCAN);
    }
    if (run.isReportOnly()) {
      return;
    }
    deleteAll(run, store, entityType);
  }

  private void deleteAll(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final String store,
      @Nonnull final String entityType) {
    final OperationContext opContext = run.getOpContext();
    long deletedRows = 0;
    long deletedUrns = 0;
    try {
      String afterUrn = null;
      while (true) {
        if (afterUrn != null) {
          pause();
        }
        final List<String> urns = rows.listUrns(opContext, entityType, afterUrn, batchSize);
        if (urns.isEmpty()) {
          break;
        }
        if (afterUrn == null) {
          rolloutRecheck.accept(run);
        }
        deletedRows += rows.delete(opContext, urns);
        deletedUrns += urns.size();
        afterUrn = urns.get(urns.size() - 1);
        run.renewLock();
      }
    } finally {
      run.report(count(store, DELETED), Long.toString(deletedRows));
      run.report(detail(store, DELETED_URNS_KEY), Long.toString(deletedUrns));
    }
    log.info(
        "{}: deleted {} rows of {} urns of retired entity type {} from {}",
        id,
        deletedRows,
        deletedUrns,
        entityType,
        store);
  }

  private void pause() {
    if (batchDelayMs == 0) {
      return;
    }
    try {
      sleeper.sleep(batchDelayMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted between batches of deletes", e);
    }
  }
}

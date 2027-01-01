package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.DELETED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FAILED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FOUND;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.SKIP_REASON;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.count;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.detail;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.ASPECT_SKIP_REASON;

import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Changes a retired entity type's documents in one search store that other types share, such as the
 * Search V3 entity indices or the graph index: deletes them by delete-by-query, or updates them in
 * place by update-by-query, as its {@link ByQueryChange} says. It counts the documents first, for
 * the record only, and always runs the change, so a wrong count can't leave documents behind. It
 * fails if documents still match once the retries are used up. An aspect tombstone leaves the store
 * alone.
 *
 * <p>Record keys, for store {@code s}: {@code count.s.found} (the count before the change, or what
 * report-only would change), {@code count.s.deleted} (documents deleted, or for an update the
 * documents updated) and {@code count.s.failed} (documents still matching after the change) in a
 * deleting run, {@code s.indices} (the indices searched) and {@code s.skipReason}.
 */
@Slf4j
public class RetiredSearchStoreHandler implements RetiredTombstoneHandler {

  private final String id;
  private final String store;
  private final BiFunction<OperationContext, String, DeleteByQueryTarget> targets;
  private final ByQueryChange change;
  private final ThrottledDeleteByQuery runner;
  private final Consumer<RetiredTombstoneRun> rolloutRecheck;

  /**
   * @param store the store's name in record keys
   * @param targets the documents of an entity type in the store
   * @param change what a deleting run does to those documents
   * @param rolloutRecheck throws {@link RetiredTombstoneSkippedException} if the rollout changed
   *     since the check passed; called right before a deleting run changes the store
   */
  public RetiredSearchStoreHandler(
      @Nonnull final String id,
      @Nonnull final String store,
      @Nonnull final BiFunction<OperationContext, String, DeleteByQueryTarget> targets,
      @Nonnull final ByQueryChange change,
      @Nonnull final ThrottledDeleteByQuery runner,
      @Nonnull final Consumer<RetiredTombstoneRun> rolloutRecheck) {
    this.id = Objects.requireNonNull(id, "id");
    this.store = Objects.requireNonNull(store, "store");
    this.targets = Objects.requireNonNull(targets, "targets");
    this.change = Objects.requireNonNull(change, "change");
    this.runner = Objects.requireNonNull(runner, "runner");
    this.rolloutRecheck = Objects.requireNonNull(rolloutRecheck, "rolloutRecheck");
  }

  @Nonnull
  @Override
  public String id() {
    return id;
  }

  @Override
  public void handle(@Nonnull final RetiredTombstoneRun run) {
    final RetiredTombstone tombstone = run.getTombstone();
    if (tombstone.isAspect()) {
      run.report(detail(store, SKIP_REASON), ASPECT_SKIP_REASON);
      return;
    }
    final OperationContext opContext = run.getOpContext();
    final DeleteByQueryTarget target = targets.apply(opContext, tombstone.entityType());
    run.report(
        detail(store, "indices"),
        target.indices().isEmpty() ? "none" : String.join(",", target.indices()));
    final long found = runner.count(opContext, target);
    run.report(count(store, FOUND), String.valueOf(found));
    if (run.isReportOnly()) {
      return;
    }
    // The change can't be undone, and the lookups before it can take long.
    rolloutRecheck.accept(run);
    final ThrottledDeleteByQuery.Outcome outcome =
        runner.run(opContext, target, change, run::renewLock);
    run.report(count(store, DELETED), String.valueOf(outcome.changed()));
    run.report(count(store, FAILED), String.valueOf(outcome.remaining()));
    if (!outcome.isComplete()) {
      throw new IllegalStateException(
          outcome.remaining()
              + " "
              + store
              + " document(s) of "
              + tombstone.entityType()
              + " still match after "
              + outcome.tasks()
              + " "
              + change.action()
              + " task(s)");
    }
    log.info(
        "{}: {} changed {} {} document(s) of {}",
        id,
        change.action(),
        outcome.changed(),
        store,
        tombstone.entityType());
  }
}

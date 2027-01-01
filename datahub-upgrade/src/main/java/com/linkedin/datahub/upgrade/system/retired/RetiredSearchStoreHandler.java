package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.DELETED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FAILED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FOUND;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.count;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.detail;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.joinOrNone;

import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryJob;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.List;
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
 * fails if documents still match once the retries are used up. It passes over an aspect tombstone
 * without recording anything: {@link RetiredAspectStoreHandler} removes a retired aspect's data.
 *
 * <p>Record keys, for store {@code s}: {@code count.s.found} (the count before the change, or what
 * report-only would change), {@code count.s.deleted} (documents deleted, or for an update the
 * documents updated) and {@code count.s.failed} (documents still matching after the change) in a
 * deleting run, and {@code s.indices} (the indices searched).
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
      return;
    }
    final DeleteByQueryTarget target = targets.apply(run.getOpContext(), tombstone.entityType());
    countAndRun(
        run,
        id,
        store,
        target.indices(),
        List.of(new ByQueryJob(target, change)),
        runner,
        rolloutRecheck);
  }

  /**
   * Records the indices searched and the documents the jobs match, then, in a deleting run, runs
   * every job and records what they changed. The search and aspect handlers share it, so their
   * records read the same.
   *
   * @param indices the indices the jobs search, as the record lists them
   * @param rolloutRecheck throws {@link RetiredTombstoneSkippedException} if the rollout changed
   *     since the check passed; called right before a deleting run runs the first job
   * @throws IllegalStateException if documents still match once every job's retries are used up
   */
  static void countAndRun(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final String id,
      @Nonnull final String store,
      @Nonnull final Collection<String> indices,
      @Nonnull final List<ByQueryJob> jobs,
      @Nonnull final ThrottledDeleteByQuery runner,
      @Nonnull final Consumer<RetiredTombstoneRun> rolloutRecheck) {
    final OperationContext opContext = run.getOpContext();
    run.report(detail(store, "indices"), joinOrNone(indices));
    long found = 0;
    for (ByQueryJob job : jobs) {
      found += runner.count(opContext, job.target());
    }
    run.report(count(store, FOUND), String.valueOf(found));
    if (run.isReportOnly()) {
      return;
    }
    // The change can't be undone, and the lookups before it can take long.
    rolloutRecheck.accept(run);
    long changed = 0;
    long remaining = 0;
    int tasks = 0;
    for (ByQueryJob job : jobs) {
      final ThrottledDeleteByQuery.Outcome outcome =
          runner.run(opContext, job.target(), job.change(), run::renewLock);
      changed += outcome.changed();
      remaining += outcome.remaining();
      tasks += outcome.tasks();
    }
    run.report(count(store, DELETED), String.valueOf(changed));
    run.report(count(store, FAILED), String.valueOf(remaining));
    final String tombstone = run.getTombstone().key();
    if (remaining > 0) {
      throw new IllegalStateException(
          remaining
              + " "
              + store
              + " document(s) of "
              + tombstone
              + " still match after "
              + tasks
              + " by-query task(s)");
    }
    log.info("{}: changed {} {} document(s) of {}", id, changed, store, tombstone);
  }
}

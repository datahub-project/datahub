package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.detail;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.joinOrNone;

import com.linkedin.metadata.search.elasticsearch.retired.ByQueryJob;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import io.datahubproject.metadata.context.OperationContext;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nonnull;

/**
 * Removes a retired aspect's data from one search store whose documents and indices stay, such as
 * the aspect's fields in the type's search documents or its graph edges, by delete-by-query or
 * update-by-query. It counts first, for the record only, and always runs the change, so a wrong
 * count can't leave data behind. It runs every job of the store, then fails if documents still
 * match once the retries are used up. It passes over an entity type tombstone without recording
 * anything: {@link RetiredSearchStoreHandler} deletes a retired entity type's documents.
 *
 * <p>A name that another registered aspect of the same type still declares, as {@link
 * RetiredAspectSharedNames} finds it, is never removed: the jobs are built without it.
 *
 * <p>Record keys, for store {@code s}: {@code count.s.found} (documents the jobs match before the
 * change, or what report-only would change), {@code count.s.deleted} (documents deleted, or for an
 * update the documents changed) and {@code count.s.failed} (documents still matching after the
 * change) in a deleting run, and {@code s.indices} (the indices searched). For a store whose data
 * is found by name: {@code s.names} (the aspect's names the jobs remove) and, when another aspect
 * of the type still declares some of its names, {@code s.sharedKept} (those names, which stay). A
 * count of them would mix names into the store's document counts, so there is none.
 */
public class RetiredAspectStoreHandler implements RetiredTombstoneHandler {

  /** Builds the jobs that remove a retired aspect's data from the store. */
  @FunctionalInterface
  public interface Jobs {

    /**
     * @param names the aspect's names the store's data is found by, without the ones another aspect
     *     of the type still declares; empty for a store found by the aspect's name alone
     */
    @Nonnull
    List<ByQueryJob> of(
        OperationContext opContext,
        @Nonnull RetiredTombstone tombstone,
        @Nonnull List<String> names);
  }

  /** Which of the tombstone's names a store's data is found by. */
  public enum Names {
    SEARCH_FIELDS(
        RetiredAspectSharedNames::ownSearchFields, RetiredAspectSharedNames::sharedSearchFields),
    RELATIONSHIPS(
        RetiredAspectSharedNames::ownRelationships, RetiredAspectSharedNames::sharedRelationships),
    /** The store's data is found by the aspect's name alone. */
    NONE(names -> List.of(), names -> List.of());

    private final Function<RetiredAspectSharedNames, List<String>> own;
    private final Function<RetiredAspectSharedNames, List<String>> shared;

    Names(
        @Nonnull final Function<RetiredAspectSharedNames, List<String>> own,
        @Nonnull final Function<RetiredAspectSharedNames, List<String>> shared) {
      this.own = own;
      this.shared = shared;
    }
  }

  private final String id;
  private final String store;
  private final Names names;
  private final Jobs jobs;
  private final ThrottledDeleteByQuery runner;
  private final Consumer<RetiredTombstoneRun> rolloutRecheck;

  /**
   * @param store the store's name in record keys
   * @param names which of the tombstone's names the store's data is found by
   * @param rolloutRecheck throws {@link RetiredTombstoneSkippedException} if the rollout changed
   *     since the check passed; called right before a deleting run changes the store
   */
  public RetiredAspectStoreHandler(
      @Nonnull final String id,
      @Nonnull final String store,
      @Nonnull final Names names,
      @Nonnull final Jobs jobs,
      @Nonnull final ThrottledDeleteByQuery runner,
      @Nonnull final Consumer<RetiredTombstoneRun> rolloutRecheck) {
    this.id = id;
    this.store = store;
    this.names = names;
    this.jobs = jobs;
    this.runner = runner;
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
    if (!tombstone.isAspect()) {
      return;
    }
    final OperationContext opContext = run.getOpContext();
    final RetiredAspectSharedNames split =
        RetiredAspectSharedNames.of(tombstone, opContext.getEntityRegistry());
    final List<String> own = names.own.apply(split);
    if (names != Names.NONE) {
      final List<String> shared = names.shared.apply(split);
      run.report(detail(store, "names"), joinOrNone(own));
      if (!shared.isEmpty()) {
        run.report(detail(store, "sharedKept"), joinOrNone(shared));
      }
    }
    final List<ByQueryJob> storeJobs = jobs.of(opContext, tombstone, own);
    final Set<String> indices = new LinkedHashSet<>();
    storeJobs.forEach(job -> indices.addAll(job.target().indices()));
    RetiredSearchStoreHandler.countAndRun(
        run, id, store, indices, storeJobs, runner, rolloutRecheck);
  }
}

package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

/**
 * Removes the Warn-level references other entities hold to a retired entity type, place by place
 * (see {@link RetiredReferencePlace}). Runs after the records at Delete are deleted and before the
 * type's own data, once the lookups check has passed, so no reference it removes is also a Stop
 * reference.
 *
 * <p>For each place, in order, it asks the place for the referring aspects a page at a time, has
 * the place read them as stored, and handles each one that still holds the type's urns:
 *
 * <ul>
 *   <li>{@link RetiredReferencePlace.Removal#EDIT}: one {@link RetiredReferenceRemover} call per
 *       referring aspect, with the place's edit;
 *   <li>{@link RetiredReferencePlace.Removal#DELETE_ASPECT}: the referring aspect is hard-deleted
 *       through {@link EntityService}, as a normal hard delete of the aspect does, only while it is
 *       at the version the place read. One written since is left as the writer leaves one it gave
 *       up on, and read again in the next run;
 *   <li>{@link RetiredReferencePlace.Removal#DELETE_ENTITY}: the referring entity is deleted by its
 *       urn from each store ({@link RetiredRecordStoreDeleter}). Its key holds the type's urn, so
 *       the entity service refuses to delete it once the registry no longer has the type. No change
 *       log is written, so its delete hooks don't run and references to it are left;
 *   <li>{@link RetiredReferencePlace.Removal#LEAVE}: left and reported.
 * </ul>
 *
 * <p>A page's removals run on the {@link RetiredWriterPool}'s writers at once, and the page is done
 * before the next one is read. Each writer pauses {@code writeDelayMs} between two of its writes.
 * The lock is renewed between places and, while the writers work, at least every {@value
 * RetiredWriterPool#LOCK_RENEW_INTERVAL_MS} ms, since every renewal reads the lock. Before its
 * first write in a run it rechecks that the rollout is still finished, since a removed reference
 * can't be put back.
 *
 * <p>A removal that fails is counted and reported, and the handler carries on with the next one. A
 * referrer the place leaves is counted as skipped and not looked at again. A referrer it couldn't
 * remove is kept in the record as pending ({@link RetiredRecordKeys#pending}), at most {@value
 * RetiredRecordKeys#MAX_PENDING} per place, since its graph edge may be gone once the type's data
 * is deleted. Each run handles a place's pending referrers from the last run that deleted first,
 * then the candidates, each referrer once, and saves the ones still left. If more would be left
 * than the record keeps, it stops, which fails the tombstone before the type's data is deleted, so
 * the rest can still be found. A place it can't read fails the tombstone too, as any handler
 * failure does, and the pending referrers it didn't get to stay in the record.
 *
 * <p>The record gets, for each place, {@code count.<id>.deleted} (references removed), {@code
 * count.<id>.failed} (removals that failed), {@code count.<id>.skipped} (references left on
 * purpose), {@code <id>.nothingToRemove} (aspects found that held no reference any more), {@code
 * <id>.conflicts} (concurrent writes the writer retried, or that kept an aspect from being
 * deleted), {@code <id>.deletedAspects} and {@code <id>.deletedEntities} (the referrers removed
 * whole), {@code <id>.removeError} with the first failed aspect and why, and {@code
 * <id>.pending.<i>} for each referrer not yet removed.
 *
 * <p>In report-only mode it writes nothing: it reads the same referrers, the pending ones first,
 * and records what it would do with them, as {@code <id>.wouldRemove} (edits), {@code
 * <id>.wouldDeleteAspect} and {@code <id>.wouldDeleteEntity} (cascades), {@code <id>.wouldLeave}
 * (referrers it would leave, which stop the tombstone in the next run) and {@code
 * <id>.nothingToRemove}. It doesn't recheck the rollout or change the pending referrers.
 *
 * <p>It does nothing for an aspect tombstone, and when no {@link RetiredReferenceRemover} bean
 * exists: the lookups check then stops every tombstone with a Warn reference, as it did before
 * references could be removed.
 */
@Slf4j
public class RemoveRetiredReferencesHandler implements RetiredReferenceRemovingHandler {

  static final String ID = "removeReferences";
  static final String REMOVE_ERROR = "removeError";
  static final String NOTHING_TO_REMOVE = "nothingToRemove";
  static final String CONFLICTS = "conflicts";
  static final String DELETED_ASPECTS = "deletedAspects";
  static final String DELETED_ENTITIES = "deletedEntities";
  static final String WOULD_REMOVE = "wouldRemove";
  static final String WOULD_DELETE_ASPECT = "wouldDeleteAspect";
  static final String WOULD_DELETE_ENTITY = "wouldDeleteEntity";
  static final String WOULD_LEAVE = "wouldLeave";

  private final List<RetiredReferencePlace> places;
  @Nullable private final RetiredReferenceRemover writer;
  private final EntityService<?> entityService;
  private final RetiredRecordDeleter entityDeleter;
  private final RolloutFinishedCheck rolloutFinishedCheck;
  private final long writeDelayMs;
  private final RetiredWriterPool writerPool;

  /**
   * @param writer null when no {@link RetiredReferenceRemover} bean exists; the handler then does
   *     nothing
   * @param entityDeleter deletes a referring entity whose key holds the type's urn
   * @param writeDelayMs each writer's pause between two of its writes; not negative
   * @param writerPool the writers that remove the references
   */
  @Builder
  public RemoveRetiredReferencesHandler(
      @Nonnull final List<RetiredReferencePlace> places,
      @Nullable final RetiredReferenceRemover writer,
      @Nonnull final EntityService<?> entityService,
      @Nonnull final RetiredRecordDeleter entityDeleter,
      @Nonnull final RolloutFinishedCheck rolloutFinishedCheck,
      final long writeDelayMs,
      @Nonnull final RetiredWriterPool writerPool) {
    this.places = List.copyOf(places);
    this.writer = writer;
    this.entityService = Objects.requireNonNull(entityService, "entityService");
    this.entityDeleter = Objects.requireNonNull(entityDeleter, "entityDeleter");
    this.rolloutFinishedCheck =
        Objects.requireNonNull(rolloutFinishedCheck, "rolloutFinishedCheck");
    this.writeDelayMs = writeDelayMs;
    this.writerPool = Objects.requireNonNull(writerPool, "writerPool");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  /** Whether a writer exists, so the places' references can be removed. */
  public boolean removes() {
    return writer != null;
  }

  /**
   * @throws RetiredTombstoneSkippedException if the rollout changed before the first write
   */
  @Override
  public void handle(@Nonnull final RetiredTombstoneRun run) {
    if (writer == null || run.getTombstone().isAspect()) {
      return;
    }
    if (run.isReportOnly()) {
      forecast(run);
      return;
    }
    try (RetiredWriterPool.Pass writes = writerPool.open(run, writeDelayMs)) {
      final Pass pass = new Pass(run, writer, writes);
      boolean first = true;
      for (RetiredReferencePlace place : places) {
        if (!first) {
          writes.renewLock();
        }
        first = false;
        pass.remove(place);
      }
    }
  }

  /** Records, for each place, what a run that deletes would do. Reads only. */
  private void forecast(@Nonnull final RetiredTombstoneRun run) {
    boolean first = true;
    for (RetiredReferencePlace place : places) {
      if (!first) {
        run.renewLock();
      }
      first = false;
      final Forecast forecast = new Forecast();
      final Pending pending = new Pending(place, run.previousPending(place.id()));
      forecast.wouldLeave += pending.unreadable.size();
      try {
        forEachPage(run, place, pending, run::renewLock, page -> forecast.add(run, place, page));
      } finally {
        forecast.report(run, place.id());
      }
    }
  }

  /**
   * Passes one place's referrers to {@code handle} a page at a time: the last run's pending ones
   * first, then the place's candidates, each referrer once.
   *
   * @param renewLock renews the lock between two pages of pending referrers; the place renews it
   *     between its own pages
   */
  private static void forEachPage(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final RetiredReferencePlace place,
      @Nonnull final Pending pending,
      @Nonnull final Runnable renewLock,
      @Nonnull final Consumer<List<AspectRef>> handle) {
    final List<AspectRef> previous = pending.previous();
    for (int start = 0; start < previous.size(); start += RetiredPaging.PAGE_SIZE) {
      if (start > 0) {
        renewLock.run();
      }
      handle.accept(
          previous.subList(start, Math.min(previous.size(), start + RetiredPaging.PAGE_SIZE)));
    }
    place.forEachCandidatePage(run, page -> handle.accept(pending.notHandled(page)));
  }

  /** What a run that deletes would do in one place. */
  private static final class Forecast {
    private long wouldRemove;
    private long wouldDeleteAspect;
    private long wouldDeleteEntity;
    private long wouldLeave;
    private long nothingToRemove;

    private void add(
        @Nonnull final RetiredTombstoneRun run,
        @Nonnull final RetiredReferencePlace place,
        @Nonnull final List<AspectRef> candidates) {
      if (candidates.isEmpty()) {
        return;
      }
      final List<Referrer> referrers = place.resolve(run, candidates);
      nothingToRemove += Math.max(0, candidates.size() - referrers.size());
      for (Referrer referrer : referrers) {
        switch (referrer.removal()) {
          case EDIT -> wouldRemove++;
          case DELETE_ASPECT -> wouldDeleteAspect++;
          case DELETE_ENTITY -> wouldDeleteEntity++;
          case LEAVE -> wouldLeave++;
        }
      }
    }

    private void report(@Nonnull final RetiredTombstoneRun run, @Nonnull final String store) {
      run.report(RetiredRecordKeys.detail(store, WOULD_REMOVE), String.valueOf(wouldRemove));
      run.report(
          RetiredRecordKeys.detail(store, WOULD_DELETE_ASPECT), String.valueOf(wouldDeleteAspect));
      run.report(
          RetiredRecordKeys.detail(store, WOULD_DELETE_ENTITY), String.valueOf(wouldDeleteEntity));
      run.report(RetiredRecordKeys.detail(store, WOULD_LEAVE), String.valueOf(wouldLeave));
      run.report(
          RetiredRecordKeys.detail(store, NOTHING_TO_REMOVE), String.valueOf(nothingToRemove));
    }
  }

  /** One tombstone's removals: the state shared by its places. */
  private final class Pass {
    private final RetiredTombstoneRun run;
    private final RetiredReferenceRemover writer;
    private final RetiredWriterPool.Pass writes;
    private boolean rolloutRechecked;

    private Pass(
        @Nonnull final RetiredTombstoneRun run,
        @Nonnull final RetiredReferenceRemover writer,
        @Nonnull final RetiredWriterPool.Pass writes) {
      this.run = run;
      this.writer = writer;
      this.writes = writes;
    }

    private void remove(@Nonnull final RetiredReferencePlace place) {
      final PlaceCounts counts = new PlaceCounts();
      final Pending pending = new Pending(place, run.previousPending(place.id()));
      try {
        forEachPage(
            run,
            place,
            pending,
            writes::renewLock,
            page -> removeAll(place, page, counts, pending));
      } finally {
        counts.report(run, place.id());
        run.setPending(place.id(), pending.entries());
      }
    }

    /**
     * Removes one page's references on the writers, and once they are done, marks the page's
     * referrers handled and keeps the ones not removed as pending, in the page's order.
     */
    private void removeAll(
        @Nonnull final RetiredReferencePlace place,
        @Nonnull final List<AspectRef> candidates,
        @Nonnull final PlaceCounts counts,
        @Nonnull final Pending pending) {
      if (candidates.isEmpty()) {
        return;
      }
      final List<Referrer> referrers = place.resolve(run, candidates);
      counts.nothingToRemove.add(Math.max(0, candidates.size() - referrers.size()));
      final Set<AspectRef> resolved = new HashSet<>();
      referrers.forEach(referrer -> resolved.add(referrer.aspect()));
      candidates.stream().filter(candidate -> !resolved.contains(candidate)).forEach(pending::done);
      final List<Removing> removals = new ArrayList<>();
      for (Referrer referrer : referrers) {
        if (referrer.removal() == Removal.LEAVE) {
          counts.skipped.increment();
        } else {
          removals.add(
              new Removing(
                  referrer,
                  referrer.removal() == Removal.EDIT ? place.edit(run, referrer) : null,
                  counts.nextOrder++));
        }
      }
      if (!removals.isEmpty()) {
        recheckRollout();
      }
      final Map<AspectRef, Boolean> gone = new HashMap<>();
      writes.writeAll(
          removals,
          removing -> removeOne(place, removing, counts),
          (removing, removed) -> gone.put(removing.referrer().aspect(), removed));
      referrers.forEach(referrer -> pending.done(referrer.aspect()));
      for (Referrer referrer : referrers) {
        if (referrer.removal() != Removal.LEAVE && !gone.getOrDefault(referrer.aspect(), false)) {
          pending.left(referrer.aspect());
        }
      }
    }

    /**
     * Runs on a writer.
     *
     * @return whether the referrer no longer holds the type's urns
     */
    private boolean removeOne(
        @Nonnull final RetiredReferencePlace place,
        @Nonnull final Removing removing,
        @Nonnull final PlaceCounts counts) {
      return switch (removing.referrer().removal()) {
        case EDIT -> edit(place, removing, counts);
        case DELETE_ASPECT, DELETE_ENTITY -> delete(place, removing, counts);
        // Never handed to the writers: a referrer to leave is counted when its page is resolved.
        case LEAVE -> false;
      };
    }

    /**
     * Hard-deletes the referring aspect through the entity service, while it is at the version the
     * place decided on, or the referring entity from each store by its urn.
     *
     * @return whether the referrer is gone
     */
    private boolean delete(
        @Nonnull final RetiredReferencePlace place,
        @Nonnull final Removing removing,
        @Nonnull final PlaceCounts counts) {
      final Referrer referrer = removing.referrer();
      final AspectRef aspect = referrer.aspect();
      try {
        if (referrer.removal() == Removal.DELETE_ENTITY) {
          entityDeleter.delete(run.getOpContext(), aspect.urn());
          counts.deletedEntities.increment();
        } else if (entityService
            .deleteAspect(
                run.getOpContext(),
                aspect.urn().toString(),
                aspect.aspectName(),
                Map.of(
                    EntityService.DELETE_CONDITION_MAX_VERSION,
                    String.valueOf(Objects.requireNonNull(referrer.version()))),
                true)
            // A new value is an older version the delete made the latest: the aspect is stored.
            .filter(result -> result.getNewValue() == null)
            .isPresent()) {
          counts.deletedAspects.increment();
        } else if (isStored(aspect)) {
          // Written since the place read it, so the bounded delete matched nothing, or an older
          // version is now the latest. As when every attempt of the writer meets a concurrent
          // write, the next run reads it again.
          counts.conflicts.increment();
          failed(place, removing, RetiredReferenceRemover.Outcome.GAVE_UP.name(), counts, null);
          return false;
        } else {
          counts.nothingToRemove.increment();
          return true;
        }
      } catch (Exception e) {
        failed(place, removing, DeleteRetiredEntitiesStep.describe(e), counts, e);
        return false;
      }
      counts.deleted.increment();
      return true;
    }

    /** Whether the aspect is stored, as the primary has it. */
    private boolean isStored(@Nonnull final AspectRef aspect) {
      return entityService
          .getLatestSystemAspect(
              run.getOpContext().withReadPreference(ReadPreference.PRIMARY),
              aspect.urn(),
              aspect.aspectName())
          .isPresent();
    }

    /**
     * @return whether the referrer no longer holds the type's urns
     */
    private boolean edit(
        @Nonnull final RetiredReferencePlace place,
        @Nonnull final Removing removing,
        @Nonnull final PlaceCounts counts) {
      final AspectRef aspect = removing.referrer().aspect();
      final RetiredReferenceRemover.Result result;
      try {
        result =
            writer.remove(
                run.getOpContext(),
                aspect.urn(),
                aspect.aspectName(),
                Objects.requireNonNull(removing.edit()));
      } catch (RuntimeException e) {
        failed(place, removing, DeleteRetiredEntitiesStep.describe(e), counts, e);
        return false;
      }
      counts.conflicts.add(result.conflicts());
      switch (result.outcome()) {
        case REMOVED -> counts.deleted.increment();
        case NOTHING_TO_REMOVE -> counts.nothingToRemove.increment();
        case REJECTED -> {
          failed(
              place,
              removing,
              "REJECTED" + (result.rejection() == null ? "" : ": " + result.rejection()),
              counts,
              null);
          return false;
        }
        case GAVE_UP, STILL_PRESENT -> {
          failed(place, removing, result.outcome().name(), counts, null);
          return false;
        }
      }
      return true;
    }

    private void failed(
        @Nonnull final RetiredReferencePlace place,
        @Nonnull final Removing removing,
        @Nonnull final String why,
        @Nonnull final PlaceCounts counts,
        @Nullable final Exception e) {
      final AspectRef aspect = removing.referrer().aspect();
      counts.failed.increment();
      counts.firstError.record(removing.order(), aspect + ": " + why);
      log.warn(
          "{}: couldn't remove references to retired entity type {} from {} ({}); the next run"
              + " tries again",
          place.id(),
          run.getTombstone().entityType(),
          aspect,
          why,
          e);
    }

    /** Rechecks the rollout before the first write. */
    private void recheckRollout() {
      if (rolloutRechecked) {
        return;
      }
      rolloutRechecked = true;
      rolloutFinishedCheck.requireStillFinished(run);
    }
  }

  /**
   * One referrer handed to the writers.
   *
   * @param edit the place's edit, for {@link Removal#EDIT}; made on the handler's thread
   * @param order its place among the place's removals, so the first failure is the same whatever
   *     the number of writers
   */
  private record Removing(
      @Nonnull Referrer referrer, @Nullable RetiredReferenceRemover.Edit edit, long order) {}

  /**
   * One place's referrers not yet removed: the last run's that this run hasn't handled yet, and the
   * ones this run left. Entries of the last run that aren't {@code <urn> <aspect>} are kept as they
   * are; the place's Warn lookup stops the tombstone on them before this handler runs.
   */
  private static final class Pending {
    private final RetiredReferencePlace place;
    private final List<String> unreadable = new ArrayList<>();
    private final Set<AspectRef> previous = new LinkedHashSet<>();
    private final Set<AspectRef> previousLeft;
    private final Set<AspectRef> left = new LinkedHashSet<>();

    /** Every referrer passed on to be handled, so a place's referrer is handled once. */
    private final Set<AspectRef> passed;

    private Pending(
        @Nonnull final RetiredReferencePlace place, @Nonnull final List<String> previousEntries) {
      this.place = place;
      for (String entry : previousEntries) {
        final AspectRef referrer = AspectRef.parse(entry);
        if (referrer == null) {
          unreadable.add(entry);
        } else {
          previous.add(referrer);
        }
      }
      this.previousLeft = new LinkedHashSet<>(previous);
      this.passed = new HashSet<>(previous);
    }

    @Nonnull
    private List<AspectRef> previous() {
      return List.copyOf(previous);
    }

    /**
     * The candidates not passed on before: neither among the last run's pending referrers, which
     * were handled first, nor on an earlier page, since a place may pass an aspect more than once.
     */
    @Nonnull
    private List<AspectRef> notHandled(@Nonnull final List<AspectRef> candidates) {
      return candidates.stream().filter(passed::add).toList();
    }

    /** This run handled {@code referrer}. */
    private void done(@Nonnull final AspectRef referrer) {
      previousLeft.remove(referrer);
    }

    /**
     * This run left {@code referrer}.
     *
     * @throws IllegalStateException if the record can't keep one more
     */
    private void left(@Nonnull final AspectRef referrer) {
      if (left.contains(referrer)) {
        return;
      }
      if (size() >= RetiredRecordKeys.MAX_PENDING) {
        throw new IllegalStateException(
            "More than "
                + RetiredRecordKeys.MAX_PENDING
                + " referrers in "
                + place.id()
                + " can't be removed yet; stopping before the type's data is deleted, so the rest"
                + " can still be found");
      }
      left.add(referrer);
    }

    private int size() {
      return unreadable.size() + previousLeft.size() + left.size();
    }

    /** The entries to save, the last run's first. */
    @Nonnull
    private List<String> entries() {
      final List<String> entries = new ArrayList<>(unreadable);
      previousLeft.forEach(referrer -> entries.add(referrer.toString()));
      left.forEach(referrer -> entries.add(referrer.toString()));
      return entries;
    }
  }

  /**
   * What one place did for one tombstone. The writers count at once, so the counters are shared.
   */
  private static final class PlaceCounts {
    private final LongAdder deleted = new LongAdder();
    private final LongAdder failed = new LongAdder();
    private final LongAdder skipped = new LongAdder();
    private final LongAdder nothingToRemove = new LongAdder();
    private final LongAdder conflicts = new LongAdder();
    private final LongAdder deletedAspects = new LongAdder();
    private final LongAdder deletedEntities = new LongAdder();
    private final RetiredWriterPool.FirstFailure firstError = new RetiredWriterPool.FirstFailure();

    /** The next removal's order; counted on the handler's thread only. */
    private long nextOrder;

    private void report(@Nonnull final RetiredTombstoneRun run, @Nonnull final String store) {
      run.report(RetiredRecordKeys.count(store, Outcome.DELETED), String.valueOf(deleted.sum()));
      run.report(RetiredRecordKeys.count(store, Outcome.FAILED), String.valueOf(failed.sum()));
      run.report(RetiredRecordKeys.count(store, Outcome.SKIPPED), String.valueOf(skipped.sum()));
      run.report(
          RetiredRecordKeys.detail(store, NOTHING_TO_REMOVE),
          String.valueOf(nothingToRemove.sum()));
      run.report(RetiredRecordKeys.detail(store, CONFLICTS), String.valueOf(conflicts.sum()));
      run.report(
          RetiredRecordKeys.detail(store, DELETED_ASPECTS), String.valueOf(deletedAspects.sum()));
      run.report(
          RetiredRecordKeys.detail(store, DELETED_ENTITIES), String.valueOf(deletedEntities.sum()));
      if (firstError.message() != null) {
        run.report(
            RetiredRecordKeys.detail(store, REMOVE_ERROR),
            RetiredRecordKeys.cut(firstError.message()));
      }
    }
  }
}

package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.upgrade.RetiredCleanupHistory;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.function.UnaryOperator;
import javax.annotation.Nonnull;

/** A {@link RetiredCleanupHistoryStore} held in memory, for tests of the steps that use it. */
final class InMemoryRetiredCleanupHistoryStore implements RetiredCleanupHistoryStore {

  private RetiredCleanupHistory history = new RetiredCleanupHistory();
  private int updates;

  /**
   * A store whose history lets {@code tombstones} be deleted in a run of {@code current}: the
   * deployment came from {@code previous}, which had them.
   */
  @Nonnull
  static InMemoryRetiredCleanupHistoryStore upgradedFrom(
      @Nonnull final String previous,
      @Nonnull final String current,
      @Nonnull final List<RetiredTombstone> tombstones) {
    final InMemoryRetiredCleanupHistoryStore store = new InMemoryRetiredCleanupHistoryStore();
    store.record(previous, tombstones);
    store.record(current, tombstones);
    return store;
  }

  /** Records {@code version} as the newest release, as the record step does. */
  void record(@Nonnull final String version, @Nonnull final List<RetiredTombstone> tombstones) {
    history = RetiredCleanupRules.withRelease(copy(history), version, tombstones, 0L);
  }

  @Nonnull
  RetiredCleanupHistory history() {
    return copy(history);
  }

  int updates() {
    return updates;
  }

  @Nonnull
  @Override
  public RetiredCleanupHistory read(@Nonnull OperationContext opContext) {
    return copy(history);
  }

  @Nonnull
  @Override
  public RetiredCleanupHistory update(
      @Nonnull OperationContext opContext,
      @Nonnull final UnaryOperator<RetiredCleanupHistory> change) {
    updates++;
    history = change.apply(copy(history));
    return copy(history);
  }

  @Nonnull
  private static RetiredCleanupHistory copy(@Nonnull final RetiredCleanupHistory history) {
    try {
      final RetiredCleanupHistory copy = history.copy();
      copy.setReleases(copy.getReleases());
      copy.setTombstones(copy.getTombstones());
      return copy;
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }
}

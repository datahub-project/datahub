package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.upgrade.RetiredCleanupHistory;
import io.datahubproject.metadata.context.OperationContext;
import java.util.function.UnaryOperator;
import javax.annotation.Nonnull;

/**
 * Where the retired-entity cleanup keeps its {@link RetiredCleanupHistory}: the releases a
 * deployment ran and the cleanup state of each tombstone.
 */
public interface RetiredCleanupHistoryStore {

  /**
   * The stored history, or an empty one when none is stored yet.
   *
   * @throws IllegalStateException if the history can't be read
   */
  @Nonnull
  RetiredCleanupHistory read(@Nonnull OperationContext opContext);

  /**
   * Applies {@code change} to the stored history and stores the result, retrying from a fresh read
   * when another run changed the history in between. {@code change} may run more than once, so it
   * must not have side effects, and it receives a copy it may modify. Returns the stored result.
   *
   * @throws IllegalStateException if the history can't be read or written
   */
  @Nonnull
  RetiredCleanupHistory update(
      @Nonnull OperationContext opContext, @Nonnull UnaryOperator<RetiredCleanupHistory> change);
}

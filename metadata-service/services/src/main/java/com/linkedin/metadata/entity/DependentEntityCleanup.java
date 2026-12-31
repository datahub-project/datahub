package com.linkedin.metadata.entity;

import com.linkedin.common.urn.Urn;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import javax.annotation.Nonnull;

/**
 * Takes part in deleting the entities that depend on a hard-deleted entity (those that name it in a
 * field marked {@code deleteWithDestination}). {@link HardDeleteService} uses every bean of this
 * type; there may be none.
 */
public interface DependentEntityCleanup {

  /**
   * Entities that may depend on {@code target} beyond those its graph edges show, for example ones
   * recorded before the edges were dropped. Read before {@code target}'s key is deleted. Each is
   * still checked to depend on {@code target} before it is deleted.
   */
  @Nonnull
  Collection<Urn> knownDependents(@Nonnull OperationContext opContext, @Nonnull Urn target);

  /**
   * Runs right before {@code dependent} is deleted because {@code deletedTarget} was. A failure
   * fails the delete, and {@code dependent} is left in place.
   */
  void beforeDelete(
      @Nonnull OperationContext opContext, @Nonnull Urn dependent, @Nonnull Urn deletedTarget);
}

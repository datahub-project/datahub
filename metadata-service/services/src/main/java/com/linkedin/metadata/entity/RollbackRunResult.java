package com.linkedin.metadata.entity;

import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.run.AspectRowSummary;
import java.util.List;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Value;
import lombok.With;

@Value
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class RollbackRunResult {
  public List<AspectRowSummary> rowsRolledBack;
  public Integer rowsDeletedFromEntityDeletion;
  public List<RollbackResult> rollbackResults;

  /**
   * Side effect writes a hard run rollback held back because it was about to remove their target.
   * Pass them, from every page of the rollback, to {@link
   * EntityService#applyDroppedRollbackSideEffects} once the rollback has finished. Empty unless set
   * with {@link #withDroppedSideEffects}.
   */
  @With public List<MCPItem> droppedSideEffects;

  public RollbackRunResult(
      List<AspectRowSummary> rowsRolledBack,
      Integer rowsDeletedFromEntityDeletion,
      List<RollbackResult> rollbackResults) {
    this(rowsRolledBack, rowsDeletedFromEntityDeletion, rollbackResults, List.of());
  }
}

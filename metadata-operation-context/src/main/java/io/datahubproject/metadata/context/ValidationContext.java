package io.datahubproject.metadata.context;

import java.util.Optional;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Getter;

/** Context holder for environment variables relevant to operations */
@Builder(toBuilder = true)
@Getter
public class ValidationContext implements ContextInterface {
  // Uses alternate validation flow for MCP ingestion
  private final boolean alternateValidation;

  // Flag to indicate this is a remediation deletion (skip size validation to prevent circular
  // validation)
  private final boolean isRemediationDeletion;

  // Flag to indicate this is an ingestion rollback deletion (skip validators that guard ordinary
  // deletes, since a rollback removes rows in no particular order)
  private final boolean isRollbackDeletion;

  // Set only by OperationContext#withRetiredReferenceRemoval, for the cleanup that deletes the data
  // of retired entity types: its writes may remove stored references to them, which the
  // stored-reference merge otherwise puts back. Read it through
  // OperationContext#removesRetiredReferences, which honours it only with system authentication.
  private final boolean removesRetiredReferences;

  // Name of the server component whose writes may touch version snapshots.
  // Set only by server code through VersionSnapshotWriters.markExempt; never from a request.
  @Nullable private final String snapshotWriterExemption;

  @Override
  public Optional<String> getCacheKeyComponent() {
    return Optional.of(
        String.valueOf(
            (alternateValidation ? 1 : 0)
                + (isRemediationDeletion ? 2 : 0)
                + (isRollbackDeletion ? 4 : 0)
                + (snapshotWriterExemption != null ? 8 : 0)
                + (removesRetiredReferences ? 16 : 0)));
  }
}

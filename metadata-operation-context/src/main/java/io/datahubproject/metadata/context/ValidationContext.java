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

  // Name of the server component (e.g. "snapshotService") whose writes may touch version snapshots.
  // Set only by server code through VersionSnapshotWriters.markExempt; never from a request.
  @Nullable private final String snapshotWriterExemption;

  @Override
  public Optional<String> getCacheKeyComponent() {
    return Optional.of(
        String.valueOf(
            (alternateValidation ? 1 : 0)
                + (isRemediationDeletion ? 2 : 0)
                + (isRollbackDeletion ? 4 : 0)
                + (snapshotWriterExemption != null ? 8 : 0)));
  }
}

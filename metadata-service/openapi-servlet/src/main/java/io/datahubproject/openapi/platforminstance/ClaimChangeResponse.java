package io.datahubproject.openapi.platforminstance;

import com.linkedin.metadata.connectionregistry.ClaimChange;
import com.linkedin.metadata.connectionregistry.ClaimOutcome;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ListedClaim;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** The answer to an operator's write: what it did, and the claim as the listing would show it. */
public record ClaimChangeResponse(@Nonnull ClaimOutcome outcome, @Nullable ListedClaim claim) {

  @Nonnull
  public static ClaimChangeResponse of(@Nonnull ClaimChange change) {
    return new ClaimChangeResponse(
        change.outcome(),
        change.claim() == null ? null : PlatformInstanceSnapshots.toListed(change.claim()));
  }
}

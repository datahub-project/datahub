package com.linkedin.metadata.connectionregistry;

import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What one write does, decided from the stored claim alone. Pure, so a retry after a version
 * conflict decides again from scratch, and the decision can be tested without a server.
 *
 * @param write the claim to write; null writes nothing
 * @param unchanged the write would change nothing
 * @param notices what the caller should be told about it
 */
public record ClaimPlan(
    @Nonnull ClaimTransition transition,
    @Nullable DataPlatformConnectionInfo write,
    boolean unchanged,
    @Nonnull List<ClaimNotice> notices) {

  public ClaimPlan {
    notices = List.copyOf(notices);
  }

  static ClaimPlan of(@Nonnull ClaimTransition transition) {
    return new ClaimPlan(transition, null, false, List.of());
  }

  /** A claim refused outright. */
  static ClaimPlan rejected(@Nonnull String reason) {
    return new ClaimPlan(
        ClaimTransition.REJECTED,
        null,
        false,
        List.of(new ClaimNotice(ClaimNotice.Kind.REJECTED, reason)));
  }

  /** Writes {@code write} with no report entry, as releases and retirements do. */
  static ClaimPlan writing(
      @Nonnull ClaimTransition transition, @Nonnull DataPlatformConnectionInfo write) {
    return new ClaimPlan(transition, write, false, List.of());
  }
}

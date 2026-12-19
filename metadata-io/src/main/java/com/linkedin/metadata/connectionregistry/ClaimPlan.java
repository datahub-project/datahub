package com.linkedin.metadata.connectionregistry;

import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What one write does, decided from the stored claim alone. Pure, so a retry after a version
 * conflict decides again from scratch, and the decision can be tested without a server.
 *
 * @param write the claim to write; null writes nothing
 * @param unchanged the write would change nothing
 * @param rejected why a higher-precedence claim refused this one
 * @param outranked why a higher-precedence claim for this instance was left as it is
 * @param envConflict the env this run uses was cleared because recipes disagree on it
 * @param sharedInstance another holder of the instance reads a different server
 * @param conflicted the claim left in place is disputed, and how
 * @param releaseAfter take this pipeline off the claim it no longer presents
 */
public record ClaimPlan(
    @Nonnull ClaimTransition transition,
    @Nullable DataPlatformConnectionInfo write,
    boolean unchanged,
    @Nullable String rejected,
    @Nullable String outranked,
    @Nullable String envConflict,
    @Nullable String sharedInstance,
    @Nullable String conflicted,
    boolean releaseAfter) {

  static ClaimPlan of(@Nonnull ClaimTransition transition) {
    return new ClaimPlan(transition, null, false, null, null, null, null, null, false);
  }
}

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

  /** A claim refused outright; {@code releaseAfter} when this pipeline held what it now loses. */
  static ClaimPlan rejected(@Nonnull String reason, boolean releaseAfter) {
    return new ClaimPlan(
        ClaimTransition.REJECTED, null, false, reason, null, null, null, null, releaseAfter);
  }

  /** Nothing written now; the pipeline is taken off the claim after the run if it held it. */
  static ClaimPlan droppingOut(boolean releaseAfter) {
    return new ClaimPlan(
        ClaimTransition.DROP_OUT, null, false, null, null, null, null, null, releaseAfter);
  }

  /** Writes {@code write} with no report entry, as releases and retirements do. */
  static ClaimPlan writing(
      @Nonnull ClaimTransition transition, @Nonnull DataPlatformConnectionInfo write) {
    return new ClaimPlan(transition, write, false, null, null, null, null, null, false);
  }
}

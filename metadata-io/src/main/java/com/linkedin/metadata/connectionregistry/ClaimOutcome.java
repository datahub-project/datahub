package com.linkedin.metadata.connectionregistry;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What happened to one claim a client reported.
 *
 * @param outcome a {@link ClaimTransition} name, or REJECTED_KEY (the namespace is not in the form
 *     the server computes), UNAUTHORIZED, DELETED (the connection is soft-deleted) or FAILED
 * @param written the claim was written
 * @param error why the claim was not written, for FAILED
 */
public record ClaimOutcome(
    @Nonnull String namespace,
    @Nonnull String outcome,
    boolean written,
    boolean unchanged,
    @Nullable String rejected,
    @Nullable String outranked,
    @Nullable String envConflict,
    @Nullable String sharedInstance,
    @Nullable String conflicted,
    @Nullable String error) {

  public static final String REJECTED_KEY = "REJECTED_KEY";
  public static final String UNAUTHORIZED = "UNAUTHORIZED";
  public static final String DELETED = "DELETED";
  public static final String FAILED = "FAILED";

  @Nonnull
  static ClaimOutcome of(@Nonnull String namespace, @Nonnull ClaimPlan plan, boolean written) {
    return new ClaimOutcome(
        namespace,
        plan.transition().name(),
        written,
        plan.unchanged(),
        plan.rejected(),
        plan.outranked(),
        plan.envConflict(),
        plan.sharedInstance(),
        plan.conflicted(),
        null);
  }

  /** A planned write GMS did not store: the plan's warnings are kept, nothing was written. */
  @Nonnull
  static ClaimOutcome failed(
      @Nonnull String namespace, @Nonnull ClaimPlan plan, @Nullable String error) {
    return new ClaimOutcome(
        namespace,
        FAILED,
        false,
        false,
        plan.rejected(),
        plan.outranked(),
        plan.envConflict(),
        plan.sharedInstance(),
        plan.conflicted(),
        error);
  }

  @Nonnull
  static ClaimOutcome refused(
      @Nonnull String namespace, @Nonnull String outcome, @Nullable String error) {
    return new ClaimOutcome(namespace, outcome, false, false, null, null, null, null, null, error);
  }
}

package com.linkedin.metadata.connectionregistry;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What happened to one claim a client reported.
 *
 * @param transition what the planner decided; null when the claim was refused before planning
 */
public record ClaimOutcome(
    @Nonnull String namespace,
    @Nonnull ClaimStatus status,
    @Nullable ClaimTransition transition,
    @Nonnull List<ClaimNotice> notices) {

  private static final String NOT_READABLE = "the details need permission to read this connection";

  public ClaimOutcome {
    notices = List.copyOf(notices);
  }

  @Nonnull
  static ClaimOutcome of(@Nonnull String namespace, @Nonnull ClaimPlan plan, boolean written) {
    ClaimStatus status =
        written
            ? ClaimStatus.WRITTEN
            : plan.unchanged() ? ClaimStatus.UNCHANGED : ClaimStatus.SKIPPED;
    return new ClaimOutcome(namespace, status, plan.transition(), plan.notices());
  }

  /** A planned write GMS did not store: the plan's notices are kept, nothing was written. */
  @Nonnull
  static ClaimOutcome failed(
      @Nonnull String namespace, @Nonnull ClaimPlan plan, @Nonnull String error) {
    return new ClaimOutcome(
        namespace, ClaimStatus.FAILED, plan.transition(), withError(plan.notices(), error));
  }

  @Nonnull
  static ClaimOutcome refused(
      @Nonnull String namespace, @Nonnull ClaimStatus status, @Nullable String error) {
    return new ClaimOutcome(
        namespace,
        status,
        null,
        error == null ? List.of() : List.of(new ClaimNotice(ClaimNotice.Kind.ERROR, error)));
  }

  /** The text of the first notice of {@code kind}, or null. */
  @Nullable
  public String notice(@Nonnull ClaimNotice.Kind kind) {
    return notices.stream()
        .filter(notice -> notice.kind() == kind)
        .map(ClaimNotice::text)
        .findFirst()
        .orElse(null);
  }

  /**
   * The outcome without what the notices say about the claim, for a caller who may write the
   * connection but not read it: they name its instance and the other recipes on it.
   */
  @Nonnull
  ClaimOutcome withoutDetail() {
    return new ClaimOutcome(
        namespace,
        status,
        transition,
        notices.stream()
            .map(
                notice ->
                    notice.kind() == ClaimNotice.Kind.ERROR
                        ? notice
                        : new ClaimNotice(notice.kind(), namespace + ": " + NOT_READABLE))
            .toList());
  }

  private static List<ClaimNotice> withError(
      @Nonnull List<ClaimNotice> notices, @Nonnull String error) {
    List<ClaimNotice> all = new ArrayList<>(notices);
    all.add(new ClaimNotice(ClaimNotice.Kind.ERROR, error));
    return all;
  }
}

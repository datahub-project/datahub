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

  public ClaimOutcome {
    notices = List.copyOf(notices);
  }

  @Nonnull
  static ClaimOutcome of(@Nonnull String namespace, @Nonnull ClaimPlan plan, boolean written) {
    ClaimStatus status =
        written
            ? ClaimStatus.WRITTEN
            : plan.unchanged() ? ClaimStatus.UNCHANGED : ClaimStatus.SKIPPED;
    return new ClaimOutcome(namespace, status, plan.transition(), notices(plan, null));
  }

  /** A planned write GMS did not store: the plan's notices are kept, nothing was written. */
  @Nonnull
  static ClaimOutcome failed(
      @Nonnull String namespace, @Nonnull ClaimPlan plan, @Nonnull String error) {
    return new ClaimOutcome(namespace, ClaimStatus.FAILED, plan.transition(), notices(plan, error));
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

  private static List<ClaimNotice> notices(@Nonnull ClaimPlan plan, @Nullable String error) {
    List<ClaimNotice> notices = new ArrayList<>();
    add(notices, ClaimNotice.Kind.REJECTED, plan.rejected());
    add(notices, ClaimNotice.Kind.OUTRANKED, plan.outranked());
    add(notices, ClaimNotice.Kind.ENV_CONFLICT, plan.envConflict());
    add(notices, ClaimNotice.Kind.SHARED_INSTANCE, plan.sharedInstance());
    add(notices, ClaimNotice.Kind.CONFLICTED, plan.conflicted());
    add(notices, ClaimNotice.Kind.ERROR, error);
    return notices;
  }

  private static void add(List<ClaimNotice> notices, ClaimNotice.Kind kind, @Nullable String text) {
    if (text != null) {
      notices.add(new ClaimNotice(kind, text));
    }
  }
}

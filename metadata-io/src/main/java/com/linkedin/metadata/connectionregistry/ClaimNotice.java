package com.linkedin.metadata.connectionregistry;

import javax.annotation.Nonnull;

/** Something a run should tell its user about one claim. */
public record ClaimNotice(@Nonnull Kind kind, @Nonnull String text) {

  public enum Kind {
    /** A higher-precedence claim refused this one. */
    REJECTED,
    /** A higher-precedence claim for this instance was left as it is. */
    OUTRANKED,
    /** The env was cleared because recipes disagree on it. */
    ENV_CONFLICT,
    /** Another recipe on this instance reads a different server. */
    SHARED_INSTANCE,
    /** Recipes disagree on the claim's instance. */
    CONFLICTED,
    /** Why the claim was not written. */
    ERROR
  }
}

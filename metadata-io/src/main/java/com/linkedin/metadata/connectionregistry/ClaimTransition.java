package com.linkedin.metadata.connectionregistry;

/** What one write does to a stored connection claim. */
public enum ClaimTransition {
  /** Nothing to do: no claim to act on, or this pipeline is not on it. */
  NOTHING,
  /** A new claim for this run's instance. */
  CREATE,
  /** This pipeline presents the claim's instance; it may change env or who holds it. */
  JOIN,
  /**
   * The claim moves to this run's instance: its only claimant moved, a higher precedence wrote it,
   * or it took over a retired claim.
   */
  MOVE,
  /** This pipeline is listed as using another instance (or none); the claim stays. */
  CONFLICT,
  /**
   * Refused. A run that a manual claim for another instance outranks is still listed on that claim;
   * an operator's change that is refused writes nothing.
   */
  REJECTED,
  /**
   * A run without an instance on a claim that has none: this pipeline is listed on it. The first
   * such run makes that claim, which resolves like no claim.
   */
  AGREE,
  /** Nobody holds an instance on it any more: it resolves like no claim. */
  WITHDRAW,
  /** This pipeline no longer presents the claim: taken off it. */
  RELEASE,
  /** As RELEASE, and no pipeline presents the claim any more: retired. */
  RETIRE
}

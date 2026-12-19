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
  /** A higher-precedence claim says another instance; nothing is written. */
  REJECTED,
  /** A higher-precedence claim for this instance has another env or state; it is left as is. */
  OUTRANKED,
  /** A run without an instance on a claim that has none: this pipeline is listed on it. */
  AGREE,
  /** A run without an instance on the claim it alone holds: retired with no instance. */
  WITHDRAW,
  /** A run without an instance on a manual claim: it stops holding it. */
  DROP_OUT,
  /** This pipeline no longer presents the claim: taken off it. */
  RELEASE,
  /** As RELEASE, and no pipeline presents the claim any more: retired. */
  RETIRE
}

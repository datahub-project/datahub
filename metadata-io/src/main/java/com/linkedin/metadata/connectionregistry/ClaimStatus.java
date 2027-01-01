package com.linkedin.metadata.connectionregistry;

/** Whether GMS wrote what a client reported for one connection, and if not, why. */
public enum ClaimStatus {
  /** The claim was written. */
  WRITTEN,
  /** The claim already says what the report says. */
  UNCHANGED,
  /** The planner decided to write nothing, for example because a manual claim outranks it. */
  SKIPPED,
  /** The namespace is not in the form the server computes for its platform. */
  REJECTED_KEY,
  /** The caller may not update the connection, or may not act for the pipeline on it. */
  UNAUTHORIZED,
  /** The connection is soft-deleted. */
  DELETED,
  /** GMS could not write the claim. */
  FAILED
}

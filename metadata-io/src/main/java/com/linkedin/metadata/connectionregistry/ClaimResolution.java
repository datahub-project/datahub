package com.linkedin.metadata.connectionregistry;

import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import javax.annotation.Nonnull;

/** What consumers do with a claim. */
public enum ClaimResolution {
  /** Consumers use its instance (or no instance) and env. */
  RESOLVES,
  /** As RESOLVES, but a recipe disagrees; consumers say so when they use it. */
  RESOLVES_DISPUTED,
  /**
   * Recipes disagree and the claim does not resolve: it is left out of the snapshot's entries, so
   * consumers build URNs as with no claim, and listed as conflicted so they can say why.
   */
  CONFLICTED,
  /** Nobody holds an instance on it (state WITHDRAWN): it resolves like no claim. */
  WITHDRAWN;

  /**
   * What consumers do with a claim. Checked against the conflictRule block of
   * claim_rule_vectors.json.
   */
  @Nonnull
  static ClaimResolution of(@Nonnull DataPlatformConnectionInfo info) {
    if (ClaimParticipants.isConflicted(info)) {
      return CONFLICTED;
    }
    if (isWithdrawn(info)) {
      return WITHDRAWN;
    }
    return ClaimParticipants.isDisputed(info) ? RESOLVES_DISPUTED : RESOLVES;
  }

  /**
   * A claim nobody holds an instance on. Earlier builds stored a withdrawn claim as {@code RETIRED}
   * with no instance, which must keep resolving like no claim; a retired claim that keeps its
   * instance still resolves.
   */
  private static boolean isWithdrawn(@Nonnull DataPlatformConnectionInfo info) {
    return info.getState() == DataPlatformConnectionClaimState.WITHDRAWN
        || (info.getState() == DataPlatformConnectionClaimState.RETIRED
            && !info.hasInstance()
            && !info.hasAliasOf());
  }
}

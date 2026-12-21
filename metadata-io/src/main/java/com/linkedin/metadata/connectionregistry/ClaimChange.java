package com.linkedin.metadata.connectionregistry;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What an operator's write did.
 *
 * @param claim the claim as it now stands, so the caller need not read it again from a cache that
 *     has not refreshed; null when the write was refused before the claim was read, or the caller
 *     may not read it
 */
public record ClaimChange(
    @Nonnull ClaimOutcome outcome, @Nullable PlatformInstanceRegistryCache.Claim claim) {

  static ClaimChange refused(
      @Nonnull String namespace, @Nonnull ClaimStatus status, @Nullable String error) {
    return new ClaimChange(ClaimOutcome.refused(namespace, status, error), null);
  }
}

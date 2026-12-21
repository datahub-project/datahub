package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What a client observed about one connection: the server it reached ({@code namespace}, already
 * normalized), the instance and env it ingests that server under, and the server identities it
 * read. A null instance means the recipe ingests the server without one.
 */
public record ClaimIntent(
    @Nonnull Urn platform,
    @Nonnull String namespace,
    @Nullable Urn instance,
    @Nullable String env,
    @Nonnull List<String> fingerprints) {

  public ClaimIntent {
    fingerprints = List.copyOf(fingerprints);
  }

  /** The connection entity this intent is about: keyed by the hash of platform and namespace. */
  @Nonnull
  public Urn connectionUrn() {
    return UrnUtils.getUrn(
        "urn:li:dataPlatformConnection:"
            + ConnectionKeys.connectionId(platform.getId(), namespace));
  }
}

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
    ClaimLimits.required("platform", platform.getId());
    ClaimLimits.required("namespace", namespace);
    ClaimLimits.optional("env", env);
    ClaimLimits.atMost(ClaimLimits.MAX_FINGERPRINTS, "fingerprints per claim", fingerprints);
    fingerprints.forEach(fingerprint -> ClaimLimits.required("fingerprint", fingerprint));
    fingerprints = List.copyOf(fingerprints);
  }

  /**
   * What a client reports about one connection, as it sends it.
   *
   * @param instance the instance id; null or blank for none
   * @throws InvalidClaimRequest when a field is missing or too large
   */
  @Nonnull
  public static ClaimIntent of(
      @Nullable String platform,
      @Nullable String namespace,
      @Nullable String instance,
      @Nullable String env,
      @Nullable List<String> fingerprints) {
    Urn platformUrn = platformUrn(platform);
    return new ClaimIntent(
        platformUrn,
        namespace,
        ClaimLimits.optional("instance", instance) == null || instance.isBlank()
            ? null
            : Urn.createFromTuple("dataPlatformInstance", platformUrn.toString(), instance),
        env,
        fingerprints == null ? List.of() : fingerprints);
  }

  /** The URN of a platform a client names by id. */
  @Nonnull
  public static Urn platformUrn(@Nullable String platform) {
    return Urn.createFromTuple("dataPlatform", ClaimLimits.required("platform", platform));
  }

  /** The connection entity this intent is about: keyed by the hash of platform and namespace. */
  @Nonnull
  public Urn connectionUrn() {
    return UrnUtils.getUrn(
        "urn:li:dataPlatformConnection:"
            + ConnectionKeys.connectionId(platform.getId(), namespace));
  }
}

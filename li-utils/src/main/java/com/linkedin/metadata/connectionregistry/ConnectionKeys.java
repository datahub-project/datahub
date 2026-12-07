package com.linkedin.metadata.connectionregistry;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Connection keys shared by GMS and the Java clients. Python computes the same values in {@code
 * datahub.ingestion.connection_registry.namespace}; both are pinned by metadata-ingestion's {@code
 * namespace_test_vectors.json}, which {@code ConnectionKeysTest} reads.
 */
public final class ConnectionKeys {

  /**
   * Version of the namespace normalization rules. A client whose normalizer reports another version
   * warns, because its keys may silently stop matching.
   */
  public static final int NORMALIZER_VERSION = 1;

  private ConnectionKeys() {}

  /**
   * The connection entity id: lowercase hex SHA-256 of {@code platform|namespace}, followed by
   * {@code |scope} for a scoped claim.
   */
  @Nonnull
  public static String connectionId(
      @Nonnull String platformId, @Nonnull String namespace, @Nullable String scope) {
    return sha256Hex(platformId + "|" + namespace + (scope == null ? "" : "|" + scope));
  }

  /** Lowercase hex SHA-256 of the UTF-8 bytes of {@code input}. */
  @Nonnull
  public static String sha256Hex(@Nonnull String input) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }
}

package com.linkedin.metadata.connectionregistry;

import java.util.Collection;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * How large a request about claims may be. A run presents one entry per server it read, so real
 * reports sit far below these limits; they bound how much one request can make GMS read and write,
 * whichever API it came through.
 */
final class ClaimLimits {

  static final int MAX_CLAIMS = 1_000;
  static final int MAX_PLATFORMS = 100;
  static final int MAX_FINGERPRINTS = 32;
  private static final int MAX_TEXT_LENGTH = 1_024;

  private ClaimLimits() {}

  /** {@code value}, which must be present and within the size limit. */
  @Nonnull
  static String required(@Nonnull String field, @Nullable String value) {
    if (value == null || value.isBlank()) {
      throw new InvalidClaimRequest("The " + field + " is missing.");
    }
    return optional(field, value);
  }

  static String optional(@Nonnull String field, @Nullable String value) {
    if (value != null && value.length() > MAX_TEXT_LENGTH) {
      throw new InvalidClaimRequest(
          "The " + field + " is longer than " + MAX_TEXT_LENGTH + " characters.");
    }
    return value;
  }

  static void atMost(int limit, @Nonnull String what, @Nullable Collection<?> values) {
    if (values != null && values.size() > limit) {
      throw new InvalidClaimRequest("A request holds at most " + limit + " " + what + ".");
    }
  }
}

package com.datahub.authentication;

import java.time.Duration;
import lombok.Data;

/** POJO for {@code authentication.inviteTokens} in application.yaml. */
@Data
public class InviteTokenConfiguration {
  public static final long DEFAULT_TTL_MS = Duration.ofDays(7).toMillis();

  /** How long a newly created invite token can be redeemed, in milliseconds. */
  private long ttlMs = DEFAULT_TTL_MS;

  /**
   * How long an invite token created before expiry existed (one with no {@code expiresAt}) can
   * still be redeemed, in milliseconds, counted from when the token was created.
   */
  private long legacyGracePeriodMs = DEFAULT_TTL_MS;
}

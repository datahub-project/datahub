package com.datahub.authentication.authenticator;

import com.datahub.authentication.Authentication;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The result of running an {@link AuthenticatorChain}: either an {@link Authentication}, or no
 * authentication together with why each authenticator declined. Each reason is the authenticator's
 * class name and the class names of its exception chain, never a message, so it cannot carry
 * anything the request supplied. Log it; do not return it to the caller.
 */
public record AuthenticationOutcome(
    @Nullable Authentication authentication, @Nonnull List<String> failureReasons) {

  public static AuthenticationOutcome authenticated(@Nonnull final Authentication authentication) {
    return new AuthenticationOutcome(authentication, List.of());
  }

  public static AuthenticationOutcome unauthenticated(@Nonnull final List<String> failureReasons) {
    return new AuthenticationOutcome(null, List.copyOf(failureReasons));
  }
}

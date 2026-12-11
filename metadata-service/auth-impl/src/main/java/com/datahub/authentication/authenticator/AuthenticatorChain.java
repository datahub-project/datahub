package com.datahub.authentication.authenticator;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationException;
import com.datahub.authentication.AuthenticationExpiredException;
import com.datahub.authentication.AuthenticationRequest;
import com.datahub.authentication.AuthenticationUnavailableException;
import com.datahub.plugins.auth.authentication.Authenticator;
import com.linkedin.util.Pair;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * A configurable chain of {@link Authenticator}s executed in series to attempt to authenticate an
 * inbound request.
 *
 * <p>Individual {@link Authenticator}s are registered with the chain using {@link
 * #register(Authenticator)}. The chain can be executed by invoking {@link
 * #authenticate(AuthenticationRequest)} with an instance of {@link AuthenticationRequest}.
 */
@Slf4j
public class AuthenticatorChain {

  private static final int MAX_CAUSE_DEPTH = 5;

  private final List<Authenticator> authenticators = new ArrayList<>();

  /**
   * Registers a new {@link Authenticator} at the end of the authentication chain.
   *
   * @param authenticator the authenticator to register
   */
  public void register(@Nonnull final Authenticator authenticator) {
    Objects.requireNonNull(authenticator);
    authenticators.add(authenticator);
  }

  /**
   * Executes a set of {@link Authenticator}s and returns the first successful authentication
   * result.
   *
   * <p>Returns an {@link AuthenticationOutcome} holding the {@link Authentication} if the incoming
   * request is successfully authenticated. If it cannot be resolved the outcome has no
   * authentication and carries one reason per authenticator that failed.
   *
   * @throws AuthenticationUnavailableException if no authenticator succeeded and at least one could
   *     not decide because its backing store failed. The request may carry valid credentials, so
   *     callers should not treat it as unauthenticated.
   */
  @Nonnull
  public AuthenticationOutcome authenticate(
      @Nonnull final AuthenticationRequest context, boolean logExceptions)
      throws AuthenticationException {
    Objects.requireNonNull(context);

    ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
    List<Pair<String, Exception>> authenticationFailures = new ArrayList<>();
    List<String> declinedReasons = new ArrayList<>();
    AuthenticationUnavailableException unavailable = null;
    for (final Authenticator authenticator : this.authenticators) {
      try {
        log.debug(
            "Executing Authenticator with class name {}",
            authenticator.getClass().getCanonicalName());
        // The library came with plugin can use the contextClassLoader to load the classes. For
        // example apache-ranger library does this.
        // Here we need to set our IsolatedClassLoader as contextClassLoader to resolve such class
        // loading request from plugin's home directory,
        // otherwise plugin's internal library wouldn't be able to find their dependent classes
        Thread.currentThread().setContextClassLoader(authenticator.getClass().getClassLoader());
        Authentication result = authenticator.authenticate(context);
        // reset
        Thread.currentThread().setContextClassLoader(contextClassLoader);
        if (result != null) {
          // Authentication was successful - Short circuit
          return AuthenticationOutcome.authenticated(result);
        }
        // Declining by returning null is allowed; record it so a refused request is not left
        // without any reason.
        declinedReasons.add(simpleName(authenticator.getClass().getName()) + ": declined");
      } catch (AuthenticationExpiredException e) {
        // Throw if it's an AuthenticationException to propagate the error message to the end user
        log.debug(
            "Unable to authenticate request using Authenticator {}",
            authenticator.getClass().getCanonicalName(),
            e);
        throw e;
      } catch (AuthenticationUnavailableException e) {
        // Keep trying the rest of the chain; another authenticator may still succeed.
        log.debug(
            "Authenticator {} could not reach its store",
            authenticator.getClass().getCanonicalName(),
            e);
        authenticationFailures.add(new Pair<>(authenticator.getClass().getCanonicalName(), e));
        if (unavailable == null) {
          unavailable = e;
        }
      } catch (Exception e) {
        // Log as a normal error otherwise.
        log.debug(
            "Caught exception while attempting to authenticate request using Authenticator {}",
            authenticator.getClass().getCanonicalName(),
            e);
        authenticationFailures.add(new Pair<>(authenticator.getClass().getCanonicalName(), e));
      } finally {
        Thread.currentThread().setContextClassLoader(contextClassLoader);
      }
    }
    // No authentication resolved.
    if (!authenticationFailures.isEmpty()) {
      List<Pair<String, String>> shortMessage =
          authenticationFailures.stream()
              .peek(
                  p -> {
                    if (logExceptions) {
                      log.error("Error during {} authentication: ", p.getFirst(), p.getSecond());
                    }
                  })
              .map(p -> Pair.of(p.getFirst(), p.getSecond().getMessage()))
              .collect(Collectors.toList());
      log.debug(
          "Authentication chain failed to resolve a valid authentication. Errors: {}",
          shortMessage);
    }
    if (unavailable != null) {
      throw unavailable;
    }
    final List<String> reasons =
        authenticationFailures.stream()
            .map(p -> simpleName(p.getFirst()) + ": " + describe(p.getSecond()))
            .collect(Collectors.toCollection(ArrayList::new));
    reasons.addAll(declinedReasons);
    return AuthenticationOutcome.unauthenticated(reasons);
  }

  private static String simpleName(@Nullable final String className) {
    if (className == null) {
      return "unknown";
    }
    return className.substring(className.lastIndexOf('.') + 1);
  }

  /**
   * The cause chain as exception class names, outermost first, for example {@code
   * AuthenticationException <- ActorNotActiveException}. No exception message is ever included:
   * messages carry text the authenticators took from the request or from third-party parsers (a
   * username, an issuer, an echoed credential), and this text goes into logs. A class name is
   * chosen in code, so it cannot carry request content.
   */
  private static String describe(@Nonnull final Throwable failure) {
    final List<String> names = new ArrayList<>();
    Throwable current = failure;
    for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
      names.add(simpleName(current.getClass().getName()));
      current = current.getCause() == current ? null : current.getCause();
    }
    return String.join(" <- ", names);
  }
}

package com.datahub.auth.authentication.filter;

import static com.linkedin.metadata.Constants.ANONYMOUS_ACTOR_ID;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authentication.AuthenticationExcludedPathProvider;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import jakarta.annotation.PostConstruct;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Phase 2 Authentication Filter - Authentication Enforcement
 *
 * <p>This filter enforces authentication requirements based on configuration. It relies on the
 * AuthenticationContext already set by AuthenticationExtractionFilter.
 *
 * <p>Behavior: - For excluded paths (like /health, /config): Always allows access - For protected
 * paths: Requires valid authentication, returns 401 if anonymous
 *
 * <p>This filter is applied to the GraphQL Servlet, the Rest.li Servlet, and the Auth (token)
 * Servlet. It works in conjunction with AuthenticationExtractionFilter which handles authentication
 * extraction.
 */
@Component
@Slf4j
public class AuthenticationEnforcementFilter extends OncePerRequestFilter {
  /** Retry-After base and jitter for 503s caused by an unreachable authentication store. */
  private int unavailableRetryAfterSeconds;

  private int unavailableRetryAfterJitterPercent;

  @Autowired private ConfigurationProvider configurationProvider;

  @Autowired private ObjectProvider<AuthenticationExcludedPathProvider> excludedPathProviderBeans;

  /**
   * Resolved once at startup, but each one's paths are asked on every request, never copied: a
   * provider's set may only be known once the application has started. Its paths match exactly,
   * never as wildcards.
   */
  private List<AuthenticationExcludedPathProvider> excludedPathProviders;

  private Set<String> excludedPathPatterns;

  @PostConstruct
  public void init() {
    initializeExcludedPaths();
    unavailableRetryAfterSeconds =
        Math.max(1, configurationProvider.getAuthentication().getUnavailableRetryAfterSeconds());
    unavailableRetryAfterJitterPercent =
        Math.min(
            100,
            Math.max(
                0,
                configurationProvider.getAuthentication().getUnavailableRetryAfterJitterPercent()));
    log.info("AuthenticationEnforcementFilter initialized - enforcement only mode.");
  }

  private void initializeExcludedPaths() {
    excludedPathPatterns = new HashSet<>();
    String excludedPaths = configurationProvider.getAuthentication().getExcludedPaths();
    if (StringUtils.hasText(excludedPaths)) {
      excludedPathPatterns.addAll(
          Arrays.stream(excludedPaths.split(","))
              .map(String::trim)
              .filter(path -> !path.isBlank())
              .toList());
    }
    excludedPathProviders = excludedPathProviderBeans.orderedStream().toList();
    log.info("Auth exclusion path providers found: {}", excludedPathProviders.size());
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain chain)
      throws ServletException, IOException {

    try {
      // Get authentication context set by AuthenticationExtractionFilter
      Authentication authentication = AuthenticationContext.getAuthentication();

      // Check if this path requires authentication
      if (!shouldNotFilter(request)) {
        // This path requires authentication
        if (authentication == null || isAnonymousUser(authentication)) {
          String remoteAddr = request.getRemoteAddr();
          if (Boolean.TRUE.equals(
              request.getAttribute(
                  AuthenticationExtractionFilter.AUTHENTICATION_UNAVAILABLE_ATTRIBUTE))) {
            // The credentials could not be checked, not found invalid: ask the client to retry.
            log.warn(
                "Authentication unavailable for protected path: {} from {}; returning 503",
                request.getServletPath(),
                remoteAddr != null ? remoteAddr : "unknown");
            response.setHeader(
                "Retry-After",
                String.valueOf(
                    retryAfterSeconds(
                        unavailableRetryAfterSeconds,
                        unavailableRetryAfterJitterPercent,
                        ThreadLocalRandom.current())));
            response.sendError(
                HttpServletResponse.SC_SERVICE_UNAVAILABLE,
                "Authentication is temporarily unavailable. Please retry the request.");
            return;
          }
          // A request that sent credentials which were refused is a different problem from one
          // that sent none, so say why.
          final Object failureReason =
              request.getAttribute(
                  AuthenticationExtractionFilter.AUTHENTICATION_FAILURE_REASON_ATTRIBUTE);
          log.warn(
              "Rejected unauthenticated request to protected path: {} from {}{}",
              request.getServletPath(),
              remoteAddr != null ? remoteAddr : "unknown",
              failureReason != null ? "; credentials refused: " + failureReason : "");
          response.sendError(
              HttpServletResponse.SC_UNAUTHORIZED, "Unauthorized to perform this action.");
          return;
        }

        log.debug(
            "Authentication check passed for Actor with type: {}, id: {}",
            authentication.getActor().getType(),
            authentication.getActor().getId());
      } else {
        // Path is excluded from authentication requirements
        log.debug(
            "Skipping authentication enforcement for excluded path: {}", request.getServletPath());
      }

      // Proceed with the request
      chain.doFilter(request, response);

    } finally {
      // Always clean up authentication context after request processing
      // Note: AuthenticationExtractionFilter also cleans up, but this ensures cleanup
      // in case there are any edge cases or ordering issues
      AuthenticationContext.remove();
    }
  }

  /**
   * {@code baseSeconds} plus a random 0..ceil(baseSeconds * jitterPercent / 100) seconds, so that
   * clients rejected in the same outage spread their retries.
   */
  @VisibleForTesting
  public static int retryAfterSeconds(
      final int baseSeconds, final int jitterPercent, final Random random) {
    final int maxJitter = (int) Math.ceil(baseSeconds * jitterPercent / 100.0);
    return maxJitter <= 0 ? baseSeconds : baseSeconds + random.nextInt(maxJitter + 1);
  }

  /**
   * Checks if the given authentication represents an anonymous/unauthenticated user.
   *
   * @param authentication the authentication to check
   * @return true if the user is anonymous/unauthenticated
   */
  private boolean isAnonymousUser(Authentication authentication) {
    if (authentication == null) {
      return true;
    }

    // Check if this is the anonymous user set by AuthenticationExtractionFilter
    return ANONYMOUS_ACTOR_ID.equals(authentication.getActor().getId());
  }

  @VisibleForTesting
  @Override
  public boolean shouldNotFilter(HttpServletRequest request) {
    String path = request.getServletPath();
    if (path == null) {
      return false;
    }

    // Check if the path matches any of the excluded patterns
    boolean shouldExclude =
        excludedPathProviders.stream().anyMatch(provider -> provider.excludedPaths().contains(path))
            || excludedPathPatterns.stream()
                .anyMatch(
                    pattern -> {
                      if (pattern.endsWith("/*")) {
                        // Handle wildcard patterns
                        String basePattern = pattern.substring(0, pattern.length() - 2);
                        return path.startsWith(basePattern);
                      }
                      return path.equals(pattern);
                    });

    if (shouldExclude) {
      log.debug("Skipping authentication for excluded path: {}", path);
    }

    return shouldExclude;
  }

  @Override
  public void destroy() {
    // Nothing
  }
}

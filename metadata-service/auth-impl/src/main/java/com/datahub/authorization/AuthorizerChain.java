package com.datahub.authorization;

import com.datahub.plugins.auth.authorization.Authorizer;
import com.datahub.plugins.auth.authorization.ResourceSpecCachingAuthorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.policy.DataHubPolicyInfo;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextAuthorizer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * A configurable chain of {@link Authorizer}s executed in series to attempt to authenticate an
 * inbound request.
 *
 * <p>Individual {@link Authorizer}s are registered with the chain using {@link
 * #register(Authorizer)}. The chain can be executed by invoking {@link
 * #authorize(AuthorizationRequest)}.
 */
@Slf4j
public class AuthorizerChain
    implements Authorizer, ResourceSpecCachingAuthorizer, OperationContextAuthorizer {

  private final List<Authorizer> authorizers;

  private final Authorizer defaultAuthorizer;

  public AuthorizerChain(final List<Authorizer> authorizers, Authorizer defaultAuthorizer) {
    this.authorizers = Objects.requireNonNull(authorizers);
    this.defaultAuthorizer = defaultAuthorizer;
  }

  @Override
  public void init(@Nonnull Map<String, Object> authorizerConfig, @Nonnull AuthorizerContext ctx) {
    // pass.
  }

  /**
   * Executes a set of {@link Authorizer}s and returns the first successful authentication result.
   *
   * <p>Returns an instance of {@link AuthorizationResult}.
   */
  @Nullable
  public AuthorizationResult authorize(@Nonnull final AuthorizationRequest request) {
    return authorize(request, null);
  }

  @Override
  @Nullable
  public AuthorizationResult authorize(
      @Nonnull final AuthorizationRequest request,
      @Nullable final Map<EntitySpec, ResolvedEntitySpec> resourceSpecCache) {
    Objects.requireNonNull(request);
    // Save contextClassLoader
    ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();

    for (final Authorizer authorizer : this.authorizers) {
      try {
        log.debug(
            "Executing Authorizer with class name {}", authorizer.getClass().getCanonicalName());
        // Pass the request itself. request.toString() would run before SLF4J checks the level.
        log.debug("Authorization Request: {}", request);
        // The library came with plugin can use the contextClassLoader to load the classes. For
        // example apache-ranger library does this.
        // Here we need to set our IsolatedClassLoader as contextClassLoader to resolve such class
        // loading request from plugin's home directory,
        // otherwise plugin's internal library wouldn't be able to find their dependent classes
        Thread.currentThread().setContextClassLoader(authorizer.getClass().getClassLoader());
        // Forward the request-scoped resolved-spec cache to delegates that support it so the same
        // resource is resolved at most once per request; others resolve per call as before.
        AuthorizationResult result =
            (authorizer instanceof ResourceSpecCachingAuthorizer)
                ? ((ResourceSpecCachingAuthorizer) authorizer).authorize(request, resourceSpecCache)
                : authorizer.authorize(request);
        // reset
        Thread.currentThread().setContextClassLoader(contextClassLoader);

        if (AuthorizationResult.Type.ALLOW.equals(result.type)) {
          // Authorization was successful - Short circuit
          log.debug("Authorization is successful");
          return result;
        } else {
          log.debug(
              "Received DENY result from Authorizer with class name {}. message: {}",
              authorizer.getClass().getCanonicalName(),
              result.getMessage());
        }
      } catch (Exception e) {
        log.error(
            "Caught exception while attempting to authorize request using Authorizer {}. Skipping authorizer.",
            authorizer.getClass().getCanonicalName(),
            e);
      } finally {
        Thread.currentThread().setContextClassLoader(contextClassLoader);
      }
    }
    // Return failed Authorization result.
    return new AuthorizationResult(request, AuthorizationResult.Type.DENY, null);
  }

  @Override
  @Nonnull
  public AuthorizationResult authorize(
      @Nonnull final AuthorizationRequest request,
      @Nullable final Map<EntitySpec, ResolvedEntitySpec> resourceSpecCache,
      @Nonnull final OperationContext opContext) {
    Objects.requireNonNull(request);
    Objects.requireNonNull(opContext);
    // Save contextClassLoader
    ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();

    for (final Authorizer authorizer : this.authorizers) {
      try {
        log.debug(
            "Executing Authorizer with class name {}", authorizer.getClass().getCanonicalName());
        // Pass the request itself. request.toString() would run before SLF4J checks the level.
        log.debug("Authorization Request: {}", request);
        // The library came with plugin can use the contextClassLoader to load the classes. For
        // example apache-ranger library does this.
        // Here we need to set our IsolatedClassLoader as contextClassLoader to resolve such class
        // loading request from plugin's home directory,
        // otherwise plugin's internal library wouldn't be able to find their dependent classes
        Thread.currentThread().setContextClassLoader(authorizer.getClass().getClassLoader());
        // Forward the request-scoped resolved-spec cache and session OperationContext to delegates
        // that support them; others resolve per call as before.
        AuthorizationResult result;
        if (authorizer instanceof OperationContextAuthorizer) {
          result =
              ((OperationContextAuthorizer) authorizer)
                  .authorize(request, resourceSpecCache, opContext);
        } else if (authorizer instanceof ResourceSpecCachingAuthorizer) {
          result =
              ((ResourceSpecCachingAuthorizer) authorizer).authorize(request, resourceSpecCache);
        } else {
          result = authorizer.authorize(request);
        }
        // reset
        Thread.currentThread().setContextClassLoader(contextClassLoader);

        if (AuthorizationResult.Type.ALLOW.equals(result.type)) {
          // Authorization was successful - Short circuit
          log.debug("Authorization is successful");
          return result;
        } else {
          log.debug(
              "Received DENY result from Authorizer with class name {}. message: {}",
              authorizer.getClass().getCanonicalName(),
              result.getMessage());
        }
      } catch (Exception e) {
        log.error(
            "Caught exception while attempting to authorize request using Authorizer {}. Skipping authorizer.",
            authorizer.getClass().getCanonicalName(),
            e);
      } finally {
        Thread.currentThread().setContextClassLoader(contextClassLoader);
      }
    }
    // Return failed Authorization result.
    return new AuthorizationResult(request, AuthorizationResult.Type.DENY, null);
  }

  @Override
  public AuthorizedActors authorizedActors(String privilege, Optional<EntitySpec> resourceSpec) {
    if (this.authorizers.isEmpty()) {
      return null;
    }

    AuthorizedActors finalAuthorizedActors =
        this.authorizers.get(0).authorizedActors(privilege, resourceSpec);
    for (int i = 1; i < this.authorizers.size(); i++) {
      finalAuthorizedActors =
          mergeAuthorizedActors(
              finalAuthorizedActors,
              this.authorizers.get(i).authorizedActors(privilege, resourceSpec));
    }
    return finalAuthorizedActors;
  }

  private AuthorizedActors mergeAuthorizedActors(
      @Nullable AuthorizedActors original, @Nullable AuthorizedActors other) {
    if (original == null) {
      return other;
    }
    if (other == null) {
      return original;
    }

    boolean isAllUsers = original.isAllUsers() || other.isAllUsers();
    List<Urn> mergedUsers;
    if (isAllUsers) {
      // If enabled for all users, no need to check users
      mergedUsers = Collections.emptyList();
    } else {
      Set<Urn> users = new HashSet<>(original.getUsers());
      users.addAll(other.getUsers());
      mergedUsers = new ArrayList<>(users);
    }

    boolean isAllGroups = original.isAllGroups() || other.isAllGroups();
    List<Urn> mergedGroups;
    if (isAllGroups) {
      // If enabled for all users, no need to check users
      mergedGroups = Collections.emptyList();
    } else {
      Set<Urn> groups = new HashSet<>(original.getGroups());
      groups.addAll(other.getGroups());
      mergedGroups = new ArrayList<>(groups);
    }

    Set<Urn> roles = new HashSet<>(original.getRoles());
    roles.addAll(other.getRoles());
    List<Urn> mergedRoles = new ArrayList<>(roles);

    return AuthorizedActors.builder()
        .allUsers(original.isAllUsers() || other.isAllUsers())
        .allGroups(original.isAllGroups() || other.isAllGroups())
        .users(mergedUsers)
        .groups(mergedGroups)
        .roles(mergedRoles)
        .build();
  }

  /** Returns an instance of default {@link DataHubAuthorizer} */
  public DataHubAuthorizer getDefaultAuthorizer() {
    return (DataHubAuthorizer) defaultAuthorizer;
  }

  /**
   * Whether the default {@link DataHubAuthorizer} takes part in authorization. It is held even when
   * disabled in config, but only runs when it is in the chain.
   */
  public boolean isDefaultAuthorizerEnabled() {
    return authorizers.contains(defaultAuthorizer);
  }

  /**
   * Whether the chain allows every request: the default authorizer runs with policies disabled
   * ({@link DataHubAuthorizer.AuthorizationMode#ALLOW_ALL}), and the chain allows what any
   * authorizer allows.
   */
  public boolean allowsEveryRequest() {
    return isDefaultAuthorizerEnabled()
        && defaultAuthorizer instanceof DataHubAuthorizer dataHubAuthorizer
        && DataHubAuthorizer.AuthorizationMode.ALLOW_ALL.equals(dataHubAuthorizer.mode());
  }

  @Override
  public Set<DataHubPolicyInfo> getActorPolicies(@Nonnull Urn actorUrn) {
    return authorizers.stream()
        .flatMap(authorizer -> authorizer.getActorPolicies(actorUrn).stream())
        .collect(Collectors.toSet());
  }

  @Override
  public Set<DataHubPolicyInfo> getActorPolicies(
      @Nonnull Urn actorUrn, @Nullable Collection<Urn> preloadedGroups) {
    return authorizers.stream()
        .flatMap(authorizer -> authorizer.getActorPolicies(actorUrn, preloadedGroups).stream())
        .collect(Collectors.toSet());
  }

  @Override
  public Set<DataHubPolicyInfo> getActorPolicies(
      @Nonnull Urn actorUrn,
      @Nullable Collection<Urn> preloadedGroups,
      @Nullable Set<Urn> preloadedDirectRoles) {
    return authorizers.stream()
        .flatMap(
            authorizer ->
                authorizer
                    .getActorPolicies(actorUrn, preloadedGroups, preloadedDirectRoles)
                    .stream())
        .collect(Collectors.toSet());
  }

  @Override
  public Optional<SessionActorIdentity> resolveSessionActorIdentity(@Nonnull Urn actorUrn) {
    return authorizers.stream()
        .map(authorizer -> authorizer.resolveSessionActorIdentity(actorUrn))
        .filter(Optional::isPresent)
        .map(Optional::get)
        .findFirst();
  }

  @Override
  public Optional<SessionActorIdentity> resolveSessionActorIdentity(
      @Nonnull Urn actorUrn, @Nonnull OperationContext opContext) {
    return authorizers.stream()
        .filter(authorizer -> authorizer instanceof OperationContextAuthorizer)
        .map(
            authorizer ->
                ((OperationContextAuthorizer) authorizer)
                    .resolveSessionActorIdentity(actorUrn, opContext))
        .filter(Optional::isPresent)
        .map(Optional::get)
        .findFirst();
  }

  @Override
  public Set<DataHubPolicyInfo> getActorPolicies(
      @Nonnull Urn actorUrn,
      @Nullable SessionActorIdentity sessionActorIdentity,
      @Nullable Collection<Urn> preloadedGroups,
      @Nullable Set<Urn> preloadedDirectRoles,
      @Nonnull OperationContext opContext) {
    return authorizers.stream()
        .filter(authorizer -> authorizer instanceof OperationContextAuthorizer)
        .flatMap(
            authorizer ->
                ((OperationContextAuthorizer) authorizer)
                        .getActorPolicies(
                            actorUrn,
                            sessionActorIdentity,
                            preloadedGroups,
                            preloadedDirectRoles,
                            opContext)
                        .stream())
        .collect(Collectors.toSet());
  }

  @Override
  public Collection<Urn> getActorGroups(@Nonnull Urn actorUrn) {
    return authorizers.stream()
        .flatMap(authorizer -> authorizer.getActorGroups(actorUrn).stream())
        .collect(Collectors.toList());
  }

  public Collection<Urn> getActorGroups(
      @Nonnull Urn actorUrn, @Nonnull OperationContext opContext) {
    return authorizers.stream()
        .flatMap(
            authorizer -> {
              if (authorizer instanceof DataHubAuthorizer dataHubAuthorizer) {
                return dataHubAuthorizer.getActorGroups(actorUrn, opContext).stream();
              }
              return authorizer.getActorGroups(actorUrn).stream();
            })
        .collect(Collectors.toList());
  }

  @Override
  public Collection<Urn> getActorPeers(@Nonnull Urn actorUrn) {
    return authorizers.stream()
        .flatMap(authorizer -> authorizer.getActorPeers(actorUrn).stream())
        .distinct()
        .collect(Collectors.toList());
  }
}

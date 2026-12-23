package io.datahubproject.metadata.context;

import static com.linkedin.metadata.Constants.CORP_USER_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.CORP_USER_STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.CORP_USER_STATUS_SUSPENDED;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;

import com.datahub.authentication.Authentication;
import com.google.common.hash.Hashing;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.identity.CorpUserStatus;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.policy.DataHubPolicyInfo;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;

@Builder
@Getter
@EqualsAndHashCode
public class ActorContext implements ContextInterface {

  public static ActorContext asSystem(
      Authentication systemAuthentication, boolean enforceExistenceEnabled) {
    return ActorContext.builder()
        .systemAuth(true)
        .authentication(systemAuthentication)
        .enforceExistenceEnabled(enforceExistenceEnabled)
        .build();
  }

  public static ActorContext asSessionRestricted(
      Authentication authentication,
      Set<DataHubPolicyInfo> dataHubPolicySet,
      Collection<Urn> groupMembership,
      Set<Urn> directRoleMembership,
      boolean enforceExistenceEnabled) {
    return ActorContext.builder()
        .systemAuth(false)
        .authentication(authentication)
        .policyInfoSet(dataHubPolicySet)
        .actorPoliciesByPrivilege(indexPoliciesByPrivilege(dataHubPolicySet))
        .groupMembership(groupMembership)
        .directRoleMembership(directRoleMembership)
        .enforceExistenceEnabled(enforceExistenceEnabled)
        .build();
  }

  /**
   * True when the session authentication is the same actor as the system authentication. Used when
   * constructing a session {@link ActorContext}; distinct from {@link
   * OperationContext#isSystemAuth()} which also requires allow-system-authentication config.
   *
   * @param systemAuthentication system authentication when available, otherwise {@code null}
   */
  public static boolean isSystemSession(
      @Nonnull final Authentication sessionAuthentication,
      @Nullable final Authentication systemAuthentication) {
    return systemAuthentication != null
        && systemAuthentication.getActor().equals(sessionAuthentication.getActor());
  }

  private final Authentication authentication;
  private final boolean enforceExistenceEnabled;

  @EqualsAndHashCode.Exclude @Builder.Default
  private final Set<DataHubPolicyInfo> policyInfoSet = Collections.emptySet();

  /**
   * Derived once per session from {@link #policyInfoSet} so authorize() can look up candidates for
   * a privilege in O(1) without scanning the full actor-applicable set on every check.
   */
  @EqualsAndHashCode.Exclude @Builder.Default
  private final Map<String, List<RecordTemplate>> actorPoliciesByPrivilege = Collections.emptyMap();

  @EqualsAndHashCode.Exclude @Builder.Default
  private final Collection<Urn> groupMembership = Collections.emptyList();

  @EqualsAndHashCode.Exclude @Builder.Default
  private final Set<Urn> directRoleMembership = Collections.emptySet();

  /**
   * Memoized result of {@link #inactiveReason}; {@code null} until computed, empty when the actor
   * is active.
   */
  @EqualsAndHashCode.Exclude
  @Getter(AccessLevel.NONE)
  private volatile Optional<InactiveReason> inactiveReasonCache;

  /** Why an actor is not active. */
  public enum InactiveReason {
    /** No corp user key aspect: never provisioned, purged, or not yet visible to this read. */
    NOT_FOUND,
    REMOVED,
    SUSPENDED
  }

  @EqualsAndHashCode.Exclude private final boolean systemAuth;

  /** {@link #getCacheKeyComponent()} of every system-auth session. */
  static final String SYSTEM_CACHE_KEY = "system";

  /** The memoized cache key component. Initialized and final, so the builder cannot set it. */
  @EqualsAndHashCode.Exclude
  @Getter(AccessLevel.NONE)
  private final AtomicReference<String> cacheKeyToken = new AtomicReference<>();

  public Urn getActorUrn() {
    return UrnUtils.getUrn(authentication.getActor().toUrnStr());
  }

  /**
   * Groups actor-applicable policies by privilege, cheapest to evaluate first (see {@link
   * PolicyEvaluationOrder}). Uses the same {@link DataHubPolicyInfo} references as the policy
   * cache.
   */
  @Nonnull
  public static Map<String, List<RecordTemplate>> indexPoliciesByPrivilege(
      @Nullable final Set<DataHubPolicyInfo> policyInfoSet) {
    if (policyInfoSet == null || policyInfoSet.isEmpty()) {
      return Collections.emptyMap();
    }
    final Map<String, List<DataHubPolicyInfo>> grouped = new HashMap<>();
    for (final DataHubPolicyInfo policy : policyInfoSet) {
      if (policy.getPrivileges() == null) {
        continue;
      }
      for (final String privilege : policy.getPrivileges()) {
        grouped.computeIfAbsent(privilege, ignored -> new ArrayList<>()).add(policy);
      }
    }
    final Map<String, List<RecordTemplate>> byPrivilege = new HashMap<>();
    grouped.forEach(
        (privilege, policies) -> {
          policies.sort(PolicyEvaluationOrder.CHEAPEST_FIRST);
          byPrivilege.put(privilege, List.copyOf(policies));
        });
    return new HashCachingMap<>(Collections.unmodifiableMap(byPrivilege));
  }

  /**
   * Actor is considered active if a corp user key is present when enforcement is on and the user is
   * not soft-deleted or suspended.
   *
   * @param aspectRetriever aspect retriever - ideally the SystemEntityClient backed one for caching
   * @return active status
   */
  public boolean isActive(
      OperationContext context, com.linkedin.metadata.aspect.AspectRetriever aspectRetriever) {
    return inactiveReason(context, aspectRetriever).isEmpty();
  }

  /**
   * Why the actor is not active, or empty when it is. The result is memoized per context, so a
   * caller that wants to re-read (for example from the primary store) needs a new context.
   *
   * @param aspectRetriever aspect retriever - ideally the SystemEntityClient backed one for caching
   */
  @Nonnull
  public Optional<InactiveReason> inactiveReason(
      OperationContext context, com.linkedin.metadata.aspect.AspectRetriever aspectRetriever) {
    // system cannot be disabled
    if (SYSTEM_ACTOR.equals(authentication.getActor().toUrnStr())) {
      return Optional.empty();
    }

    final Optional<InactiveReason> cached = inactiveReasonCache;
    if (cached != null) {
      return cached;
    }

    Urn selfUrn = UrnUtils.getUrn(authentication.getActor().toUrnStr());
    Map<Urn, Map<String, Aspect>> urnAspectMap =
        aspectRetriever.getLatestAspectObjects(
            context,
            Set.of(selfUrn),
            Set.of(STATUS_ASPECT_NAME, CORP_USER_STATUS_ASPECT_NAME, CORP_USER_KEY_ASPECT_NAME));

    Map<String, Aspect> aspectMap = urnAspectMap.getOrDefault(selfUrn, Map.of());

    final Optional<InactiveReason> reason;
    if (enforceExistenceEnabled && !aspectMap.containsKey(CORP_USER_KEY_ASPECT_NAME)) {
      // No corp user key aspect (never provisioned, purged, or inconsistent); not inferrable.
      reason = Optional.of(InactiveReason.NOT_FOUND);
    } else {
      Status status =
          Optional.ofNullable(aspectMap.get(STATUS_ASPECT_NAME))
              .map(a -> new Status(a.data()))
              .orElse(new Status().setRemoved(false));
      CorpUserStatus corpUserStatus =
          Optional.ofNullable(aspectMap.get(CORP_USER_STATUS_ASPECT_NAME))
              .map(a -> new CorpUserStatus(a.data()))
              .orElse(new CorpUserStatus().setStatus(""));
      if (status.isRemoved()) {
        reason = Optional.of(InactiveReason.REMOVED);
      } else if (CORP_USER_STATUS_SUSPENDED.equals(corpUserStatus.getStatus())) {
        reason = Optional.of(InactiveReason.SUSPENDED);
      } else {
        reason = Optional.empty();
      }
    }
    inactiveReasonCache = reason;
    return reason;
  }

  /**
   * Which results this actor may see, for cache keys. Every system-auth session shares one token:
   * they all have the same unrestricted access, which no user session has. A user's token is its
   * set of active policies, so users with the same policies share results; a policy that grants by
   * resource ownership also names the actor, since what it grants depends on what the actor owns.
   * Group membership does not enter: the policies a group grants are already in the set.
   *
   * <p>Relies on the stable string form of a policy record. Memoized, since the policy set does not
   * change for the life of this context.
   */
  @Override
  public Optional<String> getCacheKeyComponent() {
    String token = cacheKeyToken.get();
    if (token == null) {
      // A user's policies can be long, so the token is their digest
      token =
          systemAuth
              ? SYSTEM_CACHE_KEY
              : "user:" + Hashing.sha256().hashString(userCacheKey(), StandardCharsets.UTF_8);
      cacheKeyToken.compareAndSet(null, token);
    }
    return Optional.of(token);
  }

  @Nonnull
  private String userCacheKey() {
    List<String> policies = new ArrayList<>();
    for (DataHubPolicyInfo policy : policyInfoSet) {
      if (!PoliciesConfig.ACTIVE_POLICY_STATE.equals(policy.getState())) {
        continue;
      }
      boolean byOwnership =
          policy.getActors().hasResourceOwners() || policy.getActors().hasResourceOwnersTypes();
      policies.add(
          byOwnership
              ? "owner:" + authentication.getActor().toUrnStr() + ":" + policy
              : "policy:" + policy);
    }
    Collections.sort(policies);
    return String.join("\n", policies);
  }
}

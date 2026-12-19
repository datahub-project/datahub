package io.datahubproject.openapi.platforminstance;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizerChain;
import com.datahub.authorization.PolicyEngine;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.authorization.ApiGroup;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import io.datahubproject.metadata.context.ActorContext;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/** Which platform instance claims a caller may read, and whether that is all of them. */
public final class ConnectionReadAccess {

  /** The claims the caller may read, and whether the caller may read every claim. */
  public record Readable(List<Claim> claims, boolean complete) {}

  private ConnectionReadAccess() {}

  /**
   * The claims the caller may read, each checked on its own connection URN, so a policy scoped to
   * some connections, or excluding some, applies per claim. Returns {@code claims} itself when
   * every claim is readable. The claims are read from the cache as the system, so this is the only
   * check.
   *
   * <p>A claim the caller may not read is left out rather than failing the request: a type-level
   * check cannot tell a caller with no access from one whose policy names other connections, so it
   * would answer 403 to the second.
   *
   * <p>{@code complete} comes from the caller's policies alone, never from which claims exist, so
   * neither it nor the ETag tells a caller anything about claims it may not read. It is true only
   * when a policy grants READ on every connection (see {@link #mayReadEveryConnection}); a caller
   * whose READ names, excludes or filters connections always gets {@code false}. Such a caller also
   * needs no per-claim check.
   *
   * <p>The system actor holds no policies. When the default authorizer is in the chain it allows
   * the system actor, and the chain allows what any authorizer allows, so no claim needs a check.
   * When it is disabled, the remaining authorizers decide claim by claim and the system actor gets
   * {@code false} like any other caller: a complete flag set when every claim was readable would
   * tell an empty answer apart from one whose matching claims were all denied.
   */
  @Nonnull
  public static Readable readable(
      @Nonnull OperationContext opContext,
      @Nonnull AuthorizerChain authorizationChain,
      @Nonnull List<Claim> claims) {
    ActorContext actor = opContext.getSessionActorContext();
    if (mayReadEveryConnection(actor)
        || (actor.isSystemAuth() && authorizationChain.isDefaultAuthorizerEnabled())) {
      return new Readable(claims, true);
    }
    Predicate<Urn> canRead =
        urn ->
            EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
                opContext, ApiOperation.READ, List.of(urn));
    List<Claim> readable = claims.stream().filter(c -> canRead.test(c.getUrn())).toList();
    return new Readable(readable.size() == claims.size() ? claims : readable, false);
  }

  /**
   * Whether the actor's policies grant READ on every connection: one group of the READ privileges
   * is granted entirely by policies that cover every connection (see {@link
   * PolicyEngine#grantsEveryEntityOfType}). The policies are the ones the session already resolved,
   * so they are not looked up again.
   */
  @VisibleForTesting
  static boolean mayReadEveryConnection(@Nonnull ActorContext actor) {
    if (!AuthUtil.isRestApiAuthorizationEnabled()) {
      return true;
    }
    Set<String> granted =
        actor.getPolicyInfoSet().stream()
            .filter(
                policy ->
                    PolicyEngine.grantsEveryEntityOfType(
                        policy, DATA_PLATFORM_CONNECTION_ENTITY_NAME))
            .flatMap(policy -> policy.getPrivileges().stream())
            .collect(Collectors.toSet());
    return AuthUtil.lookupAPIPrivilege(
            ApiGroup.ENTITY, ApiOperation.READ, DATA_PLATFORM_CONNECTION_ENTITY_NAME)
        .stream()
        .anyMatch(group -> group.stream().allMatch(p -> granted.contains(p.getType())));
  }
}

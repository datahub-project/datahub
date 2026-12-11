package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import java.util.Collection;
import java.util.Objects;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Enforces the two invariants of a connection claim ({@code dataPlatformConnectionInfo}).
 *
 * <ul>
 *   <li>The entity id is the hash of the claim's own platform and namespace, so a claim can only be
 *       stored under the key it describes. Without this, one entity could hold a claim for another
 *       connection and consumers hashing their namespace would never find it.
 *   <li>A claim for a different instance replaces the stored one only when it has higher precedence
 *       (manual over connector over legacy-map import), or when the stored claim is a retired alias
 *       being taken over by an active claim, or when it comes from the only pipelines that present
 *       the stored claim (a recipe whose platform instance changed). Two connectors of equal
 *       precedence that disagree are rejected, so the first claim keeps resolving and the losing
 *       run reports it. A different env is a change of what the claim says, under the same rule;
 *       clearing the env is not, since recipes that disagree on it leave it unset.
 *   <li>A write that keeps the instance never lowers the claim's precedence, so a connector
 *       confirming a manual claim cannot turn it into one connectors may move.
 *   <li>An alias ({@code aliasOf}) is a manual claim, stores no instance of its own, and names a
 *       stored claim of the same platform that is not itself an alias. Its instance is read from
 *       that claim, so a chain or a dangling pointer is refused when it is written.
 * </ul>
 */
@Setter
@Getter
@Slf4j
@Accessors(chain = true)
public class DataPlatformConnectionClaimValidator extends AspectPayloadValidator {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return changeMCPs.stream()
        .map(item -> validateItem(item, operationContext, retrieverContext))
        .filter(Objects::nonNull);
  }

  @Nullable
  private AspectValidationException validateItem(
      @Nonnull ChangeMCP item,
      @Nonnull OperationFingerprint operationContext,
      @Nonnull RetrieverContext retrieverContext) {
    DataPlatformConnectionInfo proposed = item.getAspect(DataPlatformConnectionInfo.class);
    if (proposed == null) {
      return null;
    }

    String expectedId =
        ConnectionKeys.connectionId(
            proposed.getPlatform().getId(), proposed.getConnectionNamespace());
    String actualId = item.getUrn().getId();
    if (!expectedId.equals(actualId)) {
      return AspectValidationException.forItem(
          item,
          String.format(
              "Connection id %s does not match the claim's platform and namespace (expected %s)",
              actualId, expectedId));
    }

    if (proposed.hasInstance() && !isInstanceOfPlatform(proposed)) {
      // The registry reads the instance id out of this URN; any other shape would make it
      // unreadable for every client.
      return AspectValidationException.forItem(
          item,
          String.format(
              "The claim's instance must be a dataPlatformInstance URN on the claim's platform,"
                  + " urn:li:dataPlatformInstance:(%s,<instance>)",
              proposed.getPlatform()));
    }

    if (proposed.hasAliasOf()) {
      String aliasError = aliasError(item.getUrn(), proposed, operationContext, retrieverContext);
      if (aliasError != null) {
        return AspectValidationException.forItem(item, aliasError);
      }
    }

    if (item.getPreviousRecordTemplate() == null) {
      return null;
    }
    DataPlatformConnectionInfo previous = item.getPreviousAspect(DataPlatformConnectionInfo.class);
    if (previous == null) {
      return null;
    }
    // An alias stores no instance, so a connector claiming its address with no instance
    // would look unchanged while dropping the pointer. Only a manual claim replaces an alias.
    if (previous.hasAliasOf()
        && !Objects.equals(previous.getAliasOf(), proposed.getAliasOf())
        && proposed.getOrigin() != DataPlatformConnectionClaimOrigin.MANUAL) {
      return AspectValidationException.forItem(
          item,
          String.format(
              "Connection %s is a manual alias of %s; only a manual claim can replace it",
              proposed.getConnectionNamespace(), previous.getAliasOf()));
    }
    String previousEnv = env(previous);
    String proposedEnv = env(proposed);
    if (sameInstance(previous, proposed)
        && (proposedEnv == null || Objects.equals(previousEnv, proposedEnv))) {
      if (precedence(proposed.getOrigin()) < precedence(previous.getOrigin())) {
        return AspectValidationException.forItem(
            item,
            String.format(
                "Connection %s is claimed by %s; a %s write cannot lower its precedence",
                proposed.getConnectionNamespace(), previous.getOrigin(), proposed.getOrigin()));
      }
      return null;
    }

    if (precedence(proposed.getOrigin()) > precedence(previous.getOrigin())) {
      return null;
    }
    // A retired claim may be taken over, but not by a lower-precedence origin: clients never retire
    // a manual claim, and the server must not rely on that.
    if (previous.getState() == DataPlatformConnectionClaimState.RETIRED
        && proposed.getState() == DataPlatformConnectionClaimState.ACTIVE
        && precedence(proposed.getOrigin()) >= precedence(previous.getOrigin())) {
      return null;
    }
    if (precedence(proposed.getOrigin()) == precedence(previous.getOrigin())
        && onlyClaimantsMoveTheClaim(previous, proposed)) {
      return null;
    }
    return AspectValidationException.forItem(
        item,
        String.format(
            "Connection %s is already claimed for %s (env %s) by %s; a %s claim for %s (env %s)"
                + " cannot replace it",
            proposed.getConnectionNamespace(),
            describeInstance(previous),
            previousEnv,
            previous.getOrigin(),
            proposed.getOrigin(),
            describeInstance(proposed),
            proposedEnv));
  }

  /** The stored env: the typed getter reads every custom env as the same {@code $UNKNOWN}. */
  @Nullable
  private static String env(DataPlatformConnectionInfo info) {
    return FabricTypeNames.get(info, "env");
  }

  /**
   * Whether every pipeline presenting the stored claim also presents the proposed one. That is a
   * recipe whose platform instance changed, not two recipes that disagree: nobody else relies on
   * the stored instance, so the recipe may move its own claim. A claim no pipeline is listed on is
   * never moved this way.
   */
  private static boolean onlyClaimantsMoveTheClaim(
      @Nonnull DataPlatformConnectionInfo previous, @Nonnull DataPlatformConnectionInfo proposed) {
    return previous.hasClaimedBy()
        && !previous.getClaimedBy().isEmpty()
        && proposed.hasClaimedBy()
        && proposed.getClaimedBy().containsAll(previous.getClaimedBy());
  }

  private static boolean isInstanceOfPlatform(@Nonnull DataPlatformConnectionInfo info) {
    Urn instance = info.getInstance();
    return "dataPlatformInstance".equals(instance.getEntityType())
        && instance.getEntityKey().getParts().size() == 2
        && info.getPlatform().toString().equals(instance.getEntityKey().get(0))
        && !instance.getEntityKey().get(1).isEmpty();
  }

  @Nullable
  private static String aliasError(
      @Nonnull Urn urn,
      @Nonnull DataPlatformConnectionInfo alias,
      @Nonnull OperationFingerprint operationContext,
      @Nonnull RetrieverContext retrieverContext) {
    if (alias.getOrigin() != DataPlatformConnectionClaimOrigin.MANUAL) {
      return "Only a manual claim can be an alias";
    }
    if (alias.hasInstance()) {
      return "An alias takes its instance from the connection it names, so it stores none";
    }
    Urn target = alias.getAliasOf();
    if (target.equals(urn)) {
      return "A connection cannot be an alias of itself";
    }
    Aspect stored =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(
                operationContext, target, DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME);
    if (stored == null) {
      return String.format("Alias target %s is not a claimed connection", target);
    }
    DataPlatformConnectionInfo targetInfo = new DataPlatformConnectionInfo(stored.data());
    if (!targetInfo.getPlatform().equals(alias.getPlatform())) {
      return String.format(
          "Alias target %s is a %s connection, not %s",
          target, targetInfo.getPlatform().getId(), alias.getPlatform().getId());
    }
    if (targetInfo.hasAliasOf()) {
      return String.format(
          "Alias target %s is itself an alias of %s; name that connection instead",
          target, targetInfo.getAliasOf());
    }
    return null;
  }

  private static boolean sameInstance(
      @Nonnull DataPlatformConnectionInfo a, @Nonnull DataPlatformConnectionInfo b) {
    return Objects.equals(a.getInstance(), b.getInstance());
  }

  private static String describeInstance(@Nonnull DataPlatformConnectionInfo info) {
    if (info.hasAliasOf()) {
      return "an alias of " + info.getAliasOf();
    }
    Urn instance = info.getInstance();
    return instance == null ? "no instance" : instance.toString();
  }

  // Mirrored by _PRECEDENCE in the Python claims module; both are checked against the
  // claimPrecedence block of namespace_test_vectors.json.
  static int precedence(@Nonnull DataPlatformConnectionClaimOrigin origin) {
    switch (origin) {
      case MANUAL:
        return 3;
      case CONNECTOR:
      case FINGERPRINT_MATCH:
        return 2;
      case LEGACY_MAP_IMPORT:
        return 1;
      default:
        // An origin this server does not know yet can never displace a known claim.
        return 0;
    }
  }
}

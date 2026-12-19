package com.linkedin.metadata.aspect.validation;

import com.datahub.context.OperationFingerprint;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionConflict;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Enforces the rules of a connection claim ({@code dataPlatformConnectionInfo}) that the server can
 * check without knowing which pipeline writes.
 *
 * <ul>
 *   <li>The entity id is the hash of the claim's own platform and namespace, so a claim can only be
 *       stored under the key it describes. Without this, one entity could hold a claim for another
 *       connection and consumers hashing their namespace would never find it.
 *   <li>A claim for a different instance replaces the stored one only when it has higher precedence
 *       (manual over connector over legacy-map import), or when the stored claim is a retired alias
 *       being taken over by an active claim, or when the stored claim's only claimant moves it (a
 *       recipe whose platform instance changed). A connector of equal precedence that disagrees
 *       does not replace the claim: it lists itself under {@code conflicts}, which keeps the
 *       instance and so passes here. A different env is a change of what the claim says, under the
 *       same rule; clearing the env is not, since recipes that disagree on it leave it unset.
 *   <li>A write that keeps the instance never lowers the claim's precedence, so a connector
 *       confirming a manual claim cannot turn it into one connectors may move. The one exception
 *       hands a manual claim back to its recipes: a write marked so that only changes the origin.
 *   <li>A claim is established only as the Python claims module's settle_claim decides, so no
 *       writer can make a disputed claim resolve. Both are checked against the establishedRule
 *       block of namespace_test_vectors.json. Storing false is always allowed.
 * </ul>
 */
@Setter
@Getter
@Slf4j
@Accessors(chain = true)
public class DataPlatformConnectionClaimValidator extends AspectPayloadValidator {

  /** The system metadata property that marks a write handing a manual claim back. */
  public static final String HAND_BACK_PROPERTY = "platformInstanceClaimHandBack";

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
    return changeMCPs.stream().map(this::validateItem).filter(Objects::nonNull);
  }

  @Nullable
  private AspectValidationException validateItem(@Nonnull ChangeMCP item) {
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

    if (proposed.hasInstance() && !isInstanceOfPlatform(proposed, proposed.getInstance())) {
      // The registry reads the instance id out of this URN; any other shape would make it
      // unreadable for every client.
      return AspectValidationException.forItem(
          item,
          String.format(
              "The claim's instance must be a dataPlatformInstance URN on the claim's platform,"
                  + " urn:li:dataPlatformInstance:(%s,<instance>)",
              proposed.getPlatform()));
    }

    if (proposed.hasConflicts()
        && proposed.getConflicts().stream()
            .anyMatch(c -> c.hasInstance() && !isInstanceOfPlatform(proposed, c.getInstance()))) {
      return AspectValidationException.forItem(
          item,
          String.format(
              "A conflict's instance must be a dataPlatformInstance URN on the claim's platform,"
                  + " urn:li:dataPlatformInstance:(%s,<instance>)",
              proposed.getPlatform()));
    }

    DataPlatformConnectionInfo previous =
        item.getPreviousRecordTemplate() == null
            ? null
            : item.getPreviousAspect(DataPlatformConnectionInfo.class);
    if (Boolean.TRUE.equals(proposed.isEstablished()) && !mayBeEstablished(previous, proposed)) {
      return AspectValidationException.forItem(
          item,
          String.format(
              "Connection %s cannot be established: a pipeline disagrees with its instance and"
                  + " the claim did not resolve before",
              proposed.getConnectionNamespace()));
    }
    if (previous == null) {
      return null;
    }
    String previousEnv = env(previous);
    String proposedEnv = env(proposed);
    if (sameInstance(previous, proposed)
        && (proposedEnv == null || Objects.equals(previousEnv, proposedEnv))) {
      if (precedence(proposed.getOrigin()) < precedence(previous.getOrigin())
          && !(isMarkedHandBack(item) && isHandBack(previous, proposed))) {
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
   * Whether the stored claim's only claimant presents the proposed one. That is a recipe whose
   * platform instance changed, not two recipes that disagree: nobody else relies on the stored
   * instance, so the recipe may move its own claim. A claim held by several pipelines, or by none,
   * is never moved this way: listing another recipe's pipeline does not make a writer its only
   * claimant.
   */
  private static boolean onlyClaimantsMoveTheClaim(
      @Nonnull DataPlatformConnectionInfo previous, @Nonnull DataPlatformConnectionInfo proposed) {
    return previous.getClaimedBy().size() == 1
        && proposed.getClaimedBy().contains(previous.getClaimedBy().get(0));
  }

  /**
   * Whether the write says it hands a manual claim back ({@code datahub platform-instance unclaim}
   * does). Without the marker a connector write that only lowers the origin, which is what a client
   * confirming a manual claim with a stale copy would send, stays refused.
   */
  private static boolean isMarkedHandBack(@Nonnull ChangeMCP item) {
    return item.getSystemMetadata() != null
        && item.getSystemMetadata().hasProperties()
        && "true".equals(item.getSystemMetadata().getProperties().get(HAND_BACK_PROPERTY));
  }

  /**
   * Whether this write hands a manual claim back to the recipes on it: a connector claim that says,
   * and lists, exactly what the manual claim did. Its fingerprints become the ones its holders
   * read, and established is checked like any other write's.
   */
  private static boolean isHandBack(
      @Nonnull DataPlatformConnectionInfo previous, @Nonnull DataPlatformConnectionInfo proposed) {
    return previous.getOrigin() == DataPlatformConnectionClaimOrigin.MANUAL
        && proposed.getOrigin() == DataPlatformConnectionClaimOrigin.CONNECTOR
        && proposed.getState() == previous.getState()
        && Objects.equals(env(previous), env(proposed))
        && previous.getClaimedBy().equals(proposed.getClaimedBy())
        && previous.getConflicts().equals(proposed.getConflicts())
        && previous.getHolders().equals(proposed.getHolders());
  }

  /**
   * The rule of settle_claim in the Python claims module: a claim no pipeline disagrees with is
   * established; one that was established stays so while a pipeline that held it still does; and
   * none is while a pipeline that disagrees read a server the claimants did not.
   */
  @VisibleForTesting
  static boolean mayBeEstablished(
      @Nullable DataPlatformConnectionInfo previous, @Nonnull DataPlatformConnectionInfo proposed) {
    Urn instance = proposed.getInstance();
    List<DataPlatformConnectionConflict> disagreeing =
        proposed.getConflicts().stream()
            .filter(c -> !Objects.equals(c.getInstance(), instance))
            .toList();
    Set<String> claimants = new HashSet<>(proposed.getClaimedBy());
    Set<String> identity =
        proposed.getHolders().stream()
            .filter(h -> claimants.contains(h.getPipeline()))
            .flatMap(h -> h.getFingerprints().stream())
            .collect(Collectors.toSet());
    if (!identity.isEmpty()
        && disagreeing.stream()
            .anyMatch(
                c ->
                    !c.getFingerprints().isEmpty()
                        && Collections.disjoint(c.getFingerprints(), identity))) {
      return false;
    }
    if (disagreeing.isEmpty()) {
      return true;
    }
    boolean continuing =
        previous != null
            && (Objects.equals(previous.getInstance(), instance)
                || (previous.getState() == DataPlatformConnectionClaimState.ACTIVE
                    && !Collections.disjoint(previous.getClaimedBy(), claimants)));
    return continuing && Boolean.TRUE.equals(previous.isEstablished());
  }

  private static boolean isInstanceOfPlatform(
      @Nonnull DataPlatformConnectionInfo info, @Nonnull Urn instance) {
    return "dataPlatformInstance".equals(instance.getEntityType())
        && instance.getEntityKey().getParts().size() == 2
        && info.getPlatform().toString().equals(instance.getEntityKey().get(0))
        && !instance.getEntityKey().get(1).isEmpty();
  }

  private static boolean sameInstance(
      @Nonnull DataPlatformConnectionInfo a, @Nonnull DataPlatformConnectionInfo b) {
    return Objects.equals(a.getInstance(), b.getInstance());
  }

  private static String describeInstance(@Nonnull DataPlatformConnectionInfo info) {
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

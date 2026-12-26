package com.linkedin.metadata.aspect.validation;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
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
 * Keeps connection claims ({@code dataPlatformConnectionInfo}) written only by the server.
 *
 * <ul>
 *   <li>Only the system writes a claim. Clients report what a run observed to {@code POST
 *       /openapi/v3/platform-instances/runs}, and the claim service decides and writes the claim as
 *       the system, so every rule of a claim (who may move it, when it is established, manual
 *       precedence) holds by construction instead of being re-checked here.
 *   <li>The entity id is the hash of the claim's own platform and namespace, so a claim can only be
 *       stored under the key it describes. Consumers hashing their namespace would never find one
 *       stored elsewhere.
 *   <li>The claim's and each participant's instance is a {@code dataPlatformInstance} URN on the
 *       claim's platform, the only shape the registry can read.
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
    // Checked here as well as before commit: an async write is validated here with the caller's
    // identity and then committed by the consumer as the system. A patch carries no aspect yet,
    // so the check does not depend on one.
    if (operationContext != null && operationContext.isSystemAuth()) {
      return Stream.empty();
    }
    return mcpItems.stream().map(DataPlatformConnectionClaimValidator::notTheServer);
  }

  @Nonnull
  private static AspectValidationException notTheServer(@Nonnull BatchItem item) {
    return AspectValidationException.forAuth(
        item,
        "Platform instance claims are written by the server. Report the run to"
            + " /openapi/v3/platform-instances/runs, or use the claim endpoints.");
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return changeMCPs.stream()
        .map(item -> validateItem(operationContext, item))
        .filter(Objects::nonNull);
  }

  @Nullable
  private AspectValidationException validateItem(
      @Nullable OperationFingerprint writer, @Nonnull ChangeMCP item) {
    DataPlatformConnectionInfo proposed = item.getAspect(DataPlatformConnectionInfo.class);
    if (proposed == null) {
      return null;
    }
    if (writer == null || !writer.isSystemAuth()) {
      return notTheServer(item);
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

    // The registry reads the instance id out of these URNs; any other shape would make the claim
    // unreadable for every client.
    if (proposed.hasInstance() && !isInstanceOfPlatform(proposed, proposed.getInstance())) {
      return AspectValidationException.forItem(
          item,
          String.format(
              "The claim's instance must be a dataPlatformInstance URN on the claim's platform,"
                  + " urn:li:dataPlatformInstance:(%s,<instance>)",
              proposed.getPlatform()));
    }
    if (proposed.getParticipants().stream()
        .anyMatch(p -> p.hasInstance() && !isInstanceOfPlatform(proposed, p.getInstance()))) {
      return AspectValidationException.forItem(
          item,
          String.format(
              "A participant's instance must be a dataPlatformInstance URN on the claim's platform,"
                  + " urn:li:dataPlatformInstance:(%s,<instance>)",
              proposed.getPlatform()));
    }
    return null;
  }

  private static boolean isInstanceOfPlatform(
      @Nonnull DataPlatformConnectionInfo info, @Nonnull Urn instance) {
    return "dataPlatformInstance".equals(instance.getEntityType())
        && instance.getEntityKey().getParts().size() == 2
        && info.getPlatform().toString().equals(instance.getEntityKey().get(0))
        && !instance.getEntityKey().get(1).isEmpty();
  }
}

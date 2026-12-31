package com.linkedin.metadata.ingestion.validation;

import static com.linkedin.metadata.Constants.EXECUTION_REQUEST_INPUT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.execution.ExecutionRequestInput;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.PoliciesConfig;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

@Setter
@Getter
@Slf4j
@Accessors(chain = true)
public class ExecuteIngestionAuthValidator extends AspectPayloadValidator {
  private static final Set<String> RECIPE_TASK_NAMES =
      Set.of("RUN_INGEST", "TEST_CONNECTION", "PROBE_SOURCE");

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspectsWithAuth(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext,
      @Nullable AuthorizationSession session) {

    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();

    if (session == null) {
      log.warn("Authentication details not found, ignoring...");
      return Stream.empty();
    }

    for (BatchItem item : mcpItems) {
      if (ChangeType.PATCH.equals(item.getChangeType())) {
        // This aspect must be written whole.
        if (!operationContext.isSystemAuth()) {
          exceptions.addException(
              item,
              "PATCH is not supported for "
                  + EXECUTION_REQUEST_INPUT_ASPECT_NAME
                  + "; write the full aspect");
        }
        continue;
      }
      authorizeInput(session, item, item.getAspect(ExecutionRequestInput.class), exceptions);
    }

    return exceptions.streamAllExceptions();
  }

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  /** Repeats the authorization check on the complete aspect about to be written. */
  @Override
  protected Stream<AspectValidationException> validatePreCommitAspectsWithAuth(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext,
      @Nullable AuthorizationSession session) {
    if (session == null) {
      return Stream.empty();
    }

    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (ChangeMCP item : changeMCPs) {
      authorizeInput(session, item, item.getAspect(ExecutionRequestInput.class), exceptions);
    }
    return exceptions.streamAllExceptions();
  }

  private static void authorizeInput(
      @Nonnull AuthorizationSession session,
      @Nonnull BatchItem item,
      @Nullable ExecutionRequestInput executionRequestInput,
      @Nonnull ValidationExceptionCollection exceptions) {
    // source is required by the PDL; hasSource only keeps an auth validator from throwing on a
    // record that was not validated.
    final Urn ingestionSourceUrn =
        executionRequestInput != null && executionRequestInput.hasSource()
            ? executionRequestInput.getSource().getIngestionSource()
            : null;

    if (ingestionSourceUrn != null) {
      if (!INGESTION_SOURCE_ENTITY_NAME.equals(ingestionSourceUrn.getEntityType())) {
        exceptions.addAuthException(item, "Ingestion source must be a dataHubIngestionSource URN");
        return;
      }
      if (!AuthUtil.isAuthorizedEntityUrns(
          session, ApiOperation.EXECUTE, List.of(ingestionSourceUrn))) {
        exceptions.addAuthException(item, "Doesn't have permissions to execute this Ingestion");
      }
      return;
    }

    if (executionRequestInput != null
        && executionRequestInput.hasTask()
        && RECIPE_TASK_NAMES.contains(executionRequestInput.getTask())
        && !AuthUtil.isAuthorized(session, PoliciesConfig.MANAGE_INGESTION_PRIVILEGE)) {
      exceptions.addAuthException(
          item, "Doesn't have permissions to run ingestion without an Ingestion source");
    }
  }
}

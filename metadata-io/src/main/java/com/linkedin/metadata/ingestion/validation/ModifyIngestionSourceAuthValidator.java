package com.linkedin.metadata.ingestion.validation;

import static com.linkedin.metadata.Constants.INGESTION_INFO_ASPECT_NAME;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.ingestion.DataHubIngestionSourceInfo;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.authorization.ApiOperation;
import java.util.Collection;
import java.util.List;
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
public class ModifyIngestionSourceAuthValidator extends AspectPayloadValidator {
  private static final String SCHEDULE_DENIED_MESSAGE =
      "Doesn't have permissions to schedule this Ingestion source";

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
      ChangeType type = item.getChangeType();

      if (ChangeType.PATCH.equals(type)) {
        // This aspect must be written whole.
        if (!operationContext.isSystemAuth()) {
          exceptions.addException(
              item,
              "PATCH is not supported for "
                  + INGESTION_INFO_ASPECT_NAME
                  + "; write the full aspect");
        }
        continue;
      }

      switch (type) {
        case CREATE:
        case CREATE_ENTITY:
          if (!AuthUtil.isAuthorizedEntityUrns(
              session, ApiOperation.CREATE, List.of(item.getUrn()))) {
            exceptions.addAuthException(
                item, "Doesn't have permissions to create this Ingestion source");
            continue;
          }
          break;
        case RESTATE:
        case UPDATE:
        case UPSERT:
          if (!AuthUtil.isAuthorizedEntityUrns(
              session, ApiOperation.UPDATE, List.of(item.getUrn()))) {
            exceptions.addAuthException(
                item, "Doesn't have permissions to edit this Ingestion source");
            continue;
          }
          break;
        case DELETE:
          if (!AuthUtil.isAuthorizedEntityUrns(
              session, ApiOperation.DELETE, List.of(item.getUrn()))) {
            exceptions.addAuthException(
                item, "Doesn't have permissions to delete this Ingestion source");
          }
          continue;
        default:
          throw new RuntimeException("Unsupported change type: " + type);
      }

      // A scheduled source is executed by the scheduler as the system actor, so a user who can only
      // edit it would otherwise get recurring execution. Leaving a schedule on the source (or
      // editing a scheduled source) requires permission to execute it. This is a fast fail;
      // validatePreCommitAspectsWithAuth repeats it on the aspect being written.
      final DataHubIngestionSourceInfo proposed = item.getAspect(DataHubIngestionSourceInfo.class);
      if (proposed != null && proposed.hasSchedule() && !canExecute(session, item.getUrn())) {
        exceptions.addAuthException(item, SCHEDULE_DENIED_MESSAGE);
      }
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

  /** Repeats the schedule check on the complete aspect about to be written. */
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
      if (ChangeType.DELETE.equals(item.getChangeType())) {
        continue;
      }
      DataHubIngestionSourceInfo info = item.getAspect(DataHubIngestionSourceInfo.class);
      if (info != null && info.hasSchedule() && !canExecute(session, item.getUrn())) {
        exceptions.addAuthException(item, SCHEDULE_DENIED_MESSAGE);
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean canExecute(@Nonnull AuthorizationSession session, @Nonnull Urn urn) {
    return AuthUtil.isAuthorizedEntityUrns(session, ApiOperation.EXECUTE, List.of(urn));
  }
}

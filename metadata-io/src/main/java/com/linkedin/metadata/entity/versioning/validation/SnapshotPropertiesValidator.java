package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.SNAPSHOT_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import java.util.Collection;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Only the snapshot service writes {@code snapshotProperties}. The aspect drives the search "latest
 * only" clause, so a write on a live entity would hide it from default search.
 */
@Setter
@Getter
@Accessors(chain = true)
public class SnapshotPropertiesValidator extends AspectPayloadValidator {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return validateWriters(operationContext, mcpItems);
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  /**
   * Rejects every {@code snapshotProperties} write unless the snapshot service marked the operation
   * exempt or it is a system-update rewrite.
   */
  @VisibleForTesting
  static Stream<AspectValidationException> validateWriters(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    if (VersionSnapshotWriters.isExempt(operationFingerprint)) {
      return exceptions.streamAllExceptions();
    }
    for (BatchItem item : mcpItems) {
      if (SNAPSHOT_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())
          && !VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item)) {
        exceptions.addException(
            item, "snapshotProperties is managed by the snapshot service and cannot be written.");
      }
    }
    return exceptions.streamAllExceptions();
  }
}

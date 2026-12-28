package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.VERSION_SNAPSHOT_POLICY_INFO_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.entity.versioning.policy.VersionSnapshotPolicyChecks;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import java.util.Collection;
import java.util.List;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Rejects a {@code versionSnapshotPolicyInfo} that doesn't fit its key (the global policy holds
 * global settings, any other is the entity policy of the type it is keyed by) or the entity
 * registry: an unknown type or aspect, a bad {@code urnKeyField}, or writable aspects that define
 * the snapshot. Runs before commit so patches are checked on their merged value.
 */
@Setter
@Getter
@Accessors(chain = true)
public class VersionSnapshotPolicyInfoValidator extends AspectPayloadValidator {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (ChangeMCP item : changeMCPs) {
      if (!VERSION_SNAPSHOT_POLICY_INFO_ASPECT_NAME.equals(item.getAspectName())) {
        continue;
      }
      final VersionSnapshotPolicyInfo info = item.getAspect(VersionSnapshotPolicyInfo.class);
      if (info == null) {
        continue;
      }
      final List<String> errors =
          VersionSnapshotPolicyChecks.check(
              item.getUrn().getId(),
              info,
              retrieverContext.getAspectRetriever().getEntityRegistry());
      if (!errors.isEmpty()) {
        exceptions.addException(
            item, "Invalid version snapshot policy: " + String.join("; ", errors));
      }
    }
    return exceptions.streamAllExceptions();
  }
}

package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.versionset.VersionSetProperties;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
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
public class VersionSetPropertiesValidator extends AspectPayloadValidator {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return validatePropertiesUpserts(
        operationContext,
        mcpItems.stream()
            .filter(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
            .collect(Collectors.toList()),
        retrieverContext);
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @VisibleForTesting
  public static Stream<AspectValidationException> validatePropertiesUpserts(
      OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    final boolean snapshotWriter = VersionSnapshotWriters.isExempt(operationFingerprint);
    for (BatchItem mcpItem : mcpItems) {
      VersionSetProperties versionSetProperties = mcpItem.getAspect(VersionSetProperties.class);
      Optional<Aspect> aspect =
          Optional.ofNullable(
              retrieverContext
                  .getAspectRetriever()
                  .getLatestAspectObject(
                      operationFingerprint, mcpItem.getUrn(), VERSION_SET_PROPERTIES_ASPECT_NAME));
      final VersionSetProperties previous =
          aspect
              .map(a -> RecordUtils.toRecordTemplate(VersionSetProperties.class, a.data()))
              .orElse(null);
      if (!snapshotWriter) {
        serverFieldChange(previous, versionSetProperties)
            .ifPresent(
                field ->
                    exceptions.addException(
                        mcpItem,
                        field
                            + " is managed by the snapshot service and cannot be set or changed;"
                            + " send the stored value or leave the set unchanged."));
      }
      if (aspect.isPresent()) {
        VersionSetProperties previousVersionSetProperties = previous;
        if (!previousVersionSetProperties
            .getVersioningScheme()
            .equals(versionSetProperties.getVersioningScheme())) {
          exceptions.addException(
              mcpItem,
              "Versioning Scheme cannot change. Expected Scheme: "
                  + previousVersionSetProperties.getVersioningScheme()
                  + " Provided Scheme: "
                  + versionSetProperties.getVersioningScheme());
        }
      }
    }
    return exceptions.streamAllExceptions();
  }

  /**
   * The first server-managed field (head, urnKeyField, lastServerLabel) whose proposed value
   * differs from the stored one, absent counting as a value. Server writes go through side effects,
   * which skip proposal validation, or through an exempt snapshot writer.
   */
  @Nonnull
  private static Optional<String> serverFieldChange(
      @Nullable VersionSetProperties stored, @Nonnull VersionSetProperties proposed) {
    if (!Objects.equals(
        stored != null && stored.hasHead() ? stored.getHead() : null,
        proposed.hasHead() ? proposed.getHead() : null)) {
      return Optional.of("head");
    }
    if (!Objects.equals(
        stored != null && stored.hasUrnKeyField() ? stored.getUrnKeyField() : null,
        proposed.hasUrnKeyField() ? proposed.getUrnKeyField() : null)) {
      return Optional.of("urnKeyField");
    }
    if (!Objects.equals(
        stored != null && stored.hasLastServerLabel() ? stored.getLastServerLabel() : null,
        proposed.hasLastServerLabel() ? proposed.getLastServerLabel() : null)) {
      return Optional.of("lastServerLabel");
    }
    return Optional.empty();
  }
}

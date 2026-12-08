package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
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
    return validateLatestProposals(
        operationContext,
        mcpItems.stream()
            .filter(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
            .collect(Collectors.toList()),
        retrieverContext);
  }

  /**
   * Rejects a caller's change of {@code latest} on a set that has a HEAD. Checked on the proposal,
   * not before commit: the versioning side effects move {@code latest} themselves under the
   * caller's context (for example when the latest snapshot is soft-deleted), and their writes only
   * exist from the pre-commit phase on. A patch (including a generic JSON patch) is applied to the
   * stored set first; one that cannot be applied is rejected.
   *
   * @param operationFingerprint the write's context; the snapshot service marks it exempt
   * @param mcpItems proposed versionSetProperties writes
   * @param retrieverContext reads the stored set
   * @return one exception per rejected write
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateLatestProposals(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    if (VersionSnapshotWriters.isExempt(operationFingerprint)) {
      return exceptions.streamAllExceptions();
    }
    for (BatchItem item : mcpItems) {
      final boolean isSystemUpdate =
          VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
      if (!isSystemUpdate
          && movesLatestOfASetWithAHead(operationFingerprint, item, retrieverContext)) {
        exceptions.addException(
            item,
            "latest of a version set with a HEAD is managed by the snapshot service and cannot be"
                + " changed; send the stored value.");
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean movesLatestOfASetWithAHead(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull RetrieverContext retrieverContext) {
    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final Aspect storedAspect =
        aspectRetriever.getLatestAspectObject(
            operationFingerprint, item.getUrn(), VERSION_SET_PROPERTIES_ASPECT_NAME);
    final VersionSetProperties stored =
        storedAspect == null
            ? null
            : RecordUtils.toRecordTemplate(VersionSetProperties.class, storedAspect.data());
    final boolean setHasHead = stored != null && stored.hasHead();
    if (!setHasHead) {
      return false;
    }
    final VersionSetProperties proposed;
    try {
      proposed =
          PatchItemImpl.resolveProposedAspect(
              item, stored, aspectRetriever, VersionSetProperties.class);
    } catch (RuntimeException e) {
      return true;
    }
    final Urn storedLatest = stored.hasLatest() ? stored.getLatest() : null;
    final Urn proposedLatest =
        proposed != null && proposed.hasLatest() ? proposed.getLatest() : null;
    final boolean latestMoved = proposed != null && !Objects.equals(storedLatest, proposedLatest);
    return latestMoved;
  }

  /** Checks run on the merged value, so patches are covered. */
  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return validatePropertiesUpserts(
        operationContext,
        changeMCPs.stream()
            .filter(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
            .collect(Collectors.toList()));
  }

  /**
   * Rejects a change of the versioning scheme, and, outside the snapshot service and system-update
   * rewrites, a change of the server-managed fields.
   *
   * @param operationFingerprint the write's context; the snapshot service marks it exempt
   * @param changeMCPs versionSetProperties writes, with their stored value
   * @return one exception per rejected write
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validatePropertiesUpserts(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<ChangeMCP> changeMCPs) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    final boolean snapshotWriter = VersionSnapshotWriters.isExempt(operationFingerprint);
    for (ChangeMCP item : changeMCPs) {
      final VersionSetProperties proposed = item.getAspect(VersionSetProperties.class);
      if (proposed == null) {
        continue;
      }
      final VersionSetProperties stored = item.getPreviousAspect(VersionSetProperties.class);
      // A system-update rewrite (upgrade or restore) puts the stored server fields back as they
      // were.
      if (!snapshotWriter && !VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item)) {
        serverFieldChange(stored, proposed)
            .ifPresent(
                field ->
                    exceptions.addException(
                        item,
                        field
                            + " is managed by the snapshot service and cannot be set or changed;"
                            + " send the stored value or leave the set unchanged."));
      }
      if (stored != null && !stored.getVersioningScheme().equals(proposed.getVersioningScheme())) {
        exceptions.addException(
            item,
            "Versioning Scheme cannot change. Expected Scheme: "
                + stored.getVersioningScheme()
                + " Provided Scheme: "
                + proposed.getVersioningScheme());
      }
    }
    return exceptions.streamAllExceptions();
  }

  /**
   * The first server-managed field (head, urnKeyField, lastServerLabel) whose proposed value
   * differs from the stored one, absent counting as a value. Only the snapshot service writes them,
   * through an exempt context; other writes that copy the stored set keep them unchanged.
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

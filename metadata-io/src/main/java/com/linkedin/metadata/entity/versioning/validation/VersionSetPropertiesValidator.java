package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.VERSION_SET_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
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
    return Stream.of(
            validateLatestProposals(operationContext, mcpItems, retrieverContext),
            validateSetPropertiesDeletes(operationContext, mcpItems, retrieverContext),
            validateSetDeletes(operationContext, mcpItems, retrieverContext))
        .flatMap(problems -> problems);
  }

  /**
   * Rejects deleting a version set that has a HEAD, unless the version set delete does it. Deleting
   * the key aspect deletes the set alone: its snapshots would stay behind, naming a set that is
   * gone, and HEAD could no longer be told from an ordinary version. A rollback is refused too,
   * since it removes rows without the cascade. Sets without a HEAD stay deletable as before.
   *
   * @param operationFingerprint the write's context; the version set delete marks it exempt
   * @param mcpItems the batch's proposed items; only deletes of a set's key are checked
   * @param retrieverContext reads the stored set
   * @return one exception per rejected delete
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateSetDeletes(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    final boolean isCascade =
        VersionSnapshotWriters.DELETE_VERSION_SET_WRITER.equals(
            VersionSnapshotWriters.exemptWriter(operationFingerprint));
    if (isCascade) {
      return exceptions.streamAllExceptions();
    }
    for (BatchItem item : mcpItems) {
      final boolean isSetDelete = isDeleteOf(VERSION_SET_KEY_ASPECT_NAME, item);
      if (isSetDelete && storedSetHasHead(operationFingerprint, item, retrieverContext)) {
        exceptions.addException(
            item,
            "A version set with a HEAD can't be deleted on its own; use deleteVersionSet, which"
                + " also deletes its snapshots.");
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean isDeleteOf(@Nonnull String aspectName, @Nonnull BatchItem item) {
    return aspectName.equals(item.getAspectName())
        && ChangeType.DELETE.equals(item.getChangeType());
  }

  private static boolean storedSetHasHead(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull RetrieverContext retrieverContext) {
    final VersionSetProperties stored =
        storedSet(operationFingerprint, item.getUrn(), retrieverContext.getAspectRetriever());
    return stored != null && stored.hasHead();
  }

  /**
   * Rejects deleting the versionSetProperties of a set that has a HEAD on its own. HEAD is decided
   * from this aspect, so without it a later delete of HEAD's versionProperties would pass, and the
   * set's snapshots would be left in a key-only set. Such a set is deleted as a whole. The snapshot
   * service and the version set delete (both exempt) and system-update may still remove it ({@link
   * VersionSnapshotWriters#mayUnlinkSnapshotSet}); an ingestion rollback or remediation delete is
   * refused like any other. Sets without a HEAD stay deletable as before.
   *
   * @param operationFingerprint the write's context
   * @param mcpItems the batch's proposed items; only versionSetProperties deletes are checked
   * @param retrieverContext reads the stored set
   * @return one exception per rejected delete
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateSetPropertiesDeletes(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (BatchItem item : mcpItems) {
      if (isRefusedSetDelete(operationFingerprint, item, retrieverContext)) {
        exceptions.addException(
            item,
            "The versionSetProperties of a version set with a HEAD can't be deleted on their own;"
                + " delete the whole version set instead.");
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean isRefusedSetDelete(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull RetrieverContext retrieverContext) {
    final boolean isPropertiesDelete = isDeleteOf(VERSION_SET_PROPERTIES_ASPECT_NAME, item);
    final boolean mayUnlink =
        VersionSnapshotWriters.mayUnlinkSnapshotSet(operationFingerprint, item);
    // The cheap facts first, so only a guarded delete reads the stored set.
    return isPropertiesDelete
        && !mayUnlink
        && storedSetHasHead(operationFingerprint, item, retrieverContext);
  }

  @Nullable
  private static VersionSetProperties storedSet(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn versionSetUrn,
      @Nonnull AspectRetriever aspectRetriever) {
    final Aspect stored =
        aspectRetriever.getLatestAspectObject(
            operationFingerprint, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    return stored == null
        ? null
        : RecordUtils.toRecordTemplate(VersionSetProperties.class, stored.data());
  }

  /**
   * Refuses a caller's change of {@code latest} on a set with a HEAD: the snapshot service manages
   * it. Sets without a HEAD are not checked, as before snapshots. Checked on the proposal, not
   * before commit: the versioning side effects move {@code latest} themselves under the caller's
   * context (for example when the latest snapshot is soft-deleted), and their writes only exist
   * from the pre-commit phase on. A patch (including a generic JSON patch) is applied to the stored
   * set first; one that cannot be applied is rejected.
   *
   * @param operationFingerprint the write's context; the snapshot service marks it exempt
   * @param mcpItems the batch's proposed versionSetProperties writes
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
    final boolean hasSetWrite =
        mcpItems.stream().anyMatch(VersionSetPropertiesValidator::isSetWrite);
    if (!hasSetWrite) {
      return exceptions.streamAllExceptions();
    }
    for (BatchItem item : mcpItems) {
      final boolean isSetWrite = isSetWrite(item);
      final boolean isSystemUpdate =
          VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
      if (isSetWrite && !isSystemUpdate) {
        latestProblem(operationFingerprint, item, retrieverContext)
            .ifPresent(problem -> exceptions.addException(item, problem));
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean isSetWrite(@Nonnull BatchItem item) {
    return VERSION_SET_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())
        && !ChangeType.DELETE.equals(item.getChangeType());
  }

  /**
   * Why a write's change of {@code latest} is refused, or empty when it is allowed: on a set with a
   * HEAD any change is refused.
   */
  @Nonnull
  private static Optional<String> latestProblem(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull RetrieverContext retrieverContext) {
    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final VersionSetProperties stored =
        storedSet(operationFingerprint, item.getUrn(), aspectRetriever);
    final boolean setHasHead = stored != null && stored.hasHead();
    final VersionSetProperties proposed;
    try {
      proposed =
          PatchItemImpl.resolveProposedAspect(
              item, stored, aspectRetriever, VersionSetProperties.class);
    } catch (RuntimeException e) {
      // On a set with a HEAD a patch we can't read could move latest; elsewhere the write path
      // reports the bad patch itself.
      return setHasHead
          ? Optional.of("The version set patch could not be applied: " + e.getMessage())
          : Optional.empty();
    }
    final boolean latestMoved =
        proposed != null && !Objects.equals(latestOf(stored), latestOf(proposed));
    if (!latestMoved) {
      return Optional.empty();
    }
    return setHasHead
        ? Optional.of(
            "latest of a version set with a HEAD is managed by the snapshot service and cannot be"
                + " changed; send the stored value.")
        : Optional.empty();
  }

  @Nullable
  private static Urn latestOf(@Nullable VersionSetProperties set) {
    return set != null && set.hasLatest() ? set.getLatest() : null;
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
    final boolean isSnapshotWriter = VersionSnapshotWriters.isExempt(operationFingerprint);
    for (ChangeMCP item : changeMCPs) {
      final VersionSetProperties proposed = item.getAspect(VersionSetProperties.class);
      if (proposed != null) {
        final VersionSetProperties stored = item.getPreviousAspect(VersionSetProperties.class);
        // A system-update rewrite (upgrade or restore) puts the stored server fields back as they
        // were.
        final boolean guardsServerFields =
            !isSnapshotWriter && !VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
        if (guardsServerFields) {
          rejectServerFieldChange(item, stored, proposed, exceptions);
        }
        rejectVersioningSchemeChange(item, stored, proposed, exceptions);
      }
    }
    return exceptions.streamAllExceptions();
  }

  /** Rejects a write that sets, clears or changes a server-managed field. */
  private static void rejectServerFieldChange(
      @Nonnull ChangeMCP item,
      @Nullable VersionSetProperties stored,
      @Nonnull VersionSetProperties proposed,
      @Nonnull ValidationExceptionCollection exceptions) {
    serverFieldChange(stored, proposed)
        .ifPresent(
            field ->
                exceptions.addException(
                    item,
                    field
                        + " is managed by the snapshot service and cannot be set or changed;"
                        + " send the stored value or leave the set unchanged."));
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

  /** Rejects changing the versioning scheme of an existing set. */
  private static void rejectVersioningSchemeChange(
      @Nonnull ChangeMCP item,
      @Nullable VersionSetProperties stored,
      @Nonnull VersionSetProperties proposed,
      @Nonnull ValidationExceptionCollection exceptions) {
    final boolean schemeChanged =
        stored != null && !stored.getVersioningScheme().equals(proposed.getVersioningScheme());
    if (schemeChanged) {
      exceptions.addException(
          item,
          "Versioning Scheme cannot change. Expected Scheme: "
              + stored.getVersioningScheme()
              + " Provided Scheme: "
              + proposed.getVersioningScheme());
    }
  }
}

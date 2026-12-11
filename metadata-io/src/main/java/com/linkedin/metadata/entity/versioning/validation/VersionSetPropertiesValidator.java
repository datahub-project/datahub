package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.VersionProperties;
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
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ValidationContext;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
    return Stream.concat(
        validateLatestProposals(operationContext, mcpItems, retrieverContext),
        validateSetPropertiesDeletes(operationContext, mcpItems, retrieverContext));
  }

  /**
   * Rejects deleting the versionSetProperties of a set that has a HEAD on its own. HEAD is decided
   * from this aspect, so without it a later delete of HEAD's versionProperties would pass, and the
   * set's snapshots would be left in a key-only set. Such a set is deleted as a whole. The snapshot
   * service and the version set delete (both exempt), system-update, ingestion rollback and
   * remediation deletes may still remove it. Sets without a HEAD stay deletable as before.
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
    if (mayDeleteAnySetProperties(operationFingerprint)) {
      return exceptions.streamAllExceptions();
    }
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
    final boolean isSetDelete =
        VERSION_SET_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())
            && ChangeType.DELETE.equals(item.getChangeType());
    if (!isSetDelete) {
      return false;
    }
    final boolean isSystemUpdate =
        VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
    return !isSystemUpdate
        && storedSetHasHead(operationFingerprint, item.getUrn(), retrieverContext);
  }

  private static boolean mayDeleteAnySetProperties(
      @Nullable OperationFingerprint operationFingerprint) {
    if (VersionSnapshotWriters.isExempt(operationFingerprint)) {
      return true;
    }
    if (!(operationFingerprint instanceof OperationContext opContext)) {
      return false;
    }
    final ValidationContext validationContext = opContext.getValidationContext();
    return validationContext != null
        && (validationContext.isRollbackDeletion() || validationContext.isRemediationDeletion());
  }

  private static boolean storedSetHasHead(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn versionSetUrn,
      @Nonnull RetrieverContext retrieverContext) {
    final Aspect stored =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(
                operationFingerprint, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    return stored != null
        && RecordUtils.toRecordTemplate(VersionSetProperties.class, stored.data()).hasHead();
  }

  /**
   * Checks a caller's change of {@code latest}. On a set with a HEAD it is refused: the snapshot
   * service manages it. On any other set the new latest must be a version of this set, either as
   * stored or as this batch leaves it (a link, a patch or an unlink); otherwise the side effects
   * would mark a version of another set latest and leave this set with none. Checked on the
   * proposal, not before commit: the versioning side effects move {@code latest} themselves under
   * the caller's context (for example when the latest snapshot is soft-deleted), and their writes
   * only exist from the pre-commit phase on. A patch (including a generic JSON patch) is applied to
   * the stored set first; one that cannot be applied is rejected.
   *
   * @param operationFingerprint the write's context; the snapshot service marks it exempt
   * @param mcpItems the batch's proposed versionSetProperties and versionProperties writes
   * @param retrieverContext reads the stored set and the new latest's stored versionProperties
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
    final Map<Urn, Optional<VersionProperties>> pendingMembers =
        pendingVersionProperties(operationFingerprint, mcpItems, retrieverContext);
    for (BatchItem item : mcpItems) {
      final boolean isSetWrite = isSetWrite(item);
      final boolean isSystemUpdate =
          VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
      if (isSetWrite && !isSystemUpdate) {
        latestProblem(operationFingerprint, item, pendingMembers, retrieverContext)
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
   * versionProperties as this batch leaves them, by entity: empty for an unlink (a DELETE), the
   * patched value for a PATCH (applied to the stored value; empty if it cannot be applied), the
   * written value otherwise. The last write of an entity wins.
   */
  @Nonnull
  private static Map<Urn, Optional<VersionProperties>> pendingVersionProperties(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    final List<BatchItem> versionWrites =
        mcpItems.stream()
            .filter(item -> VERSION_PROPERTIES_ASPECT_NAME.equals(item.getAspectName()))
            .collect(Collectors.toList());
    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final Map<Urn, VersionProperties> storedForPatches =
        PatchItemImpl.readStoredForPatches(
            operationFingerprint,
            aspectRetriever,
            versionWrites,
            VERSION_PROPERTIES_ASPECT_NAME,
            VersionProperties.class);
    final Map<Urn, Optional<VersionProperties>> pending = new HashMap<>();
    for (BatchItem item : versionWrites) {
      pending.put(item.getUrn(), resultOf(item, storedForPatches, aspectRetriever));
    }
    return pending;
  }

  @Nonnull
  private static Optional<VersionProperties> resultOf(
      @Nonnull BatchItem item,
      @Nonnull Map<Urn, VersionProperties> storedForPatches,
      @Nonnull AspectRetriever aspectRetriever) {
    if (ChangeType.DELETE.equals(item.getChangeType())) {
      return Optional.empty();
    }
    try {
      return Optional.ofNullable(
          PatchItemImpl.resolveProposedAspect(
              item, storedForPatches.get(item.getUrn()), aspectRetriever, VersionProperties.class));
    } catch (RuntimeException e) {
      // The write path reports the bad patch; here it only means the link is not known.
      return Optional.empty();
    }
  }

  @Nonnull
  private static Optional<String> latestProblem(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull Map<Urn, Optional<VersionProperties>> pendingMembers,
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
    final Urn storedLatest = stored != null && stored.hasLatest() ? stored.getLatest() : null;
    final Urn proposedLatest =
        proposed != null && proposed.hasLatest() ? proposed.getLatest() : null;
    final boolean latestMoved = proposed != null && !Objects.equals(storedLatest, proposedLatest);
    if (!latestMoved) {
      return Optional.empty();
    }
    if (setHasHead) {
      return Optional.of(
          "latest of a version set with a HEAD is managed by the snapshot service and cannot be"
              + " changed; send the stored value.");
    }
    final boolean isMember =
        proposedLatest != null
            && isMemberOf(
                operationFingerprint,
                item.getUrn(),
                proposedLatest,
                pendingMembers,
                aspectRetriever);
    return isMember
        ? Optional.empty()
        : Optional.of(
            String.format(
                "latest must be a version of %s, but %s is not linked to it.",
                item.getUrn(), proposedLatest));
  }

  private static boolean isMemberOf(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn versionSetUrn,
      @Nonnull Urn candidate,
      @Nonnull Map<Urn, Optional<VersionProperties>> pendingMembers,
      @Nonnull AspectRetriever aspectRetriever) {
    final Optional<VersionProperties> properties =
        pendingMembers.containsKey(candidate)
            ? pendingMembers.get(candidate)
            : Optional.ofNullable(
                    aspectRetriever.getLatestAspectObject(
                        operationFingerprint, candidate, VERSION_PROPERTIES_ASPECT_NAME))
                .map(
                    stored -> RecordUtils.toRecordTemplate(VersionProperties.class, stored.data()));
    return properties.map(p -> versionSetUrn.equals(p.getVersionSet())).orElse(false);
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

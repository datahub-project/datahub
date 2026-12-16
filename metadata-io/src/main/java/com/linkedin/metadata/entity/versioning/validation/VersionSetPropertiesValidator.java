package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.Status;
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
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.Member;
import com.linkedin.versionset.VersionSetProperties;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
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
    final boolean isSetDelete =
        VERSION_SET_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())
            && ChangeType.DELETE.equals(item.getChangeType());
    final boolean mayUnlink =
        VersionSnapshotWriters.mayUnlinkSnapshotSet(operationFingerprint, item);
    // Decided on the cheap facts first, so only a guarded delete reads the stored set.
    if (!isSetDelete || mayUnlink) {
      return false;
    }
    final VersionSetProperties stored =
        storedSet(operationFingerprint, item.getUrn(), retrieverContext.getAspectRetriever());
    return stored != null && stored.hasHead();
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
   * Checks a caller's change of {@code latest}. On a set with a HEAD it is refused (the snapshot
   * service manages it), except off a stored latest that no longer exists and onto the value the
   * latest rule computes (the server's repair after a hard delete). On any other set the new latest
   * must be a version of this set, either as stored or as this batch leaves it (a link, a patch or
   * an unlink); otherwise the side effects would mark a version of another set latest and leave
   * this set with none. It must also be the newest visible version ({@link #ruleLatestProblem}):
   * latest is never a pin. Checked on the proposal, not before commit: the versioning side effects
   * move {@code latest} themselves under the caller's context (for example when the latest snapshot
   * is soft-deleted), and their writes only exist from the pre-commit phase on. A patch (including
   * a generic JSON patch) is applied to the stored set first; one that cannot be applied is
   * rejected.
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

  /**
   * Why a write's change of {@code latest} is refused, or empty when it is allowed: on a set with a
   * HEAD see {@link #headSetLatestProblem}, elsewhere the new latest must be a version of this set
   * and the latest rule's pick ({@link #ruleLatestProblem}).
   */
  @Nonnull
  private static Optional<String> latestProblem(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull Map<Urn, Optional<VersionProperties>> pendingMembers,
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
    final Urn proposedLatest = latestOf(proposed);
    if (setHasHead) {
      return headSetLatestProblem(
          operationFingerprint,
          item.getUrn(),
          stored,
          proposedLatest,
          pendingMembers,
          retrieverContext);
    }
    final boolean isMember =
        proposedLatest != null
            && isMemberOf(
                operationFingerprint,
                item.getUrn(),
                proposedLatest,
                pendingMembers,
                aspectRetriever);
    if (!isMember) {
      return Optional.of(
          String.format(
              "latest must be a version of %s, but %s is not linked to it.",
              item.getUrn(), proposedLatest));
    }
    return ruleLatestProblem(
        operationFingerprint,
        item.getUrn(),
        stored,
        proposedLatest,
        pendingMembers,
        retrieverContext);
  }

  /**
   * Latest is never a pin: it is the newest visible version, and a caller may only name that. While
   * the stored latest is still a visible member and ranks at least as high as the proposed one, the
   * change is refused from those two reads alone, without a search. Otherwise (the stored latest is
   * gone, left the set, is hidden or soft-deleted, or the proposed member ranks above it) the
   * proposed value must be the rule's pick ({@link #ruleLatest}), what the side effects and the
   * server's own repairs write. Members written in the same batch count as this batch leaves them.
   */
  @Nonnull
  private static Optional<String> ruleLatestProblem(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nullable VersionSetProperties stored,
      @Nonnull Urn proposedLatest,
      @Nonnull Map<Urn, Optional<VersionProperties>> pendingMembers,
      @Nonnull RetrieverContext retrieverContext) {
    final OperationFingerprint ctx =
        operationFingerprint == null ? OperationFingerprint.EMPTY : operationFingerprint;
    final Map<Urn, Boolean> stageCache = new HashMap<>();
    final Urn storedLatest = latestOf(stored);
    final Member current =
        storedLatest == null
            ? null
            : memberAsBatchLeavesIt(
                ctx, set, storedLatest, pendingMembers, retrieverContext, stageCache);
    if (current != null && current.visible()) {
      final Member candidate =
          memberAsBatchLeavesIt(
              ctx, set, proposedLatest, pendingMembers, retrieverContext, stageCache);
      final boolean ranksAboveCurrent =
          candidate != null
              && VersioningSideEffectSupport.LATEST_FIRST.compare(candidate, current) < 0;
      if (!ranksAboveCurrent) {
        return Optional.of(
            String.format(
                "latest is decided by DataHub: %s is the newest visible version of %s; %s cannot"
                    + " replace it.",
                storedLatest, set, proposedLatest));
      }
    }
    final Urn expected =
        ruleLatest(
            ctx,
            set,
            current,
            proposedLatest.getEntityType(),
            pendingMembers,
            retrieverContext,
            stageCache);
    return proposedLatest.equals(expected)
        ? Optional.empty()
        : Optional.of(
            String.format(
                "latest is decided by DataHub: the newest visible version of %s is %s, not %s.",
                set, expected, proposedLatest));
  }

  /**
   * The member of a set without a HEAD that the latest rule ranks first ({@link
   * VersioningSideEffectSupport#LATEST_FIRST}): the stored pointer's member, the members this batch
   * writes into the set, and the best indexed member, each confirmed from the primary store. With
   * nothing visible it is the highest member overall. Null when the set has no member.
   */
  @Nullable
  private static Urn ruleLatest(
      @Nonnull OperationFingerprint ctx,
      @Nonnull Urn set,
      @Nullable Member current,
      @Nonnull String entityType,
      @Nonnull Map<Urn, Optional<VersionProperties>> pendingMembers,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    final Map<Urn, Member> candidates = new LinkedHashMap<>();
    pendingMembers.keySet().stream()
        .map(
            urn ->
                memberAsBatchLeavesIt(ctx, set, urn, pendingMembers, retrieverContext, stageCache))
        .filter(Objects::nonNull)
        .forEach(m -> candidates.put(m.urn(), m));
    if (current != null) {
      candidates.putIfAbsent(current.urn(), current);
    }
    final Set<Urn> excluded = new HashSet<>(pendingMembers.keySet());
    excluded.addAll(candidates.keySet());
    VersioningSideEffectSupport.findLatest(
            ctx, set, entityType, excluded, Map.of(), retrieverContext, stageCache, true)
        .ifPresent(m -> candidates.putIfAbsent(m.urn(), m));
    return candidates.values().stream()
        .min(VersioningSideEffectSupport.LATEST_FIRST)
        .map(Member::urn)
        .orElse(null);
  }

  /**
   * {@code urn} as a member of {@code set} once this batch is applied: its pending
   * versionProperties if the batch writes them (null when it unlinks it or moves it elsewhere),
   * else the stored ones (null when it is not a stored member). Visibility follows its stored
   * status.
   */
  @Nullable
  private static Member memberAsBatchLeavesIt(
      @Nonnull OperationFingerprint ctx,
      @Nonnull Urn set,
      @Nonnull Urn urn,
      @Nonnull Map<Urn, Optional<VersionProperties>> pendingMembers,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    if (!pendingMembers.containsKey(urn)) {
      return VersioningSideEffectSupport.readMember(
          ctx, set, urn, Map.of(), retrieverContext, stageCache);
    }
    final VersionProperties pending = pendingMembers.get(urn).orElse(null);
    if (pending == null || !set.equals(pending.getVersionSet())) {
      return null;
    }
    final Aspect status =
        retrieverContext.getAspectRetriever().getLatestAspectObject(ctx, urn, STATUS_ASPECT_NAME);
    return new Member(
        urn,
        pending,
        VersioningSideEffectSupport.isVisible(
            ctx, status == null ? null : new Status(status.data()), retrieverContext, stageCache));
  }

  /**
   * On a set with a HEAD, a caller may change {@code latest} only off a stored latest that no
   * longer exists (it was hard-deleted, or left the set), and only to the value the latest rule
   * computes from storage: what the server's own repair after a delete writes. Anything else is
   * refused, cheapest check first: a non-member, then a stored latest that still exists (no
   * search), then a value other than the rule's.
   */
  @Nonnull
  private static Optional<String> headSetLatestProblem(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull VersionSetProperties stored,
      @Nullable Urn proposedLatest,
      @Nonnull Map<Urn, Optional<VersionProperties>> pendingMembers,
      @Nonnull RetrieverContext retrieverContext) {
    final Optional<String> refused =
        Optional.of(
            "latest of a version set with a HEAD is managed by the snapshot service and cannot be"
                + " changed; send the stored value.");
    final Urn head = stored.getHead();
    if (proposedLatest == null
        || (!proposedLatest.equals(head)
            && !isMemberOf(
                operationFingerprint,
                set,
                proposedLatest,
                pendingMembers,
                retrieverContext.getAspectRetriever()))) {
      return refused;
    }
    final OperationFingerprint ctx =
        operationFingerprint == null ? OperationFingerprint.EMPTY : operationFingerprint;
    final Urn storedLatest = latestOf(stored);
    if (storedLatest != null
        && !storedLatest.equals(head)
        && VersioningSideEffectSupport.readMember(
                ctx, set, storedLatest, Map.of(), retrieverContext, new HashMap<>())
            != null) {
      return refused;
    }
    final Urn expected =
        VersioningSideEffectSupport.ruleLatest(
            ctx, set, stored, head.getEntityType(), retrieverContext);
    return proposedLatest.equals(expected) ? Optional.empty() : refused;
  }

  @Nullable
  private static Urn latestOf(@Nullable VersionSetProperties set) {
    return set != null && set.hasLatest() ? set.getLatest() : null;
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

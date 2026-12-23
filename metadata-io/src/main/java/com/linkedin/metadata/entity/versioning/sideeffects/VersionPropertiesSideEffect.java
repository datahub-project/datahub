package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.Member;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps each version set's latest pointer and its versions' isLatest flags in line with one rule
 * (see {@link VersioningSideEffectSupport}): the latest is the highest visible version that is not
 * the set's HEAD.
 *
 * <p>The batch is grouped by set, and each set is decided once: the set a versionProperties write
 * joins, and the set a moved member leaves. Status writes of the same batch count: a version
 * written in a hidden stage is not visible, and a member whose stage alone changes is a candidate
 * too ({@link LifecycleVersionSideEffect} leaves such sets to this side effect). Every written
 * version gets an explicit isLatest, so default search, which hides a version only when isLatest is
 * false, shows exactly the latest. A written version's flag is set on its own write (the incoming
 * item), so each version is written once and its change log already carries the flag; a re-send
 * whose flag doesn't change is then a no-op write. Only other members' flags and the set's pointer
 * are written as separate items.
 *
 * <p>A status write counts only when it changes the entity's soft delete or lifecycle stage, and is
 * read as a candidate only when it makes the entity visible: a member that becomes hidden matters
 * only as the pointer, which is read anyway.
 *
 * <p>A re-send, or a link below a visible latest, decides from the stored pointer alone. The set is
 * searched only when its pointer is gone, hidden, left the set or moved down, and then index-first
 * ({@link VersioningSideEffectSupport#findLatest}).
 *
 * <p>After a rollback restores a version's versionProperties or its set's pointer, the version is
 * re-sent so the rule re-decides its set ({@link #postMCPSideEffect}).
 */
@Slf4j
@Getter
@Setter
@Accessors(chain = true)
public class VersionPropertiesSideEffect extends MCPSideEffect {

  @Nonnull private AspectPluginConfig config;

  /** Counts post-commit repairs that failed; null when metrics are off. */
  @Nullable private MetricUtils metricUtils;

  @Override
  protected boolean appliesToVersionSnapshots() {
    return true;
  }

  @Override
  protected Stream<ChangeMCP> applyMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    final Map<Urn, ChangeMCP> writes =
        VersioningSideEffectSupport.lastVersionPropertiesWrites(changeMCPS);
    if (writes.isEmpty()) {
      return Stream.empty();
    }
    return new BatchDecision(operationContext, changeMCPS, writes, retrieverContext)
        .decide().stream();
  }

  /**
   * After a version's versionProperties were deleted (an entity hard delete, an aspect delete, a
   * hard rollback), re-decides its set's pointer ({@link
   * VersioningSideEffectSupport#postCommitRepair}). After a rollback restored a version's
   * versionProperties, or the set's own row, re-sends the version so the rule re-decides its set.
   * Ordinary upserts were decided in their transaction and pay nothing here.
   */
  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    final List<MCPItem> changes =
        new ArrayList<>(repairsAfterDelete(operationContext, mclItems, retrieverContext));
    if (VersioningSideEffectSupport.isRollback(operationContext)) {
      changes.addAll(rollbackResends(operationContext, mclItems, retrieverContext));
    }
    return changes.stream();
  }

  /** One repair per set that lost members' versionProperties in these change logs. */
  @Nonnull
  private List<MCPItem> repairsAfterDelete(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    final Map<Urn, Set<Urn>> goneBySet = new LinkedHashMap<>();
    final Map<Urn, MCLItem> triggers = new LinkedHashMap<>();
    for (MCLItem mcl : mclItems) {
      if (mcl.getChangeType() != ChangeType.DELETE
          || !VERSION_PROPERTIES_ASPECT_NAME.equals(mcl.getAspectName())) {
        continue;
      }
      final VersionProperties removed = mcl.getPreviousAspect(VersionProperties.class);
      if (removed == null || !removed.hasVersionSet()) {
        continue;
      }
      goneBySet
          .computeIfAbsent(removed.getVersionSet(), k -> new LinkedHashSet<>())
          .add(mcl.getUrn());
      triggers.putIfAbsent(removed.getVersionSet(), mcl);
    }
    final List<MCPItem> repairs = new ArrayList<>();
    goneBySet.forEach(
        (set, gone) ->
            VersioningSideEffectSupport.postCommitRepair(
                    operationContext,
                    set,
                    gone,
                    Map.of(),
                    triggers.get(set),
                    retrieverContext,
                    metricUtils,
                    VersionPropertiesSideEffect.class)
                .ifPresent(repairs::add));
    return repairs;
  }

  @Nonnull
  private static List<MCPItem> rollbackResends(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    // One re-send per version: a rollback restores a version's row and its set's pointer in the
    // same pass, and both re-send that version's stored row.
    final Map<Urn, MCPItem> resends = new LinkedHashMap<>();
    for (MCLItem mcl : mclItems) {
      if (mcl.getChangeType() != ChangeType.UPSERT) {
        continue;
      }
      if (VERSION_PROPERTIES_ASPECT_NAME.equals(mcl.getAspectName())) {
        // The stored row, not the change log's copy: the re-send applies only to that row.
        if (resends.containsKey(mcl.getUrn())) {
          continue;
        }
        final SystemAspect row =
            VersioningSideEffectSupport.storedVersionPropertiesRow(
                operationContext, mcl.getUrn(), retrieverContext);
        if (row != null) {
          VersioningSideEffectSupport.rollbackResend(
                  operationContext, mcl.getUrn(), row, mcl.getAuditStamp(), retrieverContext)
              .ifPresent(resend -> resends.put(mcl.getUrn(), resend));
        }
      } else if (VERSION_SET_PROPERTIES_ASPECT_NAME.equals(mcl.getAspectName())) {
        final VersionSetProperties restored = mcl.getAspect(VersionSetProperties.class);
        if (restored == null
            || !restored.hasLatest()
            || restored.hasHead()
            || resends.containsKey(restored.getLatest())) {
          continue;
        }
        final SystemAspect pointer =
            retrieverContext
                .getAspectRetriever()
                .getLatestSystemAspect(
                    operationContext, restored.getLatest(), VERSION_PROPERTIES_ASPECT_NAME);
        if (pointer == null) {
          continue;
        }
        final VersionProperties pointerProperties =
            RecordUtils.toRecordTemplate(
                VersionProperties.class, pointer.getRecordTemplate().data());
        if (!mcl.getUrn().equals(pointerProperties.getVersionSet())) {
          continue;
        }
        VersioningSideEffectSupport.rollbackResend(
                operationContext,
                restored.getLatest(),
                pointer,
                mcl.getAuditStamp(),
                retrieverContext)
            .ifPresent(resend -> resends.put(restored.getLatest(), resend));
      }
    }
    return new ArrayList<>(resends.values());
  }

  /** A versionProperties write of this batch, with the member it makes. */
  private record Pending(
      @Nonnull Member member, @Nonnull ChangeMCP item, @Nullable VersionProperties previous) {}

  /** The decisions for one batch: every set it touches, each decided once. */
  private static final class BatchDecision {
    private final OperationFingerprint ctx;
    private final RetrieverContext retrieverContext;
    private final Map<Urn, ChangeMCP> writes;
    private final Map<Urn, Status> pendingStatus = new LinkedHashMap<>();
    // URNs whose last status write of the batch changes their soft delete or lifecycle stage.
    private final Set<Urn> visibilityChanged = new LinkedHashSet<>();
    private final Map<Urn, Boolean> stageCache = new HashMap<>();
    private final Map<Urn, Optional<SystemAspect>> storedSets = new HashMap<>();
    private final Map<Urn, List<Pending>> joining = new LinkedHashMap<>();
    private final Map<Urn, List<ChangeMCP>> leaving = new LinkedHashMap<>();
    private final Map<Urn, List<Member>> statusCandidates = new HashMap<>();

    BatchDecision(
        @Nonnull OperationFingerprint ctx,
        @Nonnull Collection<ChangeMCP> batch,
        @Nonnull Map<Urn, ChangeMCP> writes,
        @Nonnull RetrieverContext retrieverContext) {
      this.ctx = ctx;
      this.retrieverContext = retrieverContext;
      this.writes = writes;
      for (ChangeMCP item : batch) {
        if (STATUS_ASPECT_NAME.equals(item.getAspectName())) {
          final Status status = item.getAspect(Status.class);
          if (status != null) {
            pendingStatus.put(item.getUrn(), status);
            if (VersioningSideEffectSupport.visibilityFieldsChanged(
                item.getPreviousAspect(Status.class), status)) {
              visibilityChanged.add(item.getUrn());
            } else {
              visibilityChanged.remove(item.getUrn());
            }
          }
        }
      }
    }

    @Nonnull
    List<ChangeMCP> decide() {
      groupWrites();
      if (joining.isEmpty() && leaving.isEmpty()) {
        return List.of();
      }
      collectStatusCandidates();
      final Set<Urn> sets = new LinkedHashSet<>(joining.keySet());
      sets.addAll(leaving.keySet());
      final List<ChangeMCP> changes = new ArrayList<>();
      for (Urn set : sets) {
        changes.addAll(decide(set));
      }
      return changes;
    }

    /** Groups the batch's versionProperties writes by the set each joins and leaves. */
    private void groupWrites() {
      final List<ChangeMCP> members = new ArrayList<>();
      for (ChangeMCP item : writes.values()) {
        final VersionProperties proposed = item.getAspect(VersionProperties.class);
        if (proposed == null) {
          log.error("Unable to process version properties for urn: {}", item.getUrn());
          continue;
        }
        // HEAD (the live entity of a snapshot-style set) is never latest and its isLatest stays
        // unset.
        if (VersioningSideEffectSupport.isHeadWrite(
            ctx, item.getUrn(), proposed, storedSetProperties(proposed.getVersionSet()))) {
          continue;
        }
        members.add(item);
      }
      final Map<Urn, Status> storedStatus = storedStatusOf(members);
      for (ChangeMCP item : members) {
        final VersionProperties proposed = item.getAspect(VersionProperties.class);
        final Status status =
            pendingStatus.containsKey(item.getUrn())
                ? pendingStatus.get(item.getUrn())
                : storedStatus.get(item.getUrn());
        final Member member =
            new Member(
                item.getUrn(),
                proposed,
                VersioningSideEffectSupport.isVisible(ctx, status, retrieverContext, stageCache));
        final VersionProperties previous =
            VersioningSideEffectSupport.previousVersionProperties(item);
        joining
            .computeIfAbsent(proposed.getVersionSet(), k -> new ArrayList<>())
            .add(new Pending(member, item, previous));
        if (previous != null
            && previous.hasVersionSet()
            && !previous.getVersionSet().equals(proposed.getVersionSet())) {
          leaving.computeIfAbsent(previous.getVersionSet(), k -> new ArrayList<>()).add(item);
        }
      }
    }

    /**
     * Members of a decided set that this batch makes visible by a status write alone (a published
     * or restored draft): they are candidates. Only those are read. A status that leaves the
     * visibility fields as stored changes nothing; one that hides a member matters only when that
     * member is the pointer, which is read with this batch's status anyway. An entity of a type no
     * decided set holds is not read either, so other entities in the batch cost nothing.
     */
    private void collectStatusCandidates() {
      final Set<String> decidedTypes = new HashSet<>();
      joining.keySet().forEach(set -> decidedTypes.add(memberTypeOf(set)));
      leaving.keySet().forEach(set -> decidedTypes.add(memberTypeOf(set)));
      final Set<Urn> statusOnly = new LinkedHashSet<>();
      for (Urn urn : visibilityChanged) {
        if (!writes.containsKey(urn)
            && decidedTypes.contains(urn.getEntityType())
            && VersioningSideEffectSupport.isVisible(
                ctx, pendingStatus.get(urn), retrieverContext, stageCache)) {
          statusOnly.add(urn);
        }
      }
      if (statusOnly.isEmpty()) {
        return;
      }
      final Map<Urn, Map<String, Aspect>> stored =
          AspectRetriever.getLatestAspectObjectsAcrossEntityTypes(
              retrieverContext.getAspectRetriever(),
              ctx,
              statusOnly,
              Set.of(VERSION_PROPERTIES_ASPECT_NAME));
      for (Urn urn : statusOnly) {
        final Aspect vp = stored.getOrDefault(urn, Map.of()).get(VERSION_PROPERTIES_ASPECT_NAME);
        if (vp == null) {
          continue;
        }
        final VersionProperties properties = new VersionProperties(vp.data());
        final Urn set = properties.getVersionSet();
        if (!joining.containsKey(set) && !leaving.containsKey(set)) {
          continue;
        }
        if (VersionSnapshotMarker.isHead(urn, storedSetProperties(set))) {
          continue;
        }
        statusCandidates
            .computeIfAbsent(set, k -> new ArrayList<>())
            .add(
                new Member(
                    urn,
                    properties,
                    VersioningSideEffectSupport.isVisible(
                        ctx, pendingStatus.get(urn), retrieverContext, stageCache)));
      }
    }

    @Nonnull
    private List<ChangeMCP> decide(@Nonnull Urn set) {
      final List<Pending> pending = joining.getOrDefault(set, List.of());
      final List<ChangeMCP> left = leaving.getOrDefault(set, List.of());
      final List<Member> stageChanged = statusCandidates.getOrDefault(set, List.of());
      final SystemAspect storedAspect = storedSetAspect(set);
      final List<Pending> newSnapshots =
          pending.stream()
              .filter(p -> isNewSnapshotFromCreate(ctx, p.item(), p.member().properties()))
              .toList();
      newSnapshots.forEach(p -> checkExpectedLatest(p.item(), storedSetProperties(set)));
      if (storedAspect == null) {
        // Leaving a set that has no properties changes nothing there.
        return pending.isEmpty() ? List.of() : createVersionSet(set, pending);
      }
      final VersionSetProperties stored = VersioningSideEffectSupport.setPropertiesOf(storedAspect);
      final Urn head = stored.hasHead() ? stored.getHead() : null;
      final Urn pointer = stored.hasLatest() ? stored.getLatest() : null;

      final Map<Urn, Pending> pendingByUrn = new LinkedHashMap<>();
      pending.forEach(p -> pendingByUrn.put(p.member().urn(), p));
      final Map<Urn, Member> stageChangedByUrn = new LinkedHashMap<>();
      stageChanged.forEach(m -> stageChangedByUrn.put(m.urn(), m));
      final Set<Urn> leavingUrns = new LinkedHashSet<>();
      left.forEach(i -> leavingUrns.add(i.getUrn()));

      // The pointer's sortId went down in this batch: a lower member may now outrank it.
      final Pending pointerWrite = pointer == null ? null : pendingByUrn.get(pointer);
      final boolean pointerMovedDown =
          pointerWrite != null
              && pointerWrite.previous() != null
              && set.equals(pointerWrite.previous().getVersionSet())
              && pointerWrite
                      .member()
                      .properties()
                      .getSortId()
                      .compareTo(pointerWrite.previous().getSortId())
                  < 0;

      final Map<Urn, Member> decided = new LinkedHashMap<>();
      pending.forEach(p -> decided.put(p.member().urn(), p.member()));
      stageChanged.forEach(m -> decided.putIfAbsent(m.urn(), m));
      // Members leaving, and versionProperties writes this batch decides elsewhere (HEAD's).
      final Set<Urn> gone = new LinkedHashSet<>(leavingUrns);
      writes.keySet().stream().filter(urn -> !decided.containsKey(urn)).forEach(gone::add);

      final Optional<VersioningSideEffectSupport.LatestDecision> decision =
          VersioningSideEffectSupport.decideLatest(
              ctx,
              set,
              stored,
              entityTypeOf(set, pending, left, pointer),
              decided,
              gone,
              pointerMovedDown,
              pendingStatus,
              retrieverContext,
              stageCache);
      if (decision.isEmpty()) {
        // A set left with no other member keeps its pointer; only an unlink deletes a set.
        return List.of();
      }
      final Member current = decision.get().current();
      final Member winner = decision.get().winner();
      final Urn target = decision.get().target();
      if (current != null) {
        for (Pending snapshot : newSnapshots) {
          checkSortsAboveLatest(snapshot, current);
        }
      }
      if (winner == null) {
        // A HEAD set whose last snapshot left in this batch keeps its pointer, as before.
        return List.of();
      }
      final ChangeMCP trigger =
          pendingByUrn.containsKey(winner.urn())
              ? pendingByUrn.get(winner.urn()).item()
              : !pending.isEmpty() ? pending.get(0).item() : left.get(0);

      final List<ChangeMCP> changes = new ArrayList<>();
      if (!target.equals(pointer)) {
        final VersionSetProperties updated =
            VersioningSideEffectSupport.copyOf(stored).setLatest(target);
        boolean snapshotWrite = false;
        for (Pending p : pending) {
          if (VersioningSideEffectSupport.isSnapshot(p.member().properties())) {
            snapshotWrite = true;
            applySnapshotFields(updated, p.member().properties(), p.item());
          }
        }
        changes.add(
            ChangeItemImpl.builder()
                .headers(setVersionPrecondition(storedAspect, stored, snapshotWrite))
                .urn(set)
                .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
                .changeType(ChangeType.UPSERT)
                .recordTemplate(updated)
                .auditStamp(trigger.getAuditStamp())
                .systemMetadata(VersioningSideEffectSupport.systemMetadataFor(set, null, trigger))
                .build(retrieverContext.getAspectRetriever()));
        final boolean winnerInBatch =
            pendingByUrn.containsKey(winner.urn())
                || stageChangedByUrn.containsKey(winner.urn())
                || (current != null && current.urn().equals(winner.urn()));
        if (!winnerInBatch
            && VersioningSideEffectSupport.flagDiffers(winner, isLatest(winner, winner))) {
          changes.add(otherMemberFlag(winner, isLatest(winner, winner), trigger));
        }
      }
      // The pointer's flag when the pointer moves away, or when this batch's status changes its
      // visibility (it is not read as a stage-changed candidate when it becomes hidden).
      if (current != null
          && !pendingByUrn.containsKey(current.urn())
          && !stageChangedByUrn.containsKey(current.urn())
          && (!target.equals(pointer) || visibilityChanged.contains(current.urn()))
          && VersioningSideEffectSupport.flagDiffers(current, isLatest(current, winner))) {
        changes.add(otherMemberFlag(current, isLatest(current, winner), trigger));
      }
      // Every written version gets an explicit flag, set on its own write, so default search
      // hides all but the latest and each version is written once.
      for (Pending p : pending) {
        setDecidedFlag(p.item(), isLatest(p.member(), winner));
      }
      for (Member m : stageChanged) {
        if (VersioningSideEffectSupport.flagDiffers(m, isLatest(m, winner))) {
          changes.add(otherMemberFlag(m, isLatest(m, winner), trigger));
        }
      }
      return changes;
    }

    /** Creates a set that doesn't exist yet, once, from every member joining it in this batch. */
    @Nonnull
    private List<ChangeMCP> createVersionSet(@Nonnull Urn set, @Nonnull List<Pending> pending) {
      final Member winner =
          pending.stream().map(Pending::member).min(VersioningSideEffectSupport.LATEST_FIRST).get();
      final ChangeMCP trigger =
          pending.stream().filter(p -> p.member() == winner).findFirst().get().item();
      // Other rows written here must not carry the snapshot marker of the trigger.
      final SystemMetadata setMetadata =
          VersioningSideEffectSupport.systemMetadataFor(set, null, trigger);

      final AspectSpec keyAspectSpec =
          retrieverContext
              .getAspectRetriever()
              .getEntityRegistry()
              .getEntitySpec(VERSION_SET_ENTITY_NAME)
              .getKeyAspectSpec();
      final ChangeMCP createKey =
          ChangeItemImpl.builder()
              .urn(set)
              .aspectName(VERSION_SET_KEY_ASPECT_NAME)
              .changeType(ChangeType.UPSERT)
              .recordTemplate(EntityKeyUtils.convertUrnToEntityKey(set, keyAspectSpec))
              .auditStamp(trigger.getAuditStamp())
              .systemMetadata(setMetadata)
              .build(retrieverContext.getAspectRetriever());

      final VersionSetProperties created =
          new VersionSetProperties()
              .setVersioningScheme(winner.properties().getVersioningScheme())
              .setLatest(winner.urn());
      boolean snapshotWrite = false;
      for (Pending p : pending) {
        if (!VersioningSideEffectSupport.isSnapshot(p.member().properties())) {
          continue;
        }
        snapshotWrite = true;
        // First snapshot: record HEAD, the naming rule and the label high-water mark on the set.
        // HEAD comes from each snapshot's own system metadata, not from the rest of the batch:
        // side effects may run on one item at a time (see AspectsBatchImpl#toUpsertBatchItems).
        final Urn head = VersionSnapshotMarker.headOf(p.item().getSystemMetadata());
        if (head == null) {
          throw new IllegalStateException(
              String.format(
                  "First snapshot %s of version set %s does not name its HEAD",
                  p.member().urn(), set));
        }
        if (!created.hasHead()) {
          created.setHead(head);
        }
        applySnapshotFields(created, p.member().properties(), p.item());
      }
      // A snapshot creates the set create-only: when two first snapshots race, the loser fails its
      // precondition (retryable) instead of overwriting the winner's set.
      final Map<String, String> createOnly =
          snapshotWrite
              ? Map.of(
                  HTTP_HEADER_IF_VERSION_MATCH,
                  ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION)
              : Map.of();
      final List<ChangeMCP> changes = new ArrayList<>();
      changes.add(createKey);
      changes.add(
          ChangeItemImpl.builder()
              .headers(createOnly)
              .urn(set)
              .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
              .changeType(ChangeType.UPSERT)
              .recordTemplate(created)
              .auditStamp(trigger.getAuditStamp())
              .systemMetadata(setMetadata)
              .build(retrieverContext.getAspectRetriever()));
      for (Pending p : pending) {
        setDecidedFlag(p.item(), isLatest(p.member(), winner));
      }
      return changes;
    }

    /** Only a visible winner is flagged latest; when nothing is visible, every member is not. */
    private static boolean isLatest(@Nonnull Member member, @Nonnull Member winner) {
      return winner.visible() && member.urn().equals(winner.urn());
    }

    @Nonnull
    private ChangeMCP otherMemberFlag(
        @Nonnull Member member, boolean isLatest, @Nonnull ChangeMCP trigger) {
      return VersioningSideEffectSupport.flagWrite(member, isLatest, trigger, retrieverContext);
    }

    /** The stored row of {@code set}, read once per batch. */
    @Nullable
    private SystemAspect storedSetAspect(@Nonnull Urn set) {
      return storedSets
          .computeIfAbsent(
              set,
              s ->
                  Optional.ofNullable(
                      VersioningSideEffectSupport.storedSetAspect(ctx, s, retrieverContext)))
          .orElse(null);
    }

    @Nullable
    private VersionSetProperties storedSetProperties(@Nonnull Urn set) {
      final SystemAspect stored = storedSetAspect(set);
      return stored == null ? null : VersioningSideEffectSupport.setPropertiesOf(stored);
    }

    /** Stored status of the written members not given a status in this batch, in one read. */
    @Nonnull
    private Map<Urn, Status> storedStatusOf(@Nonnull List<ChangeMCP> members) {
      final Set<Urn> urns = new LinkedHashSet<>();
      members.forEach(i -> urns.add(i.getUrn()));
      urns.removeAll(pendingStatus.keySet());
      final Map<Urn, Status> statuses = new HashMap<>();
      AspectRetriever.getLatestAspectObjectsAcrossEntityTypes(
              retrieverContext.getAspectRetriever(), ctx, urns, Set.of(STATUS_ASPECT_NAME))
          .forEach(
              (urn, aspects) -> {
                final Aspect status = aspects.get(STATUS_ASPECT_NAME);
                if (status != null) {
                  statuses.put(urn, new Status(status.data()));
                }
              });
      return statuses;
    }

    /** The entity type of {@code set}'s members: {@code urn:li:versionSet:(id,entityType)}. */
    @Nonnull
    private static String memberTypeOf(@Nonnull Urn set) {
      return set.getEntityKey().get(1);
    }

    @Nonnull
    private static String entityTypeOf(
        @Nonnull Urn set,
        @Nonnull List<Pending> pending,
        @Nonnull List<ChangeMCP> left,
        @Nullable Urn pointer) {
      if (!pending.isEmpty()) {
        return pending.get(0).member().urn().getEntityType();
      }
      if (!left.isEmpty()) {
        return left.get(0).getUrn().getEntityType();
      }
      if (pointer != null) {
        return pointer.getEntityType();
      }
      return memberTypeOf(set);
    }
  }

  /**
   * True for the snapshot create service writing a new snapshot's versionProperties. Other snapshot
   * writes (the isLatest patch on the previous latest, lifecycle patches, a system-update rewrite)
   * either aren't from that writer or find a stored row.
   */
  private static boolean isNewSnapshotFromCreate(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull ChangeMCP changeMCP,
      @Nonnull VersionProperties versionProperties) {
    final boolean fromCreate =
        VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER.equals(
            VersionSnapshotWriters.exemptWriter(operationFingerprint));
    final boolean newRow = changeMCP.getPreviousSystemAspect() == null;
    return fromCreate
        && newRow
        && VersioningSideEffectSupport.isSnapshot(versionProperties)
        && VersionSnapshotMarker.isSnapshotWrite(changeMCP.getUrn(), changeMCP.getSystemMetadata());
  }

  /**
   * Fails a create whose request named an expected latest when the set's latest has moved since the
   * create checked it. The create sends the set's latest as it read it, HEAD when the set has none
   * yet; the set read here is the row this transaction writes over (with If-Version-Match when it
   * becomes latest), so a create committing after this read is caught too.
   */
  private static void checkExpectedLatest(
      @Nonnull ChangeMCP changeMCP, @Nullable VersionSetProperties set) {
    final SystemMetadata systemMetadata = changeMCP.getSystemMetadata();
    final String checked =
        systemMetadata == null || !systemMetadata.hasProperties()
            ? null
            : systemMetadata.getProperties().get(VersionSnapshotMarker.EXPECTED_LATEST_KEY);
    if (checked == null) {
      return;
    }
    final Urn latest =
        set == null || !set.hasLatest()
            ? VersionSnapshotMarker.headOf(systemMetadata)
            : set.getLatest();
    if (!checked.equals(String.valueOf(latest))) {
      throw staleLatest(
          changeMCP,
          String.format(
              "latest is now %s, not %s as when %s was requested",
              latest, checked, changeMCP.getUrn()));
    }
  }

  /**
   * Fails a create that a concurrent create overtook: its sortId was computed above the latest the
   * create read, and the set's latest now sorts at or above it.
   */
  private static void checkSortsAboveLatest(@Nonnull Pending snapshot, @Nonnull Member latest) {
    final Urn urn = snapshot.member().urn();
    if (urn.equals(latest.urn())
        || supersedes(snapshot.member().properties(), latest.properties())) {
      return;
    }
    throw staleLatest(
        snapshot.item(),
        String.format(
            "%s no longer sorts above latest %s (sortId %s), created concurrently",
            urn, latest.urn(), latest.properties().getSortId()));
  }

  /**
   * The precondition failure for a create that latest moved under; the create service reports it as
   * STALE_LATEST.
   */
  private static ValidationException staleLatest(
      @Nonnull ChangeMCP changeMCP, @Nonnull String message) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    exceptions.addException(AspectValidationException.forPrecondition(changeMCP, message));
    return new ValidationException(exceptions);
  }

  /**
   * Compare-and-set for a write advancing a snapshot set: the write carries the version of the set
   * row it was computed from, and the transaction (which re-reads the row under lock) rejects it
   * when another write got there first. Two writes racing in one set can then never both end up
   * latest, and a stale copy can't put back an older latest or label counter; the loser gets a
   * retryable precondition failure. Sets without a HEAD keep their existing unconditional writes.
   *
   * @param storedSetAspect the set row the write was computed from
   * @param storedSet the set properties read from that row
   * @param snapshotWrite whether a snapshot's versionProperties write triggered it
   * @return the If-Version-Match header for a snapshot trigger or a HEAD set, none otherwise
   */
  @Nonnull
  private static Map<String, String> setVersionPrecondition(
      @Nonnull SystemAspect storedSetAspect,
      @Nonnull VersionSetProperties storedSet,
      boolean snapshotWrite) {
    if (!snapshotWrite && !storedSet.hasHead()) {
      return Map.of();
    }
    return Map.of(
        HTTP_HEADER_IF_VERSION_MATCH,
        String.valueOf(ConditionalWriteValidator.resolveAspectVersion(storedSetAspect)));
  }

  /**
   * Whether {@code proposed} claims the version set's latest over {@code previousLatest} through
   * its sortId. {@code VersionPropertiesAuthorizationValidator} uses it to require edit on the set
   * and on the replaced latest. Latest moves that follow from visibility (a hidden or soft-deleted
   * latest giving way) are made by the latest rule and are not checked against the set.
   */
  public static boolean supersedes(
      @Nonnull VersionProperties proposed, @Nonnull VersionProperties previousLatest) {
    return proposed.getSortId().compareTo(previousLatest.getSortId()) > 0;
  }

  /**
   * Stores what the snapshot create call asked the set to remember: the key field naming snapshots
   * (only while unset) and the high-water mark of server-assigned labels (never lowered).
   */
  private static void applySnapshotFields(
      @Nonnull VersionSetProperties target,
      @Nonnull VersionProperties snapshotProperties,
      @Nonnull ChangeMCP trigger) {
    final String naming =
        trigger.getSystemMetadata() != null && trigger.getSystemMetadata().hasProperties()
            ? trigger.getSystemMetadata().getProperties().get(VersionSnapshotMarker.NAMING_HINT_KEY)
            : null;
    if (naming != null && !target.hasUrnKeyField()) {
      target.setUrnKeyField(naming);
    }
    if (snapshotProperties.getVersioningScheme()
        == VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB) {
      final Long label = VersioningSideEffectSupport.serverLabel(snapshotProperties);
      if (label != null) {
        target.setLastServerLabel(
            Math.max(target.hasLastServerLabel() ? target.getLastServerLabel() : 0L, label));
      }
    }
  }

  /**
   * Sets the decided isLatest on a versionProperties write of the batch itself, before it is
   * persisted. The item's aspect wraps the item's own record, so the flag is what gets written, and
   * a write whose flag and body equal the stored row stays a no-op (no new version, no change log).
   * Proposal validation, which rejects a caller's isLatest, ran when the batch was built; a retry
   * reuses the validated items without validating them again. Deciding twice (a retry) sets the
   * same flag.
   */
  private static void setDecidedFlag(@Nonnull ChangeMCP item, boolean isLatest) {
    final VersionProperties properties = item.getAspect(VersionProperties.class);
    if (!properties.hasIsLatest() || properties.isIsLatest() != isLatest) {
      properties.setIsLatest(isLatest);
      item.invalidateSemanticNoOp();
    }
  }
}

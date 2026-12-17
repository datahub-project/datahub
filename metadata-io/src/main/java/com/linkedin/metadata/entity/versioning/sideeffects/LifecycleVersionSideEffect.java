package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.google.common.base.Suppliers;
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
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.LatestDecision;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.Member;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.versionset.VersionSetProperties;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps a version set's latest in line with the latest rule (see {@link
 * VersioningSideEffectSupport}) when a version's visibility changes through its status alone: a
 * soft delete, a restore, or a move into or out of a lifecycle stage hidden from search.
 *
 * <p>In the transaction, the batch's status writes that change a version's visibility are grouped
 * by set and each set is decided once, with the batch's statuses applied. Sets that {@link
 * VersionPropertiesSideEffect} decides for the batch (a version write in the same batch) are left
 * to it. A failed stage or member read fails the write. Only entity types that can be versioned are
 * looked at, and stages are resolved only for entities that are versioned, so other entities' soft
 * deletes and stage changes cost nothing beyond, for types that can be versioned, one batched
 * versionProperties read.
 *
 * <p>After a commit that deleted a version's status (a restore), the pointer of its set is repaired
 * ({@link VersioningSideEffectSupport#postCommitRepair}); a set with a HEAD moves it only off a
 * hidden pointer (its guard refuses any other move), so a snapshot restored above a visible latest
 * is restored with a status upsert instead. After a rollback restored a version's status, the
 * version is re-sent so the rule re-decides its set.
 */
@Slf4j
@Getter
@Setter
@Accessors(chain = true)
public class LifecycleVersionSideEffect extends MCPSideEffect {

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
    // The last status write per URN is what the URN ends up with.
    final Map<Urn, ChangeMCP> statusWrites = new LinkedHashMap<>();
    final Map<Urn, Status> pendingStatus = new LinkedHashMap<>();
    for (ChangeMCP item : changeMCPS) {
      // A deleted status is handled after commit (postMCPSideEffect).
      if (STATUS_ASPECT_NAME.equals(item.getAspectName())
          && item.getChangeType() != ChangeType.DELETE) {
        statusWrites.remove(item.getUrn());
        statusWrites.put(item.getUrn(), item);
        final Status status = item.getAspect(Status.class);
        if (status != null) {
          pendingStatus.put(item.getUrn(), status);
        }
      }
    }
    if (statusWrites.isEmpty()) {
      return Stream.empty();
    }
    // Only a status whose soft delete or stage changed, of an entity type that can be versioned,
    // can move a latest. Decided without I/O, so other entity types cost nothing.
    final Map<Urn, ChangeMCP> changed = new LinkedHashMap<>();
    for (ChangeMCP item : statusWrites.values()) {
      if (canBeVersioned(item.getEntitySpec())
          && VersioningSideEffectSupport.visibilityFieldsChanged(
              item.getPreviousAspect(Status.class), item.getAspect(Status.class))) {
        changed.put(item.getUrn(), item);
      }
    }
    if (changed.isEmpty()) {
      return Stream.empty();
    }

    // A set that VersionPropertiesSideEffect decides for this batch is decided there, once, with
    // this batch's stage changes as candidates; deciding it here too could pick a second latest.
    // Computed only once a versioned entity's visibility changes.
    final boolean hasVersionWrites =
        changeMCPS.stream().anyMatch(i -> VERSION_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()));
    final Supplier<Set<Urn>> decidedByVersionProperties =
        hasVersionWrites
            ? Suppliers.memoize(
                () ->
                    VersioningSideEffectSupport.setsDecidedByVersionProperties(
                        operationContext, changeMCPS, retrieverContext))
            : Set::of;

    // One batched read tells which entities are versioned; stages are resolved only for those.
    final Map<Urn, Map<String, Aspect>> storedVps =
        AspectRetriever.getLatestAspectObjectsAcrossEntityTypes(
            retrieverContext.getAspectRetriever(),
            operationContext,
            changed.keySet(),
            Set.of(VERSION_PROPERTIES_ASPECT_NAME));
    final Map<Urn, Boolean> stageCache = new HashMap<>();
    final Map<Urn, ChangeMCP> triggers = new LinkedHashMap<>();
    final Map<Urn, Map<Urn, VersionProperties>> bySet = new LinkedHashMap<>();
    for (ChangeMCP item : changed.values()) {
      final Urn urn = item.getUrn();
      final Aspect vp = storedVps.getOrDefault(urn, Map.of()).get(VERSION_PROPERTIES_ASPECT_NAME);
      if (vp == null) {
        continue;
      }
      final VersionProperties properties = new VersionProperties(vp.data());
      if (!properties.hasVersionSet()) {
        continue;
      }
      if (VersioningSideEffectSupport.isVisible(
              operationContext, item.getPreviousAspect(Status.class), retrieverContext, stageCache)
          == VersioningSideEffectSupport.isVisible(
              operationContext, item.getAspect(Status.class), retrieverContext, stageCache)) {
        continue;
      }
      triggers.put(urn, item);
      if (decidedByVersionProperties.get().contains(properties.getVersionSet())) {
        continue;
      }
      bySet
          .computeIfAbsent(properties.getVersionSet(), k -> new LinkedHashMap<>())
          .put(urn, properties);
    }

    final List<ChangeMCP> changes = new ArrayList<>();
    bySet.forEach(
        (set, members) ->
            changes.addAll(
                decide(
                    operationContext,
                    set,
                    members,
                    triggers,
                    pendingStatus,
                    stageCache,
                    retrieverContext)));
    return changes.stream();
  }

  /** One decision for {@code set}, whose {@code members} changed visibility in this batch. */
  @Nonnull
  private static List<ChangeMCP> decide(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Urn set,
      @Nonnull Map<Urn, VersionProperties> members,
      @Nonnull Map<Urn, ChangeMCP> triggers,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull Map<Urn, Boolean> stageCache,
      @Nonnull RetrieverContext retrieverContext) {
    final SystemAspect storedAspect =
        VersioningSideEffectSupport.storedSetAspect(operationContext, set, retrieverContext);
    if (storedAspect == null) {
      // Healed by the next version write to the set.
      return List.of();
    }
    final VersionSetProperties stored = VersioningSideEffectSupport.setPropertiesOf(storedAspect);
    final Map<Urn, Member> decided = new LinkedHashMap<>();
    members.forEach(
        (urn, properties) -> {
          // HEAD is never latest: its status changes nothing.
          if (!VersionSnapshotMarker.isHead(urn, stored)) {
            decided.put(
                urn,
                new Member(
                    urn,
                    properties,
                    VersioningSideEffectSupport.isVisible(
                        operationContext, pendingStatus.get(urn), retrieverContext, stageCache)));
          }
        });
    if (decided.isEmpty()) {
      return List.of();
    }
    final Optional<LatestDecision> decision =
        VersioningSideEffectSupport.decideLatest(
            operationContext,
            set,
            stored,
            decided.keySet().iterator().next().getEntityType(),
            decided,
            Set.of(),
            false,
            pendingStatus,
            retrieverContext,
            stageCache);
    if (decision.isEmpty() || decision.get().winner() == null) {
      return List.of();
    }
    final Member current = decision.get().current();
    final Member winner = decision.get().winner();
    final Urn target = decision.get().target();
    final Urn pointer = stored.hasLatest() ? stored.getLatest() : null;
    final ChangeMCP firstTrigger = triggers.get(decided.keySet().iterator().next());

    final List<ChangeMCP> changes = new ArrayList<>();
    final Map<Urn, Boolean> flags = new LinkedHashMap<>();
    final Map<Urn, Member> flagged = new LinkedHashMap<>();
    if (!target.equals(pointer)) {
      final ChangeMCP trigger = triggers.getOrDefault(winner.urn(), firstTrigger);
      changes.add(
          VersioningSideEffectSupport.latestWrite(
              set,
              storedAspect,
              VersioningSideEffectSupport.copyOf(stored).setLatest(target),
              stored.hasHead(),
              trigger.getAuditStamp(),
              VersioningSideEffectSupport.systemMetadataFor(set, null, trigger),
              retrieverContext.getAspectRetriever()));
      if (target.equals(winner.urn())
          && VersioningSideEffectSupport.flagDiffers(winner, winner.visible())) {
        flags.put(winner.urn(), winner.visible());
        flagged.put(winner.urn(), winner);
      }
      if (current != null
          && !current.urn().equals(winner.urn())
          && VersioningSideEffectSupport.flagDiffers(current, false)) {
        flags.put(current.urn(), false);
        flagged.put(current.urn(), current);
      }
    } else if (current != null
        && VersioningSideEffectSupport.flagDiffers(current, current.visible())) {
      flags.put(current.urn(), current.visible());
      flagged.put(current.urn(), current);
    }
    // The other members this batch changed are not latest: a visible one is flagged false so
    // default search hides it; a hidden one only loses a stale true.
    for (Member member : decided.values()) {
      if (flags.containsKey(member.urn())
          || (member.urn().equals(winner.urn()) && target.equals(winner.urn()))) {
        continue;
      }
      final boolean stale =
          member.visible()
              ? VersioningSideEffectSupport.flagDiffers(member, false)
              : Boolean.TRUE.equals(member.properties().isIsLatest());
      if (stale) {
        flags.put(member.urn(), false);
        flagged.put(member.urn(), member);
      }
    }
    flags.forEach(
        (urn, isLatest) ->
            changes.add(
                VersioningSideEffectSupport.flagWrite(
                    flagged.get(urn),
                    isLatest,
                    triggers.getOrDefault(urn, firstTrigger),
                    retrieverContext)));
    return changes;
  }

  /**
   * After a commit that deleted a hidden version's status (a restore), re-decides its set's
   * pointer. After a rollback restored a version's status, its visibility may have changed: the
   * version's versionProperties are re-sent so the latest rule re-decides its set (sets without a
   * HEAD only). Upserts were decided in their transaction and pay nothing here.
   */
  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    final List<MCPItem> changes =
        new ArrayList<>(repairsAfterRestore(operationContext, mclItems, retrieverContext));
    if (VersioningSideEffectSupport.isRollback(operationContext)) {
      changes.addAll(rollbackResends(operationContext, mclItems, retrieverContext));
    }
    return changes.stream();
  }

  /** One repair per set with a member whose hiding status was deleted in these change logs. */
  @Nonnull
  private List<MCPItem> repairsAfterRestore(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    final Map<Urn, Map<Urn, Member>> restoredBySet = new LinkedHashMap<>();
    final Map<Urn, MCLItem> triggers = new LinkedHashMap<>();
    for (MCLItem mcl : mclItems) {
      if (mcl.getChangeType() != ChangeType.DELETE
          || !STATUS_ASPECT_NAME.equals(mcl.getAspectName())) {
        continue;
      }
      final Status removed = mcl.getPreviousAspect(Status.class);
      // A deleted status that neither soft-deleted nor staged its entity hid nothing.
      if (removed == null
          || (!removed.isRemoved() && !removed.hasLifecycleStage())
          || !canBeVersioned(mcl.getEntitySpec())) {
        continue;
      }
      try {
        // Versioned first, so stages are resolved only for versioned entities.
        final Aspect vp =
            retrieverContext
                .getAspectRetriever()
                .getLatestAspectObject(
                    operationContext, mcl.getUrn(), VERSION_PROPERTIES_ASPECT_NAME);
        if (vp == null) {
          continue;
        }
        final VersionProperties properties = new VersionProperties(vp.data());
        if (!properties.hasVersionSet()
            || VersioningSideEffectSupport.isVisible(operationContext, removed, retrieverContext)) {
          continue;
        }
        restoredBySet
            .computeIfAbsent(properties.getVersionSet(), k -> new LinkedHashMap<>())
            .put(mcl.getUrn(), new Member(mcl.getUrn(), properties, true));
        triggers.putIfAbsent(properties.getVersionSet(), mcl);
      } catch (RuntimeException e) {
        VersioningSideEffectSupport.repairFailed(
            mcl.getUrn(), mcl.getUrn(), e, metricUtils, LifecycleVersionSideEffect.class);
      }
    }
    final List<MCPItem> repairs = new ArrayList<>();
    restoredBySet.forEach(
        (set, restored) ->
            VersioningSideEffectSupport.postCommitRepair(
                    operationContext,
                    set,
                    Set.of(),
                    restored,
                    triggers.get(set),
                    retrieverContext,
                    metricUtils,
                    LifecycleVersionSideEffect.class)
                .ifPresent(repairs::add));
    return repairs;
  }

  @Nonnull
  private static List<MCPItem> rollbackResends(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    final List<MCPItem> resends = new ArrayList<>();
    for (MCLItem mcl : mclItems) {
      if (mcl.getChangeType() != ChangeType.UPSERT
          || !STATUS_ASPECT_NAME.equals(mcl.getAspectName())
          || !VersioningSideEffectSupport.visibilityFieldsChanged(
              mcl.getPreviousAspect(Status.class), mcl.getAspect(Status.class))
          || !canBeVersioned(mcl.getEntitySpec())) {
        continue;
      }
      // The stored row itself: the re-send keeps its run id and applies only to that row.
      final SystemAspect vp =
          VersioningSideEffectSupport.storedVersionPropertiesRow(
              operationContext, mcl.getUrn(), retrieverContext);
      if (vp == null) {
        continue;
      }
      VersioningSideEffectSupport.rollbackResend(
              operationContext, mcl.getUrn(), vp, mcl.getAuditStamp(), retrieverContext)
          .ifPresent(resends::add);
    }
    return resends;
  }

  private static boolean canBeVersioned(@Nullable EntitySpec entitySpec) {
    return entitySpec == null || entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME) != null;
  }
}

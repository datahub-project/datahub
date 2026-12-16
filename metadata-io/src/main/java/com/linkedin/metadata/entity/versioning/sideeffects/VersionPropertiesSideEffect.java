package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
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
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.Member;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.utils.EntityKeyUtils;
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
 * false, shows exactly the latest.
 *
 * <p>A re-send, or a link below a visible latest, decides from the stored pointer alone. The set is
 * searched only when its pointer is gone, hidden, left the set or moved down.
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
   * Re-checks a set after a rollback restored a version's versionProperties, or the set's own row
   * (then its pointer's version is re-sent). A removed versionProperties (DELETE) is left to the
   * delete repair. Ordinary writes pay nothing here.
   */
  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    if (!VersioningSideEffectSupport.isRollback(operationContext)) {
      return Stream.empty();
    }
    final List<MCPItem> resends = new ArrayList<>();
    for (MCLItem mcl : mclItems) {
      if (mcl.getChangeType() != ChangeType.UPSERT) {
        continue;
      }
      if (VERSION_PROPERTIES_ASPECT_NAME.equals(mcl.getAspectName())) {
        final VersionProperties restored = mcl.getAspect(VersionProperties.class);
        if (restored != null) {
          VersioningSideEffectSupport.rollbackResend(
                  operationContext,
                  mcl.getUrn(),
                  restored,
                  runIdOf(mcl.getSystemMetadata()),
                  mcl.getAuditStamp(),
                  retrieverContext)
              .ifPresent(resends::add);
        }
      } else if (VERSION_SET_PROPERTIES_ASPECT_NAME.equals(mcl.getAspectName())) {
        final VersionSetProperties restored = mcl.getAspect(VersionSetProperties.class);
        if (restored == null || !restored.hasLatest() || restored.hasHead()) {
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
                pointerProperties,
                runIdOf(pointer.getSystemMetadata()),
                mcl.getAuditStamp(),
                retrieverContext)
            .ifPresent(resends::add);
      }
    }
    return resends.stream();
  }

  @Nullable
  private static String runIdOf(@Nullable SystemMetadata systemMetadata) {
    return systemMetadata != null && systemMetadata.hasRunId() ? systemMetadata.getRunId() : null;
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
     * Members of a decided set whose stage alone changes in this batch: their new visibility makes
     * them candidates (a published draft can become latest, a hidden latest must give way).
     */
    private void collectStatusCandidates() {
      final Set<Urn> statusOnly = new LinkedHashSet<>(pendingStatus.keySet());
      statusOnly.removeAll(writes.keySet());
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

      // The member the pointer names, as this batch leaves it; null when the pointer names HEAD,
      // a member leaving the set, or no member at all.
      Member current = null;
      boolean pointerMovedDown = false;
      if (pointer != null && !pointer.equals(head) && !leavingUrns.contains(pointer)) {
        final Pending pointerWrite = pendingByUrn.get(pointer);
        if (pointerWrite != null) {
          current = pointerWrite.member();
          final VersionProperties previous = pointerWrite.previous();
          pointerMovedDown =
              previous != null
                  && set.equals(previous.getVersionSet())
                  && current.properties().getSortId().compareTo(previous.getSortId()) < 0;
        } else if (stageChangedByUrn.containsKey(pointer)) {
          current = stageChangedByUrn.get(pointer);
        } else if (!writes.containsKey(pointer)) {
          current =
              VersioningSideEffectSupport.readMember(
                  ctx, set, pointer, pendingStatus, retrieverContext, stageCache);
        }
      }

      final Map<Urn, Member> candidates = new LinkedHashMap<>();
      pending.forEach(p -> candidates.put(p.member().urn(), p.member()));
      stageChanged.forEach(m -> candidates.putIfAbsent(m.urn(), m));
      if (current != null) {
        candidates.putIfAbsent(current.urn(), current);
      }
      if (current == null || !current.visible() || pointerMovedDown) {
        final Set<Urn> excluded = new HashSet<>(writes.keySet());
        excluded.addAll(candidates.keySet());
        excluded.addAll(leavingUrns);
        if (head != null) {
          excluded.add(head);
        }
        VersioningSideEffectSupport.findLatest(
                ctx,
                set,
                entityTypeOf(set, pending, left, pointer),
                excluded,
                pendingStatus,
                retrieverContext,
                stageCache)
            .ifPresent(m -> candidates.putIfAbsent(m.urn(), m));
      }
      if (candidates.isEmpty()) {
        // A set left with no other member keeps its pointer; only an unlink deletes a set.
        return List.of();
      }

      final Member winner =
          candidates.values().stream().min(VersioningSideEffectSupport.LATEST_FIRST).get();
      final Urn target;
      if (winner.visible() || head == null) {
        // A visible winner, or a set without a HEAD: its highest member overall.
        target = winner.urn();
      } else if (current != null) {
        // A HEAD set with nothing visible keeps its pointer.
        target = pointer;
      } else {
        // A HEAD set whose stored latest no longer exists: the pointer can't name it.
        target = head;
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
            pendingByUrn.containsKey(winner.urn()) || stageChangedByUrn.containsKey(winner.urn());
        if (!winnerInBatch && flagDiffers(winner, isLatest(winner, winner))) {
          changes.add(otherMemberFlag(winner, isLatest(winner, winner), trigger));
        }
        if (current != null
            && !current.urn().equals(winner.urn())
            && !pendingByUrn.containsKey(current.urn())
            && !stageChangedByUrn.containsKey(current.urn())
            && flagDiffers(current, false)) {
          changes.add(otherMemberFlag(current, false, trigger));
        }
      }
      // Every written version gets an explicit flag, so default search hides all but the latest.
      for (Pending p : pending) {
        changes.add(
            buildIsLatestChange(
                p.member().urn(),
                p.member().properties(),
                isLatest(p.member(), winner),
                p.item(),
                retrieverContext));
      }
      for (Member m : stageChanged) {
        if (flagDiffers(m, isLatest(m, winner))) {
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
        changes.add(
            buildIsLatestChange(
                p.member().urn(),
                p.member().properties(),
                isLatest(p.member(), winner),
                p.item(),
                retrieverContext));
      }
      return changes;
    }

    /** Only a visible winner is flagged latest; when nothing is visible, every member is not. */
    private static boolean isLatest(@Nonnull Member member, @Nonnull Member winner) {
      return winner.visible() && member.urn().equals(winner.urn());
    }

    private static boolean flagDiffers(@Nonnull Member member, boolean expected) {
      return !Boolean.valueOf(expected).equals(member.properties().isIsLatest());
    }

    /**
     * The flag write on a member that has no versionProperties write in this batch, built from its
     * stored aspect. A snapshot keeps its own marker; the trigger's marker and hints don't leak.
     */
    @Nonnull
    private ChangeMCP otherMemberFlag(
        @Nonnull Member member, boolean isLatest, @Nonnull ChangeMCP trigger) {
      return ChangeItemImpl.builder()
          .urn(member.urn())
          .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
          .changeType(ChangeType.UPSERT)
          .recordTemplate(
              new VersionProperties(new DataMap(member.properties().data())).setIsLatest(isLatest))
          .auditStamp(trigger.getAuditStamp())
          .systemMetadata(
              VersioningSideEffectSupport.systemMetadataFor(
                  member.urn(), member.properties(), trigger))
          .build(retrieverContext.getAspectRetriever());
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
      // urn:li:versionSet:(id,entityType)
      return set.getEntityKey().get(1);
    }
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
   * Builds a new ChangeItemImpl that writes the entity's versionProperties with the given isLatest,
   * using a shallow copy of the DataMap so the original ChangeItemImpl.recordTemplate is not
   * mutated.
   */
  private static ChangeMCP buildIsLatestChange(
      @Nonnull Urn entityUrn,
      @Nonnull VersionProperties versionProperties,
      boolean isLatest,
      @Nonnull ChangeMCP changeMCP,
      @Nonnull RetrieverContext retrieverContext) {
    VersionProperties withIsLatest =
        new VersionProperties(new DataMap(versionProperties.data())).setIsLatest(isLatest);
    return ChangeItemImpl.builder()
        .urn(entityUrn)
        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
        .changeType(ChangeType.UPSERT)
        .recordTemplate(withIsLatest)
        .auditStamp(changeMCP.getAuditStamp())
        .systemMetadata(changeMCP.getSystemMetadata())
        .build(retrieverContext.getAspectRetriever());
  }
}

package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.Member;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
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
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps a version set's latest pointer and its members' {@code isLatest} flags correct when a
 * member's {@code versionProperties} is written. Every written member ends with an explicit {@code
 * isLatest}, so default search (which shows a member when {@code isLatest} is true or missing)
 * never shows a superseded version.
 *
 * <p>The batch's writes are grouped by version set (a member moving away counts for its old set
 * too), and each set is decided once by the rule in {@link VersioningSideEffectSupport}, so members
 * linked together in one batch cannot each claim latest. The candidates are the set's members
 * written in this batch and the stored pointer; the set's members are searched only when the
 * pointer may no longer be the latest (it is hidden, not a member any more, or its sortId went
 * down). Statuses written in the same batch decide visibility, so {@link
 * LifecycleVersionSideEffect} leaves those sets to this side effect. HEAD is never a candidate and
 * its write is left alone.
 */
@Slf4j
@Getter
@Setter
@Accessors(chain = true)
public class VersionPropertiesSideEffect extends MCPSideEffect {

  @Nonnull private AspectPluginConfig config;

  /** A member written in this batch, built from its pending aspect. */
  private record Pending(
      @Nonnull Member member, @Nonnull ChangeMCP item, @Nullable VersionProperties previous) {}

  @Override
  protected boolean appliesToVersionSnapshots() {
    return true;
  }

  @Override
  protected Stream<ChangeMCP> applyMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    // A status written in the same batch (a new version created as a draft) decides visibility
    // before it is stored.
    final Map<Urn, Status> pendingStatus = new HashMap<>();
    for (final ChangeMCP item : changeMCPS) {
      if (STATUS_ASPECT_NAME.equals(item.getAspectName()) && item.getAspect(Status.class) != null) {
        pendingStatus.put(item.getUrn(), item.getAspect(Status.class));
      }
    }

    // The last write to a URN is the one that is stored.
    final Map<Urn, ChangeMCP> writes = new LinkedHashMap<>();
    for (final ChangeMCP item : changeMCPS) {
      if (!VERSION_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())) {
        continue;
      }
      if (item.getAspect(VersionProperties.class) == null) {
        log.error("Unable to process version properties for urn: {}", item.getUrn());
        continue;
      }
      writes.remove(item.getUrn());
      writes.put(item.getUrn(), item);
    }

    final Map<Urn, StoredSet> storedSets = new HashMap<>();
    final Map<Urn, List<Pending>> joining = new LinkedHashMap<>();
    final Map<Urn, List<ChangeMCP>> leaving = new LinkedHashMap<>();
    for (final ChangeMCP item : writes.values()) {
      final VersionProperties proposed = item.getAspect(VersionProperties.class);
      final StoredSet stored =
          storedSets.computeIfAbsent(
              proposed.getVersionSet(), set -> readSet(operationContext, set, retrieverContext));
      // HEAD (the live entity of a snapshot-style set) is never latest and its isLatest stays
      // unset.
      if (isHeadWrite(operationContext, item.getUrn(), proposed, stored.properties())) {
        continue;
      }
      final VersionProperties previous =
          VersioningSideEffectSupport.previousVersionProperties(item);
      // Built from the pending aspect, never from the database: a flag write built from the
      // stored aspect would overwrite this write's sortId and version.
      final Status status =
          pendingStatus.containsKey(item.getUrn())
              ? pendingStatus.get(item.getUrn())
              : read(operationContext, item.getUrn(), STATUS_ASPECT_NAME, retrieverContext);
      final Member member =
          new Member(
              item.getUrn(),
              proposed,
              VersioningSideEffectSupport.isVisible(operationContext, status, retrieverContext));
      joining
          .computeIfAbsent(proposed.getVersionSet(), set -> new ArrayList<>())
          .add(new Pending(member, item, previous));
      if (previous != null && !proposed.getVersionSet().equals(previous.getVersionSet())) {
        leaving.computeIfAbsent(previous.getVersionSet(), set -> new ArrayList<>()).add(item);
      }
    }

    final Set<Urn> sets = new LinkedHashSet<>(joining.keySet());
    sets.addAll(leaving.keySet());
    final List<ChangeMCP> changes = new ArrayList<>();
    for (final Urn set : sets) {
      changes.addAll(
          decide(
              operationContext,
              set,
              storedSets.computeIfAbsent(set, s -> readSet(operationContext, s, retrieverContext)),
              joining.getOrDefault(set, List.of()),
              leaving.getOrDefault(set, List.of()),
              pendingStatus,
              retrieverContext));
    }
    return changes.stream();
  }

  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.of();
  }

  /** The stored set row and its properties; both null when the set doesn't exist yet. */
  private record StoredSet(
      @Nullable SystemAspect aspect, @Nullable VersionSetProperties properties) {}

  private static StoredSet readSet(
      @Nonnull OperationFingerprint ctx, @Nonnull Urn versionSet, @Nonnull RetrieverContext rc) {
    final SystemAspect aspect =
        rc.getAspectRetriever()
            .getLatestSystemAspect(ctx, versionSet, VERSION_SET_PROPERTIES_ASPECT_NAME);
    return new StoredSet(
        aspect,
        aspect == null
            ? null
            : RecordUtils.toRecordTemplate(
                VersionSetProperties.class, aspect.getRecordTemplate().data()));
  }

  /**
   * One decision for the set: the pointer, an explicit flag on every member written in this batch,
   * and the flags of the previous and new latest when the pointer moves to a member not written in
   * this batch.
   */
  private static List<ChangeMCP> decide(
      @Nonnull OperationFingerprint ctx,
      @Nonnull Urn versionSet,
      @Nonnull StoredSet storedSet,
      @Nonnull List<Pending> joining,
      @Nonnull List<ChangeMCP> leaving,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext rc) {
    final VersionSetProperties stored = storedSet.properties();
    if (stored == null) {
      return joining.isEmpty() ? List.of() : createVersionSet(versionSet, joining, rc);
    }

    final Map<Urn, Pending> pending = new LinkedHashMap<>();
    joining.forEach(p -> pending.put(p.member().urn(), p));
    final Urn head = stored.hasHead() ? stored.getHead() : null;
    final Urn pointer = stored.getLatest();
    final Pending pendingPointer = pending.get(pointer);
    final boolean pointerLeft = leaving.stream().anyMatch(item -> item.getUrn().equals(pointer));
    // The pointer as a candidate; null when it names HEAD, a non-member or a member that moved
    // away (a departed member's flag is decided by its new set).
    final Member current;
    if (pointer.equals(head) || pointerLeft) {
      current = null;
    } else if (pendingPointer != null) {
      current = pendingPointer.member();
    } else {
      current = VersioningSideEffectSupport.readMember(ctx, versionSet, pointer, pendingStatus, rc);
    }
    final boolean pointerSortIdDecreased =
        pendingPointer != null
            && pendingPointer.previous() != null
            && versionSet.equals(pendingPointer.previous().getVersionSet())
            && pendingPointer
                    .member()
                    .properties()
                    .getSortId()
                    .compareTo(pendingPointer.previous().getSortId())
                < 0;

    final List<Member> candidates = new ArrayList<>();
    joining.forEach(p -> candidates.add(p.member()));
    if (current != null && pendingPointer == null) {
      candidates.add(current);
    }
    if (current == null || !current.visible() || pointerSortIdDecreased) {
      // Members written in this batch are candidates already, and the index may still hold the
      // previous aspect of members that moved away.
      final Set<Urn> excluded = new HashSet<>(pending.keySet());
      leaving.forEach(item -> excluded.add(item.getUrn()));
      if (head != null) {
        excluded.add(head);
      }
      final ChangeMCP anyItem = joining.isEmpty() ? leaving.get(0) : joining.get(0).item();
      VersioningSideEffectSupport.findLatest(
              ctx, versionSet, anyItem.getUrn().getEntityType(), excluded, pendingStatus, rc)
          .ifPresent(candidates::add);
    }
    // A set left with no other member keeps its pointer: only unlink deletes an empty set.
    if (candidates.isEmpty()) {
      return List.of();
    }

    final Member winner = candidates.stream().min(VersioningSideEffectSupport.LATEST_FIRST).get();
    // With no visible member, a snapshot set names HEAD and any other set its first member.
    final Urn target = !winner.visible() && head != null ? head : winner.urn();
    final ChangeMCP trigger =
        pending.containsKey(winner.urn())
            ? pending.get(winner.urn()).item()
            : (joining.isEmpty() ? leaving.get(0) : joining.get(0).item());

    final List<ChangeMCP> changes = new ArrayList<>();
    if (!target.equals(pointer)) {
      final VersionSetProperties updated = VersioningSideEffectSupport.copyOf(stored);
      updated.setLatest(target);
      joining.stream()
          .filter(p -> VersioningSideEffectSupport.isSnapshot(p.member().properties()))
          .forEach(p -> applySnapshotFields(updated, p.member().properties(), p.item()));
      changes.add(
          ChangeItemImpl.builder()
              .headers(
                  setVersionPrecondition(
                      storedSet.aspect(), stored, trigger.getAspect(VersionProperties.class)))
              .urn(versionSet)
              .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
              .changeType(ChangeType.UPSERT)
              .recordTemplate(updated)
              .auditStamp(trigger.getAuditStamp())
              .systemMetadata(
                  VersioningSideEffectSupport.systemMetadataFor(versionSet, null, trigger))
              .build(rc.getAspectRetriever()));
      if (target.equals(winner.urn())
          && !pending.containsKey(winner.urn())
          && !Boolean.valueOf(winner.visible()).equals(winner.properties().isIsLatest())) {
        changes.add(otherMemberFlag(winner, winner.visible(), trigger, rc));
      }
      if (current != null
          && pendingPointer == null
          && !Boolean.FALSE.equals(current.properties().isIsLatest())) {
        changes.add(otherMemberFlag(current, false, trigger, rc));
      }
    }
    addFlags(changes, joining, winner, rc);
    return changes;
  }

  /**
   * An explicit flag on every member written in this batch, each keeping its own metadata. The
   * winner is flagged only when visible: with no visible member, no member is flagged latest.
   */
  private static void addFlags(
      @Nonnull List<ChangeMCP> changes,
      @Nonnull List<Pending> joining,
      @Nonnull Member winner,
      @Nonnull RetrieverContext rc) {
    for (final Pending p : joining) {
      changes.add(
          buildIsLatestChange(
              p.member().urn(),
              p.member().properties(),
              winner.visible() && p.member().urn().equals(winner.urn()),
              p.item(),
              rc));
    }
  }

  /** A flag write on a member that was not written in this batch, from its stored aspect. */
  private static ChangeMCP otherMemberFlag(
      @Nonnull Member member,
      boolean isLatest,
      @Nonnull ChangeMCP trigger,
      @Nonnull RetrieverContext rc) {
    final VersionProperties updated =
        new VersionProperties(new DataMap(member.properties().data())).setIsLatest(isLatest);
    return ChangeItemImpl.builder()
        .urn(member.urn())
        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
        .changeType(ChangeType.UPSERT)
        .recordTemplate(updated)
        .auditStamp(trigger.getAuditStamp())
        .systemMetadata(
            VersioningSideEffectSupport.systemMetadataFor(
                member.urn(), member.properties(), trigger))
        .build(rc.getAspectRetriever());
  }

  @Nullable
  private static Status read(
      @Nonnull OperationFingerprint ctx,
      @Nonnull Urn urn,
      @Nonnull String aspectName,
      @Nonnull RetrieverContext rc) {
    final Aspect aspect = rc.getAspectRetriever().getLatestAspectObject(ctx, urn, aspectName);
    return aspect == null ? null : new Status(aspect.data());
  }

  /**
   * Whether this versionProperties write is HEAD's. Once the set exists, its {@code head} decides.
   * In the first snapshot's batch the set doesn't exist yet, so HEAD is the item the snapshot
   * service labels {@code HEAD}; no other writer can create a set with that label as its HEAD.
   */
  private static boolean isHeadWrite(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn entityUrn,
      @Nonnull VersionProperties versionProperties,
      @Nullable VersionSetProperties storedSet) {
    if (storedSet != null) {
      return VersionSnapshotMarker.isHead(entityUrn, storedSet);
    }
    final boolean firstSnapshotBatch = VersionSnapshotWriters.isExempt(operationFingerprint);
    return firstSnapshotBatch && VersionSnapshotMarker.hasHeadLabel(versionProperties);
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
   * @param trigger the versionProperties that triggered the write
   * @return the If-Version-Match header for a snapshot trigger or a HEAD set, none otherwise
   */
  @Nonnull
  private static Map<String, String> setVersionPrecondition(
      @Nonnull SystemAspect storedSetAspect,
      @Nonnull VersionSetProperties storedSet,
      @Nonnull VersionProperties trigger) {
    if (!VersioningSideEffectSupport.isSnapshot(trigger) && !storedSet.hasHead()) {
      return Map.of();
    }
    return Map.of(
        HTTP_HEADER_IF_VERSION_MATCH,
        String.valueOf(ConditionalWriteValidator.resolveAspectVersion(storedSetAspect)));
  }

  /**
   * Whether {@code proposed} becomes the version set's new latest over {@code previousLatest}.
   * Shared with {@code VersionPropertiesAuthorizationValidator} so authorization tracks exactly the
   * entities this side effect rewrites.
   */
  public static boolean supersedes(
      @Nonnull VersionProperties proposed, @Nonnull VersionProperties previousLatest) {
    return proposed.getSortId().compareTo(previousLatest.getSortId()) > 0;
  }

  /**
   * Creates the set for the members joining it in this batch: the key, the set pointing at the
   * winner, and a flag on every joining member. In a first snapshot's batch the set also records
   * HEAD, the naming rule and the label high-water mark, and is created create-only.
   */
  private static List<ChangeMCP> createVersionSet(
      @Nonnull Urn versionSetUrn,
      @Nonnull List<Pending> joining,
      @Nonnull RetrieverContext retrieverContext) {
    final Member winner =
        joining.stream().map(Pending::member).min(VersioningSideEffectSupport.LATEST_FIRST).get();
    final Pending winnerPending =
        joining.stream().filter(p -> p.member().urn().equals(winner.urn())).findFirst().get();
    final ChangeMCP changeMCP = winnerPending.item();
    final Pending firstSnapshot =
        joining.stream()
            .filter(p -> VersioningSideEffectSupport.isSnapshot(p.member().properties()))
            .findFirst()
            .orElse(null);
    // Other rows written here must not carry the snapshot marker of the trigger.
    final SystemMetadata setMetadata =
        VersioningSideEffectSupport.systemMetadataFor(versionSetUrn, null, changeMCP);

    AspectSpec keyAspectSpec =
        retrieverContext
            .getAspectRetriever()
            .getEntityRegistry()
            .getEntitySpec(VERSION_SET_ENTITY_NAME)
            .getKeyAspectSpec();
    RecordTemplate versionSetKey =
        EntityKeyUtils.convertUrnToEntityKey(versionSetUrn, keyAspectSpec);
    ChangeMCP createVersionSetKey =
        ChangeItemImpl.builder()
            .urn(versionSetUrn)
            .aspectName(VERSION_SET_KEY_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(versionSetKey)
            .auditStamp(changeMCP.getAuditStamp())
            .systemMetadata(setMetadata)
            .build(retrieverContext.getAspectRetriever());

    VersionSetProperties versionSetPropertiesWithNewLatest =
        new VersionSetProperties()
            .setVersioningScheme(joining.get(0).member().properties().getVersioningScheme())
            .setLatest(winner.urn());
    if (firstSnapshot != null) {
      // First snapshot: record HEAD, the naming rule and the label high-water mark on the set.
      // HEAD comes from the snapshot's own system metadata, not from the rest of the batch: side
      // effects may run on one item at a time (see AspectsBatchImpl#toUpsertBatchItems).
      final Urn head = VersionSnapshotMarker.headOf(firstSnapshot.item().getSystemMetadata());
      if (head == null) {
        throw new IllegalStateException(
            String.format(
                "First snapshot %s of version set %s does not name its HEAD",
                firstSnapshot.member().urn(), versionSetUrn));
      }
      versionSetPropertiesWithNewLatest.setHead(head);
      if (!winner.visible()) {
        versionSetPropertiesWithNewLatest.setLatest(head);
      }
      joining.stream()
          .filter(p -> VersioningSideEffectSupport.isSnapshot(p.member().properties()))
          .forEach(
              p ->
                  applySnapshotFields(
                      versionSetPropertiesWithNewLatest, p.member().properties(), p.item()));
    }
    // A snapshot creates the set create-only: when two first snapshots race, the loser fails its
    // precondition (retryable) instead of overwriting the winner's set.
    final Map<String, String> createOnly =
        firstSnapshot != null
            ? Map.of(
                HTTP_HEADER_IF_VERSION_MATCH, ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION)
            : Map.of();
    ChangeMCP createVersionSetProperties =
        ChangeItemImpl.builder()
            .headers(createOnly)
            .urn(versionSetUrn)
            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(versionSetPropertiesWithNewLatest)
            .auditStamp(changeMCP.getAuditStamp())
            .systemMetadata(setMetadata)
            .build(retrieverContext.getAspectRetriever());

    final List<ChangeMCP> changes = new ArrayList<>();
    changes.add(createVersionSetKey);
    changes.add(createVersionSetProperties);
    addFlags(changes, joining, winner, retrieverContext);
    return changes;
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

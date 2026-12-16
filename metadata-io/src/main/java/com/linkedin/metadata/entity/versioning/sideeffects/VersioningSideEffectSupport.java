package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SORT_ID_FIELD_NAME;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Shared helpers of the versioning side effects: HEAD and snapshot awareness, and the rule for
 * which version of a set is latest.
 *
 * <p>The latest rule: a set's latest is its highest visible version that is not the set's live
 * entity (HEAD). Visible means not soft-deleted and not in a lifecycle stage that hides it from
 * search. Versions order by sortId, then URN, both descending. When no version is visible, a set
 * without a HEAD names its highest version overall, which is then flagged not latest; a set with a
 * HEAD keeps its pointer.
 */
public final class VersioningSideEffectSupport {

  private VersioningSideEffectSupport() {}

  private static final String LIFECYCLE_STAGE_TYPE_INFO_ASPECT_NAME = "lifecycleStageTypeInfo";

  /** Page size of the set walk in {@link #findLatest}. */
  static final int FIND_LATEST_PAGE_SIZE = 100;

  /**
   * Every member of a set, hidden and soft-deleted ones included, uncached: the walk decides
   * visibility from the primary store, not from the index.
   */
  private static final SearchFlags ALL_MEMBERS_FLAGS =
      new SearchFlags()
          .setFulltext(false)
          .setSkipCache(true)
          .setSkipAggregates(true)
          .setSkipHighlighting(true)
          .setIncludeSoftDeleted(true)
          .setIncludeRestricted(false)
          .setFilterNonLatestVersions(false)
          .setIncludeHiddenLifecycleStages(true);

  /**
   * A version of a set as the latest rule sees it.
   *
   * @param urn the version
   * @param properties its versionProperties (stored, or as written in this batch)
   * @param visible whether default search shows it, apart from its isLatest flag
   */
  public record Member(@Nonnull Urn urn, @Nonnull VersionProperties properties, boolean visible) {}

  /** Highest first: sortId descending, then URN descending. */
  public static final Comparator<Member> ORDER =
      Comparator.comparing((Member m) -> m.properties().getSortId())
          .thenComparing(m -> m.urn().toString())
          .reversed();

  /** The rule's ranking: visible members first, each group in {@link #ORDER}. */
  public static final Comparator<Member> LATEST_FIRST =
      Comparator.comparing((Member m) -> !m.visible()).thenComparing(ORDER);

  /**
   * True when {@code vp} belongs to a version snapshot.
   *
   * @param vp versionProperties of an entity, or null when it has none
   */
  public static boolean isSnapshot(@Nullable VersionProperties vp) {
    return vp != null && Boolean.TRUE.equals(vp.isIsSnapshot());
  }

  /**
   * System metadata for a write the side effect makes on {@code target}. The trigger's marker and
   * hints must not leak onto other URNs (the marker's value is the trigger's own URN); a target
   * that is itself a snapshot gets its own marker so its row stays marked, including when the
   * trigger is another aspect of the same snapshot (a lifecycle status change) that carries none.
   */
  @Nonnull
  public static SystemMetadata systemMetadataFor(
      @Nonnull Urn target, @Nullable VersionProperties targetVp, @Nonnull ChangeMCP trigger) {
    final SystemMetadata triggerMetadata = trigger.getSystemMetadata();
    if (trigger.getUrn().equals(target)
        && (!isSnapshot(targetVp)
            || VersionSnapshotMarker.isSnapshotWrite(target, triggerMetadata))) {
      return triggerMetadata;
    }
    final SystemMetadata copy;
    try {
      copy =
          triggerMetadata == null
              ? new SystemMetadata()
              : new SystemMetadata(triggerMetadata.data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
    VersionSnapshotMarker.strip(copy);
    if (copy.hasProperties()) {
      final StringMap properties = new StringMap(copy.getProperties());
      properties.remove(VersionSnapshotMarker.NAMING_HINT_KEY);
      properties.remove(VersionSnapshotMarker.EXPECTED_LATEST_KEY);
      copy.setProperties(properties);
    }
    if (isSnapshot(targetVp)) {
      VersionSnapshotMarker.mark(copy, target);
    }
    return copy;
  }

  /** A copy of the stored set properties (keeps head, urnKeyField, lastServerLabel, custom). */
  @Nonnull
  public static VersionSetProperties copyOf(@Nonnull VersionSetProperties properties) {
    try {
      return new VersionSetProperties(properties.data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The numeric value of a server-assigned label, or null when the label isn't an integer. */
  @Nullable
  public static Long serverLabel(@Nonnull VersionProperties vp) {
    try {
      return Long.parseLong(vp.getVersion().getVersionTag());
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /**
   * Whether this versionProperties write is HEAD's. Once the set exists, its {@code head} decides.
   * In the first snapshot's batch the set doesn't exist yet, so HEAD is the item the snapshot
   * service labels {@code HEAD}; no other writer can create a set with that label as its HEAD.
   */
  public static boolean isHeadWrite(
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

  /** True when the operation is a rollback (its validation context marks rollback deletion). */
  public static boolean isRollback(@Nullable OperationFingerprint operationFingerprint) {
    return operationFingerprint instanceof OperationContext opContext
        && opContext.getValidationContext() != null
        && opContext.getValidationContext().isRollbackDeletion();
  }

  /** The versionProperties the write replaces, or null when the entity had none. */
  @Nullable
  public static VersionProperties previousVersionProperties(@Nonnull ChangeMCP item) {
    final RecordTemplate previous = item.getPreviousRecordTemplate();
    return previous == null ? null : new VersionProperties(previous.data());
  }

  /**
   * Whether a version with this status is visible: not soft-deleted and not in a stage hidden from
   * search. A failed stage read propagates.
   *
   * @param stageCache visibility of stages already read in this decision
   */
  public static boolean isVisible(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nullable Status status,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    if (status == null) {
      return true;
    }
    if (status.isRemoved()) {
      return false;
    }
    return !isHiddenStage(
        operationFingerprint,
        status.hasLifecycleStage() ? status.getLifecycleStage() : null,
        retrieverContext,
        stageCache);
  }

  public static boolean isVisible(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nullable Status status,
      @Nonnull RetrieverContext retrieverContext) {
    return isVisible(operationFingerprint, status, retrieverContext, new HashMap<>());
  }

  /**
   * Whether the stage hides versions from search. A stage without stored settings (or with none at
   * all) does not. A failed read propagates, so the write fails and can be retried instead of
   * treating a hidden version as visible.
   */
  public static boolean isHiddenStage(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nullable Urn stage,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    if (stage == null) {
      return false;
    }
    final Boolean cached = stageCache.get(stage);
    if (cached != null) {
      return cached;
    }
    final Aspect stored =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(
                operationFingerprint, stage, LIFECYCLE_STAGE_TYPE_INFO_ASPECT_NAME);
    final LifecycleStageTypeInfo info =
        stored == null ? null : new LifecycleStageTypeInfo(stored.data());
    final boolean hidden =
        info != null
            && info.hasSettings()
            && Boolean.TRUE.equals(info.getSettings().isHideInSearch());
    stageCache.put(stage, hidden);
    return hidden;
  }

  public static boolean isHiddenStage(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nullable Urn stage,
      @Nonnull RetrieverContext retrieverContext) {
    return isHiddenStage(operationFingerprint, stage, retrieverContext, new HashMap<>());
  }

  /**
   * The stored members of {@code set} among {@code urns}, in one read. A URN without
   * versionProperties, or whose versionProperties name another set, is left out. A URN in {@code
   * pendingStatus} is judged by that status (written in this batch) instead of its stored one.
   */
  @Nonnull
  public static List<Member> readMembers(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull Collection<Urn> urns,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    if (urns.isEmpty()) {
      return List.of();
    }
    final Map<Urn, Map<String, Aspect>> stored =
        AspectRetriever.getLatestAspectObjectsAcrossEntityTypes(
            retrieverContext.getAspectRetriever(),
            operationFingerprint,
            new LinkedHashSet<>(urns),
            Set.of(VERSION_PROPERTIES_ASPECT_NAME, STATUS_ASPECT_NAME));
    final List<Member> members = new ArrayList<>();
    for (Urn urn : urns) {
      final Map<String, Aspect> aspects = stored.getOrDefault(urn, Map.of());
      final Aspect vp = aspects.get(VERSION_PROPERTIES_ASPECT_NAME);
      if (vp == null) {
        continue;
      }
      final VersionProperties properties = new VersionProperties(vp.data());
      if (!set.equals(properties.getVersionSet())) {
        continue;
      }
      final Aspect storedStatus = aspects.get(STATUS_ASPECT_NAME);
      final Status status =
          pendingStatus.containsKey(urn)
              ? pendingStatus.get(urn)
              : storedStatus == null ? null : new Status(storedStatus.data());
      members.add(
          new Member(
              urn,
              properties,
              isVisible(operationFingerprint, status, retrieverContext, stageCache)));
    }
    return members;
  }

  /** {@link #readMembers} for one URN; null when it is not a stored member of {@code set}. */
  @Nullable
  public static Member readMember(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull Urn urn,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    final List<Member> members =
        readMembers(
            operationFingerprint, set, List.of(urn), pendingStatus, retrieverContext, stageCache);
    return members.isEmpty() ? null : members.get(0);
  }

  /**
   * The member of {@code set} the latest rule ranks first ({@link #LATEST_FIRST}), apart from
   * {@code excluded}. Walks the whole set in the index (hidden and soft-deleted members included)
   * and confirms each page from the primary store, so a member whose index entry is stale (moved to
   * another set, unversioned) is dropped and visibility comes from stored status.
   *
   * @param entityType the set's entity type
   * @param excluded URNs not to consider (the batch's own members, members leaving, HEAD)
   */
  @Nonnull
  public static Optional<Member> findLatest(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull String entityType,
      @Nonnull Set<Urn> excluded,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    Member best = null;
    String scrollId = null;
    do {
      final ScrollResult page =
          retrieverContext
              .getSearchRetriever()
              .scroll(
                  List.of(entityType),
                  QueryUtils.newFilter(
                      CriterionUtils.buildCriterion(
                          VERSION_SET_FIELD_NAME, Condition.EQUAL, set.toString())),
                  scrollId,
                  FIND_LATEST_PAGE_SIZE,
                  List.of(
                      new SortCriterion()
                          .setField(VERSION_SORT_ID_FIELD_NAME)
                          .setOrder(SortOrder.DESCENDING),
                      new SortCriterion().setField("urn").setOrder(SortOrder.DESCENDING)),
                  ALL_MEMBERS_FLAGS);
      if (page == null || page.getEntities() == null || page.getEntities().isEmpty()) {
        break;
      }
      final Set<Urn> hits = new LinkedHashSet<>();
      for (SearchEntity hit : page.getEntities()) {
        if (!excluded.contains(hit.getEntity())) {
          hits.add(hit.getEntity());
        }
      }
      for (Member member :
          readMembers(
              operationFingerprint, set, hits, pendingStatus, retrieverContext, stageCache)) {
        if (best == null || LATEST_FIRST.compare(member, best) < 0) {
          best = member;
        }
      }
      scrollId = page.getScrollId();
    } while (scrollId != null);
    return Optional.ofNullable(best);
  }

  /**
   * The sets that {@code VersionPropertiesSideEffect} decides for this batch: the set of every
   * versionProperties write that is not HEAD's, and the previous set of every member leaving one.
   * {@code LifecycleVersionSideEffect} leaves these sets alone, so each set is decided once.
   */
  @Nonnull
  public static Set<Urn> setsDecidedByVersionProperties(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends ChangeMCP> batch,
      @Nonnull RetrieverContext retrieverContext) {
    final Map<Urn, ChangeMCP> writes = lastVersionPropertiesWrites(batch);
    final Set<Urn> decided = new LinkedHashSet<>();
    final Map<Urn, Optional<VersionSetProperties>> storedSets = new HashMap<>();
    for (ChangeMCP item : writes.values()) {
      final VersionProperties proposed = item.getAspect(VersionProperties.class);
      if (proposed == null) {
        continue;
      }
      final VersionSetProperties storedSet =
          storedSets
              .computeIfAbsent(
                  proposed.getVersionSet(),
                  set ->
                      Optional.ofNullable(
                              storedSetAspect(operationFingerprint, set, retrieverContext))
                          .map(VersioningSideEffectSupport::setPropertiesOf))
              .orElse(null);
      if (isHeadWrite(operationFingerprint, item.getUrn(), proposed, storedSet)) {
        continue;
      }
      decided.add(proposed.getVersionSet());
      final VersionProperties previous = previousVersionProperties(item);
      if (previous != null
          && previous.hasVersionSet()
          && !previous.getVersionSet().equals(proposed.getVersionSet())) {
        decided.add(previous.getVersionSet());
      }
    }
    return decided;
  }

  /** The last versionProperties write per URN in the batch: it is what the URN ends up with. */
  @Nonnull
  static Map<Urn, ChangeMCP> lastVersionPropertiesWrites(
      @Nonnull Collection<? extends ChangeMCP> batch) {
    final Map<Urn, ChangeMCP> writes = new LinkedHashMap<>();
    for (ChangeMCP item : batch) {
      if (VERSION_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())) {
        writes.remove(item.getUrn());
        writes.put(item.getUrn(), item);
      }
    }
    return writes;
  }

  /** The stored versionSetProperties row of {@code set}, or null. */
  @Nullable
  static SystemAspect storedSetAspect(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext
        .getAspectRetriever()
        .getLatestSystemAspect(operationFingerprint, set, VERSION_SET_PROPERTIES_ASPECT_NAME);
  }

  @Nonnull
  static VersionSetProperties setPropertiesOf(@Nonnull SystemAspect storedSet) {
    return RecordUtils.toRecordTemplate(
        VersionSetProperties.class, storedSet.getRecordTemplate().data());
  }

  /**
   * After a rollback restored {@code member}'s versionProperties, its status, or its set's pointer,
   * re-sends the member's versionProperties (without isLatest, which a proposal may not carry) so
   * the latest rule re-decides its set in a transaction of its own. Rollback restores rows one at a
   * time and runs no in-transaction side effect, so without this a rolled-back run can leave two
   * versions latest, or none visible.
   *
   * <p>Only for sets without a HEAD: rollback can't remove a HEAD set's own rows, and snapshots are
   * read-only, so they are never re-sent.
   *
   * @param runId run id of the restored row; the re-send keeps the row owned by that run, so a
   *     later rollback of the same run still removes it
   * @return the re-send, or empty when the member's set has a HEAD, doesn't exist, or the member is
   *     a snapshot
   */
  @Nonnull
  public static Optional<MCPItem> rollbackResend(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn member,
      @Nonnull VersionProperties properties,
      @Nullable String runId,
      @Nullable AuditStamp auditStamp,
      @Nonnull RetrieverContext retrieverContext) {
    if (isSnapshot(properties) || !properties.hasVersionSet()) {
      return Optional.empty();
    }
    final SystemAspect storedSet =
        storedSetAspect(operationFingerprint, properties.getVersionSet(), retrieverContext);
    if (storedSet == null || setPropertiesOf(storedSet).hasHead()) {
      return Optional.empty();
    }
    final VersionProperties resent;
    try {
      resent = new VersionProperties(properties.data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
    resent.removeIsLatest();
    final SystemMetadata systemMetadata =
        new SystemMetadata().setLastObserved(System.currentTimeMillis());
    if (runId != null) {
      systemMetadata.setRunId(runId);
    }
    return Optional.of(
        ChangeItemImpl.builder()
            .urn(member)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(resent)
            .auditStamp(auditStamp == null ? AuditStampUtils.createDefaultAuditStamp() : auditStamp)
            .systemMetadata(systemMetadata)
            .build(retrieverContext.getAspectRetriever()));
  }
}

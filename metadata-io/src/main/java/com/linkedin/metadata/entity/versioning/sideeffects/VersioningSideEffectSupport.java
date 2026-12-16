package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_SORT_ID_FIELD_NAME;

import com.datahub.context.OperationFingerprint;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Shared helpers of the versioning side effects: HEAD and snapshot awareness, and the rule that
 * decides a version set's latest member.
 *
 * <p>The rule: a member is visible unless soft-deleted or in a lifecycle stage that hides it in
 * search. Members are ordered by higher {@code sortId}, then by the larger URN. The latest is the
 * first visible member; with none visible, a set with a HEAD names HEAD and any other set names its
 * first member, unflagged. HEAD is never a candidate. The index finds and orders members, and a
 * database read confirms each one, because the index lags writes.
 */
public final class VersioningSideEffectSupport {

  private static final String LIFECYCLE_STAGE_TYPE_INFO_ASPECT = "lifecycleStageTypeInfo";
  private static final int PAGE_SIZE = 100;
  private static final Set<String> MEMBER_ASPECTS =
      Set.of(VERSION_PROPERTIES_ASPECT_NAME, STATUS_ASPECT_NAME);

  private static final SearchFlags ALL_MEMBERS_FLAGS =
      new SearchFlags()
          .setFulltext(false)
          .setSkipCache(true)
          .setSkipAggregates(true)
          .setSkipHighlighting(true)
          .setIncludeSoftDeleted(true)
          .setIncludeHiddenLifecycleStages(true)
          .setFilterNonLatestVersions(false);

  // Same order as ORDER, so each page continues where the previous one stopped.
  private static final List<SortCriterion> INDEX_ORDER =
      ImmutableList.of(
          new SortCriterion().setField(VERSION_SORT_ID_FIELD_NAME).setOrder(SortOrder.DESCENDING),
          new SortCriterion().setField("urn").setOrder(SortOrder.DESCENDING));

  /** A member of a version set, with the versionProperties the decision uses. */
  public record Member(@Nonnull Urn urn, @Nonnull VersionProperties properties, boolean visible) {}

  /** Higher sortId first; on equal sortId, the larger URN string first. */
  public static final Comparator<Member> ORDER =
      Comparator.comparing((Member m) -> m.properties().getSortId())
          .thenComparing(m -> m.urn().toString())
          .reversed();

  /** The latest of several candidates: visible before hidden, then {@link #ORDER}. */
  public static final Comparator<Member> LATEST_FIRST =
      Comparator.comparing((Member m) -> !m.visible()).thenComparing(ORDER);

  private VersioningSideEffectSupport() {}

  /** A member is visible unless soft-deleted or in a lifecycle stage that hides it in search. */
  public static boolean isVisible(
      @Nonnull OperationFingerprint ctx, @Nullable Status status, @Nonnull RetrieverContext rc) {
    if (status == null) {
      return true;
    }
    if (Boolean.TRUE.equals(status.isRemoved())) {
      return false;
    }
    return !status.hasLifecycleStage() || !isHiddenStage(ctx, status.getLifecycleStage(), rc);
  }

  /**
   * Whether the stage hides its entities in search. A failed lookup is not caught: guessing "not
   * hidden" would promote a draft and take the published version out of default search, so the
   * write fails and the caller retries instead.
   */
  public static boolean isHiddenStage(
      @Nonnull OperationFingerprint ctx, @Nullable Urn stage, @Nonnull RetrieverContext rc) {
    if (stage == null) {
      return false;
    }
    final Aspect aspect =
        rc.getAspectRetriever().getLatestAspectObject(ctx, stage, LIFECYCLE_STAGE_TYPE_INFO_ASPECT);
    if (aspect == null) {
      return false;
    }
    final LifecycleStageTypeInfo info = new LifecycleStageTypeInfo(aspect.data());
    return info.getSettings() != null && info.getSettings().isHideInSearch();
  }

  /**
   * The first visible member of the set in {@link #ORDER}; if none is visible, the first member
   * overall with {@code visible=false}. Empty when the set has no other member. Members in {@code
   * excluded} are skipped (HEAD, members decided from this batch's own writes, members that left).
   * {@code pendingStatus} overrides the stored status of members written in this batch.
   */
  @Nonnull
  public static Optional<Member> findLatest(
      @Nonnull OperationFingerprint ctx,
      @Nonnull Urn versionSet,
      @Nonnull String entityType,
      @Nonnull Set<Urn> excluded,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext rc) {
    final Map<Urn, Boolean> stages = new HashMap<>();
    Member firstHidden = null;
    String scrollId = null;
    do {
      final ScrollResult page = scroll(versionSet, entityType, scrollId, rc);
      if (page == null || page.getEntities() == null || page.getEntities().isEmpty()) {
        break;
      }
      final Set<Urn> urns = new LinkedHashSet<>();
      for (final SearchEntity entity : page.getEntities()) {
        if (!excluded.contains(entity.getEntity())) {
          urns.add(entity.getEntity());
        }
      }
      for (final Member member : readMembers(ctx, versionSet, urns, pendingStatus, stages, rc)) {
        if (member.visible()) {
          return Optional.of(member);
        }
        if (firstHidden == null) {
          firstHidden = member;
        }
      }
      scrollId = page.getScrollId();
    } while (scrollId != null);
    return Optional.ofNullable(firstHidden);
  }

  /**
   * The stored member, or null when {@code urn} is not a member of the set. {@code pendingStatus}
   * overrides its stored status when it is written in this batch.
   */
  @Nullable
  public static Member readMember(
      @Nonnull OperationFingerprint ctx,
      @Nonnull Urn versionSet,
      @Nonnull Urn urn,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext rc) {
    final List<Member> members =
        readMembers(ctx, versionSet, Set.of(urn), pendingStatus, new HashMap<>(), rc);
    return members.isEmpty() ? null : members.get(0);
  }

  /** One batched database read; index hits that left the set or have no versionProperties drop. */
  private static List<Member> readMembers(
      OperationFingerprint ctx,
      Urn versionSet,
      Set<Urn> urns,
      Map<Urn, Status> pendingStatus,
      Map<Urn, Boolean> stages,
      RetrieverContext rc) {
    if (urns.isEmpty()) {
      return List.of();
    }
    final Map<Urn, Map<String, Aspect>> stored =
        rc.getAspectRetriever().getLatestAspectObjects(ctx, urns, MEMBER_ASPECTS);
    final List<Member> members = new ArrayList<>();
    for (final Urn urn : urns) {
      final Map<String, Aspect> aspects = stored.getOrDefault(urn, Map.of());
      final Aspect vpAspect = aspects.get(VERSION_PROPERTIES_ASPECT_NAME);
      if (vpAspect == null) {
        continue;
      }
      final VersionProperties vp = new VersionProperties(vpAspect.data());
      if (!versionSet.equals(vp.getVersionSet())) {
        continue;
      }
      Status status = pendingStatus.get(urn);
      if (status == null && aspects.containsKey(STATUS_ASPECT_NAME)) {
        status = new Status(aspects.get(STATUS_ASPECT_NAME).data());
      }
      members.add(new Member(urn, vp, isVisibleCached(ctx, status, stages, rc)));
    }
    members.sort(ORDER);
    return members;
  }

  private static boolean isVisibleCached(
      OperationFingerprint ctx, Status status, Map<Urn, Boolean> stages, RetrieverContext rc) {
    if (status == null) {
      return true;
    }
    if (Boolean.TRUE.equals(status.isRemoved())) {
      return false;
    }
    return !status.hasLifecycleStage()
        || !stages.computeIfAbsent(
            status.getLifecycleStage(), stage -> isHiddenStage(ctx, stage, rc));
  }

  private static ScrollResult scroll(
      Urn versionSet, String entityType, @Nullable String scrollId, RetrieverContext rc) {
    return rc.getSearchRetriever()
        .scroll(
            ImmutableList.of(entityType),
            QueryUtils.newFilter(
                CriterionUtils.buildCriterion(
                    VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSet.toString())),
            scrollId,
            PAGE_SIZE,
            INDEX_ORDER,
            ALL_MEMBERS_FLAGS);
  }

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
      copy.setProperties(properties);
    }
    if (isSnapshot(targetVp)) {
      VersionSnapshotMarker.mark(copy, target);
    }
    return copy;
  }

  /** The versionProperties the item replaces, or null when it has none. */
  @Nullable
  public static VersionProperties previousVersionProperties(@Nonnull ChangeMCP item) {
    final RecordTemplate previous = item.getPreviousRecordTemplate();
    return previous == null ? null : new VersionProperties(previous.data());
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
}

package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SORT_ID_FIELD_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.versioning.AlphanumericSortIdGenerator;
import com.linkedin.metadata.entity.versioning.validation.VersionSetPropertiesValidator;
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
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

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
@Slf4j
public final class VersioningSideEffectSupport {

  private VersioningSideEffectSupport() {}

  private static final String LIFECYCLE_STAGE_TYPE_INFO_ASPECT_NAME = "lifecycleStageTypeInfo";

  /** Counter of post-commit repairs of a set's latest that failed and wrote nothing. */
  public static final String REPAIR_FAILED_METRIC = "version_set_latest_repair_failed";

  /** Page size of the set queries in {@link #findLatest} and {@link #scanMembers}. */
  static final int FIND_LATEST_PAGE_SIZE = 100;

  /** Counts {@link #findLatest} calls whose visible-members query needed more than one page. */
  static final String FIND_LATEST_MULTI_PAGE_METRIC = "version_set_find_latest_multi_page";

  /**
   * Every member of a set, hidden and soft-deleted ones included, uncached: visibility is decided
   * from the primary store, not from the index.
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

  /** {@link #ALL_MEMBERS_FLAGS} that also return each hit's indexed sortId. */
  private static final SearchFlags ALL_MEMBERS_WITH_SORT_ID_FLAGS =
      new SearchFlags()
          .setFulltext(false)
          .setSkipCache(true)
          .setSkipAggregates(true)
          .setSkipHighlighting(true)
          .setIncludeSoftDeleted(true)
          .setIncludeRestricted(false)
          .setFilterNonLatestVersions(false)
          .setIncludeHiddenLifecycleStages(true)
          .setFetchExtraFields(new StringArray(VERSION_SORT_ID_FIELD_NAME));

  /**
   * The members default search shows (not soft-deleted, not in a hidden stage), apart from their
   * isLatest flag, uncached. Each hit is still confirmed from the primary store.
   */
  private static final SearchFlags VISIBLE_MEMBERS_FLAGS =
      new SearchFlags()
          .setFulltext(false)
          .setSkipCache(true)
          .setSkipAggregates(true)
          .setSkipHighlighting(true)
          .setIncludeSoftDeleted(false)
          .setIncludeRestricted(false)
          .setFilterNonLatestVersions(false)
          .setIncludeHiddenLifecycleStages(false);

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

  /**
   * Whether a status write can change its entity's visibility: its soft delete or its lifecycle
   * stage differs from the status it replaces. Nothing else in a status decides a latest.
   *
   * @param previous the status replaced, or null when there was none
   * @param next the status written, or null when it is removed
   */
  public static boolean visibilityFieldsChanged(@Nullable Status previous, @Nullable Status next) {
    return removed(previous) != removed(next) || !Objects.equals(stageOf(previous), stageOf(next));
  }

  private static boolean removed(@Nullable Status status) {
    return status != null && status.isRemoved();
  }

  @Nullable
  private static Urn stageOf(@Nullable Status status) {
    return status != null && status.hasLifecycleStage() ? status.getLifecycleStage() : null;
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
    final Map<Urn, Map<String, Aspect>> stored =
        readStored(
            operationFingerprint,
            set,
            urns,
            Set.of(VERSION_PROPERTIES_ASPECT_NAME, STATUS_ASPECT_NAME),
            retrieverContext);
    final List<Member> members = new ArrayList<>();
    for (Map.Entry<Urn, Map<String, Aspect>> entry : stored.entrySet()) {
      final Urn urn = entry.getKey();
      final Map<String, Aspect> aspects = entry.getValue();
      final VersionProperties properties =
          new VersionProperties(aspects.get(VERSION_PROPERTIES_ASPECT_NAME).data());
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

  /**
   * The stored {@code aspectNames} of those {@code urns} that are members of {@code set}, in one
   * read, keyed in the order of {@code urns}. A URN without versionProperties, or whose
   * versionProperties name another set, is left out.
   */
  @Nonnull
  private static Map<Urn, Map<String, Aspect>> readStored(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull Collection<Urn> urns,
      @Nonnull Set<String> aspectNames,
      @Nonnull RetrieverContext retrieverContext) {
    if (urns.isEmpty()) {
      return Map.of();
    }
    final Map<Urn, Map<String, Aspect>> stored =
        AspectRetriever.getLatestAspectObjectsAcrossEntityTypes(
            retrieverContext.getAspectRetriever(),
            operationFingerprint,
            new LinkedHashSet<>(urns),
            aspectNames);
    final Map<Urn, Map<String, Aspect>> members = new LinkedHashMap<>();
    for (Urn urn : urns) {
      final Map<String, Aspect> aspects = stored.getOrDefault(urn, Map.of());
      final Aspect vp = aspects.get(VERSION_PROPERTIES_ASPECT_NAME);
      if (vp != null && set.equals(new VersionProperties(vp.data()).getVersionSet())) {
        members.put(urn, aspects);
      }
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
   * {@code excluded}, read index-first: the members default search shows, highest first, stopping
   * at the first page with a member the primary store confirms visible. Only when there is none,
   * and {@code includeHidden}, one page of every member, highest first: when nothing is visible a
   * set without a HEAD names its highest member. Every hit is confirmed from the primary store, so
   * a member whose index entry is stale (moved to another set, unversioned, hidden) is dropped or
   * judged by its stored status.
   *
   * @param entityType the set's entity type
   * @param excluded URNs not to consider (the batch's own members, members leaving, HEAD)
   * @param includeHidden whether to fall back to hidden members when none is visible
   */
  @Nonnull
  public static Optional<Member> findLatest(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull String entityType,
      @Nonnull Set<Urn> excluded,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache,
      boolean includeHidden) {
    final Scan visible =
        scan(
            operationFingerprint,
            set,
            entityType,
            excluded,
            pendingStatus,
            retrieverContext,
            stageCache,
            VISIBLE_MEMBERS_FLAGS,
            Integer.MAX_VALUE,
            true,
            IGNORE_MEMBER);
    if (visible.pages() > 1 && operationFingerprint instanceof OperationContext opContext) {
      opContext
          .getMetricUtils()
          .ifPresent(
              metrics ->
                  metrics.increment(
                      VersioningSideEffectSupport.class, FIND_LATEST_MULTI_PAGE_METRIC, 1));
    }
    if (visible.best() != null && visible.best().visible()) {
      return Optional.of(visible.best());
    }
    if (!includeHidden) {
      return Optional.empty();
    }
    return Optional.ofNullable(
        scan(
                operationFingerprint,
                set,
                entityType,
                excluded,
                pendingStatus,
                retrieverContext,
                stageCache,
                ALL_MEMBERS_FLAGS,
                1,
                false,
                IGNORE_MEMBER)
            .best());
  }

  /**
   * {@link #findLatest} over every member of {@code set}: walks the whole set in the index (hidden
   * and soft-deleted members included) and confirms each page from the primary store. For callers
   * that must see every member, such as a repair of the whole set; a write decides with {@link
   * #findLatest}.
   */
  @Nonnull
  public static Optional<Member> scanMembers(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull String entityType,
      @Nonnull Set<Urn> excluded,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    return Optional.ofNullable(
        scan(
                operationFingerprint,
                set,
                entityType,
                excluded,
                pendingStatus,
                retrieverContext,
                stageCache,
                ALL_MEMBERS_FLAGS,
                Integer.MAX_VALUE,
                false,
                IGNORE_MEMBER)
            .best());
  }

  private static final Consumer<Member> IGNORE_MEMBER = member -> {};

  /** The best member a scan found, and how many pages it read. */
  private record Scan(@Nullable Member best, int pages) {}

  /**
   * Scrolls the members of {@code set} the flags select, highest first, and confirms each page from
   * the primary store.
   *
   * @param maxPages pages to read at most
   * @param stopAtVisible stop after the first page that has a confirmed visible member
   * @param sink receives every confirmed member, page by page
   */
  @Nonnull
  private static Scan scan(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull String entityType,
      @Nonnull Set<Urn> excluded,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache,
      @Nonnull SearchFlags flags,
      int maxPages,
      boolean stopAtVisible,
      @Nonnull Consumer<Member> sink) {
    Member best = null;
    String scrollId = null;
    int pages = 0;
    do {
      final ScrollResult page = scrollMembers(set, entityType, scrollId, flags, retrieverContext);
      pages++;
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
        sink.accept(member);
        if (best == null || LATEST_FIRST.compare(member, best) < 0) {
          best = member;
        }
      }
      if (stopAtVisible && best != null && best.visible()) {
        break;
      }
      scrollId = page.getScrollId();
    } while (scrollId != null && pages < maxPages);
    return new Scan(best, pages);
  }

  /**
   * The highest sortId in the generated 8-letter form that {@code set} holds or the index still
   * shows for it, hidden and soft-deleted members included: the floor for the next version's
   * sortId. Walks the set in the index, highest first, and reads each page's versionProperties from
   * the primary store. Both the stored sortIds of confirmed members and the indexed sortIds of
   * every hit count, so a version deleted or moved a moment ago, whose document the index still
   * lists, is never given away again (the duplicate check reads the index too). Stops at the first
   * page with a match. A sortId in another form (ingested by a client) is skipped.
   *
   * @param entityType the set's entity type
   * @return empty when neither storage nor the index has such a sortId for the set
   */
  @Nonnull
  public static Optional<String> highestSortId(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull String entityType,
      @Nonnull RetrieverContext retrieverContext) {
    String scrollId = null;
    do {
      final ScrollResult page =
          scrollMembers(
              set, entityType, scrollId, ALL_MEMBERS_WITH_SORT_ID_FLAGS, retrieverContext);
      if (page == null || page.getEntities() == null || page.getEntities().isEmpty()) {
        break;
      }
      final Set<Urn> hits = new LinkedHashSet<>();
      page.getEntities().forEach(hit -> hits.add(hit.getEntity()));
      final Stream<String> stored =
          readStored(
                  operationFingerprint,
                  set,
                  hits,
                  Set.of(VERSION_PROPERTIES_ASPECT_NAME),
                  retrieverContext)
              .values()
              .stream()
              .map(
                  aspects ->
                      new VersionProperties(aspects.get(VERSION_PROPERTIES_ASPECT_NAME).data()))
              .map(VersionProperties::getSortId);
      final Stream<String> indexed =
          page.getEntities().stream()
              .map(VersioningSideEffectSupport::indexedSortId)
              .filter(Objects::nonNull);
      final Optional<String> highest =
          Stream.concat(stored, indexed)
              .filter(AlphanumericSortIdGenerator::isGenerated)
              .max(Comparator.naturalOrder());
      if (highest.isPresent()) {
        return highest;
      }
      scrollId = page.getScrollId();
    } while (scrollId != null);
    return Optional.empty();
  }

  /** The sortId the index holds for {@code hit}, when the scroll fetched it; else null. */
  @Nullable
  private static String indexedSortId(@Nonnull SearchEntity hit) {
    final StringMap extraFields = hit.getExtraFields();
    final String value = extraFields == null ? null : extraFields.get(VERSION_SORT_ID_FIELD_NAME);
    // Fetched fields come JSON-encoded; a generated sortId needs no escaping.
    if (value != null && value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
      return value.substring(1, value.length() - 1);
    }
    return value;
  }

  /**
   * Every confirmed member of {@code set} apart from {@code excluded}, each once: the same walk as
   * {@link #scanMembers}, to the end of the set.
   *
   * @param entityType the set's entity type
   */
  @Nonnull
  public static List<Member> listMembers(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull String entityType,
      @Nonnull Set<Urn> excluded,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    final Map<Urn, Member> members = new LinkedHashMap<>();
    scan(
        operationFingerprint,
        set,
        entityType,
        excluded,
        Map.of(),
        retrieverContext,
        stageCache,
        ALL_MEMBERS_FLAGS,
        Integer.MAX_VALUE,
        false,
        member -> members.putIfAbsent(member.urn(), member));
    return new ArrayList<>(members.values());
  }

  /**
   * What a whole-set repair must write so a classic set follows the latest rule.
   *
   * @param winner the member the rule ranks first
   * @param target the pointer the set must have (the winner)
   * @param pointerWrong whether the stored pointer differs from {@code target}
   * @param winnerFlagWrong whether the winner's stored isLatest differs from its visibility
   * @param wrongFlags members other than the winner whose stored isLatest isn't explicitly false
   */
  public record RepairPlan(
      @Nonnull Urn versionSet,
      @Nonnull Member winner,
      @Nonnull Urn target,
      boolean pointerWrong,
      boolean winnerFlagWrong,
      @Nonnull List<Member> wrongFlags) {
    public boolean isEmpty() {
      return !pointerWrong && !winnerFlagWrong && wrongFlags.isEmpty();
    }
  }

  /**
   * What a stored classic set needs so it follows the latest rule, from storage alone: the rule's
   * winner over every member (and the stored pointer when the index doesn't know it yet), the
   * pointer on the winner, and an explicit isLatest on every member, true only on a visible winner.
   * A pointer at a non-member (gone, or another set's version) is never a candidate. A failed stage
   * read propagates.
   *
   * @param stored the set's stored properties
   * @param entityType the set's entity type
   * @return empty for a set with a HEAD (never planned) or with no member left; a plan that {@link
   *     RepairPlan#isEmpty() is empty} when the set is healthy
   */
  @Nonnull
  public static Optional<RepairPlan> planRepair(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull VersionSetProperties stored,
      @Nonnull String entityType,
      @Nonnull RetrieverContext retrieverContext) {
    if (stored.hasHead()) {
      return Optional.empty();
    }
    final Map<Urn, Boolean> stageCache = new HashMap<>();
    final Map<Urn, Member> members = new LinkedHashMap<>();
    listMembers(operationFingerprint, set, entityType, Set.of(), retrieverContext, stageCache)
        .forEach(m -> members.put(m.urn(), m));
    final Urn pointer = stored.hasLatest() ? stored.getLatest() : null;
    if (pointer != null && !members.containsKey(pointer)) {
      final Member current =
          readMember(operationFingerprint, set, pointer, Map.of(), retrieverContext, stageCache);
      if (current != null) {
        members.put(pointer, current);
      }
    }
    if (members.isEmpty()) {
      return Optional.empty();
    }
    final Member winner = members.values().stream().min(LATEST_FIRST).get();
    final List<Member> wrongFlags =
        members.values().stream()
            .filter(m -> !m.urn().equals(winner.urn()))
            .filter(m -> flagDiffers(m, false))
            .toList();
    return Optional.of(
        new RepairPlan(
            set,
            winner,
            winner.urn(),
            !winner.urn().equals(pointer),
            flagDiffers(winner, winner.visible()),
            wrongFlags));
  }

  /** One page of the walk over the members of {@code set} the flags select, highest first. */
  @Nullable
  private static ScrollResult scrollMembers(
      @Nonnull Urn set,
      @Nonnull String entityType,
      @Nullable String scrollId,
      @Nonnull SearchFlags flags,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext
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
            flags);
  }

  /**
   * Where a set's latest goes.
   *
   * @param current the member the stored pointer names, as this change leaves it; null when the
   *     pointer names HEAD, a member that is gone, or no member at all
   * @param winner the member the rule ranks first; null only when a HEAD set has no member left
   * @param target the set's new pointer (equal to the stored one when nothing moves)
   */
  public record LatestDecision(
      @Nullable Member current, @Nullable Member winner, @Nonnull Urn target) {}

  /**
   * Applies the latest rule to one set: the stored pointer and the members this change decides are
   * candidates, and the set is searched only when the pointer is gone or hidden (or {@code
   * forceSearch}). A set without a HEAD points at its winner, visible or not. A HEAD set points at
   * a visible winner; with none visible it keeps its pointer, and names HEAD only when the pointer
   * no longer names a member (it was hard-deleted).
   *
   * @param stored the set's stored properties
   * @param entityType the set's entity type
   * @param decided members whose state this change fixes, keyed by URN
   * @param gone members that left the set or were deleted; never candidates
   * @param forceSearch search even when the pointer is a visible member (its sortId went down)
   * @param pendingStatus status written in this batch, per URN
   * @return empty when the set has no candidate left (it keeps its pointer)
   */
  @Nonnull
  public static Optional<LatestDecision> decideLatest(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull VersionSetProperties stored,
      @Nonnull String entityType,
      @Nonnull Map<Urn, Member> decided,
      @Nonnull Set<Urn> gone,
      boolean forceSearch,
      @Nonnull Map<Urn, Status> pendingStatus,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull Map<Urn, Boolean> stageCache) {
    final Urn head = stored.hasHead() ? stored.getHead() : null;
    final Urn pointer = stored.hasLatest() ? stored.getLatest() : null;
    Member current = null;
    if (pointer != null && !pointer.equals(head) && !gone.contains(pointer)) {
      current =
          decided.containsKey(pointer)
              ? decided.get(pointer)
              : readMember(
                  operationFingerprint, set, pointer, pendingStatus, retrieverContext, stageCache);
    }
    final Map<Urn, Member> candidates = new LinkedHashMap<>(decided);
    if (current != null) {
      candidates.putIfAbsent(current.urn(), current);
    }
    if (current == null || !current.visible() || forceSearch) {
      final Set<Urn> excluded = new HashSet<>(decided.keySet());
      excluded.addAll(gone);
      if (current != null) {
        excluded.add(current.urn());
      }
      if (head != null) {
        excluded.add(head);
      }
      // A HEAD set whose pointer still names a member keeps it when nothing is visible, so it
      // needs no hidden member.
      final boolean includeHidden = head == null || current == null;
      findLatest(
              operationFingerprint,
              set,
              entityType,
              excluded,
              pendingStatus,
              retrieverContext,
              stageCache,
              includeHidden)
          .ifPresent(m -> candidates.putIfAbsent(m.urn(), m));
    }
    if (candidates.isEmpty()) {
      // A HEAD set whose last snapshot is gone names HEAD; any other set keeps its pointer (only
      // an unlink deletes a set).
      return head != null && current == null && !head.equals(pointer)
          ? Optional.of(new LatestDecision(null, null, head))
          : Optional.empty();
    }
    final Member winner = candidates.values().stream().min(LATEST_FIRST).get();
    final Urn target;
    if (winner.visible() || head == null) {
      target = winner.urn();
    } else if (current != null) {
      // A HEAD set with nothing visible keeps its pointer.
      target = pointer;
    } else {
      // A HEAD set whose stored latest no longer exists: the pointer can't name it.
      target = head;
    }
    return Optional.of(new LatestDecision(current, winner, target));
  }

  /**
   * A versionSetProperties upsert of {@code updated} (a {@link #copyOf} of the stored properties,
   * so HEAD, urnKeyField, lastServerLabel and custom properties are kept).
   *
   * @param conditional whether the write carries If-Version-Match with the stored row's version
   */
  @Nonnull
  public static ChangeItemImpl latestWrite(
      @Nonnull Urn set,
      @Nonnull SystemAspect storedSetAspect,
      @Nonnull VersionSetProperties updated,
      boolean conditional,
      @Nonnull AuditStamp auditStamp,
      @Nonnull SystemMetadata systemMetadata,
      @Nonnull AspectRetriever aspectRetriever) {
    return ChangeItemImpl.builder()
        .headers(
            conditional
                ? Map.of(
                    HTTP_HEADER_IF_VERSION_MATCH,
                    String.valueOf(ConditionalWriteValidator.resolveAspectVersion(storedSetAspect)))
                : Map.of())
        .urn(set)
        .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
        .changeType(ChangeType.UPSERT)
        .recordTemplate(updated)
        .auditStamp(auditStamp)
        .systemMetadata(systemMetadata)
        .build(aspectRetriever);
  }

  /**
   * The isLatest write on a member that has no versionProperties write in this batch, built from
   * its stored aspect. A snapshot keeps its own marker; the trigger's marker and hints don't leak.
   */
  @Nonnull
  public static ChangeItemImpl flagWrite(
      @Nonnull Member member,
      boolean isLatest,
      @Nonnull ChangeMCP trigger,
      @Nonnull RetrieverContext retrieverContext) {
    return ChangeItemImpl.builder()
        .urn(member.urn())
        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
        .changeType(ChangeType.UPSERT)
        .recordTemplate(
            new VersionProperties(new DataMap(member.properties().data())).setIsLatest(isLatest))
        .auditStamp(trigger.getAuditStamp())
        .systemMetadata(systemMetadataFor(member.urn(), member.properties(), trigger))
        .build(retrieverContext.getAspectRetriever());
  }

  /** Whether {@code member}'s stored isLatest differs from {@code expected} (unset differs). */
  public static boolean flagDiffers(@Nonnull Member member, boolean expected) {
    return !Boolean.valueOf(expected).equals(member.properties().isIsLatest());
  }

  /**
   * After a commit removed members of {@code set} (their versionProperties were deleted) or
   * restored one (its "removed" status was deleted), re-decides the set's pointer from storage. It
   * writes only the set, always with If-Version-Match: the write is applied later by the consumer,
   * and a write that landed in between must win. The consumer's {@link VersionSetSideEffect} then
   * flags the members.
   *
   * <p>A failure, or a write the latest guard would refuse, is logged and counted, never thrown or
   * proposed: the delete is already committed, and the pointer heals on the next version write to
   * the set.
   *
   * @param gone members whose versionProperties were deleted
   * @param decided members whose state the change fixes, keyed by URN
   * @param trigger the change log that started the repair
   * @param metricUtils counter of failed repairs; null when metrics are off
   * @param owner the side effect class the counter is reported under
   */
  @Nonnull
  public static Optional<MCPItem> postCommitRepair(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull Set<Urn> gone,
      @Nonnull Map<Urn, Member> decided,
      @Nonnull MCLItem trigger,
      @Nonnull RetrieverContext retrieverContext,
      @Nullable MetricUtils metricUtils,
      @Nonnull Class<?> owner) {
    try {
      final SystemAspect storedAspect =
          storedSetAspect(operationFingerprint, set, retrieverContext);
      if (storedAspect == null) {
        // Never recreate a set that is gone.
        return Optional.empty();
      }
      final VersionSetProperties stored = setPropertiesOf(storedAspect);
      final Set<Urn> leaving = new HashSet<>(gone);
      if (stored.hasHead()) {
        // HEAD leaving does not change latest.
        leaving.remove(stored.getHead());
      }
      if (leaving.isEmpty() && decided.isEmpty()) {
        return Optional.empty();
      }
      final Urn pointer = stored.hasLatest() ? stored.getLatest() : null;
      final Optional<LatestDecision> decision =
          decideLatest(
              operationFingerprint,
              set,
              stored,
              entityTypeOf(set, pointer, trigger.getUrn()),
              decided,
              leaving,
              false,
              Map.of(),
              retrieverContext,
              new HashMap<>());
      if (decision.isEmpty() || decision.get().target().equals(pointer)) {
        return Optional.empty();
      }
      final Member current = decision.get().current();
      if (stored.hasHead() && current != null && current.visible()) {
        // A HEAD set's guard accepts a move only off a stored latest that is gone or hidden. A
        // snapshot restored above a visible latest moves it with a status upsert, decided in that
        // write's transaction.
        return Optional.empty();
      }
      final AuditStamp auditStamp =
          trigger.getAuditStamp() != null
              ? trigger.getAuditStamp()
              : AuditStampUtils.createDefaultAuditStamp();
      final ChangeItemImpl repair =
          latestWrite(
              set,
              storedAspect,
              copyOf(stored).setLatest(decision.get().target()),
              true,
              auditStamp,
              new SystemMetadata().setLastObserved(System.currentTimeMillis()),
              retrieverContext.getAspectRetriever());
      // The commit validates this write before it is sent, in the request that triggered it. A
      // refusal there would fail that request, which has already committed, so the repair checks
      // the guard itself and is counted instead.
      final Optional<AspectValidationException> refused =
          VersionSetPropertiesValidator.validateLatestProposals(
                  operationFingerprint, List.of(repair), retrieverContext)
              .findFirst();
      if (refused.isPresent()) {
        repairFailed(
            set,
            trigger.getUrn(),
            new IllegalStateException("refused: " + refused.get().getMsg()),
            metricUtils,
            owner);
        return Optional.empty();
      }
      return Optional.of(repair);
    } catch (RuntimeException e) {
      repairFailed(set, trigger.getUrn(), e, metricUtils, owner);
      return Optional.empty();
    }
  }

  /**
   * Logs and counts a post-commit repair that failed and wrote nothing. The set's latest stays as
   * it is until the next version write to the set.
   */
  public static void repairFailed(
      @Nonnull Urn subject,
      @Nonnull Urn changed,
      @Nonnull RuntimeException e,
      @Nullable MetricUtils metricUtils,
      @Nonnull Class<?> owner) {
    log.warn(
        "Could not repair the latest of version set {} after a change to {}; it stays until the"
            + " next version write to the set",
        subject,
        changed,
        e);
    if (metricUtils != null) {
      metricUtils.increment(owner, REPAIR_FAILED_METRIC, 1);
    }
  }

  /** The entity type of a set's members: the pointer's, else the trigger's. */
  @Nonnull
  private static String entityTypeOf(
      @Nonnull Urn set, @Nullable Urn pointer, @Nullable Urn trigger) {
    if (pointer != null) {
      return pointer.getEntityType();
    }
    if (trigger != null) {
      return trigger.getEntityType();
    }
    // urn:li:versionSet:(id,entityType)
    return set.getEntityKey().get(1);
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
  public static SystemAspect storedSetAspect(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn set,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext
        .getAspectRetriever()
        .getLatestSystemAspect(operationFingerprint, set, VERSION_SET_PROPERTIES_ASPECT_NAME);
  }

  @Nonnull
  public static VersionSetProperties setPropertiesOf(@Nonnull SystemAspect storedSet) {
    return RecordUtils.toRecordTemplate(
        VersionSetProperties.class, storedSet.getRecordTemplate().data());
  }

  /**
   * After a rollback restored {@code member}'s versionProperties, its status, or its set's pointer,
   * re-sends the member's versionProperties (without isLatest, which a proposal may not carry) so
   * the latest rule re-decides its set in a transaction of its own. Rollback restores rows one at a
   * time and runs no in-transaction side effect, so without this a rolled-back run can leave two
   * versions latest, or none visible. The rollback runs these side effects once, after all its rows
   * are rolled back, so the re-send is built from the final rows.
   *
   * <p>The re-send is built from the stored versionProperties row and applies to that row only: it
   * keeps the row's run id (a later rollback of that run still removes it), is skipped when the row
   * is gone ({@code If-Match: *}; the same rollback may remove it after this was queued), and fails
   * when a newer write replaced it ({@code If-Version-Match}; that write re-decided the set).
   *
   * <p>Only for sets without a HEAD: rollback can't remove a HEAD set's own rows, and snapshots are
   * read-only, so they are never re-sent.
   *
   * @param row the member's stored versionProperties row
   * @return the re-send, or empty when the member's set has a HEAD, doesn't exist, or the member is
   *     a snapshot
   */
  @Nonnull
  public static Optional<MCPItem> rollbackResend(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn member,
      @Nonnull SystemAspect row,
      @Nullable AuditStamp auditStamp,
      @Nonnull RetrieverContext retrieverContext) {
    final VersionProperties properties;
    try {
      properties = new VersionProperties(row.getRecordTemplate().data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
    if (isSnapshot(properties) || !properties.hasVersionSet()) {
      return Optional.empty();
    }
    final SystemAspect storedSet =
        storedSetAspect(operationFingerprint, properties.getVersionSet(), retrieverContext);
    if (storedSet == null || setPropertiesOf(storedSet).hasHead()) {
      return Optional.empty();
    }
    properties.removeIsLatest();
    final SystemMetadata systemMetadata =
        new SystemMetadata().setLastObserved(System.currentTimeMillis());
    final SystemMetadata rowMetadata = row.getSystemMetadata();
    if (rowMetadata != null && rowMetadata.hasRunId()) {
      systemMetadata.setRunId(rowMetadata.getRunId());
    }
    return Optional.of(
        ChangeItemImpl.builder()
            .urn(member)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(properties)
            .headers(
                Map.of(
                    MCPItem.HTTP_HEADER_IF_MATCH,
                    MCPItem.IF_MATCH_ANY,
                    HTTP_HEADER_IF_VERSION_MATCH,
                    String.valueOf(ConditionalWriteValidator.resolveAspectVersion(row))))
            .auditStamp(auditStamp == null ? AuditStampUtils.createDefaultAuditStamp() : auditStamp)
            .systemMetadata(systemMetadata)
            .build(retrieverContext.getAspectRetriever()));
  }

  /** The stored versionProperties row of {@code urn}, or null. */
  @Nullable
  public static SystemAspect storedVersionPropertiesRow(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn urn,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext
        .getAspectRetriever()
        .getLatestSystemAspect(operationFingerprint, urn, VERSION_PROPERTIES_ASPECT_NAME);
  }
}

package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.ASSERTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.IS_SNAPSHOT_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_OF_RELATIONSHIP_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_FIELD_NAME;
import static com.linkedin.metadata.search.utils.QueryUtils.EMPTY_FILTER;
import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.search.utils.QueryUtils.newRelationshipFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.google.common.collect.Iterables;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.entity.DeleteCeiling;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.versioning.VersionSetCascadeDeleter;
import com.linkedin.metadata.entity.versioning.VersionSetDeleteResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.service.DeleteKind;
import com.linkedin.metadata.service.HardDeleteDispatcher;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Deletes a version set, its snapshots and the assertion snapshots taken of them, with the
 * snapshots' column copies when {@code hardDelete.delete-columns-enabled} is on, and unversions (or
 * deletes) HEAD. Only HEAD and snapshots are touched: the caller was authorized on the set and its
 * HEAD, not on any other entity that names the set.
 *
 * <p>No member list is stored, and the graph and the search index are both written asynchronously,
 * so members are looked for in every place that can name them, again and again until a pass finds
 * no snapshot and the set has not changed meanwhile:
 *
 * <ul>
 *   <li>the set's own {@code head} and {@code latest};
 *   <li>the {@code VersionOf} edges into the set, and a search on the version set field;
 *   <li>for a set with server-assigned labels, the snapshot URNs that labels 1 to {@code
 *       lastServerLabel} give. Snapshots with caller-assigned labels have no derivable URN, so one
 *       that is in neither index yet can be missed.
 * </ul>
 *
 * <p>Assertion snapshots are found through search only, so one that isn't indexed yet can be missed
 * as well. It stays in its own assertion's version set and can be deleted with that set.
 *
 * <p>Each entity is removed before the one it is found through: assertion snapshots and column
 * copies, then their snapshot, then HEAD, then the set. A run that stops part-way therefore leaves
 * nothing that a second run can't find.
 *
 * <p>What to delete is decided from primary storage, never from the marker cache or an index: the
 * deletes can't be undone.
 *
 * <p>The work is one delete per entity, so its time grows with the number of snapshots and columns.
 * With a hard delete dispatcher the whole cascade is offered to it after the checks; otherwise it
 * runs in the request, and a caller that times out can call again.
 */
@Slf4j
public final class VersionSetCascadeDeleterImpl implements VersionSetCascadeDeleter {

  /** The search field holding the entity an assertion targets. */
  private static final String ASSERTED_ENTITY_FIELD = "entity";

  /**
   * Two passes delete a set that nobody is writing to; each snapshot created meanwhile can cost two
   * more.
   */
  private static final int MAX_PASSES = 10;

  private static final int PAGE_SIZE = 1000;
  private static final int EXISTS_BATCH_SIZE = 1000;

  /** Snapshots named in one assertion search. */
  private static final int ASSERTED_BATCH_SIZE = 200;

  private static final String SCROLL_KEEP_ALIVE = "5m";

  private final EntityService<?> entityService;
  private final GraphService graphService;
  private final HardDeleteService hardDeleteService;
  private final VersionSnapshotSupport support;

  /**
   * @param hardDeleteService deletes HEAD as any other delete, and each snapshot's column copies
   * @param systemOperationContext finds the members, so the caller's view restrictions can't hide
   *     one; may be a lazy proxy
   */
  public VersionSetCascadeDeleterImpl(
      @Nonnull final EntityService<?> entityService,
      @Nonnull final GraphService graphService,
      @Nonnull final HardDeleteService hardDeleteService,
      @Nonnull OperationContext systemOperationContext) {
    this.entityService = entityService;
    this.graphService = graphService;
    this.hardDeleteService = hardDeleteService;
    this.support = new VersionSnapshotSupport(systemOperationContext);
  }

  /** What one call works on and what it has deleted so far. */
  @RequiredArgsConstructor
  private static final class Run {
    private final Urn versionSet;
    private final Urn head;
    private final boolean deleteHead;

    /** False when HEAD no longer existed when the call was authorized. */
    private final boolean mayTouchHead;

    /** Reads the stored state, as the system. */
    private final OperationContext primary;

    /** The caller, as an ordinary delete runs. */
    private final OperationContext caller;

    /** The caller, allowed to write to snapshots and to delete the set. */
    private final OperationContext exemptCaller;

    private final Set<Urn> deletedSnapshots = new LinkedHashSet<>();
    private int deletedColumnCopies;

    /**
     * When the set to delete was created; a set created since under the same URN is another one.
     */
    private Long setCreatedOn;

    private boolean headDeleted;
  }

  @Nonnull
  @Override
  public VersionSetDeleteResult delete(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn versionSetUrn,
      final boolean deleteHead,
      @Nullable final Urn authorizedHead) {
    final OperationContext primary = support.primary();
    final Urn head = requireHead(primary, versionSetUrn);
    final boolean isUnauthorizedHead = authorizedHead != null && !authorizedHead.equals(head);
    if (isUnauthorizedHead) {
      throw changedMeanwhile(versionSetUrn);
    }
    final Run run =
        new Run(
            versionSetUrn,
            head,
            deleteHead,
            authorizedHead != null,
            primary,
            opContext,
            VersionSnapshotWriters.markExempt(
                opContext, VersionSnapshotWriters.DELETE_VERSION_SET_WRITER));
    refuseIfHeadCannotBeReleased(run);
    if (isQueued(run, authorizedHead)) {
      return VersionSetDeleteResult.queued(versionSetUrn, head);
    }

    boolean setIsGone = false;
    for (int pass = 0; pass < MAX_PASSES && !setIsGone; pass++) {
      setIsGone = runPass(run);
    }
    if (!setIsGone) {
      throw changedMeanwhile(versionSetUrn);
    }
    log.info(
        "Deleted version set {}: {} snapshots, {} column copies, HEAD {} {}",
        versionSetUrn,
        run.deletedSnapshots.size(),
        run.deletedColumnCopies,
        run.head,
        run.headDeleted ? "deleted" : "not deleted");
    return new VersionSetDeleteResult(
        versionSetUrn,
        run.head,
        List.copyOf(run.deletedSnapshots),
        run.deletedColumnCopies,
        run.headDeleted,
        false);
  }

  /**
   * Whether a dispatcher took the whole cascade, to run it in another process.
   *
   * @throws IllegalStateException when it reports the cascade as done, which {@link
   *     DeleteKind#VERSION_SET} rules out. Running it again could delete a set created since under
   *     the same URN.
   */
  private boolean isQueued(@Nonnull final Run run, @Nullable final Urn authorizedHead) {
    final HardDeleteDispatcher.Outcome outcome =
        hardDeleteService.offerVersionSet(
            run.caller, run.versionSet, authorizedHead, run.deleteHead);
    if (outcome == HardDeleteDispatcher.Outcome.DONE) {
      throw new IllegalStateException(
          "The dispatcher must queue or decline the delete of " + run.versionSet + ", not run it");
    }
    return outcome == HardDeleteDispatcher.Outcome.QUEUED;
  }

  @Nonnull
  private Urn requireHead(@Nonnull OperationContext primary, @Nonnull final Urn versionSetUrn) {
    if (!entityService.exists(primary, versionSetUrn, true)) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.NOT_FOUND, "No version set " + versionSetUrn);
    }
    final VersionSetProperties set = support.versionSetProperties(primary, versionSetUrn);
    if (set == null || !set.hasHead()) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.NOT_SNAPSHOT_SET,
          versionSetUrn
              + " has no HEAD, so it has no snapshots to delete with it. Delete it directly, like"
              + " any other entity.");
    }
    return set.getHead();
  }

  /** Makes the checks on HEAD, those of its own delete included, before any snapshot is gone. */
  private void refuseIfHeadCannotBeReleased(@Nonnull final Run run) {
    if (authorizedHeadExists(run) && run.deleteHead) {
      hardDeleteService.validateDelete(run.caller, run.head);
      hardDeleteService.refuseIfDependentsOverLimit(run.caller, run.head);
    }
  }

  /** Whether HEAD exists; refuses one that came back after the caller was checked without it. */
  private boolean authorizedHeadExists(@Nonnull final Run run) {
    final boolean exists = entityService.exists(run.primary, run.head, true);
    if (exists && !run.mayTouchHead) {
      throw changedMeanwhile(run.versionSet);
    }
    return exists;
  }

  /**
   * Deletes the snapshots that can be found now; when there are none, releases HEAD and deletes the
   * set, unless the set was written to since this pass started. A snapshot create writes to the set
   * in its own transaction, so a set that did not change gained no snapshot, with one exception:
   * see {@link #deleteRecreatedLatest}.
   *
   * @return true when the set is gone; false to look again
   */
  private boolean runPass(@Nonnull final Run run) {
    // Before anything is read, so no change after the reads goes unnoticed.
    final Optional<DeleteCeiling> setVersions =
        entityService.captureDeleteCeiling(run.primary, run.versionSet);
    if (setVersions.isEmpty()) {
      return true;
    }
    final long createdOn = setVersions.get().keyCreatedOnMillis();
    if (run.setCreatedOn == null) {
      run.setCreatedOn = createdOn;
    } else if (run.setCreatedOn != createdOn) {
      return true;
    }
    final VersionSetProperties set = storedSet(run);
    final Set<Urn> members =
        membersAmong(run.primary, run.versionSet, findMembers(run.primary, run.versionSet, set));
    final Set<Urn> snapshots = VersionSnapshotMarkers.storedSnapshotsAmong(run.primary, members);
    if (!snapshots.isEmpty()) {
      deleteSnapshots(run, snapshots);
      return false;
    }
    releaseHead(run, members.contains(run.head));
    final boolean setIsGone = deleteSet(run, setVersions.get());
    if (setIsGone) {
      deleteRecreatedLatest(run, set);
    }
    return setIsGone;
  }

  /**
   * Cleans up after a create that took the label of the deleted snapshot {@code latest} still names
   * while the set was being deleted. It is the one create that leaves the set as it is, so the
   * set's delete did not notice it. It may have labelled HEAD again too. When the set exists again,
   * the create came after the delete and started a new set, which is left alone.
   */
  private void deleteRecreatedLatest(
      @Nonnull final Run run, @Nonnull final VersionSetProperties deletedSet) {
    final Set<Urn> candidates = new LinkedHashSet<>(Set.of(run.head));
    if (deletedSet.hasLatest()) {
      candidates.add(deletedSet.getLatest());
    }
    final Set<Urn> members = membersAmong(run.primary, run.versionSet, candidates);
    if (members.isEmpty() || entityService.exists(run.primary, run.versionSet, true)) {
      return;
    }
    deleteSnapshots(run, VersionSnapshotMarkers.storedSnapshotsAmong(run.primary, members));
    if (run.mayTouchHead && members.contains(run.head)) {
      unversionHead(run);
    }
  }

  /** The set's stored properties; refuses a set that has another HEAD by now. */
  @Nonnull
  private VersionSetProperties storedSet(@Nonnull final Run run) {
    final VersionSetProperties set = support.versionSetProperties(run.primary, run.versionSet);
    final boolean isAuthorizedSet = set != null && run.head.equals(set.getHead());
    if (!isAuthorizedSet) {
      throw changedMeanwhile(run.versionSet);
    }
    return set;
  }

  private void deleteSnapshots(@Nonnull final Run run, @Nonnull final Set<Urn> snapshots) {
    deleteAssertionSnapshotsOf(run.primary, snapshots);
    for (Urn snapshot : snapshots) {
      run.deletedColumnCopies += deleteSnapshot(run.primary, run.exemptCaller, snapshot);
      run.deletedSnapshots.add(snapshot);
    }
  }

  /**
   * Turns HEAD back into an ordinary entity, then hard-deletes it when asked to, as any other
   * entity is. It may be unversioned or gone already, from a run that stopped earlier.
   */
  private void releaseHead(@Nonnull final Run run, final boolean isVersioned) {
    final boolean headExists = authorizedHeadExists(run);
    if (headExists && isVersioned) {
      unversionHead(run);
    }
    if (headExists && run.deleteHead) {
      hardDeleteService.deleteEntity(run.caller, run.head);
      run.headDeleted = true;
    }
  }

  private void unversionHead(@Nonnull final Run run) {
    entityService.deleteAspect(
        run.exemptCaller, run.head.toString(), VERSION_PROPERTIES_ASPECT_NAME, Map.of(), true);
  }

  /** Deletes the set as it was at {@code versions}; false when it was written to since. */
  private boolean deleteSet(@Nonnull final Run run, @Nonnull final DeleteCeiling versions) {
    final boolean keyDeleted =
        entityService
            .deleteUrn(run.exemptCaller, run.versionSet, versions)
            .getRollbackResults()
            .stream()
            .anyMatch(result -> Boolean.TRUE.equals(result.getKeyAffected()));
    return keyDeleted || entityService.captureDeleteCeiling(run.primary, run.versionSet).isEmpty();
  }

  private static VersionSnapshotException changedMeanwhile(@Nonnull final Urn versionSetUrn) {
    return new VersionSnapshotException(
        VersionSnapshotException.Code.HEAD_MODIFIED,
        versionSetUrn + " or its HEAD changed while it was being deleted; call again to finish.");
  }

  /**
   * Hard-deletes a snapshot's column copies as any dataset's columns are ({@link
   * HardDeleteService#deleteColumnsOf}), then the snapshot, whose schema is what names them;
   * returns how many copies were deleted. The snapshot itself is not deleted through {@link
   * HardDeleteService}: that would also delete the live assertions on it, and a dispatcher could
   * take the delete and run it after the set is gone.
   */
  private int deleteSnapshot(
      @Nonnull OperationContext primary,
      @Nonnull OperationContext caller,
      @Nonnull final Urn snapshot) {
    // Only a dataset snapshot has column copies; the others skip the read of their versions.
    final int columnCopies =
        DATASET_ENTITY_NAME.equals(snapshot.getEntityType())
            ? hardDeleteService.deleteColumnsOf(
                caller, snapshot, entityService.captureDeleteCeiling(primary, snapshot))
            : 0;
    entityService.deleteUrn(deleterOf(snapshot, caller), snapshot);
    return columnCopies;
  }

  /** Hard-deletes the assertion snapshots that target any of {@code snapshots}. */
  private void deleteAssertionSnapshotsOf(
      @Nonnull OperationContext primary, @Nonnull final Set<Urn> snapshots) {
    for (List<Urn> batch : Iterables.partition(snapshots, ASSERTED_BATCH_SIZE)) {
      final Filter targetingBatch =
          QueryUtils.newConjunctiveFilter(
              buildCriterion(
                  ASSERTED_ENTITY_FIELD,
                  Condition.EQUAL,
                  batch.stream().map(Urn::toString).collect(Collectors.toList())),
              buildCriterion(IS_SNAPSHOT_FIELD_NAME, Condition.EQUAL, "true"));
      final Set<Urn> hits = search(ASSERTION_ENTITY_NAME, targetingBatch);
      // The index can be stale; the marker on the stored row decides.
      for (Urn assertion : VersionSnapshotMarkers.storedSnapshotsAmong(primary, hits)) {
        entityService.deleteUrn(system(), assertion);
      }
    }
  }

  /**
   * Who a snapshot is deleted as: the caller, so the change log names them, except for an assertion
   * snapshot. Deleting an assertion also needs a privilege on the entity it targets, which a caller
   * who may delete the whole set need not have.
   */
  @Nonnull
  private OperationContext deleterOf(
      @Nonnull final Urn snapshot, @Nonnull OperationContext caller) {
    return ASSERTION_ENTITY_NAME.equals(snapshot.getEntityType()) ? system() : caller;
  }

  @Nonnull
  private OperationContext system() {
    return VersionSnapshotWriters.markExempt(
        support.system(), VersionSnapshotWriters.DELETE_VERSION_SET_WRITER);
  }

  /** Every URN that some source names as a member right now; {@link #membersAmong} decides. */
  @Nonnull
  private Set<Urn> findMembers(
      @Nonnull OperationContext primary,
      @Nonnull final Urn versionSetUrn,
      @Nonnull final VersionSetProperties set) {
    // The set's key names the entity type of its members.
    final String memberType = versionSetUrn.getEntityKey().get(1);
    final Set<Urn> found = new LinkedHashSet<>(findInGraph(versionSetUrn));
    found.addAll(
        search(
            memberType,
            QueryUtils.newConjunctiveFilter(
                buildCriterion(
                    VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn.toString()))));
    found.add(set.getHead());
    if (set.hasLatest()) {
      found.add(set.getLatest());
    }
    if (namesSnapshotsByServerLabel(set)) {
      found.addAll(findByServerLabel(primary, set));
    }
    return found;
  }

  /** The URNs whose stored versionProperties name this set. */
  @Nonnull
  private static Set<Urn> membersAmong(
      @Nonnull OperationContext primary,
      @Nonnull final Urn versionSetUrn,
      @Nonnull final Set<Urn> urns) {
    final Map<Urn, VersionProperties> stored =
        VersionSnapshotSupport.readAspects(
            primary, urns, VERSION_PROPERTIES_ASPECT_NAME, VersionProperties::new);
    return urns.stream()
        .filter(urn -> stored.containsKey(urn))
        .filter(urn -> versionSetUrn.equals(stored.get(urn).getVersionSet()))
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  @Nonnull
  private Set<Urn> findInGraph(@Nonnull final Urn versionSetUrn) {
    final Set<Urn> members = new LinkedHashSet<>();
    String scrollId = null;
    do {
      final RelatedEntitiesScrollResult page =
          graphService.scrollRelatedEntities(
              support.system(),
              null,
              newFilter("urn", versionSetUrn.toString()),
              null,
              EMPTY_FILTER,
              Set.of(VERSION_OF_RELATIONSHIP_NAME),
              newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING),
              Edge.EDGE_SORT_CRITERION,
              scrollId,
              SCROLL_KEEP_ALIVE,
              PAGE_SIZE,
              null,
              null);
      page.getEntities().forEach(entity -> members.add(UrnUtils.getUrn(entity.getUrn())));
      scrollId = page.getScrollId();
    } while (scrollId != null);
    return members;
  }

  /** Every hit of {@code filter}, across all versions and including soft-deleted entities. */
  @Nonnull
  private Set<Urn> search(@Nonnull final String entityType, @Nonnull final Filter filter) {
    final SearchRetriever searchRetriever =
        support.system().getRetrieverContext().getSearchRetriever();
    final Set<Urn> hits = new LinkedHashSet<>();
    String scrollId = null;
    do {
      final ScrollResult page =
          searchRetriever.scroll(
              List.of(entityType),
              filter,
              scrollId,
              PAGE_SIZE,
              List.of(),
              SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED);
      page.getEntities().stream().map(SearchEntity::getEntity).forEach(hits::add);
      scrollId = page.getEntities().isEmpty() ? null : page.getScrollId();
    } while (scrollId != null);
    return hits;
  }

  private static boolean namesSnapshotsByServerLabel(@Nonnull final VersionSetProperties set) {
    final boolean usesServerLabels =
        set.getVersioningScheme() == VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB;
    return usesServerLabels && set.hasUrnKeyField() && set.hasLastServerLabel();
  }

  /**
   * The snapshots on primary storage whose URN one of the set's server labels gives. A label is
   * never reused, so 1 to {@code lastServerLabel} covers every snapshot the set ever had.
   */
  @Nonnull
  private Set<Urn> findByServerLabel(
      @Nonnull OperationContext primary, @Nonnull final VersionSetProperties set) {
    final Urn head = set.getHead();
    final List<Urn> candidates = new ArrayList<>();
    try {
      final EntitySpec headSpec = support.entitySpec(head);
      for (long label = 1; label <= set.getLastServerLabel(); label++) {
        candidates.add(
            VersionSnapshotSupport.snapshotUrnFor(
                head, headSpec, set.getUrnKeyField(), String.valueOf(label)));
      }
    } catch (VersionSnapshotException e) {
      // The model changed since; the set must stay deletable.
      log.warn("Can't derive snapshot URNs of {}; relying on the graph and search", head, e);
      return Set.of();
    }
    final Set<Urn> existing = new LinkedHashSet<>();
    for (List<Urn> batch : Iterables.partition(candidates, EXISTS_BATCH_SIZE)) {
      existing.addAll(entityService.exists(primary, batch, true));
    }
    return existing;
  }
}

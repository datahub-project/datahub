package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.ASSERTION_ENTITY_NAME;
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
import com.linkedin.metadata.entity.DatasetColumns;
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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Deletes a version set, its snapshots, their column copies and the assertion snapshots taken of
 * them, and unversions (or deletes) HEAD. Only HEAD and snapshots are touched: the caller was
 * authorized on the set and its HEAD, not on any other entity that names the set.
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
 * <p>Each entity is removed before the one it is found through: assertion snapshots and column
 * copies, then their snapshot, then HEAD, then the set. A run that stops part-way therefore leaves
 * nothing that a second run can't find.
 *
 * <p>What to delete is decided from primary storage, never from the marker cache or an index: the
 * deletes can't be undone.
 *
 * <p>The work is synchronous, one delete per entity, so its time grows with the number of snapshots
 * and columns. A caller that times out can call again.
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
   * @param hardDeleteService deletes HEAD, so its columns and dependents go as in any other delete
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

    /** Reads the stored state, as the system. */
    private final OperationContext primary;

    /** The caller, as an ordinary delete runs. */
    private final OperationContext caller;

    /** The caller, allowed to write to snapshots and to delete the set. */
    private final OperationContext exemptCaller;

    private final List<Urn> deletedSnapshots = new ArrayList<>();
    private int deletedColumnCopies;
    private boolean headDeleted;
  }

  @Nonnull
  @Override
  public VersionSetDeleteResult delete(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn versionSetUrn,
      final boolean deleteHead) {
    final OperationContext primary = support.primary();
    final Run run =
        new Run(
            versionSetUrn,
            requireHead(primary, versionSetUrn),
            deleteHead,
            primary,
            opContext,
            VersionSnapshotWriters.markExempt(
                opContext, VersionSnapshotWriters.DELETE_VERSION_SET_WRITER));
    if (deleteHead) {
      refuseIfHeadCannotBeDeleted(run);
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
        versionSetUrn, run.head, run.deletedSnapshots, run.deletedColumnCopies, run.headDeleted);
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

  /** Makes the checks of HEAD's own delete before the first snapshot is gone. */
  private void refuseIfHeadCannotBeDeleted(@Nonnull final Run run) {
    if (entityService.exists(run.primary, run.head, true)) {
      hardDeleteService.validateDelete(run.caller, run.head);
      hardDeleteService.refuseIfDependentsOverLimit(run.caller, run.head);
    }
  }

  /**
   * Deletes the snapshots that can be found now; when there are none, releases HEAD and deletes the
   * set, unless the set was written to since this pass started. Every snapshot create writes to the
   * set in its own transaction, so a set that did not change gained no snapshot.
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
    final Set<Urn> members = storedMembers(run);
    final Set<Urn> snapshots = VersionSnapshotMarkers.storedSnapshotsAmong(run.primary, members);
    if (!snapshots.isEmpty()) {
      deleteSnapshots(run, snapshots);
      return false;
    }
    releaseHead(run, members.contains(run.head));
    return deleteSet(run, setVersions.get());
  }

  @Nonnull
  private Set<Urn> storedMembers(@Nonnull final Run run) {
    final VersionSetProperties set = support.versionSetProperties(run.primary, run.versionSet);
    final boolean isAuthorizedSet = set != null && run.head.equals(set.getHead());
    if (!isAuthorizedSet) {
      throw changedMeanwhile(run.versionSet);
    }
    return membersAmong(run.primary, run.versionSet, findMembers(run.primary, run.versionSet, set));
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
    if (isVersioned) {
      entityService.deleteAspect(
          run.exemptCaller, run.head.toString(), VERSION_PROPERTIES_ASPECT_NAME, Map.of(), true);
    }
    if (run.deleteHead && entityService.exists(run.primary, run.head, true)) {
      hardDeleteService.deleteEntity(run.caller, run.head);
      run.headDeleted = true;
    }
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
        versionSetUrn + " kept changing while it was being deleted; call again to finish.");
  }

  /**
   * Hard-deletes a snapshot's column copies, then the snapshot, whose schema is what names them;
   * returns how many copies it had. Not through {@link HardDeleteService}, whose per-request limit
   * could leave the copies of a wide dataset behind.
   */
  private int deleteSnapshot(
      @Nonnull OperationContext primary,
      @Nonnull OperationContext caller,
      @Nonnull final Urn snapshot) {
    final Set<Urn> columnCopies = DatasetColumns.existing(entityService, primary, snapshot);
    for (Urn columnCopy : columnCopies) {
      entityService.deleteUrn(caller, columnCopy);
    }
    entityService.deleteUrn(deleterOf(snapshot, caller), snapshot);
    return columnCopies.size();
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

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
import com.linkedin.metadata.entity.EntityService;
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
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Deletes a version set, its snapshots, their column copies and the assertion snapshots taken of
 * them, then unversions (or deletes) HEAD.
 *
 * <p>No member list is stored, and the graph and the search index are both written asynchronously,
 * so members are looked for in every place that can name them, again and again until a pass finds
 * nothing new:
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
 * <p>The work is synchronous, one delete per entity, so its time grows with the number of snapshots
 * and columns. A caller that times out can call again.
 */
@Slf4j
public final class VersionSetCascadeDeleterImpl implements VersionSetCascadeDeleter {

  /** The search field holding the entity an assertion targets. */
  private static final String ASSERTED_ENTITY_FIELD = "entity";

  private static final int PAGE_SIZE = 1000;
  private static final int EXISTS_BATCH_SIZE = 1000;

  /** Snapshots named in one assertion search. */
  private static final int ASSERTED_BATCH_SIZE = 200;

  private static final String SCROLL_KEEP_ALIVE = "5m";

  private final EntityService<?> entityService;
  private final GraphService graphService;
  private final VersionSnapshotSupport support;

  /**
   * @param systemOperationContext finds the members, so the caller's view restrictions can't hide
   *     one; may be a lazy proxy
   */
  public VersionSetCascadeDeleterImpl(
      @Nonnull final EntityService<?> entityService,
      @Nonnull final GraphService graphService,
      @Nonnull OperationContext systemOperationContext) {
    this.entityService = entityService;
    this.graphService = graphService;
    this.support = new VersionSnapshotSupport(systemOperationContext);
  }

  @Nonnull
  @Override
  public VersionSetDeleteResult delete(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn versionSetUrn,
      final boolean deleteHead) {
    final OperationContext primary = support.primary();
    if (!entityService.exists(primary, versionSetUrn, true)) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.NOT_FOUND, "No version set " + versionSetUrn);
    }
    final OperationContext caller =
        VersionSnapshotWriters.markExempt(
            opContext, VersionSnapshotWriters.DELETE_VERSION_SET_WRITER);
    final VersionSetProperties set = support.versionSetProperties(primary, versionSetUrn);
    final Urn headUrn = set == null ? null : set.getHead();

    final Set<Urn> seen = new HashSet<>();
    final Set<Urn> liveMembers = new LinkedHashSet<>();
    final List<Urn> deletedSnapshots = new ArrayList<>();
    int deletedColumnCopies = 0;
    Set<Urn> found = findMembers(primary, versionSetUrn, set);
    while (!found.isEmpty()) {
      seen.addAll(found);
      final Set<Urn> members = membersAmong(primary, versionSetUrn, found);
      final Set<Urn> snapshots = VersionSnapshotMarkers.snapshotsAmong(primary, members);
      deleteAssertionSnapshotsOf(primary, snapshots);
      for (Urn snapshot : snapshots) {
        deletedColumnCopies += deleteSnapshot(primary, caller, snapshot);
      }
      deletedSnapshots.addAll(snapshots);
      members.removeAll(snapshots);
      liveMembers.addAll(members);

      found = findMembers(primary, versionSetUrn, set);
      found.removeAll(seen);
    }

    // Not taken from the members: a run that stopped earlier may have unversioned HEAD already.
    final boolean headDeleted =
        deleteHead && headUrn != null && entityService.exists(primary, headUrn, true);
    if (headDeleted) {
      liveMembers.remove(headUrn);
      entityService.deleteUrn(caller, headUrn);
    }
    for (Urn member : liveMembers) {
      entityService.deleteAspect(
          caller, member.toString(), VERSION_PROPERTIES_ASPECT_NAME, Map.of(), true);
    }
    entityService.deleteUrn(caller, versionSetUrn);
    log.info(
        "Deleted version set {}: {} snapshots, {} column copies, HEAD {} {}",
        versionSetUrn,
        deletedSnapshots.size(),
        deletedColumnCopies,
        headUrn,
        headDeleted ? "deleted" : "kept");
    return new VersionSetDeleteResult(
        versionSetUrn, headUrn, deletedSnapshots, deletedColumnCopies, headDeleted);
  }

  /**
   * Hard-deletes a snapshot and its column copies; returns how many copies it had. The snapshot's
   * own delete would remove them too, but only after it commits: a stop in between would leave
   * copies nothing names any more.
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
      for (Urn assertion : VersionSnapshotMarkers.snapshotsAmong(primary, hits)) {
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
      @Nullable final VersionSetProperties set) {
    // The set's key names the entity type of its members.
    final String memberType = versionSetUrn.getEntityKey().get(1);
    final Set<Urn> found = new LinkedHashSet<>(findInGraph(versionSetUrn));
    found.addAll(
        search(
            memberType,
            QueryUtils.newConjunctiveFilter(
                buildCriterion(
                    VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn.toString()))));
    if (set != null && set.hasHead()) {
      found.add(set.getHead());
    }
    if (set != null && set.hasLatest()) {
      found.add(set.getLatest());
    }
    if (set != null && namesSnapshotsByServerLabel(set)) {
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
    return usesServerLabels && set.hasHead() && set.hasUrnKeyField() && set.hasLastServerLabel();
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

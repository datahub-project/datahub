package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_OF_RELATIONSHIP_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.graph.EdgeDiff;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Shared lookup: "is this URN a version snapshot (or a snapshot's column copy), and whose HEAD is
 * it?", answered from the marker on the stored KEY row's system metadata (see {@link
 * VersionSnapshotMarker}). Static so that any caller holding an {@link OperationContext} (the
 * retriever context of a validator, a listener, a resolver) can use it without wiring a bean.
 *
 * <p>Cost control, in order:
 *
 * <ol>
 *   <li>Cheap pre-filter, no I/O: only URNs whose string contains {@link
 *       VersionSnapshotMarker#URN_SEPARATOR} and whose entity type is snapshottable (its registry
 *       spec has {@code versionProperties}, or it is a {@code schemaField} whose parent URN
 *       contains the separator) are ever looked up. The separator is only a pre-filter; the marker
 *       decides. A live entity whose name happens to contain it costs one lookup per call and is
 *       never cached as a snapshot.
 *   <li>Positive cache, forever: snapshots are immutable, so a URN once seen marked stays marked.
 *       Bounded to {@value #MAX_CACHE_ENTRIES} entries (least recently used are evicted). The cache
 *       is per JVM and is cleared for a URN only by {@link #forget}, which the hard-delete path
 *       calls on the pod that deletes. A hard delete on another pod leaves a stale positive here
 *       until eviction or restart, for reads as well as writes: if a live entity is later created
 *       at the same URN, this pod still reports it as a snapshot. Correctness of writes relies on
 *       the write validator, not on this cache. Negative results are NOT cached across calls (a
 *       snapshot may be created right after); within one {@code snapshotsAmong} call each URN is
 *       read once.
 *   <li>Misses go to primary storage in one batched read per entity type.
 * </ol>
 *
 * <p>Failure mode: a URN that cannot be read is reported as not a snapshot (callers that need the
 * strict answer for writes must also rely on the write validator). A snapshot whose policy can't be
 * read draws only its VersionOf edges ({@link #snapshotEdges}).
 */
@Slf4j
public final class VersionSnapshotMarkers {

  /** Upper bound of the positive cache. */
  public static final int MAX_CACHE_ENTRIES = 100_000;

  /** snapshot URN -> HEAD URN string, or "" when the key row carries no HEAD pointer. */
  private static final Cache<Urn, String> POSITIVE =
      Caffeine.newBuilder().maximumSize(MAX_CACHE_ENTRIES).build();

  private VersionSnapshotMarkers() {}

  /**
   * True when {@code urn} is a snapshot or snapshot column copy.
   *
   * @param ctx context whose aspect retriever reads the key row
   * @param urn any URN
   */
  public static boolean isSnapshot(@Nonnull OperationContext ctx, @Nonnull Urn urn) {
    return !snapshotsAmong(ctx, Set.of(urn)).isEmpty();
  }

  /**
   * The subset of {@code urns} that are snapshots or snapshot column copies. Reads at most one
   * batch per entity type, only for URNs that pass the pre-filter and miss the cache.
   *
   * @param ctx context whose aspect retriever reads the key rows
   * @param urns any URNs
   * @return the snapshots among them
   */
  @Nonnull
  public static Set<Urn> snapshotsAmong(
      @Nonnull OperationContext ctx, @Nonnull Collection<Urn> urns) {
    return lookup(ctx, urns, true).keySet();
  }

  /**
   * Snapshot URN to HEAD URN string ("" when the key row has no HEAD pointer), in one pass.
   *
   * @param useCache false to read every candidate from storage, ignoring the positive cache
   */
  @Nonnull
  private static Map<Urn, String> lookup(
      @Nonnull OperationContext ctx, @Nonnull Collection<Urn> urns, final boolean useCache) {
    final Map<Urn, String> result = new HashMap<>();
    final Map<String, Set<Urn>> toRead = new HashMap<>();
    final EntityRegistry registry = ctx.getEntityRegistry();
    for (Urn urn : urns) {
      if (!mightBeSnapshot(registry, urn)) {
        continue;
      }
      final String cached = useCache ? POSITIVE.getIfPresent(urn) : null;
      if (cached != null) {
        result.put(urn, cached);
      } else {
        toRead.computeIfAbsent(urn.getEntityType(), k -> new HashSet<>()).add(urn);
      }
    }
    if (toRead.isEmpty()) {
      return result;
    }
    final OperationContext primary = ctx.withReadPreference(ReadPreference.PRIMARY);
    for (Map.Entry<String, Set<Urn>> entry : toRead.entrySet()) {
      final String keyAspect = registry.getEntitySpec(entry.getKey()).getKeyAspectName();
      final Map<Urn, Set<String>> request = new HashMap<>();
      entry.getValue().forEach(urn -> request.put(urn, Set.of(keyAspect)));
      final Map<Urn, Map<String, SystemAspect>> stored =
          ctx.getAspectRetriever().getLatestSystemAspects(primary, request);
      for (Urn urn : entry.getValue()) {
        final SystemAspect key = stored.getOrDefault(urn, Map.of()).get(keyAspect);
        if (key != null && VersionSnapshotMarker.hasMarker(key.getSystemMetadata())) {
          final Urn head = VersionSnapshotMarker.headOf(key.getSystemMetadata());
          remember(urn, head);
          result.put(urn, head == null ? "" : head.toString());
        }
      }
    }
    return result;
  }

  /**
   * {@code urns} without the snapshots and column copies among them.
   *
   * @param ctx context whose aspect retriever reads the key rows
   * @param urns any URNs
   */
  @Nonnull
  public static Set<Urn> dropSnapshots(
      @Nonnull OperationContext ctx, @Nonnull Collection<Urn> urns) {
    final Set<Urn> snapshots = snapshotsAmong(ctx, urns);
    final Set<Urn> kept = new HashSet<>(urns);
    kept.removeAll(snapshots);
    return kept;
  }

  /**
   * The HEAD of a snapshot (for a column copy, HEAD's column URN), from the key row's {@code
   * versionSnapshotHead}. Empty for a non-snapshot or a marked row without a HEAD pointer.
   *
   * @param ctx context whose aspect retriever reads the key row
   * @param urn any URN
   */
  @Nonnull
  public static Optional<Urn> headOf(@Nonnull OperationContext ctx, @Nonnull Urn urn) {
    final String head = lookup(ctx, Set.of(urn), true).get(urn);
    return head == null || head.isEmpty() ? Optional.empty() : Optional.of(UrnUtils.getUrn(head));
  }

  /**
   * Stamps the snapshot marker, and the HEAD pointer, on a change log for a snapshot URN that
   * carries no marker on either side. Replays (restore and backfill steps) can emit change logs
   * with empty or fresh system metadata; without the marker, consumers would treat the snapshot as
   * a live entity. URNs that fail the pre-filter cost nothing; the others cost one primary key-row
   * read. The positive cache is not trusted here: another pod may have hard-deleted the snapshot
   * and a live entity may have taken its URN. A hard delete is not stamped here: its key row is
   * gone, and its previous system metadata already carries the marker of the deleted row.
   *
   * @param ctx context whose aspect retriever reads the key row
   * @param urn the change log's entity URN
   * @param changeLog the change log about to be produced; mutated when stamped
   */
  public static void stampChangeLog(
      @Nonnull OperationContext ctx, @Nonnull Urn urn, @Nonnull MetadataChangeLog changeLog) {
    if (!mightBeSnapshot(ctx.getEntityRegistry(), urn)
        || VersionSnapshotMarker.isSnapshotEvent(
            urn, changeLog.getSystemMetadata(), changeLog.getPreviousSystemMetadata())) {
      return;
    }
    final String head = lookup(ctx, Set.of(urn), false).get(urn);
    if (head == null) {
      return;
    }
    final SystemMetadata target =
        changeLog.hasSystemMetadata() ? changeLog.getSystemMetadata() : new SystemMetadata();
    VersionSnapshotMarker.mark(target, urn);
    if (!head.isEmpty()) {
      target.getProperties().put(VersionSnapshotMarker.HEAD_KEY, head);
    }
    changeLog.setSystemMetadata(target);
  }

  /**
   * The edges an event on a version snapshot may draw in the graph: {@code VersionOf} edges
   * (version-set membership), and edges to another snapshot whose relationship the snapshot's
   * policy lists in {@code includedRelationships}. Lineage, edges to live entities and unlisted
   * relationships are dropped. Only the listed edges' destinations are looked up, together, in one
   * read per entity type.
   *
   * @param ctx context whose aspect retriever reads the destinations' key rows
   * @param rules the snapshot policy, read for the relationships the snapshot's type keeps
   * @param snapshotUrn the snapshot the event is on
   * @param edges the edges the event's aspect declares
   */
  @Nonnull
  public static List<Edge> snapshotEdges(
      @Nonnull OperationContext ctx,
      @Nonnull VersionSnapshotRules rules,
      @Nonnull Urn snapshotUrn,
      @Nonnull List<Edge> edges) {
    if (edges.isEmpty()) {
      return edges;
    }
    final Set<String> includedRelationships = includedRelationships(rules, snapshotUrn, edges);
    final Set<Urn> destinations = new HashSet<>();
    for (Edge edge : edges) {
      if (isIncluded(edge, includedRelationships)) {
        destinations.add(edge.getDestination());
      }
    }
    final Set<Urn> snapshots =
        destinations.isEmpty() ? Set.of() : snapshotsAmong(ctx, destinations);
    final List<Edge> kept = new ArrayList<>();
    for (Edge edge : edges) {
      final boolean isIncludedEdgeToSnapshot =
          isIncluded(edge, includedRelationships) && snapshots.contains(edge.getDestination());
      if (isVersionOf(edge) || isIncludedEdgeToSnapshot) {
        kept.add(edge);
      }
    }
    return kept;
  }

  /**
   * {@code diff} limited to the edges a version snapshot may draw ({@link #snapshotEdges}). An
   * existing edge the snapshot may not draw is removed rather than updated, as it would be if the
   * aspect no longer declared it.
   */
  @Nonnull
  public static EdgeDiff snapshotEdgeDiff(
      @Nonnull OperationContext ctx,
      @Nonnull VersionSnapshotRules rules,
      @Nonnull Urn snapshotUrn,
      @Nonnull EdgeDiff diff) {
    final List<Edge> declared = new ArrayList<>(diff.getEdgesToAdd());
    declared.addAll(diff.getEdgesToUpdate());
    final Set<Edge> allowed = new HashSet<>(snapshotEdges(ctx, rules, snapshotUrn, declared));
    final List<Edge> toAdd = new ArrayList<>();
    for (Edge edge : diff.getEdgesToAdd()) {
      if (allowed.contains(edge)) {
        toAdd.add(edge);
      }
    }
    final List<Edge> toRemove = new ArrayList<>(diff.getEdgesToRemove());
    final List<Edge> toUpdate = new ArrayList<>();
    for (Edge edge : diff.getEdgesToUpdate()) {
      (allowed.contains(edge) ? toUpdate : toRemove).add(edge);
    }
    return new EdgeDiff(toAdd, toRemove, toUpdate);
  }

  /**
   * The relationships a snapshot of {@code snapshotUrn}'s type keeps to other snapshots, read from
   * its policy only when some edge could use them. The event's type is the right one to read: an
   * edge whose source isn't the snapshot is either lineage, which no policy can list, or comes from
   * the snapshot's own columns (e.g. ForeignKeyTo from its fields). Column copies keep only
   * VersionOf. When the policy can't be read, the snapshot keeps only VersionOf too: it stays
   * inert, and its other edges come back with a force-indexing restore once the policy is fixed.
   */
  @Nonnull
  private static Set<String> includedRelationships(
      @Nonnull VersionSnapshotRules rules,
      @Nonnull Urn snapshotUrn,
      @Nonnull Collection<Edge> edges) {
    final boolean onlyVersionOf = edges.stream().allMatch(VersionSnapshotMarkers::isVersionOf);
    final boolean isColumnCopy = SCHEMA_FIELD_ENTITY_NAME.equals(snapshotUrn.getEntityType());
    if (onlyVersionOf || isColumnCopy) {
      return Set.of();
    }
    try {
      return rules
          .rule(snapshotUrn.getEntityType())
          .map(SnapshotRule::includedRelationships)
          .orElse(Set.of());
    } catch (RuntimeException e) {
      log.error(
          "Could not read the version snapshot policy of {}; snapshot {} keeps only its VersionOf"
              + " edges in the graph",
          snapshotUrn.getEntityType(),
          snapshotUrn,
          e);
      return Set.of();
    }
  }

  /**
   * The edge sources a snapshot event may clear by source and relationship type: the snapshot
   * itself and its own column copies. A snapshot's fine-grained lineage can name HEAD's live
   * columns as downstreams (a column with no copy keeps its live reference), and a removal by
   * source would otherwise delete HEAD's own column edges, since it doesn't look at who owns the
   * edge.
   *
   * @param snapshotUrn the snapshot the event is on
   * @param sources the sources the event's aspect declares edges from
   */
  @Nonnull
  public static Set<Urn> snapshotRemovalSources(
      @Nonnull Urn snapshotUrn, @Nonnull Collection<Urn> sources) {
    final Set<Urn> owned = new HashSet<>();
    for (Urn source : sources) {
      final boolean isOwnColumn = snapshotUrn.equals(SnapshotColumns.parentOf(source));
      if (snapshotUrn.equals(source) || isOwnColumn) {
        owned.add(source);
      }
    }
    return owned;
  }

  private static boolean isIncluded(@Nonnull Edge edge, @Nonnull Set<String> included) {
    return included.contains(edge.getRelationshipType());
  }

  private static boolean isVersionOf(@Nonnull Edge edge) {
    return VERSION_OF_RELATIONSHIP_NAME.equals(edge.getRelationshipType());
  }

  /**
   * Pre-filter only: false means certainly not a snapshot, true means "look it up".
   *
   * @param registry the entity registry
   * @param urn any URN
   */
  public static boolean mightBeSnapshot(@Nonnull EntityRegistry registry, @Nonnull Urn urn) {
    if (!urn.toString().contains(VersionSnapshotMarker.URN_SEPARATOR)) {
      return false;
    }
    if (SCHEMA_FIELD_ENTITY_NAME.equals(urn.getEntityType())) {
      return urn.getEntityKey().size() > 0
          && urn.getEntityKey().get(0).contains(VersionSnapshotMarker.URN_SEPARATOR);
    }
    return registry
        .findEntitySpec(urn.getEntityType())
        .map(spec -> spec.hasAspect(VERSION_PROPERTIES_ASPECT_NAME))
        .orElse(false);
  }

  /**
   * Records a URN just written as a snapshot (the create path may call this to warm the cache).
   *
   * @param snapshotUrn the snapshot or column copy
   * @param head its HEAD (HEAD's column for a column copy), or null when unknown
   */
  public static void remember(@Nonnull Urn snapshotUrn, @Nullable Urn head) {
    POSITIVE.put(snapshotUrn, head == null ? "" : head.toString());
  }

  /**
   * Drops a URN from the positive cache (its key row was hard-deleted).
   *
   * @param urn the URN whose key row was deleted
   */
  public static void forget(@Nonnull Urn urn) {
    POSITIVE.invalidate(urn);
  }

  /** Test hook: forget everything cached. */
  public static void clearCache() {
    POSITIVE.invalidateAll();
  }
}

package com.linkedin.metadata.graph.cache.store;

import com.google.common.annotations.VisibleForTesting;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryEvictedListener;
import com.hazelcast.map.listener.EntryExpiredListener;
import com.hazelcast.map.listener.EntryRemovedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties;
import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties.ScopeMode;
import com.linkedin.metadata.graph.cache.CacheStatus;
import com.linkedin.metadata.graph.cache.FullWalkEdge;
import com.linkedin.metadata.graph.cache.FullWalkPublishResult;
import com.linkedin.metadata.graph.cache.FullWalkWriteBack;
import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphDefinition;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.GraphBounds;
import com.linkedin.metadata.graph.cache.config.EntityGraphRegistry;
import com.linkedin.metadata.graph.cache.service.freshness.SnapshotFreshnessEvaluator;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphEndpoints;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotBuilder;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotEditor;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotEditor.FullWalkEdit;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphView;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage.DirectionCoverage;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class EntityGraphDistributedStore {

  /** Topology fingerprint for failure tombstones (empty edge set). */
  static final String TOMBSTONE_FINGERPRINT = "tombstone";

  private static final int MAX_VISIBILITY_WATERMARKS = 16;
  private static final long[] NO_WATERMARKS = new long[0];

  private record CachedWatermarks(long[] values, long loadedAtMillis) {}

  private final EntityGraphRegistry registry;
  @Nullable private final IMap<String, EntityGraphSnapshot> fullSnapshots;
  private final Map<String, IMap<String, EntityGraphSnapshot>> partialSnapshotsByGraphId;
  private final IMap<String, EntityGraphOperationalStatus> status;
  private final IMap<String, Long> invalidationGenerations;
  private final IMap<String, long[]> visibilityWatermarks;
  private final Map<String, CachedWatermarks> watermarkCache = new ConcurrentHashMap<>();
  @VisibleForTesting final PartialSeedIndex partialSeedIndex = new PartialSeedIndex();
  private final Consumer<String> onSnapshotUpdated;

  public EntityGraphDistributedStore(
      @Nonnull HazelcastInstance hazelcastInstance,
      @Nonnull EntityGraphRegistry registry,
      @Nonnull Consumer<String> onSnapshotUpdated) {
    this.registry = registry;
    this.onSnapshotUpdated = onSnapshotUpdated;
    if (registry.hasFullScopeGraphs()) {
      this.fullSnapshots = hazelcastInstance.getMap(EntityGraphCacheProperties.FULL_SNAPSHOTS_MAP);
      registerSnapshotListeners(fullSnapshots, onSnapshotUpdated);
    } else {
      this.fullSnapshots = null;
    }
    this.partialSnapshotsByGraphId = new HashMap<>();
    for (String graphId : registry.getGraphsById().keySet()) {
      EntityGraphDefinition definition = registry.getDefinition(graphId);
      if (definition != null && definition.getScope().getMode() == ScopeMode.PARTIAL) {
        IMap<String, EntityGraphSnapshot> partialMap =
            hazelcastInstance.getMap(EntityGraphCacheProperties.partialSnapshotsMapName(graphId));
        partialSnapshotsByGraphId.put(graphId, partialMap);
        registerSnapshotListeners(partialMap, onSnapshotUpdated);
      }
    }
    this.status = hazelcastInstance.getMap(EntityGraphCacheProperties.STATUS_MAP);
    this.invalidationGenerations =
        hazelcastInstance.getMap(EntityGraphCacheProperties.INVALIDATION_GENERATION_MAP);
    this.visibilityWatermarks =
        hazelcastInstance.getMap(EntityGraphCacheProperties.VISIBILITY_WATERMARK_MAP);
  }

  private static void registerSnapshotListeners(
      @Nonnull IMap<String, EntityGraphSnapshot> snapshots,
      @Nonnull Consumer<String> onSnapshotUpdated) {
    SnapshotChangeListener listener = new SnapshotChangeListener(onSnapshotUpdated);
    snapshots.addLocalEntryListener(listener);
  }

  private static final class SnapshotChangeListener
      implements EntryAddedListener<String, EntityGraphSnapshot>,
          EntryUpdatedListener<String, EntityGraphSnapshot>,
          EntryRemovedListener<String, EntityGraphSnapshot>,
          EntryEvictedListener<String, EntityGraphSnapshot>,
          EntryExpiredListener<String, EntityGraphSnapshot> {

    private final Consumer<String> onSnapshotUpdated;

    private SnapshotChangeListener(@Nonnull Consumer<String> onSnapshotUpdated) {
      this.onSnapshotUpdated = onSnapshotUpdated;
    }

    @Override
    public void entryAdded(@Nonnull EntryEvent<String, EntityGraphSnapshot> event) {
      onSnapshotUpdated.accept(event.getKey());
    }

    @Override
    public void entryUpdated(@Nonnull EntryEvent<String, EntityGraphSnapshot> event) {
      onSnapshotUpdated.accept(event.getKey());
    }

    @Override
    public void entryRemoved(@Nonnull EntryEvent<String, EntityGraphSnapshot> event) {
      onSnapshotUpdated.accept(event.getKey());
    }

    // Partial maps evict at their per-node cap and may expire by TTL; without these the seed index
    // keeps pointing at snapshots that are gone.
    @Override
    public void entryEvicted(@Nonnull EntryEvent<String, EntityGraphSnapshot> event) {
      onSnapshotUpdated.accept(event.getKey());
    }

    @Override
    public void entryExpired(@Nonnull EntryEvent<String, EntityGraphSnapshot> event) {
      onSnapshotUpdated.accept(event.getKey());
    }
  }

  /**
   * Makes the seed index match the map's current copy of {@code cacheKey}. Each step is followed by
   * a re-read, and the loop repeats until the copy just applied is still current. A publish that
   * lands between the read and the index or removal is therefore indexed here instead of being
   * rolled back or dropped. Every writer refreshes after its write, so the last refresh sees the
   * latest copy.
   */
  public void refreshPartialSeedIndex(@Nonnull String cacheKey) {
    EntityGraphSnapshot snapshot = getSnapshot(cacheKey);
    while (true) {
      applyToSeedIndex(cacheKey, snapshot);
      EntityGraphSnapshot current = getSnapshot(cacheKey);
      if (sameVersion(snapshot, current)) {
        return;
      }
      snapshot = current;
    }
  }

  private void applyToSeedIndex(@Nonnull String cacheKey, @Nullable EntityGraphSnapshot snapshot) {
    if (snapshot == null
        || snapshot.getEdges() == null
        || snapshot.getEdges().isEmpty()
        || CacheStatus.INVALID.name().equals(snapshot.getCacheStatus())) {
      partialSeedIndex.removeCacheKey(cacheKey);
      return;
    }
    EntityGraphDefinition definition = registry.getDefinition(snapshot.getGraphId());
    if (definition != null && definition.getScope().getMode() == ScopeMode.PARTIAL) {
      partialSeedIndex.indexSnapshot(snapshot);
    }
  }

  private static boolean sameVersion(
      @Nullable EntityGraphSnapshot a, @Nullable EntityGraphSnapshot b) {
    if (a == null || b == null) {
      return a == b;
    }
    return a.getGeneration() == b.getGeneration()
        && a.getBuiltAtMillis() == b.getBuiltAtMillis()
        && Objects.equals(a.getTopologyFingerprint(), b.getTopologyFingerprint());
  }

  @Nullable
  public EntityGraphSnapshot getSnapshot(@Nonnull String cacheKey) {
    return snapshotsForKey(cacheKey).get(cacheKey);
  }

  /**
   * {@code -1} when this member has no full-snapshot map. {@link IMap#size()} is a cluster call.
   */
  public int fullSnapshotCount() {
    return fullSnapshots == null ? -1 : fullSnapshots.size();
  }

  /**
   * {@code -1} when this graph has no partial snapshot map. {@link IMap#size()} is a cluster call.
   */
  public int partialSnapshotCount(@Nonnull String graphId) {
    IMap<String, EntityGraphSnapshot> partialSnapshots = partialSnapshotsByGraphId.get(graphId);
    return partialSnapshots == null ? -1 : partialSnapshots.size();
  }

  /** Generation is embedded in the published snapshot (single source of truth). */
  public long getGeneration(@Nonnull String cacheKey) {
    EntityGraphSnapshot snapshot = getSnapshot(cacheKey);
    return snapshot == null ? 0L : snapshot.getGeneration();
  }

  /** Per-graph invalidation generation; incremented on drop or surgical delete. */
  public long getInvalidationGeneration(@Nonnull String graphId) {
    Long generation = invalidationGenerations.get(graphId);
    return generation == null ? 0L : generation;
  }

  private void recordInvalidationGeneration(@Nonnull String graphId) {
    invalidationGenerations.compute(graphId, (key, current) -> current == null ? 1L : current + 1L);
  }

  /**
   * Ascending epoch millis at which writes to {@code graphId} become searchable in the source
   * index, or empty when none was recorded. A snapshot is superseded once the first of them after
   * its build time has passed. Reads are cached locally for half the graph's {@code
   * invalidation.marginSeconds}, so a pod sees another pod's write later by less than the margin
   * that is already added to every bound. A graph without a margin is not cached.
   */
  @Nonnull
  public long[] getVisibilityWatermarks(@Nonnull String graphId) {
    long now = System.currentTimeMillis();
    CachedWatermarks cached = watermarkCache.get(graphId);
    if (cached != null && now - cached.loadedAtMillis() < watermarkCacheMillis(graphId)) {
      return cached.values();
    }
    long[] values = visibilityWatermarks.get(graphId);
    long[] result = values == null ? NO_WATERMARKS : values;
    watermarkCache.put(graphId, new CachedWatermarks(result, now));
    return result;
  }

  /**
   * Records that a write to {@code graphId} becomes searchable at {@code visibleAtMillis}. Every
   * write keeps its own entry, so writes that keep arriving cannot push the moment a snapshot is
   * superseded further out: the snapshot is superseded at the first write after its build. Entries
   * older than the graph's time-to-live no longer matter and are dropped, and the list is capped by
   * merging the closest neighbours, which can only delay a supersede, never lose one.
   */
  public void recordVisibilityWatermark(@Nonnull String graphId, long visibleAtMillis) {
    EntityGraphDefinition definition = registry.getDefinition(graphId);
    long retainMillis = definition == null ? 0L : definition.getPopulationIntervalSeconds() * 1000L;
    long keepFrom = System.currentTimeMillis() - retainMillis;
    visibilityWatermarks.compute(
        graphId, (key, current) -> addWatermark(current, visibleAtMillis, keepFrom));
    watermarkCache.remove(graphId);
  }

  @Nonnull
  static long[] addWatermark(@Nullable long[] current, long visibleAtMillis, long keepFromMillis) {
    TreeSet<Long> values = new TreeSet<>();
    if (current != null) {
      for (long value : current) {
        if (value >= keepFromMillis) {
          values.add(value);
        }
      }
    }
    values.add(visibleAtMillis);
    List<Long> sorted = new ArrayList<>(values);
    while (sorted.size() > MAX_VISIBILITY_WATERMARKS) {
      int drop = 0;
      long smallestGap = Long.MAX_VALUE;
      for (int i = 0; i < sorted.size() - 1; i++) {
        long gap = sorted.get(i + 1) - sorted.get(i);
        if (gap < smallestGap) {
          smallestGap = gap;
          drop = i;
        }
      }
      sorted.remove(drop);
    }
    return sorted.stream().mapToLong(Long::longValue).toArray();
  }

  /**
   * Freshness is checked on every read, so the list is not fetched from the cluster each time. Half
   * the margin keeps the added delay inside the margin every bound already carries.
   */
  private long watermarkCacheMillis(@Nonnull String graphId) {
    EntityGraphDefinition definition = registry.getDefinition(graphId);
    return definition == null ? 0L : definition.getInvalidationMarginSeconds() * 500L;
  }

  private static long maxWalkMillis(@Nonnull EntityGraphDefinition definition) {
    return definition.getInvalidationMaxWalkSeconds() > 0
        ? definition.getInvalidationMaxWalkSeconds() * 1000L
        : SnapshotFreshnessEvaluator.staleBuildingMillis(definition);
  }

  /** True when a recorded write became searchable within the last {@code windowMillis}. */
  private boolean visibilityRecentlyPassed(@Nonnull String graphId, long windowMillis) {
    long now = System.currentTimeMillis();
    for (long watermark : getVisibilityWatermarks(graphId)) {
      if (watermark <= now && now - watermark <= windowMillis) {
        return true;
      }
    }
    return false;
  }

  /**
   * True when the stored snapshot is older than the time-to-live or was built before a write that
   * has since become searchable.
   */
  private boolean isStaleOrSuperseded(
      @Nonnull EntityGraphSnapshot snapshot, @Nonnull EntityGraphDefinition definition) {
    if (SnapshotFreshnessEvaluator.isStale(snapshot, definition)) {
      return true;
    }
    return definition.usesInvalidationVisibility()
        && SnapshotFreshnessEvaluator.isSuperseded(
            snapshot, getVisibilityWatermarks(definition.getGraphId()));
  }

  /**
   * Resolves cache status for a key: {@code entityGraphStatus} when present, else embedded {@code
   * cacheStatus} on the snapshot, else {@link CacheStatus#ABSENT} (cold miss — not {@link
   * CacheStatus#BUILDING}).
   */
  @Nonnull
  public CacheStatus getStatus(@Nonnull String cacheKey) {
    EntityGraphOperationalStatus operational = status.get(cacheKey);
    if (operational != null) {
      try {
        return operational.cacheStatus();
      } catch (IllegalArgumentException e) {
        log.warn(
            "Unknown entity graph cache status '{}' for key {}", operational.getStatus(), cacheKey);
      }
    }
    EntityGraphSnapshot snapshot = getSnapshot(cacheKey);
    if (snapshot != null && snapshot.getCacheStatus() != null) {
      try {
        return CacheStatus.valueOf(snapshot.getCacheStatus());
      } catch (IllegalArgumentException e) {
        log.warn(
            "Unknown entity graph cache status '{}' embedded in snapshot for key {}",
            snapshot.getCacheStatus(),
            cacheKey);
      }
    }
    return CacheStatus.ABSENT;
  }

  /**
   * Claims a distributed rebuild lease via atomic {@code status.compute}. Returns false when
   * another pod holds a non-stale {@link CacheStatus#BUILDING} lease.
   */
  public boolean tryClaimRebuild(@Nonnull String cacheKey, long staleBuildingMillis) {
    boolean[] claimed = {false};
    long now = System.currentTimeMillis();
    status.compute(
        cacheKey,
        (key, current) -> {
          if (current == null) {
            claimed[0] = true;
            return EntityGraphOperationalStatus.of(CacheStatus.BUILDING, now);
          }
          if (current.cacheStatus() == CacheStatus.BUILDING) {
            if (isStaleClaim(current, staleBuildingMillis)) {
              claimed[0] = true;
              return EntityGraphOperationalStatus.of(CacheStatus.BUILDING, now);
            }
            return current;
          }
          claimed[0] = true;
          return EntityGraphOperationalStatus.of(CacheStatus.BUILDING, now);
        });
    return claimed[0];
  }

  /**
   * True when {@code cacheKey} still holds a snapshot readers can serve. Failure tombstones are not
   * servable.
   */
  public boolean hasServableSnapshot(@Nonnull String cacheKey) {
    EntityGraphSnapshot snapshot = getSnapshot(cacheKey);
    return snapshot != null && isServable(snapshot);
  }

  /**
   * Records a failed refresh without tombstoning {@code cacheKey}. Drops the {@code BUILDING} lease
   * so reads fall back to the embedded {@code ACTIVE} snapshot, and stores retry suppression on a
   * side status key.
   */
  public void suppressRebuildKeepingSnapshot(
      @Nonnull String cacheKey, @Nonnull CacheStatus failureStatus) {
    releaseRebuildClaim(cacheKey);
    status.put(
        EntityGraphCacheKeys.rebuildSuppressionKey(cacheKey),
        failureStatus == CacheStatus.COOLDOWN
            ? EntityGraphOperationalStatus.of(failureStatus, System.currentTimeMillis())
            : EntityGraphOperationalStatus.of(failureStatus));
  }

  public void clearRebuildSuppression(@Nonnull String cacheKey) {
    status.remove(EntityGraphCacheKeys.rebuildSuppressionKey(cacheKey));
  }

  @Nullable
  public EntityGraphOperationalStatus getRebuildSuppression(@Nonnull String cacheKey) {
    return status.get(EntityGraphCacheKeys.rebuildSuppressionKey(cacheKey));
  }

  /** Drops a {@link CacheStatus#BUILDING} lease when a claimed rebuild does not publish. */
  public void releaseRebuildClaim(@Nonnull String cacheKey) {
    status.compute(
        cacheKey,
        (key, current) ->
            current != null && current.cacheStatus() == CacheStatus.BUILDING ? null : current);
  }

  /**
   * Publishes {@link CacheStatus#ACTIVE} in a single snapshot-map write ({@code cacheStatus}
   * embedded on the snapshot). Clears any {@code BUILDING} lease from {@code entityGraphStatus}.
   *
   * <p>A build that read its source before the stored snapshot's build started does not replace it,
   * so a slow build that finishes late cannot move the cache back in time. Returns false in that
   * case. Failure tombstones carry no content and are always replaced.
   */
  public boolean publish(@Nonnull EntityGraphSnapshot snapshot, @Nonnull CacheStatus cacheStatus) {
    if (cacheStatus != CacheStatus.ACTIVE) {
      throw new IllegalArgumentException(
          "publish only supports ACTIVE snapshots; use markCooldown/markOverLimit/markInvalid for "
              + cacheStatus);
    }
    String key = snapshot.getCacheKey();
    String statusName = cacheStatus.name();
    List<EntityGraphSnapshot.DirectedEdge> edges =
        snapshot.getEdges() != null ? snapshot.getEdges() : List.of();
    boolean[] published = {false};
    snapshotsForKey(key)
        .compute(
            key,
            (ignored, existing) -> {
              if (existing != null
                  && isServable(existing)
                  && existing.getBuiltAtMillis() > snapshot.getBuiltAtMillis()) {
                return existing;
              }
              published[0] = true;
              return EntityGraphSnapshot.builder()
                  .graphId(snapshot.getGraphId())
                  .cacheKey(key)
                  .generation((existing == null ? 0L : existing.getGeneration()) + 1L)
                  .buildSource(snapshot.getBuildSource())
                  .builtAtMillis(snapshot.getBuiltAtMillis())
                  .edges(edges)
                  .vertexCount(snapshot.getVertexCount())
                  .edgeCount(snapshot.getEdgeCount())
                  .topologyFingerprint(snapshot.getTopologyFingerprint())
                  .traversalCoverage(snapshot.getTraversalCoverage())
                  .cacheStatus(statusName)
                  .build();
            });
    status.remove(key);
    refreshPartialSeedIndex(key);
    return published[0];
  }

  /**
   * Moves the stored snapshot's build time forward when a rebuild produced the same topology.
   * Without this, an unchanged topology would stay older than a visibility watermark and be rebuilt
   * on every read. A rebuild that disagrees with the stored snapshot confirms nothing and leaves it
   * alone, as does one that read its source earlier. Never moves the build time backward.
   */
  public void refreshBuiltAt(@Nonnull String cacheKey, @Nonnull EntityGraphSnapshot confirmed) {
    snapshotsForKey(cacheKey)
        .computeIfPresent(
            cacheKey,
            (key, existing) ->
                isServable(existing)
                        && existing.getBuiltAtMillis() < confirmed.getBuiltAtMillis()
                        && Objects.equals(
                            existing.getTopologyFingerprint(), confirmed.getTopologyFingerprint())
                    ? existing.toBuilder().builtAtMillis(confirmed.getBuiltAtMillis()).build()
                    : existing);
  }

  public static boolean isServable(@Nonnull EntityGraphSnapshot snapshot) {
    if (TOMBSTONE_FINGERPRINT.equals(snapshot.getTopologyFingerprint())) {
      return false;
    }
    String embedded = snapshot.getCacheStatus();
    return embedded == null || CacheStatus.ACTIVE.name().equals(embedded);
  }

  public void markCooldown(@Nonnull String cacheKey) {
    status.put(
        cacheKey,
        EntityGraphOperationalStatus.of(CacheStatus.COOLDOWN, System.currentTimeMillis()));
    writeFailureTombstoneIfSnapshotKey(cacheKey, CacheStatus.COOLDOWN);
  }

  public void markOverLimit(@Nonnull String cacheKey) {
    status.put(cacheKey, EntityGraphOperationalStatus.of(CacheStatus.OVER_LIMIT));
    writeFailureTombstoneIfSnapshotKey(cacheKey, CacheStatus.OVER_LIMIT);
  }

  public void markInvalid(@Nonnull String cacheKey) {
    status.put(cacheKey, EntityGraphOperationalStatus.of(CacheStatus.INVALID));
    writeFailureTombstoneIfSnapshotKey(cacheKey, CacheStatus.INVALID);
  }

  public boolean shouldSkipPublish(
      @Nonnull String cacheKey, @Nonnull EntityGraphSnapshot candidate) {
    EntityGraphSnapshot existing = getSnapshot(cacheKey);
    if (existing == null) {
      return false;
    }
    CacheStatus cacheStatus = getStatus(cacheKey);
    // A rebuild holds BUILDING on the same key it is about to publish. That lease must not let a
    // depth-capped snapshot replace a fresh trusted walk.
    if (cacheStatus != CacheStatus.ACTIVE && cacheStatus != CacheStatus.BUILDING) {
      return false;
    }
    TraversalCoverage candidateCoverage = candidate.getTraversalCoverage();
    if (freshTrustedWalkWouldBeLost(existing, candidateCoverage)) {
      return true;
    }
    if (cacheStatus != CacheStatus.ACTIVE) {
      return false;
    }
    if (candidateCoverage == null) {
      return false;
    }
    EntityGraphDefinition definition = registry.getDefinition(existing.getGraphId());
    if (definition != null
        && isStaleOrSuperseded(existing, definition)
        && replacesTrustedDirection(existing.getTraversalCoverage(), candidateCoverage)) {
      return false;
    }
    if (!candidate.getTopologyFingerprint().equals(existing.getTopologyFingerprint())) {
      return false;
    }
    return !candidateCoverage.isStrictImprovementOver(existing.getTraversalCoverage());
  }

  /**
   * A fresh trusted walk is the more complete snapshot. Skip a publish that would drop it,
   * including when the candidate fingerprint differs, until the snapshot is stale.
   */
  private boolean freshTrustedWalkWouldBeLost(
      @Nonnull EntityGraphSnapshot existing, @Nullable TraversalCoverage candidateCoverage) {
    TraversalCoverage existingCoverage = existing.getTraversalCoverage();
    if (existingCoverage == null || !existingCoverage.hasTrustedFullWalk()) {
      return false;
    }
    EntityGraphDefinition definition = registry.getDefinition(existing.getGraphId());
    if (definition == null || isStaleOrSuperseded(existing, definition)) {
      return false;
    }
    if (candidateCoverage == null) {
      return true;
    }
    for (DirectionCoverage direction : existingCoverage.getDirections()) {
      if (!direction.isTrustedFullWalk()) {
        continue;
      }
      DirectionCoverage replacement = candidateCoverage.getDirection(direction.getDirection());
      if (replacement == null || !replacement.isTrustedFullWalk()) {
        return true;
      }
    }
    return false;
  }

  /**
   * True when {@code candidate} carries a direction that {@code existing} stamped as a trusted full
   * walk and the candidate no longer marks that direction trusted. A stale snapshot must publish so
   * the stamp does not stick forever.
   */
  private static boolean replacesTrustedDirection(
      @Nullable TraversalCoverage existing, @Nonnull TraversalCoverage candidate) {
    if (existing == null) {
      return false;
    }
    for (DirectionCoverage direction : existing.getDirections()) {
      if (!direction.isTrustedFullWalk()) {
        continue;
      }
      DirectionCoverage replacement = candidate.getDirection(direction.getDirection());
      if (replacement != null && !replacement.isTrustedFullWalk()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Publishes a walk the caller already finished. The invalidation generation is checked inside the
   * same {@link IMap#compute} as the edge replace. Does not bump the invalidation generation and
   * does not write an {@link CacheStatus#OVER_LIMIT} tombstone.
   */
  @Nonnull
  public FullWalkPublishResult publishFullWalk(
      @Nullable EntityGraphDefinition definition, @Nonnull FullWalkWriteBack writeBack) {
    if (writeBack.getSeeds() == null || writeBack.getSeeds().isEmpty()) {
      return FullWalkPublishResult.REJECTED_SIGNAL;
    }
    if (writeBack.isTruncated()) {
      return FullWalkPublishResult.REJECTED_TRUNCATED;
    }
    if (definition == null || definition.getScope().getMode() != ScopeMode.PARTIAL) {
      return FullWalkPublishResult.REJECTED_NOT_PARTIAL;
    }
    if (definition.getBuildSource() != writeBack.getSource()) {
      return FullWalkPublishResult.REJECTED_SOURCE;
    }
    // Without a start time the walk may have read the index before a write that has since become
    // searchable. A walk is bounded by invalidation.maxWalkSeconds (the rebuild lease when unset),
    // so only writes that became searchable within that window can be missed. A write still
    // pending is handled by the build time alone: the walk finishes before it and is superseded
    // when it lands.
    if (writeBack.getWalkStartedAtMillis() <= 0
        && definition.usesInvalidationVisibility()
        && visibilityRecentlyPassed(definition.getGraphId(), maxWalkMillis(definition))) {
      return FullWalkPublishResult.REJECTED_START_UNKNOWN;
    }
    // Checked again inside compute below; rejecting here first skips the key resolution.
    if (getInvalidationGeneration(writeBack.getGraphId())
        != writeBack.getInvalidationGenerationAtStart()) {
      return FullWalkPublishResult.REJECTED_GENERATION;
    }
    List<DirectedEdge> walkedEdges = toDirectedEdges(writeBack.getEdges());
    WalkKeys walkKeys = resolveWalkKeys(writeBack, walkedEdges);
    if (walkKeys.splitSeeds()) {
      return FullWalkPublishResult.REJECTED_SPLIT_COMPONENTS;
    }
    final Set<String> resolvedKeys = walkKeys.keys();
    boolean create = resolvedKeys.isEmpty();
    if (create && walkedEdges.isEmpty()) {
      return FullWalkPublishResult.REJECTED_EMPTY_CREATE;
    }
    String cacheKey;
    if (create) {
      List<DirectedEdge> createdEdges =
          new EntityGraphView(List.of())
              .replacingClosure(writeBack.getDirection(), writeBack.getSeeds(), walkedEdges)
              .getEdges();
      if (!new EntityGraphView(createdEdges).isSingleWeakComponent()) {
        return FullWalkPublishResult.REJECTED_SPLIT_COMPONENTS;
      }
      cacheKey =
          EntityGraphCacheKeys.componentCacheKey(
              writeBack.getGraphId(),
              writeBack.getSource(),
              EntityGraphSnapshotBuilder.topologyFingerprint(createdEdges));
    } else {
      cacheKey = resolvedKeys.iterator().next();
    }
    int maxVertices = definition.getBounds().getMaxVertices();
    int maxEdges = definition.getBounds().getMaxEdges().orElse(Integer.MAX_VALUE);
    int configuredMaxDepth = definition.getScope().getMaxDepth();
    long[] watermarks =
        definition.usesInvalidationVisibility()
            ? getVisibilityWatermarks(definition.getGraphId())
            : null;
    FullWalkPublishResult[] outcome = {FullWalkPublishResult.PUBLISHED};
    boolean[] evictedStale = {false};
    snapshotsForKey(cacheKey)
        .compute(
            cacheKey,
            (key, existing) -> {
              long currentGeneration = getInvalidationGeneration(writeBack.getGraphId());
              if (currentGeneration != writeBack.getInvalidationGenerationAtStart()) {
                outcome[0] = FullWalkPublishResult.REJECTED_GENERATION;
                return existing;
              }
              long builtAtMillis =
                  writeBack.getWalkStartedAtMillis() > 0
                      ? writeBack.getWalkStartedAtMillis()
                      : System.currentTimeMillis();
              if (existing != null
                  && isServable(existing)
                  && existing.getBuiltAtMillis() > builtAtMillis) {
                outcome[0] = FullWalkPublishResult.REJECTED_OUTDATED;
                return existing;
              }
              boolean staleExisting =
                  existing != null
                      && (!isServable(existing)
                          || SnapshotFreshnessEvaluator.isStale(existing, definition)
                          || (watermarks != null
                              && SnapshotFreshnessEvaluator.isSuperseded(existing, watermarks)));
              long generation = existing == null ? 1L : existing.getGeneration() + 1L;
              String buildSource =
                  existing != null && existing.getBuildSource() != null
                      ? existing.getBuildSource()
                      : writeBack.getSource().name().toLowerCase(java.util.Locale.ROOT);
              FullWalkEdit edit =
                  EntityGraphSnapshotEditor.applyFullWalk(
                      staleExisting ? null : existing,
                      writeBack.getGraphId(),
                      key,
                      buildSource,
                      builtAtMillis,
                      generation,
                      writeBack.getDirection(),
                      writeBack.getSeeds(),
                      walkedEdges,
                      configuredMaxDepth);
              if (!edit.isContainsAllSeeds() || edit.getSnapshot() == null) {
                outcome[0] = FullWalkPublishResult.REJECTED_EMPTY_CREATE;
                if (staleExisting) {
                  evictedStale[0] = true;
                  return null;
                }
                return existing;
              }
              EntityGraphSnapshot updated = edit.getSnapshot();
              if (updated.getVertexCount() > maxVertices || updated.getEdgeCount() > maxEdges) {
                outcome[0] = FullWalkPublishResult.REJECTED_BOUNDS;
                return existing;
              }
              if (!new EntityGraphView(updated.getEdges()).isSingleWeakComponent()) {
                outcome[0] = FullWalkPublishResult.REJECTED_SPLIT_COMPONENTS;
                return existing;
              }
              outcome[0] = FullWalkPublishResult.PUBLISHED;
              return updated;
            });
    if (outcome[0] == FullWalkPublishResult.PUBLISHED) {
      status.remove(cacheKey);
      refreshPartialSeedIndex(cacheKey);
    } else if (evictedStale[0]) {
      status.remove(cacheKey);
      clearRebuildSuppression(cacheKey);
      refreshPartialSeedIndex(cacheKey);
      onSnapshotUpdated.accept(cacheKey);
    }
    return outcome[0];
  }

  /** A snapshot that holds a lookup's seeds, with the view that shows it. */
  private record SeedHolder(String cacheKey, EntityGraphSnapshot snapshot, EntityGraphView view) {}

  /**
   * Keys a full walk publishes into; {@code splitSeeds} when its seeds sit in different snapshots.
   */
  private record WalkKeys(Set<String> keys, boolean splitSeeds) {}

  /** Seeds first, then the walked vertices, so seeds resolve before any other vertex. */
  @Nonnull
  private static Set<String> canonicalVertices(
      @Nonnull Set<String> seeds, @Nonnull List<DirectedEdge> walkedEdges) {
    Set<String> vertices = new LinkedHashSet<>();
    for (String seed : seeds) {
      addCanonical(vertices, seed);
    }
    for (DirectedEdge edge : walkedEdges) {
      addCanonical(vertices, edge.getSourceUrn());
      addCanonical(vertices, edge.getDestinationUrn());
    }
    return vertices;
  }

  private static void addCanonical(@Nonnull Set<String> vertices, @Nullable String raw) {
    String canonical = EntityGraphEndpoints.parse(raw);
    if (canonical != null) {
      vertices.add(canonical);
    }
  }

  @Nonnull
  private static List<DirectedEdge> toDirectedEdges(@Nullable List<FullWalkEdge> edges) {
    if (edges == null || edges.isEmpty()) {
      return List.of();
    }
    List<DirectedEdge> directed = new ArrayList<>(edges.size());
    for (FullWalkEdge edge : edges) {
      directed.add(
          DirectedEdge.builder()
              .sourceUrn(edge.getSourceUrn())
              .destinationUrn(edge.getDestinationUrn())
              .relationshipType(edge.getRelationshipType())
              .build());
    }
    return directed;
  }

  /** When a transient failure cooldown was recorded, or empty if never in cooldown. */
  @Nonnull
  public Optional<Long> getCooldownRecordedAt(@Nonnull String cacheKey) {
    EntityGraphOperationalStatus operational = status.get(cacheKey);
    if (operational == null || operational.getRecordedAtMillis() == null) {
      return Optional.empty();
    }
    return Optional.of(operational.getRecordedAtMillis());
  }

  /**
   * Returns true when a {@link CacheStatus#BUILDING} lease is recorded in {@code
   * entityGraphStatus}.
   */
  public boolean isRebuildLeaseHeld(@Nonnull String cacheKey) {
    EntityGraphOperationalStatus operational = status.get(cacheKey);
    return operational != null && operational.cacheStatus() == CacheStatus.BUILDING;
  }

  @Nullable
  private static EntityGraphView resolveViewForVertexLookup(
      @Nonnull EntityGraphSnapshot snapshot,
      @Nullable Function<EntityGraphSnapshot, Optional<EntityGraphView>> localViewLookup) {
    if (localViewLookup != null) {
      Optional<EntityGraphView> cached = localViewLookup.apply(snapshot);
      if (cached.isPresent()) {
        return cached.get();
      }
    }
    if (snapshot.getEdges() == null || snapshot.getEdges().isEmpty()) {
      return null;
    }
    return new EntityGraphView(snapshot.getEdges());
  }

  /**
   * Cache key of the snapshot that serves {@code seeds} for {@code direction}, or empty when none
   * holds them all in one component.
   */
  @Nonnull
  public Optional<String> findCacheKeyForSeeds(
      @Nonnull String graphId,
      @Nonnull GraphSnapshotSource source,
      @Nonnull Set<String> seeds,
      @Nonnull TraversalDirection direction) {
    return findCacheKeyForSeeds(graphId, source, seeds, direction, null);
  }

  /**
   * Among the snapshots holding {@code seeds} in one component, picks the one {@link
   * #preferredHolder} ranks first for {@code direction}. When {@code localViewLookup} returns a
   * view for a snapshot, reuses the in-memory graph view instead of deserializing edges into a new
   * {@link EntityGraphView}.
   */
  @Nonnull
  public Optional<String> findCacheKeyForSeeds(
      @Nonnull String graphId,
      @Nonnull GraphSnapshotSource source,
      @Nonnull Set<String> seeds,
      @Nonnull TraversalDirection direction,
      @Nullable Function<EntityGraphSnapshot, Optional<EntityGraphView>> localViewLookup) {
    List<SeedHolder> indexed =
        holdersAmong(
            partialSeedIndex.candidateKeysForSeeds(graphId, source, seeds), seeds, localViewLookup);
    Optional<SeedHolder> preferred = preferredHolder(indexed, seeds, direction);
    if (preferred.isPresent()) {
      return preferred.map(SeedHolder::cacheKey);
    }
    List<SeedHolder> scanned = new ArrayList<>();
    for (Map.Entry<String, EntityGraphSnapshot> entry : snapshotEntriesForGraph(graphId)) {
      if (!EntityGraphCacheKeys.cacheKeyMatchesSource(entry.getKey(), graphId, source)) {
        continue;
      }
      EntityGraphSnapshot snapshot = entry.getValue();
      if (snapshot == null) {
        continue;
      }
      EntityGraphView view = resolveViewForVertexLookup(snapshot, localViewLookup);
      if (view != null && view.seedsInSameWeakComponent(seeds)) {
        scanned.add(new SeedHolder(entry.getKey(), snapshot, view));
      }
    }
    Optional<SeedHolder> chosen = preferredHolder(scanned, seeds, direction);
    chosen.ifPresent(
        holder -> {
          if (!partialSeedIndex.indexScannedSnapshot(holder.snapshot())) {
            refreshPartialSeedIndex(holder.cacheKey());
          }
        });
    return chosen.map(SeedHolder::cacheKey);
  }

  /**
   * The snapshot a full walk publishes into, decided by its seeds first. A snapshot holding all
   * seeds wins; otherwise each seed's holder is used, and holders that differ reject the walk. With
   * no seed held, the walked vertices decide: exactly one holder joins it, and several holders (or
   * none) leave the walk to create a snapshot of its own.
   */
  @Nonnull
  private WalkKeys resolveWalkKeys(
      @Nonnull FullWalkWriteBack writeBack, @Nonnull List<DirectedEdge> walkedEdges) {
    Set<String> seeds = canonicalVertices(writeBack.getSeeds(), List.of());
    SeedKeyResolver resolver = new SeedKeyResolver(writeBack);
    Set<String> seedKeys = new LinkedHashSet<>();
    Optional<String> together = resolver.resolve(seeds);
    if (together.isPresent()) {
      seedKeys.add(together.get());
    } else if (seeds.size() > 1) {
      for (String seed : seeds) {
        resolver.resolve(Set.of(seed)).ifPresent(seedKeys::add);
      }
    }
    if (seedKeys.size() > 1) {
      return new WalkKeys(Set.of(), true);
    }
    if (!seedKeys.isEmpty()) {
      return new WalkKeys(seedKeys, false);
    }
    Set<String> vertexKeys = new LinkedHashSet<>();
    for (String vertex : canonicalVertices(Set.of(), walkedEdges)) {
      if (seeds.contains(vertex)) {
        continue;
      }
      resolver.resolve(Set.of(vertex)).ifPresent(vertexKeys::add);
      if (vertexKeys.size() > 1) {
        return new WalkKeys(Set.of(), false);
      }
    }
    return new WalkKeys(vertexKeys, false);
  }

  /**
   * Holders for a publish, read through the seed index. {@code loaded} reads each candidate at most
   * once per publish. The first miss indexes every snapshot once, since another pod may have
   * published one, and the second lookup then runs against the refreshed index.
   */
  private final class SeedKeyResolver {
    private final FullWalkWriteBack writeBack;
    private final Map<String, Optional<SeedHolder>> loaded = new HashMap<>();
    private boolean scanned;

    private SeedKeyResolver(@Nonnull FullWalkWriteBack writeBack) {
      this.writeBack = writeBack;
    }

    @Nonnull
    private Optional<String> resolve(@Nonnull Set<String> seeds) {
      Optional<String> key =
          preferredHolder(holdersFor(seeds), seeds, writeBack.getDirection())
              .map(SeedHolder::cacheKey);
      if (key.isEmpty() && !scanned) {
        indexSnapshotsForSource(writeBack.getGraphId(), writeBack.getSource());
        scanned = true;
        // Snapshots read before the scan may since have been published again.
        loaded.clear();
        key =
            preferredHolder(holdersFor(seeds), seeds, writeBack.getDirection())
                .map(SeedHolder::cacheKey);
      }
      return key;
    }

    @Nonnull
    private List<SeedHolder> holdersFor(@Nonnull Set<String> seeds) {
      List<SeedHolder> holders = new ArrayList<>();
      for (String cacheKey :
          partialSeedIndex.candidateKeysForSeeds(
              writeBack.getGraphId(), writeBack.getSource(), seeds)) {
        loaded
            .computeIfAbsent(cacheKey, this::load)
            .filter(holder -> holder.view().seedsInSameWeakComponent(seeds))
            .ifPresent(holders::add);
      }
      return holders;
    }

    @Nonnull
    private Optional<SeedHolder> load(@Nonnull String cacheKey) {
      EntityGraphSnapshot snapshot = getSnapshot(cacheKey);
      if (snapshot == null) {
        return Optional.empty();
      }
      EntityGraphView view = resolveViewForVertexLookup(snapshot, null);
      return view == null
          ? Optional.empty()
          : Optional.of(new SeedHolder(cacheKey, snapshot, view));
    }
  }

  @Nonnull
  private List<SeedHolder> holdersAmong(
      @Nonnull Set<String> candidateKeys,
      @Nonnull Set<String> seeds,
      @Nullable Function<EntityGraphSnapshot, Optional<EntityGraphView>> localViewLookup) {
    List<SeedHolder> holders = new ArrayList<>();
    for (String cacheKey : candidateKeys) {
      EntityGraphSnapshot snapshot = getSnapshot(cacheKey);
      if (snapshot == null) {
        continue;
      }
      EntityGraphView view = resolveViewForVertexLookup(snapshot, localViewLookup);
      if (view != null && view.seedsInSameWeakComponent(seeds)) {
        holders.add(new SeedHolder(cacheKey, snapshot, view));
      }
    }
    return holders;
  }

  /**
   * The holder reads and publishes for {@code seeds} and {@code direction} share: a snapshot whose
   * trusted seeds for that direction include all of {@code seeds} first, then one with any trusted
   * full walk for the direction, then the most recently built, then the smallest cache key. Using
   * one order keeps a walk stored where readers for the same seeds look.
   */
  @Nonnull
  private static Optional<SeedHolder> preferredHolder(
      @Nonnull List<SeedHolder> holders,
      @Nonnull Set<String> seeds,
      @Nonnull TraversalDirection direction) {
    return holders.stream()
        .max(
            Comparator.comparing(
                    (SeedHolder holder) -> trustsSeeds(holder.snapshot(), seeds, direction))
                .thenComparing(holder -> isTrustedFor(holder.snapshot(), direction))
                .thenComparingLong(holder -> holder.snapshot().getBuiltAtMillis())
                .thenComparing(SeedHolder::cacheKey, Comparator.reverseOrder()));
  }

  private static boolean trustsSeeds(
      @Nonnull EntityGraphSnapshot snapshot,
      @Nonnull Set<String> seeds,
      @Nonnull TraversalDirection direction) {
    TraversalCoverage coverage = snapshot.getTraversalCoverage();
    if (coverage == null) {
      return false;
    }
    TraversalCoverage.DirectionCoverage directional = coverage.getDirection(direction);
    return directional != null && directional.getTrustedSeeds().containsAll(seeds);
  }

  private static boolean isTrustedFor(
      @Nonnull EntityGraphSnapshot snapshot, @Nonnull TraversalDirection direction) {
    TraversalCoverage coverage = snapshot.getTraversalCoverage();
    return coverage != null && coverage.isTrustedFullWalk(direction);
  }

  /**
   * Indexes every snapshot of {@code graphId} and {@code source}, and drops indexed keys whose
   * snapshot is gone. Eviction and expiry listeners fire only on the member that owns the entry, so
   * on other pods this is where evicted and expired keys leave the index.
   */
  private void indexSnapshotsForSource(
      @Nonnull String graphId, @Nonnull GraphSnapshotSource source) {
    final Set<String> seen = new HashSet<>();
    for (Map.Entry<String, EntityGraphSnapshot> entry : snapshotEntriesForGraph(graphId)) {
      if (entry.getValue() != null
          && EntityGraphCacheKeys.cacheKeyMatchesSource(entry.getKey(), graphId, source)) {
        seen.add(entry.getKey());
        if (!partialSeedIndex.indexScannedSnapshot(entry.getValue())) {
          refreshPartialSeedIndex(entry.getKey());
        }
      }
    }
    for (String cacheKey : partialSeedIndex.indexedCacheKeys(graphId, source)) {
      // A key missing from the scan may have been published since it started.
      if (!seen.contains(cacheKey) && !snapshotsForKey(cacheKey).containsKey(cacheKey)) {
        partialSeedIndex.removeCacheKey(cacheKey);
        // Re-read after removing: a snapshot republished since the check is indexed again. One
        // republished after this read is indexed by its own publish, which refreshes the index
        // after its write.
        refreshPartialSeedIndex(cacheKey);
      }
    }
  }

  public void dropCacheKey(@Nonnull String cacheKey) {
    partialSeedIndex.removeCacheKey(cacheKey);
    snapshotsForKey(cacheKey).remove(cacheKey);
    status.remove(cacheKey);
  }

  /**
   * Returns the first non-{@link CacheStatus#ABSENT} status among snapshot keys for {@code
   * graphId}.
   */
  @Nonnull
  public CacheStatus anySnapshotStatusForGraph(@Nonnull String graphId) {
    for (Map.Entry<String, EntityGraphSnapshot> entry : snapshotEntriesForGraph(graphId)) {
      CacheStatus status = getStatus(entry.getKey());
      if (status != CacheStatus.ABSENT) {
        return status;
      }
    }
    return CacheStatus.ABSENT;
  }

  /** Drops all snapshot keys for a FULL-scope graph (invalidation path). */
  public void dropGraph(@Nonnull String graphId) {
    EntityGraphDefinition definition = registry.getDefinition(graphId);
    if (definition == null || definition.getScope().getMode() != ScopeMode.FULL) {
      return;
    }
    if (fullSnapshots != null) {
      removeKeysForGraphId(fullSnapshots, graphId);
    }
    removeKeysForGraphId(status, graphId);
    recordInvalidationGeneration(graphId);
  }

  /** Drops all snapshot keys for a PARTIAL-scope graph (invalidation path). */
  public void dropPartialGraph(@Nonnull String graphId) {
    EntityGraphDefinition definition = registry.getDefinition(graphId);
    if (definition == null || definition.getScope().getMode() != ScopeMode.PARTIAL) {
      return;
    }
    partialSeedIndex.removeGraph(graphId);
    IMap<String, EntityGraphSnapshot> partialSnapshots = partialSnapshotsByGraphId.get(graphId);
    if (partialSnapshots != null) {
      partialSnapshots.clear();
    }
    removeKeysForGraphId(status, graphId);
    recordInvalidationGeneration(graphId);
  }

  /**
   * Removes {@code entityUrn} from every snapshot for {@code graphId}. When the edited snapshot was
   * {@link CacheStatus#OVER_LIMIT} and the remaining vertex count is below {@code maxVertices},
   * clears the failure status so rebuild can proceed. An {@code OVER_LIMIT} retry suppression on
   * the side status key is cleared on that same under-bounds edit, and when the snapshot key is
   * dropped. Returns true when any snapshot changed.
   */
  public boolean removeVertexFromSnapshot(
      @Nonnull String graphId, @Nonnull String entityUrn, int maxVertices) {
    boolean changed = false;
    List<String> cacheKeys = new ArrayList<>();
    for (Map.Entry<String, EntityGraphSnapshot> entry : snapshotEntriesForGraph(graphId)) {
      cacheKeys.add(entry.getKey());
    }
    for (String cacheKey : cacheKeys) {
      CacheStatus statusBefore = getStatus(cacheKey);
      if (statusBefore == CacheStatus.INVALID) {
        continue;
      }
      AtomicVertexRemovalResult removalResult = applyVertexRemovalInCompute(cacheKey, entityUrn);
      if (!removalResult.changed) {
        continue;
      }
      changed = true;
      if (removalResult.droppedKey) {
        partialSeedIndex.removeCacheKey(cacheKey);
      } else if (removalResult.snapshotAfter != null) {
        partialSeedIndex.indexSnapshot(removalResult.snapshotAfter);
      }
      status.remove(cacheKey);
      if (!removalResult.droppedKey
          && statusBefore == CacheStatus.OVER_LIMIT
          && removalResult.snapshotAfter != null
          && removalResult.snapshotAfter.getVertexCount() < maxVertices) {
        status.remove(cacheKey);
      }
      clearSuppressionAfterSurgicalEdit(graphId, cacheKey, removalResult, maxVertices);
    }
    if (changed) {
      recordInvalidationGeneration(graphId);
    }
    return changed;
  }

  /**
   * A failed refresh records permanent suppression beside the snapshot key. A surgical delete must
   * clear that side key when the snapshot is gone or the remaining graph is under bounds, without
   * clearing an {@code INVALID} configuration failure or an unexpired {@code COOLDOWN}.
   */
  private void clearSuppressionAfterSurgicalEdit(
      @Nonnull String graphId,
      @Nonnull String cacheKey,
      @Nonnull AtomicVertexRemovalResult removalResult,
      int maxVertices) {
    EntityGraphOperationalStatus suppression = getRebuildSuppression(cacheKey);
    if (suppression == null) {
      return;
    }
    CacheStatus suppressed;
    try {
      suppressed = suppression.cacheStatus();
    } catch (IllegalArgumentException e) {
      return;
    }
    if (suppressed == CacheStatus.INVALID) {
      return;
    }
    if (removalResult.droppedKey) {
      clearRebuildSuppression(cacheKey);
      return;
    }
    if (suppressed != CacheStatus.OVER_LIMIT || removalResult.snapshotAfter == null) {
      return;
    }
    if (removalResult.snapshotAfter.getVertexCount() >= maxVertices) {
      return;
    }
    if (!edgeCountUnderCap(graphId, removalResult.snapshotAfter.getEdgeCount())) {
      return;
    }
    clearRebuildSuppression(cacheKey);
  }

  private boolean edgeCountUnderCap(@Nonnull String graphId, int edgeCount) {
    EntityGraphDefinition definition = registry.getDefinition(graphId);
    if (definition == null) {
      return true;
    }
    GraphBounds bounds = definition.getBounds();
    if (bounds == null) {
      return true;
    }
    OptionalInt maxEdges = bounds.getMaxEdges();
    if (maxEdges == null || maxEdges.isEmpty()) {
      return true;
    }
    return edgeCount < maxEdges.getAsInt();
  }

  /**
   * Applies a vertex removal in a single {@link IMap#compute} so concurrent surgical edits on the
   * same cache key cannot resurrect removed edges.
   */
  @Nonnull
  AtomicVertexRemovalResult applyVertexRemovalInCompute(
      @Nonnull String cacheKey, @Nonnull String entityUrn) {
    AtomicVertexRemovalResult result = new AtomicVertexRemovalResult();
    snapshotsForKey(cacheKey)
        .compute(
            cacheKey,
            (key, existing) -> {
              if (existing == null) {
                return null;
              }
              EntityGraphSnapshotEditor.VertexRemovalResult removal =
                  EntityGraphSnapshotEditor.removeVertex(existing, entityUrn);
              if (!removal.isChanged()) {
                return existing;
              }
              result.changed = true;
              if (removal.isDropKey()) {
                result.droppedKey = true;
                return null;
              }
              EntityGraphSnapshot updated = removal.getSnapshot();
              if (updated == null) {
                return existing;
              }
              result.snapshotAfter =
                  EntityGraphSnapshot.builder()
                      .graphId(updated.getGraphId())
                      .cacheKey(key)
                      .generation(existing.getGeneration() + 1L)
                      .buildSource(updated.getBuildSource())
                      .builtAtMillis(updated.getBuiltAtMillis())
                      .edges(updated.getEdges() != null ? updated.getEdges() : List.of())
                      .vertexCount(updated.getVertexCount())
                      .edgeCount(updated.getEdgeCount())
                      .topologyFingerprint(updated.getTopologyFingerprint())
                      .traversalCoverage(updated.getTraversalCoverage())
                      .cacheStatus(CacheStatus.ACTIVE.name())
                      .build();
              return result.snapshotAfter;
            });
    return result;
  }

  static final class AtomicVertexRemovalResult {
    boolean changed;
    boolean droppedKey;
    @Nullable EntityGraphSnapshot snapshotAfter;
  }

  /** Clears failure marker keys for the given roots after a successful partial publish. */
  public void dropFailureMarkerKeysForRoots(
      @Nonnull String graphId,
      @Nonnull GraphSnapshotSource source,
      @Nonnull Collection<String> roots) {
    for (String root : roots) {
      String markerKey = EntityGraphCacheKeys.partialFailureMarkerKey(graphId, source, root);
      status.remove(markerKey);
    }
  }

  /**
   * Replaces a snapshot-map entry with an empty tombstone so stale ACTIVE blobs are not left after
   * failure. Failure-marker keys ({@code :marker:}) are status-only and skip tombstone writes.
   */
  private void writeFailureTombstoneIfSnapshotKey(
      @Nonnull String cacheKey, @Nonnull CacheStatus failureStatus) {
    if (EntityGraphCacheKeys.isFailureMarkerKey(cacheKey)
        || EntityGraphCacheKeys.isRebuildSuppressionKey(cacheKey)) {
      return;
    }
    try {
      EntityGraphSnapshot existing = getSnapshot(cacheKey);
      String graphId = EntityGraphCacheKeys.graphIdFromCacheKey(cacheKey);
      GraphSnapshotSource source = EntityGraphCacheKeys.sourceFromCacheKey(cacheKey);
      String buildSource =
          existing != null && existing.getBuildSource() != null
              ? existing.getBuildSource()
              : source.name().toLowerCase(java.util.Locale.ROOT);
      long generation = existing != null ? existing.getGeneration() : 0L;
      EntityGraphSnapshot tombstone =
          EntityGraphSnapshot.builder()
              .graphId(graphId)
              .cacheKey(cacheKey)
              .generation(generation)
              .buildSource(buildSource)
              .builtAtMillis(System.currentTimeMillis())
              .edges(List.of())
              .vertexCount(0)
              .edgeCount(0)
              .topologyFingerprint(TOMBSTONE_FINGERPRINT)
              .traversalCoverage(null)
              .cacheStatus(failureStatus.name())
              .build();
      snapshotsForKey(cacheKey).put(cacheKey, tombstone);
    } catch (RuntimeException e) {
      log.warn("Failed to write failure tombstone for cache key {}", cacheKey, e);
    }
  }

  private boolean isStaleClaim(
      @Nonnull EntityGraphOperationalStatus current, long staleBuildingMillis) {
    Long recordedAt = current.getRecordedAtMillis();
    if (recordedAt == null) {
      // Incomplete BUILDING entry — reclaimable (legacy split-map entries may lack a timestamp).
      return true;
    }
    return System.currentTimeMillis() - recordedAt > staleBuildingMillis;
  }

  @Nonnull
  private Iterable<Map.Entry<String, EntityGraphSnapshot>> snapshotEntriesForGraph(
      @Nonnull String graphId) {
    EntityGraphDefinition definition = registry.getDefinition(graphId);
    if (definition == null) {
      return Set.of();
    }
    if (definition.getScope().getMode() == ScopeMode.FULL) {
      if (fullSnapshots == null) {
        return Set.of();
      }
      return fullSnapshots.entrySet().stream()
              .filter(
                  entry -> graphId.equals(EntityGraphCacheKeys.graphIdFromCacheKey(entry.getKey())))
          ::iterator;
    }
    IMap<String, EntityGraphSnapshot> partialSnapshots = partialSnapshotsByGraphId.get(graphId);
    if (partialSnapshots == null || partialSnapshots.isEmpty()) {
      return Set.of();
    }
    return partialSnapshots.entrySet();
  }

  private static void removeKeysForGraphId(@Nonnull IMap<String, ?> map, @Nonnull String graphId) {
    List<String> keysToRemove = new ArrayList<>();
    for (String key : map.keySet()) {
      if (graphId.equals(EntityGraphCacheKeys.graphIdFromCacheKey(key))) {
        keysToRemove.add(key);
      }
    }
    for (String key : keysToRemove) {
      map.remove(key);
    }
  }

  @Nonnull
  private IMap<String, EntityGraphSnapshot> snapshotsForKey(@Nonnull String cacheKey) {
    String graphId = EntityGraphCacheKeys.graphIdFromCacheKey(cacheKey);
    EntityGraphDefinition definition = registry.getDefinition(graphId);
    if (definition == null) {
      throw new IllegalStateException("No graph definition registered for graphId " + graphId);
    }
    if (definition.getScope().getMode() == ScopeMode.FULL) {
      if (fullSnapshots == null) {
        throw new IllegalStateException(
            "No FULL snapshot map registered — graph " + graphId + " is FULL scope");
      }
      return fullSnapshots;
    }
    IMap<String, EntityGraphSnapshot> partialSnapshots = partialSnapshotsByGraphId.get(graphId);
    if (partialSnapshots == null) {
      throw new IllegalStateException("No partial snapshot map registered for graphId " + graphId);
    }
    return partialSnapshots;
  }
}

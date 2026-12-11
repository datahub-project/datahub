package com.linkedin.metadata.graph.cache.service.rebuild;

import com.linkedin.metadata.graph.cache.CacheStatus;
import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphDefinition;
import com.linkedin.metadata.graph.cache.service.freshness.SnapshotFreshnessEvaluator;
import com.linkedin.metadata.graph.cache.service.strategy.PartialGraphScopeStrategy;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotBuilder;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotBuilder.BuildResult;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage.DirectionCoverage;
import com.linkedin.metadata.graph.cache.store.EntityGraphDistributedStore;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * PARTIAL-scope rebuild: directional BFS that extends a fresh snapshot in place or replaces a stale
 * or superseded snapshot at the same cache key.
 */
public class PartialGraphRebuildStrategy implements GraphScopeRebuildStrategy {
  private final EntityGraphDistributedStore distributedStore;
  private final EntityGraphSnapshotBuilder snapshotBuilder;
  private final OperationContext systemOperationContext;

  public PartialGraphRebuildStrategy(
      @Nonnull EntityGraphDistributedStore distributedStore,
      @Nonnull EntityGraphSnapshotBuilder snapshotBuilder,
      @Nonnull OperationContext systemOperationContext) {
    this.distributedStore = distributedStore;
    this.snapshotBuilder = snapshotBuilder;
    this.systemOperationContext = systemOperationContext;
  }

  @Nonnull
  @Override
  public BuildResult executeRebuild(
      @Nonnull EntityGraphDefinition definition,
      @Nonnull GraphSnapshotSource source,
      @Nullable Collection<String> seeds,
      @Nullable String publishKeyHint,
      @Nonnull TraversalDirection direction) {
    EntityGraphSnapshot existing =
        publishKeyHint != null ? distributedStore.getSnapshot(publishKeyHint) : null;
    boolean atPublishKey =
        existing != null && publishKeyHint != null && publishKeyHint.equals(existing.getCacheKey());
    boolean servable = atPublishKey && EntityGraphDistributedStore.isServable(existing);
    // EdgeAccumulator is additive-only, so seeding from a stale or watermark-superseded snapshot
    // would carry removed edges (for example after a reparent) into a snapshot stamped fresh.
    boolean extendExisting =
        servable
            && !SnapshotFreshnessEvaluator.isStaleOrSuperseded(
                distributedStore, existing, definition);
    String existingCacheKey = atPublishKey ? existing.getCacheKey() : null;

    List<TraversalDirection> directions = new ArrayList<>();
    if (servable && !extendExisting) {
      // The replacement drops every prior edge, so each direction the old snapshot covered must be
      // re-walked. A walk of only the requested direction can find zero edges (a root going
      // FORWARD, a leaf going REVERSE) and would evict a component whose other direction is valid.
      directions.addAll(previouslyExploredDirections(existing, direction));
    }
    directions.add(direction);

    List<DirectedEdge> edges = extendExisting ? existing.getEdges() : null;
    TraversalCoverage coverage = extendExisting ? existing.getTraversalCoverage() : null;
    BuildResult result = null;
    for (int i = 0; i < directions.size(); i++) {
      boolean last = i == directions.size() - 1;
      result =
          snapshotBuilder.buildPartial(
              systemOperationContext,
              definition,
              source,
              seeds,
              directions.get(i),
              edges,
              coverage,
              existingCacheKey);
      if (result.getStatus() == CacheStatus.ACTIVE) {
        edges = result.getSnapshot().getEdges();
        coverage = result.getSnapshot().getTraversalCoverage();
      } else if (last || !"empty_component".equals(result.getFailureReason())) {
        return result;
      }
    }
    return result;
  }

  @Nonnull
  private static List<TraversalDirection> previouslyExploredDirections(
      @Nonnull EntityGraphSnapshot existing, @Nonnull TraversalDirection requested) {
    TraversalCoverage existingCoverage = existing.getTraversalCoverage();
    List<TraversalDirection> others = new ArrayList<>();
    if (existingCoverage == null) {
      return others;
    }
    for (TraversalDirection candidate : TraversalDirection.values()) {
      DirectionCoverage covered = existingCoverage.getDirection(candidate);
      if (candidate != requested && covered != null && covered.isExplored()) {
        others.add(candidate);
      }
    }
    return others;
  }

  @Nonnull
  public static String failureMarkerKey(
      @Nonnull String graphId, @Nonnull GraphSnapshotSource source, @Nonnull String root) {
    return PartialGraphScopeStrategy.failureMarkerKey(graphId, source, root);
  }

  @Nullable
  public static String rebuildClaimKey(
      @Nonnull String graphId,
      @Nonnull GraphSnapshotSource source,
      @Nullable String publishKeyHint,
      @Nullable Collection<String> seeds) {
    if (publishKeyHint != null) {
      return publishKeyHint;
    }
    if (seeds == null || seeds.isEmpty()) {
      return null;
    }
    return failureMarkerKey(graphId, source, seeds.iterator().next());
  }
}

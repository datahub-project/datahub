package com.linkedin.metadata.graph.cache.snapshot;

import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphView.ClosureReplacement;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage.DirectionCoverage;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;

/** Surgical edits to cached graph snapshots. */
public final class EntityGraphSnapshotEditor {

  private EntityGraphSnapshotEditor() {}

  @Value
  public static class VertexRemovalResult {
    boolean changed;

    /** When {@code dropKey} is true, remove the cache entry; otherwise publish {@code snapshot}. */
    boolean dropKey;

    @Nullable EntityGraphSnapshot snapshot;
  }

  @Nonnull
  public static VertexRemovalResult removeVertex(
      @Nonnull EntityGraphSnapshot snapshot, @Nonnull String entityUrn) {
    List<EntityGraphSnapshot.DirectedEdge> edges =
        snapshot.getEdges() != null ? snapshot.getEdges() : List.of();
    EntityGraphView view = new EntityGraphView(edges);
    var updatedView = view.withoutVertex(entityUrn);
    if (updatedView.isEmpty()) {
      return new VertexRemovalResult(false, false, snapshot);
    }
    EntityGraphView updated = updatedView.get();
    if (updated.getEdges().isEmpty()) {
      return new VertexRemovalResult(true, true, null);
    }
    return new VertexRemovalResult(
        true,
        false,
        EntityGraphSnapshotMaterializer.rebuildWithEdges(snapshot, updated.getEdges()));
  }

  @Value
  public static class FullWalkEdit {
    boolean containsAllSeeds;
    int exploredDepth;

    @Nullable EntityGraphSnapshot snapshot;
  }

  /**
   * Replaces the directional closure and stamps that direction as a trusted full walk for {@code
   * seeds}, keeping the earlier trusted roots while their walk still agrees with the stored edges.
   * The cache key comes from {@code existing} when editing. The other direction's coverage is kept.
   */
  @Nonnull
  public static FullWalkEdit applyFullWalk(
      @Nullable EntityGraphSnapshot existing,
      @Nonnull String graphId,
      @Nonnull String cacheKey,
      @Nonnull String buildSource,
      long builtAtMillis,
      long generation,
      @Nonnull TraversalDirection direction,
      @Nonnull Set<String> seeds,
      @Nonnull List<DirectedEdge> walkedEdges,
      int configuredMaxDepth) {
    List<DirectedEdge> baseEdges =
        existing != null && existing.getEdges() != null ? existing.getEdges() : List.of();
    ClosureReplacement replacement =
        new EntityGraphView(baseEdges).replacingClosure(direction, seeds, walkedEdges);
    if (!replacement.isContainsAllSeeds()) {
      return new FullWalkEdit(false, replacement.getExploredDepth(), null);
    }
    TraversalCoverage prior = existing == null ? null : existing.getTraversalCoverage();
    DirectionCoverage previous = prior == null ? null : prior.getDirection(direction);
    Set<String> trustedSeeds = new LinkedHashSet<>(seeds);
    Set<String> trustedEdgeLines = new LinkedHashSet<>(replacement.getTrustedEdgeLines());
    long stampedBuiltAtMillis = builtAtMillis;
    if (previous != null
        && previous.isTrustedFullWalk()
        && earlierTrustStillHolds(direction, previous, seeds, replacement)) {
      EntityGraphView merged = new EntityGraphView(replacement.getEdges());
      previous.getTrustedSeeds().stream().filter(merged::containsVertex).forEach(trustedSeeds::add);
      trustedEdgeLines.addAll(previous.getTrustedEdgeLines());
      // A snapshot has one build time, and its TTL and write watermarks are measured from it. Keep
      // the earlier one so an earlier walk's trust is not extended by this walk.
      stampedBuiltAtMillis = Math.min(existing.getBuiltAtMillis(), builtAtMillis);
    }
    DirectionCoverage.DirectionCoverageBuilder stamped =
        DirectionCoverage.builder()
            .direction(direction)
            .trustedSeeds(List.copyOf(trustedSeeds))
            .trustedEdgeLines(List.copyOf(trustedEdgeLines));
    if (previous != null) {
      stamped
          .explored(previous.isExplored())
          .exploredDepth(previous.getExploredDepth())
          .configuredMaxDepth(previous.getConfiguredMaxDepth())
          .complete(previous.isComplete())
          .truncationReason(previous.getTruncationReason());
    } else {
      stamped
          .explored(true)
          .exploredDepth(replacement.getExploredDepth())
          .configuredMaxDepth(configuredMaxDepth)
          .complete(true);
    }
    DirectionCoverage stampedCoverage = stamped.build();
    TraversalCoverage coverage =
        prior == null
            ? TraversalCoverage.builder().direction(stampedCoverage).build()
            : prior.withDirection(stampedCoverage);
    return new FullWalkEdit(
        true,
        replacement.getExploredDepth(),
        EntityGraphSnapshotMaterializer.materializeFullWalk(
            graphId,
            cacheKey,
            buildSource,
            stampedBuiltAtMillis,
            generation,
            replacement.getEdges(),
            coverage));
  }

  /**
   * Whether an earlier trusted walk in {@code direction} can stay trusted beside this one, so two
   * roots in one stored component do not displace each other. The earlier stamp is only still here
   * when nothing invalidated it since: a graph drop removes the snapshot, a vertex delete resets
   * coverage, a superseded or expired snapshot is passed in as null, and a walk that raced an
   * invalidation is not published. Edges this walk reached were replaced with what it read; every
   * other edge is the one the earlier walk read. The union is kept only when both reads agree:
   * every earlier trusted edge is still stored, and no earlier trusted edge leaves a vertex this
   * walk read unless this walk read that edge too. Otherwise only this walk is trusted.
   */
  private static boolean earlierTrustStillHolds(
      @Nonnull TraversalDirection direction,
      @Nonnull DirectionCoverage previous,
      @Nonnull Set<String> seeds,
      @Nonnull ClosureReplacement replacement) {
    Set<String> walkedLines = new HashSet<>(replacement.getTrustedEdgeLines());
    Set<String> walkedVertices = new HashSet<>(seeds);
    Set<String> storedLines = new HashSet<>();
    for (DirectedEdge edge : replacement.getEdges()) {
      storedLines.add(edge.canonicalLine());
      if (walkedLines.contains(edge.canonicalLine())) {
        walkedVertices.add(edge.getSourceUrn());
        walkedVertices.add(edge.getDestinationUrn());
      }
    }
    if (!storedLines.containsAll(previous.getTrustedEdgeLines())) {
      return false;
    }
    Set<String> previousLines = new HashSet<>(previous.getTrustedEdgeLines());
    for (DirectedEdge edge : replacement.getEdges()) {
      String line = edge.canonicalLine();
      String from =
          direction == TraversalDirection.FORWARD ? edge.getSourceUrn() : edge.getDestinationUrn();
      if (previousLines.contains(line)
          && !walkedLines.contains(line)
          && walkedVertices.contains(from)) {
        return false;
      }
    }
    return true;
  }
}

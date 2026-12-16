package com.linkedin.metadata.graph.cache.store;

import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/** Pod-local inverted index from vertex URN to PARTIAL snapshot cache keys. */
final class PartialSeedIndex {

  private final Map<String, Map<String, Set<String>>> vertexToKeysByGraphId =
      new ConcurrentHashMap<>();
  private final Map<String, Indexed> verticesByCacheKey = new ConcurrentHashMap<>();

  /** Vertices indexed for one cache key, and the version of the snapshot they came from. */
  private record Indexed(long generation, long builtAtMillis, Set<String> vertices) {
    /**
     * A snapshot read before the indexed one is older on both counts. Generation alone is not
     * enough: it restarts at 1 when an evicted key is published again.
     */
    boolean isNewerThan(@Nonnull EntityGraphSnapshot snapshot) {
      return generation > snapshot.getGeneration() && builtAtMillis >= snapshot.getBuiltAtMillis();
    }
  }

  /**
   * Indexes {@code snapshot}'s vertices. An unchanged vertex set leaves the index untouched, and a
   * changed one is applied as a diff, so concurrent lookups never see a still-present vertex lose
   * its key. Updates for one cache key are serialized by {@link Map#compute}.
   */
  void indexSnapshot(@Nonnull EntityGraphSnapshot snapshot) {
    String graphId = snapshot.getGraphId();
    String cacheKey = snapshot.getCacheKey();
    Set<String> vertices = verticesFromSnapshot(snapshot);
    if (vertices.isEmpty()) {
      removeCacheKey(cacheKey);
      return;
    }
    verticesByCacheKey.compute(
        cacheKey,
        (key, previous) -> {
          if (previous != null && previous.isNewerThan(snapshot)) {
            // A scan's copy can be older than what a publish already indexed.
            return previous;
          }
          Indexed indexed =
              new Indexed(snapshot.getGeneration(), snapshot.getBuiltAtMillis(), vertices);
          Map<String, Set<String>> vertexToKeys = vertexToKeysByGraphId.get(graphId);
          // A missing graph map means removeGraph dropped this graph's index: index everything.
          Set<String> previousVertices =
              previous == null || vertexToKeys == null ? null : previous.vertices();
          if (vertices.equals(previousVertices)) {
            return indexed;
          }
          if (vertexToKeys == null) {
            vertexToKeys =
                vertexToKeysByGraphId.computeIfAbsent(
                    graphId, ignored -> new ConcurrentHashMap<>());
          }
          for (String vertex : vertices) {
            if (previousVertices == null || !previousVertices.contains(vertex)) {
              addKey(vertexToKeys, vertex, key);
            }
          }
          if (previousVertices != null) {
            for (String vertex : previousVertices) {
              if (!vertices.contains(vertex)) {
                removeKey(vertexToKeys, vertex, key);
              }
            }
          }
          // removeGraph may have dropped the map written to. It then either already removed this
          // key or ran before this check; dropping the entry makes the next refresh index it fully.
          return vertexToKeysByGraphId.get(graphId) == vertexToKeys ? indexed : null;
        });
  }

  void removeCacheKey(@Nonnull String cacheKey) {
    String graphId = EntityGraphCacheKeys.graphIdFromCacheKey(cacheKey);
    verticesByCacheKey.computeIfPresent(
        cacheKey,
        (key, indexed) -> {
          Map<String, Set<String>> vertexToKeys =
              graphId == null ? null : vertexToKeysByGraphId.get(graphId);
          if (vertexToKeys != null) {
            for (String vertex : indexed.vertices()) {
              removeKey(vertexToKeys, vertex, key);
            }
          }
          return null;
        });
  }

  /** Cache keys currently indexed for {@code graphId} and {@code source}. */
  @Nonnull
  Set<String> indexedCacheKeys(@Nonnull String graphId, @Nonnull GraphSnapshotSource source) {
    return verticesByCacheKey.keySet().stream()
        .filter(key -> EntityGraphCacheKeys.cacheKeyMatchesSource(key, graphId, source))
        .collect(Collectors.toSet());
  }

  private static void addKey(
      @Nonnull Map<String, Set<String>> vertexToKeys,
      @Nonnull String vertex,
      @Nonnull String cacheKey) {
    vertexToKeys.compute(
        vertex,
        (ignored, keys) -> {
          Set<String> updated = keys == null ? ConcurrentHashMap.newKeySet() : keys;
          updated.add(cacheKey);
          return updated;
        });
  }

  private static void removeKey(
      @Nonnull Map<String, Set<String>> vertexToKeys,
      @Nonnull String vertex,
      @Nonnull String cacheKey) {
    vertexToKeys.computeIfPresent(
        vertex,
        (ignored, keys) -> {
          keys.remove(cacheKey);
          return keys.isEmpty() ? null : keys;
        });
  }

  void removeGraph(@Nonnull String graphId) {
    Map<String, Set<String>> vertexToKeys = vertexToKeysByGraphId.remove(graphId);
    if (vertexToKeys == null) {
      return;
    }
    for (Set<String> cacheKeys : vertexToKeys.values()) {
      for (String cacheKey : cacheKeys) {
        verticesByCacheKey.remove(cacheKey);
      }
    }
  }

  @Nonnull
  Set<String> candidateKeysForSeeds(
      @Nonnull String graphId, @Nonnull GraphSnapshotSource source, @Nonnull Set<String> seeds) {
    if (seeds.isEmpty()) {
      return Set.of();
    }
    Map<String, Set<String>> vertexToKeys = vertexToKeysByGraphId.get(graphId);
    if (vertexToKeys == null || vertexToKeys.isEmpty()) {
      return Set.of();
    }
    Set<String> candidates = null;
    for (String seed : seeds) {
      Set<String> keysForSeed = vertexToKeys.get(seed);
      if (keysForSeed == null || keysForSeed.isEmpty()) {
        return Set.of();
      }
      Set<String> matching =
          keysForSeed.stream()
              .filter(key -> EntityGraphCacheKeys.cacheKeyMatchesSource(key, graphId, source))
              .collect(Collectors.toCollection(HashSet::new));
      if (matching.isEmpty()) {
        return Set.of();
      }
      if (candidates == null) {
        candidates = matching;
      } else {
        candidates.retainAll(matching);
        if (candidates.isEmpty()) {
          return Set.of();
        }
      }
    }
    return candidates == null ? Set.of() : Collections.unmodifiableSet(candidates);
  }

  @Nonnull
  private static Set<String> verticesFromSnapshot(@Nonnull EntityGraphSnapshot snapshot) {
    List<EntityGraphSnapshot.DirectedEdge> edges = snapshot.getEdges();
    if (edges == null || edges.isEmpty()) {
      return Set.of();
    }
    Set<String> vertices = new HashSet<>();
    for (EntityGraphSnapshot.DirectedEdge edge : edges) {
      vertices.add(edge.getSourceUrn());
      vertices.add(edge.getDestinationUrn());
    }
    return vertices;
  }
}

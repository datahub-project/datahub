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
  private record Indexed(long generation, long builtAtMillis, Set<String> vertices) {}

  /**
   * Authoritatively indexes {@code snapshot}'s vertices. An unchanged vertex set leaves the index
   * untouched, and a changed one is applied as a diff, so concurrent lookups never see a
   * still-present vertex lose its key. Updates for one cache key are serialized by {@link
   * Map#compute}.
   */
  void indexSnapshot(@Nonnull EntityGraphSnapshot snapshot) {
    applySnapshot(snapshot, false);
  }

  /**
   * Indexes a snapshot read by a bulk map scan. Returns {@code false} without modifying the index
   * when the scanned copy conflicts with the currently indexed version (such as an older copy from
   * a slow scan, or a key evicted and republished with a restarted generation); the caller should
   * re-read the key from the map and apply it authoritatively via {@link #indexSnapshot}.
   */
  boolean indexScannedSnapshot(@Nonnull EntityGraphSnapshot snapshot) {
    return applySnapshot(snapshot, true);
  }

  private boolean applySnapshot(@Nonnull EntityGraphSnapshot snapshot, boolean requireMonotonic) {
    String graphId = snapshot.getGraphId();
    String cacheKey = snapshot.getCacheKey();
    Set<String> vertices = verticesFromSnapshot(snapshot);
    if (vertices.isEmpty()) {
      if (!requireMonotonic) {
        removeCacheKey(cacheKey);
        return true;
      }
      return !verticesByCacheKey.containsKey(cacheKey);
    }
    boolean[] accepted = {true};
    verticesByCacheKey.compute(
        cacheKey,
        (key, previous) -> {
          Map<String, Set<String>> vertexToKeys = vertexToKeysByGraphId.get(graphId);
          if (requireMonotonic && previous != null) {
            boolean sameVersion =
                snapshot.getGeneration() == previous.generation()
                    && snapshot.getBuiltAtMillis() == previous.builtAtMillis();
            boolean strictlyNewer =
                snapshot.getGeneration() > previous.generation()
                    && snapshot.getBuiltAtMillis() >= previous.builtAtMillis();
            if (sameVersion) {
              if (!vertices.equals(previous.vertices())) {
                accepted[0] = false;
                return previous;
              }
            } else if (!strictlyNewer) {
              accepted[0] = false;
              return previous;
            }
          }
          Indexed indexed =
              new Indexed(snapshot.getGeneration(), snapshot.getBuiltAtMillis(), vertices);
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
    return accepted[0];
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

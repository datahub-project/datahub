package com.linkedin.metadata.graph.cache.store;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.testng.annotations.Test;

public class PartialSeedIndexTest {

  private static final String CACHE_KEY =
      EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp-star");

  @Test
  public void reindexingNeverHidesAVertexThatStaysInTheSnapshot() throws Exception {
    PartialSeedIndex index = new PartialSeedIndex();
    EntityGraphSnapshot withLeaf = star(200, true);
    EntityGraphSnapshot withoutLeaf = star(200, false);
    index.indexSnapshot(withLeaf);
    // leaf0 is in both versions; extra is only in one, so every other re-index changes the set.
    Set<String> stable = Set.of("urn:li:glossaryNode:leaf0");

    AtomicBoolean running = new AtomicBoolean(true);
    AtomicLong misses = new AtomicLong();
    AtomicLong lookups = new AtomicLong();
    ExecutorService pool = Executors.newFixedThreadPool(3);
    for (int t = 0; t < 2; t++) {
      boolean flip = t == 0;
      pool.submit(
          () -> {
            while (running.get()) {
              index.indexSnapshot(flip ? withoutLeaf : withLeaf);
              index.indexSnapshot(withLeaf);
            }
          });
    }
    pool.submit(
        () -> {
          while (running.get()) {
            lookups.incrementAndGet();
            if (index
                .candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, stable)
                .isEmpty()) {
              misses.incrementAndGet();
            }
          }
        });
    Thread.sleep(500);
    running.set(false);
    pool.shutdown();
    assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

    assertTrue(lookups.get() > 0);
    assertEquals(misses.get(), 0L, "false misses out of " + lookups.get() + " lookups");
  }

  @Test
  public void reindexingAChangedSnapshotDropsRemovedVertices() {
    PartialSeedIndex index = new PartialSeedIndex();
    index.indexSnapshot(star(3, true));
    index.indexSnapshot(star(3, false));

    assertTrue(
        index
            .candidateKeysForSeeds(
                "glossary", GraphSnapshotSource.GRAPH, Set.of("urn:li:glossaryNode:extra"))
            .isEmpty());
    assertEquals(
        index.candidateKeysForSeeds(
            "glossary", GraphSnapshotSource.GRAPH, Set.of("urn:li:glossaryNode:leaf2")),
        Set.of(CACHE_KEY));
  }

  @Test
  public void scannedSnapshotFlagsVersionConflictsInsteadOfRollingBack() {
    PartialSeedIndex index = new PartialSeedIndex();
    Set<String> extra = Set.of("urn:li:glossaryNode:extra");
    index.indexSnapshot(star(3, true).toBuilder().generation(2).builtAtMillis(200).build());

    // Older generation with older build time (slow scan): rejected without mutating.
    assertFalse(
        index.indexScannedSnapshot(
            star(3, false).toBuilder().generation(1).builtAtMillis(100).build()));
    assertEquals(
        index.candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, extra),
        Set.of(CACHE_KEY));

    // Older generation with newer build time (e.g. gen 2 replaced a refreshed/stale gen 1):
    // still rejected without mutating.
    assertFalse(
        index.indexScannedSnapshot(
            star(3, false).toBuilder().generation(1).builtAtMillis(300).build()));
    assertEquals(
        index.candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, extra),
        Set.of(CACHE_KEY));

    // Same generation with different build time (evicted + republished at same generation):
    // rejected so the caller refreshes from the map.
    assertFalse(
        index.indexScannedSnapshot(
            star(3, false).toBuilder().generation(2).builtAtMillis(100).build()));
    assertEquals(
        index.candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, extra),
        Set.of(CACHE_KEY));

    // Higher generation with earlier build time (slow scan of old gen after eviction + republish):
    // rejected so the caller refreshes from the map.
    assertFalse(
        index.indexScannedSnapshot(
            star(3, false).toBuilder().generation(3).builtAtMillis(150).build()));
    assertEquals(
        index.candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, extra),
        Set.of(CACHE_KEY));

    // Monotonic update (higher generation and non-decreasing build time): accepted directly.
    assertTrue(
        index.indexScannedSnapshot(
            star(3, false).toBuilder().generation(3).builtAtMillis(250).build()));
    assertTrue(index.candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, extra).isEmpty());

    // Authoritative refresh always replaces, even when generation restarts and build time moves
    // backward after eviction + republish.
    index.indexSnapshot(star(3, true).toBuilder().generation(1).builtAtMillis(100).build());
    assertEquals(
        index.candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, extra),
        Set.of(CACHE_KEY));
  }

  private static EntityGraphSnapshot star(int leaves, boolean withExtra) {
    List<DirectedEdge> edges = new ArrayList<>();
    for (int i = 0; i < leaves; i++) {
      edges.add(edge("urn:li:glossaryNode:leaf" + i));
    }
    if (withExtra) {
      edges.add(edge("urn:li:glossaryNode:extra"));
    }
    return EntityGraphSnapshot.builder()
        .graphId("glossary")
        .cacheKey(CACHE_KEY)
        .edges(edges)
        .vertexCount(edges.size() + 1)
        .edgeCount(edges.size())
        .build();
  }

  private static DirectedEdge edge(String source) {
    return DirectedEdge.builder()
        .sourceUrn(source)
        .destinationUrn("urn:li:glossaryNode:hub")
        .relationshipType("IsPartOf")
        .build();
  }
}

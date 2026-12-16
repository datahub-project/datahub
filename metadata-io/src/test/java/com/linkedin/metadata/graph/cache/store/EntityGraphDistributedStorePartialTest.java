package com.linkedin.metadata.graph.cache.store;

import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.hazelcast.config.Config;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.nio.ObjectDataInput;
import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties;
import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties.ScopeMode;
import com.linkedin.metadata.graph.cache.CacheStatus;
import com.linkedin.metadata.graph.cache.FullWalkEdge;
import com.linkedin.metadata.graph.cache.FullWalkPublishResult;
import com.linkedin.metadata.graph.cache.FullWalkWriteBack;
import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphDefinition;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphScope;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.GraphBounds;
import com.linkedin.metadata.graph.cache.config.EntityGraphRegistry;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotSerializer;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class EntityGraphDistributedStorePartialTest {
  private static final String SEED_A = "urn:li:glossaryNode:seedA";
  private static final String SEED_B = "urn:li:glossaryNode:seedB";
  private static final String ROOT = "urn:li:glossaryNode:root";
  private static final String LEAF = "urn:li:glossaryNode:leaf";

  private final AtomicInteger snapshotReads = new AtomicInteger();
  private HazelcastInstance hazelcast;
  private EntityGraphRegistry registry;
  private EntityGraphDistributedStore store;

  @BeforeMethod
  public void setUp() {
    Config config = new Config();
    config.setInstanceName("entity-graph-partial-store-" + java.util.UUID.randomUUID());
    config.setProperty("hazelcast.phone.home.enabled", "false");
    config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
    config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
    config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
    config
        .getSerializationConfig()
        .addSerializerConfig(
            new SerializerConfig()
                .setTypeClass(EntityGraphSnapshot.class)
                .setImplementation(
                    new EntityGraphSnapshotSerializer() {
                      @Override
                      public EntityGraphSnapshot read(ObjectDataInput in) throws IOException {
                        snapshotReads.incrementAndGet();
                        return super.read(in);
                      }
                    }))
        .addSerializerConfig(
            new SerializerConfig()
                .setTypeClass(EntityGraphOperationalStatus.class)
                .setImplementation(new EntityGraphOperationalStatusSerializer()));
    hazelcast = Hazelcast.newHazelcastInstance(config);

    EntityGraphDefinition definition = mock(EntityGraphDefinition.class);
    when(definition.getGraphId()).thenReturn("glossary");
    when(definition.getScope())
        .thenReturn(EntityGraphScope.builder().mode(ScopeMode.PARTIAL).maxDepth(5).build());
    when(definition.getBuildSource()).thenReturn(GraphSnapshotSource.GRAPH);
    when(definition.getBounds())
        .thenReturn(GraphBounds.builder().maxVertices(100).maxEdges(OptionalInt.of(100)).build());
    when(definition.getPopulationIntervalSeconds()).thenReturn(3600);

    registry = mock(EntityGraphRegistry.class);
    when(registry.hasFullScopeGraphs()).thenReturn(false);
    when(registry.getGraphsById()).thenReturn(Map.of("glossary", definition));
    when(registry.getDefinition("glossary")).thenReturn(definition);

    store = new EntityGraphDistributedStore(hazelcast, registry, key -> {});
  }

  @AfterMethod
  public void tearDown() {
    if (hazelcast != null) {
      hazelcast.shutdown();
    }
  }

  @Test
  public void findCacheKeyForSeedsUsesSeedIndexAfterPublish() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp1");
    store.publish(sampleSnapshot(cacheKey), CacheStatus.ACTIVE);

    Optional<String> resolved =
        store.findCacheKeyForSeeds(
            "glossary",
            GraphSnapshotSource.GRAPH,
            Set.of("urn:li:glossaryNode:child"),
            TraversalDirection.REVERSE);

    assertTrue(resolved.isPresent());
    assertEquals(resolved.get(), cacheKey);
  }

  @Test
  public void dropPartialGraphClearsPartialMapAndStatus() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp1");
    store.publish(sampleSnapshot(cacheKey), CacheStatus.ACTIVE);
    store.markCooldown(cacheKey);

    assertEquals(store.getStatus(cacheKey), CacheStatus.COOLDOWN);
    assertTrue(store.getSnapshot(cacheKey) != null);

    store.dropPartialGraph("glossary");

    assertEquals(store.getStatus(cacheKey), CacheStatus.ABSENT);
    assertEquals(store.getSnapshot(cacheKey), null);
    assertEquals(store.getInvalidationGeneration("glossary"), 1L);
  }

  @Test
  public void anySnapshotStatusForGraphReturnsFirstNonAbsent() {
    String activeKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp-active");
    store.publish(sampleSnapshot(activeKey), CacheStatus.ACTIVE);

    assertEquals(store.anySnapshotStatusForGraph("glossary"), CacheStatus.ACTIVE);
  }

  @Test
  public void publishRejectsNonActiveStatus() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp");
    expectThrows(
        IllegalArgumentException.class,
        () -> store.publish(sampleSnapshot(cacheKey), CacheStatus.COOLDOWN));
  }

  @Test
  public void markInvalidWritesFailureTombstone() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp");
    store.publish(sampleSnapshot(cacheKey), CacheStatus.ACTIVE);

    store.markInvalid(cacheKey);

    assertEquals(store.getStatus(cacheKey), CacheStatus.INVALID);
    EntityGraphSnapshot tombstone = store.getSnapshot(cacheKey);
    assertEquals(tombstone.getCacheStatus(), CacheStatus.INVALID.name());
    assertEquals(
        tombstone.getTopologyFingerprint(), EntityGraphDistributedStore.TOMBSTONE_FINGERPRINT);
  }

  @Test
  public void shouldSkipPublishWhenTopologyUnchangedAndNoCoverageImprovement() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp");
    EntityGraphSnapshot existing = sampleSnapshot(cacheKey);
    store.publish(existing, CacheStatus.ACTIVE);

    EntityGraphSnapshot candidate =
        EntityGraphSnapshot.builder()
            .graphId("glossary")
            .cacheKey(cacheKey)
            .generation(0L)
            .buildSource("graph")
            .builtAtMillis(System.currentTimeMillis())
            .vertexCount(2)
            .edgeCount(1)
            .topologyFingerprint("fp")
            .traversalCoverage(TraversalCoverage.fullComplete())
            .edges(existing.getEdges())
            .build();

    assertTrue(store.shouldSkipPublish(cacheKey, candidate));
  }

  @Test
  public void shouldNotSkipPublishWhenCoverageStrictlyImproves() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp");
    TraversalCoverage shallow =
        TraversalCoverage.builder()
            .direction(
                TraversalCoverage.DirectionCoverage.builder()
                    .direction(com.linkedin.metadata.graph.cache.TraversalDirection.FORWARD)
                    .explored(true)
                    .complete(false)
                    .exploredDepth(1)
                    .configuredMaxDepth(15)
                    .build())
            .build();
    EntityGraphSnapshot existing =
        EntityGraphSnapshot.builder()
            .graphId("glossary")
            .cacheKey(cacheKey)
            .generation(0L)
            .buildSource("graph")
            .builtAtMillis(System.currentTimeMillis())
            .vertexCount(2)
            .edgeCount(1)
            .topologyFingerprint("fp")
            .traversalCoverage(shallow)
            .edges(
                List.of(
                    DirectedEdge.builder()
                        .sourceUrn("urn:li:glossaryNode:child")
                        .destinationUrn("urn:li:glossaryNode:root")
                        .relationshipType("IsPartOf")
                        .build()))
            .build();
    store.publish(existing, CacheStatus.ACTIVE);

    EntityGraphSnapshot candidate =
        EntityGraphSnapshot.builder()
            .graphId("glossary")
            .cacheKey(cacheKey)
            .generation(0L)
            .buildSource("graph")
            .builtAtMillis(System.currentTimeMillis())
            .vertexCount(2)
            .edgeCount(1)
            .topologyFingerprint("fp")
            .traversalCoverage(TraversalCoverage.fullComplete())
            .edges(existing.getEdges())
            .build();

    assertFalse(store.shouldSkipPublish(cacheKey, candidate));
  }

  @Test
  public void getStatusFallsBackToAbsentForUnknownOperationalStatus() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp");
    hazelcast
        .getMap(EntityGraphCacheProperties.STATUS_MAP)
        .put(
            cacheKey,
            new EntityGraphOperationalStatus("NOT_A_REAL_STATUS", System.currentTimeMillis()));

    assertEquals(store.getStatus(cacheKey), CacheStatus.ABSENT);
  }

  @Test
  public void publishFullWalkScansSnapshotsAtMostOnce() {
    int snapshotCount = 5;
    for (int i = 0; i < snapshotCount; i++) {
      publishPair(i);
    }
    List<FullWalkEdge> edges = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      edges.add(walkEdge("urn:li:glossaryNode:leaf" + i, "urn:li:glossaryNode:new"));
    }
    snapshotReads.set(0);

    FullWalkPublishResult result =
        store.publishFullWalk(
            registry.getDefinition("glossary"), walk("urn:li:glossaryNode:new", edges));

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
    // One scan reads each snapshot once; a scan per walked vertex would read 7 x 5.
    assertTrue(snapshotReads.get() <= snapshotCount + 2, "snapshot reads: " + snapshotReads.get());
  }

  @Test
  public void publishFullWalkReadsEachIndexedSnapshotOnce() {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp-star");
    List<DirectedEdge> starEdges = new ArrayList<>();
    List<FullWalkEdge> walkEdges = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      starEdges.add(
          DirectedEdge.builder()
              .sourceUrn("urn:li:glossaryNode:leaf" + i)
              .destinationUrn("urn:li:glossaryNode:hub")
              .relationshipType("IsPartOf")
              .build());
      walkEdges.add(walkEdge("urn:li:glossaryNode:leaf" + i, "urn:li:glossaryNode:hub"));
    }
    store.publish(
        sampleSnapshot(cacheKey).toBuilder().vertexCount(7).edgeCount(6).edges(starEdges).build(),
        CacheStatus.ACTIVE);
    snapshotReads.set(0);

    FullWalkPublishResult result =
        store.publishFullWalk(
            registry.getDefinition("glossary"), walk("urn:li:glossaryNode:hub", walkEdges));

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
    // One read to resolve the key, one in compute, one to refresh the seed index, one to verify it.
    assertTrue(snapshotReads.get() <= 4, "snapshot reads: " + snapshotReads.get());
  }

  @Test
  public void publishFullWalkSpanningTwoIndexedSnapshotsCreatesItsOwnSnapshot() {
    final List<String> overlapped = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      overlapped.add(publishPair(i));
    }
    snapshotReads.set(0);

    FullWalkPublishResult result =
        store.publishFullWalk(
            registry.getDefinition("glossary"),
            walk(
                "urn:li:glossaryNode:top",
                List.of(
                    walkEdge("urn:li:glossaryNode:child0", "urn:li:glossaryNode:root0"),
                    walkEdge("urn:li:glossaryNode:root0", "urn:li:glossaryNode:top"),
                    walkEdge("urn:li:glossaryNode:child1", "urn:li:glossaryNode:root1"),
                    walkEdge("urn:li:glossaryNode:root1", "urn:li:glossaryNode:top"))));

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
    // The overlapped snapshots are left as they were; the walk gets a snapshot of its own.
    final String created =
        store
            .findCacheKeyForSeeds(
                "glossary",
                GraphSnapshotSource.GRAPH,
                Set.of("urn:li:glossaryNode:top"),
                TraversalDirection.REVERSE)
            .orElseThrow();
    assertFalse(overlapped.contains(created));
    for (String key : overlapped) {
      assertEquals(store.getSnapshot(key).getEdges().size(), 1);
    }
  }

  @Test
  public void fullWalkWithSeedsInOverlappedSnapshotsPublishesIntoTheSnapshotHoldingAllSeeds() {
    long now = System.currentTimeMillis();
    String holdsFirstSeed =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "first");
    String holdsBothSeeds =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "both");
    store.publish(
        snapshotWithEdges(holdsFirstSeed, now - 2_000L, List.of(directedEdge(SEED_A, ROOT))),
        CacheStatus.ACTIVE);
    store.publish(
        snapshotWithEdges(
            holdsBothSeeds,
            now - 1_000L,
            List.of(directedEdge(SEED_A, ROOT), directedEdge(SEED_B, ROOT))),
        CacheStatus.ACTIVE);

    FullWalkPublishResult result =
        store.publishFullWalk(
            registry.getDefinition("glossary"),
            walkBuilder(
                    SEED_A,
                    List.of(walkEdge(SEED_A, ROOT), walkEdge(SEED_B, ROOT), walkEdge(LEAF, SEED_B)))
                .seeds(Set.of(SEED_A, SEED_B))
                .build());

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
    assertEquals(store.getSnapshot(holdsFirstSeed).getEdges().size(), 1);
    assertTrue(
        store.getSnapshot(holdsBothSeeds).getEdges().stream()
            .anyMatch(e -> LEAF.equals(e.getSourceUrn()) && SEED_B.equals(e.getDestinationUrn())));
  }

  @Test
  public void findCacheKeyForSeedsPrefersTheCopyTrustedForTheRequestedDirection() {
    long now = System.currentTimeMillis();
    String trustedForReverse = "glossary@graph:trusted-reverse";
    String newerTrustedForward = "glossary@graph:newer-forward";
    store.publish(
        trustedFor(
            snapshotWithEdges(trustedForReverse, now - 2_000L, List.of(directedEdge(SEED_A, ROOT))),
            TraversalDirection.REVERSE,
            SEED_A),
        CacheStatus.ACTIVE);
    store.publish(
        trustedFor(
            snapshotWithEdges(
                newerTrustedForward, now - 1_000L, List.of(directedEdge(SEED_A, ROOT))),
            TraversalDirection.FORWARD,
            SEED_A),
        CacheStatus.ACTIVE);

    assertEquals(
        store
            .findCacheKeyForSeeds(
                "glossary", GraphSnapshotSource.GRAPH, Set.of(SEED_A), TraversalDirection.REVERSE)
            .orElseThrow(),
        trustedForReverse);
    assertEquals(
        store
            .findCacheKeyForSeeds(
                "glossary", GraphSnapshotSource.GRAPH, Set.of(SEED_A), TraversalDirection.FORWARD)
            .orElseThrow(),
        newerTrustedForward);
  }

  @Test
  public void findCacheKeyForSeedsPrefersTheCopyTrustedForTheSeedsOverANewerCopyTrustedForOthers() {
    long now = System.currentTimeMillis();
    String trustedForRoot = "glossary@graph:trusted-root";
    String newerTrustedForLeaf = "glossary@graph:newer-leaf";
    store.publish(
        trustedFor(
            snapshotWithEdges(trustedForRoot, now - 2_000L, List.of(directedEdge(SEED_B, SEED_A))),
            TraversalDirection.REVERSE,
            SEED_A),
        CacheStatus.ACTIVE);
    store.publish(
        trustedFor(
            snapshotWithEdges(
                newerTrustedForLeaf, now - 1_000L, List.of(directedEdge(LEAF, SEED_A))),
            TraversalDirection.REVERSE,
            LEAF),
        CacheStatus.ACTIVE);

    assertEquals(
        store
            .findCacheKeyForSeeds(
                "glossary", GraphSnapshotSource.GRAPH, Set.of(SEED_A), TraversalDirection.REVERSE)
            .orElseThrow(),
        trustedForRoot);
  }

  @Test
  public void fullWalkPublishesIntoTheCopyReadersUseForItsDirection() {
    long now = System.currentTimeMillis();
    String trustedForReverse = "glossary@graph:publish-reverse";
    String newerTrustedForward = "glossary@graph:publish-forward";
    store.publish(
        trustedFor(
            snapshotWithEdges(trustedForReverse, now - 2_000L, List.of(directedEdge(SEED_A, ROOT))),
            TraversalDirection.REVERSE,
            SEED_A),
        CacheStatus.ACTIVE);
    store.publish(
        trustedFor(
            snapshotWithEdges(
                newerTrustedForward, now - 1_000L, List.of(directedEdge(SEED_A, ROOT))),
            TraversalDirection.FORWARD,
            SEED_A),
        CacheStatus.ACTIVE);

    FullWalkPublishResult result =
        store.publishFullWalk(
            registry.getDefinition("glossary"),
            walkBuilder(SEED_A, List.of(walkEdge(LEAF, SEED_A))).build());

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
    assertTrue(
        store.getSnapshot(trustedForReverse).getEdges().stream()
            .anyMatch(e -> LEAF.equals(e.getSourceUrn()) && SEED_A.equals(e.getDestinationUrn())));
    assertEquals(store.getSnapshot(newerTrustedForward).getEdges().size(), 1);
    assertEquals(
        store
            .findCacheKeyForSeeds(
                "glossary", GraphSnapshotSource.GRAPH, Set.of(SEED_A), TraversalDirection.REVERSE)
            .orElseThrow(),
        trustedForReverse);
  }

  @Test
  public void publishFullWalkWithColdSeedIndexUpdatesSnapshotPublishedElsewhere() {
    publishPair(0);
    String existingKey = publishPair(1);
    EntityGraphDistributedStore coldStore =
        new EntityGraphDistributedStore(hazelcast, registry, key -> {});

    FullWalkPublishResult result =
        coldStore.publishFullWalk(
            registry.getDefinition("glossary"),
            walk(
                "urn:li:glossaryNode:root1",
                List.of(
                    walkEdge("urn:li:glossaryNode:child1", "urn:li:glossaryNode:root1"),
                    walkEdge("urn:li:glossaryNode:added", "urn:li:glossaryNode:root1"))));

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
    assertEquals(coldStore.getSnapshot(existingKey).getVertexCount(), 3);
    assertEquals(
        coldStore
            .findCacheKeyForSeeds(
                "glossary",
                GraphSnapshotSource.GRAPH,
                Set.of("urn:li:glossaryNode:added"),
                TraversalDirection.REVERSE)
            .orElseThrow(),
        existingKey);
  }

  @Test
  public void publishFullWalkWithColdSeedIndexPublishesWalkSpanningTwoSnapshots() {
    publishPair(0);
    publishPair(1);
    EntityGraphDistributedStore coldStore =
        new EntityGraphDistributedStore(hazelcast, registry, key -> {});

    FullWalkPublishResult result =
        coldStore.publishFullWalk(
            registry.getDefinition("glossary"),
            walk(
                "urn:li:glossaryNode:top",
                List.of(
                    walkEdge("urn:li:glossaryNode:root0", "urn:li:glossaryNode:top"),
                    walkEdge("urn:li:glossaryNode:root1", "urn:li:glossaryNode:top"))));

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
  }

  @Test
  public void publishFullWalkWithStaleGenerationReadsNoSnapshots() {
    publishPair(0);
    snapshotReads.set(0);

    FullWalkPublishResult result =
        store.publishFullWalk(
            registry.getDefinition("glossary"),
            walkBuilder(
                    "urn:li:glossaryNode:new",
                    List.of(walkEdge("urn:li:glossaryNode:leaf", "urn:li:glossaryNode:new")))
                .invalidationGenerationAtStart(1L)
                .build());

    assertEquals(result, FullWalkPublishResult.REJECTED_GENERATION);
    assertEquals(snapshotReads.get(), 0);
  }

  @Test
  public void publishFullWalkWithUnknownStartReadsNoSnapshots() {
    EntityGraphDefinition definition = registry.getDefinition("glossary");
    when(definition.usesInvalidationVisibility()).thenReturn(true);
    when(definition.getInvalidationMaxWalkSeconds()).thenReturn(120);
    publishPair(0);
    store.recordVisibilityWatermark("glossary", System.currentTimeMillis() - 1_000L);
    snapshotReads.set(0);

    FullWalkPublishResult result =
        store.publishFullWalk(
            definition,
            walkBuilder(
                    "urn:li:glossaryNode:new",
                    List.of(walkEdge("urn:li:glossaryNode:leaf", "urn:li:glossaryNode:new")))
                .walkStartedAtMillis(0L)
                .build());

    assertEquals(result, FullWalkPublishResult.REJECTED_START_UNKNOWN);
    assertEquals(snapshotReads.get(), 0);
  }

  @Test
  public void fullWalkScanDropsEvictedSnapshotsFromSeedIndex() {
    String evictedKey = publishPair(0);
    String liveKey = publishPair(1);
    hazelcast
        .<String, EntityGraphSnapshot>getMap(
            EntityGraphCacheProperties.partialSnapshotsMapName("glossary"))
        .evict(evictedKey);

    store.publishFullWalk(
        registry.getDefinition("glossary"),
        walk(
            "urn:li:glossaryNode:new",
            List.of(walkEdge("urn:li:glossaryNode:leaf", "urn:li:glossaryNode:new"))));

    Set<String> indexed =
        store.partialSeedIndex.indexedCacheKeys("glossary", GraphSnapshotSource.GRAPH);
    assertFalse(indexed.contains(evictedKey), "indexed: " + indexed);
    assertTrue(indexed.contains(liveKey), "indexed: " + indexed);
  }

  @Test
  public void evictedSnapshotLeavesSeedIndex() throws InterruptedException {
    java.util.concurrent.atomic.AtomicReference<EntityGraphDistributedStore> self =
        new java.util.concurrent.atomic.AtomicReference<>();
    store =
        new EntityGraphDistributedStore(
            hazelcast, registry, key -> self.get().refreshPartialSeedIndex(key));
    self.set(store);
    String evictedKey = publishPair(0);
    assertTrue(
        store
            .partialSeedIndex
            .indexedCacheKeys("glossary", GraphSnapshotSource.GRAPH)
            .contains(evictedKey));

    hazelcast
        .<String, EntityGraphSnapshot>getMap(
            EntityGraphCacheProperties.partialSnapshotsMapName("glossary"))
        .evict(evictedKey);

    long deadline = System.currentTimeMillis() + 5_000L;
    while (store
            .partialSeedIndex
            .indexedCacheKeys("glossary", GraphSnapshotSource.GRAPH)
            .contains(evictedKey)
        && System.currentTimeMillis() < deadline) {
      Thread.sleep(20);
    }
    assertFalse(
        store
            .partialSeedIndex
            .indexedCacheKeys("glossary", GraphSnapshotSource.GRAPH)
            .contains(evictedKey));
  }

  @Test
  public void fullWalkScanRefreshesRepublishedKeyAfterMissedEviction() {
    String key =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp-repub");
    // Publish generation 1, then generation 2 with a later build time.
    store.publish(
        sampleSnapshot(key).toBuilder()
            .builtAtMillis(1_000L)
            .edges(
                List.of(
                    DirectedEdge.builder()
                        .sourceUrn("urn:li:glossaryNode:child0")
                        .destinationUrn("urn:li:glossaryNode:root0")
                        .relationshipType("IsPartOf")
                        .build()))
            .build(),
        CacheStatus.ACTIVE);
    store.publish(
        sampleSnapshot(key).toBuilder()
            .builtAtMillis(2_000L)
            .edges(
                List.of(
                    DirectedEdge.builder()
                        .sourceUrn("urn:li:glossaryNode:child0")
                        .destinationUrn("urn:li:glossaryNode:root0")
                        .relationshipType("IsPartOf")
                        .build()))
            .build(),
        CacheStatus.ACTIVE);

    // Simulate a non-owning pod whose seed index learned key at (gen=2, builtAt=2000) and receives
    // no eviction event when the owning pod evicts it.
    EntityGraphDistributedStore otherPod =
        new EntityGraphDistributedStore(hazelcast, registry, ignored -> {});
    otherPod.partialSeedIndex.indexSnapshot(store.getSnapshot(key));

    // Evict and republish at the same key: generation restarts at 1 with an earlier build time and
    // a new vertex.
    hazelcast
        .<String, EntityGraphSnapshot>getMap(
            EntityGraphCacheProperties.partialSnapshotsMapName("glossary"))
        .evict(key);
    store.publish(
        sampleSnapshot(key).toBuilder()
            .builtAtMillis(1_500L)
            .edges(
                List.of(
                    DirectedEdge.builder()
                        .sourceUrn("urn:li:glossaryNode:republished")
                        .destinationUrn("urn:li:glossaryNode:root0")
                        .relationshipType("IsPartOf")
                        .build()))
            .build(),
        CacheStatus.ACTIVE);

    // A full-walk publish on otherPod referencing the new vertex must detect the version conflict
    // during its scan, refresh from the map, and update key rather than creating a second snapshot.
    FullWalkPublishResult result =
        otherPod.publishFullWalk(
            registry.getDefinition("glossary"),
            walkBuilder(
                    "urn:li:glossaryNode:republished",
                    List.of(
                        walkEdge("urn:li:glossaryNode:leaf", "urn:li:glossaryNode:republished")))
                .walkStartedAtMillis(3_000L)
                .build());

    assertEquals(result, FullWalkPublishResult.PUBLISHED);
    assertEquals(store.partialSnapshotCount("glossary"), 1);
    assertTrue(
        otherPod
            .partialSeedIndex
            .candidateKeysForSeeds(
                "glossary", GraphSnapshotSource.GRAPH, Set.of("urn:li:glossaryNode:republished"))
            .contains(key));
  }

  @Test
  public void refreshDoesNotRollBackToAReadThatPredatesAPublish() {
    String key =
        EntityGraphCacheKeys.componentCacheKey(
            "glossary", GraphSnapshotSource.GRAPH, "fp-rollback");
    store.publish(
        sampleSnapshot(key).toBuilder().edges(List.of(edge("child0", "root0"))).build(),
        CacheStatus.ACTIVE);
    EntityGraphSnapshot stale = store.getSnapshot(key);
    store.publish(
        sampleSnapshot(key).toBuilder().edges(List.of(edge("child0", "root1"))).build(),
        CacheStatus.ACTIVE);

    EntityGraphDistributedStore spied = spy(store);
    doReturn(stale).doCallRealMethod().when(spied).getSnapshot(key);
    spied.refreshPartialSeedIndex(key);

    assertFalse(seedIndexHas("urn:li:glossaryNode:root0"));
    assertTrue(seedIndexHas("urn:li:glossaryNode:root1"));
  }

  @Test
  public void refreshKeepsAKeyRepublishedBetweenItsReadAndRemoval() {
    String key =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp-dropped");
    store.publish(
        sampleSnapshot(key).toBuilder().edges(List.of(edge("child0", "root0"))).build(),
        CacheStatus.ACTIVE);

    EntityGraphDistributedStore spied = spy(store);
    doAnswer(
            invocation -> {
              store.publish(
                  sampleSnapshot(key).toBuilder().edges(List.of(edge("child0", "root1"))).build(),
                  CacheStatus.ACTIVE);
              return null;
            })
        .doCallRealMethod()
        .when(spied)
        .getSnapshot(key);
    spied.refreshPartialSeedIndex(key);

    assertTrue(seedIndexHas("urn:li:glossaryNode:root1"));
  }

  private boolean seedIndexHas(String vertex) {
    return !store
        .partialSeedIndex
        .candidateKeysForSeeds("glossary", GraphSnapshotSource.GRAPH, Set.of(vertex))
        .isEmpty();
  }

  private static DirectedEdge edge(String child, String root) {
    return DirectedEdge.builder()
        .sourceUrn("urn:li:glossaryNode:" + child)
        .destinationUrn("urn:li:glossaryNode:" + root)
        .relationshipType("IsPartOf")
        .build();
  }

  private String publishPair(int i) {
    String cacheKey =
        EntityGraphCacheKeys.componentCacheKey("glossary", GraphSnapshotSource.GRAPH, "fp" + i);
    store.publish(
        sampleSnapshot(cacheKey).toBuilder()
            .edges(
                List.of(
                    DirectedEdge.builder()
                        .sourceUrn("urn:li:glossaryNode:child" + i)
                        .destinationUrn("urn:li:glossaryNode:root" + i)
                        .relationshipType("IsPartOf")
                        .build()))
            .build(),
        CacheStatus.ACTIVE);
    return cacheKey;
  }

  private static EntityGraphSnapshot snapshotWithEdges(
      String cacheKey, long builtAtMillis, List<DirectedEdge> edges) {
    return sampleSnapshot(cacheKey).toBuilder()
        .builtAtMillis(builtAtMillis)
        .edgeCount(edges.size())
        .edges(edges)
        .build();
  }

  private static EntityGraphSnapshot trustedFor(
      EntityGraphSnapshot snapshot, TraversalDirection direction, String seed) {
    return snapshot.toBuilder()
        .traversalCoverage(
            TraversalCoverage.builder()
                .direction(
                    TraversalCoverage.DirectionCoverage.builder()
                        .direction(direction)
                        .explored(true)
                        .exploredDepth(1)
                        .configuredMaxDepth(Integer.MAX_VALUE)
                        .complete(true)
                        .trustedSeeds(List.of(seed))
                        .build())
                .build())
        .build();
  }

  private static DirectedEdge directedEdge(String source, String destination) {
    return DirectedEdge.builder()
        .sourceUrn(source)
        .destinationUrn(destination)
        .relationshipType("IsPartOf")
        .build();
  }

  private static FullWalkWriteBack walk(String seed, List<FullWalkEdge> edges) {
    return walkBuilder(seed, edges).build();
  }

  private static FullWalkWriteBack.FullWalkWriteBackBuilder walkBuilder(
      String seed, List<FullWalkEdge> edges) {
    return FullWalkWriteBack.builder()
        .graphId("glossary")
        .source(GraphSnapshotSource.GRAPH)
        .direction(TraversalDirection.REVERSE)
        .seeds(Set.of(seed))
        .edges(edges)
        .walkStartedAtMillis(System.currentTimeMillis());
  }

  private static FullWalkEdge walkEdge(String source, String destination) {
    return FullWalkEdge.builder()
        .sourceUrn(source)
        .destinationUrn(destination)
        .relationshipType("IsPartOf")
        .build();
  }

  private static EntityGraphSnapshot sampleSnapshot(String cacheKey) {
    return EntityGraphSnapshot.builder()
        .graphId("glossary")
        .cacheKey(cacheKey)
        .generation(0L)
        .buildSource("graph")
        .builtAtMillis(System.currentTimeMillis())
        .vertexCount(2)
        .edgeCount(1)
        .topologyFingerprint("fp")
        .traversalCoverage(TraversalCoverage.fullComplete())
        .edges(
            List.of(
                DirectedEdge.builder()
                    .sourceUrn("urn:li:glossaryNode:child")
                    .destinationUrn("urn:li:glossaryNode:root")
                    .relationshipType("IsPartOf")
                    .build()))
        .build();
  }
}

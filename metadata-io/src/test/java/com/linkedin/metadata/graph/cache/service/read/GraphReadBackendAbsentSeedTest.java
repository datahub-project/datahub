package com.linkedin.metadata.graph.cache.service.read;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties.ScopeMode;
import com.linkedin.metadata.graph.cache.AncestorWalkResult;
import com.linkedin.metadata.graph.cache.CacheStatus;
import com.linkedin.metadata.graph.cache.GraphReadResult;
import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.ReadMissReason;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphDefinition;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphScope;
import com.linkedin.metadata.graph.cache.service.freshness.SnapshotFreshnessEvaluator;
import com.linkedin.metadata.graph.cache.service.internal.GraphComponentContext;
import com.linkedin.metadata.graph.cache.service.rebuild.GraphCacheRebuilder;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotBuilder;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotBuilder.BuildResult;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphView;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage;
import com.linkedin.metadata.graph.cache.store.EntityGraphDistributedStore;
import com.linkedin.metadata.graph.cache.store.EntityGraphLocalViewCache;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.Test;

/**
 * A hierarchy seed that is absent from the snapshot must produce a cache MISS (so callers fall back
 * to the live graph), not an empty HIT that is trusted as authoritative. The membership read path
 * already guards this ({@code listRelatedFromView}); the hierarchy expand and FULL ancestor walk
 * paths must match it. Otherwise a domain/container/glossary created or re-parented by a write that
 * did not pass the sync gate (async ingest, non-UI REST) reads back with empty parents/children and
 * empty VBAC ancestor expansion until the snapshot rebuilds.
 */
public class GraphReadBackendAbsentSeedTest {

  private static final EntityGraphDefinition DEFINITION =
      EntityGraphDefinition.builder()
          .graphId("container")
          .scope(EntityGraphScope.builder().mode(ScopeMode.PARTIAL).maxDepth(15).build())
          .build();

  private static final String CHILD = "urn:li:container:child";
  private static final String PRESENT = "urn:li:container:present";
  private static final String ABSENT = "urn:li:container:absent";

  private static EntityGraphView viewWithoutAbsentSeed() {
    return new EntityGraphView(
        List.of(
            DirectedEdge.builder()
                .sourceUrn(CHILD)
                .destinationUrn(PRESENT)
                .relationshipType("IsPartOf")
                .build()));
  }

  private static GraphReadResult expand(String seed) {
    return expand(Set.of(seed));
  }

  private static GraphReadResult expand(Set<String> seeds) {
    GraphReadBackend backend = new GraphReadBackend(null, null, null, null, null, null);
    EntityGraphView view = viewWithoutAbsentSeed();
    GraphComponentContext component =
        new GraphComponentContext(view, TraversalCoverage.fullComplete(), "key");
    return backend.expandFromView(
        DEFINITION,
        TraversalDirection.REVERSE,
        seeds,
        Integer.MAX_VALUE,
        15,
        view,
        List.of(component));
  }

  @Test
  public void expandMissesWhenSeedAbsentFromSnapshot() {
    GraphReadResult result = expand(ABSENT);
    assertFalse(result.isHit(), "absent seed must not be served as an authoritative empty hit");
    assertTrue(result.isMiss());
    assertEquals(((GraphReadResult.Miss) result).reason(), ReadMissReason.ABSENT);
  }

  @Test
  public void expandMissesWhenAnyMultiRootSeedAbsentFromSnapshot() {
    // Mixed present+absent must not return a partial HIT that expands only PRESENT — callers
    // (VBAC / policy ancestor paths) would treat that as complete and skip live fallback.
    GraphReadResult result = expand(Set.of(PRESENT, ABSENT));
    assertFalse(result.isHit(), "mixed absent seed must not be served as a partial hit");
    assertTrue(result.isMiss());
    assertEquals(((GraphReadResult.Miss) result).reason(), ReadMissReason.ABSENT);
  }

  @Test
  public void expandReturnsEmptyHitWhenSeedPresentButHasNoChildren() {
    // CHILD is a vertex in the snapshot but has no incoming (reverse) neighbors: a legitimate leaf.
    // This must stay a HIT so the guard does not turn every childless node into a live fallback.
    GraphReadResult result = expand(CHILD);
    assertTrue(result.isHit(), "present leaf seed must remain an authoritative empty hit");
    assertTrue(result.verticesOrEmpty().isEmpty());
  }

  private static final EntityGraphDefinition FULL_DEFINITION =
      EntityGraphDefinition.builder()
          .graphId("domain")
          .enabled(true)
          .scope(EntityGraphScope.builder().mode(ScopeMode.FULL).build())
          .build();
  private static final String FULL_KEY = "domain@search";
  private static final String DOMAIN_CHILD = "urn:li:domain:child";
  private static final String DOMAIN_ROOT = "urn:li:domain:root";
  private static final String DOMAIN_ABSENT = "urn:li:domain:absent";

  private static EntityGraphSnapshot domainSnapshot() {
    return EntityGraphSnapshot.builder()
        .graphId("domain")
        .cacheKey(FULL_KEY)
        .generation(1L)
        .edges(
            List.of(
                DirectedEdge.builder()
                    .sourceUrn(DOMAIN_CHILD)
                    .destinationUrn(DOMAIN_ROOT)
                    .relationshipType("IsPartOf")
                    .build()))
        .vertexCount(2)
        .edgeCount(1)
        .traversalCoverage(TraversalCoverage.fullComplete())
        .build();
  }

  private static GraphReadBackend backendWithFreshSnapshot() {
    EntityGraphSnapshot snapshot = domainSnapshot();
    EntityGraphDistributedStore store = mock(EntityGraphDistributedStore.class);
    when(store.getSnapshot(FULL_KEY)).thenReturn(snapshot);
    EntityGraphLocalViewCache localViews = mock(EntityGraphLocalViewCache.class);
    when(localViews.get(FULL_KEY, 1L))
        .thenReturn(Optional.of(new EntityGraphView(snapshot.getEdges())));
    SnapshotFreshnessEvaluator freshness = mock(SnapshotFreshnessEvaluator.class);
    when(freshness.isFresh(FULL_DEFINITION, FULL_KEY, TraversalDirection.FORWARD)).thenReturn(true);
    return new GraphReadBackend(store, localViews, null, null, freshness, null);
  }

  @Test
  public void freshCacheWalkMissesWhenSeedAbsentFromSnapshot() {
    GraphReadBackend backend = backendWithFreshSnapshot();

    AncestorWalkResult present =
        backend.tryWalkOrderedForwardAncestorsFromFreshCache(
            FULL_DEFINITION, FULL_KEY, DOMAIN_CHILD, 10);
    assertTrue(present.isHit());
    assertEquals(present.ancestorsOrEmpty(), List.of(DOMAIN_ROOT));

    AncestorWalkResult absent =
        backend.tryWalkOrderedForwardAncestorsFromFreshCache(
            FULL_DEFINITION, FULL_KEY, DOMAIN_ABSENT, 10);
    assertTrue(absent.isMiss());
    assertEquals(((AncestorWalkResult.Miss) absent).reason(), ReadMissReason.ABSENT);
  }

  @Test
  public void liveBuildWalkMissesWhenSeedAbsentFromBuild() {
    EntityGraphSnapshotBuilder builder = mock(EntityGraphSnapshotBuilder.class);
    when(builder.build(any(), eq(FULL_DEFINITION), eq(GraphSnapshotSource.SEARCH), any()))
        .thenReturn(
            BuildResult.builder().snapshot(domainSnapshot()).status(CacheStatus.ACTIVE).build());
    GraphReadBackend backend =
        new GraphReadBackend(null, null, builder, null, null, mock(GraphCacheRebuilder.class));

    AncestorWalkResult present =
        backend.walkOrderedForwardAncestorsFromLiveFullBuild(
            FULL_DEFINITION, GraphSnapshotSource.SEARCH, DOMAIN_CHILD, 10);
    assertEquals(present.ancestorsOrEmpty(), List.of(DOMAIN_ROOT));

    AncestorWalkResult absent =
        backend.walkOrderedForwardAncestorsFromLiveFullBuild(
            FULL_DEFINITION, GraphSnapshotSource.SEARCH, DOMAIN_ABSENT, 10);
    assertTrue(absent.isMiss());
    assertEquals(((AncestorWalkResult.Miss) absent).reason(), ReadMissReason.ABSENT);
  }
}

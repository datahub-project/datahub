package com.linkedin.metadata.graph.cache.service.rebuild;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties.InvalidationVisibility;
import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties.ScopeMode;
import com.linkedin.metadata.graph.cache.CacheStatus;
import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphDefinition;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphScope;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotBuilder;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshotBuilder.BuildResult;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage.DirectionCoverage;
import com.linkedin.metadata.graph.cache.store.EntityGraphDistributedStore;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Set;
import org.testng.annotations.Test;

public class PartialGraphRebuildStrategyTest {

  private static final List<DirectedEdge> EXISTING_EDGES =
      List.of(
          DirectedEdge.builder()
              .sourceUrn("urn:li:glossaryTerm:term")
              .destinationUrn("urn:li:glossaryNode:root")
              .relationshipType("IsPartOf")
              .build());
  private static final TraversalCoverage EXISTING_COVERAGE =
      TraversalCoverage.builder()
          .direction(
              DirectionCoverage.builder()
                  .direction(TraversalDirection.REVERSE)
                  .explored(true)
                  .exploredDepth(2)
                  .configuredMaxDepth(15)
                  .complete(true)
                  .build())
          .build();

  @Test
  public void executeRebuildExtendsFreshServableSnapshotAtPublishKey() {
    EntityGraphDistributedStore distributedStore = mock(EntityGraphDistributedStore.class);
    EntityGraphSnapshotBuilder snapshotBuilder = mock(EntityGraphSnapshotBuilder.class);
    OperationContext systemContext = TestOperationContexts.systemContextNoSearchAuthorization();
    PartialGraphRebuildStrategy strategy =
        new PartialGraphRebuildStrategy(distributedStore, snapshotBuilder, systemContext);

    EntityGraphDefinition definition = glossaryDefinition();
    EntityGraphSnapshot existing = servableSnapshot(System.currentTimeMillis());
    BuildResult buildResult =
        BuildResult.builder().status(CacheStatus.ACTIVE).snapshot(existing).build();

    when(distributedStore.getSnapshot("glossary@graph:abc")).thenReturn(existing);
    when(distributedStore.getVisibilityWatermarks("glossary")).thenReturn(new long[0]);
    when(snapshotBuilder.buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(Set.of("urn:li:glossaryNode:root")),
            eq(TraversalDirection.FORWARD),
            eq(EXISTING_EDGES),
            eq(EXISTING_COVERAGE),
            eq("glossary@graph:abc")))
        .thenReturn(buildResult);

    BuildResult result =
        strategy.executeRebuild(
            definition,
            GraphSnapshotSource.GRAPH,
            Set.of("urn:li:glossaryNode:root"),
            "glossary@graph:abc",
            TraversalDirection.FORWARD);

    assertEquals(result.getStatus(), CacheStatus.ACTIVE);
    verify(snapshotBuilder)
        .buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(Set.of("urn:li:glossaryNode:root")),
            eq(TraversalDirection.FORWARD),
            eq(EXISTING_EDGES),
            eq(EXISTING_COVERAGE),
            eq("glossary@graph:abc"));
  }

  @Test
  public void executeRebuildDropsPriorEdgesAndCoverageWhenTtlStale() {
    assertReplacesStaleSnapshot(
        servableSnapshot(System.currentTimeMillis() - 600_000L), new long[0]);
  }

  @Test
  public void executeRebuildDropsPriorEdgesAndCoverageWhenWatermarkSuperseded() {
    long now = System.currentTimeMillis();
    assertReplacesStaleSnapshot(servableSnapshot(now - 5_000L), new long[] {now - 1_000L});
  }

  @Test
  public void executeRebuildSkipsEmptyPriorDirectionAndKeepsRequestedDirectionOnStaleSnapshot() {
    EntityGraphDistributedStore distributedStore = mock(EntityGraphDistributedStore.class);
    EntityGraphSnapshotBuilder snapshotBuilder = mock(EntityGraphSnapshotBuilder.class);
    OperationContext systemContext = TestOperationContexts.systemContextNoSearchAuthorization();
    PartialGraphRebuildStrategy strategy =
        new PartialGraphRebuildStrategy(distributedStore, snapshotBuilder, systemContext);

    EntityGraphDefinition definition = glossaryDefinition();
    EntityGraphSnapshot stale = servableSnapshot(System.currentTimeMillis() - 600_000L);
    EntityGraphSnapshot rebuilt = servableSnapshot(System.currentTimeMillis());
    Set<String> seeds = Set.of("urn:li:glossaryNode:root");

    when(distributedStore.getSnapshot("glossary@graph:abc")).thenReturn(stale);
    when(distributedStore.getVisibilityWatermarks("glossary")).thenReturn(new long[0]);
    // The previously covered REVERSE direction has since lost every edge; the requested FORWARD
    // direction still has some and must not be discarded with it.
    when(snapshotBuilder.buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(seeds),
            eq(TraversalDirection.REVERSE),
            isNull(),
            isNull(),
            eq("glossary@graph:abc")))
        .thenReturn(
            BuildResult.builder()
                .status(CacheStatus.COOLDOWN)
                .failureReason("empty_component")
                .build());
    when(snapshotBuilder.buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(seeds),
            eq(TraversalDirection.FORWARD),
            isNull(),
            isNull(),
            eq("glossary@graph:abc")))
        .thenReturn(BuildResult.builder().status(CacheStatus.ACTIVE).snapshot(rebuilt).build());

    BuildResult result =
        strategy.executeRebuild(
            definition,
            GraphSnapshotSource.GRAPH,
            seeds,
            "glossary@graph:abc",
            TraversalDirection.FORWARD);

    assertEquals(result.getStatus(), CacheStatus.ACTIVE);
  }

  @Test
  public void executeRebuildReportsEmptyComponentWhenEveryDirectionIsEmptyOnStaleSnapshot() {
    EntityGraphDistributedStore distributedStore = mock(EntityGraphDistributedStore.class);
    EntityGraphSnapshotBuilder snapshotBuilder = mock(EntityGraphSnapshotBuilder.class);
    OperationContext systemContext = TestOperationContexts.systemContextNoSearchAuthorization();
    PartialGraphRebuildStrategy strategy =
        new PartialGraphRebuildStrategy(distributedStore, snapshotBuilder, systemContext);

    EntityGraphDefinition definition = glossaryDefinition();
    EntityGraphSnapshot stale = servableSnapshot(System.currentTimeMillis() - 600_000L);
    BuildResult empty =
        BuildResult.builder().status(CacheStatus.COOLDOWN).failureReason("empty_component").build();

    when(distributedStore.getSnapshot("glossary@graph:abc")).thenReturn(stale);
    when(distributedStore.getVisibilityWatermarks("glossary")).thenReturn(new long[0]);
    when(snapshotBuilder.buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(Set.of("urn:li:glossaryNode:root")),
            any(),
            isNull(),
            isNull(),
            eq("glossary@graph:abc")))
        .thenReturn(empty);

    BuildResult result =
        strategy.executeRebuild(
            definition,
            GraphSnapshotSource.GRAPH,
            Set.of("urn:li:glossaryNode:root"),
            "glossary@graph:abc",
            TraversalDirection.FORWARD);

    assertEquals(result.getFailureReason(), "empty_component");
  }

  private void assertReplacesStaleSnapshot(EntityGraphSnapshot stale, long[] watermarks) {
    EntityGraphDistributedStore distributedStore = mock(EntityGraphDistributedStore.class);
    EntityGraphSnapshotBuilder snapshotBuilder = mock(EntityGraphSnapshotBuilder.class);
    OperationContext systemContext = TestOperationContexts.systemContextNoSearchAuthorization();
    PartialGraphRebuildStrategy strategy =
        new PartialGraphRebuildStrategy(distributedStore, snapshotBuilder, systemContext);

    EntityGraphDefinition definition = glossaryDefinition();
    Set<String> seeds = Set.of("urn:li:glossaryNode:root");
    EntityGraphSnapshot rebuiltChildren = servableSnapshot(System.currentTimeMillis());
    BuildResult childrenWalk =
        BuildResult.builder().status(CacheStatus.ACTIVE).snapshot(rebuiltChildren).build();

    when(distributedStore.getSnapshot("glossary@graph:abc")).thenReturn(stale);
    when(distributedStore.getVisibilityWatermarks("glossary")).thenReturn(watermarks);
    when(snapshotBuilder.buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(seeds),
            eq(TraversalDirection.REVERSE),
            isNull(),
            isNull(),
            eq("glossary@graph:abc")))
        .thenReturn(childrenWalk);
    when(snapshotBuilder.buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(seeds),
            eq(TraversalDirection.FORWARD),
            eq(rebuiltChildren.getEdges()),
            eq(rebuiltChildren.getTraversalCoverage()),
            eq("glossary@graph:abc")))
        .thenReturn(childrenWalk);

    BuildResult result =
        strategy.executeRebuild(
            definition,
            GraphSnapshotSource.GRAPH,
            seeds,
            "glossary@graph:abc",
            TraversalDirection.FORWARD);

    assertEquals(result.getStatus(), CacheStatus.ACTIVE);
    // Prior edges and coverage must not seed the stale rebuild; each direction is re-walked from
    // the source, with the second walk extending the first.
    verify(snapshotBuilder)
        .buildPartial(
            eq(systemContext),
            eq(definition),
            eq(GraphSnapshotSource.GRAPH),
            eq(seeds),
            eq(TraversalDirection.REVERSE),
            isNull(),
            isNull(),
            eq("glossary@graph:abc"));
  }

  private static EntityGraphDefinition glossaryDefinition() {
    return EntityGraphDefinition.builder()
        .graphId("glossary")
        .scope(EntityGraphScope.builder().mode(ScopeMode.PARTIAL).maxDepth(15).build())
        .populationIntervalSeconds(300)
        .invalidationVisibility(InvalidationVisibility.SUBMIT_BOUND)
        .buildSource(GraphSnapshotSource.GRAPH)
        .enabled(true)
        .build();
  }

  private static EntityGraphSnapshot servableSnapshot(long builtAtMillis) {
    return EntityGraphSnapshot.builder()
        .graphId("glossary")
        .cacheKey("glossary@graph:abc")
        .cacheStatus(CacheStatus.ACTIVE.name())
        .builtAtMillis(builtAtMillis)
        .edges(EXISTING_EDGES)
        .vertexCount(2)
        .edgeCount(1)
        .traversalCoverage(EXISTING_COVERAGE)
        .build();
  }

  @Test
  public void rebuildClaimKeyUsesFailureMarkerWhenPublishHintAbsent() {
    assertEquals(
        PartialGraphRebuildStrategy.rebuildClaimKey(
            "glossary", GraphSnapshotSource.GRAPH, null, List.of("urn:li:glossaryNode:root")),
        PartialGraphRebuildStrategy.failureMarkerKey(
            "glossary", GraphSnapshotSource.GRAPH, "urn:li:glossaryNode:root"));
  }
}

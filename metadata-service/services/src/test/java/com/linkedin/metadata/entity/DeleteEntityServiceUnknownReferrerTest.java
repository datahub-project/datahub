package com.linkedin.metadata.entity;

import static com.linkedin.metadata.search.utils.QueryUtils.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Set;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A referrer of an entity type only a newer version registered, met by the reference cleanup while
 * unknown data is tolerated: it is skipped, so its reference stays, and counted once as the
 * cascade's {@code unknown_referrer_left} outcome, not also as an error.
 */
public class DeleteEntityServiceUnknownReferrerTest {

  private static final Urn TAG = UrnUtils.getUrn("urn:li:tag:pii");
  private static final Urn UNKNOWN_TYPE_REFERRER =
      UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc");

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private EntityService<?> entityService;
  private SimpleMeterRegistry meterRegistry;
  private DeleteEntityService deleteEntityService;

  @BeforeMethod
  public void setUp() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    entityService = mock(EntityService.class);
    meterRegistry = new SimpleMeterRegistry();
    GraphService graphService = mock(GraphService.class);
    EntitySearchService searchService = mock(EntitySearchService.class);
    when(graphService.scrollRelatedEntities(
            any(OperationContext.class),
            nullable(Set.class),
            eq(newFilter("urn", TAG.toString())),
            nullable(Set.class),
            eq(EMPTY_FILTER),
            eq(ImmutableSet.of()),
            eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
            eq(Edge.EDGE_SORT_CRITERION),
            nullable(String.class),
            eq("5m"),
            anyInt(),
            nullable(Long.class),
            nullable(Long.class)))
        .thenReturn(
            RelatedEntitiesScrollResult.builder()
                .numResults(1)
                .pageSize(1)
                .scrollId(null)
                .entities(
                    ImmutableList.of(
                        new RelatedEntities(
                            "TaggedWith",
                            UNKNOWN_TYPE_REFERRER.toString(),
                            TAG.toString(),
                            RelationshipDirection.INCOMING,
                            null)))
                .build());
    ScrollResult empty = new ScrollResult();
    empty.setEntities(new SearchEntityArray());
    empty.setNumEntities(0);
    when(searchService.structuredScroll(
            any(OperationContext.class),
            anyList(),
            anyString(),
            any(Filter.class),
            any(),
            nullable(String.class),
            any(),
            anyInt()))
        .thenReturn(empty);
    deleteEntityService =
        DeleteEntityService.builder()
            .entityService(entityService)
            .graphService(graphService)
            .searchService(searchService)
            .metricUtils(MetricUtils.builder().registry(meterRegistry).build())
            .build();
  }

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testReferenceCleanupCountsTheReferrerOnceAsAnOutcome() throws Exception {
    deleteEntityService.deleteReferencesTo(opContext, TAG, false);

    assertEquals(unknownReferrersLeft(), 1.0);
    assertEquals(errors(), 0.0);
    verify(entityService, never())
        .getEntityV2(any(OperationContext.class), anyString(), eq(UNKNOWN_TYPE_REFERRER), anySet());
  }

  @Test
  public void testGraphReferenceCleanupCountsTheReferrerOnceAsAnOutcome() {
    deleteEntityService.deleteGraphReferences(opContext, TAG);

    assertEquals(unknownReferrersLeft(), 1.0);
    assertEquals(errors(), 0.0);
  }

  @Test
  public void testDryRunCountsNothing() {
    deleteEntityService.deleteReferencesTo(opContext, TAG, true);

    assertEquals(unknownReferrersLeft(), 0.0);
    assertEquals(errors(), 0.0);
  }

  @Test
  public void testStrictHandlingFailsAsBeforeAndCountsNothing() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    assertThrows(
        IllegalArgumentException.class,
        () -> deleteEntityService.deleteReferencesTo(opContext, TAG, false));
    assertNull(
        meterRegistry
            .find("datahub.cascade.outcomes")
            .tag("outcome", DeleteEntityService.UNKNOWN_REFERRER_LEFT_OUTCOME)
            .counter());
  }

  private double unknownReferrersLeft() {
    Counter counter =
        meterRegistry
            .find("datahub.cascade.outcomes")
            .tag("outcome", DeleteEntityService.UNKNOWN_REFERRER_LEFT_OUTCOME)
            .counter();
    return counter == null ? 0.0 : counter.count();
  }

  private double errors() {
    return meterRegistry.find("datahub.cascade.errors").counters().stream()
        .mapToDouble(Counter::count)
        .sum();
  }
}

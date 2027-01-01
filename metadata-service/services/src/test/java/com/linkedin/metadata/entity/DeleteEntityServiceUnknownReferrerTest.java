package com.linkedin.metadata.entity;

import static com.linkedin.metadata.search.utils.QueryUtils.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A referrer of an entity type only a newer version registered, met by the reference cleanup while
 * unknown data is tolerated: it is skipped, so its reference stays, and each such reference is
 * counted as the cascade's {@code unknown_reference_left} outcome, not also as an error.
 */
public class DeleteEntityServiceUnknownReferrerTest {

  private static final Urn TAG = UrnUtils.getUrn("urn:li:tag:pii");
  private static final Urn UNKNOWN_TYPE_REFERRER =
      UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc");

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private EntityService<?> entityService;
  private GraphService graphService;
  private SimpleMeterRegistry meterRegistry;
  private DeleteEntityService deleteEntityService;

  @BeforeMethod
  public void setUp() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    entityService = mock(EntityService.class);
    meterRegistry = new SimpleMeterRegistry();
    graphService = mock(GraphService.class);
    EntitySearchService searchService = mock(EntitySearchService.class);
    givenGraphReferrers(incoming("TaggedWith", UNKNOWN_TYPE_REFERRER));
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
  public void testReferenceCleanupCountsTheReferenceAsAnOutcome() throws Exception {
    deleteEntityService.deleteReferencesTo(opContext, TAG, false);

    assertEquals(unknownReferencesLeft(), 1.0);
    assertEquals(errors(), 0.0);
    verify(entityService, never())
        .getEntityV2(any(OperationContext.class), anyString(), eq(UNKNOWN_TYPE_REFERRER), anySet());
  }

  @Test
  public void testGraphReferenceCleanupCountsTheReferenceAsAnOutcome() {
    deleteEntityService.deleteGraphReferences(opContext, TAG);

    assertEquals(unknownReferencesLeft(), 1.0);
    assertEquals(errors(), 0.0);
  }

  @Test
  public void testDryRunCountsNothing() {
    deleteEntityService.deleteReferencesTo(opContext, TAG, true);

    assertEquals(unknownReferencesLeft(), 0.0);
    assertEquals(errors(), 0.0);
  }

  @Test
  public void testCleanupWarnsOnceCountingEachReferenceByEntityType() {
    // Two referrers of types only a newer version knows; the first has two relationships to the
    // tag, so the graph returns it twice. Each relationship is a reference left, so it counts 2.
    final Urn otherTypeReferrer = UrnUtils.getUrn("urn:li:otherNewerType:xyz");
    givenGraphReferrers(
        incoming("TaggedWith", UNKNOWN_TYPE_REFERRER),
        incoming("OwnedBy", UNKNOWN_TYPE_REFERRER),
        incoming("TaggedWith", otherTypeReferrer));
    final Logger logger = (Logger) LoggerFactory.getLogger(DeleteEntityService.class);
    final ListAppender<ILoggingEvent> logs = new ListAppender<>();
    logs.start();
    logger.addAppender(logs);
    try {
      deleteEntityService.deleteReferencesTo(opContext, TAG, false);
    } finally {
      logger.detachAppender(logs);
    }

    assertEquals(unknownReferencesLeft(), 3.0);
    assertEquals(errors(), 0.0);
    final List<String> warnings =
        logs.list.stream()
            .filter(event -> event.getLevel() == Level.WARN)
            .map(ILoggingEvent::getFormattedMessage)
            .collect(Collectors.toList());
    assertEquals(warnings.size(), 1, warnings.toString());
    final String warning = warnings.get(0);
    assertTrue(warning.contains(TAG.toString()), warning);
    assertTrue(warning.contains("{entityFromNewerBuild=2, otherNewerType=1}"), warning);
    assertTrue(warning.contains("datahub delete references"), warning);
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
            .tag("outcome", DeleteEntityService.UNKNOWN_REFERENCE_LEFT_OUTCOME)
            .counter());
  }

  @Test
  public void testRetiredReferrerIsSkippedWithStrictHandling() throws Exception {
    // A referrer of a retired entity type is skipped whatever the flags say: the cleanup step
    // removes its data.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    givenGraphReferrers(
        incoming("TaggedWith", UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN)));
    EntityRegistry registry = spy(opContext.getEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();

    deleteEntityService.deleteReferencesTo(
        TestOperationContexts.systemContextNoSearchAuthorization(registry), TAG, false);

    assertEquals(unknownReferencesLeft(), 1.0);
    assertEquals(errors(), 0.0);
  }

  /** Each entry is one relationship (graph edge) from a referrer to {@link #TAG}. */
  private void givenGraphReferrers(RelatedEntities... edges) {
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
                .numResults(edges.length)
                .pageSize(edges.length)
                .scrollId(null)
                .entities(ImmutableList.copyOf(edges))
                .build());
  }

  private static RelatedEntities incoming(String relationshipType, Urn referrer) {
    return new RelatedEntities(
        relationshipType,
        referrer.toString(),
        TAG.toString(),
        RelationshipDirection.INCOMING,
        null);
  }

  private double unknownReferencesLeft() {
    Counter counter =
        meterRegistry
            .find("datahub.cascade.outcomes")
            .tag("outcome", DeleteEntityService.UNKNOWN_REFERENCE_LEFT_OUTCOME)
            .counter();
    return counter == null ? 0.0 : counter.count();
  }

  private double errors() {
    return meterRegistry.find("datahub.cascade.errors").counters().stream()
        .mapToDouble(Counter::count)
        .sum();
  }
}

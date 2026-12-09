package com.linkedin.metadata.graph;

import static com.linkedin.metadata.search.utils.QueryUtils.EMPTY_FILTER;
import static org.testng.Assert.*;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.RelationshipFilter;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.tuple.Pair;
import org.testng.annotations.Test;

public class GraphFiltersTest {

  @Test
  public void testStaticFactoryMethods() {
    // Test incomingFilter
    Filter sourceFilter = new Filter();
    GraphFilters incomingFilters = GraphFilters.incomingFilter(sourceFilter);

    assertEquals(incomingFilters.getSourceEntityFilter(), sourceFilter);
    assertEquals(incomingFilters.getDestinationEntityFilter(), EMPTY_FILTER);
    assertEquals(
        incomingFilters.getRelationshipFilter().getDirection(), RelationshipDirection.INCOMING);
    assertNull(incomingFilters.getSourceTypes());
    assertNull(incomingFilters.getDestinationTypes());
    assertTrue(incomingFilters.getRelationshipTypes().isEmpty());

    // Test outgoingFilter
    GraphFilters outgoingFilters = GraphFilters.outgoingFilter(sourceFilter);

    assertEquals(outgoingFilters.getSourceEntityFilter(), sourceFilter);
    assertEquals(outgoingFilters.getDestinationEntityFilter(), EMPTY_FILTER);
    assertEquals(
        outgoingFilters.getRelationshipFilter().getDirection(), RelationshipDirection.OUTGOING);
    assertNull(outgoingFilters.getSourceTypes());
    assertNull(outgoingFilters.getDestinationTypes());
    assertTrue(outgoingFilters.getRelationshipTypes().isEmpty());

    // Test from method
    Set<String> relationshipTypes = new HashSet<>(Arrays.asList("HAS", "OWNS"));
    RelationshipFilter relationshipFilter =
        new RelationshipFilter()
            .setDirection(RelationshipDirection.OUTGOING)
            .setOr(new ConjunctiveCriterionArray());

    GraphFilters fromFilters =
        GraphFilters.from(sourceFilter, relationshipTypes, relationshipFilter);

    assertEquals(fromFilters.getSourceEntityFilter(), sourceFilter);
    assertEquals(fromFilters.getDestinationEntityFilter(), EMPTY_FILTER);
    assertEquals(fromFilters.getRelationshipFilter(), relationshipFilter);
    assertNull(fromFilters.getSourceTypes());
    assertNull(fromFilters.getDestinationTypes());
    assertEquals(fromFilters.getRelationshipTypes(), new HashSet<>(relationshipTypes));

    // Test ALL static instance
    assertEquals(GraphFilters.ALL.getSourceEntityFilter(), EMPTY_FILTER);
    assertEquals(GraphFilters.ALL.getDestinationEntityFilter(), EMPTY_FILTER);
    assertEquals(
        GraphFilters.ALL.getRelationshipFilter().getDirection(), RelationshipDirection.INCOMING);
    assertNull(GraphFilters.ALL.getSourceTypes());
    assertNull(GraphFilters.ALL.getDestinationTypes());
    assertTrue(GraphFilters.ALL.getRelationshipTypes().isEmpty());
  }

  @Test
  public void testConstructor() {
    Filter sourceFilter = new Filter();
    Filter destFilter = new Filter();
    Set<String> sourceTypes = new HashSet<>(Arrays.asList("dataset", "schemaField"));
    Set<String> destTypes = new HashSet<>(Arrays.asList("dataset", "schemaField"));
    Set<String> relationshipTypes = new HashSet<>(Arrays.asList("DownstreamOf", "Consumes"));
    RelationshipFilter relationshipFilter =
        new RelationshipFilter()
            .setDirection(RelationshipDirection.OUTGOING)
            .setOr(new ConjunctiveCriterionArray());

    GraphFilters filters =
        new GraphFilters(
            sourceFilter,
            destFilter,
            sourceTypes,
            destTypes,
            relationshipTypes,
            relationshipFilter);

    assertEquals(filters.getSourceEntityFilter(), sourceFilter);
    assertEquals(filters.getDestinationEntityFilter(), destFilter);
    assertEquals(filters.getSourceTypes(), sourceTypes);
    assertEquals(filters.getDestinationTypes(), destTypes);
    assertEquals(filters.getRelationshipTypes(), relationshipTypes);
    assertEquals(filters.getRelationshipFilter(), relationshipFilter);
    assertEquals(filters.getRelationshipDirection(), RelationshipDirection.OUTGOING);
  }

  @Test
  public void testConstructorNormalizesRelationshipFilterWithUnsetOr() {
    RelationshipFilter unsetOrFilter =
        new RelationshipFilter().setDirection(RelationshipDirection.OUTGOING);
    assertNull(unsetOrFilter.getOr());

    GraphFilters filters = GraphFilters.from(EMPTY_FILTER, Set.of("HAS"), unsetOrFilter);

    assertNotNull(filters.getRelationshipFilter().getOr());
    assertTrue(filters.getRelationshipFilter().getOr().isEmpty());
    assertEquals(filters.getRelationshipFilter().getDirection(), RelationshipDirection.OUTGOING);
  }

  @Test
  public void testConstructorWithNullRelationshipTypes() {
    Filter sourceFilter = new Filter();
    Filter destFilter = new Filter();
    RelationshipFilter relationshipFilter =
        new RelationshipFilter().setDirection(RelationshipDirection.OUTGOING);

    GraphFilters filters =
        new GraphFilters(sourceFilter, destFilter, null, null, null, relationshipFilter);

    assertNotNull(filters.getRelationshipTypes());
    assertTrue(filters.getRelationshipTypes().isEmpty());
  }

  @Test
  public void testTypeFilterEnabledMethods() {
    GraphFilters emptyFilters =
        new GraphFilters(
            EMPTY_FILTER, EMPTY_FILTER, null, null, null, GraphFilters.INCOMING_FILTER);

    assertFalse(emptyFilters.isSourceTypesFilterEnabled());
    assertFalse(emptyFilters.isDestinationTypesFilterEnabled());

    GraphFilters emptySetFilters =
        new GraphFilters(
            EMPTY_FILTER,
            EMPTY_FILTER,
            new HashSet<>(),
            new HashSet<>(),
            null,
            GraphFilters.INCOMING_FILTER);

    assertFalse(emptySetFilters.isSourceTypesFilterEnabled());
    assertFalse(emptySetFilters.isDestinationTypesFilterEnabled());

    GraphFilters populatedFilters =
        new GraphFilters(
            EMPTY_FILTER,
            EMPTY_FILTER,
            new HashSet<>(Arrays.asList("Dataset")),
            new HashSet<>(Arrays.asList("User")),
            null,
            GraphFilters.INCOMING_FILTER);

    assertTrue(populatedFilters.isSourceTypesFilterEnabled());
    assertTrue(populatedFilters.isDestinationTypesFilterEnabled());
  }

  @Test
  public void testGetTypesOrderedMethods() {
    // Test with null types
    GraphFilters nullTypesFilters =
        new GraphFilters(
            EMPTY_FILTER, EMPTY_FILTER, null, null, null, GraphFilters.INCOMING_FILTER);

    assertNull(nullTypesFilters.getSourceTypesOrdered());
    assertNull(nullTypesFilters.getDestinationTypesOrdered());

    // Test with populated types (check ordering)
    Set<String> sourceTypes =
        new HashSet<>(Arrays.asList("Dashboard", "Chart", "Dataset", "Algorithm"));
    Set<String> destTypes = new HashSet<>(Arrays.asList("User", "Group", "Application"));
    Set<String> relationshipTypes = new HashSet<>(Arrays.asList("OWNS", "CREATES", "ACCESSES"));

    GraphFilters orderedFilters =
        new GraphFilters(
            EMPTY_FILTER,
            EMPTY_FILTER,
            sourceTypes,
            destTypes,
            relationshipTypes,
            GraphFilters.INCOMING_FILTER);

    List<String> orderedSourceTypes = orderedFilters.getSourceTypesOrdered();
    List<String> orderedDestTypes = orderedFilters.getDestinationTypesOrdered();
    List<String> orderedRelationshipTypes = orderedFilters.getRelationshipTypesOrdered();

    assertEquals(orderedSourceTypes, Arrays.asList("Algorithm", "Chart", "Dashboard", "Dataset"));
    assertEquals(orderedDestTypes, Arrays.asList("Application", "Group", "User"));
    assertEquals(orderedRelationshipTypes, Arrays.asList("ACCESSES", "CREATES", "OWNS"));
  }

  @Test
  public void testNoResultsByType() {
    // Test with null types
    GraphFilters nullTypesFilters =
        new GraphFilters(
            EMPTY_FILTER, EMPTY_FILTER, null, null, null, GraphFilters.INCOMING_FILTER);

    assertFalse(nullTypesFilters.noResultsByType());

    // Test with empty source types
    GraphFilters emptySourceFilters =
        new GraphFilters(
            EMPTY_FILTER, EMPTY_FILTER, new HashSet<>(), null, null, GraphFilters.INCOMING_FILTER);

    assertTrue(emptySourceFilters.noResultsByType());

    // Test with empty destination types
    GraphFilters emptyDestFilters =
        new GraphFilters(
            EMPTY_FILTER, EMPTY_FILTER, null, new HashSet<>(), null, GraphFilters.INCOMING_FILTER);

    assertTrue(emptyDestFilters.noResultsByType());

    // Test with populated types
    GraphFilters populatedFilters =
        new GraphFilters(
            EMPTY_FILTER,
            EMPTY_FILTER,
            new HashSet<>(Arrays.asList("Dataset")),
            new HashSet<>(Arrays.asList("User")),
            null,
            GraphFilters.INCOMING_FILTER);

    assertFalse(populatedFilters.noResultsByType());
  }

  @Test
  public void testForLineage() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    LineageRegistry lineageRegistry = opContext.getLineageRegistry();

    GraphFilters filters = GraphFilters.forLineage(lineageRegistry);

    // Should have empty entity/relationship type filters
    assertEquals(filters.getSourceEntityFilter(), EMPTY_FILTER);
    assertEquals(filters.getDestinationEntityFilter(), EMPTY_FILTER);
    RelationshipFilter emptyRelationshipFilter =
        new RelationshipFilter()
            .setDirection(RelationshipDirection.INCOMING)
            .setOr(new ConjunctiveCriterionArray());
    assertEquals(filters.getRelationshipFilter(), emptyRelationshipFilter);
    assertNull(filters.getSourceTypes());
    assertNull(filters.getDestinationTypes());
    assertTrue(filters.getRelationshipTypes().isEmpty());

    // Should have triplets populated from the lineage registry
    Set<Pair<String, LineageRegistry.EdgeInfo>> triplets = filters.getAllowedEdgeTriplets();
    assertNotNull(triplets);
    assertFalse(triplets.isEmpty());

    // Verify triplets contains DownstreamOf on datasets
    boolean hasDownstreamOf =
        triplets.stream()
            .anyMatch(
                p ->
                    p.getKey().equals("dataset")
                        && p.getValue().getType().equals("DownstreamOf")
                        && p.getValue().getDirection().equals(RelationshipDirection.OUTGOING));
    assertTrue(hasDownstreamOf, "Expected dataset DownstreamOf edge in lineage triplets");

    // Verify every triplet comes from the lineage registry (column lineage: see below)
    for (Pair<String, LineageRegistry.EdgeInfo> triplet :
        triplets.stream()
            .filter(p -> !p.getKey().equals("schemafield"))
            .collect(Collectors.toSet())) {
      String entityType = triplet.getKey();
      LineageRegistry.LineageSpec spec = lineageRegistry.getLineageSpecs().get(entityType);
      assertNotNull(spec, "Entity type " + entityType + " should exist in lineage specs");
      Set<LineageRegistry.EdgeInfo> allEdges = new HashSet<>();
      allEdges.addAll(spec.getUpstreamEdges());
      allEdges.addAll(spec.getDownstreamEdges());
      assertTrue(
          allEdges.contains(triplet.getValue()),
          "Edge " + triplet.getValue() + " should exist in lineage spec for " + entityType);
    }
  }

  @Test
  public void testForLineageCoversAllRegistryEdges() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    LineageRegistry lineageRegistry = opContext.getLineageRegistry();

    GraphFilters filters = GraphFilters.forLineage(lineageRegistry);
    Set<Pair<String, LineageRegistry.EdgeInfo>> triplets = filters.getAllowedEdgeTriplets();

    // Collect all expected triplets from the registry
    Set<Pair<String, LineageRegistry.EdgeInfo>> expectedTriplets = new HashSet<>();
    for (var entry : lineageRegistry.getLineageSpecs().entrySet()) {
      String entityType = entry.getKey();
      LineageRegistry.LineageSpec spec = entry.getValue();
      for (LineageRegistry.EdgeInfo edge : spec.getUpstreamEdges()) {
        expectedTriplets.add(Pair.of(entityType, edge));
      }
      for (LineageRegistry.EdgeInfo edge : spec.getDownstreamEdges()) {
        expectedTriplets.add(Pair.of(entityType, edge));
      }
    }

    // Column lineage is not isLineage-annotated, so it is not in the registry specs
    expectedTriplets.add(
        Pair.of(
            "schemafield",
            new LineageRegistry.EdgeInfo(
                "DownstreamOf", RelationshipDirection.OUTGOING, "schemaField")));
    expectedTriplets.add(
        Pair.of(
            "schemafield",
            new LineageRegistry.EdgeInfo(
                "DownstreamOf", RelationshipDirection.INCOMING, "schemaField")));
    expectedTriplets.add(
        Pair.of(
            "schemafield",
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.OUTGOING, "metric")));

    assertEquals(triplets, expectedTriplets);
  }

  @Test
  public void testForLineageIncludesColumnLineage() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    LineageRegistry lineageRegistry = opContext.getLineageRegistry();

    Set<Pair<String, LineageRegistry.EdgeInfo>> triplets =
        GraphFilters.forLineage(lineageRegistry).getAllowedEdgeTriplets();

    for (RelationshipDirection direction :
        List.of(RelationshipDirection.OUTGOING, RelationshipDirection.INCOMING)) {
      assertTrue(
          triplets.contains(
              Pair.of(
                  "schemafield",
                  new LineageRegistry.EdgeInfo("DownstreamOf", direction, "schemaField"))),
          "Expected schemaField DownstreamOf schemaField (" + direction + ") in lineage triplets");
    }

    // Field -> metric from upstreamMetrics.fieldMetrics points from the downstream field, so only
    // that orientation is added; the metric's own consumer edges stay out.
    assertTrue(
        triplets.contains(
            Pair.of(
                "schemafield",
                new LineageRegistry.EdgeInfo(
                    "ConsumesMetric", RelationshipDirection.OUTGOING, "metric"))));
    assertTrue(
        triplets.stream()
            .filter(p -> p.getKey().equals("schemafield"))
            .allMatch(
                p ->
                    (p.getValue().getType().equals("DownstreamOf")
                            && p.getValue().getOpposingEntityType().equals("schemaField"))
                        || (p.getValue().getType().equals("ConsumesMetric")
                            && p.getValue().getDirection() == RelationshipDirection.OUTGOING)));
  }

  @Test
  public void testCanonicalEntityTypes() {
    EntityRegistry entityRegistry =
        TestOperationContexts.systemContextNoSearchAuthorization().getEntityRegistry();

    assertNull(GraphFilters.canonicalEntityTypes(entityRegistry, null));
    assertNull(GraphFilters.canonicalEntityTypes(entityRegistry, Set.of()));
    assertEquals(
        GraphFilters.canonicalEntityTypes(entityRegistry, Set.of("GLOSSARYNODE", "dataset")),
        Set.of("glossaryNode", "dataset"));

    IllegalArgumentException e =
        expectThrows(
            IllegalArgumentException.class,
            () ->
                GraphFilters.canonicalEntityTypes(
                    entityRegistry, Set.of("dataset", "notAnEntity", "alsoNotAnEntity")));
    assertTrue(e.getMessage().contains("notAnEntity"));
    assertTrue(e.getMessage().contains("alsoNotAnEntity"));
  }
}

package com.linkedin.metadata.models.registry;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.graph.LineageDirection;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

public class LineageRegistryTest {
  private EntityRegistry entityRegistry;
  private LineageRegistry lineageRegistry;

  @BeforeTest
  public void init() {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
    entityRegistry =
        new ConfigEntityRegistry(
            LineageRegistryTest.class
                .getClassLoader()
                .getResourceAsStream("test-lineage-entity-registry.yml"));
    lineageRegistry = new LineageRegistry(entityRegistry);
  }

  @Test
  public void testGetLineageRelationshipsUpstream() {
    // Test
    List<LineageRegistry.EdgeInfo> upstreamEdges =
        lineageRegistry.getLineageRelationships("dataset", LineageDirection.UPSTREAM);

    // Verify. The fixture now adds `repository`, and dataJob/dataFlow register the
    // new repositoryLineage aspect, so dataset's edge set gains repository's own
    // RepositoryProduces edge plus dataJob/dataFlow's RepositoryProduces edges.
    assertEquals(upstreamEdges.size(), 7);
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf", RelationshipDirection.OUTGOING, "dataset")));
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.OUTGOING, "metric")));
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo("Produces", RelationshipDirection.INCOMING, "dataJob")));
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryProduces", RelationshipDirection.INCOMING, "repository")));
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryProduces", RelationshipDirection.INCOMING, "dataJob")));
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryProduces", RelationshipDirection.INCOMING, "dataFlow")));
  }

  @Test
  public void testGetLineageRelationshipsDownstream() {
    // Test
    List<LineageRegistry.EdgeInfo> downstreamEdges =
        lineageRegistry.getLineageRelationships("dataset", LineageDirection.DOWNSTREAM);

    // Verify -- see comment in testGetLineageRelationshipsUpstream.
    assertEquals(downstreamEdges.size(), 12);
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf", RelationshipDirection.INCOMING, "dataset")));
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo("Consumes", RelationshipDirection.INCOMING, "dataJob")));
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryConsumes", RelationshipDirection.INCOMING, "repository")));
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryConsumes", RelationshipDirection.INCOMING, "dataJob")));
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryConsumes", RelationshipDirection.INCOMING, "dataFlow")));
  }

  @Test
  public void testMetricDownstreamIncludesConsumerOwnedEdges() {
    List<LineageRegistry.EdgeInfo> downstreamEdges =
        lineageRegistry.getLineageRelationships("metric", LineageDirection.DOWNSTREAM);

    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.INCOMING, "chart")),
        "Chart ConsumesMetric should reverse to Metric downstream");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.INCOMING, "dashboard")),
        "Dashboard ConsumesMetric should reverse to Metric downstream");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.INCOMING, "dataset")),
        "Dataset ConsumesMetric should reverse to Metric downstream");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo("DerivedFrom", RelationshipDirection.INCOMING, "metric")),
        "Derived metrics remain Metric downstream via DerivedFrom");
  }

  @Test
  public void testProductionRegistryMetricDownstreamIncludesConsumerOwnedEdges() {
    EntityRegistry productionRegistry =
        new ConfigEntityRegistry(
            LineageRegistryTest.class.getClassLoader().getResourceAsStream("entity-registry.yml"));
    LineageRegistry productionLineageRegistry = new LineageRegistry(productionRegistry);

    List<LineageRegistry.EdgeInfo> downstreamEdges =
        productionLineageRegistry.getLineageRelationships("metric", LineageDirection.DOWNSTREAM);

    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.INCOMING, "chart")),
        "Chart ConsumesMetric should reverse to Metric downstream");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.INCOMING, "dashboard")),
        "Dashboard ConsumesMetric should reverse to Metric downstream");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.INCOMING, "dataset")),
        "Dataset ConsumesMetric should reverse to Metric downstream");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo("DerivedFrom", RelationshipDirection.INCOMING, "metric")),
        "Derived metrics remain Metric downstream via DerivedFrom");
  }

  @Test
  public void testGetLineageRelationshipsForNonExistentEntity() {
    // Test
    List<LineageRegistry.EdgeInfo> edges =
        lineageRegistry.getLineageRelationships("nonExistentEntity", LineageDirection.UPSTREAM);

    // Verify
    assertEquals(edges.size(), 0);
  }

  @Test
  public void testCaseInsensitiveEntityNames() {
    // Test with different case
    LineageRegistry.LineageSpec lineageSpec = lineageRegistry.getLineageSpec("DATASET");

    // Verify. Counts match testGetLineageRelationshipsUpstream/Downstream above.
    assertNotNull(lineageSpec);
    assertEquals(lineageSpec.getUpstreamEdges().size(), 7);
    assertEquals(lineageSpec.getDownstreamEdges().size(), 12);
  }

  @Test
  public void testGetSchemaFieldLineageSpec() {
    // Get LineageSpec for schema field
    LineageRegistry.LineageSpec schemaFieldLineageSpec =
        lineageRegistry.getLineageSpec(Constants.SCHEMA_FIELD_ENTITY_NAME);

    // Verify that we get empty for schema field's LineageSpec
    assertEquals(
        schemaFieldLineageSpec,
        new LineageRegistry.LineageSpec(List.of(), List.of()),
        "Schema field LineageSpec should be null");
  }

  @Test
  public void testSchemaFieldRelationships() {
    // Get lineage relationships for schema field
    List<LineageRegistry.EdgeInfo> upstreamEdges =
        lineageRegistry.getLineageRelationships(
            Constants.SCHEMA_FIELD_ENTITY_NAME, LineageDirection.UPSTREAM);
    List<LineageRegistry.EdgeInfo> downstreamEdges =
        lineageRegistry.getLineageRelationships(
            Constants.SCHEMA_FIELD_ENTITY_NAME, LineageDirection.DOWNSTREAM);

    // Verify upstream edges
    assertEquals(upstreamEdges.size(), 2, "Schema field should have 2 upstream edges");
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf",
                RelationshipDirection.OUTGOING,
                Constants.SCHEMA_FIELD_ENTITY_NAME)),
        "Expected upstream edge not found");
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "ConsumesMetric", RelationshipDirection.OUTGOING, Constants.METRIC_ENTITY_NAME)),
        "Expected ConsumesMetric metric edge not found");

    // Verify downstream edges
    assertEquals(downstreamEdges.size(), 4, "Schema field should have 4 downstream edges");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf",
                RelationshipDirection.INCOMING,
                Constants.SCHEMA_FIELD_ENTITY_NAME)),
        "Expected DownstreamOf schemaField edge not found");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "Consumes", RelationshipDirection.INCOMING, Constants.METRIC_ENTITY_NAME)),
        "Expected Consumes metric edge not found");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "consumesField", RelationshipDirection.INCOMING, Constants.CHART_ENTITY_NAME)),
        "Expected consumesField chart edge not found");
    assertTrue(
        downstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "consumesField", RelationshipDirection.INCOMING, Constants.DASHBOARD_ENTITY_NAME)),
        "Expected consumesField dashboard edge not found");
  }

  @Test
  public void testCaseInsensitiveSchemaFieldName() {
    // Test with EXACT case schema field name
    List<LineageRegistry.EdgeInfo> upstreamEdges =
        lineageRegistry.getLineageRelationships(
            Constants.SCHEMA_FIELD_ENTITY_NAME, LineageDirection.UPSTREAM);

    // Verify we get the correct relationships with the correct case
    assertEquals(
        upstreamEdges.size(), 2, "Schema field should have 2 upstream edges with correct names");
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "DownstreamOf",
                RelationshipDirection.OUTGOING,
                Constants.SCHEMA_FIELD_ENTITY_NAME)),
        "Expected upstream edge not found with correct name");
  }

  @Test
  public void testEntityWithNoLineageRelationships() {
    // Find an entity in the registry that has no lineage relationships
    // Assuming "tag" entity exists in the registry and has no lineage relationships
    LineageRegistry.LineageSpec lineageSpec = lineageRegistry.getLineageSpec("tag");

    // Verify
    assertNotNull(lineageSpec);
    assertEquals(lineageSpec.getUpstreamEdges().size(), 0);
    assertEquals(lineageSpec.getDownstreamEdges().size(), 0);
  }

  @Test
  public void testEdgeInfoHashCodeAndEquals() {
    // Create two edges with the same values but different casing
    LineageRegistry.EdgeInfo edge1 =
        new LineageRegistry.EdgeInfo("DownstreamOf", RelationshipDirection.OUTGOING, "dataset");
    LineageRegistry.EdgeInfo edge2 =
        new LineageRegistry.EdgeInfo("downstreamof", RelationshipDirection.OUTGOING, "DATASET");
    LineageRegistry.EdgeInfo edge3 =
        new LineageRegistry.EdgeInfo("OtherRelation", RelationshipDirection.OUTGOING, "dataset");

    // Test equals
    assertTrue(edge1.equals(edge2));
    assertTrue(!edge1.equals(edge3));
    assertTrue(edge1.equals(edge1)); // Self equality
    assertTrue(!edge1.equals(null)); // Null check
    assertTrue(!edge1.equals("not an edge")); // Different type

    // Test hashCode
    assertEquals(edge1.hashCode(), edge2.hashCode());
  }

  @Test
  public void testDataJobHasRepositoryLineageEdge() {
    // dataJob now registers repositoryLineage, so a Repository (the
    // job's source-code repo) is a valid upstream edge, alongside its existing
    // dataset Consumes/Produces edges.
    List<LineageRegistry.EdgeInfo> upstreamEdges =
        lineageRegistry.getLineageRelationships("dataJob", LineageDirection.UPSTREAM);

    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryConsumes", RelationshipDirection.OUTGOING, "repository")),
        "dataJob should have an outgoing RepositoryConsumes edge to repository");

    // Existing dataset lineage must be unaffected by adding the new aspect.
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo("Consumes", RelationshipDirection.OUTGOING, "dataset")),
        "dataJob should still have its existing Consumes edge to dataset");
  }

  @Test
  public void testDataFlowHasRepositoryLineageEdge() {
    // dataFlow had no input/output-style lineage aspect at all before
    // this change. repositoryLineage is the first one it registers.
    List<LineageRegistry.EdgeInfo> upstreamEdges =
        lineageRegistry.getLineageRelationships("dataFlow", LineageDirection.UPSTREAM);

    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryConsumes", RelationshipDirection.OUTGOING, "repository")),
        "dataFlow should have an outgoing RepositoryConsumes edge to repository");
  }

  @Test
  public void testRepositoryStillHasOwnLineageEdges() {
    // Guard against a regression where re-registering the shared repositoryLineage
    // aspect on dataJob/dataFlow accidentally narrows or duplicates Repository's
    // own pre-existing edges (forkOf, inputEdges/outputEdges to dataset/repository).
    List<LineageRegistry.EdgeInfo> upstreamEdges =
        lineageRegistry.getLineageRelationships("repository", LineageDirection.UPSTREAM);

    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryForkOf", RelationshipDirection.OUTGOING, "repository")),
        "repository should still have its own RepositoryForkOf edge");
    assertTrue(
        upstreamEdges.contains(
            new LineageRegistry.EdgeInfo(
                "RepositoryConsumes", RelationshipDirection.OUTGOING, "dataset")),
        "repository should still have its own RepositoryConsumes edge to dataset");
  }

  @Test
  public void testGetEntitiesWithLineageToRepository() {
    // dataJob/dataFlow should now show up as entities with lineage
    // pointing at repository, alongside repository's own self-referencing edges.
    Set<String> entitiesWithLineage =
        lineageRegistry.getEntitiesWithLineageToEntityType("repository");

    assertTrue(entitiesWithLineage.contains("dataJob"));
    assertTrue(entitiesWithLineage.contains("dataFlow"));
    assertTrue(entitiesWithLineage.contains("repository"));
  }

  @Test
  public void testGetEntityRegistry() {
    // Test
    EntityRegistry returnedRegistry = lineageRegistry.getEntityRegistry();

    // Verify
    assertEquals(returnedRegistry, entityRegistry);
  }

  @Test
  public void testGetEntitiesWithLineageToEntityType() {
    // Test getting entities with lineage to dataset
    Set<String> entitiesWithLineage = lineageRegistry.getEntitiesWithLineageToEntityType("dataset");

    // Verify expected entities are found
    // We expect dataset, dataJob and chart based on the test registry
    assertTrue(entitiesWithLineage.contains("dataset"));
    assertTrue(entitiesWithLineage.contains("dataJob"));

    // Test getting entities with lineage to dataJob
    entitiesWithLineage = lineageRegistry.getEntitiesWithLineageToEntityType("dataJob");

    // Verify expected entities are found
    assertTrue(entitiesWithLineage.contains("dataset"));
    assertTrue(entitiesWithLineage.contains("dataJob"));

    // Count of entities might vary depending on registry content, so we don't assert exact counts
    // but ensure key expected entities are present
  }

  @Test
  public void testGetEntitiesWithLineageToSchemaField() {
    // schemaField's LineageSpec is empty; discovery must still include hardcoded consumers
    // without BFS into those consumers' entity-level graphs (dataset/dataJob).
    Set<String> entitiesWithLineage =
        lineageRegistry.getEntitiesWithLineageToEntityType(Constants.SCHEMA_FIELD_ENTITY_NAME);

    assertTrue(entitiesWithLineage.contains(Constants.SCHEMA_FIELD_ENTITY_NAME));
    assertTrue(entitiesWithLineage.contains(Constants.METRIC_ENTITY_NAME));
    assertTrue(entitiesWithLineage.contains(Constants.CHART_ENTITY_NAME));
    assertTrue(entitiesWithLineage.contains(Constants.DASHBOARD_ENTITY_NAME));
    assertFalse(entitiesWithLineage.contains(Constants.DATASET_ENTITY_NAME));
    assertFalse(entitiesWithLineage.contains(Constants.DATA_JOB_ENTITY_NAME));
  }

  @Test
  public void testGetLineageSpecs() {
    // Test the getLineageSpecs method which should return only entities with lineage relationships
    Map<String, LineageRegistry.LineageSpec> allLineageSpecs = lineageRegistry.getLineageSpecs();

    // Verify the map is not null and not empty
    assertNotNull(allLineageSpecs);
    assertTrue(allLineageSpecs.size() > 0);

    // Verify that all returned entities have at least one lineage edge (upstream or downstream)
    for (Map.Entry<String, LineageRegistry.LineageSpec> entry : allLineageSpecs.entrySet()) {
      String entityName = entry.getKey();
      LineageRegistry.LineageSpec spec = entry.getValue();

      // At least one of upstream or downstream edges should be non-empty
      assertTrue(
          !spec.getUpstreamEdges().isEmpty() || !spec.getDownstreamEdges().isEmpty(),
          String.format("Entity '%s' should have at least one lineage edge", entityName));
    }

    // Verify that entities with lineage relationships are included
    assertTrue(
        allLineageSpecs.containsKey("dataset"),
        "Dataset should be in lineage specs as it has lineage relationships");
    assertTrue(
        allLineageSpecs.containsKey("datajob"),
        "DataJob should be in lineage specs as it has lineage relationships");

    // Verify case-insensitive behavior (all keys should be lowercase)
    for (String key : allLineageSpecs.keySet()) {
      assertEquals(key, key.toLowerCase(), "All keys in the returned map should be lowercase");
    }

    // Compare with individual entity lookups to ensure consistency
    for (String entityName : allLineageSpecs.keySet()) {
      LineageRegistry.LineageSpec individualSpec = lineageRegistry.getLineageSpec(entityName);
      assertEquals(
          allLineageSpecs.get(entityName),
          individualSpec,
          String.format(
              "LineageSpec for '%s' should match between getLineageSpecs() and getLineageSpec()",
              entityName));
    }

    // Verify that entities without lineage relationships are filtered out
    // First, check if "tag" entity has no lineage (based on existing test)
    LineageRegistry.LineageSpec tagSpec = lineageRegistry.getLineageSpec("tag");
    if (tagSpec != null
        && tagSpec.getUpstreamEdges().isEmpty()
        && tagSpec.getDownstreamEdges().isEmpty()) {
      assertTrue(
          !allLineageSpecs.containsKey("tag"),
          "Tag entity should not be in lineage specs if it has no lineage relationships");
    }
  }
}

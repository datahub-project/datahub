package com.linkedin.metadata.models.annotation;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.models.ModelValidationException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class RelationshipAnnotationTest {

  @Test
  public void testExtensibleDefaultsToClosed() {
    RelationshipAnnotation annotation =
        RelationshipAnnotation.fromPegasusAnnotationObject(annotationMap(false, null), "field");

    assertFalse(annotation.isExtensible());
    assertTrue(annotation.getRequiresAspects().isEmpty());
    assertEquals(annotation.getValidDestinationTypes(), List.of("dataset"));
  }

  @Test
  public void testExtensibleParsesRequiresAspects() {
    RelationshipAnnotation annotation =
        RelationshipAnnotation.fromPegasusAnnotationObject(
            annotationMap(true, List.of("dataProducts")), "field");

    assertTrue(annotation.isExtensible());
    assertEquals(annotation.getRequiresAspects(), List.of("dataProducts"));
  }

  @Test
  public void testLineageRelationshipCannotBeExtensible() {
    Map<String, Object> map = annotationMap(true, null);
    map.put("isLineage", true);

    ModelValidationException thrown =
        expectThrows(
            ModelValidationException.class,
            () -> RelationshipAnnotation.fromPegasusAnnotationObject(map, "/upstreams/*/dataset"));
    assertTrue(thrown.getMessage().contains("lineage"));
    assertTrue(thrown.getMessage().contains("/upstreams/*/dataset"));
  }

  @Test
  public void testRequiresAspectsNeedsExtensible() {
    expectThrows(
        ModelValidationException.class,
        () ->
            RelationshipAnnotation.fromPegasusAnnotationObject(
                annotationMap(false, List.of("dataProducts")), "field"));
  }

  @Test
  public void testAdditionalDestinationTypeIsAdditive() {
    RelationshipAnnotation annotation =
        RelationshipAnnotation.fromPegasusAnnotationObject(
            annotationMap(true, List.of("dataProducts")), "field");

    RelationshipAnnotation extended = annotation.withAdditionalDestinationType("datasetMetadata");

    assertEquals(extended.getValidDestinationTypes(), List.of("dataset", "datasetMetadata"));
    assertEquals(extended.getRequiresAspects(), List.of("dataProducts"));
    assertTrue(extended.isExtensible());
    assertSame(extended, extended.withAdditionalDestinationType("datasetMetadata"));
  }

  private static Map<String, Object> annotationMap(
      boolean extensible, List<String> requiresAspects) {
    Map<String, Object> map = new HashMap<>();
    map.put("name", "DataProductContains");
    map.put("entityTypes", List.of("dataset"));
    if (extensible) {
      map.put("extensible", true);
    }
    if (requiresAspects != null) {
      map.put("requiresAspects", requiresAspects);
    }
    return map;
  }
}

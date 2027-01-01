package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Pair;
import com.linkedin.datahub.upgrade.system.retired.RelationshipFields.Classification;
import com.linkedin.datahub.upgrade.system.retired.RelationshipFields.Shape;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class RelationshipFieldsTest {

  private static final RelationshipFields FIELDS = GraphEdgeReferenceLookupTest.FIELDS;

  @Test
  public void testAListOrOptionalFieldIsRemoved() {
    Classification owners = FIELDS.classify("dataset", "OwnedBy", false);
    assertEquals(owners.level(), Level.WARN);
    assertEquals(owners.field(), "ownership.owners.owner");
    assertEquals(owners.fields().get(0).shape(), Shape.LIST);
    assertEquals(owners.fields().get(0).path(), "/owners/*/owner");
    assertEquals(owners.fields().get(0).removal(false), Removal.EDIT);

    Classification instanceOf = FIELDS.classify("dataProcessInstance", "InstanceOf", false);
    assertEquals(instanceOf.level(), Level.WARN);
    assertEquals(instanceOf.fields().get(0).shape(), Shape.OPTIONAL);
  }

  @Test
  public void testARequiredFieldOrKeyStopsUnlessTheTombstoneCascades() {
    Classification container = FIELDS.classify("chart", "IsPartOf", false);
    assertEquals(container.level(), Level.STOP);
    assertEquals(container.fields().get(0).shape(), Shape.REQUIRED);
    assertTrue(container.stopReason().contains("container.container"));
    Classification cascadingContainer = FIELDS.classify("chart", "IsPartOf", true);
    assertEquals(cascadingContainer.level(), Level.WARN);
    assertEquals(cascadingContainer.fields().get(0).removal(true), Removal.DELETE_ASPECT);

    Classification keyed = FIELDS.classify("mlFeatureTable", "SourcePlatform", false);
    assertEquals(keyed.level(), Level.STOP);
    assertEquals(keyed.fields().get(0).shape(), Shape.KEY);
    assertTrue(keyed.stopReason().contains("key aspect"));
    assertEquals(FIELDS.classify("mlFeatureTable", "SourcePlatform", true).level(), Level.WARN);
    assertEquals(keyed.fields().get(0).removal(true), Removal.DELETE_ENTITY);
  }

  @Test
  public void testTheStrictestFieldWins() {
    // A data job's flow is in its key, and its container in a required field.
    Classification inFlow = FIELDS.classify("dataJob", "IsPartOf", false);
    assertEquals(inFlow.fields().size(), 2);
    assertEquals(inFlow.level(), Level.STOP);
    assertNull(inFlow.field());
    assertEquals(FIELDS.classify("dataJob", "IsPartOf", true).level(), Level.WARN);
    // Where empty means "all", even cascade doesn't let the cleanup through.
    Classification parent = FIELDS.classify("glossaryTerm", "IsPartOf", true);
    assertEquals(parent.level(), Level.STOP);
    assertEquals(parent.fields().get(0).removal(true), Removal.LEAVE);
    assertTrue(parent.stopReason().contains("catalog rule"));
  }

  @Test
  public void testAPairNoKnownFieldMakesStops() {
    assertEquals(FIELDS.classify("chart", "NoSuchRelationship", true).level(), Level.STOP);
    Classification unknownType = FIELDS.classify("noSuchType", "OwnedBy", true);
    assertEquals(unknownType.level(), Level.STOP);
    assertTrue(unknownType.fields().isEmpty());
    assertNotNull(unknownType.stopReason());
  }

  @Test
  public void testWarnPairsAreTheRemovedOnesBySourceType() {
    Map<Pair, Long> counts =
        Map.of(
            new Pair("dataset", "OwnedBy"), 2L,
            new Pair("chart", "OwnedBy"), 1L,
            new Pair("chart", "IsPartOf"), 1L,
            new Pair("chart", "NoSuchRelationship"), 1L);

    assertEquals(
        FIELDS.warnPairs(counts, false),
        Map.of("dataset", Set.of("OwnedBy"), "chart", Set.of("OwnedBy")));
    assertEquals(
        FIELDS.warnPairs(counts, true),
        Map.of("dataset", Set.of("OwnedBy"), "chart", Set.of("IsPartOf", "OwnedBy")));
  }

  @Test
  public void testAspectsAndFieldsOfASourceType() {
    assertEquals(FIELDS.aspects("dataJob", Set.of("IsPartOf")), Set.of("container", "dataJobKey"));
    assertTrue(FIELDS.aspects("dataJob", Set.of("NoSuchRelationship")).isEmpty());
    List<RelationshipFields.Field> ownership = FIELDS.fieldsOfAspect("dataset", "ownership");
    assertTrue(ownership.stream().anyMatch(field -> field.name().equals("ownership.owners.owner")));
    assertTrue(FIELDS.fieldsOfAspect("dataset", "noSuchAspect").isEmpty());
  }
}

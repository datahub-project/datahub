package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.testng.annotations.Test;

public class RetiredTombstoneTest {

  @Test
  public void testEntityTypeTombstoneHasNoNames() {
    RetiredTombstone tombstone = RetiredTombstone.ofEntityType("constraint", false);

    assertFalse(tombstone.isAspect());
    assertEquals(tombstone.key(), "constraint");
    assertTrue(tombstone.searchFields().isEmpty());
    assertTrue(tombstone.relationships().isEmpty());
  }

  @Test
  public void testAspectTombstoneKeepsACopyOfItsNames() {
    List<String> searchFields = new ArrayList<>(List.of("oldField", "hasOldField"));
    List<String> relationships = new ArrayList<>(List.of("OldRelationship"));

    RetiredTombstone tombstone =
        RetiredTombstone.ofAspect("dataset", "oldAspect", searchFields, relationships);
    searchFields.add("added later");
    relationships.clear();

    assertTrue(tombstone.isAspect());
    assertEquals(tombstone.key(), "dataset.oldAspect");
    assertEquals(tombstone.searchFields(), List.of("oldField", "hasOldField"));
    assertEquals(tombstone.relationships(), List.of("OldRelationship"));
  }

  @Test
  public void testEntityTypeTombstoneCantListNames() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new RetiredTombstone(
                "constraint", null, false, List.of("oldField"), List.of(), List.of()));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new RetiredTombstone(
                "constraint", null, false, List.of(), List.of("OldRelationship"), List.of()));
  }

  @Test
  public void testOnlyAnEntityTypeCanCascade() {
    assertTrue(RetiredTombstone.ofEntityType("oldThing", true).cascade());
    assertFalse(RetiredTombstone.ofEntityType("oldThing", false).cascade());
    assertFalse(RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of()).cascade());
    assertThrows(
        IllegalArgumentException.class,
        () -> new RetiredTombstone("dataset", "oldAspect", true, List.of(), List.of(), List.of()));
  }
}

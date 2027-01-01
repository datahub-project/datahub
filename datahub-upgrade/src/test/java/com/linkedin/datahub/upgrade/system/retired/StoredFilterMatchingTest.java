package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.criterion;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.negated;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.orFilter;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class StoredFilterMatchingTest {

  private static final StoredFilterMatching.Target OLD_THING =
      new StoredFilterMatching.Target(RetiredTombstone.ofEntityType("oldThing", false), Set.of());
  private static final StoredFilterMatching.Target OLD_FIELD =
      new StoredFilterMatching.Target(
          RetiredTombstone.ofAspect(
              "dataset", "oldAspect", List.of("oldField", "hasOldField"), List.of()),
          Set.of("oldField", "hasOldField"));

  @DataProvider
  public Object[][] criteriaThatNameTheType() {
    return new Object[][] {
      {criterion("_entityType", "dataset", "oldThing"), "_entityType EQUAL oldThing"},
      {criterion("entityType", "OLD_THING"), "entityType EQUAL OLD_THING"},
      {criterion("_index", "oldthing"), "_index EQUAL oldthing"},
      {criterion("_entityType.keyword", "oldThing"), "_entityType.keyword EQUAL oldThing"},
      {
        criterion("_entityType␞typeNames", "OLD_THING␞Table"),
        "_entityType␞typeNames EQUAL OLD_THING␞Table"
      },
      {negated(criterion("_entityType", "oldThing")), "_entityType NOT EQUAL oldThing"},
      {criterion("container", "urn:li:oldThing:a"), "container EQUAL urn:li:oldThing:a"},
      {
        criterion("fieldPaths", "urn:li:schemaField:(urn:li:oldThing:a,col)"),
        "fieldPaths EQUAL urn:li:schemaField:(urn:li:oldThing:a,col)"
      },
      {
        criterion("entityTypes", "urn:li:entityType:datahub.oldThing"),
        "entityTypes EQUAL urn:li:entityType:datahub.oldThing"
      },
    };
  }

  @Test(dataProvider = "criteriaThatNameTheType")
  public void testFindsACriterionThatNamesTheType(Criterion criterion, String expected) {
    List<String> places = new ArrayList<>();

    StoredFilterMatching.addFilterPlaces(
        places, "aspect.filter", orFilter(criterion("platform", "x"), criterion), OLD_THING);

    assertEquals(places, List.of("aspect.filter.or[1].and[0]: " + expected));
  }

  @Test
  public void testIgnoresCriteriaThatDoNotNameTheType() {
    List<String> places = new ArrayList<>();

    StoredFilterMatching.addFilterPlaces(
        places,
        "aspect.filter",
        orFilter(
            criterion("_entityType", "dataset"),
            // The name is a type only on an entity-type field.
            criterion("tags", "oldThing"),
            // Another type whose name starts with the retired one.
            criterion("container", "urn:li:oldThingV2:a"),
            criterion("entityTypes", "urn:li:entityType:datahub.oldThingV2"),
            // An entity type tombstone looks for the type, not for fields.
            criterion("oldField", "x")),
        OLD_THING);

    assertTrue(places.isEmpty(), places.toString());
  }

  @Test
  public void testReadsTheOlderFlatCriteriaList() {
    List<String> places = new ArrayList<>();
    Filter filter =
        new Filter().setCriteria(new CriterionArray(List.of(criterion("_entityType", "oldThing"))));

    StoredFilterMatching.addFilterPlaces(places, "aspect.filter", filter, OLD_THING);

    assertEquals(places, List.of("aspect.filter.criteria[0]: _entityType EQUAL oldThing"));
  }

  @Test
  public void testTypeListsMatchByNameInAnySpellingOrByUrn() {
    assertEquals(
        StoredFilterMatching.namesOf(
            List.of("dataset", "OLD_THING", "urn:li:entityType:datahub.oldThing"), OLD_THING),
        List.of("OLD_THING", "urn:li:entityType:datahub.oldThing"));
    assertTrue(StoredFilterMatching.namesOf(List.of("oldThingV2"), OLD_THING).isEmpty());
  }

  @Test
  public void testFindsACriterionOnASearchFieldOfTheRetiredAspect() {
    List<String> places = new ArrayList<>();

    StoredFilterMatching.addFilterPlaces(
        places,
        "aspect.filter",
        orFilter(
            criterion("platform", "oldField"),
            criterion("oldField", "a", "b"),
            criterion("oldField.keyword", "c"),
            negated(
                new Criterion()
                    .setField("hasOldField")
                    .setCondition(Condition.EXISTS)
                    .setValues(new StringArray())),
            // Field names match exactly, as the search index does.
            criterion("OldField", "d"),
            criterion("oldFieldV2", "e")),
        OLD_FIELD);

    assertEquals(
        places,
        List.of(
            "aspect.filter.or[1].and[0]: oldField EQUAL a,b",
            "aspect.filter.or[2].and[0]: oldField.keyword EQUAL c",
            "aspect.filter.or[3].and[0]: hasOldField NOT EXISTS"));
  }

  @Test
  public void testAnAspectTargetNamesNoType() {
    List<String> places = new ArrayList<>();

    StoredFilterMatching.addFilterPlaces(
        places,
        "aspect.filter",
        orFilter(criterion("_entityType", "dataset"), criterion("container", "urn:li:dataset:a")),
        OLD_FIELD);

    assertTrue(places.isEmpty(), places.toString());
    assertTrue(StoredFilterMatching.namesOf(List.of("dataset"), OLD_FIELD).isEmpty());
  }

  @Test
  public void testWithoutSearchFieldsKeepsOnlyTheType() {
    assertEquals(OLD_THING.withoutSearchFields(), OLD_THING);
    assertTrue(OLD_FIELD.isSearchField("oldField.keyword"));
    assertFalse(OLD_FIELD.withoutSearchFields().isSearchField("oldField"));
  }

  @Test
  public void testAnEntityTypeTombstoneHasNoSearchFields() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new StoredFilterMatching.Target(
                RetiredTombstone.ofEntityType("oldThing", false), Set.of("oldField")));
  }
}

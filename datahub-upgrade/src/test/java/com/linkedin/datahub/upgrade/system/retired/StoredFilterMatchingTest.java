package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.criterion;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.negated;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.orFilter;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import java.util.ArrayList;
import java.util.List;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class StoredFilterMatchingTest {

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
        places, "aspect.filter", orFilter(criterion("platform", "x"), criterion), "oldThing");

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
            criterion("entityTypes", "urn:li:entityType:datahub.oldThingV2")),
        "oldThing");

    assertTrue(places.isEmpty(), places.toString());
  }

  @Test
  public void testReadsTheOlderFlatCriteriaList() {
    List<String> places = new ArrayList<>();
    Filter filter =
        new Filter().setCriteria(new CriterionArray(List.of(criterion("_entityType", "oldThing"))));

    StoredFilterMatching.addFilterPlaces(places, "aspect.filter", filter, "oldThing");

    assertEquals(places, List.of("aspect.filter.criteria[0]: _entityType EQUAL oldThing"));
  }

  @Test
  public void testTypeListsMatchByNameInAnySpellingOrByUrn() {
    assertEquals(
        StoredFilterMatching.namesOf(
            List.of("dataset", "OLD_THING", "urn:li:entityType:datahub.oldThing"), "oldThing"),
        List.of("OLD_THING", "urn:li:entityType:datahub.oldThing"));
    assertTrue(StoredFilterMatching.namesOf(List.of("oldThingV2"), "oldThing").isEmpty());
  }
}

package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.common.Ownership;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.datahub.upgrade.system.retired.DeprecationReplacementPlaceTest.SearchPages;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import java.util.List;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class OwnerTypesPlaceTest {

  private static final String ASPECT = "ownership";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String CHART = "urn:li:chart:(looker,b)";
  private static final String TECHNICAL = "urn:li:ownershipType:__system__technical_owner";
  private static final String CUSTOM = "urn:li:ownershipType:data.custodian";

  private StoredRows rows;
  private SearchService searchService;
  private OwnerTypesPlace place;

  @BeforeMethod
  public void setup() {
    rows = new StoredRows();
    searchService = mock(SearchService.class);
    place = new OwnerTypesPlace(searchService, rows.aspectDao);
    // Search as it behaves with view authorization off: ingestion sources, which have ownership,
    // only on their own.
    when(searchService.scrollAcrossEntities(
            any(), anyList(), eq("*"), any(Filter.class), isNull(), isNull(), isNull(), anyInt()))
        .thenAnswer(
            invocation -> {
              List<String> entityNames = invocation.getArgument(1);
              if (!entityNames.contains(Constants.INGESTION_SOURCE_ENTITY_NAME)) {
                return SearchPages.page(DATASET, CHART);
              }
              if (entityNames.size() > 1) {
                throw new RuntimeException(
                    "Can't apply access control filters by ingestion source entity type with"
                        + " another entity types: "
                        + entityNames);
              }
              return SearchPages.page();
            });
    rows.put(CUSTOM, "ownershipTypeInfo", "{\"name\":\"Custodian\"}");
    // The last owner went, so no write rebuilt the map from the owners.
    rows.put(
        DATASET,
        ASPECT,
        "{\"owners\":[],\"ownerTypes\":{\""
            + TECHNICAL
            + "\":[\"urn:li:oldThing:x\"],\""
            + CUSTOM
            + "\":[\"urn:li:oldThing:y\",\"urn:li:corpuser:kept\"]}}");
    rows.put(
        CHART,
        ASPECT,
        "{\"owners\":[],\"ownerTypes\":{\"" + TECHNICAL + "\":[\"urn:li:corpuser:kept\"]}}");
  }

  @Test
  public void testOwnershipTypesAreTheSystemOnesAndTheStoredOnes() {
    Set<String> types = place.ownershipTypes(StoredRows.run());

    assertTrue(types.contains(TECHNICAL));
    assertTrue(types.contains("urn:li:ownershipType:__system__none"));
    assertTrue(types.contains("urn:li:ownershipType:__system__business_owner"));
    assertTrue(types.contains(CUSTOM));
  }

  @Test
  public void testSearchesEachOwnershipTypesFieldForTheTypesUrnPrefix() {
    Filter filter = OwnerTypesPlace.anyOwnerOfType(List.of(TECHNICAL, CUSTOM), "urn:li:oldThing:");

    List<Criterion> criteria =
        filter.getOr().stream().map(ConjunctiveCriterion::getAnd).map(and -> and.get(0)).toList();
    assertEquals(
        criteria.stream().map(Criterion::getField).toList(),
        List.of("ownerTypes." + TECHNICAL, "ownerTypes.urn:li:ownershipType:data%2Ecustodian"));
    criteria.forEach(
        criterion -> {
          assertEquals(criterion.getCondition(), Condition.START_WITH);
          assertEquals(criterion.getValues(), List.of("urn:li:oldThing:"));
        });
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testLookupCountsTheEntitiesWhoseMapHoldsTheType() {
    RetiredReferenceFindings findings =
        new PlaceReferenceLookup(place, "ownership's owners by ownership type")
            .find(StoredRows.run());

    assertEquals(findings.found(), 1);
    assertEquals(findings.samples(), List.of(new Sample(DATASET, "ownership.ownerTypes")));
    ArgumentCaptor<List<String>> entities = ArgumentCaptor.forClass(List.class);
    ArgumentCaptor<Filter> filters = ArgumentCaptor.forClass(Filter.class);
    verify(searchService, times(2))
        .scrollAcrossEntities(
            any(),
            entities.capture(),
            eq("*"),
            filters.capture(),
            isNull(),
            isNull(),
            isNull(),
            anyInt());
    assertTrue(entities.getAllValues().get(0).containsAll(List.of("chart", "dataset")));
    assertEquals(entities.getAllValues().get(1), List.of(Constants.INGESTION_SOURCE_ENTITY_NAME));
    // The search looks up the stored custom type's field too, for the type's urns.
    List<Criterion> criteria =
        filters.getAllValues().get(0).getOr().stream()
            .map(ConjunctiveCriterion::getAnd)
            .map(and -> and.get(0))
            .toList();
    assertTrue(
        criteria.stream()
            .map(Criterion::getField)
            .toList()
            .containsAll(
                List.of(
                    "ownerTypes." + TECHNICAL,
                    "ownerTypes.urn:li:ownershipType:data%2Ecustodian")));
    criteria.forEach(criterion -> assertEquals(criterion.getValues(), List.of("urn:li:oldThing:")));
  }

  @Test
  public void testRemovesTheUrnsAndEachOwnershipTypeItEmpties() {
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());

    assertEquals(writer.writes, List.of(DATASET + " " + ASPECT));
    DataMap ownerTypes =
        (DataMap)
            RecordUtils.toRecordTemplate(Ownership.class, rows.get(DATASET, ASPECT))
                .data()
                .get("ownerTypes");
    assertEquals(ownerTypes.keySet(), Set.of(CUSTOM));
    assertEquals(ownerTypes.get(CUSTOM), new DataList(List.of("urn:li:corpuser:kept")));
  }
}

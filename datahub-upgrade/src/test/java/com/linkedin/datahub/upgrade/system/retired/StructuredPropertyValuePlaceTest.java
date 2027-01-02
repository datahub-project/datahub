package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.DeprecationReplacementPlaceTest.SearchPages;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class StructuredPropertyValuePlaceTest {

  private static final String ASPECT = "structuredProperties";
  private static final String DEFINITION = "propertyDefinition";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String STEWARD = "urn:li:structuredProperty:io.acryl.steward";
  private static final String ANY_URN = "urn:li:structuredProperty:io.acryl.anyUrn";
  private static final String USER_ONLY = "urn:li:structuredProperty:io.acryl.userOnly";
  private static final String NOTE = "urn:li:structuredProperty:io.acryl.note";

  private StoredRows rows;
  private SearchService searchService;
  private StructuredPropertyValuePlace place;
  private final Map<String, List<String>> searches = new LinkedHashMap<>();
  private final List<List<String>> prefixes = new ArrayList<>();

  @BeforeMethod
  public void setup() {
    searches.clear();
    prefixes.clear();
    rows = new StoredRows();
    searchService = mock(SearchService.class);
    place = new StructuredPropertyValuePlace(searchService, rows.aspectDao);
    when(searchService.scrollAcrossEntities(
            any(), anyList(), eq("*"), any(Filter.class), isNull(), isNull(), isNull(), anyInt()))
        .thenAnswer(
            invocation -> {
              Criterion criterion =
                  ((Filter) invocation.getArgument(3)).getOr().get(0).getAnd().get(0);
              searches.put(criterion.getField(), invocation.getArgument(1));
              prefixes.add(criterion.getValues());
              return criterion.getField().equals("structuredProperties.io_acryl_steward")
                  ? SearchPages.page(DATASET)
                  : SearchPages.page();
            });
    definition(
        STEWARD,
        "urn",
        "[\"urn:li:entityType:datahub.dataset\"]",
        "{\"allowedTypes\":[\"urn:li:entityType:datahub.oldThing\","
            + "\"urn:li:entityType:datahub.corpuser\"]}");
    definition(
        ANY_URN,
        "urn",
        "[\"urn:li:entityType:datahub.chart\",\"urn:li:entityType:datahub.dataset\"]",
        null);
    definition(
        USER_ONLY,
        "urn",
        "[\"urn:li:entityType:datahub.dataset\"]",
        "{\"allowedTypes\":[\"urn:li:entityType:datahub.corpuser\"]}");
    definition(NOTE, "string", "[\"urn:li:entityType:datahub.dataset\"]", null);
    rows.put(
        DATASET,
        ASPECT,
        "{\"properties\":["
            + assignment(STEWARD, "urn:li:oldThing:x")
            + ","
            + assignment(ANY_URN, "urn:li:oldThing:y", "urn:li:corpuser:kept")
            + ","
            // A string that reads like a urn of the type is the property's text, not a reference.
            + assignment(NOTE, "urn:li:oldThing:z")
            + "]}");
  }

  @Test
  public void testSearchesEachRemovedPropertysFieldOverItsEntityTypes() {
    RetiredReferenceFindings findings =
        new PlaceReferenceLookup(place, "values of urn-typed structured properties")
            .find(StoredRows.run());

    assertEquals(
        searches,
        Map.of(
            "structuredProperties.io_acryl_steward", List.of("dataset"),
            "structuredProperties.io_acryl_anyUrn", List.of("chart", "dataset"),
            // Its allowedTypes no longer names the type, but a value of it may still hold one.
            "structuredProperties.io_acryl_userOnly", List.of("dataset")));
    // A value that only nests the type, such as a schema field of it, is a candidate too.
    assertEquals(
        prefixes.get(0), List.of("urn:li:oldThing:", "urn:li:schemaField:(urn:li:oldThing:"));
    assertEquals(findings.found(), 1);
    assertEquals(
        findings.samples().get(0).field(),
        "structuredProperties." + STEWARD + ", structuredProperties." + ANY_URN);
  }

  @Test
  public void testRemovesTheValueAndAnAssignmentLeftWithout() {
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());

    assertEquals(writer.writes, List.of(DATASET + " " + ASPECT));
    List<String> assignments = new ArrayList<>();
    for (StructuredPropertyValueAssignment assignment :
        RecordUtils.toRecordTemplate(StructuredProperties.class, rows.get(DATASET, ASPECT))
            .getProperties()) {
      assignments.add(
          assignment.getPropertyUrn()
              + "="
              + assignment.getValues().stream().map(PrimitivePropertyValue::getString).toList());
    }
    assertEquals(
        assignments, List.of(ANY_URN + "=[urn:li:corpuser:kept]", NOTE + "=[urn:li:oldThing:z]"));
  }

  @Test
  public void testAValueLeftWhileTheTypeLeftAllowedTypesIsRemovedInTheNextRun() {
    StoredRows.FakeWriter writes = rows.writer();
    AtomicBoolean valuesFail = new AtomicBoolean(true);
    RetiredReferenceRemover writer =
        TestRemovers.of(
            (opContext, urn, aspectName, edit) ->
                valuesFail.get() && aspectName.equals(ASPECT)
                    ? new RetiredReferenceRemover.Result(
                        RetiredReferenceRemover.Outcome.GAVE_UP, 0, null)
                    : writes.remove(opContext, urn, aspectName, edit));
    List<RetiredReferencePlace> places =
        List.of(place, new StructuredPropertyTypeListPlace(rows.aspectDao));
    RetiredTombstoneRun first = StoredRows.run();

    handler(places, writer).handle(first);

    assertEquals(
        first.getReport().get("structuredPropertyValues.pending.0"), DATASET + " " + ASPECT);
    assertEquals(
        RecordUtils.toRecordTemplate(
                StructuredPropertyDefinition.class, rows.get(STEWARD, DEFINITION))
            .getTypeQualifier()
            .get("allowedTypes"),
        List.of("urn:li:entityType:datahub.corpuser"));

    valuesFail.set(false);
    RetiredTombstoneRun second = StoredRows.run(first.getReport());
    handler(places, writer).handle(second);

    assertEquals(second.getReport().get("count.structuredPropertyValues.deleted"), "1");
    assertFalse(second.hasPending());
    assertFalse(rows.get(DATASET, ASPECT).contains("urn:li:oldThing:x"));
  }

  @Test
  public void testLeavesACandidateWithAValueThatNestsAUrnOfTheType() {
    rows.put(
        DATASET,
        ASPECT,
        "{\"properties\":["
            + assignment(STEWARD, "urn:li:oldThing:x")
            + ","
            + assignment(ANY_URN, "urn:li:schemaField:(urn:li:oldThing:y,col)")
            + "]}");

    List<Referrer> referrers =
        place.resolve(StoredRows.run(), List.of(new AspectRef(UrnUtils.getUrn(DATASET), ASPECT)));

    assertEquals(referrers.size(), 1);
    assertEquals(referrers.get(0).removal(), Removal.LEAVE);
    assertEquals(referrers.get(0).fields(), List.of("structuredProperties." + ANY_URN));
    assertEquals(referrers.get(0).reason(), RetiredUrnStrip.NESTED_REASON);
  }

  @Test
  public void testLeavesACandidateWhoseDefinitionCantBeRead() {
    rows.put(STEWARD, DEFINITION, "not json");

    List<Referrer> referrers =
        place.resolve(StoredRows.run(), List.of(new AspectRef(UrnUtils.getUrn(DATASET), ASPECT)));

    assertEquals(referrers.size(), 1);
    assertEquals(referrers.get(0).removal(), Removal.LEAVE);
    assertTrue(referrers.get(0).reason().startsWith("couldn't read the definition of " + STEWARD));
    expectThrows(
        IllegalStateException.class,
        () -> place.forEachCandidatePage(StoredRows.run(), page -> {}));
  }

  private static RemoveRetiredReferencesHandler handler(
      List<RetiredReferencePlace> places, RetiredReferenceRemover writer) {
    RolloutFinishedCheck rollout = mock(RolloutFinishedCheck.class);
    when(rollout.recheck(any())).thenReturn(Optional.empty());
    return RemoveRetiredReferencesHandler.builder()
        .places(places)
        .writer(writer)
        .entityService(mock(EntityService.class))
        .entityDeleter(mock(RetiredRecordDeleter.class))
        .rolloutFinishedCheck(rollout)
        .writeDelayMs(0)
        .writerPool(new RetiredWriterPool(1, ms -> {}, () -> 0L))
        .build();
  }

  private void definition(String urn, String valueType, String entityTypes, String typeQualifier) {
    rows.put(
        urn,
        DEFINITION,
        "{\"qualifiedName\":\""
            + urn.substring("urn:li:structuredProperty:".length())
            + "\",\"valueType\":\"urn:li:dataType:datahub."
            + valueType
            + "\",\"entityTypes\":"
            + entityTypes
            + (typeQualifier == null ? "" : ",\"typeQualifier\":" + typeQualifier)
            + "}");
  }

  private static String assignment(String property, String... values) {
    List<String> json = new ArrayList<>();
    for (String value : values) {
      json.add("{\"string\":\"" + value + "\"}");
    }
    return "{\"propertyUrn\":\"" + property + "\",\"values\":[" + String.join(",", json) + "]}";
  }
}

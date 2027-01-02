package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.DATASET_TYPE;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.OLD_THING_TYPE;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.listAt;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.Rows;
import com.linkedin.metadata.entity.EntityService;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The entity-type list places with the lookups check and the handler that removes references, as
 * the cleanup runs them, with a writer that edits the stored rows.
 */
public class TypeListPlacesRemovalTest {

  private static final String PROPERTY = "urn:li:structuredProperty:p";
  private static final String STAGE = "urn:li:lifecycleStageType:draft";
  private static final String TEMPLATE = "urn:li:searchTemplate:t";

  private Rows rows;
  private List<TypeListPlace<?>> places;

  @BeforeMethod
  public void setup() {
    rows = new Rows();
    places =
        List.of(
            new StructuredPropertyTypeListPlace(rows.aspectDao),
            new LifecycleStageTypeListPlace(rows.aspectDao),
            new SearchTemplateTypeListPlace(rows.aspectDao));
  }

  @Test
  public void testTheCheckPassesAndTheTypeGoesFromEveryDefinition() {
    rows.put(
            PROPERTY,
            "propertyDefinition",
            "{\"qualifiedName\":\"p\",\"valueType\":\"urn:li:dataType:datahub.urn\","
                + "\"entityTypes\":[\""
                + DATASET_TYPE
                + "\",\""
                + OLD_THING_TYPE
                + "\"],\"typeQualifier\":{\"allowedTypes\":[\""
                + OLD_THING_TYPE
                + "\",\"urn:li:entityType:datahub.chart\"]}}")
        .put(STAGE, "lifecycleStageTypeInfo", "{\"name\":\"Draft\",\"entityTypes\":[\"oldThing\"]}")
        .put(TEMPLATE, "searchTemplateProperties", "{\"entityTypeBoosts\":[]}");
    RetiredTombstoneRun run = run();

    assertEquals(check().skipReason(run), Optional.empty());
    assertEquals(run.getReport().get("count.structuredPropertyTypes.found"), "1");
    handler().handle(run);

    String definition = rows.get(PROPERTY, "propertyDefinition");
    assertEquals(listAt(definition, "entityTypes"), List.of(DATASET_TYPE));
    assertEquals(
        listAt(definition, "typeQualifier", "allowedTypes"),
        List.of("urn:li:entityType:datahub.chart"));
    assertEquals(
        listAt(rows.get(STAGE, "lifecycleStageTypeInfo"), "entityTypes"), List.<Object>of());
    for (String store : List.of("structuredPropertyTypes", "lifecycleStageTypes")) {
      assertEquals(run.getReport().get("count." + store + ".deleted"), "1", store);
    }
    assertEquals(run.getReport().get("count.searchTemplateTypes.deleted"), "0");
    assertFalse(run.hasPending());

    // The next run finds nothing left.
    RetiredTombstoneRun next = run();
    assertEquals(check().skipReason(next), Optional.empty());
    assertEquals(next.getReport().get("count.lifecycleStageTypes.found"), "0");
  }

  @Test
  public void testWhatAPlaceLeavesIsReportedWithoutStoppingTheTombstone() {
    rows.put(PROPERTY, "propertyDefinition", onlyAllowedType(OLD_THING_TYPE))
        .put(
            TEMPLATE,
            "searchTemplateProperties",
            "{\"routes\":[{\"queryRegex\":\".*\",\"template\":\"urn:li:searchTemplate:x\","
                + "\"match\":{\"entityTypes\":[\"oldThing\"]}}]}");
    String propertyBefore = rows.get(PROPERTY, "propertyDefinition");
    RetiredTombstoneRun run = run();

    assertEquals(check().skipReason(run), Optional.empty());
    assertEquals(run.getReport().get("count.structuredPropertyTypesKept.found"), "1");
    assertEquals(run.getReport().get("structuredPropertyTypesKept.level"), "SUPPORT");
    assertEquals(run.getReport().get("count.searchTemplateTypesKept.found"), "1");

    // The handler leaves both as they are, and doesn't keep them as pending.
    handler().handle(run);
    assertEquals(rows.get(PROPERTY, "propertyDefinition"), propertyBefore);
    assertEquals(run.getReport().get("count.structuredPropertyTypes.skipped"), "1");
    assertEquals(run.getReport().get("count.searchTemplateTypes.skipped"), "1");
    assertFalse(run.hasPending());
  }

  private RetiredReferenceLookupsCheck check() {
    Set<String> ids = places.stream().map(TypeListPlace::id).collect(Collectors.toSet());
    return new RetiredReferenceLookupsCheck(
        "referenceLookups",
        places.stream().<RetiredReferenceLookup>map(TypeListReferenceLookup::new).toList(),
        ids);
  }

  private RemoveRetiredReferencesHandler handler() {
    RolloutFinishedCheck rollout = mock(RolloutFinishedCheck.class);
    when(rollout.recheck(any())).thenReturn(Optional.empty());
    return RemoveRetiredReferencesHandler.builder()
        .places(List.copyOf(places))
        .writer(rows.writer())
        .entityService(mock(EntityService.class))
        .entityDeleter(mock(RetiredRecordDeleter.class))
        .rolloutFinishedCheck(rollout)
        .writeDelayMs(0)
        .writerPool(new RetiredWriterPool(1, ms -> {}, () -> 0L))
        .build();
  }

  /** A property whose only allowed type is {@code allowedType}, which the place leaves. */
  private static String onlyAllowedType(String allowedType) {
    return "{\"qualifiedName\":\"p\",\"valueType\":\"urn:li:dataType:datahub.urn\","
        + "\"entityTypes\":[\""
        + DATASET_TYPE
        + "\"],\"typeQualifier\":{\"allowedTypes\":[\""
        + allowedType
        + "\"]}}";
  }
}

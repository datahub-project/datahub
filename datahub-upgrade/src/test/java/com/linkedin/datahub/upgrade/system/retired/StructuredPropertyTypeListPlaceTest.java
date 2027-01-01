package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.DATASET_TYPE;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.OLD_THING_TYPE;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.listAt;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.ref;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.util.RecordUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.Rows;
import com.linkedin.structured.StructuredPropertyDefinition;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class StructuredPropertyTypeListPlaceTest {

  private static final String PROPERTY = "urn:li:structuredProperty:p";
  private static final String DEFINITION = "propertyDefinition";

  private Rows rows;
  private StructuredPropertyTypeListPlace place;

  @BeforeMethod
  public void setup() {
    rows = new Rows();
    place = new StructuredPropertyTypeListPlace(rows.aspectDao);
  }

  @Test
  public void testRemovesTheTypeFromEntityTypesAndAllowedTypes() {
    rows.put(
        PROPERTY,
        DEFINITION,
        definition(
            "[\"" + DATASET_TYPE + "\",\"" + OLD_THING_TYPE + "\"]",
            "{\"allowedTypes\":[\"" + OLD_THING_TYPE + "\",\"urn:li:entityType:datahub.chart\"]}",
            null));

    Referrer referrer = resolveOne();

    assertEquals(referrer.removal(), Removal.EDIT);
    assertEquals(
        referrer.fields(),
        List.of("propertyDefinition.entityTypes", "propertyDefinition.typeQualifier.allowedTypes"));
    StructuredPropertyDefinition stored = stored();
    assertTrue(place.edit(run(), referrer).apply(stored));
    String edited = RecordUtils.toJsonString(stored);
    assertEquals(listAt(edited, "entityTypes"), List.of(DATASET_TYPE));
    assertEquals(
        listAt(edited, "typeQualifier", "allowedTypes"),
        List.of("urn:li:entityType:datahub.chart"));
  }

  @Test
  public void testAnOnlyEntityTypeLeavesAnEmptyList() {
    rows.put(
        PROPERTY,
        DEFINITION,
        definition(
            "[\"" + OLD_THING_TYPE + "\"]",
            "{\"allowedTypes\":[\"" + OLD_THING_TYPE + "\",\"urn:li:entityType:datahub.chart\"]}",
            null));

    Referrer referrer = resolveOne();
    StructuredPropertyDefinition stored = stored();
    assertTrue(place.edit(run(), referrer).apply(stored));

    String edited = RecordUtils.toJsonString(stored);
    assertEquals(listAt(edited, "entityTypes"), List.of());
    assertEquals(
        listAt(edited, "typeQualifier", "allowedTypes"),
        List.of("urn:li:entityType:datahub.chart"));
    // A second pass finds nothing left.
    assertFalse(place.edit(run(), referrer).apply(stored));
  }

  @Test
  public void testAnOnlyAllowedTypeLeavesTheDefinition() {
    // An empty allowedTypes accepts urns of any type, so removing the only one would widen it.
    rows.put(
        PROPERTY,
        DEFINITION,
        definition(
            "[\"" + DATASET_TYPE + "\",\"" + OLD_THING_TYPE + "\"]",
            "{\"allowedTypes\":[\"" + OLD_THING_TYPE + "\"]}",
            null));

    Referrer referrer = resolveOne();

    assertEquals(referrer.removal(), Removal.LEAVE);
    assertEquals(referrer.reason(), StructuredPropertyTypeListPlace.ALLOWED_TYPES_ONLY_REASON);
    StructuredPropertyDefinition stored = stored();
    expectThrows(IllegalStateException.class, () -> place.edit(run(), referrer).apply(stored));
    String unchanged = RecordUtils.toJsonString(stored);
    assertEquals(listAt(unchanged, "entityTypes"), List.of(DATASET_TYPE, OLD_THING_TYPE));
    assertEquals(listAt(unchanged, "typeQualifier", "allowedTypes"), List.of(OLD_THING_TYPE));
  }

  @Test
  public void testAnAllowedValueOfTheTypeLeavesTheDefinition() {
    rows.put(
        PROPERTY,
        DEFINITION,
        definition(
            "[\"" + DATASET_TYPE + "\",\"" + OLD_THING_TYPE + "\"]",
            null,
            "[{\"value\":{\"string\":\"urn:li:oldThing:x\"}},{\"value\":{\"string\":\"a\"}}]"));

    Referrer referrer = resolveOne();

    assertEquals(referrer.removal(), Removal.LEAVE);
    assertEquals(referrer.reason(), StructuredPropertyTypeListPlace.ALLOWED_VALUE_REASON);
    assertTrue(referrer.fields().contains("propertyDefinition.allowedValues"));
    StructuredPropertyDefinition stored = stored();
    expectThrows(IllegalStateException.class, () -> place.edit(run(), referrer).apply(stored));
    assertEquals(
        listAt(RecordUtils.toJsonString(stored), "entityTypes"),
        List.of(DATASET_TYPE, OLD_THING_TYPE));
  }

  @Test
  public void testASoftDeletedDefinitionIsLeft() {
    rows.put(PROPERTY, DEFINITION, definition("[\"" + OLD_THING_TYPE + "\"]", null, null))
        .put(PROPERTY, "status", "{\"removed\":true}");

    Referrer referrer = resolveOne();

    assertEquals(referrer.removal(), Removal.LEAVE);
    assertEquals(referrer.reason(), StructuredPropertyTypeListPlace.SOFT_DELETED_REASON);
  }

  @Test
  public void testADefinitionThatIsNotSoftDeletedIsEdited() {
    rows.put(PROPERTY, DEFINITION, definition("[\"" + OLD_THING_TYPE + "\"]", null, null))
        .put(PROPERTY, "status", "{\"removed\":false}");

    assertEquals(resolveOne().removal(), Removal.EDIT);
  }

  @Test
  public void testADefinitionWithoutTheTypeOrNotStoredIsLeftOut() {
    rows.put(PROPERTY, DEFINITION, definition("[\"" + DATASET_TYPE + "\"]", null, null));

    List<Referrer> referrers =
        place.resolve(
            run(),
            List.of(ref(PROPERTY, DEFINITION), ref("urn:li:structuredProperty:gone", DEFINITION)));

    assertTrue(referrers.isEmpty());
  }

  @Test
  public void testAnUnreadableDefinitionIsLeftWithTheReason() {
    rows.put(PROPERTY, DEFINITION, "not json");

    Referrer referrer = resolveOne();

    assertEquals(referrer.removal(), Removal.LEAVE);
    assertTrue(referrer.reason().startsWith("couldn't read the aspect"));
  }

  @Test
  public void testTheScanPassesOnlyTheDefinitionsThatNameTheType() {
    rows.put(PROPERTY, DEFINITION, definition("[\"" + OLD_THING_TYPE + "\"]", null, null))
        .put(
            "urn:li:structuredProperty:other",
            DEFINITION,
            definition("[\"" + DATASET_TYPE + "\"]", null, null))
        .put("urn:li:structuredProperty:broken", DEFINITION, "not json");

    TypeListPlace.Scan scan = place.scan(run());

    assertEquals(scan.naming(), List.of(ref(PROPERTY, DEFINITION)));
    assertEquals(scan.unreadable(), 1);
  }

  private Referrer resolveOne() {
    List<Referrer> referrers = place.resolve(run(), List.of(ref(PROPERTY, DEFINITION)));
    assertEquals(referrers.size(), 1);
    return referrers.get(0);
  }

  private StructuredPropertyDefinition stored() {
    return RecordUtils.toRecordTemplate(
        StructuredPropertyDefinition.class, rows.get(PROPERTY, DEFINITION));
  }

  private static String definition(String entityTypes, String typeQualifier, String allowedValues) {
    return "{\"qualifiedName\":\"p\",\"valueType\":\"urn:li:dataType:datahub.urn\","
        + "\"entityTypes\":"
        + entityTypes
        + (typeQualifier == null ? "" : ",\"typeQualifier\":" + typeQualifier)
        + (allowedValues == null ? "" : ",\"allowedValues\":" + allowedValues)
        + "}";
  }
}

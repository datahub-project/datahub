package com.linkedin.metadata.timeline.eventgenerator;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.timeline.data.ChangeCategory;
import com.linkedin.metadata.timeline.data.ChangeEvent;
import com.linkedin.metadata.timeline.data.ChangeOperation;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.AttributedPropertyValueArray;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class StructuredPropertyBySourceChangeEventGeneratorTest {

  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleHdfsDataset,PROD)");
  private static final Urn ACTOR = UrnUtils.getUrn("urn:li:corpuser:__datahub_system");
  private static final String RETENTION = "urn:li:structuredProperty:io.acryl.retention";
  private static final String AUTOMATION = "urn:li:dataHubAction:automation";
  private static final String PROPAGATION = "urn:li:dataHubAction:propagation";

  private static AttributedPropertyValue direct(String value) {
    return new AttributedPropertyValue().setValue(PrimitivePropertyValue.create(value));
  }

  private static AttributedPropertyValue from(
      String source, String value, long time, Map<String, String> details) {
    return direct(value)
        .setAttribution(
            new MetadataAttribution()
                .setSource(UrnUtils.getUrn(source))
                .setActor(ACTOR)
                .setTime(time)
                .setSourceDetail(new StringMap(details)));
  }

  private static StructuredProperties retention(String shown, AttributedPropertyValue... items) {
    return new StructuredProperties()
        .setProperties(
            new StructuredPropertyValueAssignmentArray(
                new StructuredPropertyValueAssignment()
                    .setPropertyUrn(UrnUtils.getUrn(RETENTION))
                    .setValues(
                        new PrimitivePropertyValueArray(PrimitivePropertyValue.create(shown)))
                    .setAllAttributedValues(
                        new AttributedPropertyValueArray(Arrays.asList(items)))));
  }

  private static List<ChangeEvent> diff(StructuredProperties before, StructuredProperties after) {
    return new StructuredPropertyBySourceChangeEventGenerator()
        .getChangeEvents(
            DATASET,
            "dataset",
            "structuredProperties",
            new Aspect<>(before, new SystemMetadata()),
            new Aspect<>(after, new SystemMetadata()),
            new AuditStamp().setActor(ACTOR).setTime(1L));
  }

  private static void assertEvent(
      ChangeEvent event, ChangeOperation operation, Map<String, Object> parameters) {
    assertEquals(event.getCategory(), ChangeCategory.STRUCTURED_PROPERTY_BY_SOURCE);
    assertEquals(event.getOperation(), operation);
    assertEquals(event.getModifier(), RETENTION);
    assertEquals(event.getParameters(), parameters);
  }

  private static Map<String, Object> directParameters(String values) {
    return Map.of("propertyUrn", RETENTION, "propertyValues", values, "sourceDetails", "{}");
  }

  private static Map<String, Object> parameters(String source, String values, String details) {
    return Map.of(
        "propertyUrn",
        RETENTION,
        "propertyValues",
        values,
        "sourceDetails",
        details,
        "attributionSource",
        source);
  }

  private static Map<String, Object> modifyParameters(
      String values, String removedValues, String details) {
    Map<String, Object> parameters = new HashMap<>(parameters(AUTOMATION, values, details));
    parameters.put("removedPropertyValues", removedValues);
    return parameters;
  }

  @Test
  public void testValueBehindTheShownOne() {
    StructuredProperties directOnly = retention("30 days", direct("30 days"));
    StructuredProperties withBackup =
        retention(
            "30 days", direct("30 days"), from(AUTOMATION, "90 days", 1, Map.of("rule", "r1")));
    Map<String, Object> expected = parameters(AUTOMATION, "[\"90 days\"]", "{\"rule\":\"r1\"}");

    List<ChangeEvent> added = diff(directOnly, withBackup);
    assertEquals(added.size(), 1);
    assertEvent(added.get(0), ChangeOperation.ADD, expected);

    List<ChangeEvent> removed = diff(withBackup, directOnly);
    assertEquals(removed.size(), 1);
    assertEvent(removed.get(0), ChangeOperation.REMOVE, expected);

    assertTrue(
        new StructuredPropertyChangeEventGenerator()
            .getChangeEvents(
                DATASET,
                "dataset",
                "structuredProperties",
                new Aspect<>(directOnly, new SystemMetadata()),
                new Aspect<>(withBackup, new SystemMetadata()),
                new AuditStamp().setActor(ACTOR).setTime(1L))
            .isEmpty());
  }

  @Test
  public void testRemovingTheShownValueNamesOnlyTheSourceThatLeft() {
    List<ChangeEvent> events =
        diff(
            retention("30 days", direct("30 days"), from(AUTOMATION, "90 days", 1, Map.of())),
            retention("90 days", from(AUTOMATION, "90 days", 1, Map.of())));

    assertEquals(events.size(), 1);
    assertEvent(events.get(0), ChangeOperation.REMOVE, directParameters("[\"30 days\"]"));
  }

  @Test
  public void testEachSourceGetsItsOwnEvent() {
    StructuredProperties aspect =
        retention(
            "a",
            direct("a"),
            from(AUTOMATION, "b", 1, Map.of("rule", "r1")),
            from(AUTOMATION, "c", 2, Map.of("rule", "r2")),
            from(PROPAGATION, "a", 1, Map.of("propagated", "true")));

    for (ChangeOperation operation : List.of(ChangeOperation.ADD, ChangeOperation.REMOVE)) {
      List<ChangeEvent> events =
          operation == ChangeOperation.ADD ? diff(null, aspect) : diff(aspect, null);
      assertEquals(events.size(), 3);
      assertEvent(events.get(0), operation, directParameters("[\"a\"]"));
      assertEvent(
          events.get(1), operation, parameters(AUTOMATION, "[\"b\",\"c\"]", "{\"rule\":\"r2\"}"));
      assertEvent(
          events.get(2),
          operation,
          parameters(PROPAGATION, "[\"a\"]", "{\"propagated\":\"true\"}"));
    }
  }

  @Test
  public void testChangedValueOrSourceDetailsIsAModify() {
    StructuredProperties before = retention("a", from(AUTOMATION, "a", 1, Map.of("rule", "r1")));

    List<ChangeEvent> newValue =
        diff(before, retention("b", from(AUTOMATION, "b", 2, Map.of("rule", "r1"))));
    assertEquals(newValue.size(), 1);
    assertEvent(
        newValue.get(0),
        ChangeOperation.MODIFY,
        modifyParameters("[\"b\"]", "[\"a\"]", "{\"rule\":\"r1\"}"));

    List<ChangeEvent> newDetails =
        diff(before, retention("a", from(AUTOMATION, "a", 2, Map.of("rule", "r2"))));
    assertEquals(newDetails.size(), 1);
    assertEvent(
        newDetails.get(0),
        ChangeOperation.MODIFY,
        modifyParameters("[\"a\"]", "[]", "{\"rule\":\"r2\"}"));
  }

  @Test
  public void testWritingTheSameValuesAgainIsNotAChange() {
    assertTrue(
        diff(
                retention("a", from(AUTOMATION, "a", 1, Map.of("rule", "r1"))),
                retention("a", from(AUTOMATION, "a", 2, Map.of("rule", "r1"))))
            .isEmpty());
  }

  @Test
  public void testStoringAllAttributedValuesForTheFirstTimeIsNotAChange() {
    StructuredProperties before = retention("a", from(AUTOMATION, "a", 1, Map.of()));
    StructuredPropertyValueAssignment entry = before.getProperties().get(0);
    entry.setAttribution(entry.getAllAttributedValues().get(0).getAttribution());
    entry.removeAllAttributedValues();

    assertTrue(diff(before, retention("a", from(AUTOMATION, "a", 1, Map.of()))).isEmpty());
  }
}

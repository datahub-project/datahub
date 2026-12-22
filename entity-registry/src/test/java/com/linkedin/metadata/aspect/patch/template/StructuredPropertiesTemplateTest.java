package com.linkedin.metadata.aspect.patch.template;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.patch.builder.StructuredPropertiesPatchBuilder;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import com.linkedin.metadata.aspect.patch.template.common.StructuredPropertiesTemplate;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.Assert;
import org.testng.annotations.Test;

public class StructuredPropertiesTemplateTest {

  private static final StructuredPropertiesTemplate TEMPLATE = new StructuredPropertiesTemplate();

  /** Builds an attributed StructuredPropertyValueAssignment. */
  private static StructuredPropertyValueAssignment attributedAssignment(
      String propertyUrn, String sourceUrn) {
    return new StructuredPropertyValueAssignment()
        .setPropertyUrn(UrnUtils.getUrn(propertyUrn))
        .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create("testValue")))
        .setAttribution(
            new MetadataAttribution()
                .setSource(UrnUtils.getUrn(sourceUrn))
                .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
                .setTime(0L));
  }

  @Test
  public void testUnattributedRemoveDeletesAllEntriesForProperty() throws Exception {
    // (srcA, propX), (srcB, propX), (srcC, propY)
    StructuredProperties initial = new StructuredProperties();
    initial.setProperties(
        new StructuredPropertyValueAssignmentArray(
            attributedAssignment("urn:li:structuredProperty:propX", "urn:li:dataHubAction:srcA"),
            attributedAssignment("urn:li:structuredProperty:propX", "urn:li:dataHubAction:srcB"),
            attributedAssignment("urn:li:structuredProperty:propY", "urn:li:dataHubAction:srcC")));

    // Plain remove of propX — should delete the entire list at key propX.
    JsonPatch patch =
        Json.createPatch(
            Json.createArrayBuilder()
                .add(
                    Json.createObjectBuilder()
                        .add("op", "remove")
                        .add("path", "/properties/urn:li:structuredProperty:propX"))
                .build());

    StructuredProperties result = TEMPLATE.applyPatch(initial, patch);

    Assert.assertNotNull(result.getProperties());
    List<String> propUrns =
        result.getProperties().stream()
            .map(p -> p.getPropertyUrn().toString())
            .collect(Collectors.toList());
    Assert.assertFalse(
        propUrns.contains("urn:li:structuredProperty:propX"), "all propX entries should be gone");
    Assert.assertTrue(
        propUrns.contains("urn:li:structuredProperty:propY"), "propY entry should survive");
    Assert.assertEquals(result.getProperties().size(), 1);
    StructuredPropertyValueAssignment survivor = result.getProperties().get(0);
    Assert.assertNotNull(survivor.getAttribution());
    Assert.assertEquals(
        survivor.getAttribution().getSource().toString(), "urn:li:dataHubAction:srcC");
  }

  @Test
  public void testAddTwoDistinctEntries() throws Exception {
    StructuredProperties initial = new StructuredProperties();
    initial.setProperties(new StructuredPropertyValueAssignmentArray());

    JsonPatch patchA =
        Json.createPatch(
            Json.createArrayBuilder()
                .add(
                    Json.createObjectBuilder()
                        .add("op", "add")
                        .add("path", "/properties/urn:li:structuredProperty:propA")
                        .add(
                            "value",
                            Json.createArrayBuilder()
                                .add(
                                    Json.createObjectBuilder()
                                        .add("propertyUrn", "urn:li:structuredProperty:propA")
                                        .add(
                                            "values",
                                            Json.createArrayBuilder()
                                                .add(
                                                    Json.createObjectBuilder()
                                                        .add("string", "valueA"))))))
                .build());

    JsonPatch patchB =
        Json.createPatch(
            Json.createArrayBuilder()
                .add(
                    Json.createObjectBuilder()
                        .add("op", "add")
                        .add("path", "/properties/urn:li:structuredProperty:propB")
                        .add(
                            "value",
                            Json.createArrayBuilder()
                                .add(
                                    Json.createObjectBuilder()
                                        .add("propertyUrn", "urn:li:structuredProperty:propB")
                                        .add(
                                            "values",
                                            Json.createArrayBuilder()
                                                .add(
                                                    Json.createObjectBuilder()
                                                        .add("string", "valueB"))))))
                .build());

    StructuredProperties afterA = TEMPLATE.applyPatch(initial, patchA);
    StructuredProperties result = TEMPLATE.applyPatch(afterA, patchB);

    Assert.assertNotNull(result.getProperties());
    Assert.assertEquals(result.getProperties().size(), 2);
    List<String> propUrns =
        result.getProperties().stream()
            .map(p -> p.getPropertyUrn().toString())
            .collect(Collectors.toList());
    Assert.assertTrue(
        propUrns.contains("urn:li:structuredProperty:propA"), "propA should be present");
    Assert.assertTrue(
        propUrns.contains("urn:li:structuredProperty:propB"), "propB should be present");
  }

  @Test
  public void testAddWithTrailingEmptyPathTokenSucceedsOnFreshAspect() throws Exception {
    // Regression: StructuredPropertiesPatchBuilder.set*Property emits /properties/<urn>/ paired
    // with APK [propertyUrn, attribution_source]; previously threw on an empty aspect.
    StructuredProperties initial = new StructuredProperties();
    initial.setProperties(new StructuredPropertyValueAssignmentArray());

    GenericJsonPatch.PatchOp addOp = new GenericJsonPatch.PatchOp();
    addOp.setOp("add");
    addOp.setPath("/properties/urn:li:structuredProperty:propA/");
    addOp.setValue(
        Json.createObjectBuilder()
            .add("propertyUrn", "urn:li:structuredProperty:propA")
            .add(
                "values",
                Json.createArrayBuilder().add(Json.createObjectBuilder().add("string", "v1")))
            .build());

    GenericJsonPatch patch =
        GenericJsonPatch.builder()
            .patch(List.of(addOp))
            .arrayPrimaryKeys(
                Map.of("properties", Arrays.asList("propertyUrn", "attribution␟source")))
            .build();

    StructuredProperties result =
        GenericPatchTemplate.<StructuredProperties>builder()
            .genericJsonPatch(patch)
            .templateType(StructuredProperties.class)
            .templateDefault(new StructuredPropertiesTemplate().getDefault())
            .build()
            .applyPatch(initial);

    Assert.assertEquals(result.getProperties().size(), 1);
    Assert.assertEquals(
        result.getProperties().get(0).getPropertyUrn().toString(),
        "urn:li:structuredProperty:propA");
  }

  @Test
  public void testRemoveOneOfTwoEntries() throws Exception {
    StructuredProperties initial = new StructuredProperties();
    initial.setProperties(
        new StructuredPropertyValueAssignmentArray(
            new StructuredPropertyValueAssignment()
                .setPropertyUrn(UrnUtils.getUrn("urn:li:structuredProperty:propA"))
                .setValues(
                    new PrimitivePropertyValueArray(PrimitivePropertyValue.create("valueA"))),
            new StructuredPropertyValueAssignment()
                .setPropertyUrn(UrnUtils.getUrn("urn:li:structuredProperty:propB"))
                .setValues(
                    new PrimitivePropertyValueArray(PrimitivePropertyValue.create("valueB")))));

    JsonPatch patch =
        Json.createPatch(
            Json.createArrayBuilder()
                .add(
                    Json.createObjectBuilder()
                        .add("op", "remove")
                        .add("path", "/properties/urn:li:structuredProperty:propA"))
                .build());

    StructuredProperties result = TEMPLATE.applyPatch(initial, patch);

    Assert.assertNotNull(result.getProperties());
    Assert.assertEquals(result.getProperties().size(), 1);
    List<String> propUrns =
        result.getProperties().stream()
            .map(p -> p.getPropertyUrn().toString())
            .collect(Collectors.toList());
    Assert.assertFalse(
        propUrns.contains("urn:li:structuredProperty:propA"), "propA should be removed");
    Assert.assertTrue(propUrns.contains("urn:li:structuredProperty:propB"), "propB should remain");
  }

  @Test
  public void testUnattributedAddToDuplicateKeyUpserts() throws Exception {
    // (srcA, propX), (srcB, propX) — plain add for propX replaces the whole list at that key.
    StructuredProperties initial = new StructuredProperties();
    initial.setProperties(
        new StructuredPropertyValueAssignmentArray(
            attributedAssignment("urn:li:structuredProperty:propX", "urn:li:dataHubAction:srcA"),
            attributedAssignment("urn:li:structuredProperty:propX", "urn:li:dataHubAction:srcB")));

    // Plain add of propX at the property level — replaces all entries for propX.
    JsonPatch patch =
        Json.createPatch(
            Json.createArrayBuilder()
                .add(
                    Json.createObjectBuilder()
                        .add("op", "add")
                        .add("path", "/properties/urn:li:structuredProperty:propX")
                        .add(
                            "value",
                            Json.createArrayBuilder()
                                .add(
                                    Json.createObjectBuilder()
                                        .add("propertyUrn", "urn:li:structuredProperty:propX")
                                        .add(
                                            "values",
                                            Json.createArrayBuilder()
                                                .add(
                                                    Json.createObjectBuilder()
                                                        .add("string", "testValue"))))))
                .build());

    StructuredProperties result = TEMPLATE.applyPatch(initial, patch);

    Assert.assertNotNull(result.getProperties());
    List<String> propUrns =
        result.getProperties().stream()
            .map(p -> p.getPropertyUrn().toString())
            .collect(Collectors.toList());
    // A plain add at the property level replaces the entire sub-map for propX.
    long propXCount = propUrns.stream().filter("urn:li:structuredProperty:propX"::equals).count();
    Assert.assertEquals(propXCount, 1L, "plain add at property level replaces all entries");
  }

  @Test
  public void testBuilderSetReplacesEntryWrittenByAnotherSource() throws Exception {
    StructuredProperties initial = new StructuredProperties();
    initial.setProperties(
        new StructuredPropertyValueAssignmentArray(
            attributedAssignment("urn:li:structuredProperty:propX", "urn:li:dataHubAction:srcA"),
            attributedAssignment("urn:li:structuredProperty:propY", "urn:li:dataHubAction:srcB")));

    GenericJsonPatch patch =
        new StructuredPropertiesPatchBuilder()
            .urn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)"))
            .setStringProperty(UrnUtils.getUrn("urn:li:structuredProperty:propX"), "newValue")
            .getJsonPatch();

    StructuredProperties result =
        GenericPatchTemplate.<StructuredProperties>builder()
            .genericJsonPatch(patch)
            .templateType(StructuredProperties.class)
            .templateDefault(new StructuredPropertiesTemplate().getDefault())
            .build()
            .applyPatch(initial);

    Map<String, List<StructuredPropertyValueAssignment>> byUrn =
        result.getProperties().stream()
            .collect(Collectors.groupingBy(p -> p.getPropertyUrn().toString()));
    List<StructuredPropertyValueAssignment> propX = byUrn.get("urn:li:structuredProperty:propX");
    Assert.assertEquals(propX.size(), 1, "the set replaces the entry instead of adding one");
    Assert.assertEquals(propX.get(0).getValues().get(0).getString(), "newValue");
    Assert.assertFalse(propX.get(0).hasAttribution());
    Assert.assertEquals(byUrn.get("urn:li:structuredProperty:propY").size(), 1);
  }

  private static final String PROP = "urn:li:structuredProperty:retention";
  private static final String SOURCE = "urn:li:dataHubAction:automation";

  private static JsonPatch ops(String... ops) {
    GenericJsonPatch sent =
        PatchOperationUtils.convertToJsonPatch("[" + String.join(",", ops) + "]")
            .getSecond()
            .orElseThrow();
    return PatchOperationUtils.translateClientPatch(STRUCTURED_PROPERTIES_ASPECT_NAME, sent)
        .getJsonPatch();
  }

  private static String add(String path, String value) {
    return "{\"op\":\"add\",\"path\":\"" + path + "\",\"value\":" + value + "}";
  }

  private static String remove(String path) {
    return "{\"op\":\"remove\",\"path\":\"" + path + "\"}";
  }

  private static String values(String... values) {
    return "{\"values\":["
        + Arrays.stream(values)
            .map(v -> "{\"string\":\"" + v + "\"}")
            .collect(Collectors.joining(","))
        + "]}";
  }

  private static String sourced(String... values) {
    String unsourced = values(values);
    return unsourced.substring(0, unsourced.length() - 1)
        + ",\"attribution\":{\"source\":\""
        + SOURCE
        + "\",\"actor\":\"urn:li:corpuser:bot\",\"time\":7}}";
  }

  private static StructuredProperties legacyEntry(String value) {
    return new StructuredProperties()
        .setProperties(
            new StructuredPropertyValueAssignmentArray(
                new StructuredPropertyValueAssignment()
                    .setPropertyUrn(UrnUtils.getUrn(PROP))
                    .setValues(
                        new PrimitivePropertyValueArray(PrimitivePropertyValue.create(value)))));
  }

  private static Map<String, List<String>> bySource(StructuredPropertyValueAssignment entry) {
    return entry.getAllAttributedValues().stream()
        .collect(
            Collectors.groupingBy(
                item ->
                    item.hasAttribution() && item.getAttribution().hasSource()
                        ? item.getAttribution().getSource().toString()
                        : "none",
                Collectors.mapping(item -> item.getValue().getString(), Collectors.toList())));
  }

  @Test
  public void testSourceAddFromOldClientOnLegacyEntryKeepsItsValues() throws Exception {
    StructuredProperties result =
        TEMPLATE.applyPatch(
            legacyEntry("30 days"),
            ops(add("/properties/" + PROP + "/" + SOURCE, sourced("90 days"))));

    StructuredPropertyValueAssignment entry = result.getProperties().get(0);
    Assert.assertEquals(entry.getValues().get(0).getString(), "30 days");
    Assert.assertEquals(
        bySource(entry), Map.of("none", List.of("30 days"), SOURCE, List.of("90 days")));
  }

  /** SDKs from v1.6.0 send the attribution_source of a set in the path alone. */
  @Test
  public void testSourceOnlyInThePathOfAnAddIsIgnored() throws Exception {
    StructuredPropertyValueAssignment entry =
        TEMPLATE
            .applyPatch(
                legacyEntry("30 days"),
                ops(add("/properties/" + PROP + "/" + SOURCE, values("90 days"))))
            .getProperties()
            .get(0);

    Assert.assertEquals(entry.getValues().get(0).getString(), "90 days");
    Assert.assertFalse(entry.hasAttribution());
    Assert.assertEquals(bySource(entry), Map.of("none", List.of("90 days")));
  }

  @Test
  public void testPropertyKeyedAddWithASourceSetsThatSourcesValues() throws Exception {
    String value =
        "{\"propertyUrn\":\""
            + PROP
            + "\",\"values\":[{\"string\":\"90 days\"}],\"attribution\":{\"source\":\""
            + SOURCE
            + "\",\"actor\":\"urn:li:corpuser:bot\",\"time\":7}}";

    StructuredProperties result =
        TEMPLATE.applyPatch(legacyEntry("30 days"), ops(add("/properties/" + PROP, value)));

    Assert.assertEquals(
        bySource(result.getProperties().get(0)),
        Map.of("none", List.of("30 days"), SOURCE, List.of("90 days")));
  }

  @Test
  public void testSetsWithAndWithoutASourceInOneRequestAreBothKept() throws Exception {
    String property = "/properties/" + PROP;
    String plain = add(property + "/", values("60 days"));
    String withSource = add(property + "/" + SOURCE, sourced("90 days"));
    Map<String, List<String>> both = Map.of("none", List.of("60 days"), SOURCE, List.of("90 days"));

    for (JsonPatch patch : List.of(ops(plain, withSource), ops(withSource, plain))) {
      StructuredPropertyValueAssignment entry =
          TEMPLATE.applyPatch(legacyEntry("30 days"), patch).getProperties().get(0);
      Assert.assertEquals(bySource(entry), both);
    }

    StructuredPropertyValueAssignment entry =
        TEMPLATE
            .applyPatch(legacyEntry("30 days"), ops(remove(property), withSource))
            .getProperties()
            .get(0);
    Assert.assertEquals(bySource(entry), Map.of(SOURCE, List.of("90 days")));
  }

  @Test
  public void testSetWithoutASourceDropsTheStoredLastModified() throws Exception {
    StructuredProperties stored = legacyEntry("30 days");
    stored
        .getProperties()
        .get(0)
        .setLastModified(
            new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:earlier")).setTime(1L));

    StructuredPropertyValueAssignment entry =
        TEMPLATE
            .applyPatch(
                stored,
                ops(
                    add("/properties/" + PROP, values("60 days")),
                    add("/properties/" + PROP, values("45 days"))))
            .getProperties()
            .get(0);

    Assert.assertEquals(entry.getValues().get(0).getString(), "45 days");
    Assert.assertFalse(entry.hasLastModified());
  }

  @Test
  public void testSourceAddReplacesEveryValueOfThatSource() throws Exception {
    StructuredProperties stored =
        TEMPLATE.applyPatch(
            legacyEntry("30 days"),
            ops(add("/properties/" + PROP + "/" + SOURCE, sourced("a", "b", "a"))));
    Assert.assertEquals(
        bySource(stored.getProperties().get(0)),
        Map.of("none", List.of("30 days"), SOURCE, List.of("a", "b")));

    StructuredPropertyValueAssignment entry =
        TEMPLATE
            .applyPatch(stored, ops(add("/properties/" + PROP + "/" + SOURCE, sourced("c"))))
            .getProperties()
            .get(0);
    Assert.assertEquals(bySource(entry), Map.of("none", List.of("30 days"), SOURCE, List.of("c")));
  }

  @Test
  public void testPropertyAddSetsOnlyTheValuesWithoutASource() throws Exception {
    StructuredProperties stored =
        TEMPLATE.applyPatch(
            legacyEntry("30 days"),
            ops(add("/properties/" + PROP + "/" + SOURCE, sourced("90 days"))));

    for (String path : List.of("/properties/" + PROP, "/properties/" + PROP + "/")) {
      StructuredPropertyValueAssignment entry =
          TEMPLATE.applyPatch(stored, ops(add(path, values("60 days")))).getProperties().get(0);
      Assert.assertEquals(entry.getValues().get(0).getString(), "60 days", path);
      Assert.assertEquals(
          bySource(entry), Map.of("none", List.of("60 days"), SOURCE, List.of("90 days")), path);
    }
  }

  @Test
  public void testSourceRemoveDropsOnlyThatSource() throws Exception {
    StructuredProperties stored =
        TEMPLATE.applyPatch(
            legacyEntry("30 days"),
            ops(add("/properties/" + PROP + "/" + SOURCE, sourced("90 days"))));

    StructuredPropertyValueAssignment entry =
        TEMPLATE
            .applyPatch(stored, ops(remove("/properties/" + PROP + "/" + SOURCE)))
            .getProperties()
            .get(0);
    Assert.assertEquals(bySource(entry), Map.of("none", List.of("30 days")));

    StructuredProperties untouched =
        TEMPLATE.applyPatch(
            legacyEntry("30 days"),
            ops(remove("/properties/urn:li:structuredProperty:other/" + SOURCE)));
    Assert.assertEquals(untouched.getProperties().size(), 1);
    Assert.assertEquals(
        bySource(untouched.getProperties().get(0)), Map.of("none", List.of("30 days")));
  }

  @Test
  public void testPropertyRemoveWithEmptyLastSegmentRemovesTheEntry() throws Exception {
    StructuredProperties result =
        TEMPLATE.applyPatch(legacyEntry("30 days"), ops(remove("/properties/" + PROP + "/")));
    Assert.assertTrue(result.getProperties().isEmpty());
  }

  @Test
  public void testOneValueOfASourceIsAddedAndRemovedOnItsOwn() throws Exception {
    String source = "/properties/" + PROP + "/allAttributedValues/" + SOURCE;
    String slash = item("{\"string\":\"a/b\"}");
    String c = item("{\"string\":\"c\"}");
    StructuredProperties stored =
        TEMPLATE.applyPatch(
            legacyEntry("30 days"), ops(add(source + "/a~1b", slash), add(source + "/c", c)));
    Assert.assertEquals(
        bySource(stored.getProperties().get(0)),
        Map.of("none", List.of("30 days"), SOURCE, List.of("a/b", "c")));

    stored = TEMPLATE.applyPatch(stored, ops(add(source + "/c", c)));
    Assert.assertEquals(
        bySource(stored.getProperties().get(0)).get(SOURCE), List.of("a/b", "c"), "added twice");

    stored =
        TEMPLATE.applyPatch(
            stored, ops(remove(source + "/a~1b"), remove(source + "/never-assigned")));
    Assert.assertEquals(
        bySource(stored.getProperties().get(0)),
        Map.of("none", List.of("30 days"), SOURCE, List.of("c")));
  }

  @Test
  public void testWritesOfASourceHaveTheSameResultOnBothPaths() throws Exception {
    String property = "/properties/" + PROP;
    String source = property + "/allAttributedValues/" + SOURCE;
    StructuredProperties stored =
        TEMPLATE.applyPatch(
            legacyEntry("30 days"), ops(add(source + "/old", item("{\"string\":\"old\"}"))));

    StructuredProperties set =
        TEMPLATE.applyPatch(
            stored, ops(add(source, "{\"new\":" + item("{\"string\":\"new\"}") + "}")));
    Assert.assertEquals(
        bySource(set.getProperties().get(0)),
        Map.of("none", List.of("30 days"), SOURCE, List.of("new")));
    Assert.assertEquals(
        bySource(
            TEMPLATE.applyPatch(stored, ops(add(property, sourced("new")))).getProperties().get(0)),
        bySource(set.getProperties().get(0)));

    StructuredProperties removed = TEMPLATE.applyPatch(stored, ops(remove(source)));
    Assert.assertEquals(
        bySource(removed.getProperties().get(0)), Map.of("none", List.of("30 days")));
    Assert.assertEquals(TEMPLATE.applyPatch(stored, ops(remove(property + "/" + SOURCE))), removed);
  }

  @Test
  public void testNumberIsMatchedHoweverItWasWritten() throws Exception {
    String ninety = sourced("x").replace("{\"string\":\"x\"}", "{\"double\":90.0}");
    StructuredProperties stored =
        TEMPLATE.applyPatch(TEMPLATE.getDefault(), ops(add("/properties/" + PROP, ninety)));
    Assert.assertEquals(
        stored.getProperties().get(0).getAllAttributedValues().get(0).getValue().getDouble(), 90.0);

    String path = "/properties/" + PROP + "/allAttributedValues/" + SOURCE + "/90";
    StructuredPropertyValueAssignment readded =
        TEMPLATE.applyPatch(stored, ops(add(path, item("{\"double\":90}")))).getProperties().get(0);
    Assert.assertEquals(readded.getAllAttributedValues().size(), 1);

    Assert.assertTrue(TEMPLATE.applyPatch(stored, ops(remove(path))).getProperties().isEmpty());
  }

  private static String item(String value) {
    return "{\"value\":"
        + value
        + ",\"attribution\":{\"source\":\""
        + SOURCE
        + "\",\"actor\":\"urn:li:corpuser:bot\",\"time\":7}}";
  }
}

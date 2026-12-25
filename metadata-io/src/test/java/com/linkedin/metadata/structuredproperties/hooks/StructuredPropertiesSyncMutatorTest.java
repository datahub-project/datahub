package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.patch.builder.StructuredPropertiesPatchBuilder;
import com.linkedin.metadata.aspect.patch.template.common.StructuredPropertiesTemplate;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig.EntityAspectName;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.AttributedPropertyValueArray;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.PropertyCardinality;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import jakarta.json.JsonPatch;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class StructuredPropertiesSyncMutatorTest {

  private static final Urn ENTITY =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)");
  private static final Urn RETENTION = UrnUtils.getUrn("urn:li:structuredProperty:retention");
  private static final Urn LABELS = UrnUtils.getUrn("urn:li:structuredProperty:labels");
  private static final Urn DELETED = UrnUtils.getUrn("urn:li:structuredProperty:deleted");
  private static final Urn AUTOMATION = UrnUtils.getUrn("urn:li:dataHubAction:automation");
  private static final Urn INGESTION = UrnUtils.getUrn("urn:li:dataHubIngestionSource:source");

  private static final String UI = "ui";

  private static long uiClock = 1L;

  private RetrieverContext retrieverContext;
  private final StructuredPropertiesTemplate template = new StructuredPropertiesTemplate();

  @BeforeMethod
  public void setup() {
    Map<Urn, Map<String, Aspect>> definitions = new HashMap<>();
    definitions.put(RETENTION, definition(PropertyCardinality.SINGLE));
    definitions.put(LABELS, definition(PropertyCardinality.MULTIPLE));
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getLatestAspectObjects(any(), anySet(), anySet()))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              return definitions.entrySet().stream()
                  .filter(entry -> urns.contains(entry.getKey()))
                  .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
            });
    EntityRegistry registry = spy(new TestEntityRegistry());
    StructuredPropertiesSyncMutator mutator =
        new StructuredPropertiesSyncMutator()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(StructuredPropertiesSyncMutator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT", "PATCH"))
                    .supportedEntityAspectNames(List.of(EntityAspectName.ALL))
                    .build());
    doReturn(List.of(mutator)).when(registry).getAllMutationHooks();
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
  }

  @Test
  public void testIngestionDoesNotOverrideAUiValue() throws Exception {
    StructuredProperties fromUi = patch(null, ui(RETENTION, "30 days"));

    StructuredPropertyValueAssignment entry =
        entry(
            patch(fromUi, builder().setStringProperty(RETENTION, "90 days", INGESTION)), RETENTION);
    assertEquals(strings(entry.getValues()), List.of("30 days"));
    assertEquals(
        sourceValues(entry), Map.of(UI, List.of("30 days"), "ingestion", List.of("90 days")));
    assertEquals(entry.getAttribution().getSource(), StructuredPropertyUtils.UI_SOURCE_URN);

    entry = entry(patch(fromUi, builder().setStringProperty(RETENTION, "90 days")), RETENTION);
    assertEquals(strings(entry.getValues()), List.of("30 days"));
    assertEquals(sourceValues(entry), Map.of(UI, List.of("30 days"), "none", List.of("90 days")));
  }

  @Test
  public void testUiValueOverridesOthersAndUiRemoveClearsEverySource() throws Exception {
    StructuredProperties stored =
        patch(null, builder().setStringProperty(RETENTION, "90 days", INGESTION));
    stored = patch(stored, ui(RETENTION, "30 days"));
    stored = patch(stored, ui(RETENTION, "45 days"));

    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("45 days"));
    assertEquals(
        sourceValues(entry(stored, RETENTION)),
        Map.of(UI, List.of("45 days"), "ingestion", List.of("90 days")));

    assertNull(entry(patch(stored, builder().removeProperty(RETENTION)), RETENTION));
  }

  @Test
  public void testLatestOfTheWritesWithAndWithoutASourceApplies() throws Exception {
    StructuredProperties stored = patch(null, builder().setStringProperty(RETENTION, "30 days"));
    stored = patch(stored, builder().setStringProperty(RETENTION, "90 days", AUTOMATION));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("90 days"));

    stored = patch(stored, builder().setStringProperty(RETENTION, "30 days"));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("30 days"));
    assertEquals(
        sourceValues(entry(stored, RETENTION)),
        Map.of("none", List.of("30 days"), "automation", List.of("90 days")));
  }

  @Test
  public void testSettingAPropagatedValueAgainRecordsBoth() throws Exception {
    StructuredProperties propagated = addItem(null, copyFrom("90 days", "1", 1L));

    Map<String, StructuredProperties> writes = new LinkedHashMap<>();
    writes.put("none", patch(propagated, builder().setStringProperty(RETENTION, "90 days")));
    writes.put(UI, patch(propagated, ui(RETENTION, "90 days")));
    writes.put(
        "ingestion",
        patch(propagated, builder().setStringProperty(RETENTION, "90 days", INGESTION)));
    writes.forEach(
        (writer, result) -> {
          assertEquals(strings(entry(result, RETENTION).getValues()), List.of("90 days"));
          assertEquals(
              sourceValues(entry(result, RETENTION)),
              Map.of(writer, List.of("90 days"), "automation", List.of("90 days")));
        });

    StructuredProperties upserted =
        write(propagated, aspect(assignment(RETENTION, List.of("90 days"))));
    assertEquals(
        sourceValues(entry(upserted, RETENTION)),
        Map.of("none", List.of("90 days"), "automation", List.of("90 days")));
  }

  @Test
  public void testPropagatedValueComesBackWhenIngestionRemovesItsOwn() throws Exception {
    StructuredProperties propagated = addItem(null, copyFrom("90 days", "1", 1L));

    StructuredProperties stored =
        patch(propagated, builder().setStringProperty(RETENTION, "30 days", INGESTION));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("30 days"));
    stored = patch(stored, builder().removeProperty(RETENTION, INGESTION));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("90 days"));

    stored = patch(propagated, builder().setStringProperty(RETENTION, "30 days"));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("30 days"));
    stored = patch(stored, builder().removePropertyValues(RETENTION, null));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("90 days"));
    assertEquals(sourceValues(entry(stored, RETENTION)), Map.of("automation", List.of("90 days")));
  }

  @Test
  public void testUiEditOfSeveralValuesRecordsOnlyWhatChanged() throws Exception {
    StructuredProperties stored = patch(null, add(INGESTION, "a", "c"));
    stored = patch(stored, builder().addPropertyValue(LABELS, value("c"), AUTOMATION));

    stored = patch(stored, ui(LABELS, "a", "c", "b"));
    assertEquals(
        sourceValues(entry(stored, LABELS)),
        Map.of("ingestion", List.of("a", "c"), "automation", List.of("c"), UI, List.of("b")));

    stored = patch(stored, ui(LABELS, "a", "b"));
    assertEquals(
        sourceValues(entry(stored, LABELS)),
        Map.of("ingestion", List.of("a"), UI, List.of("b")),
        "a removed value leaves every source");

    stored = patch(stored, add(INGESTION, "a", "d"));
    assertEquals(Set.copyOf(strings(entry(stored, LABELS).getValues())), Set.of("a", "b", "d"));

    assertNull(entry(patch(stored, ui(LABELS)), LABELS), "no values left");
  }

  @Test
  public void testValuesOfOneSourceKeepTheirOwnActors() throws Exception {
    StructuredProperties stored = patch(null, ui(LABELS, "c"));
    stored = patch(stored, add(StructuredPropertyUtils.UI_SOURCE_URN, "b"));

    StructuredPropertyValueAssignment entry = entry(stored, LABELS);
    assertEquals(Set.copyOf(strings(entry.getValues())), Set.of("b", "c"));
    assertEquals(
        entry.getAllAttributedValues().stream()
            .collect(
                Collectors.toMap(
                    item -> item.getValue().getString(),
                    item -> item.getAttribution().getActor().getId())),
        Map.of("b", "__datahub_system", "c", "person"));
  }

  @Test
  public void testAddKeepsOtherValuesAndSetIsExact() throws Exception {
    StructuredProperties stored = patch(null, add(INGESTION, "a", "x"));

    StructuredProperties added =
        patch(
            stored,
            builder()
                .addPropertyValue(LABELS, value("a"), null)
                .addPropertyValue(LABELS, value("b"), null));
    assertEquals(
        sourceValues(entry(added, LABELS)),
        Map.of("ingestion", List.of("a", "x"), "none", List.of("a", "b")));

    StructuredProperties set =
        patch(stored, builder().setStringProperty(LABELS, List.of("a", "b")));
    assertEquals(Set.copyOf(strings(entry(set, LABELS).getValues())), Set.of("a", "b"));
    assertEquals(
        sourceValues(entry(set, LABELS)),
        Map.of("ingestion", List.of("a"), "none", List.of("a", "b")));

    StructuredProperties setAgain =
        patch(added, builder().setStringProperty(LABELS, List.of("a", "b")));
    assertEquals(
        sourceValues(entry(setAgain, LABELS)),
        sourceValues(entry(set, LABELS)),
        "exact even when the values without a source are already these");
  }

  @Test
  public void testAddWithoutASourceReplacesTheOneOfASingleValuedProperty() throws Exception {
    StructuredProperties stored = patch(null, builder().setStringProperty(RETENTION, "30 days"));

    stored = patch(stored, builder().addPropertyValue(RETENTION, value("60 days"), null));

    assertEquals(sourceValues(entry(stored, RETENTION)), Map.of("none", List.of("60 days")));
  }

  @Test
  public void testRemovesDropOnlyWhatTheyName() throws Exception {
    StructuredProperties stored =
        patch(null, builder().setStringProperty(LABELS, List.of("a", "b")));
    stored = patch(stored, add(INGESTION, "b", "c"));
    stored = patch(stored, ui(LABELS, "a", "b", "c", "d"));

    Map<StructuredPropertiesPatchBuilder, Map<String, List<String>>> expected =
        new LinkedHashMap<>();
    expected.put(
        builder().removeProperty(LABELS, INGESTION),
        Map.of("none", List.of("a", "b"), UI, List.of("d")));
    expected.put(
        builder().removePropertyValues(LABELS, null),
        Map.of("ingestion", List.of("b", "c"), UI, List.of("d")));
    expected.put(
        builder().removePropertyValue(LABELS, value("b"), null),
        Map.of("none", List.of("a"), "ingestion", List.of("b", "c"), UI, List.of("d")));
    for (Map.Entry<StructuredPropertiesPatchBuilder, Map<String, List<String>>> entry :
        expected.entrySet()) {
      assertEquals(sourceValues(entry(patch(stored, entry.getKey()), LABELS)), entry.getValue());
    }
    assertNull(entry(patch(stored, builder().removeProperty(LABELS)), LABELS));
  }

  private static final String SET = "{\"values\":[{\"string\":\"30 days\"}]}";
  private static final String SOURCED_SET =
      "{\"values\":[{\"string\":\"90 days\"}],\"attribution\":{\"source\":\""
          + AUTOMATION
          + "\",\"actor\":\"urn:li:corpuser:bot\",\"time\":7}}";
  private static final String PROPERTY_PATH = "/properties/" + RETENTION;
  private static final String SOURCE_PATH = PROPERTY_PATH + "/" + AUTOMATION;

  /** Each pattern an older SDK sends, applied over a value ingestion set, as one request. */
  @DataProvider
  public Object[][] oldSdkPatches() {
    Map<String, List<String>> kept = Map.of("ingestion", List.of("7 days"));
    Map<String, List<String>> set =
        Map.of("ingestion", List.of("7 days"), "none", List.of("30 days"));
    Map<String, List<String>> sourcedSet =
        Map.of("ingestion", List.of("7 days"), "automation", List.of("90 days"));
    Map<String, List<String>> both =
        Map.of(
            "ingestion", List.of("7 days"),
            "none", List.of("30 days"),
            "automation", List.of("90 days"));
    return new Object[][] {
      {"set", List.of(op("add", PROPERTY_PATH, SET)), set},
      {"set, v1.6", List.of(op("add", PROPERTY_PATH + "/", SET)), set},
      {"set, source only in the path", List.of(op("add", SOURCE_PATH, SET)), set},
      {"set with an attribution", List.of(op("add", SOURCE_PATH, SOURCED_SET)), sourcedSet},
      {"remove", List.of(op("remove", PROPERTY_PATH, "{}")), null},
      {"remove of a source", List.of(op("remove", SOURCE_PATH, "{}")), kept},
      {
        "set, then set of a source",
        List.of(op("add", PROPERTY_PATH + "/", SET), op("add", SOURCE_PATH, SOURCED_SET)),
        both
      },
      {
        "set of a source, then set",
        List.of(op("add", SOURCE_PATH, SOURCED_SET), op("add", PROPERTY_PATH + "/", SET)),
        both
      },
      {
        "remove, then set",
        List.of(op("remove", PROPERTY_PATH, "{}"), op("add", PROPERTY_PATH + "/", SET)),
        Map.of("none", List.of("30 days"))
      },
      {
        "remove, then set of a source",
        List.of(op("remove", PROPERTY_PATH, "{}"), op("add", SOURCE_PATH, SOURCED_SET)),
        Map.of("automation", List.of("90 days"))
      },
    };
  }

  @Test(dataProvider = "oldSdkPatches")
  public void testOldSdkPatches(
      String name, List<String> ops, @Nullable Map<String, List<String>> expected)
      throws Exception {
    StructuredProperties stored =
        patch(null, builder().setStringProperty(RETENTION, "7 days", INGESTION));

    StructuredPropertyValueAssignment entry = entry(patchOps(stored, ops), RETENTION);

    if (expected == null) {
      assertNull(entry, name);
    } else {
      assertEquals(sourceValues(entry), expected, name);
    }
  }

  private static String op(String op, String path, String value) {
    return String.format("{\"op\":\"%s\",\"path\":\"%s\",\"value\":%s}", op, path, value);
  }

  private StructuredProperties patchOps(StructuredProperties stored, List<String> ops)
      throws Exception {
    String sent =
        "{\"arrayPrimaryKeys\":{\"properties\":[\"propertyUrn\",\"attribution\u241fsource\"]},"
            + "\"patch\":["
            + String.join(",", ops)
            + "]}";
    JsonPatch jsonPatch =
        PatchOperationUtils.translateClientPatch(
                STRUCTURED_PROPERTIES_ASPECT_NAME,
                PatchOperationUtils.convertToJsonPatch(sent).getSecond().orElseThrow())
            .getJsonPatch();
    return write(stored, template.applyPatch(stored, jsonPatch));
  }

  @Test
  public void testRemovingTheOnlySourceRemovesTheProperty() throws Exception {
    StructuredProperties stored =
        patch(null, builder().setStringProperty(RETENTION, "90 days", AUTOMATION));

    stored = patch(stored, builder().removeProperty(RETENTION, AUTOMATION));

    assertNull(entry(stored, RETENTION));
  }

  @Test
  public void testSourceOutrankedByPropagatedValueIsApplied() {
    StructuredPropertyValueAssignment previous =
        assignment(RETENTION, List.of("7 days"))
            .setAllAttributedValues(
                new AttributedPropertyValueArray(
                    item("7 days", propagated(attribution(AUTOMATION, 1L)))));
    StructuredPropertyValueAssignment proposed = copy(previous);
    proposed.setAllAttributedValues(
        new AttributedPropertyValueArray(
            item("7 days", propagated(attribution(AUTOMATION, 1L))),
            item("14 days", attribution(INGESTION, 2L))));

    StructuredProperties result = write(aspect(previous), aspect(proposed));

    assertEquals(strings(entry(result, RETENTION).getValues()), List.of("14 days"));
  }

  @Test
  public void testLatestWriteWinsBetweenSourcesWhateverTheirClocks() {
    StructuredProperties stored =
        write(
            null,
            aspect(
                assignment(RETENTION, List.of("7 days"))
                    .setAttribution(attribution(AUTOMATION, 9_000L))));

    StructuredProperties result =
        write(stored, withSourceUnchecked(stored, INGESTION, "14 days", 1L));

    assertEquals(strings(entry(result, RETENTION).getValues()), List.of("14 days"));
    StructuredProperties untouched = write(result, aspect(copy(entry(result, RETENTION))));
    assertEquals(strings(entry(untouched, RETENTION).getValues()), List.of("14 days"));
  }

  private StructuredProperties withSourceUnchecked(
      StructuredProperties stored, Urn source, String value, long time) {
    StructuredPropertyValueAssignment entry = copy(entry(stored, RETENTION));
    List<AttributedPropertyValue> items = StructuredPropertyUtils.getAllAttributedValues(entry);
    items.add(item(value, attribution(source, time)));
    return aspect(entry.setAllAttributedValues(new AttributedPropertyValueArray(items)));
  }

  @Test
  public void testMultiValuedPropertyAppliesEverySourcesValues() throws Exception {
    StructuredProperties stored =
        patch(null, builder().setStringProperty(LABELS, List.of("a", "b")));
    stored = write(stored, withSource(stored, LABELS, AUTOMATION, List.of("b", "c")));

    assertEquals(strings(entry(stored, LABELS).getValues()), List.of("a", "b", "c"));
  }

  @Test
  public void testEachValueKeepsTheAttributionOfTheWriteThatAddedIt() {
    StructuredProperties stored =
        write(
            null,
            aspect(assignment(LABELS, List.of("a")).setAttribution(attribution(AUTOMATION, 1L))));
    StructuredProperties result =
        write(
            stored,
            aspect(
                assignment(LABELS, List.of("a", "b")).setAttribution(attribution(AUTOMATION, 2L))));

    StructuredPropertyValueAssignment entry = entry(result, LABELS);
    assertEquals(
        entry.getAllAttributedValues().stream()
            .map(item -> item.getValue().getString() + "@" + item.getAttribution().getTime())
            .toList(),
        List.of("a@1", "b@2"));
    assertEquals(entry.getAttribution().getTime(), 2L, "the source's newest item");
  }

  @Test
  public void testSourceHoldingSomeAppliedValuesLeavesAttributionUnset() throws Exception {
    StructuredProperties stored =
        write(
            null,
            aspect(assignment(LABELS, List.of("a")).setAttribution(attribution(AUTOMATION, 1L))));
    assertEquals(entry(stored, LABELS).getAttribution().getSource(), AUTOMATION);

    stored = write(stored, withSource(stored, LABELS, INGESTION, List.of("b")));

    StructuredPropertyValueAssignment entry = entry(stored, LABELS);
    assertEquals(strings(entry.getValues()), List.of("a", "b"));
    assertFalse(entry.hasAttribution());
  }

  @Test
  public void testLegacyAttributedWriteIsRecordedUnderItsSource() {
    StructuredProperties stored = write(null, aspect(assignment(RETENTION, List.of("30 days"))));

    StructuredPropertyValueAssignment legacy =
        assignment(RETENTION, List.of("90 days")).setAttribution(attribution(AUTOMATION, 5L));
    StructuredProperties result = write(stored, aspect(legacy));

    StructuredPropertyValueAssignment entry = entry(result, RETENTION);
    assertEquals(strings(entry.getValues()), List.of("90 days"));
    assertEquals(
        sourceValues(entry), Map.of("none", List.of("30 days"), "automation", List.of("90 days")));
  }

  @Test
  public void testUpsertIsCreditedToTheAttributionItSendsEvenIfUnchanged() {
    MetadataAttribution same = attribution(AUTOMATION, 0L);
    for (Urn property : List.of(RETENTION, LABELS)) {
      StructuredProperties stored =
          write(null, aspect(assignment(property, List.of("a")).setAttribution(same)));

      StructuredPropertyValueAssignment withoutList =
          assignment(property, List.of("b")).setAttribution(same);
      StructuredPropertyValueAssignment withStoredList =
          copy(entry(stored, property)).setValues(strings("b"));

      for (StructuredPropertyValueAssignment proposed : List.of(withoutList, withStoredList)) {
        StructuredPropertyValueAssignment entry = entry(write(stored, aspect(proposed)), property);
        assertEquals(strings(entry.getValues()), List.of("b"));
        assertEquals(sourceValues(entry), Map.of("automation", List.of("b")));
      }
    }
  }

  @Test
  public void testSetWithoutASourceIsNotCreditedToTheStoredAttribution() throws Exception {
    StructuredProperties stored = patch(null, builder().setStringProperty(RETENTION, "30 days"));
    stored = patch(stored, builder().setStringProperty(RETENTION, "90 days", AUTOMATION));
    assertEquals(entry(stored, RETENTION).getAttribution().getSource(), AUTOMATION);

    StructuredPropertyValueAssignment entry =
        entry(patch(stored, builder().setStringProperty(RETENTION, "30 days")), RETENTION);

    assertEquals(strings(entry.getValues()), List.of("30 days"));
    assertEquals(
        sourceValues(entry), Map.of("none", List.of("30 days"), "automation", List.of("90 days")));
    assertFalse(entry.hasAttribution());
  }

  @Test
  public void testWriteWithoutListKeepsUnappliedValues() throws Exception {
    StructuredProperties stored = patch(null, builder().setStringProperty(RETENTION, "30 days"));
    stored = patch(stored, builder().setStringProperty(RETENTION, "90 days", AUTOMATION));

    StructuredProperties oldWriter = aspect(assignment(RETENTION, List.of("30 days")));
    oldWriter.getProperties().add(assignment(LABELS, List.of("x")));
    StructuredProperties result = write(stored, oldWriter);

    assertEquals(
        sourceValues(entry(result, RETENTION)),
        Map.of("none", List.of("30 days"), "automation", List.of("90 days")));
    assertEquals(strings(entry(result, LABELS).getValues()), List.of("x"));
  }

  @Test
  public void testDisagreeingValuesAndListAreRejected() throws Exception {
    StructuredProperties stored = patch(null, builder().setStringProperty(RETENTION, "30 days"));
    StructuredPropertyValueAssignment proposed = copy(entry(stored, RETENTION));
    proposed.setValues(strings("60 days"));
    proposed.setAllAttributedValues(new AttributedPropertyValueArray(item("45 days", null)));

    assertThrows(ValidationException.class, () -> write(stored, aspect(proposed)));
  }

  @Test
  public void testMissingDefinitionPassesEntryThroughAndNeverRecreatesIt() {
    StructuredPropertyValueAssignment previous =
        assignment(DELETED, List.of("x"))
            .setAllAttributedValues(
                new AttributedPropertyValueArray(
                    item("x", null), item("y", attribution(AUTOMATION, 1L))));

    StructuredProperties removed = write(aspect(previous), aspect());
    assertNull(entry(removed, DELETED), "the definition's cleanup removes every value");

    StructuredPropertyValueAssignment unchanged = assignment(DELETED, List.of("z"));
    StructuredProperties passed = write(aspect(previous), aspect(unchanged));
    assertEquals(entry(passed, DELETED), unchanged);
  }

  private StructuredProperties patch(
      @Nullable StructuredProperties stored, StructuredPropertiesPatchBuilder builder)
      throws Exception {
    JsonPatch jsonPatch =
        PatchOperationUtils.convertToJsonPatch(builder.urn(ENTITY).build()).getFirst();
    StructuredProperties proposed =
        template.applyPatch(stored != null ? stored : template.getDefault(), jsonPatch);
    return write(stored, proposed);
  }

  private StructuredProperties write(
      @Nullable StructuredProperties previous, StructuredProperties proposed) {
    ChangeMCP item = mock(ChangeMCP.class);
    when(item.getAspectName()).thenReturn(STRUCTURED_PROPERTIES_ASPECT_NAME);
    when(item.getUrn()).thenReturn(ENTITY);
    when(item.getRecordTemplate()).thenReturn(proposed);
    when(item.getAspect(StructuredProperties.class)).thenReturn(proposed);
    when(item.getPreviousAspect(StructuredProperties.class)).thenReturn(previous);
    StructuredPropertiesSyncMutator mutator = new StructuredPropertiesSyncMutator();
    mutator.setConfig(mock(AspectPluginConfig.class));
    mutator.writeMutation(OperationFingerprint.EMPTY, List.of(item), retrieverContext).toList();
    return proposed;
  }

  private StructuredProperties withSource(
      StructuredProperties stored, Urn propertyUrn, Urn source, List<String> values)
      throws Exception {
    StructuredProperties proposed = stored.copy();
    StructuredPropertyValueAssignment entry = entry(proposed, propertyUrn);
    List<AttributedPropertyValue> items = StructuredPropertyUtils.getAllAttributedValues(entry);
    values.forEach(value -> items.add(item(value, attribution(source, 1L))));
    entry.setAllAttributedValues(new AttributedPropertyValueArray(items));
    return proposed;
  }

  private static StructuredPropertiesPatchBuilder add(Urn source, String... labels) {
    StructuredPropertiesPatchBuilder builder = builder();
    for (String label : labels) {
      builder.addPropertyValue(LABELS, value(label), source);
    }
    return builder;
  }

  private static StructuredPropertiesPatchBuilder ui(Urn propertyUrn, String... values) {
    return builder()
        .setPropertyFromUi(
            propertyUrn,
            strings(values),
            new AuditStamp()
                .setActor(UrnUtils.getUrn("urn:li:corpuser:person"))
                .setTime(uiClock++));
  }

  private static StructuredPropertiesPatchBuilder builder() {
    return new StructuredPropertiesPatchBuilder();
  }

  private static Map<String, Aspect> definition(PropertyCardinality cardinality) {
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setQualifiedName("test")
            .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))
            .setCardinality(cardinality);
    return Map.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, new Aspect(definition.data()));
  }

  private static StructuredProperties aspect(StructuredPropertyValueAssignment... entries) {
    return new StructuredProperties()
        .setProperties(new StructuredPropertyValueAssignmentArray(List.of(entries)));
  }

  private static StructuredPropertyValueAssignment assignment(
      Urn propertyUrn, List<String> values) {
    return new StructuredPropertyValueAssignment()
        .setPropertyUrn(propertyUrn)
        .setValues(strings(values.toArray(new String[0])));
  }

  private static AttributedPropertyValue item(
      String value, @Nullable MetadataAttribution attribution) {
    AttributedPropertyValue item =
        new AttributedPropertyValue().setValue(PrimitivePropertyValue.create(value));
    if (attribution != null) {
      item.setAttribution(attribution);
    }
    return item;
  }

  private static MetadataAttribution attribution(Urn source, long time) {
    return new MetadataAttribution()
        .setSource(source)
        .setActor(UrnUtils.getUrn("urn:li:corpuser:__datahub_system"))
        .setTime(time);
  }

  private static MetadataAttribution propagated(MetadataAttribution attribution) {
    return attribution.setSourceDetail(new StringMap(Map.of("propagated", "true")));
  }

  private static PrimitivePropertyValueArray strings(String... values) {
    return new PrimitivePropertyValueArray(
        List.of(values).stream().map(PrimitivePropertyValue::create).toList());
  }

  private static List<String> strings(PrimitivePropertyValueArray values) {
    return values.stream().map(PrimitivePropertyValue::getString).toList();
  }

  private static Map<String, List<String>> sourceValues(StructuredPropertyValueAssignment entry) {
    assertTrue(entry.hasAllAttributedValues());
    return entry.getAllAttributedValues().stream()
        .collect(
            Collectors.groupingBy(
                item -> {
                  Urn source = StructuredPropertyUtils.getSource(item);
                  return source == null
                      ? "none"
                      : source.equals(StructuredPropertyUtils.UI_SOURCE_URN)
                          ? UI
                          : source.equals(INGESTION) ? "ingestion" : source.getId();
                },
                LinkedHashMap::new,
                Collectors.mapping(item -> item.getValue().getString(), Collectors.toList())));
  }

  @Nullable
  private static StructuredPropertyValueAssignment entry(
      StructuredProperties aspect, Urn propertyUrn) {
    return aspect.getProperties().stream()
        .filter(entry -> entry.getPropertyUrn().equals(propertyUrn))
        .findFirst()
        .orElse(null);
  }

  private static StructuredPropertyValueAssignment copy(StructuredPropertyValueAssignment entry) {
    try {
      return entry.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  private static AttributedPropertyValue copyFrom(String value, String depth, long time) {
    return item(
        value,
        attribution(AUTOMATION, time)
            .setSourceDetail(
                new StringMap(
                    depth == null
                        ? Map.of("propagated", "true")
                        : Map.of("propagated", "true", "propagation_depth", depth))));
  }

  private StructuredProperties addItem(StructuredProperties stored, AttributedPropertyValue item) {
    StructuredPropertyValueAssignment entry =
        stored == null ? assignment(RETENTION, List.of()) : copy(entry(stored, RETENTION));
    List<AttributedPropertyValue> items = StructuredPropertyUtils.getAllAttributedValues(entry);
    items.add(item);
    return write(
        stored, aspect(entry.setAllAttributedValues(new AttributedPropertyValueArray(items))));
  }

  @Test
  public void testPropagatedValueThatCameThroughTheFewestHopsApplies() {
    StructuredProperties stored = addItem(null, copyFrom("near", "2", 1L));
    stored = addItem(stored, copyFrom("far", "10", 2L));
    stored = addItem(stored, copyFrom("unknown", null, 3L));

    StructuredPropertyValueAssignment entry = entry(stored, RETENTION);
    assertEquals(strings(entry.getValues()), List.of("near"));
    assertEquals(sourceValues(entry), Map.of("automation", List.of("near", "far", "unknown")));
    assertEquals(entry.getAttribution().getSourceDetail().get("propagation_depth"), "2");

    stored = addItem(stored, copyFrom("same distance, later", "2", 4L));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("same distance, later"));
  }

  @Test
  public void testRemovingOneValueOfASourceAppliesItsNext() throws Exception {
    StructuredProperties stored =
        patch(null, builder().addPropertyValue(RETENTION, value("30 days"), AUTOMATION));
    stored = patch(stored, builder().addPropertyValue(RETENTION, value("90 days"), AUTOMATION));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("90 days"));
    assertEquals(
        sourceValues(entry(stored, RETENTION)),
        Map.of("automation", List.of("90 days", "30 days")));

    stored = patch(stored, builder().removePropertyValue(RETENTION, value("90 days"), AUTOMATION));
    assertEquals(strings(entry(stored, RETENTION).getValues()), List.of("30 days"));

    stored = patch(stored, builder().removePropertyValue(RETENTION, value("30 days"), AUTOMATION));
    assertNull(entry(stored, RETENTION));
  }

  private static PrimitivePropertyValue value(String value) {
    return PrimitivePropertyValue.create(value);
  }

  @Test
  public void testUiValueSurvivesAnUpsertAndAPatchInOneBatch() throws Exception {
    StructuredProperties stored = patch(null, ui(RETENTION, "30 days"));

    StructuredProperties result =
        writeBatch(
            stored,
            upsert(assignment(RETENTION, List.of("90 days"))),
            patchItem(builder().setStringProperty(LABELS, "x")));

    StructuredPropertyValueAssignment retention = entry(result, RETENTION);
    assertEquals(strings(retention.getValues()), List.of("30 days"));
    assertEquals(
        sourceValues(retention), Map.of(UI, List.of("30 days"), "none", List.of("90 days")));
    assertEquals(strings(entry(result, LABELS).getValues()), List.of("x"));
  }

  @Test
  public void testLatestWriteInABatchWins() throws Exception {
    for (StructuredProperties stored :
        Arrays.asList(null, patch(null, builder().setStringProperty(RETENTION, "stored")))) {
      StructuredPropertyValueAssignment patched =
          entry(
              writeBatch(
                  stored,
                  patchItem(builder().setStringProperty(RETENTION, "first", AUTOMATION)),
                  patchItem(builder().setStringProperty(RETENTION, "second", INGESTION))),
              RETENTION);
      assertEquals(strings(patched.getValues()), List.of("second"));
      assertEquals(sourceValues(patched).get("automation"), List.of("first"));
    }
  }

  @Test
  public void testUpsertsInABatchKeepEachSourcesValue() throws Exception {
    StructuredPropertyValueAssignment entry =
        entry(
            writeBatch(
                null,
                upsert(
                    assignment(RETENTION, List.of("first"))
                        .setAttribution(attribution(AUTOMATION, 1L))),
                upsert(
                    assignment(RETENTION, List.of("second"))
                        .setAttribution(attribution(INGESTION, 1L)))),
            RETENTION);

    assertEquals(strings(entry.getValues()), List.of("second"));
    assertEquals(
        sourceValues(entry),
        Map.of("automation", List.of("first"), "ingestion", List.of("second")));
  }

  /** Runs the writes as one batch and returns the last one's result. */
  private StructuredProperties writeBatch(
      @Nullable StructuredProperties stored, BatchItem... writes) {
    SystemAspect storedAspect = mock(SystemAspect.class);
    Map<String, Map<String, SystemAspect>> latest = new HashMap<>();
    if (stored != null) {
      when(storedAspect.getRecordTemplate()).thenReturn(stored);
      latest.put(
          ENTITY.toString(),
          new HashMap<>(Map.of(STRUCTURED_PROPERTIES_ASPECT_NAME, storedAspect)));
    }
    List<ChangeMCP> written =
        AspectsBatchImpl.builder()
            .items(List.of(writes))
            .retrieverContext(retrieverContext)
            .buildWithoutValidation()
            .toUpsertBatchItems(
                OperationFingerprint.EMPTY,
                latest,
                new HashMap<>(),
                (item, current) -> {
                  item.setPreviousSystemAspect(stored != null ? storedAspect : null);
                  return current;
                })
            .getSecond();
    assertEquals(written.size(), writes.length);
    return written.get(writes.length - 1).getAspect(StructuredProperties.class);
  }

  private BatchItem upsert(StructuredPropertyValueAssignment entry) {
    return ChangeItemImpl.builder()
        .urn(ENTITY)
        .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
        .recordTemplate(aspect(entry))
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build(retrieverContext.getAspectRetriever());
  }

  private BatchItem patchItem(StructuredPropertiesPatchBuilder patch) {
    return PatchItemImpl.builder()
        .build(
            patch.urn(ENTITY).build(),
            AuditStampUtils.createDefaultAuditStamp(),
            retrieverContext.getAspectRetriever().getEntityRegistry());
  }
}

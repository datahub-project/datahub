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
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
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
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig.EntityAspectName;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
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

  private RetrieverContext retrieverContext;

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
}

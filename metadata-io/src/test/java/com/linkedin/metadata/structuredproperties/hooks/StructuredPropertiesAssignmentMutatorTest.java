package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.events.metadata.ChangeType.UPSERT;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringArrayMap;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import com.linkedin.util.Pair;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class StructuredPropertiesAssignmentMutatorTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();

  /** A urn property allowing the retired type. */
  private static final Urn REFERENCES = UrnUtils.getUrn("urn:li:structuredProperty:references");

  /** A urn property without allowedTypes. */
  private static final Urn ANY_URN = UrnUtils.getUrn("urn:li:structuredProperty:anyUrn");

  /** A string property. */
  private static final Urn NOTES = UrnUtils.getUrn("urn:li:structuredProperty:notes");

  @Test
  public void testSoftDeleteFilter() throws URISyntaxException, CloneNotSupportedException {
    Urn propertyUrnA =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");
    StructuredPropertyDefinition stringPropertyDefA =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));
    StructuredPropertyValueAssignment assignmentA =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrnA)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(0.0)));

    Urn propertyUrnB =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTimeDeleted");
    StructuredPropertyDefinition stringPropertyDefB =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));
    StructuredPropertyValueAssignment assignmentB =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrnB)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(0.0)));

    StructuredPropertiesAssignmentMutator testHook =
        new StructuredPropertiesAssignmentMutator()
            .setConfig(
                AspectPluginConfig.builder()
                    .enabled(true)
                    .className(StructuredPropertiesAssignmentMutator.class.getName())
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName(DATASET_ENTITY_NAME)
                                .aspectName(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME)
                                .build()))
                    .build());

    StructuredProperties expectedAllValues = new StructuredProperties();
    expectedAllValues.setProperties(
        new StructuredPropertyValueAssignmentArray(assignmentA, assignmentB));

    RetrieverContext mockRetrieverContext = mock(RetrieverContext.class);
    when(mockRetrieverContext.getAspectRetriever())
        .thenReturn(
            new MockAspectRetriever(
                Map.of(
                    propertyUrnA,
                    List.of(stringPropertyDefA),
                    propertyUrnB,
                    List.of(stringPropertyDefB))));
    StructuredProperties test = expectedAllValues.copy();
    testHook.readMutation(
        OperationFingerprint.EMPTY,
        TestMCP.ofOneBatchItemDatasetUrn(test, TEST_REGISTRY),
        mockRetrieverContext);
    assertEquals(
        test.getProperties().size(),
        2,
        "Expected all values because all definitions are NOT soft deleted");

    StructuredProperties expectedOneValue = new StructuredProperties();
    expectedOneValue.setProperties(new StructuredPropertyValueAssignmentArray(assignmentA));
    test = expectedAllValues.copy();

    mockRetrieverContext = mock(RetrieverContext.class);
    when(mockRetrieverContext.getAspectRetriever())
        .thenReturn(
            new MockAspectRetriever(
                Map.of(
                    propertyUrnA,
                    List.of(stringPropertyDefA),
                    propertyUrnB,
                    List.of(stringPropertyDefB, new Status().setRemoved(true)))));
    testHook.readMutation(
        OperationFingerprint.EMPTY,
        TestMCP.ofOneBatchItemDatasetUrn(test, TEST_REGISTRY),
        mockRetrieverContext);
    assertEquals(
        test.getProperties().size(), 1, "Expected 1 value because 1 definition is soft deleted");
  }

  @Test
  public void testWriteMutationDropsMissingDefinitionsWithWarning() throws URISyntaxException {
    Urn datasetUrn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    Urn propertyUrnA =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");
    Urn propertyUrnMissing =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.deleted");
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    StructuredProperties properties =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrnA)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create(1.0))),
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrnMissing)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create(2.0)))));

    StructuredPropertiesAssignmentMutator testHook =
        new StructuredPropertiesAssignmentMutator()
            .setDropMissingPropertyValuesWithWarning(true)
            .setConfig(
                AspectPluginConfig.builder()
                    .enabled(true)
                    .className(StructuredPropertiesAssignmentMutator.class.getName())
                    .supportedOperations(List.of("UPSERT"))
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName(DATASET_ENTITY_NAME)
                                .aspectName(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME)
                                .build()))
                    .build());

    RetrieverContext mockRetrieverContext = mock(RetrieverContext.class);
    when(mockRetrieverContext.getAspectRetriever())
        .thenReturn(new MockAspectRetriever(Map.of(propertyUrnA, List.of(definition))));

    ChangeMCP changeMcp =
        TestMCP.builder()
            .changeType(UPSERT)
            .urn(datasetUrn)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build();

    Pair<ChangeMCP, Boolean> result =
        testHook
            .writeMutation(OperationFingerprint.EMPTY, List.of(changeMcp), mockRetrieverContext)
            .findFirst()
            .orElseThrow();

    assertEquals(result.getSecond(), Boolean.TRUE);
    assertEquals(result.getFirst().getAspect(StructuredProperties.class).getProperties().size(), 1);
    assertEquals(
        result
            .getFirst()
            .getAspect(StructuredProperties.class)
            .getProperties()
            .get(0)
            .getPropertyUrn(),
        propertyUrnA);
  }

  @Test
  public void testWriteMutationRejectsWhenNoValidAssignmentsRemain() throws URISyntaxException {
    Urn datasetUrn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    Urn propertyUrnMissing =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.deleted");

    StructuredProperties properties =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrnMissing)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create(1.0)))));

    StructuredPropertiesAssignmentMutator testHook =
        new StructuredPropertiesAssignmentMutator()
            .setDropMissingPropertyValuesWithWarning(true)
            .setConfig(
                AspectPluginConfig.builder()
                    .enabled(true)
                    .className(StructuredPropertiesAssignmentMutator.class.getName())
                    .supportedOperations(List.of("UPSERT"))
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName(DATASET_ENTITY_NAME)
                                .aspectName(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME)
                                .build()))
                    .build());

    RetrieverContext mockRetrieverContext = mock(RetrieverContext.class);
    when(mockRetrieverContext.getAspectRetriever()).thenReturn(new MockAspectRetriever(Map.of()));

    ChangeMCP changeMcp =
        TestMCP.builder()
            .changeType(UPSERT)
            .urn(datasetUrn)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build();

    assertThrows(
        IllegalArgumentException.class,
        () ->
            testHook
                .writeMutation(OperationFingerprint.EMPTY, List.of(changeMcp), mockRetrieverContext)
                .toList());
  }

  /**
   * Once an entity type is retired, a read hides the values of urn properties that are urns of it,
   * and an assignment left without values. A string property's values stay.
   */
  @Test
  public void testReadHidesValuesReferencingRetiredTypes() {
    MockAspectRetriever aspectRetriever = definitions(RetiredNamesForTests.TOMBSTONE);
    StructuredProperties read =
        properties(
            assignment(REFERENCES, DATASET_URN, RETIRED_ENTITY_URN),
            assignment(ANY_URN, RETIRED_ENTITY_URN),
            assignment(NOTES, RETIRED_ENTITY_URN));

    assertEquals(readMutation(read, aspectRetriever), List.of(true));

    assertEquals(
        values(read), Map.of(REFERENCES, List.of(DATASET_URN), NOTES, List.of(RETIRED_ENTITY_URN)));
    verify(aspectRetriever)
        .getLatestAspectObjects(
            any(),
            anySet(),
            eq(Set.of(STATUS_ASPECT_NAME, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)));
  }

  /** A read hides a value whose key holds a retired type (a field of one), as it does the type. */
  @Test
  public void testReadHidesValuesWhoseKeyHoldsARetiredType() {
    MockAspectRetriever aspectRetriever = definitions(RetiredNamesForTests.TOMBSTONE);
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    aspectRetriever.setEntityRegistry(registry);
    String fieldOfRetired = "urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col_a)";
    String fieldOfDataset = "urn:li:schemaField:(" + DATASET_URN + ",col_a)";
    StructuredProperties read = properties(assignment(ANY_URN, fieldOfRetired, fieldOfDataset));

    assertEquals(readMutation(read, aspectRetriever), List.of(true));

    assertEquals(values(read), Map.of(ANY_URN, List.of(fieldOfDataset)));
  }

  /** Without a retired type, or a value of one, a read reads statuses only and changes nothing. */
  @Test
  public void testReadUnchangedWithoutRetiredReferences() throws CloneNotSupportedException {
    Map<RetiredNames, StructuredProperties> reads =
        Map.of(
            RetiredNamesForTests.TOMBSTONE,
            properties(assignment(REFERENCES, DATASET_URN)),
            RetiredNames.EMPTY,
            properties(
                assignment(REFERENCES, RETIRED_ENTITY_URN), assignment(NOTES, RETIRED_ENTITY_URN)));
    for (Map.Entry<RetiredNames, StructuredProperties> entry : reads.entrySet()) {
      MockAspectRetriever aspectRetriever = definitions(entry.getKey());
      StructuredProperties read = entry.getValue();
      StructuredProperties expected = read.copy();

      assertEquals(readMutation(read, aspectRetriever), List.of(false));

      assertEquals(read, expected);
      verify(aspectRetriever)
          .getLatestAspectObjects(any(), anySet(), eq(Set.of(STATUS_ASPECT_NAME)));
    }
  }

  private static List<Boolean> readMutation(
      StructuredProperties read, MockAspectRetriever aspectRetriever) {
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    return new StructuredPropertiesAssignmentMutator()
        .setConfig(
            AspectPluginConfig.builder()
                .enabled(true)
                .className(StructuredPropertiesAssignmentMutator.class.getName())
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATASET_ENTITY_NAME)
                            .aspectName(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build())
        .readMutation(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneBatchItemDatasetUrn(read, TEST_REGISTRY),
            retrieverContext)
        .map(Pair::getSecond)
        .toList();
  }

  /** The three properties' definitions, with the registry retiring {@code retiredNames}. */
  private static MockAspectRetriever definitions(RetiredNames retiredNames) {
    MockAspectRetriever aspectRetriever =
        spy(
            new MockAspectRetriever(
                Map.<Urn, List<RecordTemplate>>of(
                    REFERENCES,
                    List.of(urnProperty(new StringArray("urn:li:entityType:datahub.oldThing"))),
                    ANY_URN,
                    List.of(urnProperty(null)),
                    NOTES,
                    List.of(
                        new StructuredPropertyDefinition()
                            .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))))));
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getRetiredNames()).thenReturn(retiredNames);
    aspectRetriever.setEntityRegistry(registry);
    return aspectRetriever;
  }

  private static StructuredPropertyDefinition urnProperty(StringArray allowedTypes) {
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.urn"));
    return allowedTypes == null
        ? definition
        : definition.setTypeQualifier(new StringArrayMap(Map.of("allowedTypes", allowedTypes)));
  }

  private static StructuredProperties properties(StructuredPropertyValueAssignment... assignments) {
    return new StructuredProperties()
        .setProperties(new StructuredPropertyValueAssignmentArray(Arrays.asList(assignments)));
  }

  private static StructuredPropertyValueAssignment assignment(Urn property, String... values) {
    return new StructuredPropertyValueAssignment()
        .setPropertyUrn(property)
        .setValues(
            new PrimitivePropertyValueArray(
                Arrays.stream(values).map(PrimitivePropertyValue::create).toList()));
  }

  private static Map<Urn, List<String>> values(StructuredProperties properties) {
    return properties.getProperties().stream()
        .collect(
            Collectors.toMap(
                StructuredPropertyValueAssignment::getPropertyUrn,
                assignment ->
                    assignment.getValues().stream()
                        .map(PrimitivePropertyValue::getString)
                        .toList()));
  }
}

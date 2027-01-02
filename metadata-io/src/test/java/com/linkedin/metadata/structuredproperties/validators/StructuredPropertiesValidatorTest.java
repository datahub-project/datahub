package com.linkedin.metadata.structuredproperties.validators;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.DataPlatformInstance;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.builder.StructuredPropertiesPatchBuilder;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import com.linkedin.metadata.aspect.patch.template.common.StructuredPropertiesTemplate;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.structuredproperties.validation.StructuredPropertiesValidator;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.PropertyValue;
import com.linkedin.structured.PropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class StructuredPropertiesValidatorTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();
  private static final OperationContext TEST_OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private static final Urn TEST_DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:datahub,Test,PROD)");

  @Test
  public void testValidateAspectNumberUpsert() throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");

    StructuredPropertyDefinition numberPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create(30.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(60.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(90.0)))));

    StructuredPropertyValueAssignment assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)));
    StructuredProperties numberPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(assignment));

    boolean isValid =
        StructuredPropertiesValidator.validateProposedUpserts(
                    OperationFingerprint.EMPTY,
                    TestMCP.ofOneUpsertItemDatasetUrn(numberPayload, TEST_REGISTRY),
                    new MockAspectRetriever(propertyUrn, numberPropertyDef))
                .count()
            == 0;
    Assert.assertTrue(isValid);

    assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(
                Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime"))
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(0.0)));
    numberPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(assignment));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(numberPayload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, numberPropertyDef))
            .count(),
        1,
        "Should have raised exception for disallowed value 0.0");

    // Assign string value to number property
    StructuredPropertyValueAssignment stringAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(
                Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime"))
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create("hello")));
    StructuredProperties stringPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(stringAssignment));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(stringPayload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, numberPropertyDef))
            .count(),
        2,
        "Should have raised exception for mis-matched types `string` vs `number` && `hello` is not a valid value of [90.0, 30.0, 60.0]");
  }

  @Test
  public void testValidateAspectDateUpsert() throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");

    // Assign string value
    StructuredPropertyValueAssignment stringAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(
                Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime"))
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create("hello")));
    StructuredProperties stringPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(stringAssignment));

    // Assign invalid date
    StructuredPropertyDefinition datePropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.date"));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(stringPayload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, datePropertyDef))
            .count(),
        1,
        "Should have raised exception for mis-matched types");

    // Assign valid date
    StructuredPropertyValueAssignment dateAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(
                new PrimitivePropertyValueArray(PrimitivePropertyValue.create("2023-10-24")));
    StructuredProperties datePayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(dateAssignment));

    boolean isValid =
        StructuredPropertiesValidator.validateProposedUpserts(
                    OperationFingerprint.EMPTY,
                    TestMCP.ofOneUpsertItemDatasetUrn(datePayload, TEST_REGISTRY),
                    new MockAspectRetriever(propertyUrn, datePropertyDef))
                .count()
            == 0;
    Assert.assertTrue(isValid);
  }

  @Test
  public void testValidateAspectStringUpsert() throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");

    // Assign string value
    StructuredPropertyValueAssignment stringAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create("hello")));
    StructuredProperties stringPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(stringAssignment));

    // Assign date
    StructuredPropertyValueAssignment dateAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(
                new PrimitivePropertyValueArray(PrimitivePropertyValue.create("2023-10-24")));
    StructuredProperties datePayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(dateAssignment));

    // Assign number
    StructuredPropertyValueAssignment assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)));
    StructuredProperties numberPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(assignment));

    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create("hello")),
                        new PropertyValue()
                            .setValue(PrimitivePropertyValue.create("2023-10-24")))));

    // Valid strings (both the date value and "hello" are valid)

    boolean isValid =
        StructuredPropertiesValidator.validateProposedUpserts(
                    OperationFingerprint.EMPTY,
                    TestMCP.ofOneUpsertItemDatasetUrn(stringPayload, TEST_REGISTRY),
                    new MockAspectRetriever(propertyUrn, stringPropertyDef))
                .count()
            == 0;
    Assert.assertTrue(isValid);
    isValid =
        StructuredPropertiesValidator.validateProposedUpserts(
                    OperationFingerprint.EMPTY,
                    TestMCP.ofOneUpsertItemDatasetUrn(datePayload, TEST_REGISTRY),
                    new MockAspectRetriever(propertyUrn, stringPropertyDef))
                .count()
            == 0;
    Assert.assertTrue(isValid);

    // Invalid: assign a number to the string property
    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(numberPayload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef))
            .count(),
        2,
        "Should have raised exception for mis-matched types. The double 30.0 is not a `string` && not one of the allowed types `2023-10-24` or `hello`");

    // Invalid allowedValue

    assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create("not hello")));
    stringPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(assignment));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(stringPayload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef))
            .count(),
        1,
        "Should have raised exception for disallowed value `not hello`");
  }

  @Test
  public void testValidateSoftDeletedUpsert() throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");

    StructuredPropertyDefinition numberPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create(30.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(60.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(90.0)))));

    StructuredPropertyValueAssignment assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)));
    StructuredProperties numberPayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(assignment));

    boolean isValid =
        StructuredPropertiesValidator.validateProposedUpserts(
                    OperationFingerprint.EMPTY,
                    TestMCP.ofOneUpsertItemDatasetUrn(numberPayload, TEST_REGISTRY),
                    new MockAspectRetriever(propertyUrn, numberPropertyDef))
                .count()
            == 0;
    Assert.assertTrue(isValid);

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(numberPayload, TEST_REGISTRY),
                new MockAspectRetriever(
                    propertyUrn, numberPropertyDef, new Status().setRemoved(true)))
            .count(),
        1,
        "Should have raised exception for soft deleted definition");
  }

  @Test
  public void testValidateImmutableMutation() throws URISyntaxException {
    Urn mutablePropertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.mutableProperty");
    StructuredPropertyDefinition mutablePropertyDef =
        new StructuredPropertyDefinition()
            .setImmutable(false)
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create(30.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(60.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(90.0)))));
    StructuredPropertyValueAssignment mutableAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(mutablePropertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)));
    StructuredProperties mutablePayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(mutableAssignment));

    Urn immutablePropertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.immutableProperty");
    StructuredPropertyDefinition immutablePropertyDef =
        new StructuredPropertyDefinition()
            .setImmutable(true)
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create(30.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(60.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(90.0)))));
    StructuredPropertyValueAssignment immutableAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(immutablePropertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)));
    StructuredProperties immutablePayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(immutableAssignment));

    // No previous values for either
    boolean noPreviousValid =
        StructuredPropertiesValidator.validateImmutable(
                    OperationFingerprint.EMPTY,
                    Stream.concat(
                            TestMCP.ofOneMCP(TEST_DATASET_URN, null, mutablePayload, TEST_REGISTRY)
                                .stream(),
                            TestMCP.ofOneMCP(
                                TEST_DATASET_URN, null, immutablePayload, TEST_REGISTRY)
                                .stream())
                        .collect(Collectors.toSet()),
                    new MockAspectRetriever(
                        Map.of(
                            mutablePropertyUrn,
                            List.of(mutablePropertyDef),
                            immutablePropertyUrn,
                            List.of(immutablePropertyDef))))
                .count()
            == 0;
    Assert.assertTrue(noPreviousValid);

    // Unchanged values of previous (no issues with immutability)
    boolean noChangeValid =
        StructuredPropertiesValidator.validateImmutable(
                    OperationFingerprint.EMPTY,
                    Stream.concat(
                            TestMCP.ofOneMCP(
                                TEST_DATASET_URN, mutablePayload, mutablePayload, TEST_REGISTRY)
                                .stream(),
                            TestMCP.ofOneMCP(
                                TEST_DATASET_URN, immutablePayload, immutablePayload, TEST_REGISTRY)
                                .stream())
                        .collect(Collectors.toSet()),
                    new MockAspectRetriever(
                        Map.of(
                            mutablePropertyUrn,
                            List.of(mutablePropertyDef),
                            immutablePropertyUrn,
                            List.of(immutablePropertyDef))))
                .count()
            == 0;
    Assert.assertTrue(noChangeValid);

    // invalid
    StructuredPropertyValueAssignment immutableAssignment2 =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(immutablePropertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(60.0)));
    StructuredProperties immutablePayload2 =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(immutableAssignment2));

    List<AspectValidationException> exceptions =
        StructuredPropertiesValidator.validateImmutable(
                OperationFingerprint.EMPTY,
                Stream.concat(
                        TestMCP.ofOneMCP(
                            TEST_DATASET_URN, mutablePayload, mutablePayload, TEST_REGISTRY)
                            .stream(),
                        TestMCP.ofOneMCP(
                            TEST_DATASET_URN, immutablePayload, immutablePayload2, TEST_REGISTRY)
                            .stream())
                    .collect(Collectors.toSet()),
                new MockAspectRetriever(
                    Map.of(
                        mutablePropertyUrn,
                        List.of(mutablePropertyDef),
                        immutablePropertyUrn,
                        List.of(immutablePropertyDef))))
            .collect(Collectors.toList());

    Assert.assertEquals(exceptions.size(), 1, "Expected rejected mutation of immutable property.");
    Assert.assertEquals(exceptions.get(0).getAspectGroup().getKey(), TEST_DATASET_URN);
    Assert.assertTrue(
        exceptions.get(0).getMessage().contains("Cannot mutate an immutable property"));
  }

  @Test
  public void testValidateImmutableDelete() throws URISyntaxException {
    final StructuredProperties emptyProperties =
        new StructuredProperties().setProperties(new StructuredPropertyValueAssignmentArray());

    Urn mutablePropertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.mutableProperty");
    StructuredPropertyDefinition mutablePropertyDef =
        new StructuredPropertyDefinition()
            .setImmutable(false)
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create(30.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(60.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(90.0)))));
    StructuredPropertyValueAssignment mutableAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(mutablePropertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)));
    StructuredProperties mutablePayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(mutableAssignment));

    Urn immutablePropertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.immutableProperty");
    StructuredPropertyDefinition immutablePropertyDef =
        new StructuredPropertyDefinition()
            .setImmutable(true)
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create(30.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(60.0)),
                        new PropertyValue().setValue(PrimitivePropertyValue.create(90.0)))));
    StructuredPropertyValueAssignment immutableAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(immutablePropertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)));
    StructuredProperties immutablePayload =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(immutableAssignment));

    // Delete mutable, Delete with no-op for immutable allowed
    boolean noPreviousValid =
        StructuredPropertiesValidator.validateImmutable(
                    OperationFingerprint.EMPTY,
                    Stream.concat(
                            TestMCP.ofOneMCP(
                                TEST_DATASET_URN, mutablePayload, emptyProperties, TEST_REGISTRY)
                                .stream(),
                            TestMCP.ofOneMCP(
                                TEST_DATASET_URN, immutablePayload, immutablePayload, TEST_REGISTRY)
                                .stream())
                        // set to DELETE
                        .map(i -> ((TestMCP) i).toBuilder().changeType(ChangeType.DELETE).build())
                        .collect(Collectors.toSet()),
                    new MockAspectRetriever(
                        Map.of(
                            mutablePropertyUrn,
                            List.of(mutablePropertyDef),
                            immutablePropertyUrn,
                            List.of(immutablePropertyDef))))
                .count()
            == 0;
    Assert.assertTrue(noPreviousValid);

    // invalid (delete of mutable allowed, delete of immutable denied)
    List<AspectValidationException> exceptions =
        StructuredPropertiesValidator.validateImmutable(
                OperationFingerprint.EMPTY,
                Stream.concat(
                        TestMCP.ofOneMCP(
                            TEST_DATASET_URN, mutablePayload, emptyProperties, TEST_REGISTRY)
                            .stream(),
                        TestMCP.ofOneMCP(
                            TEST_DATASET_URN, immutablePayload, emptyProperties, TEST_REGISTRY)
                            .stream())
                    // set to DELETE
                    .map(i -> ((TestMCP) i).toBuilder().changeType(ChangeType.DELETE).build())
                    .collect(Collectors.toSet()),
                new MockAspectRetriever(
                    Map.of(
                        mutablePropertyUrn,
                        List.of(mutablePropertyDef),
                        immutablePropertyUrn,
                        List.of(immutablePropertyDef))))
            .collect(Collectors.toList());

    Assert.assertEquals(exceptions.size(), 1, "Expected rejected delete of immutable property.");
    Assert.assertEquals(exceptions.get(0).getAspectGroup().getKey(), TEST_DATASET_URN);
    Assert.assertTrue(
        exceptions.get(0).getMessage().contains("Cannot delete an immutable property"));
  }

  @Test
  public void testValidateImmutableDeleteWithoutNewAspect() throws URISyntaxException {
    Urn mutablePropertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.mutableProperty");
    StructuredPropertyDefinition mutablePropertyDef =
        new StructuredPropertyDefinition()
            .setImmutable(false)
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"));
    StructuredProperties mutablePayload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(mutablePropertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)))));

    Urn immutablePropertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.immutableProperty");
    StructuredPropertyDefinition immutablePropertyDef =
        new StructuredPropertyDefinition()
            .setImmutable(true)
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"));
    StructuredProperties immutablePayload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(immutablePropertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create(30.0)))));

    MockAspectRetriever retriever =
        new MockAspectRetriever(
            Map.of(
                mutablePropertyUrn,
                List.of(mutablePropertyDef),
                immutablePropertyUrn,
                List.of(immutablePropertyDef)));

    // DeleteItemImpl carries no record template; rollback paths load no previous aspect
    List<AspectValidationException> noPrevious =
        StructuredPropertiesValidator.validateImmutable(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(TEST_DATASET_URN, immutablePayload, TEST_REGISTRY).stream()
                    .map(StructuredPropertiesValidatorTest::asDeleteItem)
                    .collect(Collectors.toSet()),
                retriever)
            .collect(Collectors.toList());
    Assert.assertTrue(noPrevious.isEmpty(), "Delete without previous aspect must not fail");

    List<AspectValidationException> withPrevious =
        StructuredPropertiesValidator.validateImmutable(
                OperationFingerprint.EMPTY,
                Stream.concat(
                        TestMCP.ofOneMCP(
                            UrnUtils.getUrn(
                                "urn:li:dataset:(urn:li:dataPlatform:hive,mutable,PROD)"),
                            mutablePayload,
                            mutablePayload,
                            TEST_REGISTRY)
                            .stream(),
                        TestMCP.ofOneMCP(
                            TEST_DATASET_URN, immutablePayload, immutablePayload, TEST_REGISTRY)
                            .stream())
                    .map(StructuredPropertiesValidatorTest::asDeleteItem)
                    .collect(Collectors.toSet()),
                retriever)
            .collect(Collectors.toList());
    // Deletes that do load the previous aspect must behave like other delete paths
    Assert.assertTrue(
        withPrevious.isEmpty(), "Aspect delete with previous aspect must not be rejected");
  }

  private static ChangeMCP asDeleteItem(ChangeMCP item) {
    return ((TestMCP) item)
        .toBuilder().changeType(ChangeType.DELETE).recordTemplate(null).systemAspect(null).build();
  }

  @Test
  public void testValidateProposedUpsertsSkipsMissingDefinitionWhenDropEnabled()
      throws URISyntaxException {
    Urn propertyUrnA =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");
    Urn propertyUrnMissing =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.deleted");
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.number"));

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

    long exceptionCount =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(properties, TEST_REGISTRY),
                new MockAspectRetriever(Map.of(propertyUrnA, List.of(definition))),
                true)
            .count();

    Assert.assertEquals(exceptionCount, 0);
  }

  @Test
  public void testValidateProposedUpsertsFailsOnMissingDefinitionWhenDropDisabled()
      throws URISyntaxException {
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

    long exceptionCount =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(properties, TEST_REGISTRY),
                new MockAspectRetriever(Map.of()),
                false)
            .count();

    Assert.assertEquals(exceptionCount, 1);
  }

  @Test
  public void testValidateProposedUpsertsRejectsWhenOnlyMissingDefinitionsWhenDropEnabled()
      throws URISyntaxException {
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

    List<AspectValidationException> exceptions =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(properties, TEST_REGISTRY),
                new MockAspectRetriever(Map.of()),
                true)
            .collect(Collectors.toList());

    Assert.assertEquals(exceptions.size(), 1);
    Assert.assertTrue(
        exceptions.get(0).getMessage().contains("no valid property assignments remain"));
  }

  // A property whose value type only a newer version defines, next to an ordinary one.
  private static final Urn NEW_TYPE_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:newTypeProperty");
  private static final Urn PLAIN_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:plainProperty");

  @DataProvider
  public Object[][] sameBatchDefinitionCases() {
    return new Object[][] {
      // Definition first, drop missing, value type, soft-deleted, expected errors
      {true, true, "number", false, 0},
      {false, true, "number", false, 0},
      {false, false, "number", false, 0},
      {true, true, "string", false, 1},
      {false, true, "number", true, 1},
    };
  }

  @Test(dataProvider = "sameBatchDefinitionCases")
  public void testDefinitionAndAssignmentInSameProposal(
      boolean definitionFirst,
      boolean dropMissing,
      String type,
      boolean removed,
      int expectedErrors) {
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setValueType(UrnUtils.getUrn("urn:li:type:datahub." + type));
    StructuredProperties properties =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(PLAIN_PROPERTY_URN)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create(3.0)))));
    var value =
        TestMCP.ofOneUpsertItem(TEST_DATASET_URN, properties, TEST_REGISTRY).iterator().next();
    var declared =
        TestMCP.ofOneUpsertItem(PLAIN_PROPERTY_URN, definition, TEST_REGISTRY).iterator().next();
    RetrieverContext context = mock(RetrieverContext.class);
    when(context.getAspectRetriever())
        .thenReturn(
            removed
                ? new MockAspectRetriever(
                    PLAIN_PROPERTY_URN, definition, new Status().setRemoved(true))
                : new MockAspectRetriever(Map.of()));
    var validator =
        new StructuredPropertiesValidator()
            .setDropMissingPropertyValuesWithWarning(dropMissing)
            .setConfig(
                AspectPluginConfig.builder()
                    .className(StructuredPropertiesValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT"))
                    .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                    .build());
    var errors =
        validator
            .validateProposed(
                TEST_OP_CONTEXT,
                definitionFirst ? List.of(declared, value) : List.of(value, declared),
                context,
                null)
            .map(AspectValidationException::getMessage)
            .toList();
    assertEquals(errors.size(), expectedErrors, errors.toString());
    assertEquals(properties.getProperties().size(), 1);
    if (removed) {
      Assert.assertTrue(errors.get(0).contains("soft deleted"), errors.toString());
    }
  }

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testUnchangedUnknownTypeAssignmentPassesWhenTolerated() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    long errors =
        validateNextToUnknownType(
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "true"), assignment(PLAIN_PROPERTY_URN, "a")),
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "true"), assignment(PLAIN_PROPERTY_URN, "b")));

    assertEquals(errors, 0);
  }

  @Test
  public void testChangedUnknownTypeAssignmentStillRejected() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    long errors =
        validateNextToUnknownType(
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "true"), assignment(PLAIN_PROPERTY_URN, "a")),
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "false"), assignment(PLAIN_PROPERTY_URN, "a")));

    assertEquals(errors, 1);
  }

  @Test
  public void testAddedUnknownTypeAssignmentStillRejected() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    long errors =
        validateNextToUnknownType(null, properties(assignment(NEW_TYPE_PROPERTY_URN, "true")));

    assertEquals(errors, 1);
  }

  @Test
  public void testUnchangedUnknownTypeAssignmentRejectedWhenNotTolerated() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    long errors =
        validateNextToUnknownType(
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "true"), assignment(PLAIN_PROPERTY_URN, "a")),
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "true"), assignment(PLAIN_PROPERTY_URN, "b")));

    assertEquals(errors, 1);
  }

  /**
   * Validates {@code written} as the server does when the write is proposed: the item carries no
   * previous value, and the stored {@code structuredProperties} of the asset is only reachable
   * through the retriever.
   */
  private static long validateNextToUnknownType(
      @Nullable StructuredProperties stored, StructuredProperties written) {
    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(
        NEW_TYPE_PROPERTY_URN,
        List.of(
            new StructuredPropertyDefinition()
                .setQualifiedName("newTypeProperty")
                .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.boolean"))));
    data.put(
        PLAIN_PROPERTY_URN,
        List.of(
            new StructuredPropertyDefinition()
                .setQualifiedName("plainProperty")
                .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))));
    if (stored != null) {
      data.put(TEST_DATASET_URN, List.of(stored));
    }
    return StructuredPropertiesValidator.validateProposedUpserts(
            null,
            TestMCP.ofOneMCP(TEST_DATASET_URN, null, written, TEST_REGISTRY).stream()
                .map(i -> (com.linkedin.metadata.aspect.batch.BatchItem) i)
                .collect(Collectors.toList()),
            new MockAspectRetriever(data))
        .count();
  }

  @Test
  public void testUnchangedUnknownTypeAssignmentWithZeroTimeStampPasses() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    long errors =
        validateNextToUnknownType(
            properties(
                storedWithZeroTimeStamp(assignment(NEW_TYPE_PROPERTY_URN, "true")),
                assignment(PLAIN_PROPERTY_URN, "a")),
            properties(
                writtenWithZeroTimeStamp(assignment(NEW_TYPE_PROPERTY_URN, "true")),
                assignment(PLAIN_PROPERTY_URN, "b")));

    assertEquals(errors, 0);
  }

  /** A stamp read from storage: JSON parsing leaves {@code time=0} an Integer. */
  private static StructuredPropertyValueAssignment storedWithZeroTimeStamp(
      StructuredPropertyValueAssignment assignment) {
    assignment.data().put("created", new DataMap(Map.of("time", 0, "actor", "urn:li:corpuser:a")));
    return assignment;
  }

  /** The same stamp on a write, where {@code time} is a Long. */
  private static StructuredPropertyValueAssignment writtenWithZeroTimeStamp(
      StructuredPropertyValueAssignment assignment) {
    return assignment.setCreated(
        new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:a")));
  }

  private static StructuredPropertyValueAssignment assignment(Urn propertyUrn, String value) {
    return new StructuredPropertyValueAssignment()
        .setPropertyUrn(propertyUrn)
        .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(value)));
  }

  private static StructuredProperties properties(StructuredPropertyValueAssignment... assignments) {
    return new StructuredProperties()
        .setProperties(new StructuredPropertyValueAssignmentArray(List.of(assignments)));
  }

  @Test
  public void testValidateAllowedPlatforms_noRestriction() throws URISyntaxException {
    // A property with no allowedPlatforms applies to any entity regardless of platform.
    Urn propertyUrn = Urn.createFromString("urn:li:structuredProperty:io.acryl.test.prop");
    StructuredPropertyDefinition def =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("value")))));

    long errors =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, def))
            .count();
    Assert.assertEquals(errors, 0, "Property with no allowedPlatforms should pass for any entity");
  }

  @Test
  public void testValidateAllowedPlatforms_datasetMatchingPlatform() throws URISyntaxException {
    Urn propertyUrn = Urn.createFromString("urn:li:structuredProperty:io.acryl.test.prop");
    Urn platformUrn = UrnUtils.getUrn("urn:li:dataPlatform:datahub");
    // TEST_DATASET_URN uses dataPlatform:datahub — matches the allowedPlatforms list.
    StructuredPropertyDefinition def =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"))
            .setAllowedPlatforms(new UrnArray(List.of(platformUrn)));

    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("value")))));

    DataPlatformInstance dataPlatformInstance = new DataPlatformInstance().setPlatform(platformUrn);

    long errors =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(
                    Map.of(
                        propertyUrn, List.of(def),
                        TEST_DATASET_URN, List.of(dataPlatformInstance))))
            .count();
    Assert.assertEquals(errors, 0, "Dataset on allowed platform should pass");
  }

  @Test
  public void testValidateAllowedPlatforms_datasetWrongPlatform() throws URISyntaxException {
    Urn propertyUrn = Urn.createFromString("urn:li:structuredProperty:io.acryl.test.prop");
    // Property only allows snowflake, but the dataset is on datahub.
    StructuredPropertyDefinition def =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"))
            .setAllowedPlatforms(
                new UrnArray(List.of(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))));

    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("value")))));

    DataPlatformInstance dataPlatformInstance =
        new DataPlatformInstance().setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:datahub"));

    long errors =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(
                    Map.of(
                        propertyUrn, List.of(def),
                        TEST_DATASET_URN, List.of(dataPlatformInstance))))
            .count();
    Assert.assertEquals(errors, 1, "Dataset on disallowed platform should fail");
  }

  @Test
  public void testValidateAllowedPlatforms_schemaFieldMatchingPlatform() throws URISyntaxException {
    // The schemaField URN embeds the parent dataset URN, from which the platform is extracted
    // without any DB lookup.
    Urn propertyUrn = Urn.createFromString("urn:li:structuredProperty:io.acryl.test.prop");
    Urn schemaFieldUrn =
        Urn.createFromString(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:bigquery,myproject.myds,PROD),myField)");

    StructuredPropertyDefinition def =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"))
            .setAllowedPlatforms(
                new UrnArray(List.of(UrnUtils.getUrn("urn:li:dataPlatform:bigquery"))));

    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("value")))));

    // No DataPlatformInstance aspect needed — platform is parsed from the schemaField URN.
    long errors =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItem(schemaFieldUrn, payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, def))
            .count();
    Assert.assertEquals(errors, 0, "SchemaField on allowed platform should pass");
  }

  @Test
  public void testValidateAllowedPlatforms_schemaFieldWrongPlatform() throws URISyntaxException {
    Urn propertyUrn = Urn.createFromString("urn:li:structuredProperty:io.acryl.test.prop");
    // SchemaField is on bigquery, but property only allows snowflake.
    Urn schemaFieldUrn =
        Urn.createFromString(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:bigquery,myproject.myds,PROD),myField)");

    StructuredPropertyDefinition def =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"))
            .setAllowedPlatforms(
                new UrnArray(List.of(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))));

    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("value")))));

    long errors =
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItem(schemaFieldUrn, payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, def))
            .count();
    Assert.assertEquals(errors, 1, "SchemaField on disallowed platform should fail");
  }

  @Test
  public void testValidateAspectStringUpsertRejectsOversizedValue() throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    String oversized = "a".repeat(ESUtils.KEYWORD_MAXLENGTH + 1);
    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create(oversized)))));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef))
            .count(),
        1,
        "Should reject string values larger than Lucene keyword max bytes");
  }

  @Test
  public void testValidateAspectStringUpsertAllowsMaxKeywordBytes() throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    String atLimit = "a".repeat(ESUtils.KEYWORD_MAXLENGTH);
    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create(atLimit)))));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef))
            .count(),
        0,
        "Values exactly at Lucene keyword max bytes should be accepted");
  }

  @Test
  public void testValidateAspectStringUpsertRejectsOversizedMultibyteValue()
      throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    // 'é' is 2 UTF-8 bytes; enough repeats exceed KEYWORD_MAXLENGTH by byte length while char
    // length remains under the limit.
    int charsNeeded = (ESUtils.KEYWORD_MAXLENGTH / 2) + 1;
    String oversized = "é".repeat(charsNeeded);
    Assert.assertTrue(oversized.length() <= ESUtils.KEYWORD_MAXLENGTH);
    Assert.assertTrue(
        oversized.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
            > ESUtils.KEYWORD_MAXLENGTH);

    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create(oversized)))));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef))
            .count(),
        1,
        "Should reject values whose UTF-8 byte length exceeds the keyword limit");
  }

  @Test
  public void testValidateAspectRichTextUpsertRejectsOversizedValue() throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition richTextPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.rich_text"));

    String oversized = "a".repeat(ESUtils.KEYWORD_MAXLENGTH + 1);
    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create(oversized)))));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, richTextPropertyDef))
            .count(),
        1,
        "Should reject rich text values larger than Lucene keyword max bytes");
  }

  @Test
  public void testValidateAspectStringUpsertHonorsConfiguredKeywordMaxLength()
      throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    int configuredMax = 100;
    String atConfiguredLimit = "a".repeat(configuredMax);
    String overConfiguredLimit = "a".repeat(configuredMax + 1);

    StructuredProperties allowedPayload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create(atConfiguredLimit)))));
    StructuredProperties rejectedPayload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create(overConfiguredLimit)))));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(allowedPayload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef),
                false,
                configuredMax)
            .count(),
        0,
        "Values at the configured keyword max length should be accepted");
    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(rejectedPayload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef),
                false,
                configuredMax)
            .count(),
        1,
        "Values over the configured keyword max length should be rejected");
  }

  @Test
  public void testValidateProposedRejectsOversizedPatchAdd() throws Exception {
    // PATCH ADDs are validated at request time by inspecting add ops (not in the DB transaction).
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    GenericJsonPatch.PatchOp addOp = new GenericJsonPatch.PatchOp();
    addOp.setOp("add");
    addOp.setPath("/properties/" + propertyUrn + "/");
    addOp.setValue(
        Map.of(
            "propertyUrn",
            propertyUrn.toString(),
            "values",
            List.of(Map.of("string", "a".repeat(ESUtils.KEYWORD_MAXLENGTH + 1)))));

    GenericJsonPatch.PatchOp removeOp = new GenericJsonPatch.PatchOp();
    removeOp.setOp("remove");
    removeOp.setPath("/properties/" + propertyUrn);
    removeOp.setValue(Map.of());

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .arrayPrimaryKeys(Map.of("properties", List.of("propertyUrn", "attribution␟source")))
            .patch(List.of(removeOp, addOp))
            .build();

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(TEST_DATASET_URN);
    mcp.setEntityType("dataset");
    mcp.setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(
        GenericRecordUtils.serializePatch(genericJsonPatch, TEST_OP_CONTEXT.getObjectMapper()));

    AuditStamp auditStamp =
        new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")).setTime(0L);
    PatchItemImpl patchItem = PatchItemImpl.builder().build(mcp, auditStamp, TEST_REGISTRY);

    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    MockAspectRetriever aspectRetriever = new MockAspectRetriever(propertyUrn, stringPropertyDef);
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);

    StructuredPropertiesValidator validator =
        new StructuredPropertiesValidator()
            .setKeywordMaxLength(ESUtils.KEYWORD_MAXLENGTH)
            .setDropOversizedKeywordValuesFromIndex(false)
            .setConfig(
                AspectPluginConfig.builder()
                    .className(StructuredPropertiesValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT", "PATCH"))
                    .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                    .build());

    assertEquals(
        validator
            .validateProposed(TEST_OP_CONTEXT, List.of(patchItem), retrieverContext, null)
            .count(),
        1,
        "Proposed-time PATCH ADD validation should reject oversized string values");
  }

  @Test
  public void testValidateAspectStringUpsertAllowsOversizedWhenDropFromIndexEnabled()
      throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    String oversized = "a".repeat(ESUtils.KEYWORD_MAXLENGTH + 1);
    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create(oversized)))));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef),
                false,
                ESUtils.KEYWORD_MAXLENGTH,
                true)
            .count(),
        0,
        "Oversized values should be accepted when dropOversizedKeywordValuesFromIndex is true");
  }

  @Test
  public void testValidateProposedAllowsOversizedPatchAddWhenDropFromIndexEnabled()
      throws Exception {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    GenericJsonPatch.PatchOp addOp = new GenericJsonPatch.PatchOp();
    addOp.setOp("add");
    addOp.setPath("/properties/" + propertyUrn + "/");
    addOp.setValue(
        Map.of(
            "propertyUrn",
            propertyUrn.toString(),
            "values",
            List.of(Map.of("string", "a".repeat(ESUtils.KEYWORD_MAXLENGTH + 1)))));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .arrayPrimaryKeys(Map.of("properties", List.of("propertyUrn", "attribution␟source")))
            .patch(List.of(addOp))
            .build();

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(TEST_DATASET_URN);
    mcp.setEntityType("dataset");
    mcp.setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(
        GenericRecordUtils.serializePatch(genericJsonPatch, TEST_OP_CONTEXT.getObjectMapper()));

    AuditStamp auditStamp =
        new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")).setTime(0L);
    PatchItemImpl patchItem = PatchItemImpl.builder().build(mcp, auditStamp, TEST_REGISTRY);

    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    MockAspectRetriever aspectRetriever = new MockAspectRetriever(propertyUrn, stringPropertyDef);
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);

    StructuredPropertiesValidator validator =
        new StructuredPropertiesValidator()
            .setKeywordMaxLength(ESUtils.KEYWORD_MAXLENGTH)
            .setDropOversizedKeywordValuesFromIndex(true)
            .setConfig(
                AspectPluginConfig.builder()
                    .className(StructuredPropertiesValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT", "PATCH"))
                    .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                    .build());

    assertEquals(
        validator
            .validateProposed(TEST_OP_CONTEXT, List.of(patchItem), retrieverContext, null)
            .count(),
        0,
        "Proposed-time PATCH ADD should allow oversized values when dropping from the index");
  }

  @Test
  public void testExtractPatchAddAssignmentsIgnoresRemove() throws Exception {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");

    GenericJsonPatch.PatchOp removeOp = new GenericJsonPatch.PatchOp();
    removeOp.setOp("remove");
    removeOp.setPath("/properties/" + propertyUrn);

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .arrayPrimaryKeys(Map.of("properties", List.of("propertyUrn", "attribution␟source")))
            .patch(List.of(removeOp))
            .build();

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(TEST_DATASET_URN);
    mcp.setEntityType("dataset");
    mcp.setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(
        GenericRecordUtils.serializePatch(genericJsonPatch, TEST_OP_CONTEXT.getObjectMapper()));

    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .build(
                mcp,
                new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")).setTime(0L),
                TEST_REGISTRY);

    assertEquals(
        StructuredPropertiesValidator.extractPatchAddAssignments(
                patchItem, TEST_OP_CONTEXT.getObjectMapper())
            .size(),
        0,
        "REMOVE ops should not produce assignments for value validation");
  }

  /**
   * With alternate MCP validation (the quickstart/docker default, {@code
   * ALTERNATE_MCP_VALIDATION=true}) a patch reaches the proposed hook as a {@link ProposedItem}
   * carrying the raw proposal — not a {@link PatchItemImpl} — so the serialized patch must be read
   * from the MCP payload itself. Routing on the item class silently skips patch validation on every
   * such deployment.
   */
  @Test
  public void testValidateProposedRejectsPatchAddViaProposedItem() throws Exception {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.retentionTime");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"))
            .setAllowedValues(
                new PropertyValueArray(
                    List.of(
                        new PropertyValue().setValue(PrimitivePropertyValue.create("a")),
                        new PropertyValue().setValue(PrimitivePropertyValue.create("b")))));

    GenericJsonPatch.PatchOp addOp = new GenericJsonPatch.PatchOp();
    addOp.setOp("add");
    addOp.setPath("/properties/" + propertyUrn + "/");
    addOp.setValue(
        Map.of("propertyUrn", propertyUrn.toString(), "values", List.of(Map.of("string", "c"))));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .arrayPrimaryKeys(Map.of("properties", List.of("propertyUrn", "attribution␟source")))
            .patch(List.of(addOp))
            .build();

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(TEST_DATASET_URN);
    mcp.setEntityType("dataset");
    mcp.setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(
        GenericRecordUtils.serializePatch(genericJsonPatch, TEST_OP_CONTEXT.getObjectMapper()));

    ProposedItem proposedItem =
        ProposedItem.builder()
            .build(
                mcp,
                new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")).setTime(0L),
                TEST_REGISTRY);

    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    MockAspectRetriever aspectRetriever = new MockAspectRetriever(propertyUrn, stringPropertyDef);
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);

    StructuredPropertiesValidator validator =
        new StructuredPropertiesValidator()
            .setKeywordMaxLength(ESUtils.KEYWORD_MAXLENGTH)
            .setDropOversizedKeywordValuesFromIndex(false)
            .setConfig(
                AspectPluginConfig.builder()
                    .className(StructuredPropertiesValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT", "PATCH"))
                    .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                    .build());

    assertEquals(
        validator
            .validateProposed(TEST_OP_CONTEXT, List.of(proposedItem), retrieverContext, null)
            .count(),
        1,
        "A ProposedItem patch ADD with a disallowed value must be rejected at request time");
  }

  @Test
  public void testValidateAspectTreatsNonPositiveKeywordMaxLengthAsLuceneDefault()
      throws URISyntaxException {
    Urn propertyUrn =
        Urn.createFromString("urn:li:structuredProperty:io.acryl.privacy.vendorDetails");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));

    StructuredProperties payload =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create("ok")))));

    assertEquals(
        StructuredPropertiesValidator.validateProposedUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItemDatasetUrn(payload, TEST_REGISTRY),
                new MockAspectRetriever(propertyUrn, stringPropertyDef),
                false,
                0,
                false)
            .count(),
        0,
        "Non-positive keywordMaxLength should resolve to ESUtils.KEYWORD_MAXLENGTH");
  }

  @Test
  public void testPatchOverAnotherSourcesValuePassesOnlyWhenKeyedOnTheProperty() throws Exception {
    Urn propertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:this_already_exists");
    StructuredPropertyDefinition stringPropertyDef =
        new StructuredPropertyDefinition()
            .setValueType(Urn.createFromString("urn:li:type:datahub.string"));
    StructuredProperties stored =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(propertyUrn)
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("set-earlier")))
                        .setAttribution(
                            new MetadataAttribution()
                                .setSource(UrnUtils.getUrn("urn:li:dataHubAction:classifier"))
                                .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
                                .setTime(0L))));

    // The builder keys the write on the property urn alone, so the merge replaces the stored
    // value assignment and the result passes validation.
    GenericJsonPatch builderPatch =
        new StructuredPropertiesPatchBuilder()
            .urn(TEST_DATASET_URN)
            .setStringProperty(propertyUrn, "foo")
            .getJsonPatch();
    StructuredProperties replaced = merge(stored, builderPatch);
    assertEquals(replaced.getProperties().size(), 1);
    assertEquals(replaced.getProperties().get(0).getValues().get(0).getString(), "foo");
    assertEquals(validate(replaced, propertyUrn, stringPropertyDef), 0L);

    // A key that also holds the source does not match a value written by another source: the
    // merge adds a second value assignment for the property, which the validator rejects.
    GenericJsonPatch.PatchOp addOp = new GenericJsonPatch.PatchOp();
    addOp.setOp("add");
    addOp.setPath("/properties/" + propertyUrn + "/");
    addOp.setValue(
        Map.of("propertyUrn", propertyUrn.toString(), "values", List.of(Map.of("string", "foo"))));
    GenericJsonPatch sourceKeyedPatch =
        GenericJsonPatch.builder()
            .patch(List.of(addOp))
            .arrayPrimaryKeys(
                Map.of("properties", List.of("propertyUrn", "attribution\u241fsource")))
            .build();
    StructuredProperties duplicated = merge(stored, sourceKeyedPatch);
    assertEquals(duplicated.getProperties().size(), 2);
    Assert.assertTrue(validate(duplicated, propertyUrn, stringPropertyDef) > 0);
  }

  private static StructuredProperties merge(StructuredProperties stored, GenericJsonPatch patch)
      throws Exception {
    return GenericPatchTemplate.<StructuredProperties>builder()
        .genericJsonPatch(patch)
        .templateType(StructuredProperties.class)
        .templateDefault(new StructuredPropertiesTemplate().getDefault())
        .build()
        .applyPatch(stored.copy());
  }

  private static long validate(
      StructuredProperties merged, Urn propertyUrn, StructuredPropertyDefinition definition)
      throws URISyntaxException {
    return StructuredPropertiesValidator.validateProposedUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItemDatasetUrn(merged, TEST_REGISTRY),
            new MockAspectRetriever(propertyUrn, definition))
        .count();
  }

  /** Each kind of tolerance on its own, to check a fallback follows its own switch only. */
  @DataProvider(name = "singleSwitchHandlings")
  public static Object[][] singleSwitchHandlings() {
    return new Object[][] {
      {TolerantHandling.of(true, false, entityType -> true)},
      {TolerantHandling.of(false, true, entityType -> true)},
    };
  }

  @Test(dataProvider = "singleSwitchHandlings")
  public void testUnchangedUnknownTypeAssignmentFollowsTheEntityAspectSwitch(
      UnknownDataHandling handling) {
    UnknownDataHandlingsForTests.use(handling);

    long errors =
        validateNextToUnknownType(
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "true"), assignment(PLAIN_PROPERTY_URN, "a")),
            properties(
                assignment(NEW_TYPE_PROPERTY_URN, "true"), assignment(PLAIN_PROPERTY_URN, "b")));

    assertEquals(errors, handling.toleratesUnknownEntityAspect() ? 0 : 1);
  }
}

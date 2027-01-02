package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringArrayMap;
import com.linkedin.dataset.ViewProperties;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownEntityUrnStripper;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredEntityReferenceValidatorTest {

  private static final Urn DATASET = UrnUtils.getUrn(DATASET_URN);
  private static final String USER = "urn:li:corpuser:datahub";
  private static final String OTHER_RETIRED_URN = "urn:li:oldThing:retired-2";
  private static final String NESTED_RETIRED_URN =
      "urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col_a)";

  /** A urn property allowing the retired type. */
  private static final Urn REFERENCES = UrnUtils.getUrn("urn:li:structuredProperty:references");

  /** A string property. */
  private static final Urn NOTES = UrnUtils.getUrn("urn:li:structuredProperty:notes");

  /** A urn property allowing datasets only. */
  private static final Urn DATASETS = UrnUtils.getUrn("urn:li:structuredProperty:datasets");

  /** A urn property allowing schema fields. */
  private static final Urn FIELDS = UrnUtils.getUrn("urn:li:structuredProperty:fields");

  private static final Map<Urn, StructuredPropertyDefinition> DEFINITIONS =
      Map.of(
          REFERENCES,
          urnProperty("urn:li:entityType:datahub.oldThing", "urn:li:entityType:datahub.dataset"),
          NOTES,
          new StructuredPropertyDefinition()
              .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string")),
          DATASETS,
          urnProperty("urn:li:entityType:datahub.dataset"),
          FIELDS,
          urnProperty("urn:li:entityType:datahub.schemaField"));

  private EntityRegistry registry;
  private AspectRetriever aspectRetriever;
  private RetrieverContext retrieverContext;
  private RetiredEntityReferenceValidator validator;

  @BeforeMethod
  public void setup() {
    registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    when(aspectRetriever.getLatestAspectObjects(any(), anySet(), anySet()))
        .thenAnswer(
            call -> {
              Set<Urn> urns = call.getArgument(1);
              return urns.stream()
                  .filter(DEFINITIONS::containsKey)
                  .collect(
                      Collectors.toMap(
                          Function.identity(),
                          urn ->
                              Map.of(
                                  STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                                  new Aspect(DEFINITIONS.get(urn).data()))));
            });
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    validator =
        new RetiredEntityReferenceValidator()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(RetiredEntityReferenceValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(
                        List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "PATCH"))
                    .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                    .build());
  }

  @Test
  public void testAddedReferenceRejected() {
    List<AspectValidationException> errors =
        preCommit(ownership(USER), ownership(USER, RETIRED_ENTITY_URN));

    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).getMessage().contains(RETIRED_ENTITY_URN), errors.toString());
  }

  @Test
  public void testReferenceInNewAspectRejected() {
    assertEquals(preCommit(null, ownership(USER, RETIRED_ENTITY_URN)).size(), 1);
  }

  @Test
  public void testStoredReferenceKept() {
    assertEquals(
        preCommit(
                ownership(USER, RETIRED_ENTITY_URN),
                ownership(RETIRED_ENTITY_URN, USER, "urn:li:corpuser:other"))
            .size(),
        0);
  }

  @Test
  public void testStoredReferenceRemoved() {
    assertEquals(preCommit(ownership(USER, RETIRED_ENTITY_URN), ownership(USER)).size(), 0);
  }

  @Test
  public void testReplacingStoredReferenceWithAnotherRejected() {
    List<AspectValidationException> errors =
        preCommit(ownership(USER, RETIRED_ENTITY_URN), ownership(USER, OTHER_RETIRED_URN));

    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).getMessage().contains(OTHER_RETIRED_URN), errors.toString());
  }

  /** A urn of a registered type nesting a urn of a retired type in its key references it too. */
  @Test
  public void testNestedReference() {
    assertEquals(preCommit(ownership(USER), ownership(USER, NESTED_RETIRED_URN)).size(), 1);
    assertEquals(
        preCommit(ownership(NESTED_RETIRED_URN), ownership(USER, NESTED_RETIRED_URN)).size(), 0);
  }

  /** The urn validation of the write, not this validator, decides urns of unretired types. */
  @Test
  public void testOtherUnknownTypesLeftToUrnValidation() {
    assertEquals(preCommit(ownership(USER), ownership(USER, "urn:li:neverRegistered:x")).size(), 0);
  }

  @Test
  public void testNothingCheckedWhenNoEntityTypeIsRetired() {
    doReturn(RetiredNames.EMPTY).when(registry).getRetiredNames();

    assertEquals(preCommit(ownership(USER), ownership(USER, RETIRED_ENTITY_URN)).size(), 0);
  }

  @Test
  public void testStructuredPropertyValueAdded() {
    List<AspectValidationException> errors =
        preCommit(
            properties(REFERENCES, DATASET_URN),
            properties(REFERENCES, DATASET_URN, RETIRED_ENTITY_URN));

    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).getMessage().contains(RETIRED_ENTITY_URN), errors.toString());
    assertEquals(preCommit(null, properties(REFERENCES, RETIRED_ENTITY_URN)).size(), 1);
  }

  @Test
  public void testStoredStructuredPropertyValueKeptAndRemoved() {
    assertEquals(
        preCommit(
                properties(REFERENCES, RETIRED_ENTITY_URN),
                properties(REFERENCES, RETIRED_ENTITY_URN, DATASET_URN))
            .size(),
        0);
    assertEquals(
        preCommit(
                properties(REFERENCES, RETIRED_ENTITY_URN, DATASET_URN),
                properties(REFERENCES, DATASET_URN))
            .size(),
        0);
  }

  /** A value whose key holds a retired type (a field of one) references it, as the type does. */
  @Test
  public void testStructuredPropertyValueWhoseKeyHoldsARetiredType() {
    String fieldOfDataset = "urn:li:schemaField:(" + DATASET_URN + ",col_a)";

    List<AspectValidationException> errors =
        preCommit(
            properties(FIELDS, fieldOfDataset),
            properties(FIELDS, fieldOfDataset, NESTED_RETIRED_URN));
    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).getMessage().contains(NESTED_RETIRED_URN), errors.toString());
    assertEquals(
        preCommit(
                properties(FIELDS, NESTED_RETIRED_URN),
                properties(FIELDS, NESTED_RETIRED_URN, fieldOfDataset))
            .size(),
        0);
    assertEquals(preCommit(null, properties(FIELDS, fieldOfDataset)).size(), 0);
  }

  /** A string property's text that reads like a urn references nothing. */
  @Test
  public void testStringPropertyValueAllowed() {
    assertEquals(preCommit(null, properties(NOTES, RETIRED_ENTITY_URN)).size(), 0);
  }

  /** A urn of a type its property doesn't allow is left to the structured property validation. */
  @Test
  public void testValueOfTypeNotAllowedLeftToStructuredPropertyValidation() {
    assertEquals(preCommit(null, properties(DATASETS, RETIRED_ENTITY_URN)).size(), 0);
  }

  /** Definitions are read once a batch, and only when a value may reference a retired type. */
  @Test
  public void testDefinitionsReadOncePerBatch() {
    List<AspectValidationException> errors =
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY,
                List.<ChangeMCP>of(
                    item(null, properties(REFERENCES, RETIRED_ENTITY_URN)),
                    item(properties(NOTES, OTHER_RETIRED_URN), properties(DATASETS, DATASET_URN)),
                    item(null, ownership(USER))),
                retrieverContext)
            .collect(Collectors.toList());

    assertEquals(errors.size(), 1, errors.toString());
    verify(aspectRetriever, times(1)).getLatestAspectObjects(any(), anySet(), anySet());

    preCommit(properties(REFERENCES, DATASET_URN), properties(REFERENCES, DATASET_URN, USER));
    verify(aspectRetriever, times(1)).getLatestAspectObjects(any(), anySet(), anySet());
  }

  @Test
  public void testAspectWithoutUrnFieldsSkipped() {
    ViewProperties properties =
        new ViewProperties()
            .setMaterialized(false)
            .setViewLanguage("SQL")
            .setViewLogic(RETIRED_ENTITY_URN);
    assertFalse(UnknownEntityUrnStripper.holdsUrn(properties.schema()));

    assertEquals(preCommit(null, properties).size(), 0);
  }

  @Test
  public void testAspectWithUrnFieldStillChecked() {
    assertTrue(UnknownEntityUrnStripper.holdsUrn(new Ownership().schema()));

    assertEquals(
        preCommit(new Ownership().setOwners(new OwnerArray()), ownership(RETIRED_ENTITY_URN))
            .size(),
        1);
  }

  @Test
  public void testNotCheckedAtRequestStage() {
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                List.of(item(null, ownership(USER, RETIRED_ENTITY_URN))),
                retrieverContext,
                null)
            .count(),
        0);
  }

  private List<AspectValidationException> preCommit(
      @Nullable RecordTemplate previous, RecordTemplate written) {
    return validator
        .validatePreCommit(
            OperationFingerprint.EMPTY,
            List.<ChangeMCP>of(item(previous, written)),
            retrieverContext)
        .collect(Collectors.toList());
  }

  private TestMCP item(@Nullable RecordTemplate previous, RecordTemplate written) {
    SystemAspect previousSystemAspect = null;
    if (previous != null) {
      previousSystemAspect = mock(SystemAspect.class);
      when(previousSystemAspect.getRecordTemplate()).thenReturn(previous);
    }
    String aspectName =
        ((DataMap) written.schema().getProperties().get("Aspect")).getString("name");
    return TestMCP.builder()
        .changeType(ChangeType.UPSERT)
        .urn(DATASET)
        .entitySpec(registry.getEntitySpec(DATASET.getEntityType()))
        .aspectSpec(registry.getEntitySpec(DATASET.getEntityType()).getAspectSpec(aspectName))
        .recordTemplate(written)
        .previousSystemAspect(previousSystemAspect)
        .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.UPSERT))
        .build();
  }

  /** One property's values. */
  private static StructuredProperties properties(Urn property, String... values) {
    return new StructuredProperties()
        .setProperties(
            new StructuredPropertyValueAssignmentArray(
                new StructuredPropertyValueAssignment()
                    .setPropertyUrn(property)
                    .setValues(
                        new PrimitivePropertyValueArray(
                            Arrays.stream(values).map(PrimitivePropertyValue::create).toList()))));
  }

  private static StructuredPropertyDefinition urnProperty(String... allowedTypes) {
    return new StructuredPropertyDefinition()
        .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.urn"))
        .setTypeQualifier(
            new StringArrayMap(Map.of("allowedTypes", new StringArray(List.of(allowedTypes)))));
  }

  private static Ownership ownership(String... owners) {
    OwnerArray array = new OwnerArray();
    for (String owner : owners) {
      array.add(new Owner().setOwner(UrnUtils.getUrn(owner)).setType(OwnershipType.DATAOWNER));
    }
    return new Ownership().setOwners(array);
  }
}

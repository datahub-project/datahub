package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATAHUB_POLICY_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringArrayMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PropertyValue;
import com.linkedin.structured.PropertyValueArray;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredEntityTypeNameValidatorTest {

  private static final Urn POLICY = UrnUtils.getUrn("urn:li:dataHubPolicy:retired-names");
  private static final Urn PROPERTY = UrnUtils.getUrn("urn:li:structuredProperty:retired.names");
  private static final String RETIRED_TYPE = RetiredNamesForTests.RETIRED_ENTITY_TYPE;
  private static final String RETIRED_TYPE_URN = "urn:li:entityType:datahub." + RETIRED_TYPE;
  private static final String DATASET_TYPE_URN = "urn:li:entityType:datahub.dataset";

  private EntityRegistry registry;
  private RetrieverContext retrieverContext;
  private RetiredEntityTypeNameValidator validator;

  @BeforeMethod
  public void setup() {
    setupRegistry();
    validator =
        new RetiredEntityTypeNameValidator()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(RetiredEntityTypeNameValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(
                        List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "PATCH"))
                    .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                    .build());
  }

  @Test
  public void testTypeCriteriaAdded() {
    for (String field : List.of("TYPE", "RESOURCE_TYPE", "type")) {
      List<AspectValidationException> errors =
          preCommit(
              policy(r -> r.setFilter(filter(criterion("TYPE", "dataset")))),
              policy(r -> r.setFilter(filter(criterion(field, "dataset", RETIRED_TYPE)))));
      assertEquals(errors.size(), 1, field);
      assertTrue(errors.get(0).getMessage().contains("/resources/filter"), errors.toString());
    }
  }

  @Test
  public void testUrnCriteriaAdded() {
    for (PolicyMatchCriterion criterion :
        List.of(
            criterion("URN", RETIRED_ENTITY_URN),
            criterion("RESOURCE_URN", RETIRED_ENTITY_URN),
            criterion("URN", "urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col_a)"),
            criterion("URN", "urn:li:" + RETIRED_TYPE + ":")
                .setCondition(PolicyMatchCondition.STARTS_WITH))) {
      assertEquals(
          preCommit(null, policy(r -> r.setFilter(filter(criterion)))).size(),
          1,
          criterion.toString());
    }
  }

  @Test
  public void testPrivilegeConstraintsAdded() {
    List<AspectValidationException> errors =
        preCommit(
            policy(r -> r.setPrivilegeConstraints(filter(criterion("TYPE", "dataset")))),
            policy(r -> r.setPrivilegeConstraints(filter(criterion("TYPE", RETIRED_TYPE)))));

    assertEquals(errors.size(), 1);
    assertTrue(
        errors.get(0).getMessage().contains("/resources/privilegeConstraints"), errors.toString());
  }

  /** A filter and the privilege constraints are separate fields. */
  @Test
  public void testStoredTypeMovedToAnotherFilterRejected() {
    assertEquals(
        preCommit(
                policy(r -> r.setFilter(filter(criterion("TYPE", RETIRED_TYPE)))),
                policy(r -> r.setPrivilegeConstraints(filter(criterion("TYPE", RETIRED_TYPE)))))
            .size(),
        1);
  }

  @Test
  public void testLegacyResourceFieldsAdded() {
    assertEquals(preCommit(null, policy(r -> r.setType(RETIRED_TYPE))).size(), 1);
    assertEquals(
        preCommit(null, policy(r -> r.setResources(new StringArray(RETIRED_ENTITY_URN)))).size(),
        1);
  }

  /** Each stored name is kept, even spelled in another case, while another field changes. */
  @Test
  public void testStoredPolicyNamesKept() {
    DataHubPolicyInfo stored = everyPolicyField(RETIRED_TYPE);
    DataHubPolicyInfo written = everyPolicyField(RETIRED_TYPE.toUpperCase(Locale.ROOT));
    written.setDescription("updated");

    assertEquals(preCommit(stored, written).size(), 0);
  }

  @Test
  public void testStoredPolicyNamesRemoved() {
    assertEquals(
        preCommit(
                everyPolicyField(RETIRED_TYPE),
                policy(r -> r.setFilter(filter(criterion("TYPE", "dataset")))))
            .size(),
        0);
  }

  @Test
  public void testDefinitionEntityTypesAdded() {
    List<AspectValidationException> errors =
        preCommit(definition(DATASET_TYPE_URN), definition(DATASET_TYPE_URN, RETIRED_TYPE_URN));

    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).getMessage().contains("/entityTypes"), errors.toString());
  }

  /** The legacy and the current form of an entity type urn name the same type. */
  @Test
  public void testDefinitionEntityTypeKeptInAnotherForm() {
    assertEquals(
        preCommit(
                definition("urn:li:entityType:" + RETIRED_TYPE),
                definition(RETIRED_TYPE_URN, DATASET_TYPE_URN))
            .size(),
        0);
  }

  @Test
  public void testDefinitionAllowedTypesAdded() {
    StructuredPropertyDefinition written = definition(DATASET_TYPE_URN);
    written.setTypeQualifier(
        new StringArrayMap(
            java.util.Map.of("allowedTypes", new StringArray(DATASET_TYPE_URN, RETIRED_TYPE_URN))));

    List<AspectValidationException> errors = preCommit(definition(DATASET_TYPE_URN), written);
    assertEquals(errors.size(), 1);
    assertTrue(
        errors.get(0).getMessage().contains("/typeQualifier/allowedTypes"), errors.toString());
  }

  @Test
  public void testDefinitionAllowedValues() {
    assertEquals(
        preCommit(
                definition(DATASET_TYPE_URN),
                definition(DATASET_TYPE_URN).setAllowedValues(allowedValues(RETIRED_ENTITY_URN)))
            .size(),
        1);
    // A string that isn't a urn is not a reference.
    assertEquals(
        preCommit(
                definition(DATASET_TYPE_URN),
                definition(DATASET_TYPE_URN).setAllowedValues(allowedValues(RETIRED_TYPE)))
            .size(),
        0);
    assertEquals(
        preCommit(
                definition(DATASET_TYPE_URN).setAllowedValues(allowedValues(RETIRED_ENTITY_URN)),
                definition(DATASET_TYPE_URN)
                    .setAllowedValues(allowedValues(RETIRED_ENTITY_URN, "urn:li:corpuser:a")))
            .size(),
        0);
  }

  /** A saved view names types in its type list and in criteria on the entity type field. */
  @Test
  public void testViewTypesAndTypeCriteria() {
    String types = "{\"definition\":{\"entityTypes\":[%s],\"filter\":{\"or\":[]}}}";
    assertEquals(
        preCommitJson(
                "dataHubViewInfo",
                String.format(types, "\"dataset\""),
                String.format(types, "\"dataset\",\"" + RETIRED_TYPE + "\""))
            .size(),
        1);
    for (String field : List.of("_entityType", "entityType", "_index")) {
      List<AspectValidationException> errors =
          preCommitJson("dataHubViewInfo", null, view(field, RETIRED_TYPE));
      assertEquals(errors.size(), 1, field);
      assertTrue(errors.get(0).getMessage().contains("/definition/filter"), errors.toString());
    }
  }

  /** In a criterion on another field, a plain value is a name or a tag, not a type. */
  @Test
  public void testViewCriterionOnAnotherFieldIsNotAType() {
    assertEquals(preCommitJson("dataHubViewInfo", null, view("name", RETIRED_TYPE)).size(), 0);
    assertEquals(preCommitJson("dataHubViewInfo", null, view("urn", RETIRED_ENTITY_URN)).size(), 1);
  }

  @Test
  public void testStoredTypeKeptInView() {
    assertEquals(
        preCommitJson(
                "dataHubViewInfo",
                view("_entityType", RETIRED_TYPE),
                view("_entityType", "dataset", RETIRED_TYPE))
            .size(),
        0);
  }

  @Test
  public void testLifecycleStageTypes() {
    String stage = "{\"name\":\"Draft\",\"entityTypes\":[%s]}";
    assertEquals(
        preCommitJson(
                "lifecycleStageTypeInfo",
                String.format(stage, "\"document\""),
                String.format(
                    stage, "\"document\",\"" + RETIRED_TYPE.toUpperCase(Locale.ROOT) + "\""))
            .size(),
        1);
    assertEquals(
        preCommitJson("lifecycleStageTypeInfo", null, String.format(stage, "\"document\"")).size(),
        0);
  }

  /**
   * A urn-typed field is left to {@link RetiredEntityReferenceValidator}, which lets a stored urn
   * move within the aspect.
   */
  @Test
  public void testUrnTypedFieldLeftToReferenceValidator() {
    assertEquals(
        preCommitJson(
                "ownership",
                null,
                "{\"owners\":[{\"owner\":\"" + RETIRED_ENTITY_URN + "\",\"type\":\"NONE\"}]}")
            .size(),
        0);
  }

  private static String view(String field, String... values) {
    String quoted =
        java.util.Arrays.stream(values)
            .map(value -> "\"" + value + "\"")
            .collect(Collectors.joining(","));
    return "{\"definition\":{\"entityTypes\":[],\"filter\":{\"or\":[{\"and\":[{\"field\":\""
        + field
        + "\",\"values\":["
        + quoted
        + "]}]}]}}}";
  }

  /** A criterion without a field names no type. */
  @Test
  public void testViewCriterionWithoutFieldIsNotAType() {
    String noField =
        "{\"definition\":{\"entityTypes\":[],\"filter\":{\"or\":[{\"and\":[{\"values\":[\""
            + RETIRED_TYPE
            + "\"]}]}]}}}";
    assertEquals(preCommitJson("dataHubViewInfo", null, noField).size(), 0);
  }

  /** The catalog follows the registry: a new registry gets a catalog of its own. */
  @Test
  public void testCatalogRebuiltForNewRegistry() {
    assertEquals(
        preCommitJson("dataHubViewInfo", null, view("_entityType", RETIRED_TYPE)).size(), 1);
    EntityRegistry previous = registry;
    setupRegistry();
    assertTrue(previous != registry);
    assertEquals(
        preCommitJson("dataHubViewInfo", null, view("_entityType", RETIRED_TYPE)).size(), 1);
  }

  @Test
  public void testNothingCheckedWhenNoEntityTypeIsRetired() {
    doReturn(RetiredNames.EMPTY).when(registry).getRetiredNames();

    assertEquals(preCommit(null, everyPolicyField(RETIRED_TYPE)).size(), 0);
    assertEquals(preCommit(null, definition(RETIRED_TYPE_URN)).size(), 0);
  }

  /** A plugin registry merged in later adds its aspects to the same registry object. */
  @Test
  public void testAspectAddedToTheRegistryInPlaceIsChecked() {
    Map<String, AspectSpec> specs = new HashMap<>(registry.getAspectSpecs());
    doReturn(specs).when(registry).getAspectSpecs();
    assertEquals(preCommit(null, definition(DATASET_TYPE_URN)).size(), 0);

    RecordDataSchema schema =
        (RecordDataSchema)
            DataTemplateUtil.parseSchema(
                "{\"type\":\"record\",\"name\":\"LatePluginAspect\",\"namespace\":\"test\","
                    + "\"fields\":[{\"name\":\"entityTypes\",\"type\":{\"type\":\"array\","
                    + "\"items\":\"string\"}}]}");
    AspectSpec late = mock(AspectSpec.class);
    when(late.getName()).thenReturn("latePluginAspect");
    when(late.getPegasusSchema()).thenReturn(schema);
    when(late.getRelationshipFieldSpecMap()).thenReturn(Map.of());
    when(late.getSearchableFieldSpecMap()).thenReturn(Map.of());
    specs.put("latePluginAspect", late);

    Urn urn = UrnUtils.getUrn(RetiredNamesForTests.DATASET_URN);
    RecordTemplate written =
        new RecordTemplate(
            new DataMap(Map.of("entityTypes", new DataList(List.of(RETIRED_TYPE)))), schema) {};
    TestMCP item =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(urn)
            .entitySpec(registry.getEntitySpec(urn.getEntityType()))
            .aspectSpec(late)
            .recordTemplate(written)
            .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.UPSERT))
            .build();

    assertEquals(
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY, List.<ChangeMCP>of(item), retrieverContext)
            .count(),
        1);
  }

  private void setupRegistry() {
    registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
  }

  private List<AspectValidationException> preCommit(
      @Nullable RecordTemplate previous, RecordTemplate written) {
    boolean isPolicy = written instanceof DataHubPolicyInfo;
    return preCommit(
        isPolicy ? POLICY : PROPERTY,
        isPolicy ? DATAHUB_POLICY_INFO_ASPECT_NAME : STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        previous,
        written);
  }

  /** Writes {@code written} as the aspect, over {@code previous} when it's set, both JSON. */
  private List<AspectValidationException> preCommitJson(
      String aspectName, @Nullable String previous, String written) {
    EntitySpec entitySpec =
        registry.getEntitySpecs().values().stream()
            .filter(spec -> spec.hasAspect(aspectName))
            .findFirst()
            .orElseThrow();
    Class<RecordTemplate> type = entitySpec.getAspectSpec(aspectName).getDataTemplateClass();
    return preCommit(
        UrnUtils.getUrn("urn:li:" + entitySpec.getName() + ":retired-names"),
        aspectName,
        previous == null ? null : RecordUtils.toRecordTemplate(type, previous),
        RecordUtils.toRecordTemplate(type, written));
  }

  private List<AspectValidationException> preCommit(
      Urn urn, String aspectName, @Nullable RecordTemplate previous, RecordTemplate written) {
    SystemAspect previousSystemAspect = null;
    if (previous != null) {
      previousSystemAspect = mock(SystemAspect.class);
      when(previousSystemAspect.getRecordTemplate()).thenReturn(previous);
    }
    TestMCP item =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(urn)
            .entitySpec(registry.getEntitySpec(urn.getEntityType()))
            .aspectSpec(registry.getEntitySpec(urn.getEntityType()).getAspectSpec(aspectName))
            .recordTemplate(written)
            .previousSystemAspect(previousSystemAspect)
            .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.UPSERT))
            .build();
    return validator
        .validatePreCommit(OperationFingerprint.EMPTY, List.<ChangeMCP>of(item), retrieverContext)
        .collect(Collectors.toList());
  }

  private static DataHubPolicyInfo everyPolicyField(String retiredType) {
    return policy(
        r ->
            r.setType(retiredType)
                .setResources(new StringArray(RETIRED_ENTITY_URN))
                .setFilter(
                    filter(
                        criterion("TYPE", "dataset", retiredType),
                        criterion("URN", RETIRED_ENTITY_URN)))
                .setPrivilegeConstraints(filter(criterion("RESOURCE_TYPE", retiredType))));
  }

  private static DataHubPolicyInfo policy(UnaryOperator<DataHubResourceFilter> resources) {
    return new DataHubPolicyInfo()
        .setActors(new DataHubActorFilter())
        .setEditable(true)
        .setDescription("Test Policy")
        .setDisplayName("Test Policy")
        .setLastUpdatedTimestamp(123L)
        .setPrivileges(new StringArray("EDIT_ENTITY"))
        .setState("ACTIVE")
        .setType("METADATA")
        .setResources(resources.apply(new DataHubResourceFilter()));
  }

  private static PolicyMatchFilter filter(PolicyMatchCriterion... criteria) {
    return new PolicyMatchFilter().setCriteria(new PolicyMatchCriterionArray(List.of(criteria)));
  }

  private static PolicyMatchCriterion criterion(String field, String... values) {
    return new PolicyMatchCriterion()
        .setField(field)
        .setValues(new StringArray(List.of(values)))
        .setCondition(PolicyMatchCondition.EQUALS);
  }

  private static StructuredPropertyDefinition definition(String... entityTypes) {
    UrnArray types = new UrnArray();
    for (String entityType : entityTypes) {
      types.add(UrnUtils.getUrn(entityType));
    }
    return new StructuredPropertyDefinition()
        .setQualifiedName("retired.names")
        .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))
        .setEntityTypes(types);
  }

  private static PropertyValueArray allowedValues(String... values) {
    PropertyValueArray array = new PropertyValueArray();
    for (String value : values) {
      array.add(new PropertyValue().setValue(PrimitivePropertyValue.create(value)));
    }
    return array;
  }
}

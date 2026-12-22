package com.linkedin.metadata.search.transformer;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.datahub.test.TestEntitySnapshot;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.agentskill.AgentSkillInfo;
import com.linkedin.assertion.AssertionRunEvent;
import com.linkedin.assertion.AssertionRunStatus;
import com.linkedin.assertion.BatchSpec;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.DataMapBuilder;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataprocess.DataProcessInstanceRunEvent;
import com.linkedin.dataprocess.DataProcessRunStatus;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.EditableDatasetProperties;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.identity.CorpUserInfo;
import com.linkedin.metadata.TestEntitySpecBuilder;
import com.linkedin.metadata.TestEntityUtil;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.client.EntityClientAspectRetriever;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.SearchableRefFieldSpec;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.query.request.TestSearchFieldConfig;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.AttributedPropertyValueArray;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class SearchDocumentTransformerTest {
  private static final String DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)";
  private static final String ASSERTION_URN = "urn:li:assertion:test-assertion";
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final EntityRegistry ENTITY_REGISTRY =
      TestOperationContexts.defaultEntityRegistry();
  private static final EntityRegistry TEST_ENTITY_REGISTRY;

  static {
    TEST_ENTITY_REGISTRY =
        new ConfigEntityRegistry(
            TestSearchFieldConfig.class
                .getClassLoader()
                .getResourceAsStream("test-entity-registry.yaml"));
  }

  static {
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    OBJECT_MAPPER
        .getFactory()
        .setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxSize).build());
  }

  @Test
  public void testTransform() throws IOException {
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    TestEntitySnapshot snapshot = TestEntityUtil.getSnapshot();
    EntitySpec testEntitySpec = TestEntitySpecBuilder.getSpec();
    Optional<String> result =
        searchDocumentTransformer.transformSnapshot(snapshot, testEntitySpec, false);
    assertTrue(result.isPresent());
    ObjectNode parsedJson = (ObjectNode) OBJECT_MAPPER.readTree(result.get());
    assertEquals(parsedJson.get("urn").asText(), snapshot.getUrn().toString());
    assertEquals(parsedJson.get("doubleField").asDouble(), 100.456);
    assertEquals(parsedJson.get("keyPart1").asText(), "key");
    assertFalse(parsedJson.has("keyPart2"));
    assertEquals(parsedJson.get("keyPart3").asText(), "VALUE_1");
    assertFalse(parsedJson.has("textField"));
    assertEquals(parsedJson.get("textFieldOverride").asText(), "test");
    ArrayNode textArrayField = (ArrayNode) parsedJson.get("textArrayField");
    assertEquals(textArrayField.size(), 2);
    assertEquals(textArrayField.get(0).asText(), "testArray1");
    assertEquals(textArrayField.get(1).asText(), "testArray2");
    assertEquals(parsedJson.get("nestedIntegerField").asInt(), 1);
    assertEquals(parsedJson.get("nestedForeignKey").asText(), snapshot.getUrn().toString());
    ArrayNode nextedArrayField = (ArrayNode) parsedJson.get("nestedArrayStringField");
    assertEquals(nextedArrayField.size(), 2);
    assertEquals(nextedArrayField.get(0).asText(), "nestedArray1");
    assertEquals(nextedArrayField.get(1).asText(), "nestedArray2");
    ArrayNode browsePaths = (ArrayNode) parsedJson.get("browsePaths");
    assertEquals(browsePaths.size(), 2);
    assertEquals(browsePaths.get(0).asText(), "/a/b/c");
    assertEquals(browsePaths.get(1).asText(), "d/e/f");
    assertEquals(parsedJson.get("feature1").asInt(), 2);
    assertEquals(parsedJson.get("feature2").asInt(), 1);
    JsonNode browsePathV2 = (JsonNode) parsedJson.get("browsePathV2");
    assertEquals(browsePathV2.asText(), "␟levelOne␟levelTwo");
    assertEquals(
        parsedJson.get("esObjectFieldBoolean").get("key1").getNodeType(),
        JsonNodeFactory.instance.booleanNode(true).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldLong").get("key1").getNodeType(),
        JsonNodeFactory.instance.numberNode(1L).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldFloat").get("key2").getNodeType(),
        JsonNodeFactory.instance.numberNode(2.0f).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldDouble").get("key1").getNodeType(),
        JsonNodeFactory.instance.numberNode(1.2).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldInteger").get("key2").getNodeType(),
        JsonNodeFactory.instance.numberNode(456).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldBoolean").get("key2").getNodeType(),
        JsonNodeFactory.instance.booleanNode(false).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldLong").get("key2").getNodeType(),
        JsonNodeFactory.instance.numberNode(2L).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldFloat").get("key1").getNodeType(),
        JsonNodeFactory.instance.numberNode(1.0f).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldDouble").get("key2").getNodeType(),
        JsonNodeFactory.instance.numberNode(2.4).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldInteger").get("key1").getNodeType(),
        JsonNodeFactory.instance.numberNode(123).getNodeType());
    assertEquals(parsedJson.get("esObjectField").get("key3").asText(), "");
    assertEquals(
        parsedJson.get("esObjectFieldBoolean").get("key2").getNodeType(),
        JsonNodeFactory.instance.booleanNode(false).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldLong").get("key2").getNodeType(),
        JsonNodeFactory.instance.numberNode(2L).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldFloat").get("key1").getNodeType(),
        JsonNodeFactory.instance.numberNode(1.0f).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldDouble").get("key2").getNodeType(),
        JsonNodeFactory.instance.numberNode(2.4).getNodeType());
    assertEquals(
        parsedJson.get("esObjectFieldInteger").get("key1").getNodeType(),
        JsonNodeFactory.instance.numberNode(123).getNodeType());
  }

  @Test
  public void testTransformForDelete() throws IOException {
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    TestEntitySnapshot snapshot = TestEntityUtil.getSnapshot();
    EntitySpec testEntitySpec = TestEntitySpecBuilder.getSpec();
    Optional<String> result =
        searchDocumentTransformer.transformSnapshot(snapshot, testEntitySpec, true);
    assertTrue(result.isPresent());
    ObjectNode parsedJson = (ObjectNode) OBJECT_MAPPER.readTree(result.get());
    assertEquals(parsedJson.get("urn").asText(), snapshot.getUrn().toString());
    parsedJson.get("keyPart1").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("keyPart3").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("textFieldOverride").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("foreignKey").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("textArrayField").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("browsePaths").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("nestedArrayStringField").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("nestedIntegerField").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("feature1").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("feature2").getNodeType().equals(JsonNodeType.NULL);
    parsedJson.get("doubleField").getNodeType().equals(JsonNodeType.NULL);
  }

  @Test
  public void testTransformMaxFieldValue() throws IOException {
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 5, false, ESUtils.KEYWORD_MAXLENGTH);
    TestEntitySnapshot snapshot = TestEntityUtil.getSnapshot();
    EntitySpec testEntitySpec = TestEntitySpecBuilder.getSpec();
    Optional<String> result =
        searchDocumentTransformer.transformSnapshot(snapshot, testEntitySpec, false);
    assertTrue(result.isPresent());
    ObjectNode parsedJson = (ObjectNode) OBJECT_MAPPER.readTree(result.get());

    assertEquals(
        parsedJson.get("customProperties"),
        JsonNodeFactory.instance.arrayNode().add("shortValue=123"));
    assertEquals(
        parsedJson.get("esObjectField"), JsonNodeFactory.instance.arrayNode().add("123").add(""));

    searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 20, false, ESUtils.KEYWORD_MAXLENGTH);
    snapshot = TestEntityUtil.getSnapshot();
    testEntitySpec = TestEntitySpecBuilder.getSpec();
    result = searchDocumentTransformer.transformSnapshot(snapshot, testEntitySpec, false);
    assertTrue(result.isPresent());
    parsedJson = (ObjectNode) OBJECT_MAPPER.readTree(result.get());

    assertEquals(
        parsedJson.get("customProperties"),
        JsonNodeFactory.instance
            .arrayNode()
            .add("key1=value1")
            .add("key2=value2")
            .add("shortValue=123")
            .add("longValue=0123456789"));
    assertEquals(
        parsedJson.get("esObjectField"),
        JsonNodeFactory.instance
            .arrayNode()
            .add("value1")
            .add("value2")
            .add("123")
            .add("")
            .add("0123456789"));
  }

  /**
   *
   *
   * <ul>
   *   <li>{@link SearchDocumentTransformer#setSearchableRefValue(OperationContext,
   *       SearchableRefFieldSpec, List, ObjectNode, Boolean, AuditStamp)}
   * </ul>
   */
  @Test
  public void testSetSearchableRefValue() throws URISyntaxException, RemoteInvocationException {
    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    List<Object> urnList = List.of(Urn.createFromString("urn:li:refEntity:1"));

    DataMapBuilder dataMapBuilder = new DataMapBuilder();
    dataMapBuilder.addKVPair("fieldPath", "refEntityUrn");
    dataMapBuilder.addKVPair("name", "refEntityUrnName");
    dataMapBuilder.addKVPair("description", "refEntityUrn1 description details");
    Aspect aspect = new Aspect(dataMapBuilder.convertToDataMap());

    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    SearchableRefFieldSpec searchableRefFieldSpec =
        TEST_ENTITY_REGISTRY.getEntitySpec("testRefEntity").getSearchableRefFieldSpecs().get(0);

    // Mock Behaviour
    Mockito.when(aspectRetriever.getEntityRegistry()).thenReturn(TEST_ENTITY_REGISTRY);
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(OperationFingerprint.class), any(Urn.class), anyString()))
        .thenReturn(aspect);
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(
                        () -> TEST_ENTITY_REGISTRY))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());

    searchDocumentTransformer.setSearchableRefValue(
        opContext,
        searchableRefFieldSpec,
        urnList,
        searchDocument,
        false,
        AuditStampUtils.createDefaultAuditStamp());
    assertTrue(searchDocument.has("refEntityUrns"));
    assertEquals(searchDocument.get("refEntityUrns").size(), 3);
    assertTrue(searchDocument.get("refEntityUrns").has("urn"));
    assertTrue(searchDocument.get("refEntityUrns").has("editedFieldDescriptions"));
    assertTrue(searchDocument.get("refEntityUrns").has("displayName"));
    assertEquals(searchDocument.get("refEntityUrns").get("urn").asText(), "urn:li:refEntity:1");
    assertEquals(
        searchDocument.get("refEntityUrns").get("editedFieldDescriptions").asText(),
        "refEntityUrn1 description details");
    assertEquals(
        searchDocument.get("refEntityUrns").get("displayName").asText(), "refEntityUrnName");
  }

  @Test
  public void testV3LeavesBusinessAttributeRefAsUrn() throws Exception {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(ENTITY_REGISTRY);
    when(aspectRetriever.getLatestAspectObject(any(), any(), anyString()))
        .thenReturn(new Aspect(new DataMap()));
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    Urn attributeUrn = UrnUtils.getUrn("urn:li:businessAttribute:revenue");

    SearchDocumentTransformer.beginV3Projection();
    try {
      transformer.setSearchableRefValue(
          businessAttributeOperationContext(aspectRetriever),
          businessAttributeRefSpec(),
          List.of(attributeUrn),
          searchDocument,
          false,
          AuditStampUtils.createDefaultAuditStamp());
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }

    assertEquals(searchDocument.get("businessAttributeRef").asText(), attributeUrn.toString());
    verify(aspectRetriever, never()).getLatestAspectObject(any(), any(), anyString());
  }

  @Test
  public void testV3ExpandsBusinessAttributeRefWhenEnabled() throws Exception {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(ENTITY_REGISTRY);
    when(aspectRetriever.getLatestAspectObject(any(), any(), anyString()))
        .thenReturn(new Aspect(new DataMap()));
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    transformer.setV3BusinessAttributeExpansionEnabled(true);
    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    Urn attributeUrn = UrnUtils.getUrn("urn:li:businessAttribute:revenue");

    SearchDocumentTransformer.beginV3Projection();
    try {
      transformer.setSearchableRefValue(
          businessAttributeOperationContext(aspectRetriever),
          businessAttributeRefSpec(),
          List.of(attributeUrn),
          searchDocument,
          false,
          AuditStampUtils.createDefaultAuditStamp());
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }

    assertEquals(
        searchDocument.get("businessAttributeRef").get("urn").asText(), attributeUrn.toString());
    verify(aspectRetriever, atLeastOnce()).getLatestAspectObject(any(), any(), anyString());
  }

  @Test
  public void testV2StillExpandsBusinessAttributeRef() throws Exception {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(ENTITY_REGISTRY);
    when(aspectRetriever.getLatestAspectObject(any(), any(), anyString()))
        .thenReturn(new Aspect(new DataMap()));
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    Urn attributeUrn = UrnUtils.getUrn("urn:li:businessAttribute:revenue");

    transformer.setSearchableRefValue(
        businessAttributeOperationContext(aspectRetriever),
        businessAttributeRefSpec(),
        List.of(attributeUrn),
        searchDocument,
        false,
        AuditStampUtils.createDefaultAuditStamp());

    assertEquals(
        searchDocument.get("businessAttributeRef").get("urn").asText(), attributeUrn.toString());
    verify(aspectRetriever, atLeastOnce()).getLatestAspectObject(any(), any(), anyString());
  }

  @Test
  public void testV3ProjectionReadsStructuredPropertiesThroughEntityClientCache() throws Exception {
    String entityUrn = "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)";
    Urn propertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:test_property");
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    StructuredProperties structuredProperties = new StructuredProperties();
    StructuredPropertyValueAssignmentArray valueAssignments =
        new StructuredPropertyValueAssignmentArray();
    StructuredPropertyValueAssignment valueAssignment = new StructuredPropertyValueAssignment();
    PrimitivePropertyValueArray primitivePropertyValues = new PrimitivePropertyValueArray();
    PrimitivePropertyValue value = new PrimitivePropertyValue();
    value.setString("testing123");
    primitivePropertyValues.add(value);
    valueAssignment.setPropertyUrn(propertyUrn);
    valueAssignment.setValues(primitivePropertyValues);
    valueAssignments.add(valueAssignment);
    structuredProperties.setProperties(valueAssignments);

    DataMapBuilder propertyDefinitionBuilder = new DataMapBuilder();
    propertyDefinitionBuilder.addKVPair("qualifiedName", "test_property");
    propertyDefinitionBuilder.addKVPair("valueType", "urn:li:dataType:datahub.string");
    Map<Urn, Map<String, Aspect>> definitions =
        Map.of(
            propertyUrn,
            Map.of(
                STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                new Aspect(propertyDefinitionBuilder.convertToDataMap())));

    AspectRetriever primary = mock(AspectRetriever.class);
    when(primary.getEntityRegistry()).thenReturn(ENTITY_REGISTRY);
    SystemEntityClient entityClient = mock(SystemEntityClient.class);
    when(entityClient.getLatestAspects(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              if (urns.contains(propertyUrn)) {
                return definitions;
              }
              return urns.stream()
                  .filter(urn -> urn.toString().startsWith("urn:li:corpuser:"))
                  .collect(
                      java.util.stream.Collectors.toMap(
                          urn -> urn,
                          urn ->
                              Map.of(
                                  CORP_USER_KEY_ASPECT_NAME,
                                  new Aspect(
                                      new CorpUserInfo()
                                          .setActive(true)
                                          .setEmail(urn.getId())
                                          .setDisplayName(urn.getId())
                                          .data()))));
            });
    EntityClientAspectRetriever caching =
        EntityClientAspectRetriever.builder().entityClient(entityClient).build();

    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(primary)
                .cachingAspectRetriever(caching)
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());
    caching.setSystemOperationContext(opContext);

    SearchDocumentTransformer.beginV3Projection();
    final Optional<ObjectNode> transformed;
    try {
      transformed =
          transformer.transformAspect(
              opContext,
              UrnUtils.getUrn(entityUrn),
              structuredProperties,
              ENTITY_REGISTRY
                  .getEntitySpec(DATASET_ENTITY_NAME)
                  .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME),
              false,
              AuditStampUtils.createDefaultAuditStamp());
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }

    assertTrue(transformed.isPresent());
    assertEquals(
        transformed.get().get("structuredProperties.test_property").get(0).asText(), "testing123");
    verify(primary, never()).getLatestAspectObjects(any(), any(), any());
    verify(entityClient, atLeastOnce())
        .getLatestAspects(
            any(),
            eq(Set.of(propertyUrn)),
            eq(Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)),
            any());
  }

  @Test
  public void testStructuredPropertiesDeleteWithNullAspectReturnsDocument() throws Exception {
    String entityUrn = "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)";
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();

    Optional<ObjectNode> transformed =
        transformer.transformAspect(
            opContext,
            UrnUtils.getUrn(entityUrn),
            null,
            ENTITY_REGISTRY
                .getEntitySpec(DATASET_ENTITY_NAME)
                .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME),
            true,
            AuditStampUtils.createDefaultAuditStamp());

    assertTrue(transformed.isPresent());
    assertEquals(transformed.get().get("urn").asText(), entityUrn);
  }

  @Test
  public void testStructuredPropertyAttributionIsIndexedPerAttributedValue() throws Exception {
    AspectSpec aspectSpec =
        ENTITY_REGISTRY
            .getEntitySpec(DATASET_ENTITY_NAME)
            .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME);
    assertEquals(
        aspectSpec.getSearchableFieldSpecs().stream()
            .filter(spec -> spec.getPath().toString().contains("attribution"))
            .collect(
                Collectors.toMap(
                    spec -> spec.getSearchableAnnotation().getFieldName(),
                    spec -> spec.getPath().toString())),
        Map.of(
            "structuredPropertyAttributionDates",
            "/properties/*/allAttributedValues/*/attribution/time",
            "structuredPropertyAttributionActors",
            "/properties/*/allAttributedValues/*/attribution/actor",
            "structuredPropertyAttributionSources",
            "/properties/*/allAttributedValues/*/attribution/source"));

    Urn automation = UrnUtils.getUrn("urn:li:dataHubAction:automation");
    Urn ingestion = UrnUtils.getUrn("urn:li:dataHubIngestionSource:source");
    Urn actor = UrnUtils.getUrn("urn:li:corpuser:datahub");
    StructuredProperties structuredProperties =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(UrnUtils.getUrn("urn:li:structuredProperty:labels"))
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("a"),
                                PrimitivePropertyValue.create("b"),
                                PrimitivePropertyValue.create("c")))
                        .setAttribution(
                            new MetadataAttribution()
                                .setSource(automation)
                                .setActor(actor)
                                .setTime(5L))
                        .setAllAttributedValues(
                            new AttributedPropertyValueArray(
                                new AttributedPropertyValue()
                                    .setValue(PrimitivePropertyValue.create("a")),
                                new AttributedPropertyValue()
                                    .setValue(PrimitivePropertyValue.create("b"))
                                    .setAttribution(
                                        new MetadataAttribution()
                                            .setSource(automation)
                                            .setActor(actor)
                                            .setTime(1L)),
                                new AttributedPropertyValue()
                                    .setValue(PrimitivePropertyValue.create("c"))
                                    .setAttribution(
                                        new MetadataAttribution()
                                            .setSource(ingestion)
                                            .setActor(actor)
                                            .setTime(2L))))));
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    ObjectNode document =
        transformer
            .transformAspect(
                TestOperationContexts.systemContextNoSearchAuthorization(),
                UrnUtils.getUrn(DATASET_URN),
                structuredProperties,
                aspectSpec,
                false,
                AuditStampUtils.createDefaultAuditStamp())
            .orElseThrow();

    assertEquals(
        document.get("structuredPropertyAttributionSources").toString(),
        "[\"" + automation + "\",\"" + ingestion + "\"]",
        "one per attributed value with an attribution; the deprecated field is not indexed");
    assertEquals(
        document.get("structuredPropertyAttributionActors").toString(),
        "[\"" + actor + "\",\"" + actor + "\"]");
    assertEquals(document.get("structuredPropertyAttributionDates").toString(), "[1,2]");
  }

  /**
   * BatchSpec includes CustomProperties, so without a guard every run event writes the root
   * customProperties field that assertionInfo owns, and a filter on the assertion's own custom
   * properties stops matching after the next run.
   */
  @Test
  public void testTimeseriesAspectDoesNotWriteFieldOwnedByVersionedAspect() throws Exception {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    Urn assertionUrn = UrnUtils.getUrn("urn:li:assertion:my_assertion");
    AspectSpec runEventSpec =
        ENTITY_REGISTRY
            .getEntitySpec(ASSERTION_ENTITY_NAME)
            .getAspectSpec(ASSERTION_RUN_EVENT_ASPECT_NAME);
    AssertionRunEvent withoutBatch = assertionRunEvent(assertionUrn);
    AssertionRunEvent withBatch =
        assertionRunEvent(assertionUrn)
            .setBatchSpec(
                new BatchSpec().setCustomProperties(new StringMap(Map.of("batch_key", "a"))));

    for (AssertionRunEvent runEvent : List.of(withoutBatch, withBatch)) {
      for (boolean forDelete : List.of(false, true)) {
        ObjectNode document =
            transformer
                .transformAspect(
                    opContext,
                    assertionUrn,
                    runEvent,
                    runEventSpec,
                    forDelete,
                    AuditStampUtils.createDefaultAuditStamp())
                .orElseThrow();
        assertFalse(document.has("customProperties"), document.toString());
        assertTrue(document.has("lastCompletedTime"), document.toString());
      }
    }

    // Same collision on another entity: the run event's externalUrl vs the properties' one.
    Urn instanceUrn = UrnUtils.getUrn("urn:li:dataProcessInstance:my_instance");
    ObjectNode instanceDocument =
        transformer
            .transformAspect(
                opContext,
                instanceUrn,
                new DataProcessInstanceRunEvent()
                    .setTimestampMillis(1700000000000L)
                    .setStatus(DataProcessRunStatus.COMPLETE)
                    .setExternalUrl(new Url("https://example.com/run")),
                ENTITY_REGISTRY
                    .getEntitySpec(DATA_PROCESS_INSTANCE_ENTITY_NAME)
                    .getAspectSpec(DATA_PROCESS_INSTANCE_RUN_EVENT_ASPECT_NAME),
                false,
                AuditStampUtils.createDefaultAuditStamp())
            .orElseThrow();
    assertFalse(instanceDocument.has("externalUrl"), instanceDocument.toString());
    assertTrue(instanceDocument.has("hasRunEvents"), instanceDocument.toString());
  }

  private static AssertionRunEvent assertionRunEvent(Urn assertionUrn) {
    return new AssertionRunEvent()
        .setTimestampMillis(1700000000000L)
        .setRunId("run_1")
        .setAsserteeUrn(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)"))
        .setAssertionUrn(assertionUrn)
        .setStatus(AssertionRunStatus.COMPLETE);
  }

  private static SearchableRefFieldSpec businessAttributeRefSpec() {
    return ENTITY_REGISTRY
        .getEntitySpec("schemaField")
        .getAspectSpec("businessAttributes")
        .getSearchableRefFieldSpecs()
        .get(0);
  }

  private static OperationContext businessAttributeOperationContext(
      AspectRetriever aspectRetriever) {
    return TestOperationContexts.systemContextNoSearchAuthorization(
        RetrieverContext.builder()
            .aspectRetriever(aspectRetriever)
            .cachingAspectRetriever(
                TestOperationContexts.emptyActiveUsersAspectRetriever(() -> ENTITY_REGISTRY))
            .graphRetriever(mock(GraphRetriever.class))
            .searchRetriever(mock(SearchRetriever.class))
            .build());
  }

  @Test
  public void testSetSearchableRefValue_WithNonURNField() throws URISyntaxException {
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(TEST_ENTITY_REGISTRY);
    List<Object> urnList = List.of(Urn.createFromString("urn:li:refEntity:1"));

    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    SearchableRefFieldSpec searchableRefFieldSpecText =
        TEST_ENTITY_REGISTRY.getEntitySpec("testRefEntity").getSearchableRefFieldSpecs().get(1);
    searchDocumentTransformer.setSearchableRefValue(
        opContext,
        searchableRefFieldSpecText,
        urnList,
        searchDocument,
        false,
        AuditStampUtils.createDefaultAuditStamp());
    assertTrue(searchDocument.isEmpty());
  }

  @Test
  public void testSetSearchableRefValue_RuntimeException()
      throws URISyntaxException, RemoteInvocationException {
    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    List<Object> urnList = List.of(Urn.createFromString("urn:li:refEntity:1"));

    Mockito.when(aspectRetriever.getEntityRegistry()).thenReturn(TEST_ENTITY_REGISTRY);
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(OperationFingerprint.class),
                eq(Urn.createFromString("urn:li:refEntity:1")),
                anyString()))
        .thenThrow(new RuntimeException("Error"));
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(
                        () -> TEST_ENTITY_REGISTRY))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());

    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    SearchableRefFieldSpec searchableRefFieldSpec =
        TEST_ENTITY_REGISTRY.getEntitySpec("testRefEntity").getSearchableRefFieldSpecs().get(0);
    searchDocumentTransformer.setSearchableRefValue(
        opContext,
        searchableRefFieldSpec,
        urnList,
        searchDocument,
        false,
        AuditStampUtils.createDefaultAuditStamp());
    assertTrue(searchDocument.isEmpty());
  }

  @Test
  public void testSetSearchableRefValue_RuntimeException_URNExist()
      throws URISyntaxException, RemoteInvocationException {
    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    List<Object> urnList = List.of(Urn.createFromString("urn:li:refEntity:1"));
    DataMapBuilder dataMapBuilder = new DataMapBuilder();
    dataMapBuilder.addKVPair("fieldPath", "refEntityUrn");
    dataMapBuilder.addKVPair("name", "refEntityUrnName");
    dataMapBuilder.addKVPair("description", "refEntityUrn1 description details");

    Aspect aspect = new Aspect(dataMapBuilder.convertToDataMap());
    Mockito.when(aspectRetriever.getEntityRegistry()).thenReturn(TEST_ENTITY_REGISTRY);
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(OperationFingerprint.class),
                eq(Urn.createFromString("urn:li:refEntity:1")),
                anyString()))
        .thenReturn(aspect)
        .thenThrow(new RuntimeException("Error"));
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(
                        () -> TEST_ENTITY_REGISTRY))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());

    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    SearchableRefFieldSpec searchableRefFieldSpec =
        TEST_ENTITY_REGISTRY.getEntitySpec("testRefEntity").getSearchableRefFieldSpecs().get(0);
    searchDocumentTransformer.setSearchableRefValue(
        opContext,
        searchableRefFieldSpec,
        urnList,
        searchDocument,
        false,
        AuditStampUtils.createDefaultAuditStamp());
    assertTrue(searchDocument.has("refEntityUrns"));
    assertEquals(searchDocument.get("refEntityUrns").size(), 1);
    assertTrue(searchDocument.get("refEntityUrns").has("urn"));
    assertEquals(searchDocument.get("refEntityUrns").get("urn").asText(), "urn:li:refEntity:1");
  }

  @Test
  void testSetSearchableRefValue_WithInvalidURN()
      throws URISyntaxException, RemoteInvocationException {
    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    SearchDocumentTransformer searchDocumentTransformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    List<Object> urnList = List.of(Urn.createFromString("urn:li:refEntity:1"));

    Mockito.when(aspectRetriever.getEntityRegistry()).thenReturn(TEST_ENTITY_REGISTRY);
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(OperationFingerprint.class), any(Urn.class), anyString()))
        .thenReturn(null);
    SearchableRefFieldSpec searchableRefFieldSpec =
        TEST_ENTITY_REGISTRY.getEntitySpec("testRefEntity").getSearchableRefFieldSpecs().get(0);
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(
                        () -> TEST_ENTITY_REGISTRY))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());

    ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    searchDocumentTransformer.setSearchableRefValue(
        opContext,
        searchableRefFieldSpec,
        urnList,
        searchDocument,
        false,
        AuditStampUtils.createDefaultAuditStamp());
    assertTrue(searchDocument.has("refEntityUrns"));
    assertTrue(searchDocument.get("refEntityUrns").getNodeType().equals(JsonNodeType.NULL));
  }

  @Test
  public void testEmptyDescription() throws RemoteInvocationException, URISyntaxException {
    String entityUrn = "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)";
    SearchDocumentTransformer test =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(mock(AspectRetriever.class))
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(() -> ENTITY_REGISTRY))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());

    // editedDescription - empty string
    Optional<ObjectNode> transformed =
        test.transformAspect(
            opContext,
            UrnUtils.getUrn(entityUrn),
            new EditableDatasetProperties().setDescription(""),
            ENTITY_REGISTRY
                .getEntitySpec(DATASET_ENTITY_NAME)
                .getAspectSpec(EDITABLE_DATASET_PROPERTIES_ASPECT_NAME),
            false,
            AuditStampUtils.createDefaultAuditStamp());

    assertTrue(transformed.isPresent());
    assertEquals(transformed.get().get("urn").asText(), entityUrn);
    assertTrue(transformed.get().has("editedDescription"));
    assertTrue(transformed.get().get("editedDescription").isNull());

    // description - empty string
    transformed =
        test.transformAspect(
            opContext,
            UrnUtils.getUrn(entityUrn),
            new DatasetProperties().setDescription(""),
            ENTITY_REGISTRY
                .getEntitySpec(DATASET_ENTITY_NAME)
                .getAspectSpec(DATASET_PROPERTIES_ASPECT_NAME),
            false,
            AuditStampUtils.createDefaultAuditStamp());

    assertTrue(transformed.isPresent());
    assertEquals(transformed.get().get("urn").asText(), entityUrn);
    assertTrue(transformed.get().has("description"));
    assertTrue(transformed.get().get("description").isNull());
    assertFalse(transformed.get().get("hasDescription").asBoolean());
  }

  @Test
  public void testStructuredPropertiesTransform()
      throws RemoteInvocationException, URISyntaxException {
    String entityUrn = "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)";
    String structuredPropertyUrn = "urn:li:structuredProperty:test_property";
    SearchDocumentTransformer test =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    StructuredProperties structuredProperties = new StructuredProperties();
    StructuredPropertyValueAssignmentArray valueAssignments =
        new StructuredPropertyValueAssignmentArray();
    StructuredPropertyValueAssignment valueAssignment = new StructuredPropertyValueAssignment();
    PrimitivePropertyValueArray primitivePropertyValues = new PrimitivePropertyValueArray();
    PrimitivePropertyValue value = new PrimitivePropertyValue();
    value.setString("testing123");
    primitivePropertyValues.add(value);
    valueAssignment.setPropertyUrn(UrnUtils.getUrn(structuredPropertyUrn));
    valueAssignment.setValues(primitivePropertyValues);
    valueAssignments.add(valueAssignment);
    structuredProperties.setProperties(valueAssignments);

    // Mock AspectRetriever and OperationContext
    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);

    // Mock the aspectRetriever to return a structured property definition
    Map<Urn, Map<String, Aspect>> mockDefinitions = new HashMap<>();
    Map<String, Aspect> aspectMap = new HashMap<>();

    // Create a mock structured property definition aspect
    DataMapBuilder propertyDefinitionBuilder = new DataMapBuilder();
    propertyDefinitionBuilder.addKVPair("qualifiedName", "test_property");
    propertyDefinitionBuilder.addKVPair("valueType", "urn:li:dataType:datahub.string");
    Aspect structuredPropertyDefinitionAspect =
        new Aspect(propertyDefinitionBuilder.convertToDataMap());

    aspectMap.put(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, structuredPropertyDefinitionAspect);
    mockDefinitions.put(UrnUtils.getUrn(structuredPropertyUrn), aspectMap);

    Mockito.when(
            aspectRetriever.getLatestAspectObjects(
                any(OperationFingerprint.class), any(Set.class), any(Set.class)))
        .thenReturn(mockDefinitions);

    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(() -> ENTITY_REGISTRY))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());

    Optional<ObjectNode> transformed =
        test.transformAspect(
            opContext,
            UrnUtils.getUrn(entityUrn),
            structuredProperties,
            ENTITY_REGISTRY
                .getEntitySpec(DATASET_ENTITY_NAME)
                .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME),
            false,
            AuditStampUtils.createDefaultAuditStamp());

    assertTrue(transformed.isPresent());
    assertEquals(transformed.get().get("urn").asText(), entityUrn);
    assertTrue(transformed.get().has("structuredProperties.test_property"));
    assertEquals(
        transformed.get().get("structuredProperties.test_property").get(0).asText(), "testing123");
  }

  @Test
  public void testStructuredPropertiesOmitsOversizedWhenDropFromIndexEnabled()
      throws RemoteInvocationException, URISyntaxException {
    Optional<ObjectNode> transformed =
        transformStructuredPropertyValues(
            DATASET_URN, true, 16, List.of("a".repeat(17), "short", "b".repeat(20)));

    assertTrue(transformed.isPresent());
    JsonNode field = transformed.get().get("structuredProperties.test_property");
    assertTrue(field.isArray());
    assertEquals(field.size(), 1);
    assertEquals(field.get(0).asText(), "short");
  }

  @Test
  public void testStructuredPropertiesNullsFieldWhenAllValuesOversized()
      throws RemoteInvocationException, URISyntaxException {
    Optional<ObjectNode> transformed =
        transformStructuredPropertyValues(DATASET_URN, true, 16, List.of("a".repeat(17)));

    assertTrue(transformed.isPresent());
    JsonNode field = transformed.get().get("structuredProperties.test_property");
    assertTrue(field.isNull());
  }

  @Test
  public void testStructuredPropertiesEmitsOversizedWhenDropFromIndexDisabled()
      throws RemoteInvocationException, URISyntaxException {
    String oversized = "a".repeat(17);
    Optional<ObjectNode> transformed =
        transformStructuredPropertyValues(DATASET_URN, false, 16, List.of(oversized));

    assertTrue(transformed.isPresent());
    JsonNode field = transformed.get().get("structuredProperties.test_property");
    assertTrue(field.isArray());
    assertEquals(field.get(0).asText(), oversized);
  }

  private Optional<ObjectNode> transformStructuredPropertyValues(
      String entityUrn, boolean dropOversizedFromIndex, int keywordMaxLength, List<String> values)
      throws RemoteInvocationException, URISyntaxException {
    String structuredPropertyUrn = "urn:li:structuredProperty:test_property";
    SearchDocumentTransformer test =
        new SearchDocumentTransformer(1000, 1000, 1000, dropOversizedFromIndex, keywordMaxLength);

    StructuredProperties structuredProperties = new StructuredProperties();
    PrimitivePropertyValueArray primitivePropertyValues = new PrimitivePropertyValueArray();
    for (String value : values) {
      PrimitivePropertyValue propertyValue = new PrimitivePropertyValue();
      propertyValue.setString(value);
      primitivePropertyValues.add(propertyValue);
    }
    StructuredPropertyValueAssignment valueAssignment = new StructuredPropertyValueAssignment();
    valueAssignment.setPropertyUrn(UrnUtils.getUrn(structuredPropertyUrn));
    valueAssignment.setValues(primitivePropertyValues);
    structuredProperties.setProperties(new StructuredPropertyValueAssignmentArray(valueAssignment));

    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    Map<Urn, Map<String, Aspect>> mockDefinitions = new HashMap<>();
    Map<String, Aspect> aspectMap = new HashMap<>();
    DataMapBuilder propertyDefinitionBuilder = new DataMapBuilder();
    propertyDefinitionBuilder.addKVPair("qualifiedName", "test_property");
    propertyDefinitionBuilder.addKVPair("valueType", "urn:li:dataType:datahub.string");
    aspectMap.put(
        STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        new Aspect(propertyDefinitionBuilder.convertToDataMap()));
    mockDefinitions.put(UrnUtils.getUrn(structuredPropertyUrn), aspectMap);
    Mockito.when(
            aspectRetriever.getLatestAspectObjects(
                any(OperationFingerprint.class), any(Set.class), any(Set.class)))
        .thenReturn(mockDefinitions);

    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(() -> ENTITY_REGISTRY))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());

    return test.transformAspect(
        opContext,
        UrnUtils.getUrn(entityUrn),
        structuredProperties,
        ENTITY_REGISTRY
            .getEntitySpec(UrnUtils.getUrn(entityUrn).getEntityType())
            .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME),
        false,
        AuditStampUtils.createDefaultAuditStamp());
  }

  @Test
  public void testAssertionStructuredPropertiesTransform()
      throws RemoteInvocationException, URISyntaxException {
    Optional<ObjectNode> transformed =
        transformStructuredPropertyValues(ASSERTION_URN, false, 16, List.of("gold"));

    assertTrue(transformed.isPresent());
    assertEquals(
        transformed.get().get("structuredProperties.test_property").get(0).asText(), "gold");
  }

  @Test
  public void testAssertionRunEventDocumentLeavesStructuredPropertiesUntouched()
      throws RemoteInvocationException, URISyntaxException {
    // Run events are timeseries, but their searchable fields are also upserted into the
    // assertion's entity document. That partial update must not carry structured property fields,
    // or every run would overwrite the values assigned to the assertion.
    AssertionRunEvent runEvent =
        new AssertionRunEvent()
            .setTimestampMillis(1L)
            .setRunId("run-1")
            .setAsserteeUrn(UrnUtils.getUrn(DATASET_URN))
            .setAssertionUrn(UrnUtils.getUrn(ASSERTION_URN))
            .setStatus(AssertionRunStatus.COMPLETE)
            .setBatchSpec(new BatchSpec().setCustomProperties(new StringMap(Map.of("k", "v"))));

    Optional<ObjectNode> transformed =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH)
            .transformAspect(
                TestOperationContexts.systemContextNoSearchAuthorization(),
                UrnUtils.getUrn(ASSERTION_URN),
                runEvent,
                ENTITY_REGISTRY
                    .getEntitySpec(ASSERTION_ENTITY_NAME)
                    .getAspectSpec(ASSERTION_RUN_EVENT_ASPECT_NAME),
                false,
                AuditStampUtils.createDefaultAuditStamp());

    assertTrue(transformed.isPresent());
    transformed
        .get()
        .fieldNames()
        .forEachRemaining(
            field -> assertFalse(field.startsWith(STRUCTURED_PROPERTY_MAPPING_FIELD), field));
  }

  @Test
  public void testHandleRemoveFieldsWithStructuredProperties() throws IOException {
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("structuredProperties.prop1", "value1");
    previousDoc.put("structuredProperties.prop2", "value2");
    previousDoc.put("otherField", "value3");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("structuredProperties.prop1", "updatedValue1");
    newDoc.put("otherField", "updatedValue3");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("structuredProperties.prop1").asText(), "updatedValue1");
    assertTrue(result.has("structuredProperties.prop2"));
    assertTrue(result.get("structuredProperties.prop2").isNull());
    assertEquals(result.get("otherField").asText(), "updatedValue3");
  }

  @Test
  public void testHandleRemoveFieldsWithNullPreviousDoc() {
    // When previous doc is null, should return new doc unchanged
    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field1", "value1");
    newDoc.put("field2", "value2");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, null);

    assertEquals(result, newDoc);
    assertEquals(result.get("field1").asText(), "value1");
    assertEquals(result.get("field2").asText(), "value2");
  }

  @Test
  public void testHandleRemoveFieldsWithEmptyPreviousDoc() {
    // When previous doc is empty, should return new doc unchanged
    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field1", "value1");
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result, newDoc);
    assertEquals(result.get("field1").asText(), "value1");
  }

  @Test
  public void testHandleRemoveFieldsBasicFieldRemoval() {
    // Test basic field removal - fields in previous but not in new should be nulled
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("field1", "value1");
    previousDoc.put("field2", "value2");
    previousDoc.put("field3", "value3");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field1", "updatedValue1");
    newDoc.put("field3", "updatedValue3");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("field1").asText(), "updatedValue1");
    assertTrue(result.has("field2"));
    assertTrue(result.get("field2").isNull());
    assertEquals(result.get("field3").asText(), "updatedValue3");
  }

  @Test
  public void testHandleRemoveFieldsWithArrays() {
    // Test handling of array fields
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    ArrayNode array1 = JsonNodeFactory.instance.arrayNode();
    array1.add("item1");
    array1.add("item2");
    previousDoc.set("arrayField", array1);
    previousDoc.put("regularField", "value");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("regularField", "newValue");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("regularField").asText(), "newValue");
    assertTrue(result.has("arrayField"));
    assertTrue(result.get("arrayField").isNull());
  }

  @Test
  public void testHandleRemoveFieldsWithNestedObjects() {
    // Test handling of nested object fields
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    ObjectNode nestedObj = JsonNodeFactory.instance.objectNode();
    nestedObj.put("innerField1", "innerValue1");
    nestedObj.put("innerField2", "innerValue2");
    previousDoc.set("nestedObject", nestedObj);
    previousDoc.put("topLevel", "topValue");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("topLevel", "newTopValue");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("topLevel").asText(), "newTopValue");
    assertTrue(result.has("nestedObject"));
    assertTrue(result.get("nestedObject").isNull());
  }

  @Test
  public void testHandleRemoveFieldsWithMultipleStructuredProperties() {
    // Test multiple structured properties with dot notation
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("structuredProperties.prop1", "value1");
    previousDoc.put("structuredProperties.prop2", "value2");
    previousDoc.put("structuredProperties.prop3", "value3");
    previousDoc.put("structuredProperties.prop4", "value4");
    previousDoc.put("regularField", "regularValue");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("structuredProperties.prop1", "updatedValue1");
    newDoc.put("structuredProperties.prop3", "updatedValue3");
    newDoc.put("regularField", "updatedRegularValue");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("structuredProperties.prop1").asText(), "updatedValue1");
    assertTrue(result.has("structuredProperties.prop2"));
    assertTrue(result.get("structuredProperties.prop2").isNull());
    assertEquals(result.get("structuredProperties.prop3").asText(), "updatedValue3");
    assertTrue(result.has("structuredProperties.prop4"));
    assertTrue(result.get("structuredProperties.prop4").isNull());
    assertEquals(result.get("regularField").asText(), "updatedRegularValue");
  }

  @Test
  public void testHandleRemoveFieldsWithMixedTypes() {
    // Test with mixed field types
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("stringField", "string");
    previousDoc.put("numberField", 123);
    previousDoc.put("booleanField", true);
    previousDoc.put("nullField", (String) null);
    ArrayNode arrayField = JsonNodeFactory.instance.arrayNode();
    arrayField.add("item");
    previousDoc.set("arrayField", arrayField);

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("stringField", "newString");
    newDoc.put("booleanField", false);

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("stringField").asText(), "newString");
    assertTrue(result.has("numberField"));
    assertTrue(result.get("numberField").isNull());
    assertEquals(result.get("booleanField").asBoolean(), false);
    assertTrue(result.has("nullField"));
    assertTrue(result.get("nullField").isNull());
    assertTrue(result.has("arrayField"));
    assertTrue(result.get("arrayField").isNull());
  }

  @Test
  public void testHandleRemoveFieldsNoFieldsRemoved() {
    // Test when all fields are preserved (no removals needed)
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("field1", "value1");
    previousDoc.put("field2", "value2");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field1", "updatedValue1");
    newDoc.put("field2", "updatedValue2");
    newDoc.put("field3", "newField");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("field1").asText(), "updatedValue1");
    assertEquals(result.get("field2").asText(), "updatedValue2");
    assertEquals(result.get("field3").asText(), "newField");
    assertFalse(result.has("nullField"));
  }

  @Test
  public void testHandleRemoveFieldsAllFieldsRemoved() {
    // Test when all fields from previous doc are removed
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("field1", "value1");
    previousDoc.put("field2", "value2");
    previousDoc.put("field3", "value3");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("newField1", "newValue1");
    newDoc.put("newField2", "newValue2");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("newField1").asText(), "newValue1");
    assertEquals(result.get("newField2").asText(), "newValue2");
    assertTrue(result.has("field1"));
    assertTrue(result.get("field1").isNull());
    assertTrue(result.has("field2"));
    assertTrue(result.get("field2").isNull());
    assertTrue(result.has("field3"));
    assertTrue(result.get("field3").isNull());
  }

  @Test
  public void testHandleRemoveFieldsWithSpecialCharacters() {
    // Test field names with special characters
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("field-with-dash", "value1");
    previousDoc.put("field_with_underscore", "value2");
    previousDoc.put("field@with@at", "value3");
    previousDoc.put("field.with.dots", "value4");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field-with-dash", "updated1");
    newDoc.put("field@with@at", "updated3");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("field-with-dash").asText(), "updated1");
    assertTrue(result.has("field_with_underscore"));
    assertTrue(result.get("field_with_underscore").isNull());
    assertEquals(result.get("field@with@at").asText(), "updated3");
    assertTrue(result.has("field.with.dots"));
    assertTrue(result.get("field.with.dots").isNull());
  }

  @Test
  public void testHandleRemoveFieldsWithDeepStructuredProperties() {
    // Test deeply nested structured properties
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("structuredProperties.level1.prop1", "value1");
    previousDoc.put("structuredProperties.level1.prop2", "value2");
    previousDoc.put("structuredProperties.level2.prop1", "value3");
    previousDoc.put("structuredProperties.level2.prop2", "value4");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("structuredProperties.level1.prop1", "updated1");
    newDoc.put("structuredProperties.level2.prop2", "updated4");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("structuredProperties.level1.prop1").asText(), "updated1");
    assertTrue(result.has("structuredProperties.level1.prop2"));
    assertTrue(result.get("structuredProperties.level1.prop2").isNull());
    assertTrue(result.has("structuredProperties.level2.prop1"));
    assertTrue(result.get("structuredProperties.level2.prop1").isNull());
    assertEquals(result.get("structuredProperties.level2.prop2").asText(), "updated4");
  }

  @Test
  public void testHandleRemoveFieldsIdempotency() {
    // Test that applying handleRemoveFields multiple times gives same result
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("field1", "value1");
    previousDoc.put("field2", "value2");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field1", "updated1");

    ObjectNode result1 = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);
    ObjectNode result2 =
        SearchDocumentTransformer.handleRemoveFields(result1.deepCopy(), previousDoc);

    assertEquals(result1, result2);
    assertEquals(result2.get("field1").asText(), "updated1");
    assertTrue(result2.get("field2").isNull());
  }

  @Test
  public void testHandleRemoveFieldsPreservesNullValues() {
    // Test that existing null values in new doc are preserved
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("field1", "value1");
    previousDoc.put("field2", "value2");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field1", (String) null);
    newDoc.put("field3", (String) null);

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertTrue(result.has("field1"));
    assertTrue(result.get("field1").isNull());
    assertTrue(result.has("field2"));
    assertTrue(result.get("field2").isNull());
    assertTrue(result.has("field3"));
    assertTrue(result.get("field3").isNull());
  }

  @Test
  public void testHandleRemoveFieldsWithEmptyStringValues() {
    // Test handling of empty string values
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("field1", "value1");
    previousDoc.put("field2", "");
    previousDoc.put("field3", "value3");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("field1", "");
    newDoc.put("field3", "updated3");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    assertEquals(result.get("field1").asText(), "");
    assertTrue(result.has("field2"));
    assertTrue(result.get("field2").isNull());
    assertEquals(result.get("field3").asText(), "updated3");
  }

  @Test
  public void testHandleRemoveFieldsLargeDocument() {
    // Test with a large number of fields
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();

    // Add 100 fields to previous doc
    for (int i = 0; i < 100; i++) {
      previousDoc.put("field" + i, "value" + i);
    }

    // Only keep even numbered fields in new doc
    for (int i = 0; i < 100; i += 2) {
      newDoc.put("field" + i, "updated" + i);
    }

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    // Check that even fields are updated
    for (int i = 0; i < 100; i += 2) {
      assertEquals(result.get("field" + i).asText(), "updated" + i);
    }

    // Check that odd fields are nulled
    for (int i = 1; i < 100; i += 2) {
      assertTrue(result.has("field" + i));
      assertTrue(result.get("field" + i).isNull());
    }
  }

  @Test
  public void testImprovedHandleRemoveFieldsWithNestedStructure() {
    // Test with complex nested structure
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();

    // Create nested structure in previous
    ObjectNode level1 = JsonNodeFactory.instance.objectNode();
    level1.put("field1", "value1");
    level1.put("field2", "value2");

    ObjectNode level2 = JsonNodeFactory.instance.objectNode();
    level2.put("nestedField1", "nestedValue1");
    level2.put("nestedField2", "nestedValue2");
    level1.set("nested", level2);

    previousDoc.set("topLevel", level1);
    previousDoc.put("simpleField", "simpleValue");

    // New doc has some fields removed at various levels
    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    ObjectNode newLevel1 = JsonNodeFactory.instance.objectNode();
    newLevel1.put("field1", "updatedValue1");
    // field2 is removed

    ObjectNode newLevel2 = JsonNodeFactory.instance.objectNode();
    newLevel2.put("nestedField1", "updatedNestedValue1");
    // nestedField2 is removed
    newLevel1.set("nested", newLevel2);

    newDoc.set("topLevel", newLevel1);
    // simpleField is removed

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    // Verify structure
    assertEquals(result.get("topLevel").get("field1").asText(), "updatedValue1");
    assertTrue(result.get("topLevel").has("field2"));
    assertTrue(result.get("topLevel").get("field2").isNull());

    assertEquals(
        result.get("topLevel").get("nested").get("nestedField1").asText(), "updatedNestedValue1");
    assertTrue(result.get("topLevel").get("nested").has("nestedField2"));
    assertTrue(result.get("topLevel").get("nested").get("nestedField2").isNull());

    assertTrue(result.has("simpleField"));
    assertTrue(result.get("simpleField").isNull());
  }

  @Test
  public void testImprovedHandleRemoveFieldsWithDotNotation() {
    // Test that dot notation fields are handled correctly
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    previousDoc.put("structuredProperties.prop1", "value1");
    previousDoc.put("structuredProperties.prop2", "value2");
    previousDoc.put("structuredProperties.prop3.nested", "value3");

    // Also add actual nested structure
    ObjectNode nested = JsonNodeFactory.instance.objectNode();
    nested.put("actualNested", "actualValue");
    previousDoc.set("normalNested", nested);

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("structuredProperties.prop1", "updated1");
    // prop2 and prop3.nested removed

    // normalNested.actualNested is removed
    newDoc.set("normalNested", JsonNodeFactory.instance.objectNode());

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    // Verify dot notation fields
    assertEquals(result.get("structuredProperties.prop1").asText(), "updated1");
    assertTrue(result.has("structuredProperties.prop2"));
    assertTrue(result.get("structuredProperties.prop2").isNull());
    assertTrue(result.has("structuredProperties.prop3.nested"));
    assertTrue(result.get("structuredProperties.prop3.nested").isNull());

    // Verify actual nested structure
    assertTrue(result.has("normalNested"));
    assertTrue(result.get("normalNested").has("actualNested"));
    assertTrue(result.get("normalNested").get("actualNested").isNull());
  }

  @Test
  public void testImprovedHandleRemoveFieldsTypeChange() {
    // Test when a field changes from object to primitive or vice versa
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();

    ObjectNode wasObject = JsonNodeFactory.instance.objectNode();
    wasObject.put("inner1", "value1");
    wasObject.put("inner2", "value2");
    previousDoc.set("changesToString", wasObject);

    previousDoc.put("changesToObject", "wasString");

    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    newDoc.put("changesToString", "nowString");

    ObjectNode nowObject = JsonNodeFactory.instance.objectNode();
    nowObject.put("newInner", "newValue");
    newDoc.set("changesToObject", nowObject);

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    // When type changes from object to string, the nested fields should not be nulled
    // because the entire structure was replaced
    assertEquals(result.get("changesToString").asText(), "nowString");
    assertFalse(result.get("changesToString").isObject());

    // When type changes from string to object, it's a complete replacement
    assertTrue(result.get("changesToObject").isObject());
    assertEquals(result.get("changesToObject").get("newInner").asText(), "newValue");
  }

  @Test
  public void testImprovedHandleRemoveFieldsDeepNesting() {
    // Test with very deep nesting
    ObjectNode previousDoc = JsonNodeFactory.instance.objectNode();
    ObjectNode current = previousDoc;

    // Create deep structure: a.b.c.d.e = "deep"
    for (String level : new String[] {"a", "b", "c", "d"}) {
      ObjectNode next = JsonNodeFactory.instance.objectNode();
      current.set(level, next);
      current = next;
    }
    current.put("e", "deepValue");
    current.put("f", "anotherDeepValue");

    // New doc removes 'f' at the deepest level
    ObjectNode newDoc = JsonNodeFactory.instance.objectNode();
    current = newDoc;
    for (String level : new String[] {"a", "b", "c", "d"}) {
      ObjectNode next = JsonNodeFactory.instance.objectNode();
      current.set(level, next);
      current = next;
    }
    current.put("e", "updatedDeepValue");

    ObjectNode result = SearchDocumentTransformer.handleRemoveFields(newDoc, previousDoc);

    // Navigate to deep level and check
    JsonNode deepNode = result.get("a").get("b").get("c").get("d");
    assertEquals(deepNode.get("e").asText(), "updatedDeepValue");
    assertTrue(deepNode.has("f"));
    assertTrue(deepNode.get("f").isNull());
  }

  @Test
  public void testSanitizeRichTextWithAnnotation() throws Exception {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    // Create a dataset with description containing base64 image
    // Note: Description must be > 1000 chars for sanitization to trigger
    StringBuilder longDescription = new StringBuilder();
    longDescription.append("This is a comprehensive description of the dataset. ");
    // Pad to ensure > 1000 characters
    for (int i = 0; i < 20; i++) {
      longDescription.append(
          "This dataset contains important business data that is used across multiple teams. ");
    }
    longDescription.append("Here is an embedded image: ");
    longDescription.append(
        "![test](data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==)");
    longDescription.append(" This concludes the description.");

    String descriptionWithImage = longDescription.toString();
    assertTrue(
        descriptionWithImage.length() > 1000,
        "Description must be > 1000 chars for sanitization to trigger");

    DatasetProperties properties = new DatasetProperties();
    properties.setDescription(descriptionWithImage);

    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,test,PROD)");
    EntitySpec entitySpec = ENTITY_REGISTRY.getEntitySpec("dataset");

    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();

    Optional<ObjectNode> result =
        transformer.transformAspect(
            opContext,
            urn,
            properties,
            entitySpec.getAspectSpec("datasetProperties"),
            false,
            AuditStampUtils.createDefaultAuditStamp());

    assertTrue(result.isPresent());
    ObjectNode searchDoc = result.get();

    // Description field has sanitizeRichText: true in DatasetProperties.pdl
    // Base64 image should be removed
    String indexedDescription = searchDoc.get("description").asText();
    assertFalse(
        indexedDescription.contains("data:image"),
        "Base64 image should be sanitized from description field");
    assertTrue(
        indexedDescription.contains("[Image: test]"),
        "Alt text should be preserved as [Image: test]");
  }

  @Test
  public void testNoSanitizationWithoutAnnotation() throws Exception {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    // Create editable properties with name field containing base64 image
    // name field is TEXT_PARTIAL but does NOT have sanitizeRichText annotation
    String nameWithImage =
        "Dataset Name ![img](data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==)";

    EditableDatasetProperties editableProps = new EditableDatasetProperties();
    editableProps.setName(nameWithImage);

    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,test,PROD)");
    EntitySpec entitySpec = ENTITY_REGISTRY.getEntitySpec("dataset");

    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();

    Optional<ObjectNode> result =
        transformer.transformAspect(
            opContext,
            urn,
            editableProps,
            entitySpec.getAspectSpec("editableDatasetProperties"),
            false,
            AuditStampUtils.createDefaultAuditStamp());

    assertTrue(result.isPresent());
    ObjectNode searchDoc = result.get();

    // name field is TEXT_PARTIAL but does NOT have sanitizeRichText annotation
    // Base64 image should NOT be sanitized
    String indexedName = searchDoc.get("editedName").asText();
    assertTrue(
        indexedName.contains("data:image"),
        "Base64 image should NOT be sanitized for fields without sanitizeRichText annotation");
    assertTrue(indexedName.contains("Dataset Name"), "Original text should be preserved");
  }

  @Test
  public void testRichTextBodyOverTheKeywordLimitIsNotTruncated() throws Exception {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);

    // Two-byte characters put the value well over the 32,766-byte keyword term limit, so the
    // final word is only searchable if the value reaches the index whole.
    String body = "é".repeat(20_000) + " tailword";
    assertTrue(body.getBytes(StandardCharsets.UTF_8).length > ESUtils.KEYWORD_MAXLENGTH);

    AgentSkillInfo skill =
        new AgentSkillInfo().setName("skill").setDescription(body).setInstructions(body);
    Urn urn = UrnUtils.getUrn("urn:li:agentSkill:skill1");
    EntitySpec entitySpec = ENTITY_REGISTRY.getEntitySpec("agentSkill");
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();

    Optional<ObjectNode> result =
        transformer.transformAspect(
            opContext,
            urn,
            skill,
            entitySpec.getAspectSpec("agentSkillInfo"),
            false,
            AuditStampUtils.createDefaultAuditStamp());

    assertTrue(result.isPresent());
    ObjectNode searchDoc = result.get();
    assertEquals(searchDoc.get("instructions").asText(), body, "RICH_TEXT keeps the whole value");
    assertFalse(
        searchDoc.get("description").asText().endsWith("tailword"),
        "TEXT is still cut to the keyword limit");
  }

  @Test
  public void testSetSemanticContentSearchValue_EmptyEmbeddingsProjectsExplicitNull() {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    com.linkedin.common.SemanticContent aspect =
        new com.linkedin.common.SemanticContent()
            .setEmbeddings(new com.linkedin.common.EmbeddingModelDataMap())
            .setSkipReason("EMPTY_TEXT")
            .setSkippedAt(123L);
    ObjectNode doc = JsonNodeFactory.instance.objectNode();

    transformer.setSemanticContentSearchValue(aspect, doc, false);

    // Under doc_as_upsert an empty object is a merge no-op: a skip marker's empty
    // embeddings map must project as explicit null so it clears a previous model entry
    // even when the diff-mode removal pass is unavailable (e.g. FORCE_INDEXING).
    assertTrue(doc.get("embeddings").isNull(), "Empty embeddings map must project as null");
    assertEquals(doc.get("skipReason").asText(), "EMPTY_TEXT");
    assertEquals(doc.get("skippedAt").asLong(), 123L);
  }

  @Test
  public void testSetSemanticContentSearchValue_EmbedClearsSkipMarkerFields() {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    com.linkedin.common.EmbeddingModelDataMap embeddings =
        new com.linkedin.common.EmbeddingModelDataMap();
    embeddings.put(
        "cohere_embed_v3",
        new com.linkedin.common.EmbeddingModelData()
            .setModelVersion("bedrock/cohere.embed-english-v3")
            .setGeneratedAt(456L)
            .setTotalChunks(0)
            .setChunks(new com.linkedin.common.EmbeddingChunkArray()));
    com.linkedin.common.SemanticContent aspect =
        new com.linkedin.common.SemanticContent().setEmbeddings(embeddings);
    ObjectNode doc = JsonNodeFactory.instance.objectNode();

    transformer.setSemanticContentSearchValue(aspect, doc, false);

    assertTrue(doc.get("embeddings").isObject(), "Real embeddings must pass through");
    assertTrue(doc.get("embeddings").has("cohere_embed_v3"));
    // Marker fields are ALWAYS set (explicit null on embed) so a re-embed clears a
    // previous skip marker under doc_as_upsert merging.
    assertTrue(doc.get("skipReason").isNull(), "Embed must clear skipReason");
    assertTrue(doc.get("skippedAt").isNull(), "Embed must clear skippedAt");
  }

  @Test
  public void testSetSemanticContentSearchValue_StripsProfileControlFields() {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    com.linkedin.common.EmbeddingModelDataMap embeddings =
        new com.linkedin.common.EmbeddingModelDataMap();
    embeddings.put(
        "cohere_embed_v3",
        new com.linkedin.common.EmbeddingModelData()
            .setModelVersion("bedrock/cohere.embed-english-v3")
            .setGeneratedAt(456L)
            .setTotalChunks(0)
            .setChunks(new com.linkedin.common.EmbeddingChunkArray())
            .setSourceTextSha256("abc")
            .setVectorState(com.linkedin.common.SemanticVectorState.READY)
            .setCurrent(true)
            .setContentHash("hash")
            .setTextVersion("1.0"));
    com.linkedin.common.SemanticContent aspect =
        new com.linkedin.common.SemanticContent()
            .setEmbeddings(embeddings)
            .setRefreshMarker(new com.linkedin.common.SemanticRefreshMarker());
    ObjectNode doc = JsonNodeFactory.instance.objectNode();

    transformer.setSemanticContentSearchValue(aspect, doc, false);

    ObjectNode profile = (ObjectNode) doc.get("embeddings").get("cohere_embed_v3");
    assertEquals(profile.get("modelVersion").asText(), "bedrock/cohere.embed-english-v3");
    assertEquals(profile.get("sourceTextSha256").asText(), "abc");
    assertFalse(profile.has("vectorState"));
    assertFalse(profile.has("current"));
    assertFalse(profile.has("contentHash"));
    assertFalse(profile.has("textVersion"));
    assertFalse(doc.has("refreshMarker"));
  }

  @Test
  public void testSetSemanticContentSearchValue_KeepsProfileStateOnV3() {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    com.linkedin.common.EmbeddingModelDataMap embeddings =
        new com.linkedin.common.EmbeddingModelDataMap();
    embeddings.put(
        "cohere_embed_v3",
        new com.linkedin.common.EmbeddingModelData()
            .setModelVersion("bedrock/cohere.embed-english-v3")
            .setGeneratedAt(456L)
            .setTotalChunks(0)
            .setChunks(new com.linkedin.common.EmbeddingChunkArray())
            .setSourceTextSha256("abc")
            .setVectorState(com.linkedin.common.SemanticVectorState.READY)
            .setCurrent(true)
            .setContentHash("hash")
            .setTextVersion("1.0"));
    com.linkedin.common.SemanticSourceTokenMap sources =
        new com.linkedin.common.SemanticSourceTokenMap();
    sources.put(
        "documentInfo",
        new com.linkedin.common.SemanticSourceToken().setCreatedTime(80L).setVersion(3L));
    com.linkedin.common.SemanticContent aspect =
        new com.linkedin.common.SemanticContent()
            .setEmbeddings(embeddings)
            .setRefreshMarker(new com.linkedin.common.SemanticRefreshMarker().setSources(sources));
    ObjectNode doc = JsonNodeFactory.instance.objectNode();

    SearchDocumentTransformer.beginV3Projection();
    try {
      transformer.setSemanticContentSearchValue(aspect, doc, false);

      ObjectNode profile = (ObjectNode) doc.get("embeddings").get("cohere_embed_v3");
      assertEquals(profile.get("vectorState").asText(), "READY");
      assertTrue(profile.get("current").asBoolean());
      assertEquals(profile.get("contentHash").asText(), "hash");
      assertEquals(profile.get("textVersion").asText(), "1.0");
      JsonNode token = doc.get("refreshMarker").get("sources").get("documentInfo");
      assertEquals(token.get("createdTime").asLong(), 80L);
      assertEquals(token.get("version").asLong(), 3L);

      ObjectNode cleared = JsonNodeFactory.instance.objectNode();
      transformer.setSemanticContentSearchValue(aspect, cleared, true);
      assertTrue(cleared.get("embeddings").isNull());
      assertTrue(cleared.get("refreshMarker").isNull());

      ObjectNode unmarked = JsonNodeFactory.instance.objectNode();
      transformer.setSemanticContentSearchValue(
          new com.linkedin.common.SemanticContent().setEmbeddings(embeddings), unmarked, false);
      assertTrue(unmarked.get("refreshMarker").isNull());
      assertTrue(unmarked.get("embeddings").get("cohere_embed_v3").has("current"));
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }
  }

  @Test
  public void testEmptySiblingDoesNotClearSharedHasValues() {
    AspectSpec relatedTerms =
        ENTITY_REGISTRY
            .getEntitySpec(GLOSSARY_TERM_ENTITY_NAME)
            .getAspectSpec(GLOSSARY_RELATED_TERM_ASPECT_NAME);
    SearchableFieldSpec isRelated = searchableField(relatedTerms, "isRelatedTerms");
    SearchableFieldSpec hasRelated = searchableField(relatedTerms, "hasRelatedTerms");
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    AuditStamp stamp = AuditStampUtils.createDefaultAuditStamp();

    transformer.setSearchableValue(
        isRelated, List.of("urn:li:glossaryTerm:color"), doc, false, stamp);
    transformer.setSearchableValue(hasRelated, List.of(), doc, false, stamp);

    assertEquals(doc.get("isRelatedTerms").get(0).asText(), "urn:li:glossaryTerm:color");
    assertTrue(doc.get("hasRelatedTerms").isEmpty());
    assertTrue(doc.get("hasGlossaryTerms").asBoolean());
  }

  @Test
  public void testV2BaseIndexDocumentDropsSemanticOnlyFieldsAndKeepsTheRest() {
    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    doc.put("urn", "urn:li:dataset:one");
    doc.put("name", "one");
    doc.putObject("embeddings").putObject("model_a");
    doc.putNull("skipReason");
    doc.putNull("skippedAt");

    ObjectNode base = SearchDocumentTransformer.toV2BaseIndexDocument(doc).orElseThrow();

    assertEquals(base.get("name").asText(), "one");
    assertFalse(base.has("embeddings"));
    assertFalse(base.has("skipReason"));
    assertFalse(base.has("skippedAt"));
    // The input is the sidecar's document and must stay whole.
    assertTrue(doc.has("embeddings"));
  }

  @Test
  public void testV2BaseIndexDocumentIsEmptyWhenOnlyTheUrnWouldRemain() {
    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    doc.put("urn", "urn:li:dataset:one");
    doc.putObject("embeddings").putObject("model_a");
    doc.putNull("skipReason");

    assertTrue(SearchDocumentTransformer.toV2BaseIndexDocument(doc).isEmpty());
  }

  @Test
  public void testV2BaseIndexDocumentKeepsAUrnOnlyDocumentThatHadNoSemanticFields() {
    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    doc.put("urn", "urn:li:dataset:one");

    assertEquals(SearchDocumentTransformer.toV2BaseIndexDocument(doc).orElseThrow(), doc);
  }

  private static SearchableFieldSpec searchableField(AspectSpec aspect, String fieldName) {
    return aspect.getSearchableFieldSpecs().stream()
        .filter(spec -> fieldName.equals(spec.getSearchableAnnotation().getFieldName()))
        .findFirst()
        .orElseThrow();
  }
}

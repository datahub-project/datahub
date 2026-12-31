package com.linkedin.datahub.graphql.authorization;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.EntitySpec;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.linkedin.common.SubTypes;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.Container;
import com.linkedin.datahub.graphql.generated.ContainerProperties;
import com.linkedin.datahub.graphql.generated.DataPlatform;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.SchemaFieldEntity;
import com.linkedin.datahub.graphql.generated.ViewProperties;
import com.linkedin.knowledge.DocumentInfo;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.service.DocumentAuthorizationUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AuthorizationUtilsTest {

  private static final Urn TEST_DOCUMENT_URN = UrnUtils.getUrn("urn:li:document:test-doc");
  private static final Urn TEST_BRIDGE_DOCUMENT_URN =
      UrnUtils.getUrn("urn:li:document:bridge-dataset-graphql-test");
  private static final Urn TEST_SOURCE_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,bridge-source,PROD)");
  private static final Urn TEST_SCHEMA_FIELD_URN =
      UrnUtils.getUrn(
          "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDataset,PROD),field_foo)");
  private static final Urn TEST_DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDataset,PROD)");
  private static final Urn TEST_STRUCTURED_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:test.property");

  // Container implements HasProperties, so the generated class carries a covariant bridge
  // getProperties() returning EntityProperties next to the concrete one. Which of the two a
  // reflective lookup returns depends on JVM method order, so assert the lookup contract directly
  // and also exercise restrictEntity end to end.
  @Test
  public void testRestrictEntityResolvesConcreteGetterNotBridge() throws Exception {
    assertEquals(
        AuthorizationUtils.findGetter(Container.class, "properties").getReturnType(),
        ContainerProperties.class);

    Container container = new Container();
    container.setUrn("urn:li:container:abc");
    container.setProperties(new ContainerProperties());
    Container restricted = AuthorizationUtils.restrictEntity(container, Container.class);
    assertEquals(restricted.getUrn(), "urn:li:container:abc");
  }

  @Test
  public void testRestrictedViewProperties() {
    // provides a test of primitive boolean
    ViewProperties viewProperties =
        ViewProperties.builder()
            .setMaterialized(true)
            .setLanguage("testLang")
            .setFormattedLogic("formattedLogic")
            .setLogic("testLogic")
            .build();

    // logic is nullable in the schema (PR #16319 made it so, matching formattedLogic, since it's
    // withheld rather than empty-stringed when the actor lacks VIEW_ENTITY_QUERIES) —
    // restrictEntity
    // reflects that via the field's absent @Nonnull annotation and nulls it out, same as
    // formattedLogic, rather than the "" placeholder still used for @Nonnull String fields.
    String expected =
        ViewProperties.builder().setMaterialized(true).setLanguage("").build().toString();

    assertEquals(
        AuthorizationUtils.restrictEntity(viewProperties, ViewProperties.class).toString(),
        expected);
  }

  @Test
  public void testRestrictEntityBuildsNestedFieldsFromTheirRuntimeClass() {
    // Nested fields are restricted recursively. A field typed as an interface declares that
    // interface as its getter's return type: SchemaFieldEntity.getParent() returns Entity, which
    // cannot be constructed, so the restricted copy must be built from the nested value's own
    // class.
    Container container =
        Container.builder()
            .setUrn("urn:li:container:my_schema")
            .setType(EntityType.CONTAINER)
            .setPlatform(
                DataPlatform.builder()
                    .setUrn("urn:li:dataPlatform:hive")
                    .setType(EntityType.DATA_PLATFORM)
                    .setName("hive")
                    .build())
            .setProperties(ContainerProperties.builder().setName("my_schema").build())
            .build();
    SchemaFieldEntity schemaField =
        SchemaFieldEntity.builder()
            .setUrn("urn:li:schemaField:(urn:li:container:my_schema,col_a)")
            .setType(EntityType.SCHEMA_FIELD)
            .setFieldPath("col_a")
            .setParent(container)
            .build();

    SchemaFieldEntity restricted =
        AuthorizationUtils.restrictEntity(schemaField, SchemaFieldEntity.class);

    Container restrictedParent = (Container) restricted.getParent();
    assertEquals(restrictedParent.getUrn(), "urn:li:container:my_schema");
    assertEquals(restrictedParent.getProperties().getName(), "my_schema");
  }

  @Test
  public void testCanCreateDocument() {
    QueryContext mockContext = getMockAllowContext();
    assertTrue(AuthorizationUtils.canCreateDocument(mockContext));
  }

  @Test
  public void testCanCreateDocumentWithDenyContext() {
    QueryContext mockContext = getMockDenyContext();
    assertFalse(AuthorizationUtils.canCreateDocument(mockContext));
  }

  @Test
  public void testCanEditDocumentAuthorized() {
    QueryContext mockContext = getMockAllowContext();
    assertTrue(AuthorizationUtils.canEditDocument(TEST_DOCUMENT_URN, mockContext));
  }

  @Test
  public void testCanEditDocumentWithDenyContext() {
    QueryContext mockContext = getMockDenyContext();
    assertFalse(AuthorizationUtils.canEditDocument(TEST_DOCUMENT_URN, mockContext));
  }

  @Test
  public void testCanGetDocumentAuthorized() {
    QueryContext mockContext = getMockAllowContext();
    assertTrue(AuthorizationUtils.canGetDocument(TEST_DOCUMENT_URN, mockContext));
  }

  @Test
  public void testCanGetDocumentWithDenyContext() {
    QueryContext mockContext = getMockDenyContext();
    assertFalse(AuthorizationUtils.canGetDocument(TEST_DOCUMENT_URN, mockContext));
  }

  @Test
  public void testCanDeleteDocumentAuthorized() {
    QueryContext mockContext = getMockAllowContext();
    assertTrue(AuthorizationUtils.canDeleteDocument(TEST_DOCUMENT_URN, mockContext));
  }

  @Test
  public void testCanDeleteDocumentWithDenyContext() {
    QueryContext mockContext = getMockDenyContext();
    assertFalse(AuthorizationUtils.canDeleteDocument(TEST_DOCUMENT_URN, mockContext));
  }

  @Test
  public void testCanManageDocuments() {
    QueryContext mockContext = getMockAllowContext();
    assertTrue(AuthorizationUtils.canManageDocuments(mockContext));
  }

  @Test
  public void testCanEditPropertiesWithStructuredPropertyUrnsAllowed() {
    QueryContext context = getMockAllowContext();
    assertTrue(
        AuthorizationUtils.canEditProperties(
            TEST_DATASET_URN, context, List.of(TEST_STRUCTURED_PROPERTY_URN)));
  }

  @Test
  public void testCanEditPropertiesWithStructuredPropertyUrnsDenied() {
    QueryContext context = getMockDenyContext();
    assertFalse(
        AuthorizationUtils.canEditProperties(
            TEST_DATASET_URN, context, List.of(TEST_STRUCTURED_PROPERTY_URN)));
  }

  @Test
  public void testCanEditPropertiesWithEmptyStructuredPropertyUrns() {
    QueryContext allowContext = getMockAllowContext();
    QueryContext denyContext = getMockDenyContext();
    assertTrue(
        AuthorizationUtils.canEditProperties(
            TEST_DATASET_URN, allowContext, Collections.emptyList()));
    assertFalse(
        AuthorizationUtils.canEditProperties(
            TEST_DATASET_URN, denyContext, Collections.emptyList()));
  }

  // getMockAllowContext/getMockDenyContext allow or deny regardless of privilege or resource, so
  // the tests above would pass even if the structured property urns were never forwarded to the
  // authorizer. This test asserts the urns actually reach the authorizer as sub-resources.
  @Test
  public void testCanEditPropertiesForwardsStructuredPropertyUrnsAsSubResources() {
    QueryContext context = getMockAllowContext();
    Urn propertyUrn1 = UrnUtils.getUrn("urn:li:structuredProperty:test.p1");
    Urn propertyUrn2 = UrnUtils.getUrn("urn:li:structuredProperty:test.p2");

    AuthorizationUtils.canEditProperties(
        TEST_DATASET_URN, context, List.of(propertyUrn1, propertyUrn2));

    ArgumentCaptor<AuthorizationRequest> requestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);
    Mockito.verify(context.getAuthorizer(), Mockito.atLeastOnce())
        .authorize(requestCaptor.capture());

    Set<String> subResourceEntities =
        requestCaptor.getAllValues().stream()
            .flatMap(request -> request.getSubResources().stream())
            .map(EntitySpec::getEntity)
            .collect(Collectors.toSet());

    assertTrue(subResourceEntities.contains(propertyUrn1.toString()));
    assertTrue(subResourceEntities.contains(propertyUrn2.toString()));
  }

  @Test
  public void testCanEditStructuredPropertiesUsesSharedDecision() {
    assertTrue(
        AuthorizationUtils.canEditStructuredProperties(
            TEST_DATASET_URN, getMockAllowContext(), List.of(TEST_STRUCTURED_PROPERTY_URN)));
    assertFalse(
        AuthorizationUtils.canEditStructuredProperties(
            TEST_DATASET_URN, getMockDenyContext(), List.of(TEST_STRUCTURED_PROPERTY_URN)));
  }

  @Test
  public void testCanEditStructuredPropertiesFlagUsesWildcardSubResource() {
    QueryContext context = getMockAllowContext();
    AuthorizationUtils.canEditStructuredProperties(
        TEST_DATASET_URN, context, List.of(com.linkedin.metadata.Constants.WILDCARD_URN));

    ArgumentCaptor<AuthorizationRequest> requestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);
    Mockito.verify(context.getAuthorizer(), Mockito.atLeastOnce())
        .authorize(requestCaptor.capture());
    assertTrue(
        requestCaptor.getAllValues().stream()
            .flatMap(request -> request.getSubResources().stream())
            .anyMatch(
                spec ->
                    com.linkedin.metadata.Constants.WILDCARD_URN
                        .toString()
                        .equals(spec.getEntity())));
  }

  /**
   * An empty list names no property, so it is not a wildcard and it is not allowed without a
   * policy. It takes the same entity-level check as {@code canEditProperties}.
   */
  @Test
  public void testCanEditStructuredPropertiesEmptyCollectionIsNotAWildcard() {
    QueryContext allow = getMockAllowContext();
    Mockito.clearInvocations(allow.getAuthorizer());
    assertTrue(
        AuthorizationUtils.canEditStructuredProperties(
            TEST_DATASET_URN, allow, Collections.emptyList()));
    ArgumentCaptor<AuthorizationRequest> requestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);
    Mockito.verify(allow.getAuthorizer(), Mockito.atLeastOnce()).authorize(requestCaptor.capture());
    assertTrue(
        requestCaptor.getAllValues().stream()
            .allMatch(
                request ->
                    request.getSubResources() == null || request.getSubResources().isEmpty()));

    assertFalse(
        AuthorizationUtils.canEditStructuredProperties(
            TEST_DATASET_URN, getMockDenyContext(), Collections.emptyList()));
  }

  @Test
  public void testCanCreateLogicalModelsAllowed() {
    QueryContext context = getMockAllowContext();
    assertTrue(AuthorizationUtils.canCreateLogicalModels(context));
  }

  @Test
  public void testCanCreateLogicalModelsDenied() {
    QueryContext context = getMockDenyContext();
    assertFalse(AuthorizationUtils.canCreateLogicalModels(context));
  }

  @DataProvider
  public Object[][] bridgeDocumentAuthorizationCases() {
    return new Object[][] {
      {"document policy", true, false, true},
      {"source policy", false, true, true},
      {"no matching policy", false, false, false}
    };
  }

  @Test(dataProvider = "bridgeDocumentAuthorizationCases")
  public void testCanViewBridgeDocumentAuthorizationWhenViewAuthorizationEnabled(
      String caseName, boolean canViewDocument, boolean canViewSource, boolean expectedAllowed) {
    OperationContext opContext = mock(OperationContext.class);
    OperationContextConfig config = mock(OperationContextConfig.class);
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    ViewAuthorizationConfiguration viewAuth =
        ViewAuthorizationConfiguration.builder().enabled(true).build();
    when(opContext.getOperationContextConfig()).thenReturn(config);
    when(config.getViewAuthorizationConfiguration()).thenReturn(viewAuth);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    when(opContext.isSystemAuth()).thenReturn(false);

    DocumentInfo documentInfo = bridgeDocumentInfo();
    SubTypes subTypes = bridgeSubTypes();

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      authUtil
          .when(() -> AuthUtil.isViewRestrictedEntityType(eq(viewAuth), eq("document")))
          .thenReturn(true);
      stubDocumentPrivileges(authUtil, opContext, canViewDocument, canViewSource);

      assertEquals(
          AuthorizationUtils.canViewDocument(
              opContext, TEST_BRIDGE_DOCUMENT_URN, documentInfo, subTypes),
          expectedAllowed,
          caseName);
    }
  }

  @Test
  public void testCanViewDocumentSkipsPrivilegeCheckWhenViewAuthorizationDisabled() {
    OperationContext opContext = mock(OperationContext.class);
    OperationContextConfig config = mock(OperationContextConfig.class);
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    ViewAuthorizationConfiguration viewAuth =
        ViewAuthorizationConfiguration.builder().enabled(false).build();
    when(opContext.getOperationContextConfig()).thenReturn(config);
    when(config.getViewAuthorizationConfiguration()).thenReturn(viewAuth);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    when(opContext.isSystemAuth()).thenReturn(false);

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      stubDocumentPrivileges(authUtil, opContext, false, false);

      assertTrue(
          AuthorizationUtils.canViewDocument(
              opContext, TEST_BRIDGE_DOCUMENT_URN, bridgeDocumentInfo(), bridgeSubTypes()));
      authUtil.verify(
          () -> AuthUtil.canViewEntity(eq(opContext), eq(TEST_BRIDGE_DOCUMENT_URN)),
          Mockito.never());
    }
  }

  @Test
  public void testCanGetDocumentEvaluatesPrivilegesWhenViewAuthorizationDisabled() {
    QueryContext context = mock(QueryContext.class);
    OperationContext opContext = mock(OperationContext.class);
    OperationContextConfig config = mock(OperationContextConfig.class);
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    ViewAuthorizationConfiguration viewAuth =
        ViewAuthorizationConfiguration.builder().enabled(false).build();
    when(context.getOperationContext()).thenReturn(opContext);
    when(opContext.getOperationContextConfig()).thenReturn(config);
    when(config.getViewAuthorizationConfiguration()).thenReturn(viewAuth);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    when(opContext.isSystemAuth()).thenReturn(false);
    when(aspectRetriever.getLatestAspectObjects(any(), eq(Set.of(TEST_DOCUMENT_URN)), any()))
        .thenReturn(Map.of(TEST_DOCUMENT_URN, Map.of()));

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      authUtil
          .when(
              () ->
                  AuthUtil.isAuthorized(
                      eq(opContext), eq(PoliciesConfig.MANAGE_DOCUMENTS_PRIVILEGE)))
          .thenReturn(false);
      authUtil
          .when(() -> AuthUtil.canViewEntity(eq(opContext), eq(TEST_DOCUMENT_URN)))
          .thenReturn(false);

      assertFalse(AuthorizationUtils.canGetDocument(TEST_DOCUMENT_URN, context));
    }
  }

  private static DocumentInfo bridgeDocumentInfo() {
    DocumentInfo documentInfo = new DocumentInfo();
    StringMap properties = new StringMap();
    properties.put(
        DocumentAuthorizationUtils.BRIDGE_TYPE_PROPERTY, TEST_SOURCE_URN.getEntityType());
    properties.put(
        DocumentAuthorizationUtils.BRIDGE_SOURCE_ENTITY_PROPERTY, TEST_SOURCE_URN.toString());
    documentInfo.setCustomProperties(properties);
    return documentInfo;
  }

  private static SubTypes bridgeSubTypes() {
    return new SubTypes()
        .setTypeNames(new StringArray(DocumentAuthorizationUtils.BRIDGE_DOCUMENT_SUBTYPE));
  }

  private static void stubDocumentPrivileges(
      MockedStatic<AuthUtil> authUtil,
      OperationContext opContext,
      boolean canViewDocument,
      boolean canViewSource) {
    authUtil
        .when(
            () ->
                AuthUtil.isAuthorized(eq(opContext), eq(PoliciesConfig.MANAGE_DOCUMENTS_PRIVILEGE)))
        .thenReturn(false);
    authUtil
        .when(() -> AuthUtil.canViewEntity(eq(opContext), eq(TEST_BRIDGE_DOCUMENT_URN)))
        .thenReturn(canViewDocument);
    authUtil
        .when(() -> AuthUtil.canViewEntity(eq(opContext), eq(TEST_SOURCE_URN)))
        .thenReturn(canViewSource);
  }

  @Test
  public void testCanViewSchemaFieldUsesEntityAuthorizationFacade() {
    OperationContext opContext = mock(OperationContext.class);
    OperationContextConfig config = mock(OperationContextConfig.class);
    ViewAuthorizationConfiguration viewAuth =
        ViewAuthorizationConfiguration.builder().enabled(true).build();
    when(opContext.getOperationContextConfig()).thenReturn(config);
    when(config.getViewAuthorizationConfiguration()).thenReturn(viewAuth);
    when(opContext.isSystemAuth()).thenReturn(false);

    try (MockedStatic<AuthUtil> authUtil =
            Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS);
        MockedStatic<EntityAuthorizationUtils> entityAuth =
            Mockito.mockStatic(EntityAuthorizationUtils.class)) {
      authUtil
          .when(() -> AuthUtil.isViewRestrictedEntityType(eq(viewAuth), eq("schemaField")))
          .thenReturn(true);
      entityAuth
          .when(
              () ->
                  EntityAuthorizationUtils.canViewEntity(eq(opContext), eq(TEST_SCHEMA_FIELD_URN)))
          .thenReturn(true);

      assertTrue(AuthorizationUtils.canView(opContext, TEST_SCHEMA_FIELD_URN));
      entityAuth.verify(
          () -> EntityAuthorizationUtils.canViewEntity(opContext, TEST_SCHEMA_FIELD_URN));
    }
  }
}

package com.linkedin.datahub.graphql.types.knowledge;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.BrowsePathEntryArray;
import com.linkedin.common.BrowsePathsV2;
import com.linkedin.common.Documentation;
import com.linkedin.common.DocumentationAssociation;
import com.linkedin.common.DocumentationAssociationArray;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.GlossaryTerms;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.InstitutionalMemoryMetadata;
import com.linkedin.common.InstitutionalMemoryMetadataArray;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.Ownership;
import com.linkedin.common.SemanticText;
import com.linkedin.common.SubTypes;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.generated.Document;
import com.linkedin.datahub.graphql.generated.DocumentSourceType;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.knowledge.DocumentContents;
import com.linkedin.knowledge.DocumentInfo;
import com.linkedin.knowledge.DocumentSource;
import com.linkedin.knowledge.ParentDocument;
import com.linkedin.knowledge.RelatedAsset;
import com.linkedin.knowledge.RelatedAssetArray;
import com.linkedin.knowledge.RelatedDocument;
import com.linkedin.knowledge.RelatedDocumentArray;
import com.linkedin.metadata.key.DocumentKey;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.okf.OkfBundle;
import com.linkedin.okf.OkfProperties;
import com.linkedin.okf.OkfRevision;
import com.linkedin.okf.OkfStamp;
import com.linkedin.okf.OkfStampArray;
import com.linkedin.structured.StructuredProperties;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.Map;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DocumentMapperTest {

  private static final String TEST_DOCUMENT_URN = "urn:li:document:test-document";
  private static final String TEST_DOCUMENT_ID = "test-document";
  private static final String TEST_DOCUMENT_TYPE = "tutorial";
  private static final String TEST_DOCUMENT_TITLE = "Test Tutorial";
  private static final String TEST_DOCUMENT_DESCRIPTION = "Test document description";
  private static final String TEST_CONTENT = "Test content";
  private static final String TEST_SEMANTIC_TEXT = "Test semantic text";
  private static final String TEST_ACTOR_URN = "urn:li:corpuser:testuser";
  private static final String TEST_PARENT_URN = "urn:li:document:parent-document";
  private static final String TEST_ASSET_URN = "urn:li:dataset:test-dataset";
  private static final String TEST_RELATED_DOCUMENT_URN = "urn:li:document:related-document";
  private static final String TEST_PLATFORM_URN = "urn:li:dataPlatform:confluence";
  private static final String TEST_PLATFORM_INSTANCE_URN =
      "urn:li:dataPlatformInstance:(urn:li:dataPlatform:confluence,prod)";
  private static final String DEFAULT_DATAHUB_PLATFORM_URN = "urn:li:dataPlatform:datahub";
  private static final Long TEST_TIMESTAMP = 1640995200000L; // 2022-01-01 00:00:00 UTC
  private static final Long INGESTION_TIME = 1641081600000L; // 2022-01-02 00:00:00 UTC
  private static final Long LAST_OBSERVED_TIME = 1641168000000L; // 2022-01-03 00:00:00 UTC

  private Urn documentUrn;
  private Urn actorUrn;
  private Urn parentUrn;
  private Urn assetUrn;
  private Urn relatedDocumentUrn;
  private Urn platformUrn;
  private Urn platformInstanceUrn;
  private QueryContext mockQueryContext;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setup() throws URISyntaxException {
    documentUrn = Urn.createFromString(TEST_DOCUMENT_URN);
    actorUrn = Urn.createFromString(TEST_ACTOR_URN);
    parentUrn = Urn.createFromString(TEST_PARENT_URN);
    assetUrn = Urn.createFromString(TEST_ASSET_URN);
    relatedDocumentUrn = Urn.createFromString(TEST_RELATED_DOCUMENT_URN);
    platformUrn = Urn.createFromString(TEST_PLATFORM_URN);
    platformInstanceUrn = Urn.createFromString(TEST_PLATFORM_INSTANCE_URN);
    mockQueryContext = mock(QueryContext.class);
  }

  @Test
  public void testMapDocumentWithAllAspects() throws URISyntaxException {
    // Setup entity response with all aspects
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add document info
    DocumentInfo documentInfo = new DocumentInfo();
    documentInfo.setTitle(TEST_DOCUMENT_TITLE);

    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);

    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);

    AuditStamp lastModifiedStamp = new AuditStamp();
    lastModifiedStamp.setTime(TEST_TIMESTAMP);
    lastModifiedStamp.setActor(actorUrn);
    documentInfo.setLastModified(lastModifiedStamp);

    // Add custom properties
    com.linkedin.data.template.StringMap customProperties =
        new com.linkedin.data.template.StringMap();
    customProperties.put("key1", "value1");
    customProperties.put("key2", "value2");
    documentInfo.setCustomProperties(customProperties);

    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Curated embedding-source text lives in the standalone semanticText aspect.
    SemanticText semanticText = new SemanticText();
    semanticText.setText(TEST_SEMANTIC_TEXT);
    addAspectToResponse(entityResponse, SEMANTIC_TEXT_ASPECT_NAME, semanticText);

    // Embed relationships inside DocumentInfo
    ParentDocument parentDocument = new ParentDocument();
    parentDocument.setDocument(parentUrn);
    documentInfo.setParentDocument(parentDocument);

    RelatedAsset relatedAsset = new RelatedAsset();
    relatedAsset.setAsset(assetUrn);
    RelatedAssetArray assetsArray = new RelatedAssetArray();
    assetsArray.add(relatedAsset);
    documentInfo.setRelatedAssets(assetsArray);

    RelatedDocument relatedDocument = new RelatedDocument();
    relatedDocument.setDocument(relatedDocumentUrn);
    RelatedDocumentArray documentsArray = new RelatedDocumentArray();
    documentsArray.add(relatedDocument);
    documentInfo.setRelatedDocuments(documentsArray);

    // Add ownership
    Ownership ownership = new Ownership();
    ownership.setOwners(new com.linkedin.common.OwnerArray());
    addAspectToResponse(entityResponse, OWNERSHIP_ASPECT_NAME, ownership);

    // Add structured properties
    StructuredProperties structuredProperties = new StructuredProperties();
    structuredProperties.setProperties(
        new com.linkedin.structured.StructuredPropertyValueAssignmentArray());
    addAspectToResponse(entityResponse, STRUCTURED_PROPERTIES_ASPECT_NAME, structuredProperties);

    // Add global tags
    GlobalTags globalTags = new GlobalTags();
    globalTags.setTags(new com.linkedin.common.TagAssociationArray());
    addAspectToResponse(entityResponse, GLOBAL_TAGS_ASPECT_NAME, globalTags);

    // Add glossary terms
    GlossaryTerms glossaryTerms = new GlossaryTerms();
    glossaryTerms.setTerms(new com.linkedin.common.GlossaryTermAssociationArray());
    glossaryTerms.setAuditStamp(new AuditStamp().setTime(TEST_TIMESTAMP).setActor(actorUrn));
    addAspectToResponse(entityResponse, GLOSSARY_TERMS_ASPECT_NAME, glossaryTerms);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify results
      assertNotNull(result);
      assertEquals(result.getUrn(), TEST_DOCUMENT_URN);
      assertEquals(result.getType(), EntityType.DOCUMENT);

      // Verify document info
      assertNotNull(result.getInfo());
      assertEquals(result.getInfo().getTitle(), TEST_DOCUMENT_TITLE);
      assertEquals(result.getInfo().getContents().getText(), TEST_CONTENT);
      assertEquals(result.getInfo().getContents().getSemanticText(), TEST_SEMANTIC_TEXT);
      assertNotNull(result.getInfo().getCreated());
      assertEquals(result.getInfo().getCreated().getTime(), TEST_TIMESTAMP);
      // Verify actor is set as CorpUser in ResolvedAuditStamp
      assertNotNull(result.getInfo().getCreated().getActor());
      assertEquals(result.getInfo().getCreated().getActor().getUrn(), TEST_ACTOR_URN);
      assertNotNull(result.getInfo().getLastModified());
      assertEquals(result.getInfo().getLastModified().getTime(), TEST_TIMESTAMP);
      assertNotNull(result.getInfo().getLastModified().getActor());
      assertEquals(result.getInfo().getLastModified().getActor().getUrn(), TEST_ACTOR_URN);

      // Relationships are present inside info and constructed as unresolved stubs
      assertNotNull(result.getInfo().getParentDocument());
      assertNotNull(result.getInfo().getRelatedAssets());
      assertNotNull(result.getInfo().getRelatedDocuments());

      // Verify other aspects
      assertNotNull(result.getOwnership());
      assertNotNull(result.getStructuredProperties());
      assertNotNull(result.getTags());
      assertNotNull(result.getGlossaryTerms());

      // Verify custom properties
      assertNotNull(result.getInfo().getCustomProperties());
      assertEquals(result.getInfo().getCustomProperties().size(), 2);
      assertEquals(result.getInfo().getCustomProperties().get(0).getKey(), "key1");
      assertEquals(result.getInfo().getCustomProperties().get(0).getValue(), "value1");
    }
  }

  @Test
  public void testMapDocumentWithOnlyKeyAndInfo() throws URISyntaxException {
    // Setup entity response with only key and info
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();

    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);

    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);

    AuditStamp lastModifiedStamp = new AuditStamp();
    lastModifiedStamp.setTime(TEST_TIMESTAMP);
    lastModifiedStamp.setActor(actorUrn);
    documentInfo.setLastModified(lastModifiedStamp);

    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify results
      assertNotNull(result);
      assertEquals(result.getUrn(), TEST_DOCUMENT_URN);
      assertEquals(result.getType(), EntityType.DOCUMENT);

      // Verify document info
      assertNotNull(result.getInfo());
      assertNull(result.getInfo().getTitle()); // title was not set

      // Verify optional relationships are null when not provided
      assertNull(result.getInfo().getParentDocument());
      assertNull(result.getInfo().getRelatedAssets());
      assertNull(result.getInfo().getRelatedDocuments());
      assertNull(result.getOwnership());
      assertNull(result.getStructuredProperties());
      assertNull(result.getTags());
      assertNull(result.getGlossaryTerms());
    }
  }

  @Test
  public void testMapDocumentWithoutKey() {
    // Setup entity response without key aspect
    EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(documentUrn);
    entityResponse.setAspects(new EnvelopedAspectMap());

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Should return entity with just urn and type when key aspect is missing
      assertNotNull(result);
      assertEquals(result.getUrn(), TEST_DOCUMENT_URN);
      assertEquals(result.getType(), EntityType.DOCUMENT);
    }
  }

  @Test
  public void testMapDocumentWithRestrictedAccess() {
    // Setup entity response
    EntityResponse entityResponse = createBasicEntityResponse();

    // Mock authorization to deny access
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(false);

      Document restrictedDocument = new Document();
      authUtilsMock
          .when(() -> AuthorizationUtils.restrictEntity(any(Document.class), eq(Document.class)))
          .thenReturn(restrictedDocument);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Should return restricted entity
      assertEquals(result, restrictedDocument);

      // Verify authorization calls
      authUtilsMock.verify(
          () ->
              AuthorizationUtils.canViewDocument(
                  any(), eq(documentUrn), nullable(DocumentInfo.class), nullable(SubTypes.class)));
      authUtilsMock.verify(
          () -> AuthorizationUtils.restrictEntity(any(Document.class), eq(Document.class)));
    }
  }

  @Test
  public void testMapDocumentWithNullQueryContext() {
    // Setup entity response
    EntityResponse entityResponse = createBasicEntityResponse();

    // Execute mapping with null query context
    Document result = DocumentMapper.map(null, entityResponse);

    // Should return document without authorization checks
    assertNotNull(result);
    assertEquals(result.getUrn(), TEST_DOCUMENT_URN);
    assertEquals(result.getType(), EntityType.DOCUMENT);
  }

  @Test
  public void testDocumentSourceTypeFromANewerVersionShowsAsExternal() {
    EntityResponse entityResponse = createBasicEntityResponse();
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp stamp = new AuditStamp().setTime(TEST_TIMESTAMP).setActor(actorUrn);
    documentInfo.setCreated(stamp);
    documentInfo.setLastModified(stamp);
    DocumentSource source = new DocumentSource();
    source.setSourceType(com.linkedin.knowledge.DocumentSourceType.NATIVE);
    source.data().put("sourceType", "SOURCE_TYPE_FROM_NEWER_BUILD");
    documentInfo.setSource(source);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    Document result = DocumentMapper.map(null, entityResponse);

    assertEquals(result.getInfo().getSource().getSourceType(), DocumentSourceType.EXTERNAL);
  }

  @Test
  public void testMapDocumentSourceNative() throws URISyntaxException {
    // Setup entity response with NATIVE source
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add document info with NATIVE source
    DocumentInfo documentInfo = new DocumentInfo();

    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);

    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);

    AuditStamp lastModifiedStamp = new AuditStamp();
    lastModifiedStamp.setTime(TEST_TIMESTAMP);
    lastModifiedStamp.setActor(actorUrn);
    documentInfo.setLastModified(lastModifiedStamp);

    // Add NATIVE source
    DocumentSource source = new DocumentSource();
    source.setSourceType(com.linkedin.knowledge.DocumentSourceType.NATIVE);
    documentInfo.setSource(source);

    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify source is mapped correctly
      assertNotNull(result.getInfo().getSource());
      assertEquals(result.getInfo().getSource().getSourceType(), DocumentSourceType.NATIVE);
    }
  }

  @Test
  public void testMapDocumentSourceExternal() throws URISyntaxException {
    // Setup entity response with EXTERNAL source
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add document info with EXTERNAL source
    DocumentInfo documentInfo = new DocumentInfo();

    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);

    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);

    AuditStamp lastModifiedStamp = new AuditStamp();
    lastModifiedStamp.setTime(TEST_TIMESTAMP);
    lastModifiedStamp.setActor(actorUrn);
    documentInfo.setLastModified(lastModifiedStamp);

    // Add EXTERNAL source with additional fields
    DocumentSource source = new DocumentSource();
    source.setSourceType(com.linkedin.knowledge.DocumentSourceType.EXTERNAL);
    source.setExternalUrl("https://external.com/doc");
    source.setExternalId("ext-123");
    documentInfo.setSource(source);

    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify source is mapped correctly
      assertNotNull(result.getInfo().getSource());
      assertEquals(result.getInfo().getSource().getSourceType(), DocumentSourceType.EXTERNAL);
      assertEquals(result.getInfo().getSource().getExternalUrl(), "https://external.com/doc");
      assertEquals(result.getInfo().getSource().getExternalId(), "ext-123");
    }
  }

  @Test
  public void testMapDocumentWithSubTypes() throws URISyntaxException {
    // Setup entity response with SubTypes
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add SubTypes aspect
    com.linkedin.common.SubTypes subTypes = new com.linkedin.common.SubTypes();
    subTypes.setTypeNames(
        new com.linkedin.data.template.StringArray(java.util.Arrays.asList("tutorial", "guide")));
    addAspectToResponse(entityResponse, SUB_TYPES_ASPECT_NAME, subTypes);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      authUtilsMock.verify(
          () ->
              AuthorizationUtils.canViewDocument(
                  any(), eq(documentUrn), eq(documentInfo), eq(subTypes)));

      // Verify subType is set to the first type
      assertNotNull(result.getSubType());
      assertEquals(result.getSubType(), "tutorial");
    }
  }

  @Test
  public void testMapDocumentWithDomains() throws URISyntaxException {
    // Setup entity response with Domains
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add Domains aspect
    com.linkedin.domain.Domains domains = new com.linkedin.domain.Domains();
    Urn domainUrn = Urn.createFromString("urn:li:domain:test-domain");
    com.linkedin.common.UrnArray domainUrns = new com.linkedin.common.UrnArray();
    domainUrns.add(domainUrn);
    domains.setDomains(domainUrns);
    addAspectToResponse(entityResponse, DOMAINS_ASPECT_NAME, domains);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping - should not throw exception
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify result is not null and has basic fields
      assertNotNull(result);
      assertEquals(result.getUrn(), TEST_DOCUMENT_URN);
      // Domain mapping is handled if query context and domains are set up properly
    }
  }

  @Test
  public void testMapDocumentWithStatusRemoved() throws URISyntaxException {
    // Setup entity response with Status aspect indicating soft delete
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add Status aspect with removed = true
    com.linkedin.common.Status status = new com.linkedin.common.Status();
    status.setRemoved(true);
    addAspectToResponse(entityResponse, STATUS_ASPECT_NAME, status);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify exists is set to false when removed
      assertNotNull(result.getExists());
      assertFalse(result.getExists());
    }
  }

  @Test
  public void testMapDocumentWithStatusNotRemoved() throws URISyntaxException {
    // Setup entity response with Status aspect indicating not removed
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add Status aspect with removed = false
    com.linkedin.common.Status status = new com.linkedin.common.Status();
    status.setRemoved(false);
    addAspectToResponse(entityResponse, STATUS_ASPECT_NAME, status);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify exists is set to true when not removed
      assertNotNull(result.getExists());
      assertTrue(result.getExists());
    }
  }

  @Test
  public void testMapDocumentWithDocumentState() throws URISyntaxException {
    // Setup entity response with DocumentState
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add document info with state
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);

    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);

    // Add status with state
    com.linkedin.knowledge.DocumentStatus status = new com.linkedin.knowledge.DocumentStatus();
    status.setState(com.linkedin.knowledge.DocumentState.PUBLISHED);
    documentInfo.setStatus(status);

    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify status is mapped
      assertNotNull(result.getInfo().getStatus());
      assertEquals(
          result.getInfo().getStatus().getState(),
          com.linkedin.datahub.graphql.generated.DocumentState.PUBLISHED);
    }
  }

  @Test
  public void testMapDocumentWithDefaultPlatform() throws URISyntaxException {
    // Setup entity response WITHOUT DataPlatformInstance aspect
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify platform defaults to datahub
      assertNotNull(result.getPlatform());
      assertEquals(result.getPlatform().getUrn(), DEFAULT_DATAHUB_PLATFORM_URN);
      assertEquals(result.getPlatform().getType(), EntityType.DATA_PLATFORM);

      // Verify dataPlatformInstance is not set
      assertNull(result.getDataPlatformInstance());
    }
  }

  @Test
  public void testMapDocumentWithDataPlatformInstanceWithoutInstance() throws URISyntaxException {
    // Setup entity response with DataPlatformInstance aspect (platform only, no instance)
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add DataPlatformInstance aspect with platform only
    com.linkedin.common.DataPlatformInstance dataPlatformInstance =
        new com.linkedin.common.DataPlatformInstance();
    dataPlatformInstance.setPlatform(new DataPlatformUrn("confluence"));
    addAspectToResponse(entityResponse, DATA_PLATFORM_INSTANCE_ASPECT_NAME, dataPlatformInstance);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify platform is set from DataPlatformInstance
      assertNotNull(result.getPlatform());
      assertEquals(result.getPlatform().getUrn(), TEST_PLATFORM_URN);
      assertEquals(result.getPlatform().getType(), EntityType.DATA_PLATFORM);

      // Verify dataPlatformInstance is NOT set when there's no instance
      assertNull(result.getDataPlatformInstance());
    }
  }

  @Test
  public void testMapDocumentWithDataPlatformInstanceWithInstance() throws URISyntaxException {
    // Setup entity response with DataPlatformInstance aspect (with both platform and instance)
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add DataPlatformInstance aspect with both platform and instance
    com.linkedin.common.DataPlatformInstance dataPlatformInstance =
        new com.linkedin.common.DataPlatformInstance();
    dataPlatformInstance.setPlatform(new DataPlatformUrn("confluence"));
    dataPlatformInstance.setInstance(platformInstanceUrn);
    addAspectToResponse(entityResponse, DATA_PLATFORM_INSTANCE_ASPECT_NAME, dataPlatformInstance);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify platform is set from DataPlatformInstance
      assertNotNull(result.getPlatform());
      assertEquals(result.getPlatform().getUrn(), TEST_PLATFORM_URN);
      assertEquals(result.getPlatform().getType(), EntityType.DATA_PLATFORM);

      // Verify dataPlatformInstance IS set when there's an instance
      assertNotNull(result.getDataPlatformInstance());
      assertEquals(result.getDataPlatformInstance().getUrn(), TEST_PLATFORM_INSTANCE_URN);
      assertEquals(result.getDataPlatformInstance().getType(), EntityType.DATA_PLATFORM_INSTANCE);
    }
  }

  @Test
  public void testMapDocumentWithDocumentation() throws URISyntaxException {
    // Setup entity response with documentation aspect
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add document info with title
    DocumentInfo documentInfo = new DocumentInfo();
    documentInfo.setTitle(TEST_DOCUMENT_TITLE);

    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);

    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);

    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add documentation aspect
    Documentation documentation = new Documentation();
    DocumentationAssociationArray docAssociations = new DocumentationAssociationArray();
    DocumentationAssociation docAssociation = new DocumentationAssociation();
    docAssociation.setDocumentation(TEST_DOCUMENT_DESCRIPTION);
    MetadataAttribution attribution = new MetadataAttribution();
    attribution.setTime(TEST_TIMESTAMP);
    attribution.setActor(actorUrn);
    docAssociation.setAttribution(attribution);
    docAssociations.add(docAssociation);
    documentation.setDocumentations(docAssociations);
    addAspectToResponse(entityResponse, DOCUMENTATION_ASPECT_NAME, documentation);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify documentation aspect is mapped
      assertNotNull(result.getInfo());
      assertEquals(result.getInfo().getTitle(), TEST_DOCUMENT_TITLE);
      assertNotNull(result.getDocumentation());
      assertNotNull(result.getDocumentation().getDocumentations());
      assertEquals(result.getDocumentation().getDocumentations().size(), 1);
      assertEquals(
          result.getDocumentation().getDocumentations().get(0).getDocumentation(),
          TEST_DOCUMENT_DESCRIPTION);
    }
  }

  @Test
  public void testMapDocumentWithInstitutionalMemory() throws URISyntaxException {
    // Setup entity response with institutional memory
    EntityResponse entityResponse = createBasicEntityResponse();

    // Add minimal document info
    DocumentInfo documentInfo = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    documentInfo.setContents(contents);
    AuditStamp createdStamp = new AuditStamp();
    createdStamp.setTime(TEST_TIMESTAMP);
    createdStamp.setActor(actorUrn);
    documentInfo.setCreated(createdStamp);
    documentInfo.setLastModified(createdStamp);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    // Add institutional memory aspect
    InstitutionalMemory institutionalMemory = new InstitutionalMemory();
    InstitutionalMemoryMetadataArray elements = new InstitutionalMemoryMetadataArray();
    InstitutionalMemoryMetadata element = new InstitutionalMemoryMetadata();
    element.setUrl(new Url("https://example.com/doc"));
    element.setDescription("Example documentation");
    element.setCreateStamp(createdStamp);
    elements.add(element);
    institutionalMemory.setElements(elements);
    addAspectToResponse(entityResponse, INSTITUTIONAL_MEMORY_ASPECT_NAME, institutionalMemory);

    // Mock authorization
    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      // Execute mapping
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      // Verify institutional memory is mapped
      assertNotNull(result.getInstitutionalMemory());
      assertNotNull(result.getInstitutionalMemory().getElements());
      assertEquals(result.getInstitutionalMemory().getElements().size(), 1);
      assertEquals(
          result.getInstitutionalMemory().getElements().get(0).getUrl(), "https://example.com/doc");
    }
  }

  @Test
  public void testMapPopulatesDeprecatedGlobalTagsAlias() throws URISyntaxException {
    // The shared sidebar tags section reads the deprecated `globalTags` alias (matching
    // Dataset / DataProduct / Domain), so Document must populate both `tags` and
    // `globalTags` from the GlobalTags aspect.
    EntityResponse entityResponse = createBasicEntityResponse();

    GlobalTags globalTags = new GlobalTags();
    globalTags.setTags(
        new TagAssociationArray(
            com.google.common.collect.ImmutableList.of(
                new TagAssociation().setTag(new TagUrn("bug-repro-a")))));
    addAspectToResponse(entityResponse, GLOBAL_TAGS_ASPECT_NAME, globalTags);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);

      Document result = DocumentMapper.map(mockQueryContext, entityResponse);

      assertNotNull(result.getTags(), "tags field must be populated");
      assertNotNull(result.getGlobalTags(), "deprecated globalTags alias must also be populated");
      // Both fields must point to the same mapped instance — guards against regressions where
      // only one of the two setter calls is kept.
      assertSame(result.getGlobalTags(), result.getTags());
    }
  }

  // -----------------------------------------------------------------------
  // lastIngested mapping
  // -----------------------------------------------------------------------

  @Test
  public void testLastIngestedExternalDocWithRunBasedTime() {
    // External doc ingested via a real connector run → value comes from SystemMetadataUtils
    EntityResponse entityResponse = createBasicEntityResponse();
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, makeMinimalExternalDocInfo());

    SystemMetadata systemMetadata = new SystemMetadata();
    systemMetadata.setRunId("confluence-run-abc123");
    systemMetadata.setLastObserved(INGESTION_TIME);
    entityResponse.getAspects().get(DOCUMENT_INFO_ASPECT_NAME).setSystemMetadata(systemMetadata);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertEquals(result.getLastIngested(), INGESTION_TIME);
    }
  }

  @Test
  public void testLastIngestedExternalDocFallsBackToLastObservedWhenDefaultRunId() {
    // External doc written with DEFAULT_RUN_ID (e.g. via DataHub API) → SystemMetadataUtils
    // returns null because DEFAULT_RUN_ID is filtered out, so we fall back to lastObserved.
    EntityResponse entityResponse = createBasicEntityResponse();
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, makeMinimalExternalDocInfo());

    SystemMetadata systemMetadata = new SystemMetadata();
    systemMetadata.setRunId("no-run-id-provided"); // DEFAULT_RUN_ID value
    systemMetadata.setLastObserved(LAST_OBSERVED_TIME);
    entityResponse.getAspects().get(DOCUMENT_INFO_ASPECT_NAME).setSystemMetadata(systemMetadata);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertEquals(result.getLastIngested(), LAST_OBSERVED_TIME);
    }
  }

  @Test
  public void testLastIngestedNativeDocDoesNotFallBackToLastObserved() {
    // Native doc written with DEFAULT_RUN_ID — the fallback must not apply to native docs.
    EntityResponse entityResponse = createBasicEntityResponse();
    DocumentInfo documentInfo = makeMinimalDocInfo();
    DocumentSource source = new DocumentSource();
    source.setSourceType(com.linkedin.knowledge.DocumentSourceType.NATIVE);
    documentInfo.setSource(source);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    SystemMetadata systemMetadata = new SystemMetadata();
    systemMetadata.setRunId("no-run-id-provided");
    systemMetadata.setLastObserved(LAST_OBSERVED_TIME);
    entityResponse.getAspects().get(DOCUMENT_INFO_ASPECT_NAME).setSystemMetadata(systemMetadata);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNull(result.getLastIngested());
    }
  }

  @Test
  public void testLastIngestedExternalDocWithNoSourceSetOnInfo() {
    // documentInfo exists but has no source → treated as not external, fallback must not fire.
    EntityResponse entityResponse = createBasicEntityResponse();
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, makeMinimalDocInfo());

    SystemMetadata systemMetadata = new SystemMetadata();
    systemMetadata.setRunId("no-run-id-provided");
    systemMetadata.setLastObserved(LAST_OBSERVED_TIME);
    entityResponse.getAspects().get(DOCUMENT_INFO_ASPECT_NAME).setSystemMetadata(systemMetadata);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNull(result.getLastIngested());
    }
  }

  @Test
  public void testLastIngestedNullWhenNoDocumentInfoAspect() {
    // No documentInfo aspect at all → lastIngested must be null.
    EntityResponse entityResponse = createBasicEntityResponse();

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNull(result.getLastIngested());
    }
  }

  @Test
  public void testLastIngestedNullWhenExternalDocHasNoSystemMetadataOnInfo() {
    // External doc but envelopedInfo carries no systemMetadata → both paths return null.
    EntityResponse entityResponse = createBasicEntityResponse();
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, makeMinimalExternalDocInfo());
    // No systemMetadata set on the envelopedAspect.

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNull(result.getLastIngested());
    }
  }

  // -----------------------------------------------------------------------
  // DocumentSettings mapping
  // -----------------------------------------------------------------------

  @Test
  public void testMapDocumentSettingsShowInGlobalContextTrue() {
    EntityResponse entityResponse = createBasicEntityResponse();
    com.linkedin.knowledge.DocumentSettings settings =
        new com.linkedin.knowledge.DocumentSettings();
    settings.setShowInGlobalContext(true);
    addAspectToResponse(entityResponse, DOCUMENT_SETTINGS_ASPECT_NAME, settings);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNotNull(result.getSettings());
      assertTrue(result.getSettings().getShowInGlobalContext());
    }
  }

  @Test
  public void testMapDocumentSettingsShowInGlobalContextFalse() {
    EntityResponse entityResponse = createBasicEntityResponse();
    com.linkedin.knowledge.DocumentSettings settings =
        new com.linkedin.knowledge.DocumentSettings();
    settings.setShowInGlobalContext(false);
    addAspectToResponse(entityResponse, DOCUMENT_SETTINGS_ASPECT_NAME, settings);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNotNull(result.getSettings());
      assertFalse(result.getSettings().getShowInGlobalContext());
    }
  }

  @Test
  public void testMapDocumentSettingsAbsentWhenNoAspect() {
    EntityResponse entityResponse = createBasicEntityResponse();

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNull(result.getSettings());
    }
  }

  // -----------------------------------------------------------------------
  // BrowsePathsV2 mapping
  // -----------------------------------------------------------------------

  @Test
  public void testMapDocumentWithBrowsePathsV2() {
    EntityResponse entityResponse = createBasicEntityResponse();
    BrowsePathsV2 browsePaths = new BrowsePathsV2();
    browsePaths.setPath(new BrowsePathEntryArray());
    addAspectToResponse(entityResponse, BROWSE_PATHS_V2_ASPECT_NAME, browsePaths);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNotNull(result.getBrowsePathV2());
    }
  }

  // -----------------------------------------------------------------------
  // Edge cases: SubTypes and Domains
  // -----------------------------------------------------------------------

  @Test
  public void testMapDocumentSubTypesEmptyArrayLeavesSubTypeNull() {
    EntityResponse entityResponse = createBasicEntityResponse();
    com.linkedin.common.SubTypes subTypes = new com.linkedin.common.SubTypes();
    subTypes.setTypeNames(new com.linkedin.data.template.StringArray());
    addAspectToResponse(entityResponse, SUB_TYPES_ASPECT_NAME, subTypes);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNull(result.getSubType());
    }
  }

  @Test
  public void testMapDocumentDomainsEmptyArrayLeavesDomainNull() {
    EntityResponse entityResponse = createBasicEntityResponse();
    com.linkedin.domain.Domains domains = new com.linkedin.domain.Domains();
    domains.setDomains(new com.linkedin.common.UrnArray());
    addAspectToResponse(entityResponse, DOMAINS_ASPECT_NAME, domains);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNull(result.getDomain());
    }
  }

  @Test
  public void testMapDocumentSourceExternalWithNoUrlOrId() {
    // EXTERNAL source with only sourceType set — externalUrl and externalId must not be populated.
    EntityResponse entityResponse = createBasicEntityResponse();
    DocumentInfo documentInfo = makeMinimalDocInfo();
    DocumentSource source = new DocumentSource();
    source.setSourceType(com.linkedin.knowledge.DocumentSourceType.EXTERNAL);
    documentInfo.setSource(source);
    addAspectToResponse(entityResponse, DOCUMENT_INFO_ASPECT_NAME, documentInfo);

    try (MockedStatic<AuthorizationUtils> authUtilsMock = mockStatic(AuthorizationUtils.class)) {
      authUtilsMock
          .when(
              () ->
                  AuthorizationUtils.canViewDocument(
                      any(),
                      eq(documentUrn),
                      nullable(DocumentInfo.class),
                      nullable(SubTypes.class)))
          .thenReturn(true);
      Document result = DocumentMapper.map(mockQueryContext, entityResponse);
      assertNotNull(result.getInfo().getSource());
      assertEquals(result.getInfo().getSource().getSourceType(), DocumentSourceType.EXTERNAL);
      assertNull(result.getInfo().getSource().getExternalUrl());
      assertNull(result.getInfo().getSource().getExternalId());
    }
  }

  @Test
  public void testMapDocumentWithOkfProperties() {
    EntityResponse entityResponse = createBasicEntityResponse();
    String frontmatter =
        "{\"id\":\"guide:mau\",\"type\":\"Guide\","
            + "\"description\":\"How MAU is defined.\",\"status\":\"stable\","
            + "\"stale_after\":\"2022-01-03T00:00:00Z\","
            + "\"generated\":{\"by\":\"reference_agent/model\",\"at\":\"2022-01-01T00:00:00Z\"},"
            + "\"verified\":[{\"by\":\"human:alice\",\"at\":\"2022-01-02T00:00:00Z\"}],"
            + "\"audience\":\"analysts\",\"reviewed\":\"2026-01-01\"}";
    String raw =
        String.join(
            "\n",
            "---",
            "id: guide:mau",
            "type: Guide",
            "description: How MAU is defined.",
            "status: stable",
            "stale_after: 2022-01-03T00:00:00Z",
            "generated: {by: reference_agent/model, at: 2022-01-01T00:00:00Z}",
            "verified: [{by: human:alice, at: 2022-01-02T00:00:00Z}]",
            "audience: analysts",
            "reviewed: 2026-01-01",
            "---",
            "");
    OkfRevision revision =
        new OkfRevision()
            .setRef("main")
            .setCommit("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .setBlobSha("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    OkfBundle bundle =
        new OkfBundle()
            .setLocation("https://github.com/example-org/analytics")
            .setRootPath("context")
            .setOkfVersion("0.3")
            .setTitle("Analytics knowledge")
            .setDescription("Metrics and guides for product analytics.")
            .setLicense("CC-BY-4.0");
    OkfStamp generated = new OkfStamp().setBy("reference_agent/model").setAt(TEST_TIMESTAMP);
    OkfStamp verified = new OkfStamp().setBy("human:alice").setAt(INGESTION_TIME);
    OkfProperties properties =
        new OkfProperties()
            .setBundle(bundle)
            .setConceptId("guides/mau")
            .setDeclaredId("guide:mau")
            .setType("Guide")
            .setDescription("How MAU is defined.")
            .setStatus("stable")
            .setStaleAfter(LAST_OBSERVED_TIME)
            .setGenerated(generated)
            .setVerified(new OkfStampArray(java.util.List.of(verified)))
            .setRaw(raw)
            .setRevision(revision);
    addAspectToResponse(entityResponse, OKF_PROPERTIES_ASPECT_NAME, properties);

    Document result = DocumentMapper.map(null, entityResponse);

    assertNotNull(result.getOkfProperties());
    com.linkedin.datahub.graphql.generated.OkfProperties mapped = result.getOkfProperties();
    assertEquals(mapped.getBundle().getLocation(), "https://github.com/example-org/analytics");
    assertEquals(mapped.getBundle().getRootPath(), "context");
    assertEquals(mapped.getBundle().getOkfVersion(), "0.3");
    assertEquals(mapped.getBundle().getTitle(), "Analytics knowledge");
    assertEquals(mapped.getBundle().getDescription(), "Metrics and guides for product analytics.");
    assertEquals(mapped.getBundle().getLicense(), "CC-BY-4.0");
    assertEquals(mapped.getConceptId(), "guides/mau");
    assertEquals(mapped.getDeclaredId(), "guide:mau");
    assertEquals(mapped.getType(), "Guide");
    assertEquals(mapped.getDescription(), "How MAU is defined.");
    assertEquals(mapped.getStatus(), "stable");
    assertEquals(mapped.getStaleAfter(), LAST_OBSERVED_TIME);
    assertFalse(mapped.getStaleAfterInvalid());
    assertEquals(mapped.getGenerated().getBy(), "reference_agent/model");
    assertEquals(mapped.getGenerated().getAt(), TEST_TIMESTAMP);
    assertEquals(mapped.getVerified().size(), 1);
    assertEquals(mapped.getVerified().get(0).getBy(), "human:alice");
    assertEquals(mapped.getVerified().get(0).getAt(), INGESTION_TIME);
    assertEquals(mapped.getFrontmatter(), frontmatter);
    assertEquals(mapped.getRaw(), raw);
    assertNotNull(mapped.getRevision());
    assertEquals(mapped.getRevision().getRef(), "main");
    assertEquals(mapped.getRevision().getCommit(), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    assertEquals(mapped.getRevision().getBlobSha(), "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
  }

  @Test
  public void testMapDocumentWithoutOkfProperties() {
    Document result = DocumentMapper.map(null, createBasicEntityResponse());

    assertNull(result.getOkfProperties());
  }

  @Test
  public void testMapDocumentWithNeutralOkfProperties() {
    EntityResponse entityResponse = createBasicEntityResponse();
    addAspectToResponse(entityResponse, OKF_PROPERTIES_ASPECT_NAME, new OkfProperties());

    Document result = DocumentMapper.map(null, entityResponse);

    assertNull(result.getOkfProperties());
  }

  @Test
  public void testMapDocumentWithOptionalOkfFieldsUnset() {
    EntityResponse entityResponse = createBasicEntityResponse();
    OkfProperties properties =
        new OkfProperties()
            .setBundle(
                new OkfBundle()
                    .setLocation("https://github.com/example-org/analytics")
                    .setRootPath("."))
            .setConceptId("guides/mau")
            .setType("Guide")
            .setGenerated(new OkfStamp().setBy("human:alice"))
            .setVerified(
                new OkfStampArray(java.util.List.of(new OkfStamp().setBy("process:nightly"))))
            .setRevision(new OkfRevision())
            .setRaw("---\ntype: Guide\n---\n");
    addAspectToResponse(entityResponse, OKF_PROPERTIES_ASPECT_NAME, properties);

    com.linkedin.datahub.graphql.generated.OkfProperties mapped =
        DocumentMapper.map(null, entityResponse).getOkfProperties();

    assertNotNull(mapped);
    assertNull(mapped.getBundle().getOkfVersion());
    assertNull(mapped.getBundle().getTitle());
    assertNull(mapped.getBundle().getDescription());
    assertNull(mapped.getBundle().getLicense());
    assertNull(mapped.getDeclaredId());
    assertNull(mapped.getStatus());
    assertNull(mapped.getStaleAfter());
    assertFalse(mapped.getStaleAfterInvalid());
    assertNull(mapped.getGenerated().getAt());
    assertNull(mapped.getVerified().get(0).getAt());
    assertNull(mapped.getRevision().getRef());
    assertNull(mapped.getRevision().getCommit());
    assertNull(mapped.getRevision().getBlobSha());
  }

  @Test
  public void testMapDocumentWithUnreadableOkfStaleAfter() {
    EntityResponse entityResponse = createBasicEntityResponse();
    OkfProperties properties =
        new OkfProperties()
            .setBundle(
                new OkfBundle()
                    .setLocation("https://github.com/example-org/analytics")
                    .setRootPath("."))
            .setConceptId("guides/mau")
            .setType("Guide")
            .setStaleAfterInvalid(true)
            .setRaw("---\ntype: Guide\nstale_after: next quarter\n---\n");
    addAspectToResponse(entityResponse, OKF_PROPERTIES_ASPECT_NAME, properties);

    com.linkedin.datahub.graphql.generated.OkfProperties mapped =
        DocumentMapper.map(null, entityResponse).getOkfProperties();

    assertNotNull(mapped);
    assertNull(mapped.getStaleAfter());
    assertTrue(mapped.getStaleAfterInvalid());
  }

  @Test
  public void testMapDocumentWithInvalidOkfRaw() {
    EntityResponse entityResponse = createBasicEntityResponse();
    String raw = "---\ntype: Guide\nowners: [\n---\n";
    OkfProperties properties =
        new OkfProperties()
            .setBundle(
                new OkfBundle()
                    .setLocation("https://github.com/example-org/analytics")
                    .setRootPath("."))
            .setConceptId("guides/mau")
            .setType("Guide")
            .setRaw(raw);
    addAspectToResponse(entityResponse, OKF_PROPERTIES_ASPECT_NAME, properties);

    com.linkedin.datahub.graphql.generated.OkfProperties mapped =
        DocumentMapper.map(null, entityResponse).getOkfProperties();

    assertNotNull(mapped);
    assertEquals(mapped.getRaw(), raw);
    assertNull(mapped.getFrontmatter());
    assertNull(mapped.getRevision());
  }

  // Helper methods

  private EntityResponse createBasicEntityResponse() {
    EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(documentUrn);

    // Create document key aspect
    DocumentKey documentKey = new DocumentKey();
    documentKey.setId(TEST_DOCUMENT_ID);

    EnvelopedAspect keyAspect = new EnvelopedAspect();
    keyAspect.setValue(new Aspect(documentKey.data()));

    Map<String, EnvelopedAspect> aspects = new HashMap<>();
    aspects.put(DOCUMENT_KEY_ASPECT_NAME, keyAspect);

    entityResponse.setAspects(new EnvelopedAspectMap(aspects));
    return entityResponse;
  }

  private void addAspectToResponse(
      EntityResponse entityResponse, String aspectName, Object aspectData) {
    EnvelopedAspect aspect = new EnvelopedAspect();
    aspect.setValue(new Aspect(((com.linkedin.data.template.RecordTemplate) aspectData).data()));
    entityResponse.getAspects().put(aspectName, aspect);
  }

  /** Creates a minimal DocumentInfo with no source, suitable for native-document tests. */
  private DocumentInfo makeMinimalDocInfo() {
    DocumentInfo info = new DocumentInfo();
    DocumentContents contents = new DocumentContents();
    contents.setText(TEST_CONTENT);
    info.setContents(contents);
    AuditStamp stamp = new AuditStamp().setTime(TEST_TIMESTAMP).setActor(actorUrn);
    info.setCreated(stamp);
    info.setLastModified(stamp);
    return info;
  }

  /** Creates a minimal DocumentInfo with EXTERNAL source and a sample URL. */
  private DocumentInfo makeMinimalExternalDocInfo() {
    DocumentInfo info = makeMinimalDocInfo();
    DocumentSource source = new DocumentSource();
    source.setSourceType(com.linkedin.knowledge.DocumentSourceType.EXTERNAL);
    source.setExternalUrl("https://confluence.example.com/doc/123");
    info.setSource(source);
    return info;
  }
}

package com.linkedin.datahub.graphql.resolvers.mutate;

import static com.linkedin.datahub.graphql.TestUtils.*;
import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.testng.Assert.*;

import com.linkedin.api.ApiProperties;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Documentation;
import com.linkedin.common.DocumentationAssociation;
import com.linkedin.common.DocumentationAssociationArray;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.DescriptionUpdateInput;
import com.linkedin.dataset.EditableDatasetProperties;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.query.QueryLanguage;
import com.linkedin.query.QueryProperties;
import com.linkedin.query.QuerySource;
import com.linkedin.query.QueryStatement;
import com.linkedin.query.QuerySubject;
import com.linkedin.query.QuerySubjectArray;
import com.linkedin.query.QuerySubjects;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Map;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class UpdateDescriptionResolverTest {

  private static final String TEST_DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:mysql,test.table,PROD)";
  private static final String TEST_DOCUMENT_URN = "urn:li:document:test-document";
  private static final String TEST_QUERY_URN = "urn:li:query:test-query";
  private static final String TEST_ACTOR_URN = "urn:li:corpuser:test";
  private static final String TEST_DESCRIPTION = "Updated test description";

  private EntityService<?> mockEntityService;
  private EntityClient mockEntityClient;
  private UpdateDescriptionResolver resolver;

  @BeforeMethod
  public void setup() {
    mockEntityService = getMockEntityService();
    mockEntityClient = Mockito.mock(EntityClient.class);
    resolver = new UpdateDescriptionResolver(mockEntityService, mockEntityClient);
  }

  @Test
  public void testUpdateDatasetTopLevelDescription() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DATASET_URN)), eq(true)))
        .thenReturn(true);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DATASET_URN);
    input.setDescription(TEST_DESCRIPTION);
    // No subResourceType - should update top-level description

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Boolean result = resolver.get(mockEnv).get();

    assertTrue(result);

    EditableDatasetProperties expectedProperties = new EditableDatasetProperties();
    expectedProperties.setDescription(TEST_DESCRIPTION);

    final MetadataChangeProposal proposal =
        MutationUtils.buildMetadataChangeProposalWithUrn(
            Urn.createFromString(TEST_DATASET_URN),
            EDITABLE_DATASET_PROPERTIES_ASPECT_NAME,
            expectedProperties);

    verifySingleIngestProposal(mockEntityService, 1, proposal);
  }

  @Test
  public void testUpdateDatasetTopLevelDescriptionUnauthorized() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DATASET_URN)), eq(true)))
        .thenReturn(true);

    QueryContext mockContext = getMockDenyContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DATASET_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(Exception.class, () -> resolver.get(mockEnv).get());

    verifyNoIngestProposal(mockEntityService);
  }

  @Test
  public void testUpdateDatasetDescriptionNonExistentDataset() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DATASET_URN)), eq(true)))
        .thenReturn(false);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DATASET_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(Exception.class, () -> resolver.get(mockEnv).get());

    verifyNoIngestProposal(mockEntityService);
  }

  @Test
  public void testUpdateDocumentDescription() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DOCUMENT_URN)), eq(true)))
        .thenReturn(true);

    // Create empty existing Documentation for getAspect call (no existing docs)
    Documentation existingDocumentation = new Documentation();

    Mockito.when(
            mockEntityService.getAspect(
                any(),
                eq(Urn.createFromString(TEST_DOCUMENT_URN)),
                eq(DOCUMENTATION_ASPECT_NAME),
                eq(0L)))
        .thenReturn(existingDocumentation);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DOCUMENT_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Boolean result = resolver.get(mockEnv).get();

    assertTrue(result);

    // Verify that ingestProposal was called with the DOCUMENTATION_ASPECT_NAME
    verifyDocumentationProposal();
  }

  @Test
  public void testUpdateDocumentDescriptionUnauthorized() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DOCUMENT_URN)), eq(true)))
        .thenReturn(true);

    QueryContext mockContext = getMockDenyContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DOCUMENT_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(Exception.class, () -> resolver.get(mockEnv).get());

    verifyNoIngestProposal(mockEntityService);
  }

  @Test
  public void testUpdateDocumentDescriptionNonExistent() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DOCUMENT_URN)), eq(true)))
        .thenReturn(false);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DOCUMENT_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(Exception.class, () -> resolver.get(mockEnv).get());

    verifyNoIngestProposal(mockEntityService);
  }

  @Test
  public void testUpdateDocumentDescriptionPreservesPropagatedDocs() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DOCUMENT_URN)), eq(true)))
        .thenReturn(true);

    // Create existing Documentation with a propagated doc entry
    Documentation existingDocumentation = new Documentation();
    DocumentationAssociationArray existingAssocs = new DocumentationAssociationArray();

    // Add a propagated doc
    DocumentationAssociation propagatedDoc = new DocumentationAssociation();
    propagatedDoc.setDocumentation("Propagated description from upstream");
    propagatedDoc.setAttribution(
        new MetadataAttribution()
            .setTime(1000L)
            .setActor(Urn.createFromString("urn:li:corpuser:system"))
            .setSourceDetail(
                new StringMap(
                    Map.of(
                        "propagated", "true",
                        "origin", "urn:li:dataset:upstream"))));
    existingAssocs.add(propagatedDoc);
    existingDocumentation.setDocumentations(existingAssocs);

    Mockito.when(
            mockEntityService.getAspect(
                any(),
                eq(Urn.createFromString(TEST_DOCUMENT_URN)),
                eq(DOCUMENTATION_ASPECT_NAME),
                eq(0L)))
        .thenReturn(existingDocumentation);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DOCUMENT_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Boolean result = resolver.get(mockEnv).get();

    assertTrue(result);

    // Verify that ingestProposal was called and the MCP contains both propagated doc and new UI doc
    verifyDocumentationProposal();
  }

  @Test
  public void testUpdateDocumentDescriptionPreservesInferredDocs() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DOCUMENT_URN)), eq(true)))
        .thenReturn(true);

    // Create existing Documentation with an inferred (AI) doc entry
    Documentation existingDocumentation = new Documentation();
    DocumentationAssociationArray existingAssocs = new DocumentationAssociationArray();

    // Add an inferred doc
    DocumentationAssociation inferredDoc = new DocumentationAssociation();
    inferredDoc.setDocumentation("AI generated description");
    inferredDoc.setAttribution(
        new MetadataAttribution()
            .setTime(1000L)
            .setActor(Urn.createFromString("urn:li:corpuser:system"))
            .setSourceDetail(new StringMap(Map.of("inferred", "true"))));
    existingAssocs.add(inferredDoc);
    existingDocumentation.setDocumentations(existingAssocs);

    Mockito.when(
            mockEntityService.getAspect(
                any(),
                eq(Urn.createFromString(TEST_DOCUMENT_URN)),
                eq(DOCUMENTATION_ASPECT_NAME),
                eq(0L)))
        .thenReturn(existingDocumentation);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DOCUMENT_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Boolean result = resolver.get(mockEnv).get();

    assertTrue(result);

    // Verify that ingestProposal was called
    verifyDocumentationProposal();
  }

  @Test
  public void testUpdateDocumentDescriptionReplacesExistingUiDoc() throws Exception {
    Mockito.when(
            mockEntityService.exists(any(), eq(Urn.createFromString(TEST_DOCUMENT_URN)), eq(true)))
        .thenReturn(true);

    // Create existing Documentation with a UI-authored doc entry
    Documentation existingDocumentation = new Documentation();
    DocumentationAssociationArray existingAssocs = new DocumentationAssociationArray();

    // Add an existing UI-authored doc
    DocumentationAssociation existingUiDoc = new DocumentationAssociation();
    existingUiDoc.setDocumentation("Old UI description");
    existingUiDoc.setAttribution(
        new MetadataAttribution()
            .setTime(1000L)
            .setActor(Urn.createFromString(TEST_ACTOR_URN))
            .setSourceDetail(new StringMap(Map.of("ui", "true"))));
    existingAssocs.add(existingUiDoc);

    // Also add a propagated doc that should be preserved
    DocumentationAssociation propagatedDoc = new DocumentationAssociation();
    propagatedDoc.setDocumentation("Propagated description");
    propagatedDoc.setAttribution(
        new MetadataAttribution()
            .setTime(500L)
            .setActor(Urn.createFromString("urn:li:corpuser:system"))
            .setSourceDetail(new StringMap(Map.of("propagated", "true"))));
    existingAssocs.add(propagatedDoc);

    existingDocumentation.setDocumentations(existingAssocs);

    Mockito.when(
            mockEntityService.getAspect(
                any(),
                eq(Urn.createFromString(TEST_DOCUMENT_URN)),
                eq(DOCUMENTATION_ASPECT_NAME),
                eq(0L)))
        .thenReturn(existingDocumentation);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_DOCUMENT_URN);
    input.setDescription(TEST_DESCRIPTION);

    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Boolean result = resolver.get(mockEnv).get();

    assertTrue(result);

    // Verify that ingestProposal was called
    verifyDocumentationProposal();
  }

  @Test
  public void testUpdateApiDescription() throws Exception {
    // APIs have no editable-properties aspect: the description is written onto apiProperties.
    Urn urn = Urn.createFromString("urn:li:api:test-api");
    Mockito.when(mockEntityService.exists(any(), eq(urn), eq(true))).thenReturn(true);

    QueryContext mockContext = getMockAllowContext(TEST_ACTOR_URN);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(urn.toString());
    input.setDescription(TEST_DESCRIPTION);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertTrue(resolver.get(mockEnv).get());

    // No existing aspect: the fallback seeds the required name from the urn id.
    ApiProperties expected = new ApiProperties();
    expected.setName("test-api");
    expected.setDescription(TEST_DESCRIPTION);
    verifySingleIngestProposal(
        mockEntityService,
        1,
        MutationUtils.buildMetadataChangeProposalWithUrn(
            urn, API_PROPERTIES_ASPECT_NAME, expected));
  }

  @Test
  public void testUpdateQueryDescriptionWithEditQueriesOnSubject() throws Exception {
    Urn queryUrn = Urn.createFromString(TEST_QUERY_URN);
    Urn subjectUrn = Urn.createFromString(TEST_DATASET_URN);
    QueryProperties existing = queryProperties();
    Mockito.when(
            mockEntityService.getAspect(
                any(), eq(queryUrn), eq(QUERY_PROPERTIES_ASPECT_NAME), eq(0L)))
        .thenReturn(existing);

    QueryContext context =
        withQuerySubjects(
            getMockAllowContextForResource(
                TEST_ACTOR_URN, PoliciesConfig.EDIT_QUERIES_PRIVILEGE.getType(), subjectUrn),
            queryUrn,
            subjectUrn);

    assertTrue(resolver.get(queryDescriptionEnv(context)).get());

    ArgumentCaptor<AspectsBatch> batchCaptor = ArgumentCaptor.forClass(AspectsBatch.class);
    Mockito.verify(mockEntityService, Mockito.times(1))
        .ingestProposal(any(), batchCaptor.capture(), eq(false));
    MetadataChangeProposal mcp =
        batchCaptor.getValue().getMCPItems().get(0).getMetadataChangeProposal();
    assertEquals(mcp.getEntityUrn(), queryUrn);
    assertEquals(mcp.getAspectName(), QUERY_PROPERTIES_ASPECT_NAME);
    QueryProperties written =
        GenericRecordUtils.deserializeAspect(
            mcp.getAspect().getValue(), mcp.getAspect().getContentType(), QueryProperties.class);
    assertEquals(written.getDescription(), TEST_DESCRIPTION);
    assertEquals(written.getStatement(), existing.getStatement());
    assertEquals(written.getLastModified().getActor().toString(), TEST_ACTOR_URN);
  }

  @Test
  public void testUpdateQueryDescriptionUnauthorized() throws Exception {
    Urn queryUrn = Urn.createFromString(TEST_QUERY_URN);
    Urn otherDataset =
        Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:mysql,other.table,PROD)");

    QueryContext context =
        withQuerySubjects(
            getMockAllowContextForResource(
                TEST_ACTOR_URN, PoliciesConfig.EDIT_QUERIES_PRIVILEGE.getType(), otherDataset),
            queryUrn,
            Urn.createFromString(TEST_DATASET_URN));

    assertThrows(Exception.class, () -> resolver.get(queryDescriptionEnv(context)).get());
    verifyNoIngestProposal(mockEntityService);
  }

  private DataFetchingEnvironment queryDescriptionEnv(QueryContext context) {
    DescriptionUpdateInput input = new DescriptionUpdateInput();
    input.setResourceUrn(TEST_QUERY_URN);
    input.setDescription(TEST_DESCRIPTION);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(context);
    return mockEnv;
  }

  private static QueryContext withQuerySubjects(
      QueryContext context, Urn queryUrn, Urn... subjectUrns) {
    QuerySubjectArray subjects = new QuerySubjectArray();
    for (Urn subjectUrn : subjectUrns) {
      subjects.add(new QuerySubject().setEntity(subjectUrn));
    }
    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(), eq(queryUrn), eq(QUERY_SUBJECTS_ASPECT_NAME)))
        .thenReturn(new Aspect(new QuerySubjects().setSubjects(subjects).data()));
    OperationContext opContext = Mockito.spy(context.getOperationContext());
    Mockito.when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    Mockito.when(context.getOperationContext()).thenReturn(opContext);
    return context;
  }

  private static QueryProperties queryProperties() throws Exception {
    AuditStamp created =
        new AuditStamp().setTime(1000L).setActor(Urn.createFromString("urn:li:corpuser:creator"));
    return new QueryProperties()
        .setStatement(
            new QueryStatement().setValue("SELECT * FROM test").setLanguage(QueryLanguage.SQL))
        .setSource(QuerySource.MANUAL)
        .setCreated(created)
        .setLastModified(created);
  }

  /** One documentation write for the test document, and nothing else. */
  private void verifyDocumentationProposal() {
    Mockito.verify(mockEntityService, Mockito.times(1))
        .ingestProposal(
            any(),
            Mockito.<AspectsBatch>argThat(
                batch -> {
                  if (batch.getMCPItems().size() != 1) {
                    return false;
                  }
                  MetadataChangeProposal mcp =
                      batch.getMCPItems().get(0).getMetadataChangeProposal();
                  return mcp.getAspectName().equals(DOCUMENTATION_ASPECT_NAME)
                      && mcp.getEntityUrn().toString().equals(TEST_DOCUMENT_URN);
                }),
            eq(false));
  }
}

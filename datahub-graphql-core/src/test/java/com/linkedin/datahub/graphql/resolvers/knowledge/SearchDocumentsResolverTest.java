package com.linkedin.datahub.graphql.resolvers.knowledge;

import static com.linkedin.datahub.graphql.TestUtils.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.google.common.collect.ImmutableList;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.DocumentSourceType;
import com.linkedin.datahub.graphql.generated.DocumentState;
import com.linkedin.datahub.graphql.generated.OkfBundleFilterInput;
import com.linkedin.datahub.graphql.generated.SearchDocumentsInput;
import com.linkedin.datahub.graphql.generated.SearchDocumentsResult;
import com.linkedin.datahub.graphql.generated.SearchFlags;
import com.linkedin.datahub.graphql.generated.SearchSortInput;
import com.linkedin.datahub.graphql.generated.SortCriterion;
import com.linkedin.datahub.graphql.generated.SortOrder;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.knowledge.DocumentInfo;
import com.linkedin.knowledge.DocumentStatus;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.QueryEmbeddingException;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFailClosedException;
import com.linkedin.metadata.service.DocumentService;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SearchDocumentsResolverTest {

  private static final String TEST_DOCUMENT_URN = "urn:li:document:test-document";
  private static final String TEST_USER_URN = "urn:li:corpuser:test";
  private static final String TEST_GROUP_URN = "urn:li:corpGroup:testGroup";
  private static final String OTHER_USER_URN = "urn:li:corpuser:other";

  private static final String TEST_VIEW_URN = "urn:li:dataHubView:testView";
  private static final String TEST_DOMAIN_URN = "urn:li:domain:marketing";

  private DocumentService mockService;
  private EntityClient mockEntityClient;
  private ViewService mockViewService;
  private SearchDocumentsResolver resolver;
  private DataFetchingEnvironment mockEnv;
  private SearchDocumentsInput input;

  @BeforeMethod
  public void setupTest() throws Exception {
    mockService = mock(DocumentService.class);
    mockEntityClient = mock(EntityClient.class);
    mockViewService = mock(ViewService.class);
    mockEnv = mock(DataFetchingEnvironment.class);

    // Setup default input
    input = new SearchDocumentsInput();
    input.setQuery("test query");
    input.setStart(0);
    input.setCount(10);

    // Setup mock search result
    SearchResult searchResult = new SearchResult();
    searchResult.setFrom(0);
    searchResult.setPageSize(10);
    searchResult.setNumEntities(1);
    searchResult.setEntities(
        new SearchEntityArray(
            ImmutableList.of(new SearchEntity().setEntity(UrnUtils.getUrn(TEST_DOCUMENT_URN)))));
    searchResult.setMetadata(new SearchResultMetadata());

    when(mockService.searchDocuments(
            any(OperationContext.class),
            any(String.class),
            any(),
            any(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class)))
        .thenReturn(searchResult);

    // Mock EntityClient.batchGetV2 to return a hydrated PUBLISHED entity by default
    Map<com.linkedin.common.urn.Urn, EntityResponse> entityResponseMap = new HashMap<>();
    EntityResponse entityResponse =
        createPublishedDocumentResponse(TEST_DOCUMENT_URN, TEST_USER_URN);
    entityResponseMap.put(UrnUtils.getUrn(TEST_DOCUMENT_URN), entityResponse);

    when(mockEntityClient.batchGetV2(any(OperationContext.class), any(String.class), any(), any()))
        .thenReturn(entityResponseMap);

    // Session group membership is stubbed via TestUtils.withSessionGroupMembership when needed
    resolver = new SearchDocumentsResolver(mockService, mockEntityClient, mockViewService);
  }

  /** Builds a minimal View whose filter scopes to a single domain. */
  private DataHubViewInfo createViewWithDomainFilter(String domainUrn) {
    Filter viewFilter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                CriterionUtils.buildCriterion(
                                    "domains", Condition.EQUAL, domainUrn)))));
    DataHubViewDefinition definition =
        new DataHubViewDefinition()
            .setEntityTypes(new com.linkedin.data.template.StringArray())
            .setFilter(viewFilter);
    return new DataHubViewInfo()
        .setName("Test View")
        .setType(DataHubViewType.GLOBAL)
        .setDefinition(definition)
        .setCreated(
            new com.linkedin.common.AuditStamp()
                .setTime(0L)
                .setActor(UrnUtils.getUrn(TEST_USER_URN)))
        .setLastModified(
            new com.linkedin.common.AuditStamp()
                .setTime(0L)
                .setActor(UrnUtils.getUrn(TEST_USER_URN)));
  }

  private EntityResponse createPublishedDocumentResponse(String documentUrn, String ownerUrn) {
    EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(UrnUtils.getUrn(documentUrn));
    entityResponse.setEntityName("document");

    EnvelopedAspectMap aspects = new EnvelopedAspectMap();

    // Add DocumentInfo with PUBLISHED state
    DocumentInfo docInfo = new DocumentInfo();
    DocumentStatus status = new DocumentStatus();
    status.setState(com.linkedin.knowledge.DocumentState.PUBLISHED);
    docInfo.setStatus(status);
    // Add required contents field
    com.linkedin.knowledge.DocumentContents contents =
        new com.linkedin.knowledge.DocumentContents();
    contents.setText("Test content");
    docInfo.setContents(contents);
    // Add required created and lastModified fields
    com.linkedin.common.AuditStamp created = new com.linkedin.common.AuditStamp();
    created.setTime(System.currentTimeMillis());
    created.setActor(UrnUtils.getUrn(ownerUrn));
    docInfo.setCreated(created);
    com.linkedin.common.AuditStamp lastModified = new com.linkedin.common.AuditStamp();
    lastModified.setTime(System.currentTimeMillis());
    lastModified.setActor(UrnUtils.getUrn(ownerUrn));
    docInfo.setLastModified(lastModified);
    aspects.put(
        Constants.DOCUMENT_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(docInfo.data())));

    // Add Ownership
    Ownership ownership = new Ownership();
    Owner owner = new Owner();
    owner.setOwner(UrnUtils.getUrn(ownerUrn));
    owner.setType(com.linkedin.common.OwnershipType.TECHNICAL_OWNER);
    ownership.setOwners(new OwnerArray(owner));
    aspects.put(
        Constants.OWNERSHIP_ASPECT_NAME,
        new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(ownership.data())));

    entityResponse.setAspects(aspects);
    return entityResponse;
  }

  private EntityResponse createUnpublishedDocumentResponse(String documentUrn, String ownerUrn) {
    EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(UrnUtils.getUrn(documentUrn));
    entityResponse.setEntityName("document");

    EnvelopedAspectMap aspects = new EnvelopedAspectMap();

    // Add DocumentInfo with UNPUBLISHED state
    DocumentInfo docInfo = new DocumentInfo();
    DocumentStatus status = new DocumentStatus();
    status.setState(com.linkedin.knowledge.DocumentState.UNPUBLISHED);
    docInfo.setStatus(status);
    // Add required contents field
    com.linkedin.knowledge.DocumentContents contents =
        new com.linkedin.knowledge.DocumentContents();
    contents.setText("Test content");
    docInfo.setContents(contents);
    // Add required created and lastModified fields
    com.linkedin.common.AuditStamp created = new com.linkedin.common.AuditStamp();
    created.setTime(System.currentTimeMillis());
    created.setActor(UrnUtils.getUrn(ownerUrn));
    docInfo.setCreated(created);
    com.linkedin.common.AuditStamp lastModified = new com.linkedin.common.AuditStamp();
    lastModified.setTime(System.currentTimeMillis());
    lastModified.setActor(UrnUtils.getUrn(ownerUrn));
    docInfo.setLastModified(lastModified);
    aspects.put(
        Constants.DOCUMENT_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(docInfo.data())));

    // Add Ownership
    Ownership ownership = new Ownership();
    Owner owner = new Owner();
    owner.setOwner(UrnUtils.getUrn(ownerUrn));
    owner.setType(com.linkedin.common.OwnershipType.TECHNICAL_OWNER);
    ownership.setOwners(new OwnerArray(owner));
    aspects.put(
        Constants.OWNERSHIP_ASPECT_NAME,
        new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(ownership.data())));

    entityResponse.setAspects(aspects);
    return entityResponse;
  }

  @Test
  public void testSearchDocumentsSuccess() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);
    assertEquals(result.getStart(), 0);
    assertEquals(result.getCount(), 10);
    assertEquals(result.getTotal(), 1);
    assertEquals(result.getDocuments().size(), 1);

    // Verify service was called
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            any(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());
  }

  @Test
  public void testSearchDocumentsWithFilters() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setTypes(ImmutableList.of("tutorial", "guide"));
    input.setParentDocuments(ImmutableList.of("urn:li:document:parent"));

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            filterCaptor.capture(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());

    final List<Criterion> criteria =
        filterCaptor.getValue().getOr().stream()
            .filter(conj -> conj.getAnd() != null)
            .flatMap(conj -> conj.getAnd().stream())
            .collect(Collectors.toList());
    assertTrue(
        criteria.stream().noneMatch(c -> "subTypes".equals(c.getField())),
        "must filter on the ES field typeNames, not the aspect name subTypes");
    assertTrue(
        criteria.stream()
            .anyMatch(
                c ->
                    "typeNames".equals(c.getField())
                        && c.getValues().containsAll(ImmutableList.of("tutorial", "guide"))),
        "typeNames filter should carry the requested subtypes");
  }

  @Test
  public void testSearchDocumentsWithRootOnly() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setRootOnly(true);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);

    // Verify service was called with rootOnly filter
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            any(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());
  }

  @Test
  public void testSearchDocumentsWithParentDocumentsAndRootOnly() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    // When both are set, parentDocuments takes precedence
    input.setParentDocuments(ImmutableList.of("urn:li:document:parent"));
    input.setRootOnly(true);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);

    // Verify service was called (parentDocuments filter should be used, not rootOnly)
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            any(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());
  }

  @Test
  public void testSearchDocumentsEmptyQuery() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setQuery(null); // Empty query should default to "*"

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);

    // Verify service was called with "*" query
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class), eq("*"), any(), any(), eq(0), eq(10), isNull(), isNull());
  }

  // Note: Search operations don't require special authorization like other entity searches
  // Authorization is applied at the entity level when viewing individual documents

  @Test
  public void testSearchDocumentsServiceThrowsException() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    when(mockService.searchDocuments(
            any(OperationContext.class),
            any(),
            any(),
            any(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class)))
        .thenThrow(new RuntimeException("Service error"));

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());
  }

  @Test
  public void testSearchDocumentsDefaultsToPublishedState() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);

    // Verify service was called (the filter will contain state=PUBLISHED by default)
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            any(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());
  }

  @Test
  public void testSearchDocumentsWithSourceType() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setSourceType(DocumentSourceType.NATIVE);

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            filterCaptor.capture(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());

    Filter filter = filterCaptor.getValue();
    assertNotNull(filter, "Filter should not be null");
    assertNotNull(filter.getOr(), "Filter OR clause should not be null");

    boolean hasSourceType =
        filter.getOr().stream()
            .flatMap(cc -> cc.getAnd().stream())
            .anyMatch(
                c ->
                    "sourceType".equals(c.getField())
                        && c.getValues() != null
                        && c.getValues().contains("NATIVE")
                        && c.getCondition() == Condition.EQUAL);

    assertTrue(hasSourceType, "Filter should contain sourceType=NATIVE");
  }

  @Test
  public void testSearchDocumentsWithHasDomainFalse() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setHasDomain(false);

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            filterCaptor.capture(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());

    Filter filter = filterCaptor.getValue();
    assertNotNull(filter, "Filter should not be null");

    boolean hasUnassignedDomain =
        filter.getOr().stream()
            .flatMap(cc -> cc.getAnd().stream())
            .anyMatch(
                c ->
                    "domains".equals(c.getField())
                        && c.getCondition() == Condition.EXISTS
                        && Boolean.TRUE.equals(c.isNegated()));

    assertTrue(hasUnassignedDomain, "Filter should contain domains EXISTS negated (unassigned)");
  }

  @Test
  public void testSearchDocumentsWithRelatedAssets() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setRelatedAssets(ImmutableList.of("urn:li:dataset:test"));

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            filterCaptor.capture(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());

    Filter filter = filterCaptor.getValue();
    assertNotNull(filter, "Filter should not be null");

    boolean hasRelatedAssets =
        filter.getOr().stream()
            .flatMap(cc -> cc.getAnd().stream())
            .anyMatch(
                c ->
                    "relatedAssets".equals(c.getField())
                        && c.getValues() != null
                        && c.getValues().contains("urn:li:dataset:test")
                        && c.getCondition() == Condition.EQUAL);

    assertTrue(hasRelatedAssets, "Filter should contain relatedAssets=urn:li:dataset:test");
  }

  @Test
  public void testSearchDocumentsDefaultSourceType() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setSourceType(null);

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            filterCaptor.capture(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());

    Filter filter = filterCaptor.getValue();
    if (filter != null) {
      boolean hasSourceType =
          filter.getOr().stream()
              .flatMap(cc -> cc.getAnd().stream())
              .anyMatch(c -> "sourceType".equals(c.getField()));

      assertFalse(hasSourceType, "Filter should NOT contain sourceType when not provided");
    }
  }

  @Test
  public void testPublishedDocumentShownToAllUsers() throws Exception {
    QueryContext mockContext = getMockAllowContext(TEST_USER_URN);
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    // Document is PUBLISHED and owned by TEST_USER
    Map<Urn, EntityResponse> entityResponseMap = new HashMap<>();
    entityResponseMap.put(
        UrnUtils.getUrn(TEST_DOCUMENT_URN),
        createPublishedDocumentResponse(TEST_DOCUMENT_URN, TEST_USER_URN));
    when(mockEntityClient.batchGetV2(any(OperationContext.class), any(String.class), any(), any()))
        .thenReturn(entityResponseMap);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);
    assertEquals(result.getDocuments().size(), 1, "PUBLISHED document should be shown to user");
  }

  @Test
  public void testUnpublishedDocumentShownToOwner() throws Exception {
    QueryContext mockContext = getMockAllowContext(TEST_USER_URN);
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    // Document is UNPUBLISHED and owned by TEST_USER (current user)
    Map<Urn, EntityResponse> entityResponseMap = new HashMap<>();
    entityResponseMap.put(
        UrnUtils.getUrn(TEST_DOCUMENT_URN),
        createUnpublishedDocumentResponse(TEST_DOCUMENT_URN, TEST_USER_URN));
    when(mockEntityClient.batchGetV2(any(OperationContext.class), any(String.class), any(), any()))
        .thenReturn(entityResponseMap);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);
    assertEquals(result.getDocuments().size(), 1, "UNPUBLISHED document should be shown to owner");
  }

  @Test
  public void testUnpublishedDocumentHiddenFromNonOwner() throws Exception {
    QueryContext mockContext = getMockAllowContext(OTHER_USER_URN);
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    // With filter-based ownership, the search service itself filters out unpublished docs
    // not owned by the user, so we mock an empty search result
    SearchResult emptySearchResult = new SearchResult();
    emptySearchResult.setFrom(0);
    emptySearchResult.setPageSize(10);
    emptySearchResult.setNumEntities(0);
    emptySearchResult.setEntities(new SearchEntityArray());
    emptySearchResult.setMetadata(new SearchResultMetadata());

    when(mockService.searchDocuments(
            any(OperationContext.class),
            any(String.class),
            any(),
            any(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class)))
        .thenReturn(emptySearchResult);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);
    assertEquals(
        result.getDocuments().size(),
        0,
        "UNPUBLISHED document should be hidden from non-owner via search filtering");
  }

  @Test
  public void testUnpublishedDocumentShownToGroupMember() throws Exception {
    QueryContext mockContext =
        getMockAllowContext(OTHER_USER_URN, ImmutableList.of(UrnUtils.getUrn(TEST_GROUP_URN)));
    // The resolver derives a context that carries the anchor filter, which needs an active actor
    when(mockContext.getOperationContext().getSessionActorContext().isActive(any(), any()))
        .thenReturn(true);
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    Map<Urn, EntityResponse> entityResponseMap = new HashMap<>();
    EntityResponse entityResponse =
        createUnpublishedDocumentResponse(TEST_DOCUMENT_URN, TEST_GROUP_URN);
    entityResponseMap.put(UrnUtils.getUrn(TEST_DOCUMENT_URN), entityResponse);
    when(mockEntityClient.batchGetV2(any(OperationContext.class), any(String.class), any(), any()))
        .thenReturn(entityResponseMap);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);
    assertEquals(
        result.getDocuments().size(), 1, "UNPUBLISHED document should be shown to group member");
  }

  @Test
  public void testPublishedDocumentShownEvenIfNotOwner() throws Exception {
    QueryContext mockContext = getMockAllowContext(OTHER_USER_URN);
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    // Document is PUBLISHED and owned by TEST_USER (not the current user)
    Map<Urn, EntityResponse> entityResponseMap = new HashMap<>();
    entityResponseMap.put(
        UrnUtils.getUrn(TEST_DOCUMENT_URN),
        createPublishedDocumentResponse(TEST_DOCUMENT_URN, TEST_USER_URN));
    when(mockEntityClient.batchGetV2(any(OperationContext.class), any(String.class), any(), any()))
        .thenReturn(entityResponseMap);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertNotNull(result);
    assertEquals(
        result.getDocuments().size(),
        1,
        "PUBLISHED document should be shown to all users regardless of ownership");
  }

  @Test
  public void testSearchDocumentsAppliesViewFilter() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setViewUrn(TEST_VIEW_URN);
    when(mockViewService.getViewInfo(
            any(OperationContext.class), eq(UrnUtils.getUrn(TEST_VIEW_URN))))
        .thenReturn(createViewWithDomainFilter(TEST_DOMAIN_URN));

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            filterCaptor.capture(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            isNull());

    // The View's domain filter must be conjoined onto every OR clause of the base
    // (published/unpublished) filter, so every disjunct should carry the domain criterion.
    Filter filter = filterCaptor.getValue();
    assertNotNull(filter.getOr(), "Filter OR clause should not be null");
    boolean everyClauseHasDomain =
        filter.getOr().stream()
            .allMatch(
                cc ->
                    cc.getAnd().stream()
                        .anyMatch(
                            c ->
                                "domains".equals(c.getField())
                                    && c.getValues() != null
                                    && c.getValues().contains(TEST_DOMAIN_URN)));
    assertTrue(everyClauseHasDomain, "View domain filter should be applied to all filter clauses");
  }

  /**
   * A similarity anchor the query names must be a document these results could show, so the
   * resolver records the visibility rule on its own: without the caller's criteria, states, or
   * view, and with the ownership clauses unless the viewer can manage documents.
   */
  @Test
  public void testHoldsASimilarityAnchorToTheVisibilityRule() throws Exception {
    input.setTypes(ImmutableList.of("tutorial"));
    input.setStates(ImmutableList.of(DocumentState.UNPUBLISHED));
    input.setViewUrn(TEST_VIEW_URN);
    when(mockViewService.getViewInfo(
            any(OperationContext.class), eq(UrnUtils.getUrn(TEST_VIEW_URN))))
        .thenReturn(createViewWithDomainFilter(TEST_DOMAIN_URN));
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);
    QueryContext manager = getMockAllowContext(TEST_USER_URN);
    QueryContext viewer = getMockDenyContext(TEST_USER_URN);

    for (QueryContext context : List.of(manager, viewer)) {
      when(mockEnv.getContext()).thenReturn(context);
      resolver.get(mockEnv).get();
    }

    ArgumentCaptor<OperationContext> searching = ArgumentCaptor.forClass(OperationContext.class);
    verify(mockService, times(2))
        .searchDocuments(
            searching.capture(),
            any(String.class),
            any(),
            any(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class));
    assertEquals(
        searching.getAllValues().stream()
            .map(context -> context.getSearchContext().getAnchorFilter())
            .collect(Collectors.toList()),
        List.of(
            DocumentSearchFilterUtils.buildCombinedFilter(
                List.of(), List.of(TEST_USER_URN), true, true),
            DocumentSearchFilterUtils.buildCombinedFilter(
                List.of(), List.of(TEST_USER_URN), true, false)));
  }

  @Test
  public void testSearchDocumentsWithoutViewUrnDoesNotResolveView() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    resolver.get(mockEnv).get();

    verify(mockViewService, never()).getViewInfo(any(OperationContext.class), any());
  }

  @Test
  public void testSearchDocumentsPassesFacetsAndSearchFlags() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);

    input.setFacets(ImmutableList.of("domains"));
    SearchFlags searchFlags = new SearchFlags();
    searchFlags.setMaxAggValues(100);
    input.setSearchFlags(searchFlags);

    resolver.get(mockEnv).get();

    ArgumentCaptor<List> facetsCaptor = ArgumentCaptor.forClass(List.class);
    verify(mockService, times(1))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            any(),
            any(),
            eq(0),
            eq(10),
            facetsCaptor.capture(),
            any());

    assertEquals(facetsCaptor.getValue(), ImmutableList.of("domains"));
  }

  @Test
  public void testANamedTemplateThatCannotEmbedTheQueryFailsWithItsReason() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);
    SearchFlags flags = new SearchFlags();
    flags.setSearchTemplate("urn:li:searchTemplate:semantic");
    input.setSearchFlags(flags);
    when(mockService.searchDocuments(
            any(OperationContext.class),
            any(String.class),
            any(),
            any(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class)))
        .thenThrow(embeddingFailure(QueryEmbeddingException.TIMEOUT));

    CompletionException failure =
        expectThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // As on searchAcrossEntities: a timeout is an exceeded deadline, naming the reason
    assertTrue(failure.getCause() instanceof DataHubGraphQLException, failure.toString());
    DataHubGraphQLException typed = (DataHubGraphQLException) failure.getCause();
    assertEquals(typed.errorCode(), DataHubGraphQLErrorCode.DEADLINE_EXCEEDED);
    assertTrue(typed.getMessage().contains(QueryEmbeddingException.TIMEOUT));
  }

  @Test
  public void testTheKeywordFallbackSearchesAgainWithoutTheNamedTemplate() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);
    SearchFlags flags = new SearchFlags();
    flags.setSearchTemplate("urn:li:searchTemplate:semantic");
    flags.setKeywordFallbackOnEmbeddingFailure(true);
    flags.setMinSimilarity(0.7f);
    input.setSearchFlags(flags);
    SearchResult keyword = new SearchResult();
    keyword.setFrom(0);
    keyword.setPageSize(10);
    keyword.setNumEntities(1);
    keyword.setEntities(
        new SearchEntityArray(
            ImmutableList.of(new SearchEntity().setEntity(UrnUtils.getUrn(TEST_DOCUMENT_URN)))));
    keyword.setMetadata(new SearchResultMetadata());
    when(mockService.searchDocuments(
            any(OperationContext.class),
            any(String.class),
            any(),
            any(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class)))
        .thenThrow(embeddingFailure(QueryEmbeddingException.REJECTED))
        .thenReturn(keyword);

    SearchDocumentsResult result = resolver.get(mockEnv).get();

    assertEquals(result.getTotal(), 1);
    assertEquals(result.getDocuments().size(), 1);
    ArgumentCaptor<com.linkedin.metadata.query.SearchFlags> applied =
        ArgumentCaptor.forClass(com.linkedin.metadata.query.SearchFlags.class);
    verify(mockService, times(2))
        .searchDocuments(
            any(OperationContext.class),
            eq("test query"),
            any(),
            any(),
            eq(0),
            eq(10),
            isNull(),
            applied.capture());
    // The same search without the named template, with the caller's other flags
    assertTrue(applied.getAllValues().get(0).hasSearchTemplate());
    assertFalse(applied.getAllValues().get(1).hasSearchTemplate());
    assertEquals(applied.getAllValues().get(1).getMinSimilarity(), Float.valueOf(0.7f));
  }

  /** How a vector rung that could not embed the query fails the search below the resolver. */
  private static RuntimeException embeddingFailure(String reason) {
    return new SearchTemplateFailClosedException(
        "Search template urn:li:searchTemplate:semantic failed to retrieve by vector",
        new QueryEmbeddingException(reason, null));
  }

  @Test
  public void testSearchDocumentsSortMapsAuditTimesOnlyForSearchV3() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);
    SortCriterion sortCriterion = new SortCriterion();
    sortCriterion.setField("lastModifiedAt");
    sortCriterion.setSortOrder(SortOrder.DESCENDING);
    SearchSortInput sortInput = new SearchSortInput();
    sortInput.setSortCriteria(List.of(sortCriterion));
    input.setSortInput(sortInput);

    resolver.get(mockEnv).get();
    assertEquals(capturedSortField(), "lastModifiedAt");

    EntityIndexConfiguration searchV3 =
        EntityIndexConfiguration.builder()
            .v2(EntityIndexVersionConfiguration.builder().enabled(false).build())
            .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
            .build();
    resolver =
        new SearchDocumentsResolver(mockService, mockEntityClient, mockViewService, searchV3);
    clearInvocations(mockService);

    resolver.get(mockEnv).get();
    assertEquals(capturedSortField(), MappingConstants.SYSTEM_MODIFIED_TIME_FIELD);

    sortCriterion.setField("createdAt");
    clearInvocations(mockService);
    resolver.get(mockEnv).get();
    assertEquals(capturedSortField(), MappingConstants.SYSTEM_CREATED_TIME_FIELD);
  }

  @Test
  public void testOkfTypeAndStatusFiltersIgnoreCaseOnEveryClause() throws Exception {
    input.setOkfTypes(ImmutableList.of("Guide"));
    input.setOkfStatuses(ImmutableList.of("deprecated", "draft"));

    Filter filter = searchAndCaptureFilter();

    for (ConjunctiveCriterion clause : filter.getOr()) {
      Criterion type = criterion(clause, SearchDocumentsResolver.OKF_TYPE_FIELD).orElseThrow();
      assertEquals(type.getCondition(), Condition.IEQUAL);
      assertEquals(type.getValues(), ImmutableList.of("Guide"));
      Criterion status = criterion(clause, SearchDocumentsResolver.OKF_STATUS_FIELD).orElseThrow();
      assertEquals(status.getCondition(), Condition.IEQUAL);
      assertEquals(status.getValues(), ImmutableList.of("deprecated", "draft"));
    }
  }

  /** OKF: a concept without a status is stable, so "stable" also matches an absent status. */
  @Test
  public void testOkfStableStatusAlsoMatchesAnAbsentStatusOnOkfDocuments() throws Exception {
    final int visibilityClauses = searchAndCaptureFilter().getOr().size();
    clearInvocations(mockService);
    input.setOkfStatuses(ImmutableList.of("Stable"));

    Filter filter = searchAndCaptureFilter();

    assertEquals(filter.getOr().size(), visibilityClauses * 2);
    int absentStatusClauses = 0;
    for (ConjunctiveCriterion clause : filter.getOr()) {
      Criterion status = criterion(clause, SearchDocumentsResolver.OKF_STATUS_FIELD).orElseThrow();
      if (status.getCondition() == Condition.IS_NULL) {
        absentStatusClauses++;
        assertEquals(
            criterion(clause, SearchDocumentsResolver.OKF_BUNDLE_LOCATION_FIELD)
                .orElseThrow()
                .getCondition(),
            Condition.EXISTS,
            "only OKF documents count as stable without a status");
      } else {
        assertEquals(status.getCondition(), Condition.IEQUAL);
        assertEquals(status.getValues(), ImmutableList.of("Stable"));
      }
    }
    assertEquals(absentStatusClauses, visibilityClauses);
  }

  @Test
  public void testOkfStaleRangeFilters() throws Exception {
    input.setOkfStaleBefore(2000L);
    input.setOkfStaleOnOrAfter(1000L);

    Filter filter = searchAndCaptureFilter();

    for (ConjunctiveCriterion clause : filter.getOr()) {
      List<Criterion> stale =
          clause.getAnd().stream()
              .filter(c -> SearchDocumentsResolver.OKF_STALE_AFTER_FIELD.equals(c.getField()))
              .collect(Collectors.toList());
      assertEquals(stale.size(), 2);
      assertTrue(
          stale.stream()
              .anyMatch(
                  c ->
                      c.getCondition() == Condition.LESS_THAN
                          && c.getValues().equals(ImmutableList.of("2000"))));
      assertTrue(
          stale.stream()
              .anyMatch(
                  c ->
                      c.getCondition() == Condition.GREATER_THAN_OR_EQUAL_TO
                          && c.getValues().equals(ImmutableList.of("1000"))));
    }
  }

  /**
   * Bundles and ids each match any of several field combinations, so each multiplies the visibility
   * clauses: every combination is ANDed with every visibility clause.
   */
  @Test
  public void testOkfBundleAndIdFiltersMatchAnyAlternative() throws Exception {
    final Filter unfiltered = searchAndCaptureFilter();
    final int visibilityClauses = unfiltered.getOr().size();
    clearInvocations(mockService);

    OkfBundleFilterInput wholeLocation = new OkfBundleFilterInput();
    wholeLocation.setLocation("https://github.com/example-org/analytics");
    OkfBundleFilterInput subBundle = new OkfBundleFilterInput();
    subBundle.setLocation("https://github.com/example-org/handbook");
    subBundle.setRootPath("docs");
    input.setOkfBundles(ImmutableList.of(wholeLocation, subBundle));
    input.setOkfIds(ImmutableList.of("guides/revenue"));

    Filter filter = searchAndCaptureFilter();

    // 2 bundles x 2 id fields
    assertEquals(filter.getOr().size(), visibilityClauses * 4);
    for (ConjunctiveCriterion clause : filter.getOr()) {
      Criterion location =
          criterion(clause, SearchDocumentsResolver.OKF_BUNDLE_LOCATION_FIELD).orElseThrow();
      assertEquals(location.getCondition(), Condition.EQUAL);
      Optional<Criterion> rootPath =
          criterion(clause, SearchDocumentsResolver.OKF_BUNDLE_ROOT_PATH_FIELD);
      if (location.getValues().contains("https://github.com/example-org/handbook")) {
        assertEquals(rootPath.orElseThrow().getValues(), ImmutableList.of("docs"));
      } else {
        assertTrue(rootPath.isEmpty(), "a bundle without a root path matches any root path");
      }
      Optional<Criterion> conceptId =
          criterion(clause, SearchDocumentsResolver.OKF_CONCEPT_ID_FIELD);
      Optional<Criterion> declaredId =
          criterion(clause, SearchDocumentsResolver.OKF_DECLARED_ID_FIELD);
      assertTrue(conceptId.isPresent() ^ declaredId.isPresent());
      assertEquals(
          conceptId.or(() -> declaredId).orElseThrow().getValues(),
          ImmutableList.of("guides/revenue"));
    }
    assertTrue(
        filter.getOr().stream()
            .anyMatch(
                c -> criterion(c, SearchDocumentsResolver.OKF_DECLARED_ID_FIELD).isPresent()));
  }

  /** Whole locations share one alternative, so many bundles do not multiply the clauses. */
  @Test
  public void testOkfBundlesWithoutRootPathShareOneAlternative() throws Exception {
    final int visibilityClauses = searchAndCaptureFilter().getOr().size();
    clearInvocations(mockService);
    OkfBundleFilterInput analytics = new OkfBundleFilterInput();
    analytics.setLocation("https://github.com/example-org/analytics");
    OkfBundleFilterInput handbook = new OkfBundleFilterInput();
    handbook.setLocation("https://github.com/example-org/handbook");
    input.setOkfBundles(ImmutableList.of(analytics, handbook));

    Filter filter = searchAndCaptureFilter();

    assertEquals(filter.getOr().size(), visibilityClauses);
    for (ConjunctiveCriterion clause : filter.getOr()) {
      assertEquals(
          criterion(clause, SearchDocumentsResolver.OKF_BUNDLE_LOCATION_FIELD)
              .orElseThrow()
              .getValues(),
          ImmutableList.of(
              "https://github.com/example-org/analytics",
              "https://github.com/example-org/handbook"));
    }
  }

  @Test
  public void testNoOkfFiltersLeaveTheFilterUnchanged() throws Exception {
    Filter filter = searchAndCaptureFilter();

    assertTrue(
        filter.getOr().stream()
            .flatMap(c -> c.getAnd().stream())
            .noneMatch(c -> c.getField().startsWith("okf")));
  }

  private Filter searchAndCaptureFilter() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(mockEnv.getContext()).thenReturn(mockContext);
    when(mockEnv.getArgument(eq("input"))).thenReturn(input);
    resolver.get(mockEnv).get();
    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockService)
        .searchDocuments(
            any(OperationContext.class),
            any(String.class),
            filterCaptor.capture(),
            any(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class));
    return filterCaptor.getValue();
  }

  private static Optional<Criterion> criterion(ConjunctiveCriterion clause, String field) {
    return clause.getAnd().stream().filter(c -> field.equals(c.getField())).findFirst();
  }

  private String capturedSortField() throws Exception {
    ArgumentCaptor<com.linkedin.metadata.query.filter.SortCriterion> sort =
        ArgumentCaptor.forClass(com.linkedin.metadata.query.filter.SortCriterion.class);
    verify(mockService)
        .searchDocuments(
            any(OperationContext.class),
            any(String.class),
            any(),
            sort.capture(),
            any(Integer.class),
            any(Integer.class),
            nullable(List.class),
            nullable(com.linkedin.metadata.query.SearchFlags.class));
    return sort.getValue().getField();
  }
}

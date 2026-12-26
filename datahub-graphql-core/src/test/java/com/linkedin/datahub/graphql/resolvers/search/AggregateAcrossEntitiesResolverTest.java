package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static com.linkedin.metadata.config.search.EntityTypeListConfig.DEFAULT_SEARCH_ENTITY_TYPES;
import static com.linkedin.metadata.config.search.EntityTypeListConfig.parseCsv;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.testng.Assert.*;

import com.google.common.collect.ImmutableList;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.AggregateAcrossEntitiesInput;
import com.linkedin.datahub.graphql.generated.AndFilterInput;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.FilterOperator;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.AggregationMetadataArray;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.service.FormService;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

public class AggregateAcrossEntitiesResolverTest {

  private static final Urn TEST_VIEW_URN = UrnUtils.getUrn("urn:li:dataHubView:test");
  private static final Urn TEST_USER_URN = UrnUtils.getUrn("urn:li:corpuser:test");

  @Test
  public static void testApplyViewNullBaseFilter() throws Exception {
    Filter viewFilter = createFilter("field", "test");
    DataHubViewInfo info = getViewInfo(viewFilter);

    ViewService mockService = initMockViewService(TEST_VIEW_URN, info);
    FormService mockFormService = Mockito.mock(FormService.class);

    List<String> facets = ImmutableList.of("platform", "domains");

    EntityClient mockClient =
        initMockEntityClient(
            ImmutableList.of(Constants.DATASET_ENTITY_NAME),
            "",
            viewFilter,
            0,
            0,
            facets,
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);

    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            ImmutableList.of(EntityType.DATASET), "", facets, null, TEST_VIEW_URN.toString(), null);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    verifyMockEntityClient(
        mockClient,
        ImmutableList.of(
            Constants.DATASET_ENTITY_NAME), // Verify that merged entity types were used.
        "",
        viewFilter, // Verify that view filter was used.
        0,
        0,
        facets // Verify called with facets we provide
        );

    verifyMockViewService(mockService, TEST_VIEW_URN);
  }

  @Test
  public static void testApplyViewBaseFilter() throws Exception {
    Filter viewFilter = createFilter("field", "test");
    DataHubViewInfo info = getViewInfo(viewFilter);

    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = initMockViewService(TEST_VIEW_URN, info);

    Filter baseFilter = createFilter("baseField", "baseTest");

    EntityClient mockClient =
        initMockEntityClient(
            ImmutableList.of(Constants.DATASET_ENTITY_NAME),
            "",
            FilterUtils.combineFilters(baseFilter, viewFilter),
            0,
            0,
            null,
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);

    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            ImmutableList.of(EntityType.DATASET),
            "",
            null,
            ImmutableList.of(
                new AndFilterInput(
                    ImmutableList.of(
                        new FacetFilterInput(
                            "baseField",
                            ImmutableList.of("baseTest"),
                            false,
                            FilterOperator.EQUAL)))),
            TEST_VIEW_URN.toString(),
            null);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    verifyMockEntityClient(
        mockClient,
        ImmutableList.of(
            Constants.DATASET_ENTITY_NAME), // Verify that merged entity types were used.
        "",
        FilterUtils.combineFilters(baseFilter, viewFilter), // Verify that merged filters were used.
        0,
        0,
        null);

    verifyMockViewService(mockService, TEST_VIEW_URN);
  }

  @Test
  public static void testApplyViewNullBaseEntityTypes() throws Exception {
    Filter viewFilter = createFilter("field", "test");
    DataHubViewInfo info = getViewInfo(viewFilter);
    List<String> facets = ImmutableList.of("platform");

    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = initMockViewService(TEST_VIEW_URN, info);

    EntityClient mockClient =
        initMockEntityClient(
            ImmutableList.of(Constants.DATASET_ENTITY_NAME, Constants.DASHBOARD_ENTITY_NAME),
            "",
            viewFilter,
            0,
            0,
            facets,
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);

    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(null, "", facets, null, TEST_VIEW_URN.toString(), null);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    verifyMockEntityClient(
        mockClient,
        ImmutableList.of(
            Constants.DATASET_ENTITY_NAME,
            Constants.DASHBOARD_ENTITY_NAME), // Verify that view entity types were honored.
        "",
        viewFilter, // Verify that merged filters were used.
        0,
        0,
        facets // Verify facets passed in were used
        );

    verifyMockViewService(mockService, TEST_VIEW_URN);
  }

  @Test
  public static void testApplyViewEmptyBaseEntityTypes() throws Exception {
    Filter viewFilter = createFilter("field", "test");
    DataHubViewInfo info = getViewInfo(viewFilter);
    List<String> facets = ImmutableList.of();

    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = initMockViewService(TEST_VIEW_URN, info);

    EntityClient mockClient =
        initMockEntityClient(
            ImmutableList.of(Constants.DATASET_ENTITY_NAME, Constants.DASHBOARD_ENTITY_NAME),
            "",
            viewFilter,
            0,
            0,
            null,
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);

    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            Collections.emptyList(), "", facets, null, TEST_VIEW_URN.toString(), null);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    verifyMockEntityClient(
        mockClient,
        ImmutableList.of(
            Constants.DATASET_ENTITY_NAME,
            Constants.DASHBOARD_ENTITY_NAME), // Verify that view entity types were honored.
        "",
        viewFilter, // Verify that merged filters were used.
        0,
        0,
        null // Verify that an empty list for facets in input sends null
        );

    verifyMockViewService(mockService, TEST_VIEW_URN);
  }

  @Test
  public static void testApplyViewViewDoesNotExist() throws Exception {
    // When a view does not exist, the endpoint should WARN and not apply the view.
    // Since DOCUMENT is in the default search entity types, document default filters are applied.

    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = initMockViewService(TEST_VIEW_URN, null);

    List<String> searchEntityTypes = parseCsv(DEFAULT_SEARCH_ENTITY_TYPES);

    Filter expectedDocumentFilter =
        DefaultEntityFiltersUtilTest.mixedSearchFilter(
            searchEntityTypes, buildDocumentDefaultFilter());

    EntityClient mockClient =
        initMockEntityClient(
            searchEntityTypes,
            "",
            expectedDocumentFilter,
            0,
            0,
            null,
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);
    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            Collections.emptyList(), "", null, null, TEST_VIEW_URN.toString(), null);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    verifyMockEntityClient(mockClient, searchEntityTypes, "", expectedDocumentFilter, 0, 0, null);
  }

  @Test
  public static void testErrorFetchingResults() throws Exception {
    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = initMockViewService(TEST_VIEW_URN, null);

    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(
            mockClient.searchAcrossEntities(
                any(),
                Mockito.anyList(),
                Mockito.anyString(),
                Mockito.any(),
                Mockito.anyInt(),
                Mockito.anyInt(),
                Mockito.eq(Collections.emptyList()),
                Mockito.eq(null)))
        .thenThrow(new RemoteInvocationException());

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);
    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            Collections.emptyList(), "", null, null, TEST_VIEW_URN.toString(), null);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Assert.assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());
  }

  @Test
  public static void testDocumentTypeAppliesDefaultFilters() throws Exception {
    // When DOCUMENT is in the entity types, default document filters (lifecycleStage,
    // showInGlobalContext) should be applied — this is the bug fix for bridge documents
    // inflating sidebar counts.
    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = Mockito.mock(ViewService.class);

    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(
            mockClient.searchAcrossEntities(
                any(),
                Mockito.anyList(),
                Mockito.anyString(),
                Mockito.any(),
                Mockito.anyInt(),
                Mockito.anyInt(),
                Mockito.eq(Collections.emptyList()),
                Mockito.eq(null)))
        .thenReturn(
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);

    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            ImmutableList.of(EntityType.DOCUMENT), "", null, null, null, null);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    Mockito.verify(mockClient)
        .searchAcrossEntities(
            any(),
            eq(Collections.singletonList(Constants.DOCUMENT_ENTITY_NAME)),
            eq(""),
            filterCaptor.capture(),
            eq(0),
            eq(0),
            eq(Collections.emptyList()),
            Mockito.eq(null));
    Filter appliedFilter = filterCaptor.getValue();
    assertNotNull(appliedFilter);
    assertTrue(filterContainsField(appliedFilter, "lifecycleStage"));
    assertTrue(filterContainsField(appliedFilter, "showInGlobalContext"));
  }

  @Test
  public static void testNonDocumentTypeDoesNotAddDefaultFilters() throws Exception {
    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = Mockito.mock(ViewService.class);

    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(
            mockClient.searchAcrossEntities(
                any(),
                Mockito.anyList(),
                Mockito.anyString(),
                Mockito.any(),
                Mockito.anyInt(),
                Mockito.anyInt(),
                Mockito.eq(Collections.emptyList()),
                Mockito.eq(null)))
        .thenReturn(
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);

    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            ImmutableList.of(EntityType.DATASET), "", null, null, null, null);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    Mockito.verify(mockClient)
        .searchAcrossEntities(
            any(),
            eq(Collections.singletonList(Constants.DATASET_ENTITY_NAME)),
            eq(""),
            filterCaptor.capture(),
            eq(0),
            eq(0),
            eq(Collections.emptyList()),
            Mockito.eq(null));
    assertNull(filterCaptor.getValue());
  }

  @Test
  public static void testIncludeHiddenLifecycleStagesBypassesDocumentDefaultFilters()
      throws Exception {
    FormService mockFormService = Mockito.mock(FormService.class);
    ViewService mockService = Mockito.mock(ViewService.class);

    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(
            mockClient.searchAcrossEntities(
                any(),
                Mockito.anyList(),
                Mockito.anyString(),
                Mockito.any(),
                Mockito.anyInt(),
                Mockito.anyInt(),
                Mockito.eq(Collections.emptyList()),
                Mockito.eq(null)))
        .thenReturn(
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(new SearchResultMetadata()));

    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(mockClient, mockService, mockFormService);

    com.linkedin.datahub.graphql.generated.SearchFlags gqlFlags =
        new com.linkedin.datahub.graphql.generated.SearchFlags();
    gqlFlags.setIncludeHiddenLifecycleStages(true);

    final AggregateAcrossEntitiesInput testInput =
        new AggregateAcrossEntitiesInput(
            ImmutableList.of(EntityType.DOCUMENT), "", null, null, null, gqlFlags);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockDenyContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    Mockito.verify(mockClient)
        .searchAcrossEntities(
            any(),
            eq(Collections.singletonList(Constants.DOCUMENT_ENTITY_NAME)),
            eq(""),
            filterCaptor.capture(),
            eq(0),
            eq(0),
            eq(Collections.emptyList()),
            Mockito.eq(null));
    assertNull(filterCaptor.getValue());
  }

  private static boolean filterContainsField(Filter filter, String fieldName) {
    if (filter == null || !filter.hasOr()) return false;
    return filter.getOr().stream()
        .flatMap(clause -> clause.getAnd().stream())
        .anyMatch(criterion -> fieldName.equals(criterion.getField()));
  }

  /**
   * Builds the default document filter applied when DOCUMENT is in entity types. Since
   * getMockAllowContext allows all privileges (canManageDocuments=true), the legacy clause omits
   * the state != UNPUBLISHED filter.
   */
  private static Filter buildDocumentDefaultFilter() {
    Criterion lifecycleCriterion = new Criterion();
    lifecycleCriterion.setField("lifecycleStage");
    lifecycleCriterion.setCondition(Condition.EQUAL);
    lifecycleCriterion.setValues(
        new com.linkedin.data.template.StringArray(
            Collections.singletonList("urn:li:lifecycleStageType:PUBLISHED")));

    ConjunctiveCriterion publishedClause =
        new ConjunctiveCriterion()
            .setAnd(
                new CriterionArray(
                    ImmutableList.of(lifecycleCriterion, buildShowInGlobalContextCriterion())));

    Criterion isNullCriterion = new Criterion();
    isNullCriterion.setField("lifecycleStage");
    isNullCriterion.setCondition(Condition.IS_NULL);

    ConjunctiveCriterion legacyClause =
        new ConjunctiveCriterion()
            .setAnd(
                new CriterionArray(
                    ImmutableList.of(isNullCriterion, buildShowInGlobalContextCriterion())));

    return new Filter()
        .setOr(new ConjunctiveCriterionArray(ImmutableList.of(publishedClause, legacyClause)));
  }

  private static Criterion buildShowInGlobalContextCriterion() {
    Criterion criterion = new Criterion();
    criterion.setField("showInGlobalContext");
    criterion.setCondition(Condition.EQUAL);
    criterion.setValues(
        new com.linkedin.data.template.StringArray(Collections.singletonList("false")));
    criterion.setNegated(true);
    return criterion;
  }

  private static Filter createFilter(String field, String value) {
    return new Filter()
        .setOr(
            new ConjunctiveCriterionArray(
                new ConjunctiveCriterion()
                    .setAnd(
                        new CriterionArray(
                            ImmutableList.of(buildCriterion(field, Condition.EQUAL, value))))));
  }

  private static DataHubViewInfo getViewInfo(Filter viewFilter) {
    DataHubViewInfo info = new DataHubViewInfo();
    info.setName("test");
    info.setType(DataHubViewType.GLOBAL);
    info.setCreated(new AuditStamp().setTime(0L).setActor(TEST_USER_URN));
    info.setLastModified(new AuditStamp().setTime(0L).setActor(TEST_USER_URN));
    info.setDefinition(
        new DataHubViewDefinition()
            .setEntityTypes(
                new StringArray(
                    ImmutableList.of(
                        Constants.DATASET_ENTITY_NAME, Constants.DASHBOARD_ENTITY_NAME)))
            .setFilter(viewFilter));
    return info;
  }

  @Test
  public static void testRecordsWhetherTheCallerSetAFilterBeforeTheDefaults() throws Exception {
    // A vector store that cannot filter reads this to tell the caller's filter from the
    // published-document default the resolver adds
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(
            mockClient.searchAcrossEntities(
                any(), any(), any(), any(), anyInt(), anyInt(), any(), any()))
        .thenReturn(
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(
                    new SearchResultMetadata().setAggregations(new AggregationMetadataArray())));
    AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(
            mockClient, Mockito.mock(ViewService.class), Mockito.mock(FormService.class));
    List<AndFilterInput> facet =
        ImmutableList.of(
            new AndFilterInput(
                ImmutableList.of(
                    new FacetFilterInput(
                        "platform",
                        ImmutableList.of("urn:li:dataPlatform:hive"),
                        false,
                        FilterOperator.EQUAL))));

    for (List<AndFilterInput> orFilters : Arrays.asList(null, facet)) {
      DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
      QueryContext mockContext = getMockAllowContext();
      Mockito.when(mockEnv.getArgument(Mockito.eq("input")))
          .thenReturn(
              new AggregateAcrossEntitiesInput(
                  ImmutableList.of(EntityType.DOCUMENT), "", null, orFilters, null, null));
      Mockito.when(mockEnv.getContext()).thenReturn(mockContext);
      resolver.get(mockEnv).get();
    }

    ArgumentCaptor<OperationContext> contexts = ArgumentCaptor.forClass(OperationContext.class);
    Mockito.verify(mockClient, Mockito.times(2))
        .searchAcrossEntities(
            contexts.capture(), any(), any(), any(), anyInt(), anyInt(), any(), any());
    assertEquals(
        contexts.getAllValues().stream()
            .map(context -> context.getSearchContext().getCallerFiltered())
            .collect(Collectors.toList()),
        List.of(false, true));
    // An aggregation counts a similarity rung's neighbors, so its anchor is held to the defaults
    assertEquals(
        contexts.getAllValues().stream()
            .map(context -> context.getSearchContext().getAnchorFilter())
            .collect(Collectors.toList()),
        List.of(buildDocumentDefaultFilter(), buildDocumentDefaultFilter()));
  }

  @Test
  public static void testAViewsSearchTemplateServesAnAggregationThatNamesNone() throws Exception {
    Urn template = UrnUtils.getUrn("urn:li:searchTemplate:view-own");
    DataHubViewInfo info = getViewInfo(createFilter("field", "test"));
    info.getDefinition().setSearchTemplate(template);
    ViewService mockService = initMockViewService(TEST_VIEW_URN, info);
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(
            mockClient.searchAcrossEntities(
                any(), any(), any(), any(), anyInt(), anyInt(), any(), any()))
        .thenReturn(
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(
                    new SearchResultMetadata().setAggregations(new AggregationMetadataArray())));
    final AggregateAcrossEntitiesResolver resolver =
        new AggregateAcrossEntitiesResolver(
            mockClient, mockService, Mockito.mock(FormService.class));
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input")))
        .thenReturn(
            new AggregateAcrossEntitiesInput(
                ImmutableList.of(EntityType.DATASET),
                "",
                null,
                null,
                TEST_VIEW_URN.toString(),
                null));
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    ArgumentCaptor<OperationContext> aggregated = ArgumentCaptor.forClass(OperationContext.class);
    Mockito.verify(mockClient)
        .searchAcrossEntities(
            aggregated.capture(), any(), any(), any(), anyInt(), anyInt(), any(), any());
    assertEquals(
        aggregated.getValue().getSearchContext().getSearchFlags().getSearchTemplate(), template);
    assertTrue(aggregated.getValue().getSearchContext().isSearchTemplateFromView());
  }

  private static ViewService initMockViewService(Urn viewUrn, DataHubViewInfo viewInfo) {
    ViewService service = Mockito.mock(ViewService.class);
    Mockito.when(service.getViewInfo(any(), Mockito.eq(viewUrn))).thenReturn(viewInfo);
    return service;
  }

  private static EntityClient initMockEntityClient(
      List<String> entityTypes,
      String query,
      Filter filter,
      int start,
      int limit,
      List<String> facets,
      SearchResult result)
      throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);
    Mockito.when(
            client.searchAcrossEntities(
                any(),
                Mockito.argThat(
                    argument ->
                        argument != null
                            && argument.containsAll(entityTypes)
                            && entityTypes.containsAll(argument)),
                Mockito.eq(query),
                Mockito.eq(filter),
                Mockito.eq(start),
                Mockito.eq(limit),
                Mockito.eq(Collections.emptyList()),
                Mockito.eq(facets)))
        .thenReturn(result);
    return client;
  }

  private static void verifyMockEntityClient(
      EntityClient mockClient,
      List<String> entityTypes,
      String query,
      Filter filter,
      int start,
      int limit,
      List<String> facets)
      throws Exception {
    Mockito.verify(mockClient, Mockito.times(1))
        .searchAcrossEntities(
            any(),
            Mockito.argThat(
                argument ->
                    argument != null
                        && argument.containsAll(entityTypes)
                        && entityTypes.containsAll(argument)),
            Mockito.eq(query),
            Mockito.eq(filter),
            Mockito.eq(start),
            Mockito.eq(limit),
            Mockito.eq(Collections.emptyList()),
            Mockito.eq(facets));
  }

  private static void verifyMockViewService(ViewService mockService, Urn viewUrn) {
    Mockito.verify(mockService, Mockito.times(1)).getViewInfo(any(), Mockito.eq(viewUrn));
  }

  private AggregateAcrossEntitiesResolverTest() {}
}

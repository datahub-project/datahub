package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.datahub.graphql.TestUtils.*;
import static com.linkedin.metadata.config.search.EntityTypeListConfig.DEFAULT_SEARCH_ENTITY_TYPES;
import static com.linkedin.metadata.config.search.EntityTypeListConfig.parseCsv;
import static org.mockito.ArgumentMatchers.any;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.GetQuickFiltersInput;
import com.linkedin.datahub.graphql.generated.GetQuickFiltersResult;
import com.linkedin.datahub.graphql.generated.QuickFilter;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.config.SearchQuickFiltersConfiguration;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.AggregationMetadata;
import com.linkedin.metadata.search.AggregationMetadataArray;
import com.linkedin.metadata.search.FilterValue;
import com.linkedin.metadata.search.FilterValueArray;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.r2.RemoteInvocationException;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

public class GetQuickFiltersResolverTest {

  @Test
  public static void testGetQuickFiltersHappyPathSuccess() throws Exception {
    SearchResultMetadata mockData = getHappyPathTestData();
    ViewService mockService = Mockito.mock(ViewService.class);
    EntityClient mockClient =
        initMockEntityClient(
            parseCsv(DEFAULT_SEARCH_ENTITY_TYPES),
            "*",
            null,
            0,
            0,
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(mockData));

    final GetQuickFiltersResolver resolver =
        new GetQuickFiltersResolver(mockClient, mockService, null, null);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(new GetQuickFiltersInput());
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    GetQuickFiltersResult result = resolver.get(mockEnv).get();

    Assert.assertEquals(result.getQuickFilters().size(), 10);
    compareResultToExpectedData(result, getHappyPathResultData());
  }

  @Test
  public static void testGetQuickFiltersUnhappyPathSuccess() throws Exception {
    SearchResultMetadata mockData = getUnHappyPathTestData();
    ViewService mockService = Mockito.mock(ViewService.class);
    EntityClient mockClient =
        initMockEntityClient(
            parseCsv(DEFAULT_SEARCH_ENTITY_TYPES),
            "*",
            null,
            0,
            0,
            new SearchResult()
                .setEntities(new SearchEntityArray())
                .setNumEntities(0)
                .setFrom(0)
                .setPageSize(0)
                .setMetadata(mockData));

    final GetQuickFiltersResolver resolver =
        new GetQuickFiltersResolver(mockClient, mockService, null, null);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(new GetQuickFiltersInput());
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    GetQuickFiltersResult result = resolver.get(mockEnv).get();

    Assert.assertEquals(result.getQuickFilters().size(), 8);
    compareResultToExpectedData(result, getUnHappyPathResultData());
  }

  @Test
  public static void testGetQuickFiltersConfiguredCounts() throws Exception {
    SearchQuickFiltersConfiguration config = new SearchQuickFiltersConfiguration();
    config.setPlatformCount(2);
    config.setSourceEntityCount(12);
    config.setDatahubEntityCount(5);

    GetQuickFiltersResult result = getQuickFilters(getHappyPathTestData(), config);

    // Top 2 platforms by count (alphabetical), then every source and DataHub entity type with hits,
    // in priority order, since the configured counts exceed what is available.
    GetQuickFiltersResult expected = new GetQuickFiltersResult();
    expected.setQuickFilters(
        List.of(
            createQuickFilter(
                "platform", "urn:li:dataPlatform:looker", "urn:li:dataPlatform:looker"),
            createQuickFilter(
                "platform", "urn:li:dataPlatform:snowflake", "urn:li:dataPlatform:snowflake"),
            createQuickFilter("_entityType", "DATASET", null),
            createQuickFilter("_entityType", "DASHBOARD", null),
            createQuickFilter("_entityType", "DATA_FLOW", null),
            createQuickFilter("_entityType", "DATA_JOB", null),
            createQuickFilter("_entityType", "CHART", null),
            createQuickFilter("_entityType", "DOMAIN", null),
            createQuickFilter("_entityType", "GLOSSARY_TERM", null),
            createQuickFilter("_entityType", "CORP_USER", null)));
    Assert.assertEquals(result.getQuickFilters().size(), 10);
    compareResultToExpectedData(result, expected);
  }

  @Test
  public static void testGetQuickFiltersZeroCountHidesGroupAndUnsetCountsUseDefaults()
      throws Exception {
    SearchQuickFiltersConfiguration config = new SearchQuickFiltersConfiguration();
    config.setPlatformCount(0);

    GetQuickFiltersResult result = getQuickFilters(getHappyPathTestData(), config);

    // No platforms; source and DataHub entity types keep their defaults (3 and 2).
    List<QuickFilter> expectedFilters = getHappyPathResultData().getQuickFilters().subList(5, 10);
    GetQuickFiltersResult expected = new GetQuickFiltersResult();
    expected.setQuickFilters(expectedFilters);
    Assert.assertEquals(
        result.getQuickFilters().size(),
        GetQuickFiltersResolver.DEFAULT_SOURCE_ENTITY_COUNT
            + GetQuickFiltersResolver.DEFAULT_DATAHUB_ENTITY_COUNT);
    compareResultToExpectedData(result, expected);
  }

  @Test
  public static void testGetQuickFiltersNegativeCountUsesDefault() throws Exception {
    SearchQuickFiltersConfiguration config = new SearchQuickFiltersConfiguration();
    config.setPlatformCount(-1);

    GetQuickFiltersResult result = getQuickFilters(getHappyPathTestData(), config);

    // A negative count is ignored, so the result matches the all-defaults happy path.
    Assert.assertEquals(result.getQuickFilters().size(), 10);
    compareResultToExpectedData(result, getHappyPathResultData());
  }

  @Test
  public static void testGetQuickFiltersTypeInBothPrioritizedListsAppearsOnce() throws Exception {
    GetQuickFiltersResult result =
        getQuickFilters(
            mockClient(getHappyPathTestData()),
            null,
            null,
            opContext ->
                withSearchContext(
                    opContext,
                    opContext.getSearchContext().toBuilder()
                        .prioritizedSourceEntityTypes(List.of("dataset", "dashboard"))
                        .prioritizedDatahubEntityTypes(List.of("dataset", "domain"))
                        .build()));

    // dataset is already a source entity quick filter, so the DataHub group skips it.
    List<QuickFilter> expectedFilters =
        new ArrayList<>(getHappyPathResultData().getQuickFilters().subList(0, 5));
    expectedFilters.add(createQuickFilter("_entityType", "DATASET", null));
    expectedFilters.add(createQuickFilter("_entityType", "DASHBOARD", null));
    expectedFilters.add(createQuickFilter("_entityType", "DOMAIN", null));
    GetQuickFiltersResult expected = new GetQuickFiltersResult();
    expected.setQuickFilters(expectedFilters);
    Assert.assertEquals(result.getQuickFilters().size(), 8);
    compareResultToExpectedData(result, expected);
  }

  @Test
  public static void testGetQuickFiltersRequestsBucketsForEverySearchedType() throws Exception {
    // More searched types than both the bucket floor and the default platform count (5), so one
    // bucket per searched type is asked for.
    List<String> searchedTypes =
        List.of("dataset", "chart", "dashboard", "dataJob", "dataFlow", "container", "notebook");
    UnaryOperator<OperationContext> withSearchedTypes = withDefaultSearchEntityNames(searchedTypes);
    Assert.assertEquals(requestedMaxAggValues(null, 2, withSearchedTypes), searchedTypes.size());

    // A platform count above the number of searched types raises the bucket count to match.
    SearchQuickFiltersConfiguration config = new SearchQuickFiltersConfiguration();
    config.setPlatformCount(searchedTypes.size() + 10);
    Assert.assertEquals(
        requestedMaxAggValues(config, 2, withSearchedTypes), searchedTypes.size() + 10);
  }

  @Test
  public static void testGetQuickFiltersNeverRequestsFewerBucketsThanTheDefault() throws Exception {
    UnaryOperator<OperationContext> withTwoTypes =
        withDefaultSearchEntityNames(List.of("dataset", "chart"));
    // Unset: the SearchFlags default.
    Assert.assertEquals(
        requestedMaxAggValues(null, null, withTwoTypes), new SearchFlags().getMaxAggValues());
    // Set: elasticsearch.search.defaultMaxAggValues.
    Assert.assertEquals(requestedMaxAggValues(null, 40, withTwoTypes), 40);
  }

  @Test
  public static void testGetQuickFiltersFailsWhenSearchReturnsNull() throws Exception {
    // Only an empty entity type list returns no quick filters; a missing search result is an error.
    EntityClient client = Mockito.mock(EntityClient.class);
    Assert.assertThrows(
        ExecutionException.class,
        () -> getQuickFilters(client, null, null, UnaryOperator.identity()));
  }

  @Test
  public static void testGetQuickFiltersEmptyEntityTypeListReturnsNoQuickFilters()
      throws Exception {
    // An empty entity type list would search every index, so no search is run at all.
    SearchQuickFiltersConfiguration config = new SearchQuickFiltersConfiguration();
    config.setPlatformCount(0);
    EntityClient client = mockClient(getHappyPathTestData());

    GetQuickFiltersResult result =
        getQuickFilters(client, config, null, withDefaultSearchEntityNames(List.of()));

    Assert.assertTrue(result.getQuickFilters().isEmpty());
    Mockito.verifyNoInteractions(client);
  }

  /**
   * Runs the resolver and returns the maxAggValues search flag it sent with the search, checking
   * that only the platform and entity type facets were requested.
   */
  @Test
  public static void testGetQuickFiltersSearchesAsTheCallingUser() throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);
    Mockito.when(
            client.searchAcrossEntities(
                any(),
                Mockito.anyList(),
                Mockito.anyString(),
                Mockito.any(),
                Mockito.anyInt(),
                Mockito.anyInt(),
                Mockito.anyList(),
                Mockito.anyList()))
        .thenReturn(new SearchResult().setMetadata(getHappyPathTestData()));
    final GetQuickFiltersResolver resolver =
        new GetQuickFiltersResolver(client, Mockito.mock(ViewService.class), null, null);

    final String actorUrn = "urn:li:corpuser:quickfilters";
    QueryContext mockContext = getMockAllowContext(actorUrn);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(new GetQuickFiltersInput());
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);
    resolver.get(mockEnv).get();

    // The search runs with the caller's session and authorizer, not a system context, so the
    // search layer applies the caller's view authorization.
    ArgumentCaptor<OperationContext> opContext = ArgumentCaptor.forClass(OperationContext.class);
    Mockito.verify(client)
        .searchAcrossEntities(
            opContext.capture(),
            Mockito.argThat(names -> !names.isEmpty()),
            Mockito.anyString(),
            Mockito.any(),
            Mockito.anyInt(),
            Mockito.anyInt(),
            Mockito.anyList(),
            Mockito.anyList());
    OperationContext searched = opContext.getValue();
    Assert.assertEquals(searched.getSessionAuthentication().getActor().toUrnStr(), actorUrn);
    Assert.assertSame(
        searched.getAuthorizationContext().getAuthorizer(),
        mockContext.getOperationContext().getAuthorizationContext().getAuthorizer());
  }

  private static int requestedMaxAggValues(
      @Nullable SearchQuickFiltersConfiguration config,
      @Nullable Integer defaultMaxAggValues,
      UnaryOperator<OperationContext> opContextOverride)
      throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);
    Mockito.when(
            client.searchAcrossEntities(
                any(),
                Mockito.anyList(),
                Mockito.anyString(),
                Mockito.any(),
                Mockito.anyInt(),
                Mockito.anyInt(),
                Mockito.anyList(),
                Mockito.anyList()))
        .thenReturn(new SearchResult().setMetadata(getHappyPathTestData()));
    getQuickFilters(client, config, defaultMaxAggValues, opContextOverride);

    ArgumentCaptor<OperationContext> opContext = ArgumentCaptor.forClass(OperationContext.class);
    Mockito.verify(client)
        .searchAcrossEntities(
            opContext.capture(),
            Mockito.anyList(),
            Mockito.anyString(),
            Mockito.any(),
            Mockito.anyInt(),
            Mockito.anyInt(),
            Mockito.anyList(),
            Mockito.eq(List.of("platform", "_entityType")));
    SearchFlags flags = opContext.getValue().getSearchContext().getSearchFlags();
    Assert.assertFalse(flags.isIncludeDefaultFacets());
    return flags.getMaxAggValues();
  }

  private static UnaryOperator<OperationContext> withDefaultSearchEntityNames(
      List<String> defaultSearchEntityNames) {
    return opContext ->
        withSearchContext(
            opContext,
            opContext.getSearchContext().toBuilder()
                .defaultSearchEntityNames(defaultSearchEntityNames)
                .build());
  }

  private static GetQuickFiltersResult getQuickFilters(
      SearchResultMetadata metadata, @Nullable SearchQuickFiltersConfiguration config)
      throws Exception {
    return getQuickFilters(mockClient(metadata), config, null, UnaryOperator.identity());
  }

  private static GetQuickFiltersResult getQuickFilters(
      EntityClient client,
      @Nullable SearchQuickFiltersConfiguration config,
      @Nullable Integer defaultMaxAggValues,
      UnaryOperator<OperationContext> opContextOverride)
      throws Exception {
    final GetQuickFiltersResolver resolver =
        new GetQuickFiltersResolver(
            client, Mockito.mock(ViewService.class), config, defaultMaxAggValues);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    OperationContext opContext = opContextOverride.apply(mockContext.getOperationContext());
    Mockito.when(mockContext.getOperationContext()).thenReturn(opContext);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(new GetQuickFiltersInput());
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);
    return resolver.get(mockEnv).get();
  }

  private static OperationContext withSearchContext(
      OperationContext opContext, SearchContext searchContext) {
    return opContext.toBuilder()
        .searchContext(searchContext)
        .build(opContext.getSessionActorContext(), false);
  }

  private static EntityClient mockClient(SearchResultMetadata metadata) throws Exception {
    return initMockEntityClient(
        parseCsv(DEFAULT_SEARCH_ENTITY_TYPES),
        "*",
        null,
        0,
        0,
        new SearchResult()
            .setEntities(new SearchEntityArray())
            .setNumEntities(0)
            .setFrom(0)
            .setPageSize(0)
            .setMetadata(metadata));
  }

  @Test
  public static void testGetQuickFiltersFailure() throws Exception {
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
                Mockito.eq(List.of("platform", "_entityType"))))
        .thenThrow(new RemoteInvocationException());

    final GetQuickFiltersResolver resolver =
        new GetQuickFiltersResolver(mockClient, mockService, null, null);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(new GetQuickFiltersInput());
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Assert.assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());
  }

  private static void compareResultToExpectedData(
      GetQuickFiltersResult result, GetQuickFiltersResult expected) {
    IntStream.range(0, result.getQuickFilters().size())
        .forEach(
            index -> {
              QuickFilter resultFilter = result.getQuickFilters().get(index);
              QuickFilter expectedFilter = expected.getQuickFilters().get(index);
              Assert.assertEquals(resultFilter.getField(), expectedFilter.getField());
              Assert.assertEquals(resultFilter.getValue(), expectedFilter.getValue());
              if (resultFilter.getEntity() != null) {
                Assert.assertEquals(
                    resultFilter.getEntity().getUrn(), expectedFilter.getEntity().getUrn());
              }
            });
  }

  private static SearchResultMetadata getHappyPathTestData() {
    FilterValueArray platformFilterValues = new FilterValueArray();
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:snowflake", 100, "urn:li:dataPlatform:snowflake"));
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:looker", 99, "urn:li:dataPlatform:looker"));
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:dbt", 98, "urn:li:dataPlatform:dbt"));
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:bigquery", 97, "urn:li:dataPlatform:bigquery"));
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:test", 1, "urn:li:dataPlatform:test"));
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:custom", 96, "urn:li:dataPlatform:custom"));

    FilterValueArray entityTypeFilters = new FilterValueArray();
    entityTypeFilters.add(createFilterValue("dataset", 100, null));
    entityTypeFilters.add(createFilterValue("dashboard", 100, null));
    entityTypeFilters.add(createFilterValue("dataflow", 100, null));
    entityTypeFilters.add(createFilterValue("datajob", 200, null));
    entityTypeFilters.add(createFilterValue("chart", 200, null));
    entityTypeFilters.add(createFilterValue("domain", 200, null));
    entityTypeFilters.add(createFilterValue("corpuser", 200, null));
    entityTypeFilters.add(createFilterValue("glossaryterm", 200, null));

    AggregationMetadataArray aggregationMetadataArray = new AggregationMetadataArray();
    aggregationMetadataArray.add(createAggregationMetadata("platform", platformFilterValues));
    aggregationMetadataArray.add(createAggregationMetadata("_entityType", entityTypeFilters));

    SearchResultMetadata resultMetadata = new SearchResultMetadata();
    resultMetadata.setAggregations(aggregationMetadataArray);
    return resultMetadata;
  }

  private static GetQuickFiltersResult getHappyPathResultData() {
    GetQuickFiltersResult result = new GetQuickFiltersResult();
    List<QuickFilter> quickFilters = new ArrayList<>();
    // platforms should be in alphabetical order
    quickFilters.add(
        createQuickFilter(
            "platform", "urn:li:dataPlatform:bigquery", "urn:li:dataPlatform:bigquery"));
    quickFilters.add(
        createQuickFilter("platform", "urn:li:dataPlatform:custom", "urn:li:dataPlatform:custom"));
    quickFilters.add(
        createQuickFilter("platform", "urn:li:dataPlatform:dbt", "urn:li:dataPlatform:dbt"));
    quickFilters.add(
        createQuickFilter("platform", "urn:li:dataPlatform:looker", "urn:li:dataPlatform:looker"));
    quickFilters.add(
        createQuickFilter(
            "platform", "urn:li:dataPlatform:snowflake", "urn:li:dataPlatform:snowflake"));
    quickFilters.add(createQuickFilter("_entityType", "DATASET", null));
    quickFilters.add(createQuickFilter("_entityType", "DASHBOARD", null));
    quickFilters.add(createQuickFilter("_entityType", "DATA_FLOW", null));
    quickFilters.add(createQuickFilter("_entityType", "DOMAIN", null));
    quickFilters.add(createQuickFilter("_entityType", "GLOSSARY_TERM", null));
    result.setQuickFilters(quickFilters);

    return result;
  }

  private static SearchResultMetadata getUnHappyPathTestData() {
    FilterValueArray platformFilterValues = new FilterValueArray();
    // only 3 platforms available
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:snowflake", 98, "urn:li:dataPlatform:snowflake"));
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:looker", 100, "urn:li:dataPlatform:looker"));
    platformFilterValues.add(
        createFilterValue("urn:li:dataPlatform:dbt", 99, "urn:li:dataPlatform:dbt"));

    FilterValueArray entityTypeFilters = new FilterValueArray();
    // no dashboard, data flows, or glossary terms
    entityTypeFilters.add(createFilterValue("datajob", 200, null));
    entityTypeFilters.add(createFilterValue("chart", 200, null));
    entityTypeFilters.add(createFilterValue("domain", 200, null));
    entityTypeFilters.add(createFilterValue("corpuser", 200, null));
    entityTypeFilters.add(createFilterValue("dataset", 100, null));

    AggregationMetadataArray aggregationMetadataArray = new AggregationMetadataArray();
    aggregationMetadataArray.add(createAggregationMetadata("platform", platformFilterValues));
    aggregationMetadataArray.add(createAggregationMetadata("_entityType", entityTypeFilters));

    SearchResultMetadata resultMetadata = new SearchResultMetadata();
    resultMetadata.setAggregations(aggregationMetadataArray);
    return resultMetadata;
  }

  private static GetQuickFiltersResult getUnHappyPathResultData() {
    GetQuickFiltersResult result = new GetQuickFiltersResult();
    List<QuickFilter> quickFilters = new ArrayList<>();
    // in correct order by count for platforms (alphabetical). In correct order by priority for
    // entity types
    quickFilters.add(
        createQuickFilter("platform", "urn:li:dataPlatform:dbt", "urn:li:dataPlatform:dbt"));
    quickFilters.add(
        createQuickFilter("platform", "urn:li:dataPlatform:looker", "urn:li:dataPlatform:looker"));
    quickFilters.add(
        createQuickFilter(
            "platform", "urn:li:dataPlatform:snowflake", "urn:li:dataPlatform:snowflake"));
    quickFilters.add(createQuickFilter("_entityType", "DATASET", null));
    quickFilters.add(createQuickFilter("_entityType", "DATA_JOB", null));
    quickFilters.add(createQuickFilter("_entityType", "CHART", null));
    quickFilters.add(createQuickFilter("_entityType", "DOMAIN", null));
    quickFilters.add(createQuickFilter("_entityType", "CORP_USER", null));
    result.setQuickFilters(quickFilters);

    return result;
  }

  private static QuickFilter createQuickFilter(
      @Nonnull final String field, @Nonnull final String value, @Nullable final String entityUrn) {
    QuickFilter quickFilter = new QuickFilter();
    quickFilter.setField(field);
    quickFilter.setValue(value);
    if (entityUrn != null) {
      quickFilter.setEntity(UrnToEntityMapper.map(null, UrnUtils.getUrn(entityUrn)));
    }
    return quickFilter;
  }

  private static FilterValue createFilterValue(
      @Nonnull final String value, final int count, @Nullable final String entity) {
    FilterValue filterValue = new FilterValue();
    filterValue.setValue(value);
    filterValue.setFacetCount(count);
    if (entity != null) {
      filterValue.setEntity(UrnUtils.getUrn(entity));
    }
    return filterValue;
  }

  private static AggregationMetadata createAggregationMetadata(
      @Nonnull final String name, @Nonnull final FilterValueArray filterValues) {
    AggregationMetadata aggregationMetadata = new AggregationMetadata();
    aggregationMetadata.setName(name);
    aggregationMetadata.setFilterValues(filterValues);
    return aggregationMetadata;
  }

  private static EntityClient initMockEntityClient(
      List<String> entityTypes,
      String query,
      Filter filter,
      int start,
      int limit,
      SearchResult result)
      throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);
    Mockito.when(
            client.searchAcrossEntities(
                any(),
                Mockito.eq(entityTypes),
                Mockito.eq(query),
                Mockito.eq(filter),
                Mockito.eq(start),
                Mockito.eq(limit),
                Mockito.eq(Collections.emptyList()),
                Mockito.eq(List.of("platform", "_entityType"))))
        .thenReturn(result);
    return client;
  }

  private GetQuickFiltersResolverTest() {}
}

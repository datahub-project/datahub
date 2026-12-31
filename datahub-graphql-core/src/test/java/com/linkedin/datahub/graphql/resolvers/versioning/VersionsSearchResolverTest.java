package com.linkedin.datahub.graphql.resolvers.versioning;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.utils.CriterionUtils.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.ValidationException;
import com.linkedin.datahub.graphql.generated.AndFilterInput;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.GenericEntity;
import com.linkedin.datahub.graphql.generated.SearchAcrossEntitiesInput;
import com.linkedin.datahub.graphql.generated.SearchFlags;
import com.linkedin.datahub.graphql.generated.SearchResults;
import com.linkedin.datahub.graphql.generated.SearchSortInput;
import com.linkedin.datahub.graphql.generated.SortCriterion;
import com.linkedin.datahub.graphql.generated.SortOrder;
import com.linkedin.datahub.graphql.generated.VersionSet;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class VersionsSearchResolverTest {

  private static final String VERSION_SET_URN = "urn:li:versionSet:(my_version_set,dataset)";
  private static final Urn TEST_VIEW_URN = UrnUtils.getUrn("urn:li:dataHubView:test");
  private static final Urn TEST_USER_URN = UrnUtils.getUrn("urn:li:corpuser:test");

  private static final SearchAcrossEntitiesInput BASIC_INPUT =
      new SearchAcrossEntitiesInput(
          List.of(EntityType.DATASET), null, "", 0, 10, null, null, null, null, null);

  private static final SearchAcrossEntitiesInput COMPLEX_INPUT =
      new SearchAcrossEntitiesInput(
          List.of(EntityType.CHART, EntityType.DATASET),
          null,
          "query",
          2,
          5,
          null,
          List.of(
              AndFilterInput.builder()
                  .setAnd(
                      List.of(
                          FacetFilterInput.builder()
                              .setField("field1")
                              .setValues(List.of("1", "2"))
                              .build(),
                          FacetFilterInput.builder()
                              .setField("field2")
                              .setValues(List.of("a"))
                              .build()))
                  .build(),
              AndFilterInput.builder()
                  .setAnd(
                      List.of(
                          FacetFilterInput.builder()
                              .setField("field3")
                              .setValues(List.of("3", "4"))
                              .build(),
                          FacetFilterInput.builder()
                              .setField("field4")
                              .setValues(List.of("b"))
                              .build()))
                  .build()),
          TEST_VIEW_URN.toString(),
          SearchFlags.builder().setSkipCache(true).build(),
          SearchSortInput.builder()
              .setSortCriteria(
                  List.of(
                      SortCriterion.builder()
                          .setField("sortField1")
                          .setSortOrder(SortOrder.DESCENDING)
                          .build(),
                      SortCriterion.builder()
                          .setField("sortField2")
                          .setSortOrder(SortOrder.ASCENDING)
                          .build()))
              .build());

  @Test
  public void testGetSuccessBasic() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient();
    ViewService mockViewService = Mockito.mock(ViewService.class);
    VersionsSearchResolver resolver = new VersionsSearchResolver(mockEntityClient, mockViewService);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(BASIC_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);
    VersionSet versionSet = new VersionSet();
    versionSet.setUrn(VERSION_SET_URN);
    Mockito.when(mockEnv.getSource()).thenReturn(versionSet);

    SearchResults result = resolver.get(mockEnv).get();

    // Validate the result
    assertEquals(result.getSearchResults().size(), 0);

    // Validate that we called the search service correctly
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .searchAcrossEntities(
            Mockito.argThat(
                context ->
                    !context.getSearchContext().getSearchFlags().isFilterNonLatestVersions()),
            Mockito.eq(List.of(Constants.DATASET_ENTITY_NAME)),
            Mockito.eq("*"),
            Mockito.eq(
                new Filter()
                    .setOr(
                        new ConjunctiveCriterionArray(
                            new ConjunctiveCriterion()
                                .setAnd(
                                    new CriterionArray(
                                        CriterionUtils.buildCriterion(
                                            "versionSet", Condition.EQUAL, VERSION_SET_URN)))))),
            Mockito.eq(0),
            Mockito.eq(10),
            Mockito.eq(
                List.of(
                    new com.linkedin.metadata.query.filter.SortCriterion()
                        .setField(VERSION_SORT_ID_FIELD_NAME)
                        .setOrder(com.linkedin.metadata.query.filter.SortOrder.DESCENDING))));
  }

  @Test
  public void testGetSuccessComplex() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient();

    Filter viewFilter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                List.of(buildCriterion("viewField", Condition.EQUAL, "test"))))));
    DataHubViewInfo viewInfo =
        new DataHubViewInfo()
            .setName("test")
            .setType(DataHubViewType.GLOBAL)
            .setCreated(new AuditStamp().setTime(0L).setActor(TEST_USER_URN))
            .setLastModified(new AuditStamp().setTime(0L).setActor(TEST_USER_URN))
            .setDefinition(
                new DataHubViewDefinition()
                    .setEntityTypes(
                        new StringArray(
                            List.of(
                                Constants.DATASET_ENTITY_NAME, Constants.DASHBOARD_ENTITY_NAME)))
                    .setFilter(viewFilter));
    ViewService mockViewService = Mockito.mock(ViewService.class);
    Mockito.when(mockViewService.getViewInfo(any(), Mockito.eq(TEST_VIEW_URN)))
        .thenReturn(viewInfo);

    VersionsSearchResolver resolver = new VersionsSearchResolver(mockEntityClient, mockViewService);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(COMPLEX_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);
    VersionSet versionSet = new VersionSet();
    versionSet.setUrn(VERSION_SET_URN);
    Mockito.when(mockEnv.getSource()).thenReturn(versionSet);

    SearchResults result = resolver.get(mockEnv).get();

    // Validate the result
    assertEquals(result.getSearchResults().size(), 0);

    // Validate that we called the search service correctly
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .searchAcrossEntities(
            Mockito.argThat(
                context ->
                    !context.getSearchContext().getSearchFlags().isFilterNonLatestVersions()
                        && context.getSearchContext().getSearchFlags().isSkipCache()),
            Mockito.eq(List.of(Constants.DATASET_ENTITY_NAME)),
            Mockito.eq("query"),
            Mockito.eq(
                new Filter()
                    .setOr(
                        new ConjunctiveCriterionArray(
                            new ConjunctiveCriterion()
                                .setAnd(
                                    new CriterionArray(
                                        CriterionUtils.buildCriterion(
                                            "field1", Condition.EQUAL, "1", "2"),
                                        CriterionUtils.buildCriterion(
                                            "field2", Condition.EQUAL, "a"),
                                        CriterionUtils.buildCriterion(
                                            "versionSet", Condition.EQUAL, VERSION_SET_URN),
                                        CriterionUtils.buildCriterion(
                                            "viewField", Condition.EQUAL, "test"))),
                            new ConjunctiveCriterion()
                                .setAnd(
                                    new CriterionArray(
                                        CriterionUtils.buildCriterion(
                                            "field3", Condition.EQUAL, "3", "4"),
                                        CriterionUtils.buildCriterion(
                                            "field4", Condition.EQUAL, "b"),
                                        CriterionUtils.buildCriterion(
                                            "versionSet", Condition.EQUAL, VERSION_SET_URN),
                                        CriterionUtils.buildCriterion(
                                            "viewField", Condition.EQUAL, "test")))))),
            Mockito.eq(2),
            Mockito.eq(5),
            Mockito.eq(
                List.of(
                    new com.linkedin.metadata.query.filter.SortCriterion()
                        .setField("sortField1")
                        .setOrder(com.linkedin.metadata.query.filter.SortOrder.DESCENDING),
                    new com.linkedin.metadata.query.filter.SortCriterion()
                        .setField("sortField2")
                        .setOrder(com.linkedin.metadata.query.filter.SortOrder.ASCENDING),
                    new com.linkedin.metadata.query.filter.SortCriterion()
                        .setField(VERSION_SORT_ID_FIELD_NAME)
                        .setOrder(com.linkedin.metadata.query.filter.SortOrder.DESCENDING))));
  }

  @Test
  public void testThrowsError() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient();
    ViewService mockViewService = Mockito.mock(ViewService.class);

    Mockito.when(
            mockEntityClient.searchAcrossEntities(
                any(), any(), any(), any(), Mockito.anyInt(), Mockito.anyInt(), any()))
        .thenThrow(new RemoteInvocationException());

    VersionsSearchResolver resolver = new VersionsSearchResolver(mockEntityClient, mockViewService);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(BASIC_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);
    VersionSet versionSet = new VersionSet();
    versionSet.setUrn(VERSION_SET_URN);
    Mockito.when(mockEnv.getSource()).thenReturn(versionSet);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());
  }

  private static final String PLUGIN_VERSION_SET_URN = "urn:li:versionSet:(my_set,pluginThing)";
  private static final Urn PLUGIN_ENTITY = UrnUtils.getUrn("urn:li:pluginThing:(a,PROD)");

  @Test
  public void testPluginTypeVersionSetSearchesItsRegistryType() throws Exception {
    final EntityClient client = initMockEntityClient(PLUGIN_ENTITY);

    final SearchResults result =
        versionsSearch(client, PLUGIN_VERSION_SET_URN, namesInput(null)).get();

    verifySearchedEntityNames(client, List.of("pluginThing"));
    final GenericEntity hit = (GenericEntity) result.getSearchResults().get(0).getEntity();
    assertEquals(hit.getUrn(), PLUGIN_ENTITY.toString());
    assertEquals(hit.getEntityName(), "pluginThing");
  }

  @Test
  public void testEntityTypeNamesReplaceTheDerivedType() throws Exception {
    // As with types: names the caller gives are searched instead of the set's own type, still
    // filtered to this version set, so they narrow or miss but never add the set's type to them.
    EntityClient client = initMockEntityClient();
    versionsSearch(client, PLUGIN_VERSION_SET_URN, namesInput(List.of("pluginThing"))).get();
    verifySearchedEntityNames(client, List.of("pluginThing"));

    client = initMockEntityClient();
    versionsSearch(client, PLUGIN_VERSION_SET_URN, namesInput(List.of("dataset"))).get();
    verifySearchedEntityNames(client, List.of(Constants.DATASET_ENTITY_NAME));
  }

  @Test
  public void testUnsupportedEntityTypeNameIsRejected() throws Exception {
    final EntityClient client = initMockEntityClient();
    assertThrows(
        ValidationException.class,
        () -> versionsSearch(client, PLUGIN_VERSION_SET_URN, namesInput(List.of("notAType"))));
    Mockito.verifyNoInteractions(client);
  }

  @Test
  public void testStockTypeVersionSetWithoutTypesSearchesItsType() throws Exception {
    final EntityClient client = initMockEntityClient();
    versionsSearch(client, VERSION_SET_URN, namesInput(null)).get();
    verifySearchedEntityNames(client, List.of(Constants.DATASET_ENTITY_NAME));
  }

  private static java.util.concurrent.CompletableFuture<SearchResults> versionsSearch(
      final EntityClient client,
      final String versionSetUrn,
      final SearchAcrossEntitiesInput input) {
    final QueryContext context = pluginRegistryContext();
    final DataFetchingEnvironment env = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(env.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(env.getContext()).thenReturn(context);
    final VersionSet versionSet = new VersionSet();
    versionSet.setUrn(versionSetUrn);
    Mockito.when(env.getSource()).thenReturn(versionSet);
    return new VersionsSearchResolver(client, Mockito.mock(ViewService.class)).get(env);
  }

  private static SearchAcrossEntitiesInput namesInput(final List<String> entityTypeNames) {
    final SearchAcrossEntitiesInput input = new SearchAcrossEntitiesInput();
    input.setQuery("*");
    input.setStart(0);
    input.setCount(10);
    input.setEntityTypeNames(entityTypeNames);
    return input;
  }

  /** The stock registry, plus a type a model plugin defines. */
  private static QueryContext pluginRegistryContext() {
    final QueryContext context = getMockAllowContext();
    final OperationContext operationContext = Mockito.spy(context.getOperationContext());
    final EntityRegistry registry = Mockito.spy(operationContext.getEntityRegistry());
    final PartialEntitySpec pluginSpec = Mockito.mock(PartialEntitySpec.class);
    Mockito.when(pluginSpec.getName()).thenReturn("pluginThing");
    Mockito.doReturn(Optional.of(pluginSpec)).when(registry).findEntitySpec("pluginThing");
    Mockito.when(operationContext.getEntityRegistry()).thenReturn(registry);
    Mockito.when(context.getOperationContext()).thenReturn(operationContext);
    return context;
  }

  private static void verifySearchedEntityNames(
      final EntityClient client, final List<String> entityNames) throws Exception {
    Mockito.verify(client, Mockito.times(1))
        .searchAcrossEntities(
            any(OperationContext.class),
            Mockito.eq(entityNames),
            anyString(),
            any(Filter.class),
            anyInt(),
            anyInt(),
            anyList());
  }

  private static EntityClient initMockEntityClient(final Urn... hits) throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);

    final SearchEntityArray entities = new SearchEntityArray();
    for (final Urn hit : hits) {
      entities.add(new SearchEntity().setEntity(hit));
    }
    SearchResult result =
        new SearchResult()
            .setEntities(entities)
            .setNumEntities(hits.length)
            .setFrom(0)
            .setPageSize(0)
            .setMetadata(new SearchResultMetadata());

    Mockito.when(
            client.searchAcrossEntities(
                any(OperationContext.class),
                any(),
                Mockito.anyString(),
                any(Filter.class),
                Mockito.anyInt(),
                Mockito.anyInt(),
                anyList(),
                anyList()))
        .thenReturn(result);

    Mockito.when(
            client.searchAcrossEntities(
                any(OperationContext.class),
                any(),
                anyString(),
                any(Filter.class),
                anyInt(),
                anyInt(),
                anyList()))
        .thenReturn(result);

    return client;
  }
}

package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.DataHubViewType;
import com.linkedin.datahub.graphql.generated.ListSearchTemplatesInput;
import com.linkedin.datahub.graphql.generated.ListSearchTemplatesResult;
import com.linkedin.datahub.graphql.generated.SearchTemplate;
import com.linkedin.datahub.graphql.generated.SearchTemplateType;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateProperties;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

public class ListSearchTemplatesResolverTest {

  private static final String ACTOR = "urn:li:corpuser:test";
  // A system template by editable: false, not by its name
  private static final Urn SYSTEM = UrnUtils.getUrn("urn:li:searchTemplate:locked");
  private static final Urn MINE = UrnUtils.getUrn("urn:li:searchTemplate:mine");
  private static final Urn SHARED = UrnUtils.getUrn("urn:li:searchTemplate:shared");
  private static final Urn GONE = UrnUtils.getUrn("urn:li:searchTemplate:gone");
  private static final OperationContext SYSTEM_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  @Test
  public void testGlobalViewMatchesGlobalAndSystemTemplatesOnly() {
    Filter filter = ListSearchTemplatesResolver.buildFilters(DataHubViewType.GLOBAL, ACTOR);

    assertEquals(clauses(filter), Set.of("type=GLOBAL", "!exists(type)", "editable=false"));
  }

  @Test
  public void testPersonalViewAlsoMatchesTheCallersPersonalTemplates() {
    Filter filter = ListSearchTemplatesResolver.buildFilters(DataHubViewType.PERSONAL, ACTOR);

    assertEquals(
        clauses(filter),
        Set.of("type=GLOBAL", "!exists(type)", "editable=false", "type=PERSONAL&owners=" + ACTOR));
  }

  @Test
  public void testListsInSearchOrderAndSkipsATemplateWhosePropertiesAreGone() throws Exception {
    EntityClient client = mock(EntityClient.class);
    when(client.search(
            any(),
            eq(SEARCH_TEMPLATE_ENTITY_NAME),
            eq("ranking"),
            any(),
            any(),
            anyInt(),
            anyInt()))
        .thenReturn(searchResult(SHARED, GONE, SYSTEM, MINE));
    Map<Urn, EntityResponse> stored = new HashMap<>();
    stored.put(SHARED, response(SHARED, properties("Shared", null)));
    stored.put(SYSTEM, response(SYSTEM, system("Fulltext")));
    stored.put(
        MINE,
        response(
            MINE, properties("Mine", com.linkedin.search.template.SearchTemplateType.PERSONAL)));
    when(client.batchGetV2(any(), eq(SEARCH_TEMPLATE_ENTITY_NAME), any(), any()))
        .thenReturn(stored);

    ListSearchTemplatesResult result =
        new ListSearchTemplatesResolver(client, SYSTEM_CONTEXT)
            .get(
                environment(
                    getMockAllowContext(ACTOR),
                    new ListSearchTemplatesInput(0, 20, " ranking ", DataHubViewType.PERSONAL)))
            .join();

    List<SearchTemplate> templates = result.getSearchTemplates();
    assertEquals(
        templates.stream().map(SearchTemplate::getUrn).collect(Collectors.toList()),
        List.of(SHARED.toString(), SYSTEM.toString(), MINE.toString()));
    assertEquals(result.getCount(), 3);
    assertEquals(result.getTotal(), 4);
    assertFalse(templates.get(0).getSystem());
    assertEquals(templates.get(0).getType(), SearchTemplateType.GLOBAL);
    assertTrue(templates.get(1).getSystem());
    assertEquals(templates.get(2).getType(), SearchTemplateType.PERSONAL);
  }

  @Test
  public void testSortsTheFullListByNameAndAQueryByRelevance() throws Exception {
    EntityClient client = mock(EntityClient.class);
    when(client.search(any(), any(), any(), any(), any(), anyInt(), anyInt()))
        .thenReturn(searchResult());
    ListSearchTemplatesResolver resolver = new ListSearchTemplatesResolver(client, SYSTEM_CONTEXT);

    resolver
        .get(
            environment(
                getMockAllowContext(ACTOR),
                new ListSearchTemplatesInput(null, null, null, DataHubViewType.GLOBAL)))
        .join();
    resolver
        .get(
            environment(
                getMockAllowContext(ACTOR),
                new ListSearchTemplatesInput(null, null, "orders", DataHubViewType.GLOBAL)))
        .join();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<SortCriterion>> sorts = ArgumentCaptor.forClass(List.class);
    ArgumentCaptor<String> queries = ArgumentCaptor.forClass(String.class);
    verify(client, org.mockito.Mockito.times(2))
        .search(any(), any(), queries.capture(), any(), sorts.capture(), eq(0), eq(20));
    assertEquals(queries.getAllValues(), List.of("*", "orders"));
    assertEquals(sorts.getAllValues().get(0).get(0).getField(), "name");
    assertTrue(sorts.getAllValues().get(1).isEmpty());
  }

  @Test
  public void testGetReturnsNullForAMissingTemplateOrAnotherEntityType() throws Exception {
    EntityClient client = mock(EntityClient.class);
    when(client.batchGetV2(any(), eq(SEARCH_TEMPLATE_ENTITY_NAME), any(), any()))
        .thenReturn(Map.of());
    GetSearchTemplateResolver resolver = new GetSearchTemplateResolver(client);

    assertNull(resolver.get(urnEnvironment(getMockAllowContext(ACTOR), MINE.toString())).join());
    assertNull(
        resolver.get(urnEnvironment(getMockAllowContext(ACTOR), "urn:li:dataHubView:mine")).join());
  }

  @Test
  public void testGetMapsAStoredTemplate() throws Exception {
    EntityClient client = mock(EntityClient.class);
    when(client.batchGetV2(any(), eq(SEARCH_TEMPLATE_ENTITY_NAME), any(), any()))
        .thenReturn(
            Map.of(SHARED, response(SHARED, properties("Shared", null).setDescription("d"))));

    SearchTemplate template =
        new GetSearchTemplateResolver(client)
            .get(urnEnvironment(getMockAllowContext(ACTOR), SHARED.toString()))
            .join();

    assertEquals(template.getName(), "Shared");
    assertEquals(template.getDescription(), "d");
    assertEquals(template.getType(), SearchTemplateType.GLOBAL);
  }

  @Test
  public void testListLeavesOutAnUnreadableTemplateButNotASystemOne() throws Exception {
    EntityClient client = mock(EntityClient.class);
    when(client.search(any(), any(), any(), any(), any(), anyInt(), anyInt()))
        .thenReturn(searchResult(SHARED, SYSTEM));
    when(client.batchGetV2(eq(SYSTEM_CONTEXT), eq(SEARCH_TEMPLATE_ENTITY_NAME), any(), any()))
        .thenReturn(
            Map.of(
                SHARED, response(SHARED, properties("Shared", null)),
                SYSTEM, response(SYSTEM, system("Fulltext"))));

    ListSearchTemplatesResult result =
        new ListSearchTemplatesResolver(client, SYSTEM_CONTEXT)
            .get(
                environment(
                    viewDeniedContext(),
                    new ListSearchTemplatesInput(null, null, null, DataHubViewType.GLOBAL)))
            .join();

    assertEquals(
        result.getSearchTemplates().stream()
            .map(SearchTemplate::getUrn)
            .collect(Collectors.toList()),
        List.of(SYSTEM.toString()));
    assertEquals(result.getCount(), 1);
    assertEquals(result.getTotal(), 2);
  }

  @Test
  public void testGetHidesAnUnreadableTemplateButNotASystemOne() throws Exception {
    EntityClient client = mock(EntityClient.class);
    when(client.batchGetV2(any(), eq(SEARCH_TEMPLATE_ENTITY_NAME), eq(Set.of(SHARED)), any()))
        .thenReturn(Map.of(SHARED, response(SHARED, properties("Shared", null))));
    when(client.batchGetV2(any(), eq(SEARCH_TEMPLATE_ENTITY_NAME), eq(Set.of(SYSTEM)), any()))
        .thenReturn(Map.of(SYSTEM, response(SYSTEM, system("Fulltext"))));
    GetSearchTemplateResolver resolver = new GetSearchTemplateResolver(client);
    QueryContext denied = viewDeniedContext();

    assertNull(resolver.get(urnEnvironment(denied, SHARED.toString())).join());
    SearchTemplate shipped = resolver.get(urnEnvironment(denied, SYSTEM.toString())).join();
    assertEquals(shipped.getUrn(), SYSTEM.toString());
    assertTrue(shipped.getSystem());
  }

  @Test
  public void testGetRejectsAMalformedUrn() {
    GetSearchTemplateResolver resolver = new GetSearchTemplateResolver(mock(EntityClient.class));

    CompletionException e =
        expectThrows(
            CompletionException.class,
            () -> resolver.get(urnEnvironment(getMockAllowContext(ACTOR), "not a urn")).join());

    assertTrue(e.getCause() instanceof IllegalArgumentException);
  }

  @Test
  public void testMapperTreatsANotEditableTemplateAsGlobalSystem() {
    SearchTemplate template =
        SearchTemplateMapper.map(
            SHARED,
            properties("Locked", com.linkedin.search.template.SearchTemplateType.PERSONAL)
                .setEditable(false));

    assertTrue(template.getSystem());
    assertEquals(template.getType(), SearchTemplateType.GLOBAL);
  }

  /** Each OR branch as its criteria joined by &, with ! or != for a negated criterion. */
  private static Set<String> clauses(Filter filter) {
    return filter.getOr().stream()
        .map(ConjunctiveCriterion::getAnd)
        .map(
            and ->
                and.stream()
                    .map(ListSearchTemplatesResolverTest::clause)
                    .collect(Collectors.joining("&")))
        .collect(Collectors.toSet());
  }

  private static String clause(Criterion criterion) {
    if (criterion.getCondition() == Condition.EXISTS) {
      return (criterion.isNegated() ? "!" : "") + "exists(" + criterion.getField() + ")";
    }
    return criterion.getField()
        + (criterion.isNegated() ? "!=" : "=")
        + String.join(",", criterion.getValues());
  }

  private static SearchTemplateProperties properties(
      String name, com.linkedin.search.template.SearchTemplateType type) {
    SearchTemplateProperties properties =
        new SearchTemplateProperties()
            .setName(name)
            .setDialect(SearchTemplateDialect.ELASTICSEARCH);
    if (type != null) {
      properties.setType(type);
    }
    return properties;
  }

  private static SearchTemplateProperties system(String name) {
    return properties(name, null).setEditable(false);
  }

  private static EntityResponse response(Urn urn, SearchTemplateProperties properties) {
    return new EntityResponse()
        .setUrn(urn)
        .setEntityName(SEARCH_TEMPLATE_ENTITY_NAME)
        .setAspects(
            new EnvelopedAspectMap(
                Map.of(
                    SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME,
                    new EnvelopedAspect().setValue(new Aspect(properties.data())))));
  }

  private static SearchResult searchResult(Urn... urns) {
    SearchEntityArray entities = new SearchEntityArray();
    for (Urn urn : urns) {
      entities.add(new SearchEntity().setEntity(urn));
    }
    return new SearchResult()
        .setFrom(0)
        .setPageSize(urns.length)
        .setNumEntities(urns.length)
        .setEntities(entities);
  }

  private static DataFetchingEnvironment environment(
      QueryContext context, ListSearchTemplatesInput input) {
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("input"))).thenReturn(input);
    when(environment.getContext()).thenReturn(context);
    return environment;
  }

  private static DataFetchingEnvironment urnEnvironment(QueryContext context, String urn) {
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("urn"))).thenReturn(urn);
    when(environment.getContext()).thenReturn(context);
    return environment;
  }

  /** A user session with view authorization on that may read nothing. */
  private static QueryContext viewDeniedContext() {
    Authorizer denyAll = mock(Authorizer.class);
    when(denyAll.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation ->
                new AuthorizationResult(
                    invocation.getArgument(0), AuthorizationResult.Type.DENY, ""));
    OperationContext systemContext =
        TestOperationContexts.systemContext(
            () ->
                OperationContextConfig.builder()
                    .viewAuthorizationConfiguration(
                        ViewAuthorizationConfiguration.builder().enabled(true).build())
                    .build(),
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    OperationContext session =
        systemContext.asSession(
            RequestContext.TEST,
            denyAll,
            new Authentication(new Actor(ActorType.USER, UrnUtils.getUrn(ACTOR).getId()), "creds"));
    QueryContext context = mock(QueryContext.class);
    when(context.getActorUrn()).thenReturn(ACTOR);
    when(context.getOperationContext()).thenReturn(session);
    return context;
  }
}

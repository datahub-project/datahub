package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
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
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.generated.SearchTemplate;
import com.linkedin.datahub.graphql.generated.SearchTemplateType;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateProperties;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.concurrent.CompletionException;
import org.testng.annotations.Test;

public class GetSearchTemplateResolverTest {

  private static final String ACTOR = "urn:li:corpuser:test";
  private static final Urn SYSTEM = UrnUtils.getUrn("urn:li:searchTemplate:locked");
  private static final Urn SHARED = UrnUtils.getUrn("urn:li:searchTemplate:shared");
  private static final Urn MISSING = UrnUtils.getUrn("urn:li:searchTemplate:missing");
  private static final OperationContext SYSTEM_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  @Test
  public void testASystemTemplateIsReturnedWithoutAGrant() {
    SearchTemplate template = get(stored(), viewAuthorization(false), SYSTEM);

    assertEquals(template.getUrn(), SYSTEM.toString());
    assertTrue(template.getSystem());
  }

  @Test
  public void testAnUnreadableTemplateIsRefusedWhetherOrNotItExists() {
    SearchTemplateService service = stored();

    assertRefused(service, SHARED);
    assertRefused(service, MISSING);
  }

  @Test
  public void testAReadableTemplateIsReturnedAndAMissingOneIsNull() {
    SearchTemplateService service = stored();
    QueryContext allowed = viewAuthorization(true);

    SearchTemplate shared = get(service, allowed, SHARED);
    assertEquals(shared.getName(), "Shared");
    assertEquals(shared.getDescription(), "d");
    assertEquals(shared.getType(), SearchTemplateType.GLOBAL);
    assertNull(get(service, allowed, MISSING));
  }

  @Test
  public void testWithViewAuthorizationOffNothingIsRefused() {
    SearchTemplateService service = stored();
    QueryContext context = getMockAllowContext(ACTOR);

    assertEquals(get(service, context, SHARED).getUrn(), SHARED.toString());
    assertNull(get(service, context, MISSING));
  }

  @Test
  public void testAnotherEntityTypeIsNullAndAMalformedUrnFails() {
    GetSearchTemplateResolver resolver = new GetSearchTemplateResolver(stored(), SYSTEM_CONTEXT);

    assertNull(
        resolver.get(environment(getMockAllowContext(ACTOR), "urn:li:dataHubView:mine")).join());
    CompletionException e =
        expectThrows(
            CompletionException.class,
            () -> resolver.get(environment(getMockAllowContext(ACTOR), "not a urn")).join());
    assertTrue(e.getCause() instanceof IllegalArgumentException);
  }

  private static void assertRefused(SearchTemplateService service, Urn urn) {
    CompletionException e =
        expectThrows(CompletionException.class, () -> get(service, viewAuthorization(false), urn));
    assertTrue(e.getCause() instanceof AuthorizationException, String.valueOf(e.getCause()));
  }

  private static SearchTemplate get(SearchTemplateService service, QueryContext context, Urn urn) {
    return new GetSearchTemplateResolver(service, SYSTEM_CONTEXT)
        .get(environment(context, urn.toString()))
        .join();
  }

  /** {@link #SYSTEM} stored not editable and {@link #SHARED} stored editable; nothing else. */
  private static SearchTemplateService stored() {
    SearchTemplateService service = mock(SearchTemplateService.class);
    when(service.getSearchTemplateProperties(eq(SYSTEM_CONTEXT), eq(SYSTEM)))
        .thenReturn(properties("Fulltext").setEditable(false));
    when(service.getSearchTemplateProperties(eq(SYSTEM_CONTEXT), eq(SHARED)))
        .thenReturn(properties("Shared").setDescription("d"));
    when(service.getSearchTemplateProperties(any(), eq(MISSING))).thenReturn(null);
    return service;
  }

  private static SearchTemplateProperties properties(String name) {
    return new SearchTemplateProperties()
        .setName(name)
        .setDialect(SearchTemplateDialect.ELASTICSEARCH);
  }

  private static DataFetchingEnvironment environment(QueryContext context, String urn) {
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("urn"))).thenReturn(urn);
    when(environment.getContext()).thenReturn(context);
    return environment;
  }

  /** A user session with view authorization on that may read everything or nothing. */
  private static QueryContext viewAuthorization(boolean allowed) {
    Authorizer authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation ->
                new AuthorizationResult(
                    invocation.getArgument(0),
                    allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                    ""));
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
            authorizer,
            new Authentication(new Actor(ActorType.USER, UrnUtils.getUrn(ACTOR).getId()), "creds"));
    QueryContext context = mock(QueryContext.class);
    when(context.getActorUrn()).thenReturn(ACTOR);
    when(context.getOperationContext()).thenReturn(session);
    return context;
  }
}

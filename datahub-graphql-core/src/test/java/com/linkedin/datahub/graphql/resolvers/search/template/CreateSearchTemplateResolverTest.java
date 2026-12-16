package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.ValidationException;
import com.linkedin.datahub.graphql.generated.CreateSearchTemplateInput;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.search.template.SearchTemplateType;
import graphql.schema.DataFetchingEnvironment;
import java.util.concurrent.CompletionException;
import org.testng.annotations.Test;

public class CreateSearchTemplateResolverTest {

  private static final String USER = "urn:li:corpuser:test";
  private static final Urn CREATED = UrnUtils.getUrn("urn:li:searchTemplate:generated-id");

  @Test
  public void testAnyUserCreatesPersonal() throws Exception {
    SearchTemplateService service = mock(SearchTemplateService.class);
    when(service.createSearchTemplate(any(), any(), any())).thenReturn(CREATED);

    String urn =
        new CreateSearchTemplateResolver(service)
            .get(
                environment(
                    getMockDenyContext(USER),
                    com.linkedin.datahub.graphql.generated.SearchTemplateType.PERSONAL,
                    "{\"name\": \"My template\"}"))
            .get();

    assertEquals(urn, CREATED.toString());
    verify(service)
        .createSearchTemplate(
            any(),
            eq(SearchTemplateType.PERSONAL),
            argThat(properties -> "My template".equals(properties.getName())));
  }

  @Test
  public void testGlobalWithoutPrivilegeIsDenied() throws Exception {
    SearchTemplateService service = mock(SearchTemplateService.class);

    CompletionException e =
        expectThrows(
            CompletionException.class,
            () ->
                new CreateSearchTemplateResolver(service)
                    .get(
                        environment(
                            getMockDenyContext(USER),
                            com.linkedin.datahub.graphql.generated.SearchTemplateType.GLOBAL,
                            "{\"name\": \"My template\"}"))
                    .join());

    assertTrue(e.getCause() instanceof AuthorizationException);
    verify(service, never()).createSearchTemplate(any(), any(), any());
  }

  @Test
  public void testMalformedJsonIsRejected() throws Exception {
    SearchTemplateService service = mock(SearchTemplateService.class);

    CompletionException e =
        expectThrows(
            CompletionException.class,
            () ->
                new CreateSearchTemplateResolver(service)
                    .get(
                        environment(
                            getMockDenyContext(USER),
                            com.linkedin.datahub.graphql.generated.SearchTemplateType.PERSONAL,
                            "not json"))
                    .join());

    assertTrue(e.getCause() instanceof ValidationException);
    verify(service, never()).createSearchTemplate(any(), any(), any());
  }

  private static DataFetchingEnvironment environment(
      QueryContext context,
      com.linkedin.datahub.graphql.generated.SearchTemplateType type,
      String properties) {
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("input")))
        .thenReturn(new CreateSearchTemplateInput(type, properties));
    when(environment.getContext()).thenReturn(context);
    return environment;
  }
}

package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.ValidationException;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.concurrent.CompletionException;
import org.testng.annotations.Test;

public class DeleteSearchTemplateResolverTest {

  private static final Urn OWNER = UrnUtils.getUrn("urn:li:corpuser:owner");
  private static final Urn OTHER = UrnUtils.getUrn("urn:li:corpuser:other");
  private static final Urn TEMPLATE = UrnUtils.getUrn("urn:li:searchTemplate:my-template");
  private static final Urn SYSTEM_TEMPLATE =
      UrnUtils.getUrn(Constants.SEARCH_TEMPLATE_FULLTEXT_URN);
  private static final OperationContext SYSTEM_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  @Test
  public void testOwnerDeletesPersonal() throws Exception {
    SearchTemplateService service = templateOwnedByOwner(TEMPLATE, SearchTemplateType.PERSONAL);

    assertTrue(
        resolver(service)
            .get(environment(getMockDenyContext(OWNER.toString()), TEMPLATE.toString()))
            .get());

    verify(service).deleteSearchTemplate(any(), eq(TEMPLATE));
  }

  @Test
  public void testNonOwnerWithoutPrivilegeIsDenied() throws Exception {
    SearchTemplateService service = templateOwnedByOwner(TEMPLATE, SearchTemplateType.GLOBAL);

    assertDenied(service, getMockDenyContext(OTHER.toString()), TEMPLATE);
  }

  @Test
  public void testSystemTemplateIsDenied() throws Exception {
    SearchTemplateService service =
        templateOwnedByOwner(SYSTEM_TEMPLATE, SearchTemplateType.GLOBAL);
    when(service.getSearchTemplateProperties(any(), eq(SYSTEM_TEMPLATE)))
        .thenReturn(
            new SearchTemplateProperties()
                .setName("Fulltext")
                .setType(SearchTemplateType.GLOBAL)
                .setEditable(false));

    assertDenied(service, getMockAllowContext(OWNER.toString()), SYSTEM_TEMPLATE);
  }

  @Test
  public void testUrnOfAnotherEntityTypeIsABadRequest() throws Exception {
    SearchTemplateService service = templateOwnedByOwner(TEMPLATE, SearchTemplateType.PERSONAL);

    CompletionException e =
        expectThrows(
            CompletionException.class,
            () ->
                resolver(service)
                    .get(
                        environment(
                            getMockAllowContext(OWNER.toString()), "urn:li:dataHubView:my-view"))
                    .join());

    assertTrue(e.getCause() instanceof ValidationException);
    verify(service, never()).deleteSearchTemplate(any(), any());
  }

  private static DeleteSearchTemplateResolver resolver(SearchTemplateService service) {
    return new DeleteSearchTemplateResolver(service, SYSTEM_CONTEXT);
  }

  private static void assertDenied(SearchTemplateService service, QueryContext context, Urn urn)
      throws Exception {
    CompletionException e =
        expectThrows(
            CompletionException.class,
            () -> resolver(service).get(environment(context, urn.toString())).join());

    assertTrue(e.getCause() instanceof AuthorizationException);
    verify(service, never()).deleteSearchTemplate(any(), any());
  }

  private static SearchTemplateService templateOwnedByOwner(Urn urn, SearchTemplateType type) {
    SearchTemplateService service = mock(SearchTemplateService.class);
    when(service.getSearchTemplateProperties(any(), eq(urn)))
        .thenReturn(new SearchTemplateProperties().setName("My template").setType(type));
    when(service.getSearchTemplateOwnership(any(), eq(urn)))
        .thenReturn(
            new Ownership()
                .setOwners(
                    new OwnerArray(
                        new Owner().setOwner(OWNER).setType(OwnershipType.TECHNICAL_OWNER))));
    return service;
  }

  private static DataFetchingEnvironment environment(QueryContext context, String urn) {
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("urn"))).thenReturn(urn);
    when(environment.getContext()).thenReturn(context);
    return environment;
  }
}

package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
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
import com.linkedin.datahub.graphql.generated.UpdateSearchTemplateInput;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.concurrent.CompletionException;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class UpdateSearchTemplateResolverTest {

  private static final Urn OWNER = UrnUtils.getUrn("urn:li:corpuser:owner");
  private static final Urn OTHER = UrnUtils.getUrn("urn:li:corpuser:other");
  private static final Urn TEMPLATE = UrnUtils.getUrn("urn:li:searchTemplate:my-template");
  private static final OperationContext SYSTEM_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  @Test
  public void testOwnerUpdatesPersonal() throws Exception {
    SearchTemplateService service = personalTemplateOwnedByOwner();

    String urn =
        resolver(service)
            .get(environment(getMockDenyContext(OWNER.toString()), "{\"name\": \"Renamed\"}", null))
            .get();

    assertEquals(urn, TEMPLATE.toString());
    verify(service)
        .updateSearchTemplate(
            any(),
            eq(TEMPLATE),
            argThat(properties -> "Renamed".equals(properties.getName())),
            isNull());
  }

  @Test
  public void testOwnerWithPrivilegeMakesGlobalOnOneRead() throws Exception {
    SearchTemplateService service = personalTemplateOwnedByOwner();

    resolver(service)
        .get(
            environment(
                getMockAllowContext(OWNER.toString()),
                "{\"name\": \"Renamed\"}",
                com.linkedin.datahub.graphql.generated.SearchTemplateType.GLOBAL))
        .get();

    verify(service).updateSearchTemplate(any(), eq(TEMPLATE), any(), eq(SearchTemplateType.GLOBAL));
    verify(service, times(1)).getSearchTemplateProperties(any(), eq(TEMPLATE));
  }

  @Test
  public void testNonOwnerIsDeniedEvenWithPrivilege() throws Exception {
    SearchTemplateService service = personalTemplateOwnedByOwner();

    CompletionException e =
        expectThrows(
            CompletionException.class,
            () ->
                resolver(service)
                    .get(
                        environment(
                            getMockAllowContext(OTHER.toString()), "{\"name\": \"Renamed\"}", null))
                    .join());

    assertTrue(e.getCause() instanceof AuthorizationException);
    verify(service, never()).updateSearchTemplate(any(), any(), any(), any());
  }

  @Test
  public void testMakeGlobalWithoutPrivilegeIsDenied() throws Exception {
    SearchTemplateService service = personalTemplateOwnedByOwner();

    CompletionException e =
        expectThrows(
            CompletionException.class,
            () ->
                resolver(service)
                    .get(
                        environment(
                            getMockDenyContext(OWNER.toString()),
                            "{\"name\": \"Renamed\"}",
                            com.linkedin.datahub.graphql.generated.SearchTemplateType.GLOBAL))
                    .join());

    assertTrue(e.getCause() instanceof AuthorizationException);
    verify(service, never()).updateSearchTemplate(any(), any(), any(), any());
  }

  @Test
  public void testMalformedUrnIsABadRequest() throws Exception {
    SearchTemplateService service = personalTemplateOwnedByOwner();

    CompletionException e =
        expectThrows(
            CompletionException.class,
            () ->
                resolver(service)
                    .get(
                        environment(
                            getMockAllowContext(OWNER.toString()),
                            "not a urn",
                            "{\"name\": \"Renamed\"}",
                            null))
                    .join());

    assertTrue(e.getCause() instanceof IllegalArgumentException);
    verify(service, never()).updateSearchTemplate(any(), any(), any(), any());
  }

  private static UpdateSearchTemplateResolver resolver(SearchTemplateService service) {
    return new UpdateSearchTemplateResolver(service, SYSTEM_CONTEXT);
  }

  private static SearchTemplateService personalTemplateOwnedByOwner() {
    SearchTemplateService service = mock(SearchTemplateService.class);
    when(service.getSearchTemplateProperties(any(), eq(TEMPLATE)))
        .thenReturn(
            new SearchTemplateProperties()
                .setName("My template")
                .setType(SearchTemplateType.PERSONAL));
    when(service.getSearchTemplateOwnership(any(), eq(TEMPLATE)))
        .thenReturn(
            new Ownership()
                .setOwners(
                    new OwnerArray(
                        new Owner().setOwner(OWNER).setType(OwnershipType.TECHNICAL_OWNER))));
    return service;
  }

  private static DataFetchingEnvironment environment(
      QueryContext context,
      String properties,
      @Nullable com.linkedin.datahub.graphql.generated.SearchTemplateType type) {
    return environment(context, TEMPLATE.toString(), properties, type);
  }

  private static DataFetchingEnvironment environment(
      QueryContext context,
      String urn,
      String properties,
      @Nullable com.linkedin.datahub.graphql.generated.SearchTemplateType type) {
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("urn"))).thenReturn(urn);
    when(environment.getArgument(eq("input")))
        .thenReturn(new UpdateSearchTemplateInput(properties, type));
    when(environment.getContext()).thenReturn(context);
    return environment;
  }
}

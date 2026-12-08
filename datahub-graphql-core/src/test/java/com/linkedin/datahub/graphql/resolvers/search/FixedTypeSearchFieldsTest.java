package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertThrows;

import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.ValidationException;
import com.linkedin.datahub.graphql.generated.ScrollAcrossEntitiesInput;
import com.linkedin.datahub.graphql.generated.SearchAcrossEntitiesInput;
import com.linkedin.datahub.graphql.resolvers.glossary.GlossaryChildrenSearchResolver;
import com.linkedin.datahub.graphql.resolvers.marketplace.DataProductChildrenResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.ListSemanticModelEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.MetricChildMetricsResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.SemanticModelMetricsResolver;
import com.linkedin.datahub.graphql.resolvers.siblings.SiblingsSearchResolver;
import com.linkedin.datahub.graphql.resolvers.user.SearchUsersResolver;
import com.linkedin.datahub.graphql.resolvers.versioning.VersionsSearchResolver;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.service.FormService;
import com.linkedin.metadata.service.ViewService;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.function.BiFunction;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Fields that share the search inputs but search a fixed set of entity types reject {@code
 * entityTypeNames} instead of ignoring it.
 */
public class FixedTypeSearchFieldsTest {

  @DataProvider(name = "fixedTypeFields")
  public Object[][] fixedTypeFields() {
    return new Object[][] {
      {
        "searchUsers",
        field((c, v) -> new SearchUsersResolver(c, v, mock(FormService.class))),
        searchInput()
      },
      {"versionsSearch", field(VersionsSearchResolver::new), searchInput()},
      {
        "SemanticModel.entities",
        field((c, v) -> new ListSemanticModelEntitiesResolver(c)),
        searchInput()
      },
      {"siblingsSearch", field((c, v) -> new SiblingsSearchResolver(c, v, null)), scrollInput()},
      {"glossaryChildrenSearch", field(GlossaryChildrenSearchResolver::new), scrollInput()},
      {"childDataProducts", field(DataProductChildrenResolver::new), scrollInput()},
      {"childMetrics", field(MetricChildMetricsResolver::new), scrollInput()},
      {"SemanticModel.metrics", field(SemanticModelMetricsResolver::new), scrollInput()},
    };
  }

  @Test(dataProvider = "fixedTypeFields")
  public void testRejectsEntityTypeNames(
      final String fieldName,
      final BiFunction<EntityClient, ViewService, DataFetcher<?>> resolverFactory,
      final Object input)
      throws Exception {
    final EntityClient entityClient = mock(EntityClient.class);
    final DataFetcher<?> resolver = resolverFactory.apply(entityClient, mock(ViewService.class));
    final QueryContext context = getMockAllowContext();
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("input"))).thenReturn(input);
    when(environment.getArgument(eq("urn"))).thenReturn("urn:li:semanticModel:test");
    when(environment.getContext()).thenReturn(context);

    assertThrows(ValidationException.class, () -> resolver.get(environment));
    verifyNoInteractions(entityClient);
  }

  private static SearchAcrossEntitiesInput searchInput() {
    final SearchAcrossEntitiesInput input = new SearchAcrossEntitiesInput();
    input.setQuery("*");
    input.setEntityTypeNames(List.of("dataset"));
    return input;
  }

  private static ScrollAcrossEntitiesInput scrollInput() {
    final ScrollAcrossEntitiesInput input = new ScrollAcrossEntitiesInput();
    input.setQuery("*");
    input.setEntityTypeNames(List.of("dataset"));
    return input;
  }

  private static BiFunction<EntityClient, ViewService, DataFetcher<?>> field(
      final BiFunction<EntityClient, ViewService, DataFetcher<?>> factory) {
    return factory;
  }
}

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
      {"searchUsers", field((c, v) -> new SearchUsersResolver(c, v, mock(FormService.class)))},
      {"versionsSearch", field(VersionsSearchResolver::new)},
      {"SemanticModel.entities", field((c, v) -> new ListSemanticModelEntitiesResolver(c))},
      {"siblingsSearch", field((c, v) -> new SiblingsSearchResolver(c, v, null))},
      {"glossaryChildrenSearch", field(GlossaryChildrenSearchResolver::new)},
      {"childDataProducts", field(DataProductChildrenResolver::new)},
      {"childMetrics", field(MetricChildMetricsResolver::new)},
      {"SemanticModel.metrics", field(SemanticModelMetricsResolver::new)},
    };
  }

  @Test(dataProvider = "fixedTypeFields")
  public void testRejectsEntityTypeNames(
      final String fieldName,
      final BiFunction<EntityClient, ViewService, DataFetcher<?>> resolverFactory)
      throws Exception {
    final EntityClient entityClient = mock(EntityClient.class);
    final DataFetcher<?> resolver = resolverFactory.apply(entityClient, mock(ViewService.class));
    final boolean scroll =
        resolver instanceof SiblingsSearchResolver
            || resolver instanceof GlossaryChildrenSearchResolver
            || resolver instanceof DataProductChildrenResolver
            || resolver instanceof MetricChildMetricsResolver
            || resolver instanceof SemanticModelMetricsResolver;
    final Object input;
    if (scroll) {
      final ScrollAcrossEntitiesInput scrollInput = new ScrollAcrossEntitiesInput();
      scrollInput.setQuery("*");
      scrollInput.setEntityTypeNames(List.of("dataset"));
      input = scrollInput;
    } else {
      final SearchAcrossEntitiesInput searchInput = new SearchAcrossEntitiesInput();
      searchInput.setQuery("*");
      searchInput.setEntityTypeNames(List.of("dataset"));
      input = searchInput;
    }
    final QueryContext context = getMockAllowContext();
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("input"))).thenReturn(input);
    when(environment.getArgument(eq("urn"))).thenReturn("urn:li:semanticModel:test");
    when(environment.getContext()).thenReturn(context);

    assertThrows(ValidationException.class, () -> resolver.get(environment));
    verifyNoInteractions(entityClient);
  }

  private static BiFunction<EntityClient, ViewService, DataFetcher<?>> field(
      final BiFunction<EntityClient, ViewService, DataFetcher<?>> factory) {
    return factory;
  }
}

package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.generated.SearchTemplate;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;

/**
 * A search template by urn. A system template ({@code editable: false}) is returned to every
 * caller. Any other template the caller may not read is refused with an authorization error, as a
 * search with it is, whether or not it exists, so the error does not say which templates exist. A
 * template the caller may read but that does not exist, or a urn of another entity type, is null.
 * Shows the name of the template a View names.
 */
public class GetSearchTemplateResolver implements DataFetcher<CompletableFuture<SearchTemplate>> {

  private final SearchTemplateService searchTemplateService;
  private final OperationContext systemOperationContext;

  /**
   * @param systemOperationContext reads the template, so a system template is decided by its stored
   *     {@code editable} even when the caller's read of it would be refused
   */
  public GetSearchTemplateResolver(
      @Nonnull final SearchTemplateService searchTemplateService,
      @Nonnull final OperationContext systemOperationContext) {
    this.searchTemplateService =
        Objects.requireNonNull(searchTemplateService, "searchTemplateService must not be null");
    this.systemOperationContext =
        Objects.requireNonNull(systemOperationContext, "systemOperationContext must not be null");
  }

  @Override
  public CompletableFuture<SearchTemplate> get(final DataFetchingEnvironment environment) {
    final QueryContext context = environment.getContext();
    final String urnString = environment.getArgument("urn");

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final Urn urn = UrnUtils.requireUrn(urnString);
          if (!SEARCH_TEMPLATE_ENTITY_NAME.equals(urn.getEntityType())) {
            return null;
          }
          final SearchTemplateProperties properties;
          try {
            properties =
                searchTemplateService.getSearchTemplateProperties(systemOperationContext, urn);
          } catch (Exception e) {
            throw new RuntimeException("Failed to load search template " + urn, e);
          }
          if (properties != null && SearchTemplateWriteRules.isSystem(properties)) {
            return SearchTemplateMapper.map(urn, properties);
          }
          if (!AuthorizationUtils.canView(context.getOperationContext(), urn)) {
            throw new AuthorizationException("Unauthorized to read search template " + urn + ".");
          }
          return properties == null ? null : SearchTemplateMapper.map(urn, properties);
        },
        this.getClass().getSimpleName(),
        "get");
  }
}

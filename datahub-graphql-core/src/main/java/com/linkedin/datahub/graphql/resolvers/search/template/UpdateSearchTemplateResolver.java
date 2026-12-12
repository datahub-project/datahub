package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.generated.UpdateSearchTemplateInput;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Replaces the properties of a search template, optionally changing its type, and returns its urn.
 */
@Slf4j
public class UpdateSearchTemplateResolver implements DataFetcher<CompletableFuture<String>> {

  private final SearchTemplateService searchTemplateService;
  private final OperationContext systemOperationContext;

  public UpdateSearchTemplateResolver(
      @Nonnull final SearchTemplateService searchTemplateService,
      @Nonnull final OperationContext systemOperationContext) {
    this.searchTemplateService =
        Objects.requireNonNull(searchTemplateService, "searchTemplateService must not be null");
    this.systemOperationContext =
        Objects.requireNonNull(systemOperationContext, "systemOperationContext must not be null");
  }

  @Override
  public CompletableFuture<String> get(final DataFetchingEnvironment environment) throws Exception {
    final QueryContext context = environment.getContext();
    final String urnString = environment.getArgument("urn");
    final UpdateSearchTemplateInput input =
        bindArgument(environment.getArgument("input"), UpdateSearchTemplateInput.class);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final Urn urn = SearchTemplateUtils.requireSearchTemplateUrn(urnString);
          final SearchTemplateType newType =
              input.getType() != null ? SearchTemplateUtils.mapType(input.getType()) : null;
          if (!SearchTemplateUtils.canUpdateSearchTemplate(
              systemOperationContext, searchTemplateService, urn, newType, context)) {
            throw new AuthorizationException(SearchTemplateUtils.UNAUTHORIZED_TO_CHANGE);
          }
          final SearchTemplateProperties properties =
              SearchTemplateUtils.parseProperties(input.getProperties());
          try {
            searchTemplateService.updateSearchTemplate(
                context.getOperationContext(), urn, properties, newType);
            log.info("Updated search template {}", urn);
            return urn.toString();
          } catch (Exception e) {
            // The exception handler walks the causes, so a validation failure still reaches the
            // caller as such.
            throw new RuntimeException(
                String.format("Failed to update search template with urn %s", urn), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}

package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.generated.CreateSearchTemplateInput;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/** Creates a search template owned by the caller and returns its urn. */
@Slf4j
public class CreateSearchTemplateResolver implements DataFetcher<CompletableFuture<String>> {

  private final SearchTemplateService searchTemplateService;

  public CreateSearchTemplateResolver(@Nonnull final SearchTemplateService searchTemplateService) {
    this.searchTemplateService =
        Objects.requireNonNull(searchTemplateService, "searchTemplateService must not be null");
  }

  @Override
  public CompletableFuture<String> get(final DataFetchingEnvironment environment) throws Exception {
    final QueryContext context = environment.getContext();
    final CreateSearchTemplateInput input =
        bindArgument(environment.getArgument("input"), CreateSearchTemplateInput.class);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final SearchTemplateType type = SearchTemplateUtils.mapType(input.getType());
          if (!SearchTemplateUtils.canCreateSearchTemplate(type, context)) {
            throw new AuthorizationException(
                "Unauthorized to create a global search template: it requires the Manage Global"
                    + " Search Templates privilege. Please contact your DataHub administrator.");
          }
          final SearchTemplateProperties properties =
              SearchTemplateUtils.parseProperties(input.getProperties());
          try {
            final Urn urn =
                searchTemplateService.createSearchTemplate(
                    context.getOperationContext(), type, properties);
            log.info("Created search template {}", urn);
            return urn.toString();
          } catch (Exception e) {
            // The exception handler walks the causes, so a validation failure still reaches the
            // caller as such.
            throw new RuntimeException("Failed to create search template", e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}

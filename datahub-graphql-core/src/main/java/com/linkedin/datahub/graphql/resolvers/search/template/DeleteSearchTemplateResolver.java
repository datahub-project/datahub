package com.linkedin.datahub.graphql.resolvers.search.template;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.metadata.service.SearchTemplateService;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/** Hard deletes a search template. */
@Slf4j
public class DeleteSearchTemplateResolver implements DataFetcher<CompletableFuture<Boolean>> {

  private final SearchTemplateService searchTemplateService;
  private final OperationContext systemOperationContext;

  public DeleteSearchTemplateResolver(
      @Nonnull final SearchTemplateService searchTemplateService,
      @Nonnull final OperationContext systemOperationContext) {
    this.searchTemplateService =
        Objects.requireNonNull(searchTemplateService, "searchTemplateService must not be null");
    this.systemOperationContext =
        Objects.requireNonNull(systemOperationContext, "systemOperationContext must not be null");
  }

  @Override
  public CompletableFuture<Boolean> get(final DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final String urnString = environment.getArgument("urn");

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final Urn urn = SearchTemplateUtils.requireSearchTemplateUrn(urnString);
          if (!SearchTemplateUtils.canModifySearchTemplate(
              systemOperationContext, searchTemplateService, urn, null, context)) {
            throw new AuthorizationException(SearchTemplateUtils.UNAUTHORIZED_TO_CHANGE);
          }
          try {
            searchTemplateService.deleteSearchTemplate(context.getOperationContext(), urn);
            log.info("Deleted search template {}", urn);
            return true;
          } catch (Exception e) {
            // The exception handler walks the causes, so a validation failure still reaches the
            // caller as such.
            throw new RuntimeException(
                String.format("Failed to delete search template with urn %s", urn), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}

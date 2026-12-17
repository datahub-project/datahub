package com.linkedin.datahub.graphql.resolvers.view;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.*;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.generated.CreateViewInput;
import com.linkedin.datahub.graphql.generated.DataHubView;
import com.linkedin.datahub.graphql.generated.DataHubViewDefinition;
import com.linkedin.datahub.graphql.generated.DataHubViewFilter;
import com.linkedin.datahub.graphql.generated.FacetFilter;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.view.DataHubViewType;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/** Resolver responsible for updating a particular DataHub View */
@Slf4j
public class CreateViewResolver implements DataFetcher<CompletableFuture<DataHubView>> {

  private final ViewService _viewService;

  public CreateViewResolver(@Nonnull final ViewService viewService) {
    _viewService = Objects.requireNonNull(viewService);
  }

  @Override
  public CompletableFuture<DataHubView> get(final DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final CreateViewInput input =
        bindArgument(environment.getArgument("input"), CreateViewInput.class);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          if (ViewUtils.canCreateView(
              DataHubViewType.valueOf(input.getViewType().toString()), context)) {
            try {
              final com.linkedin.view.DataHubViewDefinition definition =
                  ViewUtils.mapDefinition(
                      input.getDefinition(), context.getOperationContext().getAspectRetriever());
              final Urn urn =
                  _viewService.createView(
                      context.getOperationContext(),
                      DataHubViewType.valueOf(input.getViewType().toString()),
                      input.getName(),
                      input.getDescription(),
                      definition,
                      System.currentTimeMillis());
              return createView(urn, input, definition);
            } catch (Exception e) {
              throw new RuntimeException(
                  String.format("Failed to create View with input: %s", input), e);
            }
          }
          throw new AuthorizationException(
              "Unauthorized to perform this action. Please contact your DataHub administrator.");
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private DataHubView createView(
      @Nonnull final Urn urn,
      @Nonnull final CreateViewInput input,
      @Nonnull final com.linkedin.view.DataHubViewDefinition definition) {
    final DataHubViewFilter.Builder filterBuilder = new DataHubViewFilter.Builder();

    if (input.getDefinition().getFilter().getJson() != null) {
      filterBuilder.setJson(input.getDefinition().getFilter().getJson());
    } else {
      // Legacy format fallback: operator + filters (for backward compatibility)
      if (input.getDefinition().getFilter().getOperator() != null) {
        filterBuilder.setOperator(input.getDefinition().getFilter().getOperator());
      }

      if (input.getDefinition().getFilter().getFilters() != null) {
        filterBuilder.setFilters(
            input.getDefinition().getFilter().getFilters().stream()
                .map(
                    filterInput ->
                        new FacetFilter(
                            filterInput.getField(),
                            filterInput.getCondition(),
                            filterInput.getValues(),
                            filterInput.getNegated()))
                .collect(Collectors.toList()));
      }
    }

    return new DataHubView.Builder()
        .setUrn(urn.toString())
        .setType(com.linkedin.datahub.graphql.generated.EntityType.DATAHUB_VIEW)
        .setViewType(input.getViewType())
        .setName(input.getName())
        .setDescription(input.getDescription())
        .setDefinition(
            new DataHubViewDefinition(
                input.getDefinition().getEntityTypes(),
                filterBuilder.build(),
                definition.hasSearchTemplate() ? definition.getSearchTemplate().toString() : null))
        .build();
  }
}

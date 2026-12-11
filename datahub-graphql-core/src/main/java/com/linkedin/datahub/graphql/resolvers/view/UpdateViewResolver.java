package com.linkedin.datahub.graphql.resolvers.view;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.*;

import com.datahub.authentication.Authentication;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.DataHubView;
import com.linkedin.datahub.graphql.generated.UpdateViewInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.types.view.DataHubViewMapper;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.service.ViewService;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/** Resolver responsible for updating a particular DataHub View */
@Slf4j
public class UpdateViewResolver implements DataFetcher<CompletableFuture<DataHubView>> {

  private static final Set<String> REQUIRED_ASPECTS =
      Set.of(com.linkedin.metadata.Constants.DATAHUB_VIEW_INFO_ASPECT_NAME);

  private final ViewService _viewService;

  public UpdateViewResolver(@Nonnull final ViewService viewService) {
    _viewService = Objects.requireNonNull(viewService, "viewService must not be null");
  }

  @Override
  public CompletableFuture<DataHubView> get(final DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final String urnStr = environment.getArgument("urn");
    final UpdateViewInput input =
        bindArgument(environment.getArgument("input"), UpdateViewInput.class);

    final Urn urn = Urn.createFromString(urnStr);
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            if (ViewUtils.canUpdateView(_viewService, urn, context)) {
              _viewService.updateView(
                  context.getOperationContext(),
                  urn,
                  input.getName(),
                  input.getDescription(),
                  ViewUtils.mapDefinition(
                      input.getDefinition(), context.getOperationContext().getAspectRetriever()),
                  System.currentTimeMillis());
              log.info(String.format("Successfully updated View %s with urn", urn));
              return getView(context, urn, context.getAuthentication());
            }
            throw new AuthorizationException(
                "Unauthorized to perform this action. Please contact your DataHub administrator.");
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to perform update against View with urn %s", urn), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private DataHubView getView(
      @Nullable QueryContext context,
      @Nonnull final Urn urn,
      @Nonnull final Authentication authentication) {
    return DataHubViewMapper.map(
        context,
        ReadAfterWriteUtils.resolveAfterWrite(
            context,
            WrittenEntity.withoutAspects(urn),
            REQUIRED_ASPECTS,
            REQUIRED_ASPECTS,
            _viewService::getViewEntityResponse));
  }
}

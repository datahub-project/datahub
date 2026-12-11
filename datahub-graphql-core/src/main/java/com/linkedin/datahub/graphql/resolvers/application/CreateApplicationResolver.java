package com.linkedin.datahub.graphql.resolvers.application;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.getQueryContext;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.Application;
import com.linkedin.datahub.graphql.generated.CreateApplicationInput;
import com.linkedin.datahub.graphql.generated.OwnerEntityType;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.OwnerUtils;
import com.linkedin.datahub.graphql.types.application.mappers.ApplicationMapper;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.service.ApplicationService;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
public class CreateApplicationResolver implements DataFetcher<CompletableFuture<Application>> {

  private static final Set<String> REQUIRED_ASPECTS =
      Set.of(com.linkedin.metadata.Constants.APPLICATION_PROPERTIES_ASPECT_NAME);

  private final ApplicationService applicationService;
  private final EntityService entityService;

  @Override
  public CompletableFuture<Application> get(final DataFetchingEnvironment environment)
      throws Exception {

    final QueryContext context = getQueryContext(environment);
    final CreateApplicationInput input =
        bindArgument(environment.getArgument("input"), CreateApplicationInput.class);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          if (!ApplicationAuthorizationUtils.canCreateApplications(context)) {
            throw new AuthorizationException(
                "Unauthorized to perform this action. Please contact your DataHub administrator.");
          }

          try {
            final Urn applicationUrn =
                applicationService.createApplication(
                    context.getOperationContext(),
                    input.getId(),
                    input.getProperties().getName(),
                    input.getProperties().getDescription());
            if (input.getDomainUrn() != null) {
              applicationService.setDomain(
                  context.getOperationContext(),
                  applicationUrn,
                  UrnUtils.getUrn(input.getDomainUrn()));
            }
            Boolean shouldAddCreatorAsOwner = input.getShouldAddCreatorAsOwner();
            if (shouldAddCreatorAsOwner == null || shouldAddCreatorAsOwner) {
              OwnerUtils.addCreatorAsOwner(
                  context, applicationUrn.toString(), OwnerEntityType.CORP_USER, entityService);
            }
            return ApplicationMapper.map(
                context,
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    WrittenEntity.withoutAspects(applicationUrn),
                    REQUIRED_ASPECTS,
                    REQUIRED_ASPECTS,
                    applicationService::getApplicationEntityResponse));
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to create a new Application from input %s", input), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}

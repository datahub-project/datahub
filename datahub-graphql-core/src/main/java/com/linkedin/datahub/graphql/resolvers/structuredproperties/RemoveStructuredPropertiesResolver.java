package com.linkedin.datahub.graphql.resolvers.structuredproperties;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.RemoveStructuredPropertiesInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.resolvers.assertion.AssertionUtils;
import com.linkedin.datahub.graphql.types.structuredproperty.StructuredPropertiesMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.patch.builder.StructuredPropertiesPatchBuilder;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

public class RemoveStructuredPropertiesResolver
    implements DataFetcher<
        CompletableFuture<com.linkedin.datahub.graphql.generated.StructuredProperties>> {

  private static final Set<String> STRUCTURED_PROPERTIES_ASPECTS =
      Set.of(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);

  private final EntityClient _entityClient;

  public RemoveStructuredPropertiesResolver(@Nonnull final EntityClient entityClient) {
    _entityClient = Objects.requireNonNull(entityClient, "entityClient must not be null");
  }

  @Override
  public CompletableFuture<com.linkedin.datahub.graphql.generated.StructuredProperties> get(
      final DataFetchingEnvironment environment) throws Exception {
    final QueryContext context = environment.getContext();

    final RemoveStructuredPropertiesInput input =
        bindArgument(environment.getArgument("input"), RemoveStructuredPropertiesInput.class);
    final Urn assetUrn = UrnUtils.getUrn(input.getAssetUrn());

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            // check authorization first
            final List<Urn> propertyUrns =
                input.getStructuredPropertyUrns().stream()
                    .map(UrnUtils::getUrn)
                    .collect(Collectors.toList());
            // An assertion is also editable through its assertee, as for the assertion mutations.
            if (!AuthorizationUtils.canEditStructuredProperties(assetUrn, context, propertyUrns)
                && !AssertionUtils.isAuthorizedToEditAssertionViaAssertee(
                    context, assetUrn, _entityClient)) {
              throw new AuthorizationException(
                  String.format(
                      "Not authorized to update properties on the given urn %s", assetUrn));
            }

            if (!_entityClient.exists(
                context.getOperationContext().withReadPreference(ReadPreference.PRIMARY),
                assetUrn)) {
              throw new RuntimeException(
                  String.format("Asset with provided urn %s does not exist", assetUrn));
            }

            // An empty input removes nothing. Return the current aspect instead of submitting a
            // patch, which would bump the version and reindex an asset the caller did not change.
            if (propertyUrns.isEmpty()) {
              return currentProperties(context, assetUrn);
            }

            StructuredPropertiesPatchBuilder patchBuilder =
                new StructuredPropertiesPatchBuilder().urn(assetUrn);

            input
                .getStructuredPropertyUrns()
                .forEach(
                    propertyUrn -> {
                      patchBuilder.removeProperty(UrnUtils.getUrn(propertyUrn));
                    });

            // ingest change proposal
            final MetadataChangeProposal structuredPropertiesProposal = patchBuilder.build();

            final WrittenEntity written =
                WrittenEntity.of(
                    assetUrn,
                    _entityClient.batchIngestProposalsReturningWritten(
                        context.getOperationContext(), List.of(structuredPropertiesProposal)));

            final EntityResponse response =
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    written,
                    STRUCTURED_PROPERTIES_ASPECTS,
                    STRUCTURED_PROPERTIES_ASPECTS,
                    (opContext, urn) -> {
                      try {
                        return _entityClient.getV2(
                            opContext,
                            urn.getEntityType(),
                            urn,
                            ImmutableSet.of(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME));
                      } catch (Exception e) {
                        throw new RuntimeException(
                            String.format("Failed to fetch structured properties from %s", urn), e);
                      }
                    });

            final StructuredProperties structuredProperties =
                new StructuredProperties(
                    response
                        .getAspects()
                        .get(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME)
                        .getValue()
                        .data());

            return StructuredPropertiesMapper.map(context, structuredProperties, assetUrn);
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to perform update against input %s", input), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private com.linkedin.datahub.graphql.generated.StructuredProperties currentProperties(
      QueryContext context, Urn assetUrn) throws Exception {
    EntityResponse response =
        _entityClient.getV2(
            context.getOperationContext(),
            assetUrn.getEntityType(),
            assetUrn,
            ImmutableSet.of(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME));
    StructuredProperties structuredProperties = new StructuredProperties();
    structuredProperties.setProperties(new StructuredPropertyValueAssignmentArray());
    if (response != null
        && response.getAspects() != null
        && response.getAspects().get(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME) != null) {
      structuredProperties =
          new StructuredProperties(
              response
                  .getAspects()
                  .get(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME)
                  .getValue()
                  .data());
    }
    return StructuredPropertiesMapper.map(context, structuredProperties, assetUrn);
  }
}

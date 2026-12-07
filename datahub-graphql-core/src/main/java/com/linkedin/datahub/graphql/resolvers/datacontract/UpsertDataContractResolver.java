package com.linkedin.datahub.graphql.resolvers.datacontract;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.*;
import static com.linkedin.datahub.graphql.resolvers.mutate.MutationUtils.*;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datacontract.DataContractProperties;
import com.linkedin.datacontract.DataContractState;
import com.linkedin.datacontract.DataContractStatus;
import com.linkedin.datacontract.DataQualityContract;
import com.linkedin.datacontract.DataQualityContractArray;
import com.linkedin.datacontract.FreshnessContract;
import com.linkedin.datacontract.FreshnessContractArray;
import com.linkedin.datacontract.SchemaContract;
import com.linkedin.datacontract.SchemaContractArray;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.DataContract;
import com.linkedin.datahub.graphql.generated.DataQualityContractInput;
import com.linkedin.datahub.graphql.generated.FreshnessContractInput;
import com.linkedin.datahub.graphql.generated.SchemaContractInput;
import com.linkedin.datahub.graphql.generated.UpsertDataContractInput;
import com.linkedin.datahub.graphql.types.datacontract.DataContractMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.metadata.key.DataContractKey;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class UpsertDataContractResolver implements DataFetcher<CompletableFuture<DataContract>> {

  private static final DataContractState DEFAULT_CONTRACT_STATE = DataContractState.ACTIVE;
  private final EntityClient _entityClient;
  private final GraphClient _graphClient;

  public UpsertDataContractResolver(
      final EntityClient entityClient, final GraphClient graphClient) {
    _entityClient = Objects.requireNonNull(entityClient, "entityClient cannot be null");
    _graphClient = Objects.requireNonNull(graphClient, "graphClient cannot be null");
  }

  @Override
  public CompletableFuture<DataContract> get(final DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final UpsertDataContractInput input =
        bindArgument(environment.getArgument("input"), UpsertDataContractInput.class);
    final Urn entityUrn = UrnUtils.getUrn(input.getEntityUrn());
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          if (DataContractUtils.canEditDataContract(context, entityUrn)) {

            // Verify that the provided contract, dataset, assertions all exist as valid entities.
            validateInput(entityUrn, input, context);

            // The contract the entity is shown with, so an edit never lands on another one.
            final EntityResponse existingContract = getEntityContract(entityUrn, context);

            final DataContractProperties newProperties = mapInputToProperties(entityUrn, input);
            final DataContractStatus newStatus = mapInputToStatus(input, existingContract);

            final Urn urn =
                existingContract != null
                    ? existingContract.getUrn()
                    : EntityKeyUtils.convertEntityKeyToUrn(
                        new DataContractKey()
                            .setId(
                                input.getId() != null
                                    ? input.getId()
                                    : UUID.randomUUID().toString()),
                        Constants.DATA_CONTRACT_ENTITY_NAME);

            final MetadataChangeProposal propertiesProposal =
                buildMetadataChangeProposalWithUrn(
                    urn, Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME, newProperties);

            final MetadataChangeProposal statusProposal =
                buildMetadataChangeProposalWithUrn(
                    urn, Constants.DATA_CONTRACT_STATUS_ASPECT_NAME, newStatus);

            final ImmutableList.Builder<MetadataChangeProposal> proposals =
                ImmutableList.<MetadataChangeProposal>builder()
                    .add(propertiesProposal, statusProposal);
            try {
              if (existingContract == null) {
                // A given id can name a soft-deleted contract; creating it brings it back,
                // keeping the rest of its status.
                final Status removed = softDeletedStatus(context, urn, entityUrn);
                if (removed != null) {
                  proposals.add(
                      buildMetadataChangeProposalWithUrn(
                          urn, Constants.STATUS_ASPECT_NAME, removed.setRemoved(false)));
                }
              }

              _entityClient.batchIngestProposals(
                  context.getOperationContext(), proposals.build(), false);

              //  Hydrate the contract entities based on the urns from step 1
              final EntityResponse entityResponse =
                  _entityClient.getV2(
                      context.getOperationContext(),
                      Constants.DATA_CONTRACT_ENTITY_NAME,
                      urn,
                      null);

              // Package and return result
              return DataContractMapper.mapContract(context, entityResponse);
            } catch (DataHubGraphQLException e) {
              throw e;
            } catch (Exception e) {
              throw new RuntimeException(
                  String.format("Failed to perform update against input %s", input.toString()), e);
            }
          }
          throw new AuthorizationException(
              "Unauthorized to perform this action. Please contact your DataHub administrator.");
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private void validateInput(
      @Nonnull final Urn entityUrn,
      @Nonnull final UpsertDataContractInput input,
      @Nonnull final QueryContext context) {
    try {

      // Validate the target entity exists
      if (!_entityClient.exists(context.getOperationContext(), entityUrn)) {
        throw new DataHubGraphQLException(
            String.format("Provided entity with urn %s does not exist!", entityUrn),
            DataHubGraphQLErrorCode.BAD_REQUEST);
      }

      // Verify Freshness assertions
      if (input.getFreshness() != null) {
        final List<FreshnessContractInput> freshnessInputs = input.getFreshness();
        for (FreshnessContractInput freshnessInput : freshnessInputs) {
          final Urn assertionUrn = UrnUtils.getUrn(freshnessInput.getAssertionUrn());
          if (!_entityClient.exists(context.getOperationContext(), assertionUrn)) {
            throw new DataHubGraphQLException(
                String.format("Provided assertion with urn %s does not exist!", assertionUrn),
                DataHubGraphQLErrorCode.BAD_REQUEST);
          }
        }
      }

      // Verify Schema assertions
      if (input.getSchema() != null) {
        final List<SchemaContractInput> schemaInputs = input.getSchema();
        for (SchemaContractInput schemaInput : schemaInputs) {
          final Urn assertionUrn = UrnUtils.getUrn(schemaInput.getAssertionUrn());
          if (!_entityClient.exists(context.getOperationContext(), assertionUrn)) {
            throw new DataHubGraphQLException(
                String.format("Provided assertion with urn %s does not exist!", assertionUrn),
                DataHubGraphQLErrorCode.BAD_REQUEST);
          }
        }
      }

      // Verify DQ assertions
      if (input.getDataQuality() != null) {
        final List<DataQualityContractInput> dqInputs = input.getDataQuality();
        for (DataQualityContractInput dqInput : dqInputs) {
          final Urn assertionUrn = UrnUtils.getUrn(dqInput.getAssertionUrn());
          if (!_entityClient.exists(context.getOperationContext(), assertionUrn)) {
            throw new DataHubGraphQLException(
                String.format("Provided assertion with urn %s does not exist!", assertionUrn),
                DataHubGraphQLErrorCode.BAD_REQUEST);
          }
        }
      }
    } catch (Exception e) {
      if (e instanceof DataHubGraphQLException) {
        throw (DataHubGraphQLException) e;
      } else {
        log.error(
            "Failed to validate inputs provided when upserting data contract! Failing the create.",
            e);
        throw new DataHubGraphQLException(
            "Failed to verify inputs. An unknown error occurred!",
            DataHubGraphQLErrorCode.SERVER_ERROR);
      }
    }
  }

  @Nullable
  private Status softDeletedStatus(
      @Nonnull QueryContext context, @Nonnull Urn contractUrn, @Nonnull Urn entityUrn)
      throws Exception {
    final EntityResponse response =
        _entityClient.getV2(
            context.getOperationContext(),
            Constants.DATA_CONTRACT_ENTITY_NAME,
            contractUrn,
            ImmutableSet.of(
                Constants.STATUS_ASPECT_NAME, Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME));
    if (response == null) {
      return null;
    }
    final EnvelopedAspect aspect = response.getAspects().get(Constants.STATUS_ASPECT_NAME);
    if (aspect == null) {
      return null;
    }
    final Status status = new Status(aspect.getValue().data());
    if (!status.isRemoved()) {
      return null;
    }
    // Edit rights were checked on entityUrn only, so a deleted contract of another entity
    // can't be taken over by reusing its id.
    final EnvelopedAspect properties =
        response.getAspects().get(Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME);
    if (properties != null
        && !entityUrn.equals(
            new DataContractProperties(properties.getValue().data()).getEntity())) {
      throw new DataHubGraphQLException(
          String.format(
              "Data contract %s belongs to another entity and can't be restored onto %s",
              contractUrn, entityUrn),
          DataHubGraphQLErrorCode.BAD_REQUEST);
    }
    return status;
  }

  @Nullable
  private EntityResponse getEntityContract(@Nonnull Urn entityUrn, @Nonnull QueryContext context) {
    try {
      return DataContractUtils.selectContract(
          context, _entityClient, _graphClient, entityUrn.toString());
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to look up the data contract of %s", entityUrn), e);
    }
  }

  private DataContractProperties mapInputToProperties(
      @Nonnull final Urn entityUrn, @Nonnull final UpsertDataContractInput input) {
    final DataContractProperties result = new DataContractProperties();
    result.setEntity(entityUrn);

    // Construct the dataset contract.
    if (input.getFreshness() != null) {
      result.setFreshness(
          new FreshnessContractArray(
              input.getFreshness().stream()
                  .map(this::mapFreshnessInput)
                  .collect(Collectors.toList())));
    }

    if (input.getSchema() != null) {
      result.setSchema(
          new SchemaContractArray(
              input.getSchema().stream().map(this::mapSchemaInput).collect(Collectors.toList())));
    }

    if (input.getDataQuality() != null) {
      result.setDataQuality(
          new DataQualityContractArray(
              input.getDataQuality().stream()
                  .map(this::mapDataQualityInput)
                  .collect(Collectors.toList())));
    }

    return result;
  }

  private DataContractStatus mapInputToStatus(
      @Nonnull final UpsertDataContractInput input,
      @Nullable final EntityResponse existingContract) {
    final DataContractStatus result = new DataContractStatus();
    if (input.getState() != null) {
      result.setState(DataContractState.valueOf(input.getState().toString()));
    } else if (isDeprecated(existingContract)) {
      // Editing a deprecated contract's assertions doesn't bring it back into force.
      result.setState(DataContractState.DEPRECATED);
    } else {
      result.setState(DEFAULT_CONTRACT_STATE);
    }
    return result;
  }

  private static boolean isDeprecated(@Nullable final EntityResponse contract) {
    if (contract == null) {
      return false;
    }
    final EnvelopedAspect status =
        contract.getAspects().get(Constants.DATA_CONTRACT_STATUS_ASPECT_NAME);
    return status != null
        && new DataContractStatus(status.getValue().data()).getState()
            == DataContractState.DEPRECATED;
  }

  private FreshnessContract mapFreshnessInput(@Nonnull final FreshnessContractInput input) {
    final FreshnessContract result = new FreshnessContract();
    result.setAssertion(UrnUtils.getUrn(input.getAssertionUrn()));
    return result;
  }

  private SchemaContract mapSchemaInput(@Nonnull final SchemaContractInput input) {
    final SchemaContract result = new SchemaContract();
    result.setAssertion(UrnUtils.getUrn(input.getAssertionUrn()));
    return result;
  }

  private DataQualityContract mapDataQualityInput(@Nonnull final DataQualityContractInput input) {
    final DataQualityContract result = new DataQualityContract();
    result.setAssertion(UrnUtils.getUrn(input.getAssertionUrn()));
    return result;
  }
}

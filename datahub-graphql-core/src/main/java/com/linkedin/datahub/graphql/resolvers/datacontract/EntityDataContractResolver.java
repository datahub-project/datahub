package com.linkedin.datahub.graphql.resolvers.datacontract;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.EntityRelationship;
import com.linkedin.common.EntityRelationships;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.datacontract.DataContractState;
import com.linkedin.datacontract.DataContractStatus;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.DataContract;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.types.datacontract.DataContractMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.r2.RemoteInvocationException;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.net.URISyntaxException;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class EntityDataContractResolver implements DataFetcher<CompletableFuture<DataContract>> {
  static final String CONTRACT_FOR_RELATIONSHIP = "ContractFor";
  static final int MAX_CONTRACTS = 10;

  private final EntityClient _entityClient;
  private final GraphClient _graphClient;

  public EntityDataContractResolver(
      final EntityClient entityClient, final GraphClient graphClient) {
    _entityClient = Objects.requireNonNull(entityClient, "entityClient must not be null");
    _graphClient = Objects.requireNonNull(graphClient, "graphClient must not be null");
  }

  @Override
  public CompletableFuture<DataContract> get(DataFetchingEnvironment environment) {
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final QueryContext context = environment.getContext();
          final String entityUrn = ((Entity) environment.getSource()).getUrn();

          try {
            // Step 1: Fetch the contracts associated with the dataset. Several are valid, for
            // example a deprecated contract next to its active replacement.
            final EntityRelationships relationships =
                _graphClient.getRelatedEntities(
                    entityUrn,
                    ImmutableSet.of(CONTRACT_FOR_RELATIONSHIP),
                    RelationshipDirection.INCOMING,
                    0,
                    MAX_CONTRACTS,
                    context.getActorUrn());

            final List<Urn> contractUrns =
                relationships.getRelationships().stream()
                    .map(EntityRelationship::getEntity)
                    .collect(Collectors.toList());
            if (contractUrns.isEmpty()) {
              return null;
            }

            // Step 2: Hydrate the contracts, keeping graph order and dropping soft-deleted ones.
            final Map<Urn, EntityResponse> entities =
                _entityClient.batchGetV2(
                    context.getOperationContext(),
                    Constants.DATA_CONTRACT_ENTITY_NAME,
                    new HashSet<>(contractUrns),
                    null);
            final List<EntityResponse> contracts =
                contractUrns.stream()
                    .map(entities::get)
                    .filter(Objects::nonNull)
                    .filter(response -> !isSoftDeleted(response))
                    .collect(Collectors.toList());
            if (contracts.size() > 1) {
              log.warn(
                  "Found {} contracts for entity {}; showing the one in the most current state.",
                  contracts.size(),
                  entityUrn);
            }

            // Step 3: Pick the most current contract: active, then deprecated, then pending.
            return contracts.stream()
                .min(Comparator.comparingInt(EntityDataContractResolver::statePreference))
                .map(response -> DataContractMapper.mapContract(context, response))
                .orElse(null);
          } catch (URISyntaxException | RemoteInvocationException e) {
            throw new RuntimeException("Failed to retrieve Data Contract from GMS", e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private static boolean isSoftDeleted(final EntityResponse response) {
    final EnvelopedAspect status = response.getAspects().get(Constants.STATUS_ASPECT_NAME);
    return status != null && new Status(status.getValue().data()).isRemoved();
  }

  private static int statePreference(final EntityResponse response) {
    final EnvelopedAspect status =
        response.getAspects().get(Constants.DATA_CONTRACT_STATUS_ASPECT_NAME);
    if (status == null) {
      return 0;
    }
    final DataContractState state = new DataContractStatus(status.getValue().data()).getState();
    if (state == DataContractState.ACTIVE) {
      return 0;
    }
    return state == DataContractState.DEPRECATED ? 1 : 2;
  }
}

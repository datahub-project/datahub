package com.linkedin.datahub.graphql.resolvers.datacontract;

import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.DataContract;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.types.datacontract.DataContractMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.r2.RemoteInvocationException;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.net.URISyntaxException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

public class EntityDataContractResolver implements DataFetcher<CompletableFuture<DataContract>> {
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
            final EntityResponse contract =
                DataContractUtils.selectContract(context, _entityClient, _graphClient, entityUrn);
            return contract == null ? null : DataContractMapper.mapContract(context, contract);
          } catch (URISyntaxException | RemoteInvocationException e) {
            throw new RuntimeException("Failed to retrieve Data Contract from GMS", e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}

package com.linkedin.datahub.graphql.resolvers.load;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.linkedin.datahub.graphql.AspectLoadContext;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.resolvers.BatchLoadUtils;
import com.linkedin.datahub.graphql.util.AspectUtils;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.dataloader.DataLoader;

/**
 * GraphQL resolver responsible for
 *
 * <p>1. Retrieving a single input urn. 2. Resolving a single Entity
 */
public class EntityTypeResolver implements DataFetcher<CompletableFuture<Entity>> {

  private static final List<String> IDENTITY_FIELDS = ImmutableList.of("__typename", "urn", "type");
  private final List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> _entityTypes;
  private final Function<DataFetchingEnvironment, Entity> _entityProvider;

  public EntityTypeResolver(
      final List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> entityTypes,
      final Function<DataFetchingEnvironment, Entity> entity) {
    _entityTypes = entityTypes;
    _entityProvider = entity;
  }

  private boolean isOnlySelectingIdentityFields(DataFetchingEnvironment environment) {
    return environment.getField().getSelectionSet().getSelections().stream()
            .filter(
                selection -> {
                  if (!(selection instanceof graphql.language.Field)) {
                    return true;
                  }
                  return !IDENTITY_FIELDS.contains(((graphql.language.Field) selection).getName());
                })
            .count()
        == 0;
  }

  @Override
  public CompletableFuture get(DataFetchingEnvironment environment) {
    final Entity resolvedEntity = _entityProvider.apply(environment);
    if (resolvedEntity == null) {
      return CompletableFuture.completedFuture(null);
    }

    final Object javaObject = _entityProvider.apply(environment);

    if (isOnlySelectingIdentityFields(environment)) {
      return CompletableFuture.completedFuture(javaObject);
    }

    final List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> loadingTypes =
        BatchLoadUtils.loadingTypes(javaObject, _entityTypes);
    if (BatchLoadUtils.resolvesWithoutLoading(javaObject, loadingTypes)) {
      return CompletableFuture.completedFuture(javaObject);
    }
    final com.linkedin.datahub.graphql.types.EntityType filteredEntity =
        Iterables.getOnlyElement(loadingTypes);
    final DataLoader loader =
        environment.getDataLoaderRegistry().getDataLoader(filteredEntity.name());
    final Object key = filteredEntity.getKeyProvider().apply(resolvedEntity);

    QueryContext context = environment.getContext();
    if (context != null) {
      AspectLoadContext loadContext =
          AspectUtils.computeLoadContext(
              context.getAspectMappingRegistry(), filteredEntity.name(), environment);
      // Resolver-side merge: see AspectLoadContext / QueryContext.mergeAspectLoadContext.
      context.mergeAspectLoadContext(filteredEntity.name(), loadContext);
      return loader.load(key, loadContext);
    }
    return loader.load(key);
  }
}

package com.linkedin.datahub.graphql.resolvers.load;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.AspectLoadContext;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.GenericEntity;
import com.linkedin.datahub.graphql.generated.Restricted;
import com.linkedin.datahub.graphql.util.AspectUtils;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import graphql.schema.GraphQLNamedType;
import graphql.schema.GraphQLType;
import io.datahubproject.metadata.context.ServicesRegistryContext;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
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

    if (resolvedEntity instanceof GenericEntity) {
      return CompletableFuture.completedFuture(
          viewableGenericEntity(environment, (GenericEntity) resolvedEntity));
    }

    final Object javaObject = resolvedEntity;

    if (isOnlySelectingIdentityFields(environment)) {
      return CompletableFuture.completedFuture(javaObject);
    }

    final com.linkedin.datahub.graphql.types.EntityType filteredEntity =
        Iterables.getOnlyElement(
            _entityTypes.stream()
                .filter(entity -> javaObject.getClass().isAssignableFrom(entity.objectClass()))
                .collect(Collectors.toList()));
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

  /**
   * A generic entity has no loader, so nothing else authorizes it; its fields (aspects,
   * relationships) fetch their own data. One the actor can't view answers like a typed entity
   * would: as missing at a root Query lookup, so the lookup can't reveal it, and as Restricted
   * elsewhere.
   */
  @Nullable
  private static Entity viewableGenericEntity(
      @Nonnull final DataFetchingEnvironment environment, @Nonnull final GenericEntity entity) {
    final QueryContext context = environment.getContext();
    final Urn urn = UrnUtils.getUrn(entity.getUrn());
    if (AuthorizationUtils.canView(context.getOperationContext(), urn)) {
      return entity;
    }
    final GraphQLType parentType = environment.getParentType();
    if (parentType instanceof GraphQLNamedType
        && "Query".equals(((GraphQLNamedType) parentType).getName())) {
      return null;
    }
    final ServicesRegistryContext services =
        context.getOperationContext().getServicesRegistryContext();
    final Restricted restricted = new Restricted();
    restricted.setType(EntityType.RESTRICTED);
    restricted.setUrn(
        services == null || services.getRestrictedService() == null
            ? urn.toString()
            : services.getRestrictedService().encryptRestrictedUrn(urn).toString());
    return restricted;
  }
}

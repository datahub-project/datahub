package com.linkedin.datahub.graphql.resolvers;

import com.google.common.collect.Iterables;
import com.linkedin.datahub.graphql.AspectLoadContext;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.DataContract;
import com.linkedin.datahub.graphql.generated.Entity;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderRegistry;

public class BatchLoadUtils {

  private BatchLoadUtils() {}

  /** The registered entity types that load {@code entity}'s GraphQL class. */
  public static List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> loadingTypes(
      Object entity, List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> entityTypes) {
    return entityTypes.stream()
        .filter(type -> entity.getClass().isAssignableFrom(type.objectClass()))
        .collect(Collectors.toList());
  }

  /**
   * Whether an entity no registered type loads resolves to its urn and type instead of failing.
   * Only a DataContract does: GraphQL names it, but its type is registered by a plugin where there
   * is one, so a build without that plugin has none. Any other entity type without a loading type
   * still fails, so a type missing from the engine doesn't quietly come back with empty fields.
   */
  public static boolean resolvesWithoutLoading(
      Object entity, List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> loadingTypes) {
    return loadingTypes.isEmpty() && entity instanceof DataContract;
  }

  public static CompletableFuture<List<Entity>> batchLoadEntitiesOfSameType(
      List<Entity> entities,
      List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> entityTypes,
      DataLoaderRegistry dataLoaderRegistry,
      QueryContext context) {
    if (entities.isEmpty()) {
      return CompletableFuture.completedFuture(Collections.emptyList());
    }
    // Assume all entities are of the same type
    final List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> loadingTypes =
        loadingTypes(entities.get(0), entityTypes);
    if (resolvesWithoutLoading(entities.get(0), loadingTypes)) {
      return CompletableFuture.completedFuture(entities);
    }
    final com.linkedin.datahub.graphql.types.EntityType filteredEntity =
        Iterables.getOnlyElement(loadingTypes);

    final DataLoader<Object, Entity> loader =
        dataLoaderRegistry.getDataLoader(filteredEntity.name());

    // This opaque batch path (entities(urns:), browse, autocomplete, siblings, EntityPath,
    // structured-property valueEntities) loads by key without a per-field selection, so it cannot
    // compute its own aspect requirements. Contribute FETCH_ALL to the request-scoped union so the
    // batchLoad does not reuse a narrower AspectLoadContext left by an earlier typed selection in
    // the same request and under-hydrate. Widening to fetch-all is safe (over-fetch, never under).
    List<Object> keyList = new ArrayList();
    for (Entity entity : entities) {
      keyList.add(filteredEntity.getKeyProvider().apply(entity));
    }
    if (context != null) {
      context.mergeAspectLoadContext(filteredEntity.name(), AspectLoadContext.fetchAll());
      // FETCH_ALL must also ride along as the DataLoader key context: loads without one use the
      // legacy key-only cache key, so a prior dispatch of the same URN under a narrower union
      // would be served from cache and skip batchLoad entirely, undoing the widening above.
      return loader.loadMany(
          keyList, Collections.nCopies(keyList.size(), AspectLoadContext.fetchAll()));
    }
    return loader.loadMany(keyList);
  }
}

package com.linkedin.datahub.graphql.types.generic;

import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.AutoCompleteResults;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.GenericEntity;
import com.linkedin.datahub.graphql.generated.SearchResults;
import com.linkedin.datahub.graphql.types.SearchableEntityType;
import com.linkedin.datahub.graphql.types.mappers.AutoCompleteResultsMapper;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.query.filter.Filter;
import graphql.execution.DataFetcherResult;
import java.util.List;
import java.util.function.Function;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;

/**
 * Autocomplete over a registry entity type that has no typed GraphQL schema, named by {@code
 * entityTypeNames}. Only autocomplete: hits are mapped to {@link GenericEntity}, whose fields fetch
 * their own data, so nothing is loaded through this type.
 */
@RequiredArgsConstructor
public class GenericSearchableType implements SearchableEntityType<GenericEntity, String> {

  private final EntityClient entityClient;
  private final String entityName;

  @Override
  public EntityType type() {
    return EntityType.OTHER;
  }

  @Override
  public Class<GenericEntity> objectClass() {
    return GenericEntity.class;
  }

  @Override
  public Function<Entity, String> getKeyProvider() {
    return Entity::getUrn;
  }

  @Override
  public List<DataFetcherResult<GenericEntity>> batchLoad(
      @Nonnull List<String> keys, @Nonnull QueryContext context) {
    throw new UnsupportedOperationException("Generic entities are not loaded through a type");
  }

  @Override
  public SearchResults search(
      @Nonnull String query,
      @Nullable List<FacetFilterInput> filters,
      int start,
      @Nullable Integer count,
      @Nonnull QueryContext context) {
    throw new UnsupportedOperationException("Use searchAcrossEntities with entityTypeNames");
  }

  @Override
  public AutoCompleteResults autoComplete(
      @Nonnull String query,
      @Nullable String field,
      @Nullable Filter filters,
      @Nullable Integer limit,
      @Nonnull QueryContext context)
      throws Exception {
    return AutoCompleteResultsMapper.map(
        context,
        entityClient.autoComplete(
            context.getOperationContext(), entityName, query, filters, limit, field));
  }
}

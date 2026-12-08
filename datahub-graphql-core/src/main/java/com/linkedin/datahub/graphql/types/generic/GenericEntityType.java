package com.linkedin.datahub.graphql.types.generic;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.AutoCompleteResults;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.GenericEntity;
import com.linkedin.datahub.graphql.generated.SearchResults;
import com.linkedin.datahub.graphql.types.SearchableEntityType;
import com.linkedin.datahub.graphql.types.mappers.AutoCompleteResultsMapper;
import com.linkedin.datahub.graphql.util.AspectUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.filter.Filter;
import graphql.execution.DataFetcherResult;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;

/**
 * Loads entities of every plugin-defined type, which all map to {@link GenericEntity}. Urns are
 * grouped by registry name, one batch get per name.
 */
@RequiredArgsConstructor
public class GenericEntityType
    implements com.linkedin.datahub.graphql.types.EntityType<GenericEntity, String> {

  private final EntityClient entityClient;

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
      @Nonnull final List<String> urns, @Nonnull final QueryContext context) throws Exception {
    final Map<String, Set<Urn>> urnsByName =
        urns.stream()
            .map(UrnUtils::getUrn)
            .collect(
                Collectors.groupingBy(Urn::getEntityType, LinkedHashMap::new, Collectors.toSet()));
    final Map<Urn, EntityResponse> responses = new HashMap<>();
    for (final Map.Entry<String, Set<Urn>> entry : urnsByName.entrySet()) {
      final Optional<EntitySpec> spec =
          context.getOperationContext().getEntityRegistry().findEntitySpec(entry.getKey());
      if (spec.isEmpty()) {
        continue;
      }
      responses.putAll(
          entityClient.batchGetV2(
              context.getOperationContext(),
              spec.get().getName(),
              entry.getValue(),
              aspectsToFetch(context, spec.get())));
    }
    return urns.stream()
        .map(UrnUtils::getUrn)
        .map(responses::get)
        .map(
            response ->
                response == null
                    ? null
                    : DataFetcherResult.<GenericEntity>newResult()
                        .data(GenericEntityMapper.map(context, response))
                        .build())
        .collect(Collectors.toList());
  }

  /** The selected standard aspects this type registers, plus its key aspect. */
  private Set<String> aspectsToFetch(
      @Nonnull final QueryContext context, @Nonnull final EntitySpec spec) {
    final Set<String> registered = new HashSet<>(GenericEntityMapper.STANDARD_ASPECTS);
    registered.retainAll(spec.getAspectSpecMap().keySet());
    registered.add(spec.getKeyAspectName());
    // The selection can name standard aspects this type doesn't register.
    final Set<String> selected =
        new HashSet<>(
            AspectUtils.getOptimizedAspects(context, name(), registered, spec.getKeyAspectName()));
    selected.retainAll(registered);
    return selected;
  }

  /** Autocomplete over one plugin-defined type, for names given in {@code entityTypeNames}. */
  @Nonnull
  public SearchableEntityType<GenericEntity, String> searchable(@Nonnull final String entityName) {
    return new Named(entityClient, entityName);
  }

  /** A plugin-defined type to autocomplete over, by its registry name. */
  public static final class Named extends GenericEntityType
      implements SearchableEntityType<GenericEntity, String> {
    private final EntityClient entityClient;
    private final String entityName;

    private Named(final EntityClient entityClient, final String entityName) {
      super(entityClient);
      this.entityClient = entityClient;
      this.entityName = entityName;
    }

    @Nonnull
    public String getEntityName() {
      return entityName;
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
}

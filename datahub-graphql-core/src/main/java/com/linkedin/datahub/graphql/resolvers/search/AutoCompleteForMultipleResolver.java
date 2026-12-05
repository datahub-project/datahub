package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.*;
import static org.apache.commons.lang3.StringUtils.isBlank;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.ValidationException;
import com.linkedin.datahub.graphql.generated.AutoCompleteMultipleInput;
import com.linkedin.datahub.graphql.generated.AutoCompleteMultipleResults;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.resolvers.ResolverUtils;
import com.linkedin.datahub.graphql.types.SearchableEntityType;
import com.linkedin.datahub.graphql.types.entitytype.EntityTypeMapper;
import com.linkedin.datahub.graphql.types.generic.GenericSearchableType;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.view.DataHubViewInfo;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Resolver responsible for resolving the 'autocomplete' field of the Query type */
public class AutoCompleteForMultipleResolver
    implements DataFetcher<CompletableFuture<AutoCompleteMultipleResults>> {

  private static final Logger _logger =
      LoggerFactory.getLogger(AutoCompleteForMultipleResolver.class.getName());

  private final Map<EntityType, SearchableEntityType<?, ?>> _typeToEntity;
  private final ViewService _viewService;
  private final EntityClient _entityClient;

  public AutoCompleteForMultipleResolver(
      @Nonnull final List<SearchableEntityType<?, ?>> searchableEntities,
      @Nonnull final ViewService viewService,
      @Nonnull final EntityClient entityClient) {
    _typeToEntity =
        searchableEntities.stream()
            .collect(Collectors.toMap(SearchableEntityType::type, entity -> entity));
    _viewService = viewService;
    _entityClient = entityClient;
  }

  @Override
  public CompletableFuture<AutoCompleteMultipleResults> get(DataFetchingEnvironment environment) {
    final QueryContext context = environment.getContext();
    final AutoCompleteMultipleInput input =
        bindArgument(environment.getArgument("input"), AutoCompleteMultipleInput.class);

    if (isBlank(input.getQuery())) {
      _logger.error("'query' parameter was null or empty");
      throw new ValidationException("'query' parameter can not be null or empty");
    }
    // escape forward slash since it is a reserved character in Elasticsearch
    final String sanitizedQuery = ResolverUtils.escapeForwardSlash(input.getQuery());
    final DataHubViewInfo maybeResolvedView =
        (input.getViewUrn() != null)
            ? resolveView(
                context.getOperationContext(), _viewService, UrnUtils.getUrn(input.getViewUrn()))
            : null;

    List<EntityType> types = getEntityTypes(input.getTypes(), maybeResolvedView);
    types = types != null ? new ArrayList<>(types) : null;
    final List<SearchableEntityType<?, ?>> named = namedTypes(context, input.getEntityTypeNames());
    if ((types != null && types.size() > 0) || !named.isEmpty()) {
      final List<SearchableEntityType<?, ?>> entities = new ArrayList<>(named);
      if (types != null) {
        types.stream().map(_typeToEntity::get).filter(Objects::nonNull).forEach(entities::add);
      }
      return AutocompleteUtils.batchGetAutocompleteResults(
          entities.stream().distinct().collect(Collectors.toList()),
          sanitizedQuery,
          input,
          environment,
          maybeResolvedView);
    }

    // By default, autocomplete only against the configured autocomplete entity types
    return AutocompleteUtils.batchGetAutocompleteResults(
        SearchUtils.getAutocompleteEntityNames(context.getOperationContext()).stream()
            .map(EntityTypeMapper::getType)
            .map(_typeToEntity::get)
            .filter(Objects::nonNull)
            .collect(Collectors.toList()),
        sanitizedQuery,
        input,
        environment,
        maybeResolvedView);
  }

  /**
   * The searchable types for registry names: the typed one when GraphQL has it, otherwise a generic
   * one. View entity types are not applied to names.
   */
  private List<SearchableEntityType<?, ?>> namedTypes(
      final QueryContext context, @Nullable final List<String> names) {
    final List<SearchableEntityType<?, ?>> out = new ArrayList<>();
    if (names == null) {
      return out;
    }
    for (String name : names) {
      final String registered =
          context
              .getOperationContext()
              .getEntityRegistry()
              .findEntitySpec(name)
              .orElseThrow(() -> new ValidationException("Unknown entity type name: " + name))
              .getName();
      final SearchableEntityType<?, ?> typed =
          _typeToEntity.get(EntityTypeMapper.getType(registered));
      out.add(typed != null ? typed : new GenericSearchableType(_entityClient, registered));
    }
    return out;
  }

  /** Gets the intersection of provided input types and types on the view applied (if any) */
  @Nullable
  List<EntityType> getEntityTypes(
      final @Nullable List<EntityType> inputTypes,
      final @Nullable DataHubViewInfo maybeResolvedView) {
    List<EntityType> types = inputTypes;
    if (maybeResolvedView != null) {
      List<EntityType> inputEntityTypes = types != null ? types : new ArrayList<>();
      final List<String> inputEntityNames =
          inputEntityTypes.stream().map(EntityTypeMapper::getName).collect(Collectors.toList());
      List<String> stringEntityTypes =
          SearchUtils.intersectEntityTypes(
              inputEntityNames, maybeResolvedView.getDefinition().getEntityTypes());

      types =
          stringEntityTypes.stream().map(EntityTypeMapper::getType).collect(Collectors.toList());
    }

    return types;
  }
}

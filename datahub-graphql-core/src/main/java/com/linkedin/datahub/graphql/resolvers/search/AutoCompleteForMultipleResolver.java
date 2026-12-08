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
import com.linkedin.datahub.graphql.types.generic.GenericEntityType;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.view.DataHubViewInfo;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.ArrayList;
import java.util.LinkedHashMap;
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
  private final GenericEntityType _genericEntityType;

  public AutoCompleteForMultipleResolver(
      @Nonnull final List<SearchableEntityType<?, ?>> searchableEntities,
      @Nonnull final ViewService viewService,
      @Nonnull final EntityClient entityClient) {
    _typeToEntity =
        searchableEntities.stream()
            .collect(Collectors.toMap(SearchableEntityType::type, entity -> entity));
    _viewService = viewService;
    _genericEntityType = new GenericEntityType(entityClient);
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

    final List<String> requestedNames =
        graphQLEntityNames(context.getOperationContext(), input.getEntityTypeNames());
    // Checked before the view narrows the names, so a name that can't be autocompleted is rejected
    // whatever the view.
    final Map<String, SearchableEntityType<?, ?>> namedTypes = namedTypes(requestedNames);
    // Names alone narrow the request, as in search: an omitted types list is not expanded to the
    // view's types.
    List<EntityType> types =
        !requestedNames.isEmpty() && (input.getTypes() == null || input.getTypes().isEmpty())
            ? new ArrayList<>()
            : getEntityTypes(input.getTypes(), maybeResolvedView);
    types = types != null ? new ArrayList<>(types) : null;
    if ((types != null && types.size() > 0) || !requestedNames.isEmpty()) {
      final List<String> names =
          maybeResolvedView != null && !requestedNames.isEmpty()
              ? SearchUtils.intersectEntityTypes(
                  requestedNames, maybeResolvedView.getDefinition().getEntityTypes())
              : requestedNames;
      final List<SearchableEntityType<?, ?>> entities =
          names.stream().map(namedTypes::get).collect(Collectors.toList());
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
   * The searchable type for each validated registry name: the typed one when GraphQL has it,
   * otherwise the generic one. A name with an {@link EntityType} value but no searchable type is
   * rejected, not dropped.
   */
  private Map<String, SearchableEntityType<?, ?>> namedTypes(@Nonnull final List<String> names) {
    final Map<String, SearchableEntityType<?, ?>> out = new LinkedHashMap<>();
    for (final String name : names) {
      final EntityType type = EntityTypeMapper.getType(name);
      if (type == EntityType.OTHER) {
        out.put(name, _genericEntityType.searchable(name));
      } else if (_typeToEntity.containsKey(type)) {
        out.put(name, _typeToEntity.get(type));
      } else {
        throw new ValidationException("Entity type name does not support autocomplete: " + name);
      }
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

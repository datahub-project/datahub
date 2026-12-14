package com.linkedin.datahub.graphql.resolvers.dataproduct;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.resolveView;
import static com.linkedin.metadata.search.utils.QueryUtils.buildFilterWithUrns;
import static com.linkedin.metadata.utils.SearchUtil.INDEX_VIRTUAL_FIELD;

import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.DataProduct;
import com.linkedin.datahub.graphql.generated.ExtraProperty;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.SearchAcrossEntitiesInput;
import com.linkedin.datahub.graphql.generated.SearchResults;
import com.linkedin.datahub.graphql.resolvers.ResolverUtils;
import com.linkedin.datahub.graphql.resolvers.search.SearchUtils;
import com.linkedin.datahub.graphql.types.common.mappers.SearchFlagsInputMapper;
import com.linkedin.datahub.graphql.types.common.mappers.util.KnownEntities;
import com.linkedin.datahub.graphql.types.mappers.UrnSearchResultsMapper;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import com.linkedin.view.DataHubViewInfo;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Resolver responsible for getting the assets belonging to a Data Product. Get the assets from the
 * Data Product aspect, then use search to query and filter for specific assets.
 */
@Slf4j
@RequiredArgsConstructor
public class ListDataProductAssetsResolver
    implements DataFetcher<CompletableFuture<SearchResults>> {

  private static final String OUTPUT_PORTS_FILTER_FIELD = "isOutputPort";
  private static final int DEFAULT_START = 0;
  private static final int DEFAULT_COUNT = 10;

  private final EntityClient _entityClient;
  private final ViewService _viewService;

  @Override
  public CompletableFuture<SearchResults> get(DataFetchingEnvironment environment) {
    final QueryContext context = environment.getContext();
    // get urn from either input or source (in the case of "entities" field)
    final String urn =
        environment.getArgument("urn") != null
            ? environment.getArgument("urn")
            : ((DataProduct) environment.getSource()).getUrn();
    final Urn dataProductUrn = UrnUtils.getUrn(urn);
    final SearchAcrossEntitiesInput input =
        bindArgument(environment.getArgument("input"), SearchAcrossEntitiesInput.class);

    // 1. Get urns of assets belonging to Data Product using an aspect query
    List<Urn> assetUrns = new ArrayList<>();
    Set<String> outputPorts = Collections.EMPTY_SET;
    try {
      final EntityResponse entityResponse =
          _entityClient.getV2(
              context.getOperationContext(),
              Constants.DATA_PRODUCT_ENTITY_NAME,
              dataProductUrn,
              Collections.singleton(Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME));
      if (entityResponse != null
          && entityResponse
              .getAspects()
              .containsKey(Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)) {
        final DataMap data =
            entityResponse
                .getAspects()
                .get(Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                .getValue()
                .data();
        final DataProductProperties dataProductProperties = new DataProductProperties(data);
        if (dataProductProperties.hasAssets()) {
          // Assets of entity types the registry doesn't know (e.g. after a rollback) can't be
          // searched; including their type in the search would fail the whole request.
          assetUrns.addAll(
              dataProductProperties.getAssets().stream()
                  .map(DataProductAssociation::getDestinationUrn)
                  .filter(assetUrn -> KnownEntities.isKnown(context, assetUrn))
                  .collect(Collectors.toList()));
          outputPorts =
              dataProductProperties.getAssets().stream()
                  .filter(DataProductAssociation::isOutputPort)
                  .map(DataProductAssociation::getDestinationUrn)
                  .filter(assetUrn -> KnownEntities.isKnown(context, assetUrn))
                  .map(Urn::toString)
                  .collect(Collectors.toSet());
        }
      }
    } catch (Exception e) {
      log.error(String.format("Failed to list data product assets with urn %s", dataProductUrn), e);
      throw new RuntimeException(
          String.format("Failed to list data product assets with urn %s", dataProductUrn), e);
    }

    // 2. Get list of entities that we should query based on filters or assets from aspect.
    List<String> entitiesToQuery =
        assetUrns.stream().map(Urn::getEntityType).distinct().collect(Collectors.toList());

    final boolean typesGiven =
        (input.getTypes() != null && !input.getTypes().isEmpty())
            || (input.getEntityTypeNames() != null && !input.getEntityTypeNames().isEmpty());
    final List<String> entityNames =
        typesGiven
            ? SearchUtils.getSearchEntityNames(
                    context.getOperationContext(), input.getTypes(), input.getEntityTypeNames())
                .stream()
                .distinct()
                .collect(Collectors.toList())
            : entitiesToQuery;

    // escape forward slash since it is a reserved character in Elasticsearch
    final String sanitizedQuery = ResolverUtils.escapeForwardSlash(input.getQuery());

    final int start = input.getStart() != null ? input.getStart() : DEFAULT_START;
    final int count = input.getCount() != null ? input.getCount() : DEFAULT_COUNT;

    Set<String> finalOutputPorts = outputPorts;
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          // if no assets in data product properties, exit early before search and return empty
          // results
          if (assetUrns.size() == 0) {
            SearchResults results = new SearchResults();
            results.setStart(start);
            results.setCount(count);
            results.setTotal(0);
            results.setSearchResults(ImmutableList.of());
            return results;
          }

          final DataHubViewInfo maybeResolvedView =
              (input.getViewUrn() != null)
                  ? resolveView(
                      context.getOperationContext(),
                      _viewService,
                      UrnUtils.getUrn(input.getViewUrn()))
                  : null;

          List<FacetFilterInput> filters = input.getFilters();
          final List<Urn> urnsToFilterOn = getUrnsToFilterOn(assetUrns, finalOutputPorts, filters);
          // need to remove output ports filter so we don't send to elastic
          if (filters != null) {
            filters.removeIf(f -> f.getField().equals(OUTPUT_PORTS_FILTER_FIELD));
          }
          // add urns from the aspect to our filters
          final Filter inputFilter = ResolverUtils.buildFilter(filters, input.getOrFilters());
          final Filter baseFilter =
              buildFilterWithUrns(
                  context.getDataHubAppConfig(), new HashSet<>(urnsToFilterOn), inputFilter);

          final SearchFlags searchFlags;
          com.linkedin.datahub.graphql.generated.SearchFlags inputFlags = input.getSearchFlags();
          if (inputFlags != null) {
            searchFlags = SearchFlagsInputMapper.INSTANCE.apply(context, inputFlags);
          } else {
            searchFlags = null;
          }

          List<String> finalEntityNames =
              maybeResolvedView != null
                  ? SearchUtils.intersectEntityTypes(
                      entityNames, maybeResolvedView.getDefinition().getEntityTypes())
                  : entityNames;
          if (finalEntityNames.size() == 0) {
            return SearchUtils.createEmptySearchResults(start, count);
          }

          Filter finalFilter =
              maybeResolvedView != null
                  ? FilterUtils.combineFilters(
                      baseFilter, maybeResolvedView.getDefinition().getFilter())
                  : baseFilter;

          try {
            log.debug(
                "Executing search for data product assets: entity types {}, query {}, filters: {}, start: {}, count: {}",
                input.getTypes(),
                input.getQuery(),
                input.getOrFilters(),
                start,
                count);

            // Honor includeStructuredPropertyFacets as searchAcrossEntities does; without the
            // facet list the search backend only returns its default facets.
            final List<String> structuredPropertyFacets =
                SearchUtils.getStructuredPropertyFacetsIfRequested(
                    _entityClient, context, inputFlags, finalEntityNames);
            // The search service adds the legacy "entity" facet only for an empty facet list or
            // one that names the entity type, so name it to keep the default facets.
            if (!structuredPropertyFacets.isEmpty()) {
              structuredPropertyFacets.add(INDEX_VIRTUAL_FIELD);
            }

            SearchResults results =
                UrnSearchResultsMapper.map(
                    context,
                    _entityClient.searchAcrossEntities(
                        context
                            .getOperationContext()
                            .withSearchFlags(flags -> searchFlags != null ? searchFlags : flags),
                        finalEntityNames,
                        sanitizedQuery,
                        finalFilter,
                        start,
                        count,
                        null,
                        structuredPropertyFacets));
            results
                .getSearchResults()
                .forEach(
                    searchResult -> {
                      if (finalOutputPorts.contains(searchResult.getEntity().getUrn())) {
                        if (searchResult.getExtraProperties() == null) {
                          searchResult.setExtraProperties(new ArrayList<>());
                        }
                        searchResult
                            .getExtraProperties()
                            .add(new ExtraProperty("isOutputPort", "true"));
                      }
                    });
            return results;
          } catch (Exception e) {
            log.error(
                "Failed to execute search for data product assets: entity types {}, query {}, filters: {}, start: {}, count: {}",
                input.getTypes(),
                input.getQuery(),
                input.getOrFilters(),
                start,
                count);
            throw new RuntimeException(
                "Failed to execute search: "
                    + String.format(
                        "entity types %s, query %s, filters: %s, start: %s, count: %s",
                        input.getTypes(), input.getQuery(), input.getOrFilters(), start, count),
                e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  /**
   * Check to see if our filters list has a hardcoded filter for output ports. If so, let this
   * filter determine which urns we filter search results on. Otherwise, if no output port filter is
   * found, return all asset urns as per usual.
   */
  // Package-private for unit tests.
  @Nonnull
  List<Urn> getUrnsToFilterOn(
      @Nonnull final List<Urn> assetUrns,
      @Nonnull final Set<String> outputPortUrns,
      @Nullable final List<FacetFilterInput> filters) {
    Optional<FacetFilterInput> isOutputPort =
        filters != null
            ? filters.stream()
                .filter(f -> f.getField().equals(OUTPUT_PORTS_FILTER_FIELD))
                .findFirst()
            : Optional.empty();

    // optionally get entities that explicitly are or are not output ports
    List<Urn> urnsToFilterOn = assetUrns;
    if (isOutputPort.isPresent()) {
      List<String> outputPortVals = isOutputPort.get().getValues();
      if (outputPortVals != null
          && !outputPortVals.isEmpty()
          && "true".equals(outputPortVals.get(0))) {
        urnsToFilterOn = outputPortUrns.stream().map(UrnUtils::getUrn).collect(Collectors.toList());
      } else {
        urnsToFilterOn =
            assetUrns.stream()
                .filter(u -> !outputPortUrns.contains(u.toString()))
                .collect(Collectors.toList());
      }
    }

    return urnsToFilterOn;
  }
}

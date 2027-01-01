package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.getQueryContext;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.*;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.getSearchEntityNames;
import static com.linkedin.metadata.utils.SearchUtil.INDEX_VIRTUAL_FIELD;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.SearchAcrossEntitiesInput;
import com.linkedin.datahub.graphql.generated.SearchResults;
import com.linkedin.datahub.graphql.resolvers.ResolverUtils;
import com.linkedin.datahub.graphql.types.mappers.UrnSearchResultsMapper;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.view.DataHubViewInfo;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.function.FailableFunction;

/** Resolver responsible for resolving 'searchAcrossEntities' field of the Query type */
@Slf4j
@RequiredArgsConstructor
public class SearchAcrossEntitiesResolver implements DataFetcher<CompletableFuture<SearchResults>> {

  private static final int DEFAULT_START = 0;
  private static final int DEFAULT_COUNT = 10;

  private final EntityClient _entityClient;
  private final ViewService _viewService;

  @Override
  public CompletableFuture<SearchResults> get(DataFetchingEnvironment environment) {
    final QueryContext context = getQueryContext(environment);
    final SearchAcrossEntitiesInput input =
        bindArgument(environment.getArgument("input"), SearchAcrossEntitiesInput.class);

    final List<String> entityNames =
        getSearchEntityNames(
            context.getOperationContext(), input.getTypes(), input.getEntityTypeNames());

    // escape forward slash since it is a reserved character in Elasticsearch
    final String sanitizedQuery = ResolverUtils.escapeForwardSlash(input.getQuery());

    final int start = input.getStart() != null ? input.getStart() : DEFAULT_START;
    final int count = input.getCount() != null ? input.getCount() : DEFAULT_COUNT;

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final DataHubViewInfo maybeResolvedView =
              (input.getViewUrn() != null)
                  ? resolveView(
                      context.getOperationContext(),
                      _viewService,
                      UrnUtils.getUrn(input.getViewUrn()))
                  : null;

          final Filter baseFilter =
              ResolverUtils.buildFilter(input.getFilters(), input.getOrFilters());

          SearchFlags searchFlags = mapInputFlags(context, input.getSearchFlags());
          List<SortCriterion> sortCriteria = SearchUtils.getSortCriteria(input.getSortInput());

          try {
            log.debug(
                "Executing search for multiple entities: entity types {}, query {}, filters: {}, start: {}, count: {}",
                input.getTypes(),
                input.getQuery(),
                input.getOrFilters(),
                start,
                count);

            List<String> finalEntities =
                maybeResolvedView != null
                    ? SearchUtils.intersectEntityTypes(
                        entityNames, maybeResolvedView.getDefinition().getEntityTypes())
                    : entityNames;
            if (finalEntities.size() == 0) {
              return SearchUtils.createEmptySearchResults(start, count);
            }

            // Build the final filter, combining view filter and entity-specific defaults
            Filter combinedFilter =
                maybeResolvedView != null
                    ? FilterUtils.combineFilters(
                        baseFilter, maybeResolvedView.getDefinition().getFilter())
                    : baseFilter;

            // Whether the caller's own filter, with its view, has a criterion before the defaults
            final boolean callerFiltered = FilterUtils.hasCriterion(combinedFilter);

            // Add default entity filters (e.g. showInGlobalContext for documents).
            final DefaultEntityFiltersUtil.SearchFilters defaults =
                DefaultEntityFiltersUtil.searchFilters(
                    combinedFilter, finalEntities, searchFlags, context);
            combinedFilter = defaults.filter();

            boolean shouldIncludeStructuredPropertyFacets =
                input.getSearchFlags() != null
                        && input.getSearchFlags().getIncludeStructuredPropertyFacets() != null
                    ? input.getSearchFlags().getIncludeStructuredPropertyFacets()
                    : false;
            final List<String> structuredPropertyFacets =
                shouldIncludeStructuredPropertyFacets
                    ? new ArrayList<>(getStructuredPropertyFacets(context, finalEntities))
                    : Collections.emptyList();
            // Property facets come on top of the default facets. The search service adds the legacy
            // "entity" facet only for an empty facet list or one that names the entity type, so
            // name it to keep the facets a search without the flag returns.
            if (!structuredPropertyFacets.isEmpty()) {
              structuredPropertyFacets.add(INDEX_VIRTUAL_FIELD);
            }

            // Execute search and remove default filter fields from aggregations. A template the
            // caller or its View names may embed the query; the keyword fallback is the same search
            // without it, so with no template named there is none.
            final Filter searchFilter = combinedFilter;
            final FailableFunction<OperationContext, SearchResult, RemoteInvocationException>
                search =
                    opContext ->
                        _entityClient.searchAcrossEntities(
                            opContext,
                            finalEntities,
                            sanitizedQuery,
                            searchFilter,
                            start,
                            count,
                            sortCriteria,
                            structuredPropertyFacets);
            final OperationContext searching =
                context
                    .getOperationContext()
                    .withSearchFlags(flags -> searchFlags)
                    .withCallerOptionalFilterFields(
                        DefaultEntityFiltersUtil.callerOptionalFilterFields(baseFilter))
                    .withCallerFiltered(callerFiltered)
                    .withAnchorFilter(defaults.anchorFilter())
                    .withViewSearchTemplate(viewSearchTemplate(maybeResolvedView));
            SearchResult searchResult =
                QueryEmbeddingFailures.searchWithKeywordFallback(
                    searching,
                    search,
                    searching.getSearchContext().getSearchFlags().hasSearchTemplate()
                        ? search
                        : null);

            // Cleanse aggregations to remove hidden/default filter fields
            searchResult =
                DefaultEntityFiltersUtil.removeDefaultFilterFieldsFromAggregations(searchResult);

            return UrnSearchResultsMapper.map(context, searchResult);
          } catch (DataHubGraphQLException e) {
            // Already typed, as a query embedding failure is
            throw e;
          } catch (Exception e) {
            log.error(
                "Failed to execute search for multiple entities: entity types {}, query {}, filters: {}, start: {}, count: {}",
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

  private List<String> getStructuredPropertyFacets(
      final QueryContext context, final List<String> searchedEntityNames) {
    try {
      // Fetch each property's entityTypes so facets can be scoped to the searched entity types —
      // aggregating an unrelated property across every searched index risks querying indexes where
      // the field was never mapped.
      SearchFlags searchFlags =
          new SearchFlags()
              .setSkipCache(true)
              .setFetchExtraFields(new StringArray(STRUCTURED_PROPERTY_ENTITY_TYPES_FIELD));
      SearchResult result =
          _entityClient.searchAcrossEntities(
              context.getOperationContext().withSearchFlags(flags -> searchFlags),
              getSearchEntityNames(ImmutableList.of(EntityType.STRUCTURED_PROPERTY)),
              "*",
              createStructuredPropertyFilter(),
              0,
              100,
              Collections.emptyList());
      final ObjectMapper objectMapper = context.getOperationContext().getObjectMapper();
      return result.getEntities().stream()
          .filter(
              entity ->
                  structuredPropertyAppliesToEntityTypes(
                      objectMapper,
                      entity.getExtraFields() == null
                          ? null
                          : entity.getExtraFields().get(STRUCTURED_PROPERTY_ENTITY_TYPES_FIELD),
                      searchedEntityNames))
          .map(entity -> String.format("structuredProperties.%s", entity.getEntity().getId()))
          .collect(Collectors.toList());
    } catch (Exception e) {
      log.error("Failed to get structured property facets to filter on", e);
      return Collections.emptyList();
    }
  }

  private Filter createStructuredPropertyFilter() {
    return new Filter()
        .setOr(
            new ConjunctiveCriterionArray(
                ImmutableList.of(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                ImmutableList.of(
                                    CriterionUtils.buildCriterion(
                                        "filterStatus", Condition.EQUAL, "ENABLED")))),
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                ImmutableList.of(
                                    CriterionUtils.buildCriterion(
                                        "showInSearchFilters", Condition.EQUAL, "true")))))));
  }
}

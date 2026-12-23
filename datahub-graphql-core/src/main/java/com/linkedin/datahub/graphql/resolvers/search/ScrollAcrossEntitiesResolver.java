package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.getQueryContext;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.getSearchEntityNames;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.resolveView;
import static com.linkedin.restli.common.RestConstants.DEFAULT_COUNT;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.ScrollAcrossEntitiesInput;
import com.linkedin.datahub.graphql.generated.ScrollResults;
import com.linkedin.datahub.graphql.resolvers.ResolverUtils;
import com.linkedin.datahub.graphql.types.common.mappers.SearchFlagsInputMapper;
import com.linkedin.datahub.graphql.types.mappers.UrnScrollResultsMapper;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import com.linkedin.view.DataHubViewInfo;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/** Resolver responsible for resolving 'searchAcrossEntities' field of the Query type */
@Slf4j
@RequiredArgsConstructor
public class ScrollAcrossEntitiesResolver implements DataFetcher<CompletableFuture<ScrollResults>> {

  private final EntityClient _entityClient;
  private final ViewService _viewService;

  @Override
  public CompletableFuture<ScrollResults> get(DataFetchingEnvironment environment) {
    final QueryContext context = getQueryContext(environment);
    final ScrollAcrossEntitiesInput input =
        bindArgument(environment.getArgument("input"), ScrollAcrossEntitiesInput.class);

    final List<String> entityNames =
        getSearchEntityNames(
            context.getOperationContext(), input.getTypes(), input.getEntityTypeNames());

    // escape forward slash since it is a reserved character in Elasticsearch, default to * if
    // blank/empty
    final String sanitizedQuery =
        StringUtils.isNotBlank(input.getQuery())
            ? ResolverUtils.escapeForwardSlash(input.getQuery())
            : "*";

    @Nullable final String scrollId = input.getScrollId();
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

          final Filter baseFilter = ResolverUtils.buildFilter(null, input.getOrFilters());
          final SearchFlags searchFlags;
          com.linkedin.datahub.graphql.generated.SearchFlags inputFlags = input.getSearchFlags();
          if (inputFlags != null) {
            searchFlags = SearchFlagsInputMapper.INSTANCE.apply(context, inputFlags);
          } else {
            searchFlags = null;
          }
          List<SortCriterion> sortCriteria = SearchUtils.getSortCriteria(input.getSortInput());

          try {
            log.debug(
                "Executing search for multiple entities: entity types {}, query {}, filters: {}, scrollId: {}, count: {}",
                input.getTypes(),
                input.getQuery(),
                input.getOrFilters(),
                scrollId,
                count);
            String keepAlive = input.getKeepAlive() != null ? input.getKeepAlive() : "5m";

            // Determine final entity types after applying view constraints
            List<String> finalEntities =
                maybeResolvedView != null
                    ? SearchUtils.intersectEntityTypes(
                        entityNames, maybeResolvedView.getDefinition().getEntityTypes())
                    : entityNames;

            if (finalEntities.isEmpty()) {
              log.debug(
                  "scrollAcrossEntities: empty entity-type list; returning no results "
                      + "(not searching all indices)");
              return SearchUtils.createEmptyScrollResults(count);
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

            // Execute scroll and remove default filter fields from aggregations
            com.linkedin.metadata.search.ScrollResult scrollResult =
                _entityClient.scrollAcrossEntities(
                    context
                        .getOperationContext()
                        .withSearchFlags(flags -> searchFlags != null ? searchFlags : flags)
                        .withCallerOptionalFilterFields(
                            DefaultEntityFiltersUtil.callerOptionalFilterFields(baseFilter))
                        .withCallerFiltered(callerFiltered)
                        .withAnchorFilter(defaults.anchorFilter())
                        .withViewSearchTemplate(SearchUtils.viewSearchTemplate(maybeResolvedView)),
                    finalEntities,
                    sanitizedQuery,
                    combinedFilter,
                    scrollId,
                    keepAlive,
                    sortCriteria,
                    count);

            // Cleanse aggregations to remove hidden/default filter fields
            scrollResult =
                DefaultEntityFiltersUtil.removeDefaultFilterFieldsFromAggregations(scrollResult);

            return UrnScrollResultsMapper.map(context, scrollResult);
          } catch (Exception e) {
            log.error(
                "Failed to execute search for multiple entities: entity types {}, query {}, filters: {}, searchAfter: {}, count: {}",
                input.getTypes(),
                input.getQuery(),
                input.getOrFilters(),
                scrollId,
                count);
            throw new RuntimeException(
                "Failed to execute search: "
                    + String.format(
                        "entity types %s, query %s, filters: %s, start: %s, count: %s",
                        input.getTypes(), input.getQuery(), input.getOrFilters(), scrollId, count),
                e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}

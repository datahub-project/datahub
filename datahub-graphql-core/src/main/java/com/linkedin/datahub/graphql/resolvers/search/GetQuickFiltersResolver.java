package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.datahub.graphql.Constants.*;
import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.getSearchEntityNames;
import static com.linkedin.datahub.graphql.resolvers.search.SearchUtils.resolveView;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.GetQuickFiltersInput;
import com.linkedin.datahub.graphql.generated.GetQuickFiltersResult;
import com.linkedin.datahub.graphql.generated.QuickFilter;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.datahub.graphql.types.entitytype.EntityTypeMapper;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.config.SearchQuickFiltersConfiguration;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.search.AggregationMetadata;
import com.linkedin.metadata.search.AggregationMetadataArray;
import com.linkedin.metadata.search.FilterValue;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import com.linkedin.view.DataHubViewInfo;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class GetQuickFiltersResolver
    implements DataFetcher<CompletableFuture<GetQuickFiltersResult>> {

  private final EntityClient _entityClient;
  private final ViewService _viewService;
  private final int _platformCount;
  private final int _sourceEntityCount;
  private final int _datahubEntityCount;
  private final int _defaultMaxAggValues;

  private static final String PLATFORM = "platform";
  static final int DEFAULT_PLATFORM_COUNT = 5;
  static final int DEFAULT_SOURCE_ENTITY_COUNT = 3;
  static final int DEFAULT_DATAHUB_ENTITY_COUNT = 2;

  public GetQuickFiltersResolver(
      @Nonnull final EntityClient entityClient,
      @Nonnull final ViewService viewService,
      @Nullable final SearchQuickFiltersConfiguration config) {
    this(entityClient, viewService, config, null);
  }

  /**
   * @param defaultMaxAggValues elasticsearch.search.defaultMaxAggValues, the bucket count other
   *     searches get per facet. The quick filter search never requests fewer buckets than this.
   *     When null, the SearchFlags default is used.
   */
  public GetQuickFiltersResolver(
      @Nonnull final EntityClient entityClient,
      @Nonnull final ViewService viewService,
      @Nullable final SearchQuickFiltersConfiguration config,
      @Nullable final Integer defaultMaxAggValues) {
    _entityClient = entityClient;
    _viewService = viewService;
    _defaultMaxAggValues =
        defaultMaxAggValues != null ? defaultMaxAggValues : new SearchFlags().getMaxAggValues();
    _platformCount =
        resolveCount(
            "platformCount",
            config != null ? config.getPlatformCount() : null,
            DEFAULT_PLATFORM_COUNT);
    _sourceEntityCount =
        resolveCount(
            "sourceEntityCount",
            config != null ? config.getSourceEntityCount() : null,
            DEFAULT_SOURCE_ENTITY_COUNT);
    _datahubEntityCount =
        resolveCount(
            "datahubEntityCount",
            config != null ? config.getDatahubEntityCount() : null,
            DEFAULT_DATAHUB_ENTITY_COUNT);
  }

  /** Unset or negative counts fall back to the default. Zero hides that group of quick filters. */
  private static int resolveCount(
      @Nonnull final String name, @Nullable final Integer configured, final int defaultCount) {
    if (configured == null) {
      return defaultCount;
    }
    if (configured < 0) {
      log.warn(
          "Ignoring negative searchQuickFilters.{}={}; using default {}",
          name,
          configured,
          defaultCount);
      return defaultCount;
    }
    return configured;
  }

  public CompletableFuture<GetQuickFiltersResult> get(final DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final GetQuickFiltersInput input =
        bindArgument(environment.getArgument("input"), GetQuickFiltersInput.class);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final GetQuickFiltersResult result = new GetQuickFiltersResult();
          final List<QuickFilter> quickFilters = new ArrayList<>();

          try {
            final OperationContext opContext = context.getOperationContext();
            final DataHubViewInfo maybeResolvedView =
                (input.getViewUrn() != null)
                    ? resolveView(opContext, _viewService, UrnUtils.getUrn(input.getViewUrn()))
                    : null;
            final List<String> entityNames = getEntityNamesToSearch(opContext, maybeResolvedView);
            // An empty list would search every index, so return no quick filters, matching
            // searchAcrossEntities.
            if (entityNames.isEmpty()) {
              result.setQuickFilters(quickFilters);
              return result;
            }
            final SearchResult searchResult =
                getSearchResults(opContext, maybeResolvedView, entityNames);
            final AggregationMetadataArray aggregations =
                searchResult.getMetadata().getAggregations();

            quickFilters.addAll(getPlatformQuickFilters(context, aggregations));
            quickFilters.addAll(getEntityTypeQuickFilters(context, aggregations));
          } catch (Exception e) {
            log.error("Failed getting quick filters", e);
            throw new RuntimeException("Failed to to get quick filters", e);
          }

          result.setQuickFilters(quickFilters);
          return result;
        },
        this.getClass().getSimpleName(),
        "get");
  }

  /**
   * Do a star search with view filter applied to get info about all data in this instance. Only the
   * platform and entity type aggregations are requested, with enough buckets that every searched
   * entity type and the top platforms are returned, and never fewer than defaultMaxAggValues. The
   * search layer still caps buckets at elasticsearch.search.maxTermBucketSize.
   */
  private SearchResult getSearchResults(
      @Nonnull final OperationContext opContext,
      @Nullable final DataHubViewInfo maybeResolvedView,
      @Nonnull final List<String> entityNames)
      throws Exception {
    final int maxAggValues =
        Math.max(_defaultMaxAggValues, Math.max(entityNames.size(), _platformCount));

    return _entityClient.searchAcrossEntities(
        opContext.withSearchFlags(
            flags ->
                flags
                    .setSkipAggregates(false)
                    .setIncludeDefaultFacets(false)
                    .setMaxAggValues(maxAggValues)),
        entityNames,
        "*",
        maybeResolvedView != null
            ? FilterUtils.combineFilters(null, maybeResolvedView.getDefinition().getFilter())
            : null,
        0,
        0,
        Collections.emptyList(),
        List.of(PLATFORM, ENTITY_FILTER_NAME));
  }

  /** The default search entity types, narrowed to the view's entity types when a view is set. */
  @Nonnull
  private static List<String> getEntityNamesToSearch(
      @Nonnull final OperationContext opContext,
      @Nullable final DataHubViewInfo maybeResolvedView) {
    final List<String> defaultEntityNames = getSearchEntityNames(opContext);
    return maybeResolvedView != null
        ? SearchUtils.intersectEntityTypes(
            defaultEntityNames, maybeResolvedView.getDefinition().getEntityTypes())
        : defaultEntityNames;
  }

  /**
   * Get platforms and their count from an aggregations array, sorts by entity count, and map the
   * top platformCount to quick filters
   */
  private List<QuickFilter> getPlatformQuickFilters(
      @Nullable QueryContext context, @Nonnull final AggregationMetadataArray aggregations) {
    final List<QuickFilter> platforms = new ArrayList<>();
    final Optional<AggregationMetadata> platformAggregations =
        aggregations.stream().filter(agg -> agg.getName().equals(PLATFORM)).findFirst();
    if (platformAggregations.isPresent()) {
      final List<FilterValue> sortedPlatforms =
          platformAggregations.get().getFilterValues().stream()
              .sorted(Comparator.comparingLong(val -> -val.getFacetCount()))
              .collect(Collectors.toList());
      sortedPlatforms.forEach(
          platformFilter -> {
            if (platforms.size() < _platformCount && platformFilter.getFacetCount() > 0) {
              platforms.add(mapQuickFilter(context, PLATFORM, platformFilter));
            }
          });
    }

    // return platforms sorted alphabetically by their name
    return platforms.stream()
        .sorted(Comparator.comparing(QuickFilter::getValue))
        .collect(Collectors.toList());
  }

  /**
   * Gets entity type quick filters from search aggregations. First, get source entity type quick
   * filters from a prioritized list. Do the same for datathub entity types, skipping any type
   * already added as a source entity type.
   */
  private List<QuickFilter> getEntityTypeQuickFilters(
      @Nullable QueryContext context, @Nonnull final AggregationMetadataArray aggregations) {
    final List<QuickFilter> entityTypes = new ArrayList<>();
    final Optional<AggregationMetadata> entityAggregations =
        aggregations.stream().filter(agg -> agg.getName().equals(ENTITY_FILTER_NAME)).findFirst();

    if (entityAggregations.isPresent()) {
      final Set<String> addedEntityTypes = new HashSet<>();
      final List<QuickFilter> sourceEntityTypeFilters =
          getQuickFiltersFromList(
              context,
              SearchUtils.getPrioritizedSourceEntityTypes(
                  context != null ? context.getOperationContext() : null),
              _sourceEntityCount,
              entityAggregations.get(),
              addedEntityTypes);
      entityTypes.addAll(sourceEntityTypeFilters);

      final List<QuickFilter> dataHubEntityTypeFilters =
          getQuickFiltersFromList(
              context,
              SearchUtils.getPrioritizedDatahubEntityTypes(
                  context != null ? context.getOperationContext() : null),
              _datahubEntityCount,
              entityAggregations.get(),
              addedEntityTypes);
      entityTypes.addAll(dataHubEntityTypeFilters);
    }
    return entityTypes;
  }

  /**
   * Create a quick filters list by looping over prioritized list and adding filters that exist
   * until we reach the maxListSize defined. Types in addedEntityTypes are skipped, and the types
   * added here are recorded in it.
   */
  private List<QuickFilter> getQuickFiltersFromList(
      @Nullable QueryContext context,
      @Nonnull final List<String> prioritizedList,
      final int maxListSize,
      @Nonnull final AggregationMetadata entityAggregations,
      @Nonnull final Set<String> addedEntityTypes) {
    final List<QuickFilter> entityTypes = new ArrayList<>();
    prioritizedList.forEach(
        entityType -> {
          if (entityTypes.size() < maxListSize) {
            final Optional<FilterValue> entityFilter =
                entityAggregations.getFilterValues().stream()
                    .filter(val -> val.getValue().equalsIgnoreCase(entityType))
                    .findFirst();
            if (entityFilter.isPresent()
                && entityFilter.get().getFacetCount() > 0
                && addedEntityTypes.add(entityFilter.get().getValue())) {
              entityTypes.add(mapQuickFilter(context, ENTITY_FILTER_NAME, entityFilter.get()));
            }
          }
        });

    return entityTypes;
  }

  private QuickFilter mapQuickFilter(
      @Nullable QueryContext context,
      @Nonnull final String field,
      @Nonnull final FilterValue filterValue) {
    final boolean isEntityTypeFilter = field.equals(ENTITY_FILTER_NAME);
    final QuickFilter quickFilter = new QuickFilter();
    quickFilter.setField(field);
    quickFilter.setValue(convertFilterValue(filterValue.getValue(), isEntityTypeFilter));
    if (filterValue.getEntity() != null) {
      final Entity entity = UrnToEntityMapper.map(context, filterValue.getEntity());
      quickFilter.setEntity(entity);
    }
    return quickFilter;
  }

  /** If we're working with an entity type filter, we need to convert the value to an EntityType */
  public static String convertFilterValue(String filterValue, boolean isEntityType) {
    if (isEntityType) {
      return EntityTypeMapper.getType(filterValue).toString();
    }
    return filterValue;
  }
}

package com.linkedin.metadata.search.elasticsearch.query.request;

import static com.linkedin.metadata.search.utils.ESUtils.NAME_SUGGESTION;
import static com.linkedin.metadata.search.utils.ESUtils.applyDefaultSearchFilters;

import com.datahub.util.RecordUtils;
import com.datahub.util.exception.ESQueryException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.template.DoubleMap;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.config.ConfigUtils;
import com.linkedin.metadata.config.search.CustomConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.SearchServiceConfiguration;
import com.linkedin.metadata.config.search.custom.CustomSearchConfiguration;
import com.linkedin.metadata.config.search.custom.FieldConfiguration;
import com.linkedin.metadata.config.search.custom.HighlightFields;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.AggregationMetadata;
import com.linkedin.metadata.search.AggregationMetadataArray;
import com.linkedin.metadata.search.ExplainMatch;
import com.linkedin.metadata.search.ExplainMatchArray;
import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.MatchedFieldArray;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.SearchSuggestion;
import com.linkedin.metadata.search.SearchSuggestionArray;
import com.linkedin.metadata.search.api.SearchDocFieldFetchConfig;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.EntitySearchIndexResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MultiEntitySettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFieldModel;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.EntityFilter;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.HighlightCarry;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.MatchEvidence;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.MatchedFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.RenderedQueryFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.SearchHighlightSelection;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.V3AggregationQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.V3SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateRuntimes;
import com.linkedin.metadata.search.elasticsearch.query.v3.RenderedSearchTemplate;
import com.linkedin.metadata.search.features.Features;
import com.linkedin.metadata.search.utils.ESAccessControlUtil;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.search.utils.InvalidSearchHitException;
import com.linkedin.metadata.search.utils.SearchResultUtils;
import com.linkedin.metadata.search.utils.UrnExtractionUtils;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import io.datahubproject.metadata.context.SearchContext;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.lucene.search.Explanation;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.text.Text;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.fetch.subphase.highlight.HighlightField;
import org.opensearch.search.suggest.term.TermSuggestion;

@Slf4j
public class SearchRequestHandler extends BaseRequestHandler {

  private static final Map<SearchHandlerKey, SearchRequestHandler> REQUEST_HANDLER_BY_ENTITY_NAME =
      new ConcurrentHashMap<>();
  private static final String RESCORE_PREFERENCE_PREFIX = "rank-";
  private static final int RESCORE_PREFERENCE_HEX_LENGTH = 32;
  private final List<EntitySpec> entitySpecs;
  private final List<String> entityNames;
  @Getter private final Set<String> defaultQueryFieldNames;
  @Nonnull private final HighlightBuilder highlights;

  private final SearchServiceConfiguration searchServiceConfig;
  private final int maxTermBucketSize;
  private final SearchTemplateRequestApplier templateRequests;
  private final SearchQueryBuilder searchQueryBuilder;

  // Set when keyword reads go to Search V3, whose full-text query reads the shared root fields
  @Nullable private final V3SearchQueryBuilder v3SearchQueryBuilder;

  @Getter @Nullable private final SearchFieldResolver v3SearchFieldResolver;
  // Words shorter than this are dropped by the analyzers, so they never match on V3
  private final int v3MinWordLength;
  // The longest word the V3 analyzers keep, from the analyzer settings this cluster's index is
  // built with. Read on the first matched-field scan, so a handler that never scans, such as one
  // for a count or a browse, reads no analyzer file.
  private final IntSupplier v3MaxWordLength;
  private final AggregationQueryBuilder aggregationQueryBuilder;
  private final Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes;
  private final CustomizedQueryHandler customizedQueryHandler;
  private final Map<PathSpec, String> searchableFieldPaths;

  private final QueryFilterRewriteChain queryFilterRewriteChain;
  @Nullable private final EntityIndexConfiguration entityIndexConfiguration;

  private SearchRequestHandler(
      @Nonnull OperationContext opContext,
      @Nonnull EntitySpec entitySpec,
      @Nonnull ElasticSearchConfiguration configs,
      @Nullable CustomSearchConfiguration customSearchConfiguration,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain,
      @Nonnull SearchServiceConfiguration searchServiceConfig) {
    this(
        opContext,
        ImmutableList.of(entitySpec),
        configs,
        customSearchConfiguration,
        queryFilterRewriteChain,
        searchServiceConfig);
  }

  private SearchRequestHandler(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull ElasticSearchConfiguration configs,
      @Nullable CustomSearchConfiguration customSearchConfiguration,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain,
      @Nonnull SearchServiceConfiguration searchServiceConfig) {
    this.entitySpecs = entitySpecs;
    this.entityNames = entitySpecs.stream().map(EntitySpec::getName).collect(Collectors.toList());
    Map<EntitySpec, List<SearchableAnnotation>> entitySearchAnnotations =
        getSearchableAnnotations();
    List<SearchableAnnotation> annotations =
        entitySearchAnnotations.values().stream()
            .flatMap(List::stream)
            .collect(Collectors.toList());
    defaultQueryFieldNames = getDefaultQueryFieldNames(annotations);
    highlights = getDefaultHighlights(opContext);
    boolean readV3 = EntitySearchIndexResolver.shouldReadV3(configs.getEntityIndex());
    v3SearchFieldResolver =
        readV3
            ? V3SearchFieldModel.forSearchableEntities(opContext.getEntityRegistry()).resolver()
            : null;
    v3SearchQueryBuilder =
        readV3
            ? new V3SearchQueryBuilder(
                configs.getSearch(), customSearchConfiguration, v3SearchFieldResolver)
            : null;
    searchQueryBuilder =
        v3SearchQueryBuilder != null
            ? v3SearchQueryBuilder
            : new SearchQueryBuilder(configs.getSearch(), customSearchConfiguration);
    v3MinWordLength =
        configs.getIndex() != null ? configs.getIndex().getMinSearchFilterLength() : 0;
    final String v3AnalyzerConfig =
        readV3 ? configs.getEntityIndex().getV3().getAnalyzerConfig() : null;
    final Supplier<Integer> v3MaxTokenLength =
        Suppliers.memoize(() -> MultiEntitySettingsBuilder.maxTokenLength(v3AnalyzerConfig));
    v3MaxWordLength = v3MaxTokenLength::get;
    aggregationQueryBuilder =
        readV3
            ? new V3AggregationQueryBuilder(
                configs.getSearch(), entitySearchAnnotations, v3SearchFieldResolver)
            : new AggregationQueryBuilder(configs.getSearch(), entitySearchAnnotations);
    this.searchServiceConfig = searchServiceConfig;
    this.maxTermBucketSize = configs.getSearch().getMaxTermBucketSize();
    searchableFieldTypes = opContext.getSearchContext().getSearchableFieldTypes();
    searchableFieldPaths = opContext.getSearchContext().getSearchableFieldPaths();
    this.queryFilterRewriteChain = queryFilterRewriteChain;
    this.entityIndexConfiguration = configs.getEntityIndex();
    this.customizedQueryHandler =
        CustomizedQueryHandler.builder(configs.getSearch().getCustom(), customSearchConfiguration)
            .build();
    this.templateRequests =
        new SearchTemplateRequestApplier(
            aggregationQueryBuilder,
            maxTermBucketSize,
            entitySpecs,
            v3SearchFieldResolver,
            v3MinWordLength,
            v3MaxWordLength,
            v3SearchQueryBuilder);
  }

  public static SearchRequestHandler getBuilder(
      @Nonnull OperationContext systemOperationContext,
      @Nonnull EntitySpec entitySpec,
      @Nonnull ElasticSearchConfiguration configs,
      @Nullable CustomSearchConfiguration customSearchConfiguration,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain,
      @Nonnull SearchServiceConfiguration searchServiceConfiguration) {
    return getBuilder(
        systemOperationContext,
        ImmutableList.of(entitySpec),
        configs,
        customSearchConfiguration,
        queryFilterRewriteChain,
        searchServiceConfiguration);
  }

  public static SearchRequestHandler getBuilder(
      @Nonnull OperationContext systemOperationContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull ElasticSearchConfiguration configs,
      @Nullable CustomSearchConfiguration customSearchConfiguration,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain,
      @Nonnull SearchServiceConfiguration searchServiceConfiguration) {
    return REQUEST_HANDLER_BY_ENTITY_NAME.computeIfAbsent(
        new SearchHandlerKey(
            ImmutableList.copyOf(entitySpecs),
            configs,
            customSearchConfiguration,
            queryFilterRewriteChain,
            searchServiceConfiguration,
            new SearchFieldMetadataIdentity(systemOperationContext.getSearchContext())),
        k ->
            new SearchRequestHandler(
                systemOperationContext,
                entitySpecs,
                configs,
                customSearchConfiguration,
                queryFilterRewriteChain,
                searchServiceConfiguration));
  }

  private Map<EntitySpec, List<SearchableAnnotation>> getSearchableAnnotations() {
    return entitySpecs.stream()
        .map(
            spec ->
                Pair.of(
                    spec,
                    spec.getSearchableFieldSpecs().stream()
                        .map(SearchableFieldSpec::getSearchableAnnotation)
                        .collect(Collectors.toList())))
        .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
  }

  @VisibleForTesting
  private Set<String> getDefaultQueryFieldNames(List<SearchableAnnotation> annotations) {
    return Stream.concat(
            annotations.stream()
                .filter(SearchableAnnotation::isQueryByDefault)
                .map(SearchableAnnotation::getFieldName),
            Stream.of("urn"))
        .collect(Collectors.toSet());
  }

  @Override
  protected Collection<String> getValidQueryFieldNames() {
    return searchableFieldTypes.keySet();
  }

  public BoolQueryBuilder getFilterQuery(
      @Nonnull OperationContext opContext, @Nullable Filter filter) {
    final boolean readV3 = EntitySearchIndexResolver.shouldReadV3(entityIndexConfiguration);
    BoolQueryBuilder filterQuery =
        ESUtils.buildFilterQuery(
            readV3 ? EntityFilter.toEntityFilter(opContext, filter) : filter,
            false,
            searchableFieldTypes,
            opContext,
            queryFilterRewriteChain,
            v3SearchFieldResolver,
            entityNames);
    return applyDefaultSearchFilters(
        opContext, entityNames, filter, filterQuery, entityIndexConfiguration);
  }

  public static BoolQueryBuilder getFilterQuery(
      @Nonnull OperationContext opContext,
      @Nonnull final List<String> entityNames,
      @Nullable Filter filter,
      Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain) {
    return getFilterQuery(
        opContext, entityNames, filter, searchableFieldTypes, queryFilterRewriteChain, null);
  }

  public static BoolQueryBuilder getFilterQuery(
      @Nonnull OperationContext opContext,
      @Nonnull final List<String> entityNames,
      @Nullable Filter filter,
      Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain,
      @Nullable EntityIndexConfiguration entityIndexConfiguration) {
    return getFilterQuery(
        opContext,
        entityNames,
        filter,
        searchableFieldTypes,
        queryFilterRewriteChain,
        entityIndexConfiguration,
        null);
  }

  /**
   * {@code fieldResolver} is the resolver cached on a {@link SearchRequestHandler}. This method
   * does not build one: constructing it walks every searchable field of the entity specs.
   */
  public static BoolQueryBuilder getFilterQuery(
      @Nonnull OperationContext opContext,
      @Nonnull final List<String> entityNames,
      @Nullable Filter filter,
      Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain,
      @Nullable EntityIndexConfiguration entityIndexConfiguration,
      @Nullable SearchFieldResolver fieldResolver) {
    final boolean readV3 = EntitySearchIndexResolver.shouldReadV3(entityIndexConfiguration);
    BoolQueryBuilder filterQuery =
        ESUtils.buildFilterQuery(
            readV3 ? EntityFilter.toEntityFilter(opContext, filter) : filter,
            false,
            searchableFieldTypes,
            opContext,
            queryFilterRewriteChain,
            readV3 ? fieldResolver : null,
            entityNames);
    return applyDefaultSearchFilters(
        opContext, entityNames, filter, filterQuery, entityIndexConfiguration);
  }

  /**
   * Constructs the search query based on the query request.
   *
   * <p>TODO: This part will be replaced by searchTemplateAPI when the elastic is upgraded to 6.4 or
   * later
   *
   * @param input the search input text
   * @param filter the search filter
   * @param from index to start the search from
   * @param size the number of search hits to return
   * @param facets list of facets we want aggregations for
   * @return a valid search request
   */
  @Nonnull
  @WithSpan
  public SearchRequest getSearchRequest(
      @Nonnull OperationContext opContext,
      @Nonnull String input,
      @Nullable Filter filter,
      List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size,
      @Nonnull List<String> facets) {
    if (templatesActive(opContext)) {
      return prepareSearchRequest(
              opContext, input, filter, sortCriteria, from, size, facets, null, false)
          .request();
    }

    SearchFlags searchFlags = opContext.getSearchContext().getSearchFlags();
    SearchRequest searchRequest = new SearchRequest();
    applySearchType(searchRequest, opContext);
    SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();

    searchSourceBuilder.from(from);
    searchSourceBuilder.size(ConfigUtils.applyLimit(searchServiceConfig, size));
    applyFetchSource(
        searchSourceBuilder,
        searchFlags,
        getV3MatchedFieldSources(opContext, searchFlags, input, size));

    BoolQueryBuilder filterQuery = getFilterQuery(opContext, filter);
    searchSourceBuilder.query(
        QueryBuilders.boolQuery()
            .must(getQuery(opContext, input, Boolean.TRUE.equals(searchFlags.isFulltext())))
            .filter(filterQuery));
    if (Boolean.FALSE.equals(searchFlags.isSkipAggregates())) {
      aggregationQueryBuilder
          .getAggregations(opContext, facets)
          .forEach(searchSourceBuilder::aggregation);
    }
    // Search V3 finds matched fields after the query instead (see MatchedFields)
    if (v3SearchQueryBuilder == null && Boolean.FALSE.equals(searchFlags.isSkipHighlighting())) {
      // Apply custom highlight configuration
      HighlightBuilder highlightBuilder = getHighlightBuilder(opContext, searchFlags);
      searchSourceBuilder.highlighter(highlightBuilder);
    }

    ESUtils.buildSortOrder(
        searchSourceBuilder,
        sortCriteria,
        entitySpecs,
        v3SearchFieldResolver,
        opContext,
        opContext.getAspectRetriever());

    if ((size == null || size != 0) && Boolean.TRUE.equals(searchFlags.isGetSuggestions())) {
      ESUtils.buildNameSuggestions(
          searchSourceBuilder, input, v3SearchQueryBuilder == null ? "_entityName" : "name");
    }

    // Enable Elasticsearch explain if requested (use searchFlags parameter directly)
    if (Boolean.TRUE.equals(searchFlags.isIncludeExplain())) {
      searchSourceBuilder.explain(true);
    }

    searchRequest.source(searchSourceBuilder);
    log.debug("Search request is: {}", searchRequest);
    return searchRequest;
  }

  /**
   * Constructs the search query based on the query request.
   *
   * <p>TODO: This part will be replaced by searchTemplateAPI when the elastic is upgraded to 6.4 or
   * later
   *
   * @param input the search input text
   * @param filter the search filter
   * @param sort sort values of the last result of the previous page
   * @param size the number of search hits to return
   * @return a valid search request
   */
  @Nonnull
  @WithSpan
  public SearchRequest getSearchRequest(
      @Nonnull OperationContext opContext,
      @Nonnull String input,
      @Nullable Filter filter,
      List<SortCriterion> sortCriteria,
      @Nullable Object[] sort,
      @Nullable String pitId,
      @Nullable String keepAlive,
      @Nullable Integer size,
      @Nonnull List<String> facets) {
    if (templatesActive(opContext)) {
      return prepareSearchRequest(
              opContext,
              input,
              filter,
              sortCriteria,
              sort,
              pitId,
              keepAlive,
              size,
              facets,
              null,
              scrollRequest())
          .request();
    }
    SearchFlags searchFlags = opContext.getSearchContext().getSearchFlags();
    SearchRequest searchRequest = new PITAwareSearchRequest();
    applySearchType(searchRequest, opContext);

    SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();

    ESUtils.setSearchAfter(searchSourceBuilder, sort, pitId, keepAlive);
    ESUtils.setSliceOptions(searchSourceBuilder, searchFlags.getSliceOptions());

    searchSourceBuilder.size(ConfigUtils.applyLimit(searchServiceConfig, size));
    applyFetchSource(
        searchSourceBuilder,
        searchFlags,
        getV3MatchedFieldSources(opContext, searchFlags, input, size));

    BoolQueryBuilder filterQuery = getFilterQuery(opContext, filter);
    searchSourceBuilder.query(
        QueryBuilders.boolQuery()
            .must(getQuery(opContext, input, Boolean.TRUE.equals(searchFlags.isFulltext())))
            .filter(filterQuery));
    if (Boolean.FALSE.equals(searchFlags.isSkipAggregates())) {
      aggregationQueryBuilder
          .getAggregations(opContext, facets)
          .forEach(searchSourceBuilder::aggregation);
    }
    // Search V3 finds matched fields after the query instead (see MatchedFields)
    if (v3SearchQueryBuilder == null && Boolean.FALSE.equals(searchFlags.isSkipHighlighting())) {
      // Apply custom highlight configuration
      HighlightBuilder highlightBuilder = getHighlightBuilder(opContext, searchFlags);
      searchSourceBuilder.highlighter(highlightBuilder);
    }
    ESUtils.buildSortOrder(
        searchSourceBuilder,
        sortCriteria,
        entitySpecs,
        v3SearchFieldResolver,
        opContext,
        opContext.getAspectRetriever());

    // Enable Elasticsearch explain if requested (use searchFlags parameter directly)
    if (Boolean.TRUE.equals(searchFlags.isIncludeExplain())) {
      searchSourceBuilder.explain(true);
    }

    searchRequest.source(searchSourceBuilder);
    log.debug("Search request is: {}", searchRequest);
    searchRequest.indicesOptions(null);

    return searchRequest;
  }

  @Nonnull
  public PreparedSearchRequest prepareSearchRequest(
      @Nonnull OperationContext opContext,
      @Nonnull String input,
      @Nullable Filter filter,
      @Nullable List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size,
      @Nonnull List<String> facets,
      @Nullable String renderUrn,
      boolean scroll) {
    SearchFlags searchFlags = opContext.getSearchContext().getSearchFlags();
    SearchRequest searchRequest = new SearchRequest();
    SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
    searchSourceBuilder.from(from);
    searchSourceBuilder.size(ConfigUtils.applyLimit(searchServiceConfig, size));
    BoolQueryBuilder filterQuery = getFilterQuery(opContext, filter);
    SearchQueryPlan queryPlan =
        searchQueryBuilder.buildPlan(
            opContext,
            entitySpecs,
            input,
            Boolean.TRUE.equals(searchFlags.isFulltext()),
            renderUrn,
            scroll);
    applyTemplateSearchType(searchRequest, queryPlan.template());
    searchSourceBuilder.query(
        QueryBuilders.boolQuery().must(queryPlan.query()).filter(filterQuery));
    boolean templateSort =
        templateRequests.apply(
            opContext,
            searchSourceBuilder,
            searchFlags,
            sortCriteria,
            facets,
            queryPlan.template(),
            scroll,
            size,
            input);
    if (Boolean.TRUE.equals(searchFlags.isIncludeExplain())) {
      searchSourceBuilder.explain(true);
    }
    applyRescorePreference(searchRequest, searchSourceBuilder, opContext, input, filter);
    searchRequest.source(searchSourceBuilder);
    return new PreparedSearchRequest(searchRequest, queryPlan.template(), templateSort);
  }

  @Nonnull
  public PreparedSearchRequest prepareSearchRequest(
      @Nonnull OperationContext opContext,
      @Nonnull String input,
      @Nullable Filter filter,
      @Nullable List<SortCriterion> sortCriteria,
      @Nullable Object[] sort,
      @Nullable String pitId,
      @Nullable String keepAlive,
      @Nullable Integer size,
      @Nonnull List<String> facets,
      @Nullable String renderUrn,
      boolean scroll) {
    SearchFlags searchFlags = opContext.getSearchContext().getSearchFlags();
    SearchRequest searchRequest = new PITAwareSearchRequest();
    SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
    ESUtils.setSearchAfter(searchSourceBuilder, sort, pitId, keepAlive);
    ESUtils.setSliceOptions(searchSourceBuilder, searchFlags.getSliceOptions());
    searchSourceBuilder.size(ConfigUtils.applyLimit(searchServiceConfig, size));
    BoolQueryBuilder filterQuery = getFilterQuery(opContext, filter);
    SearchQueryPlan queryPlan =
        searchQueryBuilder.buildPlan(
            opContext,
            entitySpecs,
            input,
            Boolean.TRUE.equals(searchFlags.isFulltext()),
            renderUrn,
            scroll);
    applyTemplateSearchType(searchRequest, queryPlan.template());
    searchSourceBuilder.query(
        QueryBuilders.boolQuery().must(queryPlan.query()).filter(filterQuery));
    boolean templateSort =
        templateRequests.apply(
            opContext,
            searchSourceBuilder,
            searchFlags,
            sortCriteria,
            facets,
            queryPlan.template(),
            scroll,
            size,
            input);
    if (Boolean.TRUE.equals(searchFlags.isIncludeExplain())) {
      searchSourceBuilder.explain(true);
    }
    applyRescorePreference(searchRequest, searchSourceBuilder, opContext, input, filter);
    searchRequest.source(searchSourceBuilder);
    searchRequest.indicesOptions(null);
    return new PreparedSearchRequest(searchRequest, queryPlan.template(), templateSort);
  }

  private static boolean templatesActive(@Nonnull OperationContext opContext) {
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    return coordinator != null && coordinator.executes(opContext);
  }

  /**
   * The scroll-shaped search API, including the first page. Search-after, the PIT, and keep-alive
   * are null until the caller continues. Template rescore stays off for every page of that scroll.
   */
  public static boolean scrollRequest() {
    return true;
  }

  /**
   * A rescored request sorts by score alone, since the engines reject a tie-break sort beside a
   * rescore. Equal scores then keep the engine's order, which can differ between shard copies. The
   * preference sends every page of one search to the same copies, so a page boundary inside a tie
   * does not repeat or skip a hit, while other searches still spread across copies. One search is
   * what the search result cache keys a page by, less the page, the sort and the facets: the search
   * context id, which holds the resolved template and the viewer, the entity types, the query and
   * the filter. A custom preference may not start with {@code _}.
   *
   * <p>A custom preference turns off adaptive replica selection for that search. A popular rescored
   * search, shared by callers with the same access, therefore always reads the same shard copies,
   * while different searches still spread across them.
   */
  private void applyRescorePreference(
      @Nonnull SearchRequest searchRequest,
      @Nonnull SearchSourceBuilder searchSourceBuilder,
      @Nonnull OperationContext opContext,
      @Nonnull String input,
      @Nullable Filter filter) {
    if (searchSourceBuilder.rescores() == null || searchSourceBuilder.rescores().isEmpty()) {
      return;
    }
    List<String> entityTypes = entityNames.stream().distinct().sorted().toList();
    Hasher hasher = Hashing.sha256().newHasher();
    putPreferencePart(hasher, opContext.getSearchContextId());
    hasher.putInt(entityTypes.size());
    entityTypes.forEach(entityType -> putPreferencePart(hasher, entityType));
    putPreferencePart(hasher, input);
    putPreferencePart(hasher, filter == null ? null : RecordUtils.toJsonString(filter));
    searchRequest.preference(
        RESCORE_PREFERENCE_PREFIX
            + hasher.hash().toString().substring(0, RESCORE_PREFERENCE_HEX_LENGTH));
  }

  /** Length-prefixed, so no two different sequences of parts hash the same bytes. */
  private static void putPreferencePart(@Nonnull Hasher hasher, @Nullable String part) {
    if (part == null) {
      hasher.putInt(-1);
      return;
    }
    hasher.putInt(part.length()).putString(part, StandardCharsets.UTF_8);
  }

  /** The Java query builder uses {@code SearchFlags.searchType}. */
  private void applySearchType(SearchRequest searchRequest, OperationContext opContext) {
    applyResolvedSearchType(
        searchRequest, opContext.getSearchContext().getSearchFlags().getSearchType());
  }

  /**
   * A template request uses the resolved template search type. Unset is query-then-fetch, so DFS
   * stays off unless the template sets it. The request flag is not consulted.
   */
  private void applyTemplateSearchType(
      SearchRequest searchRequest, @Nullable RenderedSearchTemplate template) {
    String searchType =
        template != null && template.searchType() != null
            ? template.searchType().name()
            : SearchType.QUERY_THEN_FETCH.name();
    applyResolvedSearchType(searchRequest, searchType);
  }

  private static void applyResolvedSearchType(
      SearchRequest searchRequest, @Nullable String searchType) {
    if (SearchType.DFS_QUERY_THEN_FETCH.name().equalsIgnoreCase(searchType)) {
      searchRequest.searchType(SearchType.DFS_QUERY_THEN_FETCH);
    } else {
      searchRequest.searchType(SearchType.QUERY_THEN_FETCH);
    }
  }

  /**
   * Returns a {@link SearchRequest} given filters to be applied to search query and sort criterion
   * to be applied to search results.
   *
   * @param filters {@link Filter} list of conditions with fields and values
   * @param sortCriteria list of {@link SortCriterion} to be applied to the search results
   * @param from index to start the search from
   * @param size the number of search hits to return
   * @return {@link SearchRequest} that contains the filtered query
   */
  @Nonnull
  public SearchRequest getFilterRequest(
      @Nonnull OperationContext opContext,
      @Nullable Filter filters,
      List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size) {
    SearchRequest searchRequest = new SearchRequest();

    BoolQueryBuilder filterQuery = getFilterQuery(opContext, filters);
    final SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
    searchSourceBuilder.query(filterQuery);
    searchSourceBuilder.from(from).size(ConfigUtils.applyLimit(searchServiceConfig, size));
    ESUtils.buildSortOrder(
        searchSourceBuilder,
        sortCriteria,
        entitySpecs,
        v3SearchFieldResolver,
        opContext,
        opContext.getAspectRetriever());
    searchRequest.source(searchSourceBuilder);

    return searchRequest;
  }

  /**
   * A request with no hits for the facets of {@code urns} inside {@link #getFilterQuery}: the
   * facets of a search template vector rung, which count only the hits it serves.
   */
  @Nonnull
  public SearchRequest getUrnFacetRequest(
      @Nonnull OperationContext opContext,
      @Nullable Filter filter,
      @Nonnull Collection<String> urns,
      @Nonnull List<String> facets) {
    final SearchSourceBuilder searchSourceBuilder =
        new SearchSourceBuilder()
            .size(0)
            .query(
                QueryBuilders.boolQuery()
                    .filter(getFilterQuery(opContext, filter))
                    .filter(QueryBuilders.termsQuery("urn", urns)));
    if (Boolean.FALSE.equals(opContext.getSearchContext().getSearchFlags().isSkipAggregates())) {
      aggregationQueryBuilder
          .getAggregations(opContext, facets)
          .forEach(searchSourceBuilder::aggregation);
    }
    return new SearchRequest().source(searchSourceBuilder);
  }

  /**
   * Get search request to aggregate and get document counts per field value
   *
   * @param field Field to aggregate by
   * @param filter {@link Filter} list of conditions with fields and values
   * @param limit number of aggregations to return
   * @return {@link SearchRequest} that contains the aggregation query
   */
  @Nonnull
  public SearchRequest getAggregationRequest(
      @Nonnull OperationContext opContext,
      @Nonnull String field,
      @Nullable Filter filter,
      @Nullable Integer limit) {

    SearchRequest searchRequest = new SearchRequest();
    BoolQueryBuilder filterQuery = getFilterQuery(opContext, filter);

    final SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
    searchSourceBuilder.query(filterQuery);
    // Value counts are a zero-hit Java aggregation. A template may replace the lexical query
    // later; it does not supply this aggregation, highlighting, rescore, or suggestions.
    searchSourceBuilder.size(0);
    String aggregationField =
        v3SearchFieldResolver != null && v3SearchFieldResolver.contains(field)
            ? v3SearchFieldResolver.exactPath(field, SearchFieldResolver.Intent.FACET)
            : ESUtils.toKeywordField(
                opContext,
                field,
                false,
                opContext.getAspectRetriever(),
                v3SearchFieldResolver != null);
    searchSourceBuilder.aggregation(
        AggregationBuilders.terms(field)
            .field(aggregationField)
            .size(ConfigUtils.applyLimit(searchServiceConfig, limit)));
    searchRequest.source(searchSourceBuilder);

    return searchRequest;
  }

  public QueryBuilder getQuery(
      @Nonnull OperationContext opContext, @Nonnull String query, boolean fulltext) {
    return searchQueryBuilder.buildQuery(opContext, entitySpecs, query, fulltext);
  }

  /**
   * Build the query, optionally the light Stage 1 query without its expensive clauses (fuzzy,
   * wildcard). Null for a light query that a custom configuration leaves without any clause.
   *
   * @see SearchQueryBuilder#buildQuery(OperationContext, List, String, boolean, boolean)
   */
  @Nullable
  public QueryBuilder getQuery(
      @Nonnull OperationContext opContext,
      @Nonnull String query,
      boolean fulltext,
      boolean skipExpensiveClauses) {
    return searchQueryBuilder.buildQuery(
        opContext, entitySpecs, query, fulltext, skipExpensiveClauses);
  }

  private static void applyFetchSource(
      @Nonnull SearchSourceBuilder searchSourceBuilder,
      @Nullable SearchFlags searchFlags,
      @Nonnull Collection<String> matchedFieldSources) {
    Set<String> includes =
        new LinkedHashSet<>(
            SearchDocFieldFetchConfig.resolve(
                SearchDocFieldFetchConfig.DEFAULT_FIELDS_TO_FETCH_ON_SCROLL, searchFlags));
    includes.addAll(matchedFieldSources);
    searchSourceBuilder.fetchSource(includes.toArray(String[]::new), null);
  }

  /**
   * Source paths for the resolved highlight set on a Search V3 keyword read. Empty when that set is
   * empty, on V2, for a count, for a structured query, and for a query with no word, such as {@code
   * *}.
   */
  @Nonnull
  private List<String> getV3MatchedFieldSources(
      @Nonnull OperationContext opContext,
      @Nullable SearchFlags searchFlags,
      @Nullable String input,
      @Nullable Integer size) {
    if (v3SearchQueryBuilder == null
        || searchFlags == null
        || size != null && size == 0
        || !Boolean.TRUE.equals(searchFlags.isFulltext())
        || input == null
        || input.startsWith(SearchQueryBuilder.STRUCTURED_QUERY_PREFIX)
        || !new MatchedFields(
                input, v3MinWordLength, v3MaxWordLength.getAsInt(), List.of(), Set.of())
            .hasQueryWords()) {
      return List.of();
    }
    List<String> selected =
        SearchHighlightSelection.resolve(configuredHighlightNames(searchFlags), searchFlags);
    if (selected.isEmpty()) {
      return List.of();
    }
    Map<String, List<String>> searched =
        v3SearchQueryBuilder.searchedFields(opContext, entitySpecs);
    return SearchHighlightSelection.sourcePaths(
        selected,
        searched,
        searched.keySet(),
        v3SearchQueryBuilder.copiedStructuredPropertyFields(opContext, entitySpecs));
  }

  /** YAML highlight configuration is the base set when no template is executing. */
  @Nonnull
  private List<String> configuredHighlightNames(@Nonnull SearchFlags searchFlags) {
    String fieldConfigLabel =
        customizedQueryHandler.resolveFieldConfiguration(
            searchFlags, CustomConfiguration::getSearchFieldConfigDefault);
    if (!customizedQueryHandler.isHighlightingEnabled(fieldConfigLabel)) {
      return List.of();
    }
    HighlightFields highlightFields = getHighlightFields(fieldConfigLabel);
    if (highlightFields == null) {
      return List.of();
    }
    if (!highlightFields.getReplace().isEmpty()) {
      return new ArrayList<>(highlightFields.getReplace());
    }
    if (!highlightFields.getAdd().isEmpty()) {
      return new ArrayList<>(highlightFields.getAdd());
    }
    return List.of();
  }

  @Nullable
  private HighlightFields getHighlightFields(@Nullable String fieldConfigLabel) {
    CustomSearchConfiguration customSearchConfiguration =
        customizedQueryHandler.getCustomSearchConfiguration();
    if (fieldConfigLabel == null
        || customSearchConfiguration == null
        || customSearchConfiguration.getFieldConfigurations() == null) {
      return null;
    }
    FieldConfiguration fieldConfiguration =
        customSearchConfiguration.getFieldConfigurations().get(fieldConfigLabel);
    return fieldConfiguration == null ? null : fieldConfiguration.getHighlightFields();
  }

  @Override
  protected Stream<String> highlightFieldExpansion(
      @Nonnull OperationContext opContext, @Nonnull String fieldName) {
    // If the field already ends with .*, don't expand it further
    if (fieldName.endsWith(".*")) {
      return Stream.of(fieldName);
    }

    // For normal fields, expand as before
    return Stream.of(fieldName, fieldName + ".*");
  }

  @WithSpan
  public SearchResult extractResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      Filter filter,
      int from,
      @Nullable Integer size) {
    return extractResult(opContext, searchResponse, filter, from, size, (String) null);
  }

  /**
   * @param input the search input, from which Search V3 finds the fields each hit matched on; null
   *     reports none on V3
   */
  @WithSpan
  public SearchResult extractResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      Filter filter,
      int from,
      @Nullable Integer size,
      @Nullable String input) {
    handleShardFailures(opContext, searchResponse);
    int totalCount = (int) searchResponse.getHits().getTotalHits().value;
    Collection<SearchEntity> resultList = getRestrictedResults(opContext, searchResponse, input);
    SearchResultMetadata searchResultMetadata =
        extractSearchResultMetadata(opContext, searchResponse, filter);

    return new SearchResult()
        .setEntities(new SearchEntityArray(resultList))
        .setMetadata(searchResultMetadata)
        .setFrom(from)
        .setPageSize(ConfigUtils.applyLimit(searchServiceConfig, size))
        .setNumEntities(totalCount);
  }

  @WithSpan
  public SearchResult extractResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      Filter filter,
      int from,
      @Nullable Integer size,
      @Nullable RenderedSearchTemplate template) {
    handleShardFailures(opContext, searchResponse);
    int totalCount = (int) searchResponse.getHits().getTotalHits().value;
    Collection<SearchEntity> resultList =
        getRestrictedResults(
            opContext, searchResponse, templateRequests.matchedFieldsOf(opContext, template));
    SearchResultMetadata searchResultMetadata =
        extractSearchResultMetadata(opContext, searchResponse, filter);
    return new SearchResult()
        .setEntities(new SearchEntityArray(resultList))
        .setMetadata(searchResultMetadata)
        .setFrom(from)
        .setPageSize(ConfigUtils.applyLimit(searchServiceConfig, size))
        .setNumEntities(totalCount);
  }

  @WithSpan
  public ScrollResult extractScrollResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      Filter filter,
      @Nullable String keepAlive,
      @Nullable Integer size,
      boolean supportsPointInTime) {
    return extractScrollResult(
        opContext, searchResponse, filter, keepAlive, size, supportsPointInTime, (String) null);
  }

  /**
   * @param input the search input, from which Search V3 finds the fields each hit matched on; null
   *     reports none on V3
   */
  @WithSpan
  public ScrollResult extractScrollResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      Filter filter,
      @Nullable String keepAlive,
      @Nullable Integer size,
      boolean supportsPointInTime,
      @Nullable String input) {
    return extractScrollResult(
        opContext,
        searchResponse,
        filter,
        keepAlive,
        size,
        supportsPointInTime,
        matchedFieldsOf(opContext, input));
  }

  @WithSpan
  public ScrollResult extractScrollResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      Filter filter,
      @Nullable String keepAlive,
      @Nullable Integer size,
      boolean supportsPointInTime,
      @Nullable RenderedSearchTemplate template) {
    return extractScrollResult(
        opContext,
        searchResponse,
        filter,
        keepAlive,
        size,
        supportsPointInTime,
        templateRequests.matchedFieldsOf(opContext, template));
  }

  private ScrollResult extractScrollResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      Filter filter,
      @Nullable String keepAlive,
      @Nullable Integer size,
      boolean supportsPointInTime,
      @Nonnull Function<SearchHit, SearchHitMatches> matchedFields) {
    handleShardFailures(opContext, searchResponse);
    int totalCount = (int) searchResponse.getHits().getTotalHits().value;
    size = ConfigUtils.applyLimit(searchServiceConfig, size);

    // Build per-hit results and attach a per-element scrollId
    final SearchHit[] searchHits = searchResponse.getHits().getHits();
    long expirationTimeMs = 0L;
    // Sliced scrolls open a PIT even when PIT creation is disabled, so key off the response's PIT
    // too. Without an expiration the next page cannot reuse the PIT and opens a new one.
    if (keepAlive != null && (supportsPointInTime || searchResponse.pointInTimeId() != null)) {
      expirationTimeMs =
          TimeValue.parseTimeValue(keepAlive, "expirationTime").getMillis()
              + System.currentTimeMillis();
    }

    List<SearchEntity> results = new ArrayList<>(searchHits.length);
    for (SearchHit hit : searchHits) {
      // Build base SearchEntity — skip hits with missing/invalid URN rather than crashing
      Optional<SearchEntity> maybeEntity = getResultSafely(opContext, hit, matchedFields);
      if (maybeEntity.isEmpty()) {
        continue;
      }
      SearchEntity entity = maybeEntity.get();
      // Compute per-hit scrollId using this hit's sort values
      Object[] sort = hit.getSortValues();
      String perHitScrollId =
          new SearchAfterWrapper(sort, searchResponse.pointInTimeId(), expirationTimeMs)
              .toScrollId();
      // Merge into existing extraFields if present
      StringMap extra = entity.getExtraFields();
      if (extra == null) {
        entity.setExtraFields(new StringMap(Map.of("scrollId", perHitScrollId)));
      } else {
        extra.put("scrollId", perHitScrollId);
        entity.setExtraFields(extra);
      }
      results.add(entity);
    }

    // Apply access control restrictions while preserving order
    Collection<SearchEntity> resultList =
        ESAccessControlUtil.restrictSearchResult(opContext, results);

    SearchResultMetadata searchResultMetadata =
        extractSearchResultMetadata(opContext, searchResponse, filter);

    // Only return next scroll ID if there are more results, indicated by full size results
    String nextScrollId = null;
    if (searchHits.length == size && searchHits.length > 0) {
      Object[] lastSort = searchHits[searchHits.length - 1].getSortValues();
      nextScrollId =
          new SearchAfterWrapper(lastSort, searchResponse.pointInTimeId(), expirationTimeMs)
              .toScrollId();
    }

    ScrollResult scrollResult =
        new ScrollResult()
            .setEntities(new SearchEntityArray(resultList))
            .setMetadata(searchResultMetadata)
            .setPageSize(Math.min(size, totalCount))
            .setNumEntities(totalCount);

    if (nextScrollId != null) {
      scrollResult.setScrollId(nextScrollId);
    }
    return scrollResult;
  }

  /**
   * Surfaces per-shard failures that Elasticsearch reports inside an HTTP 200 response. Without
   * this check, hits from failing shards are silently dropped and entities simply vanish from
   * results. Deterministic failures (query/mapping bugs that fail on every retry, e.g. a terms
   * aggregation on a dynamically-mapped text field) throw so callers see a loud error; transient
   * failures (circuit breakers, timeouts, rejected executions on a busy cluster) keep the partial
   * result and are surfaced via log + metric only.
   */
  @VisibleForTesting
  void handleShardFailures(
      @Nonnull OperationContext opContext, @Nonnull SearchResponse searchResponse) {
    ShardSearchFailure[] shardFailures = searchResponse.getShardFailures();
    if (shardFailures == null || shardFailures.length == 0) {
      return;
    }
    for (ShardSearchFailure failure : shardFailures) {
      if (isDeterministicShardFailure(failure)) {
        throw new ESQueryException(
            String.format(
                "Search response had %d/%d failed shards with a deterministic query failure: %s",
                shardFailures.length, searchResponse.getTotalShards(), shardFailureReason(failure)),
            failure.getCause());
      }
    }
    log.warn(
        "Search response had {}/{} failed shards (transient). First failure: {}",
        shardFailures.length,
        searchResponse.getTotalShards(),
        shardFailureReason(shardFailures[0]));
    opContext
        .getMetricUtils()
        .ifPresent(
            metricUtils ->
                metricUtils.increment(
                    SearchRequestHandler.class, "transientShardFailures", shardFailures.length));
  }

  private static boolean isDeterministicShardFailure(@Nonnull ShardSearchFailure failure) {
    String reason = shardFailureReason(failure).toLowerCase(Locale.ROOT);
    // Covers both the REST-parsed form ("type=illegal_argument_exception") and the local/transport
    // form (the cause's class name), plus the specific fielddata error Lucene emits when a terms
    // aggregation hits a dynamically-mapped text field.
    // NOTE: the ES8 client shim rebuilds shard failures from the reason message alone and drops the
    // exception type, so on ES8 a non-fielddata illegal_argument error lacks the type token and
    // falls through to the transient path (no regression vs pre-change — the text-fielddata symptom
    // that causes the SP poisoning still matches on every backend). Carrying the type through the
    // shim is a follow-up.
    // A clause overflow (too_many_nested_clauses) also repeats for the same query, but it stays
    // here: failing the search would drop the results of the indices that answered too.
    return reason.contains("illegal_argument_exception")
        || reason.contains("illegalargumentexception")
        || reason.contains("text fields are not optimised");
  }

  private static String shardFailureReason(@Nonnull ShardSearchFailure failure) {
    StringBuilder reason = new StringBuilder();
    if (failure.reason() != null) {
      reason.append(failure.reason());
    }
    Throwable cause = failure.getCause();
    if (cause != null) {
      reason.append(' ').append(cause);
    }
    return reason.toString();
  }

  /**
   * How the hits of one response find their matched fields: from the highlights on V2, and on V3
   * from the fetched values of the fields the query searched, which are worked out once for the
   * response, on its first hit. A response with no hits, such as a count's, works out nothing and
   * reads no analyzer settings.
   */
  @Nonnull
  private Function<SearchHit, SearchHitMatches> matchedFieldsOf(
      @Nonnull OperationContext opContext, @Nullable String input) {
    if (v3SearchQueryBuilder == null) {
      return this::extractMatchedFields;
    }
    final Supplier<Function<SearchHit, SearchHitMatches>> v3MatchedFields =
        Suppliers.memoize(() -> v3MatchedFieldsOf(opContext, input));
    return hit -> v3MatchedFields.get().apply(hit);
  }

  @Nonnull
  private Function<SearchHit, SearchHitMatches> v3MatchedFieldsOf(
      @Nonnull OperationContext opContext, @Nullable String input) {
    final List<String> fields =
        getV3MatchedFieldSources(
            opContext, opContext.getSearchContext().getSearchFlags(), input, null);
    if (fields.isEmpty()) {
      return hit -> SearchHitMatches.EMPTY;
    }
    // No template body searched synonyms of its own: only the analyzers' synonym graph applies
    final MatchedFields wordMatcher =
        new MatchedFields(input, v3MinWordLength, v3MaxWordLength.getAsInt(), List.of(), Set.of());
    // A query too short for the analyzers matched only on keyword clauses, so the fields those
    // clauses compared, in the query this search built, are the ones that can hold an exact match.
    // A search reaches this path only when the template rollout does not serve it, so the Java
    // builder's query is the one it ran. It is built again without the rollout's shadow run, which
    // runs once per search.
    final MatchedFields matcher =
        wordMatcher.comparesWholeValuesOnly()
            ? new MatchedFields(
                input,
                v3MinWordLength,
                v3MaxWordLength.getAsInt(),
                List.of(),
                RenderedQueryFields.keywordRoots(getQuery(opContext, input, true, false)))
            : wordMatcher;
    final Map<String, String> labels = V3SearchFieldModel.of(entitySpecs).storedParsedNameLabels();
    SearchFlags flags = opContext.getSearchContext().getSearchFlags();
    boolean explain = flags != null && Boolean.TRUE.equals(flags.isIncludeExplain());
    boolean deferred = HighlightCarry.isDeferred();
    return hit -> {
      Map<String, Object> source = hit.getSourceAsMap();
      if (source == null) {
        return SearchHitMatches.EMPTY;
      }
      if (deferred) {
        Object urn = source.get("urn");
        if (urn != null) {
          HighlightCarry.stash(
              urn.toString(), requested -> matcher.matches(source, fields, labels, requested));
        }
        return SearchHitMatches.EMPTY;
      }
      return matcher.matches(source, fields, labels, explain);
    };
  }

  @Nonnull
  private SearchHitMatches extractMatchedFields(@Nonnull SearchHit hit) {
    // getHighlightFields() and getMatchedQueries() can be null for a valid hit (no highlight / no
    // named-query match). Default them to empty: now that getResultSafely only catches
    // InvalidSearchHitException, an unguarded NPE here would fail the whole search instead of
    // skipping a single bad hit.
    Map<String, HighlightField> highlightedFields = hit.getHighlightFields();
    if (highlightedFields == null) {
      highlightedFields = Map.of();
    }
    // Keep track of unique field values that matched for a given field name
    Map<String, Set<String>> highlightedFieldNamesAndValues = new HashMap<>();
    for (Map.Entry<String, HighlightField> entry : highlightedFields.entrySet()) {
      // Get the field name from source e.g. name.delimited -> name
      Optional<String> fieldName = getFieldName(entry.getKey());
      if (fieldName.isEmpty()) {
        continue;
      }
      if (!highlightedFieldNamesAndValues.containsKey(fieldName.get())) {
        highlightedFieldNamesAndValues.put(fieldName.get(), new HashSet<>());
      }
      for (Text fieldValue : entry.getValue().getFragments()) {
        highlightedFieldNamesAndValues.get(fieldName.get()).add(fieldValue.string());
      }
    }
    // fallback matched query, non-analyzed field
    String[] matchedQueries =
        hit.getMatchedQueries() != null ? hit.getMatchedQueries() : new String[0];
    for (String queryName : matchedQueries) {
      if (!highlightedFieldNamesAndValues.containsKey(queryName)) {
        if (hit.getFields().containsKey(queryName)) {
          for (Object fieldValue : hit.getFields().get(queryName).getValues()) {
            highlightedFieldNamesAndValues
                .computeIfAbsent(queryName, k -> new HashSet<>())
                .add(fieldValue.toString());
          }
        } else {
          highlightedFieldNamesAndValues.put(queryName, Set.of(""));
        }
      }
    }
    return new SearchHitMatches(
        highlightedFieldNamesAndValues.entrySet().stream()
            .flatMap(
                entry ->
                    entry.getValue().stream()
                        .map(value -> new MatchedField().setName(entry.getKey()).setValue(value)))
            .collect(Collectors.toList()),
        List.of());
  }

  private HighlightBuilder getHighlightBuilder(
      @Nonnull OperationContext opContext, @Nonnull SearchFlags searchFlags) {

    // Get field configuration label
    String fieldConfigLabel =
        customizedQueryHandler.resolveFieldConfiguration(
            searchFlags, CustomConfiguration::getSearchFieldConfigDefault);

    // Check if highlighting is enabled for this configuration
    if (!customizedQueryHandler.isHighlightingEnabled(fieldConfigLabel)) {
      return new HighlightBuilder().numOfFragments(0); // Effectively disable highlighting
    }

    // Determine base fields to highlight
    Set<String> baseHighlightFields;
    Set<String> explicitlyConfigured = Set.of();

    if (CollectionUtils.isNotEmpty(searchFlags.getCustomHighlightingFields())) {
      // If custom highlighting fields are specified in search flags, use them as base
      // Use LinkedHashSet to prevent duplicates while maintaining order
      baseHighlightFields = new LinkedHashSet<>(searchFlags.getCustomHighlightingFields());
    } else {
      // Otherwise use default query fields with expansion
      // LinkedHashSet prevents duplicates from expansion
      baseHighlightFields =
          defaultQueryFieldNames.stream()
              .flatMap(field -> highlightFieldExpansion(opContext, field))
              .collect(Collectors.toCollection(LinkedHashSet::new));

      // Apply custom highlight field configuration only when not using custom fields from search
      // flags
      HighlightConfigurationResult highlightConfig =
          customizedQueryHandler.getHighlightFieldConfiguration(
              baseHighlightFields, fieldConfigLabel);

      baseHighlightFields = highlightConfig.getFieldsToHighlight();
      explicitlyConfigured = highlightConfig.getExplicitlyConfiguredFields();
    }

    // Build highlights with the configured fields using the existing method from BaseRequestHandler
    return buildHighlightsWithSelectiveExpansion(
        opContext, baseHighlightFields, explicitlyConfigured);
  }

  @Nonnull
  private Optional<String> getFieldName(String matchedField) {
    return defaultQueryFieldNames.stream().filter(matchedField::startsWith).findFirst();
  }

  private Map<String, Double> extractFeatures(@Nonnull SearchHit searchHit) {
    return ImmutableMap.of(
        Features.Name.SEARCH_BACKEND_SCORE.toString(), (double) searchHit.getScore());
  }

  private SearchEntity getResult(
      @Nonnull OperationContext opContext,
      @Nonnull SearchHit hit,
      @Nonnull Function<SearchHit, SearchHitMatches> matchedFields) {
    SearchHitMatches matches = matchedFields.apply(hit);
    SearchEntity entity =
        new SearchEntity()
            .setEntity(getUrnFromSearchHit(hit))
            .setMatchedFields(new MatchedFieldArray(matches.matched()))
            .setScore(hit.getScore())
            .setFeatures(new DoubleMap(extractFeatures(hit)));
    SearchFlags flags = opContext.getSearchContext().getSearchFlags();
    if (flags != null
        && Boolean.TRUE.equals(flags.isIncludeExplain())
        && !matches.explain().isEmpty()) {
      entity.setExplainMatches(
          new ExplainMatchArray(matches.explain().stream().map(this::toExplain).toList()));
    }
    if (flags != null && CollectionUtils.isNotEmpty(flags.getFetchExtraFields())) {
      entity.setExtraFields(
          SearchResultUtils.toExtraFields(
              opContext.getObjectMapper(), hit.getSourceAsMap(), flags.getFetchExtraFields()));
    }
    // Extract and serialize explanation if available
    if (hit.getExplanation() != null) {
      try {
        String explanationJson =
            serializeExplanation(opContext.getObjectMapper(), hit.getExplanation());
        StringMap extraFields = entity.hasExtraFields() ? entity.getExtraFields() : new StringMap();
        extraFields.put("_explain", explanationJson);
        entity.setExtraFields(extraFields);
      } catch (Exception e) {
        log.warn("Failed to serialize explanation for document: {}", hit.getId(), e);
        // Continue without explanation rather than failing the search
      }
    }
    return entity;
  }

  @Nonnull
  private ExplainMatch toExplain(@Nonnull MatchEvidence evidence) {
    return new ExplainMatch()
        .setField(evidence.field())
        .setValue(evidence.value())
        .setSubfield(evidence.subfield())
        .setMode(evidence.mode())
        .setQuery(evidence.query());
  }

  /**
   * Serializes Elasticsearch Explanation to JSON string.
   *
   * @param objectMapper Jackson ObjectMapper for JSON serialization
   * @param explanation Elasticsearch Explanation object
   * @return JSON string representation of the explanation
   */
  private String serializeExplanation(
      @Nonnull ObjectMapper objectMapper, @Nonnull Explanation explanation)
      throws JsonProcessingException {
    Map<String, Object> explanationMap = explanationToMap(explanation);
    return objectMapper.writeValueAsString(explanationMap);
  }

  /**
   * Recursively converts Explanation to Map for JSON serialization.
   *
   * @param explanation Elasticsearch Explanation object
   * @return Map representation suitable for JSON serialization
   */
  private Map<String, Object> explanationToMap(@Nonnull Explanation explanation) {
    Map<String, Object> map = new HashMap<>();
    map.put("value", explanation.getValue().floatValue());
    map.put("description", explanation.getDescription());
    map.put("match", explanation.isMatch());

    Explanation[] details = explanation.getDetails();
    if (details != null && details.length > 0) {
      List<Map<String, Object>> detailsList = new ArrayList<>();
      for (Explanation detail : details) {
        detailsList.add(explanationToMap(detail));
      }
      map.put("details", detailsList);
    }

    return map;
  }

  /**
   * Builds a {@link SearchEntity} for a hit, returning empty (and skipping the hit) only when its
   * URN is missing or invalid — e.g. documents created by older bootstrap code (see issue #13181).
   *
   * <p>Any other failure is left to propagate: silently swallowing it would mask real bugs and
   * could drop valid results without surfacing the cause. The narrow {@link
   * InvalidSearchHitException} catch ensures only the known, recoverable data-quality condition is
   * tolerated.
   */
  private Optional<SearchEntity> getResultSafely(
      @Nonnull OperationContext opContext,
      @Nonnull SearchHit hit,
      @Nonnull Function<SearchHit, SearchHitMatches> matchedFields) {
    try {
      return Optional.of(getResult(opContext, hit, matchedFields));
    } catch (InvalidSearchHitException e) {
      log.warn(
          "Skipping search hit with invalid or missing URN. Index: {}, ID: {}",
          hit.getIndex(),
          hit.getId(),
          e);
      opContext
          .getMetricUtils()
          .ifPresent(
              metricUtils ->
                  metricUtils.increment(SearchRequestHandler.class, "skippedInvalidSearchHit", 1));
      return Optional.empty();
    }
  }

  /**
   * Gets list of entities returned in the search response, skipping any hits with missing or
   * invalid URN fields (e.g. documents created by older bootstrap code) instead of crashing the
   * entire search operation.
   *
   * @param searchResponse the raw search response from search engine
   * @return List of search entities
   */
  @Nonnull
  private Collection<SearchEntity> getRestrictedResults(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      @Nullable String input) {
    return getRestrictedResults(opContext, searchResponse, matchedFieldsOf(opContext, input));
  }

  @Nonnull
  private Collection<SearchEntity> getRestrictedResults(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      @Nonnull Function<SearchHit, SearchHitMatches> matchedFields) {
    List<SearchEntity> results =
        Arrays.stream(searchResponse.getHits().getHits())
            .flatMap(hit -> getResultSafely(opContext, hit, matchedFields).stream())
            .collect(Collectors.toList());
    return ESAccessControlUtil.restrictSearchResult(opContext, results);
  }

  @Nonnull
  public static Urn urnFromSearchHit(@Nonnull SearchHit hit) {
    return UrnExtractionUtils.extractUrnFromSearchHit(hit);
  }

  private Urn getUrnFromSearchHit(@Nonnull SearchHit hit) {
    return urnFromSearchHit(hit);
  }

  /**
   * Extracts SearchResultMetadata section.
   *
   * @param searchResponse the raw {@link SearchResponse} as obtained from the search engine
   * @param filter the provided Filter to use with Elasticsearch
   * @return {@link SearchResultMetadata} with aggregation and list of urns obtained from {@link
   *     SearchResponse}
   */
  @Nonnull
  private SearchResultMetadata extractSearchResultMetadata(
      @Nonnull OperationContext opContext,
      @Nonnull SearchResponse searchResponse,
      @Nullable Filter filter) {
    final SearchFlags searchFlags = opContext.getSearchContext().getSearchFlags();
    final SearchResultMetadata searchResultMetadata =
        new SearchResultMetadata().setAggregations(new AggregationMetadataArray());

    if (Boolean.FALSE.equals(searchFlags.isSkipAggregates())) {
      final List<AggregationMetadata> aggregationMetadataList =
          aggregationQueryBuilder.extractAggregationMetadata(
              searchResponse, filter, opContext, opContext.getAspectRetriever());
      searchResultMetadata.setAggregations(new AggregationMetadataArray(aggregationMetadataList));
    }

    final List<SearchSuggestion> searchSuggestions = extractSearchSuggestions(searchResponse);
    searchResultMetadata.setSuggestions(new SearchSuggestionArray(searchSuggestions));
    ResolvedSearchTemplate resolved = opContext.getSearchContext().getResolvedSearchTemplate();
    if (searchFlags != null
        && Boolean.TRUE.equals(searchFlags.isIncludeExplain())
        && resolved != null
        && !resolved.getRouteChain().isEmpty()) {
      searchResultMetadata.setRouteChain(new StringArray(resolved.getRouteChain()));
    }

    return searchResultMetadata;
  }

  private List<SearchSuggestion> extractSearchSuggestions(@Nonnull SearchResponse searchResponse) {
    final List<SearchSuggestion> searchSuggestions = new ArrayList<>();
    if (searchResponse.getSuggest() != null) {
      TermSuggestion termSuggestion = searchResponse.getSuggest().getSuggestion(NAME_SUGGESTION);
      if (termSuggestion != null && !termSuggestion.getEntries().isEmpty()) {
        termSuggestion
            .getEntries()
            .get(0)
            .getOptions()
            .forEach(
                suggestOption -> {
                  SearchSuggestion searchSuggestion = new SearchSuggestion();
                  searchSuggestion.setText(String.valueOf(suggestOption.getText()));
                  searchSuggestion.setFrequency(suggestOption.getFreq());
                  searchSuggestion.setScore(suggestOption.getScore());
                  searchSuggestions.add(searchSuggestion);
                });
      }
    }
    return searchSuggestions;
  }

  /**
   * Enhanced cache key implementation to prevent handler cross-contamination in tests.
   *
   * <p>Background: Flaky tests occurred because the cache key (previously just entitySpecs) didn't
   * account for all configuration variants. Identical entitySpecs with different search
   * configurations would incorrectly share handlers, leading to test instability.
   *
   * <p>A handler also copies searchable field metadata out of the {@link SearchContext} it is first
   * built with, so {@link SearchFieldMetadataIdentity} is part of the key as well. Without it, two
   * callers sharing a configuration but not a context get whichever metadata happened to be
   * installed first, and a field the loser's context knows about silently loses its type.
   *
   * <p>This key ensures each unique configuration combination gets its own handler instance.
   */
  @Value
  private static class SearchHandlerKey {
    @Nonnull private final List<EntitySpec> entitySpecs;
    @Nonnull private final ElasticSearchConfiguration configs;
    @Nullable private final CustomSearchConfiguration customSearchConfiguration;
    @Nonnull private final QueryFilterRewriteChain queryFilterRewriteChain;
    @Nonnull private final SearchServiceConfiguration searchServiceConfiguration;
    @Nonnull private final SearchFieldMetadataIdentity searchFieldMetadata;
  }

  /**
   * The searchable field metadata a handler copies out of the {@link SearchContext} it was first
   * built with, as a cache key component.
   *
   * <p>Compared by reference, not by value. {@code SystemOperationContextFactory} builds both maps
   * once per process and every derived context carries the same instances, so identity gives one
   * cache entry per deployment while costing nothing on the search path — a value comparison would
   * hash every searchable field of every entity on each request. Reference comparison also keeps
   * contexts that computed their own maps on separate handlers, which is what test contexts do.
   */
  private static final class SearchFieldMetadataIdentity {
    private final Map<String, Set<SearchableAnnotation.FieldType>> fieldTypes;
    private final Map<PathSpec, String> fieldPaths;

    private SearchFieldMetadataIdentity(@Nonnull SearchContext searchContext) {
      this.fieldTypes = searchContext.getSearchableFieldTypes();
      this.fieldPaths = searchContext.getSearchableFieldPaths();
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof SearchFieldMetadataIdentity)) {
        return false;
      }
      SearchFieldMetadataIdentity that = (SearchFieldMetadataIdentity) other;
      return this.fieldTypes == that.fieldTypes && this.fieldPaths == that.fieldPaths;
    }

    @Override
    public int hashCode() {
      return 31 * System.identityHashCode(fieldTypes) + System.identityHashCode(fieldPaths);
    }
  }
}

package com.linkedin.metadata.search.elasticsearch.query;

import com.datahub.util.exception.ESQueryException;
import com.linkedin.metadata.config.ConfigUtils;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.elasticsearch.query.request.PreparedSearchRequest;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchAfterWrapper;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchRequestHandler;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.HighlightCarry;
import com.linkedin.metadata.search.elasticsearch.query.template.MergedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.template.OwnRungComponent;
import com.linkedin.metadata.search.elasticsearch.query.template.PostProcessComponent;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCandidates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCapabilities;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponent;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentPage;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRequest;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponents;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFailClosedException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateRankingInput;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateRollout;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateRuntimes;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateWalk;
import com.linkedin.metadata.search.elasticsearch.query.v3.RenderedSearchTemplate;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.search.utils.SearchOperation;
import com.linkedin.metadata.search.utils.SearchTookMetrics;
import com.linkedin.search.template.SearchTemplateComponentMode;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;

/**
 * Runs a search, scroll, filter, or explain through the search-template ladder. {@link ESSearchDAO}
 * keeps the request entry points and delegates the template path here.
 */
@Slf4j
final class TemplateSearchExecutor {
  private final ESSearchDAO dao;
  private final TemplateVectorSearch vectorSearch;

  TemplateSearchExecutor(ESSearchDAO dao) {
    this.dao = dao;
    this.vectorSearch = new TemplateVectorSearch(dao);
  }

  /**
   * The template query a search or scroll for the same input would serve. Scroll renders the routed
   * seed and does not walk {@code next}. A search walks the ladder, including a page of size zero,
   * which fails the light page-size select and continues.
   */
  @Nonnull
  QueryBuilder templateExplainQuery(
      @Nonnull OperationContext opContext,
      @Nonnull String query,
      @Nonnull String entityName,
      @Nullable Filter postFilters,
      List<SortCriterion> sortCriteria,
      @Nullable String scrollId,
      @Nullable String keepAlive,
      @Nullable Integer size,
      @Nonnull List<String> facets) {
    boolean scroll = scrollId != null || keepAlive != null;
    List<String> entityNames = List.of(entityName);
    OperationContext bound = bindTemplates(opContext, query, scroll, entityNames);
    ResolvedSearchTemplate resolved = bound.getSearchContext().getResolvedSearchTemplate();
    String renderUrn = resolved == null ? null : resolved.getUrn();
    if (!scroll && renderUrn != null) {
      SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
      SearchTemplateWalk.Served<SearchResult> served =
          SearchTemplateWalk.walk(
              bound,
              coordinator.loader(),
              coordinator.ladderExecutor(),
              renderUrn,
              new SearchTemplateWalk.Request(
                  query,
                  postFilters,
                  sortCriteria,
                  size,
                  entityNames,
                  SearchTemplateWalk.identity()),
              (urn, assigned) -> {
                // A vector rung has no keyword query to explain, so explain fails closed, as
                // scroll does, also from a parallel group
                if (SearchTemplateCapabilities.vectorRetrieval(
                    coordinator.loader().load(bound, urn))) {
                  throw new SearchTemplateFailClosedException(
                      "Search template "
                          + urn
                          + " retrieves by vector and has no keyword query to explain");
                }
                return searchAttempt(
                    bound,
                    urn,
                    assigned,
                    query,
                    normalizeQuery(bound, query),
                    postFilters,
                    sortCriteria,
                    0,
                    size,
                    false,
                    facets);
              },
              (first, entities, total) -> {
                SearchResult copy = new SearchResult();
                copy.setEntities(new SearchEntityArray(entities));
                copy.setMetadata(first.getMetadata());
                copy.setFrom(first.getFrom());
                copy.setPageSize(first.getPageSize());
                copy.setNumEntities(total);
                return copy;
              });
      if (served.urn() != null) {
        renderUrn = served.urn();
      }
    }
    return prepareTemplateSearch(
            bound, entityNames, query, postFilters, sortCriteria, 0, size, facets, renderUrn)
        .prepared()
        .request()
        .source()
        .query();
  }

  /**
   * The query a search for the same input would serve: the light query when it matches anything
   * (counted without fetching hits), else the full query, as {@link ESSearchDAO#searchLightFirst}
   * decides.
   */
  QueryBuilder servedQuery(
      @Nonnull OperationContext opContext,
      @Nonnull String index,
      @Nonnull QueryBuilder fullQuery,
      @Nullable QueryBuilder lightQuery,
      @Nonnull String input)
      throws IOException {
    if (lightQuery == null) {
      return fullQuery;
    }
    QueryBuilder lightSourceQuery = ESSearchDAO.buildLightSourceQuery(fullQuery, lightQuery);
    if (lightSourceQuery == null) {
      return fullQuery;
    }
    SearchRequest countRequest =
        new SearchRequest(index)
            .source(
                new SearchSourceBuilder().query(lightSourceQuery).size(0).trackTotalHitsUpTo(1));
    SearchResponse count =
        SearchTookMetrics.time(
            opContext,
            SearchOperation.ENTITY_SEARCH,
            () ->
                dao.searchClient(opContext, countRequest)
                    .search(opContext, countRequest, RequestOptions.DEFAULT));
    // The decision searchLightFirst makes
    return ESSearchDAO.hasHits(count) || ESSearchDAO.stopsOnEmpty(count, input)
        ? lightSourceQuery
        : fullQuery;
  }

  record SearchExecution<T>(
      @Nonnull T page,
      boolean shardFailed,
      @Nullable RenderedSearchTemplate renderedTemplate,
      boolean templateSort,
      @Nullable SearchResponse response) {}

  record PreparedRequestComponents(
      @Nonnull PreparedSearchRequest prepared,
      @Nullable Filter filter,
      @Nonnull List<EntitySpec> entitySpecs) {}

  /**
   * The context {@code armServed} updated, plus the page that search returned. {@code pageFetched}
   * is true when the served rung fetched only the requested page, not the hybrid window, so the
   * page is not sliced again. See {@link #pageFetched}.
   */
  record BoundSearch(
      @Nonnull OperationContext context, @Nonnull SearchResult result, boolean pageFetched) {}

  /**
   * @param hybridFetchSize the keyword window a hybrid search fetches from offset 0, or 0. A rung
   *     that {@link #pageFetched fetches only the page} ignores it.
   */
  @Nonnull
  BoundSearch searchWithTemplates(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nonnull String input,
      @Nullable Filter postFilters,
      List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size,
      int hybridFetchSize,
      @Nonnull List<String> facets) {
    final int fetchFrom = hybridFetchSize > 0 ? 0 : from;
    final Integer fetchSize = hybridFetchSize > 0 ? hybridFetchSize : size;
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    if (coordinator == null || !coordinator.executes(opContext)) {
      return new BoundSearch(
          opContext,
          searchOnce(
              opContext,
              entityNames,
              input,
              postFilters,
              sortCriteria,
              fetchFrom,
              fetchSize,
              facets),
          false);
    }
    OperationContext bound = bindTemplates(opContext, input, false, entityNames);
    ResolvedSearchTemplate resolved = bound.getSearchContext().getResolvedSearchTemplate();
    if (resolved == null) {
      return new BoundSearch(
          bound,
          searchOnce(
              bound, entityNames, input, postFilters, sortCriteria, fetchFrom, fetchSize, facets),
          false);
    }
    String normalizedQuery = normalizeQuery(bound, input);
    // The vector rungs attempted, so the served rung's kind needs no second template load.
    // Parallel members run on the ladder executor.
    final Set<String> vectorRungs = ConcurrentHashMap.newKeySet();
    SearchTemplateWalk.Served<SearchResult> served =
        SearchTemplateWalk.walk(
            bound,
            coordinator.loader(),
            coordinator.ladderExecutor(),
            resolved.getUrn(),
            new SearchTemplateWalk.Request(
                input,
                postFilters,
                sortCriteria,
                fetchSize,
                entityNames,
                (urn, raw) -> {
                  boolean page =
                      pageFetched(coordinator.loader().load(bound, urn), resolved, entityNames);
                  return componentReorder(
                      bound,
                      urn,
                      raw,
                      input,
                      normalizedQuery,
                      postFilters,
                      sortCriteria,
                      page ? from : fetchFrom,
                      page ? size : fetchSize);
                }),
            // Each rung searches only the requested types its scope assigns it
            (urn, assigned) -> {
              MergedSearchTemplate template = coordinator.loader().load(bound, urn);
              if (SearchTemplateCapabilities.vectorRetrieval(template)) {
                vectorRungs.add(urn);
                return vectorSearch.attempt(
                    bound, template, assigned, input, postFilters, from, size, facets);
              }
              boolean page = pageFetched(template, resolved, entityNames);
              return searchAttempt(
                  bound,
                  urn,
                  assigned,
                  input,
                  normalizedQuery,
                  postFilters,
                  sortCriteria,
                  page ? from : fetchFrom,
                  page ? size : fetchSize,
                  !page && hybridFetchSize > 0,
                  facets);
            },
            (first, entities, total) -> {
              SearchResult copy = new SearchResult();
              copy.setEntities(new SearchEntityArray(entities));
              copy.setMetadata(first.getMetadata());
              copy.setFrom(first.getFrom());
              copy.setPageSize(first.getPageSize());
              copy.setNumEntities(total);
              return copy;
            });
    ResolvedSearchTemplate current = bound.getSearchContext().getResolvedSearchTemplate();
    if (current != null) {
      current.setHighlightFields(served.highlights());
      current.setTemplateSortApplied(served.templateSort());
      current.setVectorServed(served.urn() != null && vectorRungs.contains(served.urn()));
    }
    // Every sort records the served rung, so a keywordRerank search can report that its rerank does
    // not apply. Whether it applies is decided where the page is ranked.
    coordinator.armServed(bound, served.urn());
    return new BoundSearch(
        bound,
        served.page(),
        served.urn() != null
            && pageFetched(coordinator.loader().load(bound, served.urn()), resolved, entityNames));
  }

  /**
   * Whether the rung fetches only the requested page instead of the hybrid window. A vector rung
   * pages its own window. A keywordRerank rung keeps keyword order when the request cannot run
   * document rerank (semantic read is off or the request has no Document) or its scope assigns it
   * no Document, so it has no window to rerank.
   */
  private static boolean pageFetched(
      @Nonnull MergedSearchTemplate template,
      @Nonnull ResolvedSearchTemplate resolved,
      @Nonnull List<String> entityNames) {
    return SearchTemplateCapabilities.vectorRetrieval(template)
        || (SearchTemplateCapabilities.keywordRerank(template)
            && !(resolved.isDocumentRerank()
                && SearchTemplateCapabilities.assignsDocument(template, entityNames)));
  }

  /**
   * Binds the shipped or stored template when the caller has not already chosen one. Search through
   * the cache binds first; a direct search still has to, or the ladder never runs.
   */
  @Nonnull
  private OperationContext bindTemplates(
      @Nonnull OperationContext opContext,
      @Nonnull String query,
      boolean scroll,
      @Nonnull List<String> entityNames) {
    if (opContext.getSearchContext().getResolvedSearchTemplate() != null) {
      return opContext;
    }
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    if (coordinator == null) {
      return opContext;
    }
    return coordinator.bind(opContext, query, scroll, entityNames);
  }

  /**
   * @param hybridWindow whether {@code from} and {@code size} already hold the hybrid keyword
   *     window rather than the requested page
   */
  @Nonnull
  private SearchTemplateWalk.AttemptResult<SearchResult> searchAttempt(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull List<String> entityNames,
      @Nonnull String input,
      @Nullable String normalizedQuery,
      @Nullable Filter postFilters,
      @Nullable List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size,
      boolean hybridWindow,
      @Nonnull List<String> facets) {
    try {
      SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
      int fetchFrom = from;
      Integer fetchSize = size;
      boolean runPostProcess = false;
      boolean postProcessWidened = false;
      if (coordinator != null) {
        MergedSearchTemplate template = coordinator.loader().load(opContext, urn);
        com.linkedin.search.template.SearchTemplateComponent spec = template.getComponent();
        if (!SearchTemplateComponents.empty(spec)
            && spec.getMode() == SearchTemplateComponentMode.OWN_RUNG) {
          Map<String, String> config = SearchTemplateComponents.config(spec);
          SearchTemplateComponent loaded =
              coordinator.components().require(spec.getName(), spec.getVersion(), spec.getMode());
          if (!(loaded instanceof OwnRungComponent implementation)) {
            throw new SearchTemplateException(
                "Search template component "
                    + spec.getName()
                    + ":"
                    + spec.getVersion()
                    + " is not an own-rung component");
          }
          SearchTemplateComponentPage ranked =
              implementation.execute(
                  SearchTemplateComponentRequest.builder()
                      .opContext(opContext)
                      .query(input)
                      .filter(postFilters)
                      .sort(sortCriteria)
                      .from(from)
                      .size(size)
                      .config(config)
                      .mode(spec.getMode())
                      .build());
          SearchResult owned = new SearchResult();
          owned.setEntities(new SearchEntityArray(ranked.hits()));
          owned.setNumEntities((int) Math.min(Integer.MAX_VALUE, Math.max(0, ranked.total())));
          owned.setFrom(from);
          owned.setPageSize(size == null ? ranked.hits().size() : size);
          if (ranked.metadata() != null) {
            owned.setMetadata(ranked.metadata());
          }
          return SearchTemplateWalk.AttemptResult.ok(
              owned,
              owned.getNumEntities(),
              new ArrayList<>(owned.getEntities()),
              List.of(),
              ranked.shardFailed(),
              null,
              null,
              false);
        }
        if (!SearchTemplateComponents.empty(spec)
            && spec.getMode() == SearchTemplateComponentMode.POST_PROCESS) {
          Map<String, String> config = SearchTemplateComponents.config(spec);
          SearchTemplateComponentRequest planned =
              SearchTemplateComponentRequest.builder()
                  .opContext(opContext)
                  .query(input)
                  .filter(postFilters)
                  .sort(sortCriteria)
                  .from(from)
                  .size(size)
                  .config(config)
                  .mode(spec.getMode())
                  .build();
          PostProcessComponent post =
              (PostProcessComponent)
                  coordinator
                      .components()
                      .require(spec.getName(), spec.getVersion(), spec.getMode());
          int window = post.plan(planned, config, template.getRanking());
          if (!SearchTemplateComponents.skip(
              false, size, sortCriteria, from, window, normalizedQuery)) {
            fetchFrom = 0;
            fetchSize = post.fetchSize(from, size, window);
            runPostProcess = true;
            postProcessWidened = fetchSize != null && size != null && fetchSize > size;
          }
        }
      }
      // The request's source includes and the hit stash both read this on the current thread. A
      // parallel ladder member runs without the carry and keeps its whole source.
      boolean deferSource =
          dao.defersMatchedFieldSource()
              && HighlightCarry.isDeferred()
              && (postProcessWidened || hybridWindow);
      SearchExecution<SearchResult> execution;
      SearchTemplateCandidates candidates = null;
      if (runPostProcess) {
        PreparedRequestComponents prepared;
        try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(deferSource)) {
          prepared =
              prepareTemplateSearch(
                  opContext,
                  entityNames,
                  input,
                  postFilters,
                  sortCriteria,
                  fetchFrom,
                  fetchSize,
                  facets,
                  urn);
          execution =
              executeTemplateSearch(
                  opContext,
                  prepared.entitySpecs(),
                  prepared.prepared().request(),
                  prepared.filter(),
                  fetchFrom,
                  fetchSize,
                  prepared.prepared().template(),
                  prepared.prepared().templateSort());
        }
        int mergeWindow = fetchSize == null ? 0 : fetchSize;
        SearchTemplateCandidates.SupplementaryMerge merge =
            TemplateResultSupplements.get()
                .offer(opContext, dao, prepared, normalizedQuery, mergeWindow);
        candidates =
            new SearchTemplateCandidates(
                SearchTemplateCandidates.lookup(execution.response()), merge);
      } else {
        try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(deferSource)) {
          execution =
              searchOnceExecution(
                  opContext,
                  entityNames,
                  input,
                  postFilters,
                  sortCriteria,
                  fetchFrom,
                  fetchSize,
                  facets,
                  urn);
        }
      }
      SearchResult page = execution.page();
      List<SearchEntity> entities =
          page.getEntities() == null ? List.of() : new ArrayList<>(page.getEntities());
      String rendered =
          execution.renderedTemplate() == null
              ? null
              : execution.renderedTemplate().query().toString();
      return SearchTemplateWalk.AttemptResult.ok(
          page,
          page.getNumEntities(),
          entities,
          execution.renderedTemplate() == null
              ? List.of()
              : execution.renderedTemplate().highlights(),
          execution.shardFailed(),
          rendered,
          candidates,
          execution.templateSort());
    } catch (RuntimeException e) {
      return SearchTemplateWalk.AttemptResult.failed(e);
    }
  }

  @Nonnull
  private SearchTemplateWalk.AttemptResult<?> componentReorder(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull SearchTemplateWalk.AttemptResult<?> raw,
      @Nonnull String input,
      @Nullable String normalizedQuery,
      @Nullable Filter postFilters,
      @Nullable List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size) {
    if (!(raw.page() instanceof SearchResult page)) {
      return raw;
    }
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    if (coordinator == null) {
      return raw;
    }
    MergedSearchTemplate template = coordinator.loader().load(opContext, urn);
    com.linkedin.search.template.SearchTemplateComponent spec = template.getComponent();
    // A vector rung orders by vector score, so an inherited component does not reorder its hits
    if (SearchTemplateComponents.empty(spec)
        || spec.getMode() == null
        || SearchTemplateCapabilities.vectorRetrieval(template)) {
      return raw;
    }
    @SuppressWarnings("unchecked")
    SearchTemplateWalk.AttemptResult<SearchResult> typed =
        (SearchTemplateWalk.AttemptResult<SearchResult>) raw;
    List<SearchEntity> hits =
        page.getEntities() == null ? List.of() : new ArrayList<>(page.getEntities());
    SearchTemplateComponentRequest.SearchTemplateComponentRequestBuilder request =
        SearchTemplateComponentRequest.builder()
            .opContext(opContext)
            .query(input)
            .renderedQuery(typed.renderedQuery())
            .filter(postFilters)
            .sort(sortCriteria)
            .from(from)
            .size(size)
            .hits(hits)
            .total(page.getNumEntities())
            .metadata(page.getMetadata())
            .config(SearchTemplateComponents.config(spec))
            .mode(spec.getMode());
    if (spec.getMode() == SearchTemplateComponentMode.POST_PROCESS) {
      SearchFlags flags = opContext.getSearchContext().getSearchFlags();
      PostProcessComponent post =
          (PostProcessComponent)
              coordinator.components().require(spec.getName(), spec.getVersion(), spec.getMode());
      boolean includeExplain = post.includeExplain(flags);
      boolean rescoreEnabled = post.rescoreEnabled(flags);
      SearchTemplateCandidates candidates =
          typed.candidates() == null ? SearchTemplateCandidates.NONE : typed.candidates();
      request.ranking(
          new SearchTemplateRankingInput(
              template.getRanking(),
              candidates,
              normalizedQuery == null ? "" : normalizedQuery,
              includeExplain,
              rescoreEnabled,
              urn));
    }
    return SearchTemplateComponents.reorder(
        coordinator.components(), template, request.build(), typed);
  }

  @Nonnull
  SearchResult searchOnce(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nonnull String input,
      @Nullable Filter postFilters,
      List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size,
      @Nonnull List<String> facets) {
    return searchOnceExecution(
            bindWhole(opContext, input, entityNames),
            entityNames,
            input,
            postFilters,
            sortCriteria,
            from,
            size,
            facets,
            null)
        .page();
  }

  /**
   * Binds a request that renders the bound template once for the caller's entity types and does not
   * walk a ladder: filter, aggregation, and count. As on scroll, a scope that leaves out a
   * requested type fails closed instead of rendering the template for that type.
   */
  @Nonnull
  OperationContext bindWhole(
      @Nonnull OperationContext opContext,
      @Nonnull String input,
      @Nonnull List<String> entityNames) {
    OperationContext bound = bindTemplates(opContext, input, false, entityNames);
    ResolvedSearchTemplate resolved = bound.getSearchContext().getResolvedSearchTemplate();
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(bound);
    if (resolved != null && coordinator != null) {
      SearchTemplateCapabilities.requireWholeScope(
          coordinator.load(bound, resolved.getUrn()), entityNames);
    }
    return bound;
  }

  @Nonnull
  private SearchExecution<SearchResult> searchOnceExecution(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nonnull String input,
      @Nullable Filter postFilters,
      @Nullable List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size,
      @Nonnull List<String> facets,
      @Nullable String renderUrn) {
    PreparedRequestComponents components =
        prepareTemplateSearch(
            opContext,
            entityNames,
            input,
            postFilters,
            sortCriteria,
            from,
            size,
            facets,
            renderUrn);
    return executeTemplateSearch(
        opContext,
        components.entitySpecs(),
        components.prepared().request(),
        components.filter(),
        from,
        size,
        components.prepared().template(),
        components.prepared().templateSort());
  }

  @Nonnull
  ScrollResult scrollWithTemplates(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entities,
      @Nonnull String input,
      @Nullable Filter postFilters,
      List<SortCriterion> sortCriteria,
      @Nullable String scrollId,
      @Nullable String keepAlive,
      @Nullable Integer size) {
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    ResolvedSearchTemplate resolved = opContext.getSearchContext().getResolvedSearchTemplate();
    if (coordinator != null && resolved != null) {
      SearchExecution<ScrollResult> execution =
          scrollOnceExecution(
              opContext,
              entities,
              input,
              postFilters,
              sortCriteria,
              scrollId,
              keepAlive,
              size,
              resolved.getUrn());
      if (execution.renderedTemplate() != null) {
        resolved.setHighlightFields(execution.renderedTemplate().highlights());
      }
      return execution.page();
    }
    return scrollOnceExecution(
            opContext, entities, input, postFilters, sortCriteria, scrollId, keepAlive, size, null)
        .page();
  }

  @Nonnull
  private SearchExecution<ScrollResult> scrollOnceExecution(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entities,
      @Nonnull String input,
      @Nullable Filter postFilters,
      @Nullable List<SortCriterion> sortCriteria,
      @Nullable String scrollId,
      @Nullable String keepAlive,
      @Nullable Integer size,
      @Nullable String renderUrn) {
    final String finalInput = input.isEmpty() ? "*" : input;
    List<EntitySpec> entitySpecs =
        entities.stream()
            .map(name -> opContext.getEntityRegistry().getEntitySpec(name))
            .distinct()
            .collect(Collectors.toList());
    String[] indexArray = dao.entityIndexNames(opContext, entities);
    Filter transformedFilters =
        dao.transformFilter(
            opContext, entities, postFilters, opContext.getSearchContext().getIndexConvention());
    boolean hasSliceOptions = opContext.getSearchContext().getSearchFlags().hasSliceOptions();
    boolean usePIT = (dao.pointInTimeCreationEnabled || hasSliceOptions) && keepAlive != null;
    String pitId =
        usePIT
            ? ESUtils.computePointInTime(
                opContext, scrollId, keepAlive, dao.searchClient(opContext, indexArray), indexArray)
            : null;
    Object[] sort = scrollId != null ? SearchAfterWrapper.fromScrollId(scrollId).getSort() : null;
    PreparedSearchRequest prepared =
        SearchRequestHandler.getBuilder(
                opContext,
                entitySpecs,
                dao.searchConfiguration,
                dao.customSearchConfiguration,
                dao.queryFilterRewriteChain,
                dao.searchServiceConfig)
            .prepareSearchRequest(
                opContext,
                finalInput,
                transformedFilters,
                sortCriteria,
                sort,
                pitId,
                keepAlive,
                size,
                List.of(),
                renderUrn,
                true);
    if (!usePIT) {
      prepared.request().indices(indexArray);
    }
    return executeTemplateScroll(
        opContext,
        entitySpecs,
        prepared.request(),
        transformedFilters,
        keepAlive,
        size,
        prepared.template(),
        prepared.templateSort());
  }

  @Nonnull
  PreparedRequestComponents prepareTemplateSearch(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nonnull String input,
      @Nullable Filter postFilters,
      @Nullable List<SortCriterion> sortCriteria,
      int from,
      @Nullable Integer size,
      @Nonnull List<String> facets,
      @Nullable String renderUrn) {
    final String finalInput = input.isEmpty() ? "*" : input;
    List<EntitySpec> entitySpecs =
        entityNames.stream()
            .map(name -> opContext.getEntityRegistry().getEntitySpec(name))
            .distinct()
            .collect(Collectors.toList());
    Filter transformedFilters =
        dao.transformFilter(
            opContext, entityNames, postFilters, opContext.getSearchContext().getIndexConvention());
    PreparedSearchRequest prepared =
        SearchRequestHandler.getBuilder(
                opContext,
                entitySpecs,
                dao.searchConfiguration,
                dao.customSearchConfiguration,
                dao.queryFilterRewriteChain,
                dao.searchServiceConfig)
            .prepareSearchRequest(
                opContext,
                finalInput,
                transformedFilters,
                sortCriteria,
                from,
                size,
                facets,
                renderUrn,
                false);
    prepared.request().indices(dao.entityIndexNames(opContext, entityNames));
    return new PreparedRequestComponents(prepared, transformedFilters, entitySpecs);
  }

  @Nonnull
  private SearchExecution<SearchResult> executeTemplateSearch(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull SearchRequest searchRequest,
      @Nullable Filter filter,
      int from,
      @Nullable Integer size,
      @Nullable RenderedSearchTemplate template,
      boolean templateSort) {
    SearchResponse searchResponse = null;
    try {
      searchResponse =
          dao.searchClient(opContext, searchRequest)
              .search(opContext, searchRequest, RequestOptions.DEFAULT);
      boolean shardFailed = searchResponse.getFailedShards() > 0 || searchResponse.isTimedOut();
      SearchResult page =
          dao.transformIndexIntoEntityName(
              opContext,
              opContext.getSearchContext().getIndexConvention(),
              SearchRequestHandler.getBuilder(
                      opContext,
                      entitySpecs,
                      dao.searchConfiguration,
                      dao.customSearchConfiguration,
                      dao.queryFilterRewriteChain,
                      dao.searchServiceConfig)
                  .extractResult(
                      opContext,
                      searchResponse,
                      filter,
                      from,
                      ConfigUtils.applyLimit(dao.searchServiceConfig, size),
                      template));
      return new SearchExecution<>(page, shardFailed, template, templateSort, searchResponse);
    } catch (Exception e) {
      log.error("Search query failed", e);
      throw new ESQueryException("Search query failed:", e);
    }
  }

  @Nonnull
  private SearchExecution<ScrollResult> executeTemplateScroll(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull SearchRequest searchRequest,
      @Nullable Filter filter,
      @Nullable String keepAlive,
      @Nullable Integer size,
      @Nullable RenderedSearchTemplate template,
      boolean templateSort) {
    try {
      SearchResponse searchResponse =
          dao.searchClient(opContext, searchRequest)
              .search(opContext, searchRequest, RequestOptions.DEFAULT);
      ScrollResult page =
          dao.transformIndexIntoEntityName(
              opContext,
              opContext.getSearchContext().getIndexConvention(),
              SearchRequestHandler.getBuilder(
                      opContext,
                      entitySpecs,
                      dao.searchConfiguration,
                      dao.customSearchConfiguration,
                      dao.queryFilterRewriteChain,
                      dao.searchServiceConfig)
                  .extractScrollResult(
                      opContext,
                      searchResponse,
                      filter,
                      keepAlive,
                      size,
                      dao.pointInTimeCreationEnabled,
                      template));
      return new SearchExecution<>(
          page,
          searchResponse.getFailedShards() > 0 || searchResponse.isTimedOut(),
          template,
          templateSort,
          null);
    } catch (Exception e) {
      log.error("Search query failed: {}", searchRequest, e);
      throw new ESQueryException("Search query failed:", e);
    }
  }

  @Nonnull
  private static String normalizeQuery(@Nonnull OperationContext opContext, @Nonnull String query) {
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    ResolvedSearchTemplate resolved = opContext.getSearchContext().getResolvedSearchTemplate();
    if (coordinator == null || resolved == null) {
      return query;
    }
    MergedSearchTemplate template = coordinator.loader().load(opContext, resolved.getUrn());
    com.linkedin.search.template.SearchTemplateComponent spec = template.getComponent();
    if (spec == null
        || spec.getMode() != SearchTemplateComponentMode.POST_PROCESS
        || !spec.hasName()
        || spec.getVersion() == null) {
      return query;
    }
    return coordinator
        .components()
        .find(spec.getName(), spec.getVersion())
        .filter(PostProcessComponent.class::isInstance)
        .map(PostProcessComponent.class::cast)
        .map(post -> post.normalizeQuery(query))
        .orElse(query);
  }

  boolean templateReads(@Nonnull OperationContext opContext) {
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    return coordinator != null && coordinator.executes(opContext);
  }

  /**
   * Renders the template for a path whose Java request is not built by {@code SearchQueryBuilder}.
   * The rendered body is not attached to the request.
   */
  void shadowTemplates(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nonnull String query,
      boolean scroll) {
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    if (coordinator == null
        || entityNames.isEmpty()
        || coordinator.effect(opContext) != SearchTemplateRollout.Effect.SHADOW) {
      return;
    }
    List<EntitySpec> entitySpecs = new ArrayList<>();
    for (String entityName : entityNames) {
      entitySpecs.add(opContext.getEntityRegistry().getEntitySpec(entityName));
    }
    boolean fulltext =
        opContext.getSearchContext().getSearchFlags() != null
            && Boolean.TRUE.equals(opContext.getSearchContext().getSearchFlags().isFulltext());
    // Its callers, filter, aggregation, and count, do not walk a ladder
    coordinator.shadow(opContext, entitySpecs, query, fulltext, scroll, false);
  }

  @Nonnull
  QueryBuilder renderedStarQuery(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nullable Filter filter) {
    return prepareTemplateSearch(
            bindWhole(opContext, "*", entityNames),
            entityNames,
            "*",
            filter,
            null,
            0,
            0,
            List.of(),
            null)
        .prepared()
        .request()
        .source()
        .query();
  }
}

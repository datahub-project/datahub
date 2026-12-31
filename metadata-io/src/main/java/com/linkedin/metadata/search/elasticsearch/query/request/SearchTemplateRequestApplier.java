package com.linkedin.metadata.search.elasticsearch.query.request;

import com.google.common.base.Suppliers;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.api.SearchDocFieldFetchConfig;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFieldModel;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.HighlightCarry;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.MatchEvidence;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.MatchedFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.RenderedQueryFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.SearchHighlightSelection;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.SearchHighlightSelection.FieldSources;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.StageMatchedFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.V3SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateJson;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateMatchReport;
import com.linkedin.metadata.search.elasticsearch.query.v3.RenderedSearchTemplate;
import com.linkedin.metadata.search.utils.ESUtils;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.search.SearchHit;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.sort.SortOrder;

/** Template aggregations, rescore, sort, and matched fields. */
public final class SearchTemplateRequestApplier {
  private final AggregationQueryBuilder aggregationQueryBuilder;
  private final int maxTermBucketSize;
  private final List<EntitySpec> entitySpecs;
  @Nullable private final SearchFieldResolver v3SearchFieldResolver;
  private final int v3MinWordLength;
  private final IntSupplier v3MaxWordLength;
  @Nullable private final V3SearchQueryBuilder v3SearchQueryBuilder;

  public SearchTemplateRequestApplier(
      @Nonnull AggregationQueryBuilder aggregationQueryBuilder,
      int maxTermBucketSize,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nullable SearchFieldResolver v3SearchFieldResolver,
      int v3MinWordLength,
      @Nonnull IntSupplier v3MaxWordLength,
      @Nullable V3SearchQueryBuilder v3SearchQueryBuilder) {
    this.aggregationQueryBuilder = aggregationQueryBuilder;
    this.maxTermBucketSize = maxTermBucketSize;
    this.entitySpecs = entitySpecs;
    this.v3SearchFieldResolver = v3SearchFieldResolver;
    this.v3MinWordLength = v3MinWordLength;
    this.v3MaxWordLength = v3MaxWordLength;
    this.v3SearchQueryBuilder = v3SearchQueryBuilder;
  }

  /** Returns whether the template's own sort orders the request. */
  public boolean apply(
      @Nonnull OperationContext opContext,
      @Nonnull SearchSourceBuilder searchSourceBuilder,
      @Nonnull SearchFlags searchFlags,
      @Nullable List<SortCriterion> sortCriteria,
      @Nonnull List<String> facets,
      @Nullable RenderedSearchTemplate template,
      boolean scroll,
      @Nullable Integer size,
      @Nonnull String input) {
    // A count has no hits to rescore or suggest. The lexical query and facets still run,
    // including a ladder that rejects a zero page and continues to the full query. Search V3
    // leaves highlighting off; skipHighlighting does not decide it. Matched fields still need
    // the queried _source paths.
    boolean countOnly = size != null && size == 0;
    // When the attempt reads matched-field source after ranking, the hits carry only what a
    // ranking stage's match-tier scan reads.
    List<String> matchedSources = countOnly ? List.of() : matchedFieldSources(opContext, template);
    if (HighlightCarry.defersSource()) {
      matchedSources = matchTierSources(template, matchedSources);
    }
    String[] includes =
        Stream.concat(
                SearchDocFieldFetchConfig.resolve(
                    SearchDocFieldFetchConfig.DEFAULT_FIELDS_TO_FETCH_ON_SCROLL, searchFlags)
                    .stream(),
                matchedSources.stream())
            .distinct()
            .toArray(String[]::new);
    searchSourceBuilder.fetchSource(includes, null);
    if (Boolean.FALSE.equals(searchFlags.isSkipAggregates())) {
      aggregations(opContext, searchFlags, facets, template)
          .forEach(searchSourceBuilder::aggregation);
    }
    boolean templateSort = false;
    QueryRescorerBuilder rescorer =
        ranks(sortCriteria, template, scroll, countOnly) ? rescorer(template) : null;
    if (rescorer != null) {
      searchSourceBuilder.addRescorer(rescorer);
      // The engines reject any sort beside a rescore except _score alone. Equal scores keep the
      // engine's order; the request preference keeps that order stable across pages.
      searchSourceBuilder.sort(new ScoreSortBuilder().order(SortOrder.DESC));
    } else {
      templateSort = sort(opContext, searchSourceBuilder, sortCriteria, template);
    }
    if (!countOnly && !scroll && Boolean.TRUE.equals(searchFlags.isGetSuggestions())) {
      ESUtils.buildNameSuggestions(searchSourceBuilder, input, "name");
    }
    return templateSort;
  }

  @Nonnull
  private List<AggregationBuilder> aggregations(
      @Nonnull OperationContext opContext,
      @Nonnull SearchFlags searchFlags,
      @Nonnull List<String> facets,
      @Nullable RenderedSearchTemplate template) {
    if (template == null) {
      return aggregationQueryBuilder.getAggregations(opContext, facets);
    }
    if (!Boolean.TRUE.equals(searchFlags.isIncludeDefaultFacets())) {
      return aggregationQueryBuilder.getCallerAggregations(opContext, facets);
    }
    if (template.aggregations() == null || template.aggregations().isEmpty()) {
      return aggregationQueryBuilder.getAggregations(opContext, facets);
    }
    // Entity type and the caller's facets are mandatory. A template may add an aggregation, and a
    // reserved name keeps the Java one. Terms sizes are capped again here so a stored body cannot
    // exceed maxAggValues or maxTermBucketSize.
    Map<String, AggregationBuilder> byName = new LinkedHashMap<>();
    Set<String> reserved = new LinkedHashSet<>();
    for (AggregationBuilder aggregation :
        aggregationQueryBuilder.getEntityTypeAggregations(opContext)) {
      byName.put(aggregation.getName(), aggregation);
      reserved.add(aggregation.getName());
    }
    for (AggregationBuilder aggregation :
        aggregationQueryBuilder.getCallerAggregations(opContext, facets)) {
      if (reserved.add(aggregation.getName())) {
        byName.put(aggregation.getName(), aggregation);
      }
    }
    int requested =
        searchFlags.hasMaxAggValues() && searchFlags.getMaxAggValues() != null
            ? searchFlags.getMaxAggValues()
            : maxTermBucketSize;
    int cap = Math.min(requested, maxTermBucketSize);
    for (AggregationBuilder aggregation : template.aggregations()) {
      if (reserved.contains(aggregation.getName())) {
        continue;
      }
      SearchTemplateJson.clampAggregationSize(aggregation, cap);
      byName.put(aggregation.getName(), aggregation);
    }
    return new ArrayList<>(byName.values());
  }

  /**
   * Whether a page of hits keeps relevance order, so the template's rescore runs: the caller sorts
   * by nothing or by the score alone, and so does the template's own sort when it applies. Any
   * other template sort, like a caller sort, replaces the rescore: the engines reject it beside a
   * rescore, and a child that sets one under a ranked parent keeps its order.
   */
  private static boolean ranks(
      @Nullable List<SortCriterion> sortCriteria,
      @Nullable RenderedSearchTemplate template,
      boolean scroll,
      boolean countOnly) {
    return template != null
        && !scroll
        && !countOnly
        && relevanceSort(sortCriteria)
        && (!ownSortApplies(sortCriteria, template) || scoreOnly(template.sorts()));
  }

  /**
   * The rescorer the request attaches: the raw rescore or the engine stage, whose clauses count
   * toward the leaf limit, and which compiles, only here. A rescorer is attached only through the
   * engine stage, so none reaches the engine without the leaf check.
   */
  @Nullable
  private static QueryRescorerBuilder rescorer(@Nonnull RenderedSearchTemplate template) {
    return template.engineStage() == null ? null : template.engineStage().attach();
  }

  /** Every sort is the score, descending. */
  private static boolean scoreOnly(@Nonnull List<SortBuilder<?>> sorts) {
    return sorts.stream()
        .allMatch(sort -> sort instanceof ScoreSortBuilder && sort.order() == SortOrder.DESC);
  }

  /** The request has no sort and the template's sort section renders one. */
  private static boolean ownSortApplies(
      @Nullable List<SortCriterion> sortCriteria, @Nullable RenderedSearchTemplate template) {
    return template != null
        && (sortCriteria == null || sortCriteria.isEmpty())
        && template.sorts() != null
        && !template.sorts().isEmpty();
  }

  /** Returns whether the template's own sort was applied. A section that renders empty is not. */
  private boolean sort(
      @Nonnull OperationContext opContext,
      @Nonnull SearchSourceBuilder searchSourceBuilder,
      @Nullable List<SortCriterion> sortCriteria,
      @Nullable RenderedSearchTemplate template) {
    if (ownSortApplies(sortCriteria, template)) {
      boolean namesUrn = false;
      for (SortBuilder<?> sort : template.sorts()) {
        searchSourceBuilder.sort(sort);
        if (sort instanceof FieldSortBuilder field && "urn".equals(field.getFieldName())) {
          namesUrn = true;
        }
      }
      if (!namesUrn) {
        searchSourceBuilder.sort(new FieldSortBuilder("urn").order(SortOrder.ASC));
      }
      return true;
    }
    ESUtils.buildSortOrder(
        searchSourceBuilder,
        sortCriteria,
        entitySpecs,
        v3SearchFieldResolver,
        opContext,
        opContext.getAspectRetriever());
    return false;
  }

  /**
   * Matched fields of each hit of one response. The fetched paths and their labels depend only on
   * the request, so they are resolved once, on the response's first hit, rather than for every hit.
   * A response with no hits, such as a count's, resolves nothing and reads no analyzer settings.
   */
  @Nonnull
  public Function<SearchHit, SearchHitMatches> matchedFieldsOf(
      @Nonnull OperationContext opContext, @Nullable RenderedSearchTemplate template) {
    if (template == null) {
      return hit -> SearchHitMatches.EMPTY;
    }
    Supplier<Function<SearchHit, SearchHitMatches>> resolved =
        Suppliers.memoize(() -> resolvedMatchedFieldsOf(opContext, template));
    return hit -> resolved.get().apply(hit);
  }

  @Nonnull
  private Function<SearchHit, SearchHitMatches> resolvedMatchedFieldsOf(
      @Nonnull OperationContext opContext, @Nonnull RenderedSearchTemplate template) {
    String query = template.originalQuery() == null ? "" : template.originalQuery();
    MatchedFields matcher =
        new MatchedFields(
            query,
            v3MinWordLength,
            v3MaxWordLength.getAsInt(),
            template.synonyms(),
            RenderedQueryFields.keywordRoots(template.query()));
    // A query with no words, such as *, matches no field value
    FieldSources queriedFields =
        matcher.hasQueryWords() && template.matchedFields()
            ? queriedFieldSources(opContext, template)
            : FieldSources.NONE;
    FieldSources highlightFields =
        matcher.hasQueryWords() ? highlightFieldSources(opContext, template) : FieldSources.NONE;
    Set<String> callerOptionalFilterFields =
        opContext.getSearchContext().getCallerOptionalFilterFields() == null
            ? Set.of()
            : opContext.getSearchContext().getCallerOptionalFilterFields();
    boolean explain = explains(opContext);
    boolean deferred = HighlightCarry.isDeferred();
    Map<String, String> labels =
        deferred ? V3SearchFieldModel.of(entitySpecs).storedParsedNameLabels() : Map.of();
    List<String> lateFetchPaths =
        deferred && HighlightCarry.defersSource()
            ? fetchPaths(queriedFields, highlightFields)
            : List.of();
    return hit -> {
      if (!deferred) {
        return matchFields(
            hit,
            template,
            query,
            matcher,
            queriedFields,
            highlightFields,
            callerOptionalFilterFields,
            explain);
      }
      Map<String, Object> source = hit.getSourceAsMap();
      Object urn = source == null ? null : source.get("urn");
      if (source != null && urn != null) {
        Map<String, Object> fetched = source;
        String[] matchedQueries =
            hit.getMatchedQueries() != null ? hit.getMatchedQueries() : new String[0];
        if (!lateFetchPaths.isEmpty() && hit.getIndex() != null && hit.getId() != null) {
          HighlightCarry.stashLateFetch(
              urn.toString(),
              new HighlightCarry.DocumentKey(hit.getIndex(), hit.getId()),
              lateFetchPaths,
              (late, requested) ->
                  matchFields(
                      late == null ? null : withSource(fetched, late),
                      matchedQueries,
                      template,
                      query,
                      matcher,
                      queriedFields,
                      highlightFields,
                      callerOptionalFilterFields,
                      requested));
        } else {
          HighlightCarry.stash(
              urn.toString(),
              requested ->
                  matchFields(
                      fetched,
                      matchedQueries,
                      template,
                      query,
                      matcher,
                      queriedFields,
                      highlightFields,
                      callerOptionalFilterFields,
                      requested));
        }
        StageMatchedFields.stash(urn.toString(), fetched, matcher, labels);
      }
      return SearchHitMatches.EMPTY;
    };
  }

  private static boolean explains(@Nonnull OperationContext opContext) {
    SearchFlags flags = opContext.getSearchContext().getSearchFlags();
    return flags != null && Boolean.TRUE.equals(flags.isIncludeExplain());
  }

  @Nonnull
  private static SearchHitMatches matchFields(
      @Nonnull SearchHit hit,
      @Nonnull RenderedSearchTemplate template,
      @Nonnull String query,
      @Nonnull MatchedFields matcher,
      @Nonnull FieldSources queriedFields,
      @Nonnull FieldSources highlightFields,
      @Nonnull Set<String> callerOptionalFilterFields,
      boolean explain) {
    String[] matchedQueries =
        hit.getMatchedQueries() != null ? hit.getMatchedQueries() : new String[0];
    return matchFields(
        hit.getSourceAsMap(),
        matchedQueries,
        template,
        query,
        matcher,
        queriedFields,
        highlightFields,
        callerOptionalFilterFields,
        explain);
  }

  @Nonnull
  private static SearchHitMatches matchFields(
      @Nullable Map<String, Object> source,
      @Nonnull String[] matchedQueries,
      @Nonnull RenderedSearchTemplate template,
      @Nonnull String query,
      @Nonnull MatchedFields matcher,
      @Nonnull FieldSources queriedFields,
      @Nonnull FieldSources highlightFields,
      @Nonnull Set<String> callerOptionalFilterFields,
      boolean explain) {
    Map<String, Set<String>> matched = new LinkedHashMap<>();
    List<MatchEvidence> ordinary = new ArrayList<>();
    if (source != null) {
      scanFields(
          source, matcher, List.of(queriedFields, highlightFields), matched, ordinary, explain);
    }
    if (template.matchedFields()) {
      for (String queryName : matchedQueries) {
        if ((queryName.startsWith(SearchTemplateMatchReport.MATCHED_FIELD_PREFIX)
                || callerOptionalFilterFields.contains(queryName))
            && !SearchTemplateMatchReport.labelAlreadyMatched(matched, queryName)) {
          matched.put(queryName, Set.of(""));
        }
      }
    }
    Set<String> covered =
        template.namedClauses().values().stream()
            .map(RenderedSearchTemplate.NamedClause::path)
            .collect(Collectors.toCollection(LinkedHashSet::new));
    List<MatchEvidence> explained = new ArrayList<>();
    for (MatchEvidence evidence : ordinary) {
      if (!covers(evidence.field(), covered)) {
        explained.add(evidence);
      }
    }
    if (explain) {
      explained.addAll(
          SearchTemplateMatchReport.explain(matched, source, query, template.namedClauses()));
    }
    return new SearchHitMatches(
        SearchTemplateMatchReport.fields(matched, source, query, template.namedClauses()),
        explained);
  }

  /**
   * Scans each label's key together with the stored paths fetched for it in any of {@code sources},
   * so a typed match on any of them is reported ahead of a synonym-only one, then the
   * structured-property paths. A label key keeps its own name when it is also a stored path of
   * another label. {@link #addFirst} keeps one value per field, so a label hit does not hide a
   * different label's stored source and does not report the same label twice.
   */
  private static void scanFields(
      @Nonnull Map<String, Object> source,
      @Nonnull MatchedFields matcher,
      @Nonnull List<FieldSources> sources,
      @Nonnull Map<String, Set<String>> matched,
      @Nonnull List<MatchEvidence> ordinary,
      boolean explain) {
    Map<String, List<String>> pathsByName = new LinkedHashMap<>();
    List<String> direct = new ArrayList<>();
    for (FieldSources fields : sources) {
      for (String key : fields.labelKeys()) {
        addPath(pathsByName, key, key);
      }
      for (String path : fields.fallbackPaths()) {
        addPath(pathsByName, fields.fallbackLabels().getOrDefault(path, path), path);
      }
      fields.direct().stream().filter(path -> !direct.contains(path)).forEach(direct::add);
    }
    if (!pathsByName.isEmpty()) {
      addFirst(matched, ordinary, matcher.firstPerName(source, pathsByName, explain));
    }
    if (!direct.isEmpty()) {
      addFirst(matched, ordinary, matcher.matches(source, direct, Map.of(), explain));
    }
  }

  private static void addPath(
      @Nonnull Map<String, List<String>> pathsByName, @Nonnull String name, @Nonnull String path) {
    List<String> paths = pathsByName.computeIfAbsent(name, ignored -> new ArrayList<>());
    if (!paths.contains(path)) {
      paths.add(path);
    }
  }

  /** One reported value per field name, in the order the scan found them. */
  private static void addFirst(
      @Nonnull Map<String, Set<String>> matched,
      @Nonnull List<MatchEvidence> ordinary,
      @Nonnull SearchHitMatches scanned) {
    Set<String> added = new LinkedHashSet<>();
    Set<String> reported = new LinkedHashSet<>();
    for (MatchedField field : scanned.matched()) {
      if (added.add(field.getName()) && !matched.containsKey(field.getName())) {
        matched
            .computeIfAbsent(field.getName(), ignored -> new LinkedHashSet<>())
            .add(field.getValue());
        reported.add(field.getName());
      }
    }
    Set<String> explained = new LinkedHashSet<>();
    for (MatchEvidence evidence : scanned.explain()) {
      if (reported.contains(evidence.field()) && explained.add(evidence.field())) {
        ordinary.add(evidence);
      }
    }
  }

  private static boolean covers(@Nonnull String name, @Nonnull Set<String> paths) {
    for (String path : paths) {
      if (name.equals(path) || name.startsWith(path + ".")) {
        return true;
      }
    }
    return false;
  }

  @Nonnull
  private List<String> matchedFieldSources(
      @Nonnull OperationContext opContext, @Nullable RenderedSearchTemplate template) {
    if (template == null) {
      return List.of();
    }
    // The scan ignores a query with no words, such as *. Do not fetch paths it will not read.
    // Highlighting off still fetches queried paths when the query has words: that source is how a
    // part match is reported.
    String query = template.originalQuery() == null ? "" : template.originalQuery();
    // Only whether the query has words matters here, not which fields a keyword clause searched
    if (!new MatchedFields(
            query, v3MinWordLength, v3MaxWordLength.getAsInt(), template.synonyms(), Set.of())
        .hasQueryWords()) {
      return List.of();
    }
    return fetchPaths(
        queriedFieldSources(opContext, template), highlightFieldSources(opContext, template));
  }

  @Nonnull
  private static List<String> fetchPaths(
      @Nonnull FieldSources queriedFields, @Nonnull FieldSources highlightFields) {
    LinkedHashSet<String> sources = new LinkedHashSet<>(queriedFields.fetchPaths());
    sources.addAll(highlightFields.fetchPaths());
    return List.copyOf(sources);
  }

  /**
   * The paths of {@code matchedFieldSources} a ranking stage's match-tier scan reads: each tier
   * field and each stored path that {@link StageMatchedFields} reads under a tier label.
   */
  @Nonnull
  private List<String> matchTierSources(
      @Nullable RenderedSearchTemplate template, @Nonnull List<String> matchedFieldSources) {
    if (template == null || !template.matchedFields() || template.matchTierFields().isEmpty()) {
      return List.of();
    }
    List<String> tierFields = template.matchTierFields();
    Map<String, String> labels = V3SearchFieldModel.of(entitySpecs).storedParsedNameLabels();
    return matchedFieldSources.stream()
        .filter(
            path -> {
              String label = labels.get(path);
              return tierFields.contains(path) || (label != null && tierFields.contains(label));
            })
        .toList();
  }

  /**
   * The window hit's source with the late-fetched matched-field source laid over it, so a scan
   * reads what a single fetch of both include lists would have returned.
   */
  @Nonnull
  @SuppressWarnings("unchecked")
  private static Map<String, Object> withSource(
      @Nonnull Map<String, Object> window, @Nonnull Map<String, Object> late) {
    Map<String, Object> merged = new LinkedHashMap<>(window);
    late.forEach(
        (key, added) -> {
          Object current = merged.get(key);
          merged.put(
              key,
              current instanceof Map<?, ?> currentMap && added instanceof Map<?, ?> addedMap
                  ? withSource((Map<String, Object>) currentMap, (Map<String, Object>) addedMap)
                  : added);
        });
    return merged;
  }

  @Nonnull
  private FieldSources queriedFieldSources(
      @Nonnull OperationContext opContext, @Nonnull RenderedSearchTemplate template) {
    if (v3SearchQueryBuilder == null || !template.matchedFields()) {
      return FieldSources.NONE;
    }
    return SearchHighlightSelection.fields(
        template.queriedFields(),
        template.queriedFieldSources(),
        template.queriedFields(),
        v3SearchQueryBuilder.copiedStructuredPropertyFields(opContext, entitySpecs));
  }

  @Nonnull
  private FieldSources highlightFieldSources(
      @Nonnull OperationContext opContext, @Nonnull RenderedSearchTemplate template) {
    if (v3SearchQueryBuilder == null || template.highlights().isEmpty()) {
      return FieldSources.NONE;
    }
    return SearchHighlightSelection.fields(
        template.highlights(),
        template.queriedFieldSources(),
        template.queriedFields(),
        v3SearchQueryBuilder.copiedStructuredPropertyFields(opContext, entitySpecs));
  }

  /** No sort, or only descending {@code _score} / {@code score}, keeps rescore. */
  private static boolean relevanceSort(@Nullable List<SortCriterion> sortCriteria) {
    if (sortCriteria == null || sortCriteria.isEmpty()) {
      return true;
    }
    return sortCriteria.stream()
        .allMatch(
            criterion -> {
              String field = criterion.getField();
              return ("_score".equals(field) || "score".equals(field))
                  && criterion.getOrder() != com.linkedin.metadata.query.filter.SortOrder.ASCENDING;
            });
  }
}

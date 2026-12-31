package com.linkedin.metadata.search.elasticsearch.query.v3;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.base.Ticker;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.config.search.ExactMatchConfiguration;
import com.linkedin.metadata.config.search.PartialConfiguration;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.WordGramConfiguration;
import com.linkedin.metadata.config.search.custom.CustomSearchConfiguration;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.annotation.SearchScoreAnnotation;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFieldModel;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFields;
import com.linkedin.metadata.search.elasticsearch.query.request.CustomizedQueryHandler;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchFieldConfig;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.RenderedQueryFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.SearchClauseBudget;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.SearchHighlightSelection;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.StructuredPropertySearchCatalog;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.StructuredQueryRouting;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.V3SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.template.MergedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.template.PostProcessComponent;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCapabilities;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponents;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateContextVariables;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateDialects;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFieldPruner;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFields;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateHoles;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateJson;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateMatchReport;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateMetrics;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateMustache;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateNormalizationPolicy;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateQueryShape;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateRuntimes;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSynonyms;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateViewer;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateWordLists;
import com.linkedin.metadata.search.elasticsearch.query.template.StructuredPropertyClauses;
import com.linkedin.metadata.search.elasticsearch.query.template.StructuredPropertyReferences;
import com.linkedin.metadata.search.elasticsearch.query.template.StructuredPropertySubfields;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.RankingFieldMappings;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.RankingFields;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.SignalRescoreCompiler;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.search.template.SearchTemplateBoost;
import com.linkedin.search.template.SearchTemplateBoostArray;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.StructuredPropertyClause;
import com.linkedin.search.template.StructuredPropertyOperator;
import com.linkedin.search.template.StructuredPropertyQuery;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.SimpleQueryStringBuilder;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.search.sort.SortBuilder;

/** Builds the Elasticsearch request for a resolved Search V3 template. */
@Slf4j
public class SearchV3QueryBuilder {
  // Bounded, and each entry expires, so a template's warning repeats at most hourly.
  private static final Cache<String, Boolean> UNMATCHABLE_MINIMUM_WARNED =
      Caffeine.newBuilder().maximumSize(1_000).expireAfterWrite(Duration.ofHours(1)).build();
  private final SearchTemplateLoader loader;
  private final SearchConfiguration searchConfiguration;
  private final V3SearchQueryBuilder keywordQueryBuilder;
  private final StructuredPropertySearchCatalog structuredPropertySearchCatalog;
  private final SignalRescoreCompiler rescoreCompiler;
  private final IndexFieldMappings fieldMappings;

  /** The engine's own rescore ceiling, used when the deployment sets no ranking window limit. */
  private static final int ENGINE_MAX_RESCORE_WINDOW = 10_000;

  /** Property mapping cache lifetime when the deployment sets no structured-property TTL. */
  private static final long DEFAULT_MAPPING_TTL_SECONDS = 300;

  /**
   * Clauses per word of the query that joins a name and an ID, which only the templates have. It
   * reads five fields, but no more than 80 characters and ten words of a query.
   */
  private static final int NAME_AND_ID_CLAUSES = 3;

  public SearchV3QueryBuilder(
      @Nonnull SearchTemplateLoader loader,
      @Nonnull SearchConfiguration searchConfiguration,
      @Nullable CustomSearchConfiguration customSearchConfiguration) {
    this.loader = loader;
    SearchConfiguration local = SearchConfiguration.withSectionDefaults(searchConfiguration);
    this.searchConfiguration = local;
    SearchTemplateSynonyms.installFromClasspath();
    this.keywordQueryBuilder = new V3SearchQueryBuilder(local, customSearchConfiguration);
    this.structuredPropertySearchCatalog =
        new StructuredPropertySearchCatalog(local.getStructuredProperties());
    SearchTemplateConfiguration templates =
        local.getV3() == null ? null : local.getV3().getTemplates();
    this.rescoreCompiler =
        new SignalRescoreCompiler(
            templates != null && templates.getMaxRankingWindow() > 0
                ? templates.getMaxRankingWindow()
                : ENGINE_MAX_RESCORE_WINDOW);
    // Mappings follow definitions, so they are read again as often as the definitions are
    this.fieldMappings =
        new IndexFieldMappings(
            local.getStructuredProperties() != null
                    && local.getStructuredProperties().getCacheTtlSeconds() > 0
                ? local.getStructuredProperties().getCacheTtlSeconds()
                : DEFAULT_MAPPING_TTL_SECONDS,
            Ticker.systemTicker());
  }

  @Nonnull
  public QueryBuilder render(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull String query,
      boolean fulltext) {
    return render(opContext, entitySpecs, query, fulltext, null, false).query();
  }

  @Nonnull
  public String structuredPropertyCatalogStamp(@Nonnull OperationContext opContext) {
    return structuredPropertySearchCatalog.catalogStamp(opContext);
  }

  @Nonnull
  public RenderedSearchTemplate render(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull String query,
      boolean fulltext,
      @Nullable String renderUrn,
      boolean scroll) {
    try {
      return renderUnchecked(opContext, entitySpecs, query, fulltext, renderUrn, scroll);
    } catch (RuntimeException e) {
      SearchTemplateMetrics.renderFailure(opContext, "render");
      throw e;
    }
  }

  @Nonnull
  private RenderedSearchTemplate renderUnchecked(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull String query,
      boolean fulltext,
      @Nullable String renderUrn,
      boolean scroll) {
    ResolvedSearchTemplate resolved = opContext.getSearchContext().getResolvedSearchTemplate();
    if (resolved == null) {
      throw new SearchTemplateException(
          "Search templates are enabled and no template was resolved for this query");
    }
    MergedSearchTemplate template =
        loader.load(opContext, renderUrn == null ? resolved.getUrn() : renderUrn);
    if (!SearchTemplateDialects.matches(
        template.getDialect(), SearchTemplateDialect.ELASTICSEARCH.name())) {
      throw new SearchTemplateException(
          "Search template " + template.getUrn() + " is dialect " + template.getDialect());
    }

    SearchFlags flags = opContext.getSearchContext().getSearchFlags();

    List<SearchFieldConfig> base =
        keywordQueryBuilder.templateBaseFieldConfigs(opContext, entitySpecs).stream()
            .sorted(
                Comparator.comparing(SearchFieldConfig::fieldName)
                    .thenComparing(field -> field.analyzer() == null ? "" : field.analyzer())
                    .thenComparing(SearchFieldConfig::boost))
            .toList();
    boolean bridge = template.isClasspathBridge();
    // Query-by-default properties come from the request catalog. Classpath mode still omits
    // template-authored property references, which would read stored definitions.
    List<StructuredPropertySearchCatalog.IndexedProperty> properties =
        structuredPropertySearchCatalog.indexed(opContext, entitySpecs);
    StructuredPropertyReferences.Resolver resolver =
        bridge
            ? StructuredPropertyReferences.omitting()
            : StructuredPropertyReferences.resolver(opContext, opContext.getAspectRetriever());
    List<SearchFieldConfig> layer2 =
        SearchTemplateFields.applyTemplate(base, template.getFields(), resolver);
    Set<SearchFieldConfig> queried = new LinkedHashSet<>(layer2);

    List<String> highlights =
        SearchHighlightSelection.resolve(
            SearchTemplateFields.applyHighlight(Set.of(), template.getHighlightFields()), flags);

    TemplateContext builtContext = context(opContext, entitySpecs, query, template, queried);
    Map<String, Object> context = builtContext.values();
    int estimatedClauses = builtContext.estimatedClauses();
    context.putAll(renderFragments(template, context, opContext));
    String body = rewrite(template.getQuery(), opContext, template);
    String renderedQuery = body == null ? null : SearchTemplateMustache.render(body, context);
    Set<String> removed = removedFields(base, queried);
    String renderedClauses =
        template.getClauses() == null
            ? null
            : SearchTemplateFieldPruner.pruneRenderedClauses(
                SearchTemplateMustache.render(
                    rewrite(template.getClauses(), opContext, template), context),
                removed);
    SearchTemplateJson.rejectForbidden(renderedClauses, "clauses");
    // Only the body and clauses search: a synonym that only a score function or the rescore read
    // matched nothing
    List<String> searchedSynonyms = builtContext.searchedSynonyms();
    boolean mergesClauses = renderedClauses != null && !renderedClauses.isBlank();
    boolean clausesMinimum = mergesClauses && SearchTemplateJson.setsMinimum(renderedClauses);
    QueryBuilder built;
    boolean emptiedShouldBody = false;
    String parsedBody = null;
    if (renderedQuery == null || renderedQuery.isBlank()) {
      built = QueryBuilders.matchAllQuery();
    } else {
      // A body whose every clause targeted an empty or removed field searches nothing. Matching
      // everything instead would return the whole index for any text.
      String prunedQuery = SearchTemplateFieldPruner.pruneRendered(renderedQuery, removed);
      SearchTemplateJson.rejectForbidden(prunedQuery, "query");
      if (prunedQuery != null) {
        built = SearchTemplateJson.parseQuery(prunedQuery);
        parsedBody = prunedQuery;
      } else {
        built = new MatchNoneQueryBuilder();
        emptiedShouldBody =
            clausesMinimum
                && SearchTemplateJson.shouldClausesOnly(renderedQuery)
                && SearchTemplateJson.holdsMatchableShould(renderedClauses);
      }
    }
    QueryBuilder composed =
        propertyClauses(
            built, queried, properties, query, template.getStructuredPropertyQuery(), bridge);
    boolean wrapped = composed != built;
    if (emptiedShouldBody && !wrapped) {
      // A body of should clauses that pruning emptied adds no clause, so the clauses' own should
      // clauses must meet the minimum, which keeps the requirement of the query the template wrote.
      // When none of those can match, no clause of the query reads the text, so it still searches
      // nothing. Beside structured-property clauses the body stays one should that never matches:
      // an empty bool there would match every document.
      composed = QueryBuilders.boolQuery();
    } else if (clausesMinimum && !wrapped && parsedBody != null) {
      // The clauses merge into the body itself, so their minimum counts its should clauses as the
      // template wrote them. Beside structured-property clauses the body stays one should, parsed
      // as every search parses it, so its own minimum counts what it always counted.
      composed = SearchTemplateJson.parseQueryAsWritten(parsedBody);
    }
    built = composed;
    if (mergesClauses) {
      built = SearchTemplateJson.mergeClauses(built, renderedClauses);
    }
    built = SearchTemplateFieldPruner.prune(built, removed);
    // Pruning leaves fewer should clauses, but the minimum keeps requiring as many as it required
    // of the query the template wrote. Beside structured-property clauses the body stays one
    // should, so the count does not change, and the wrapper keeps requiring one of them.
    if (clausesMinimum) {
      built =
          wrapped
              ? SearchTemplateJson.keepTheWrapperRequirement(built)
              : SearchTemplateJson.keepTheWrittenRequirement(
                  built, SearchTemplateJson.writtenShouldCount(renderedQuery, renderedClauses));
    }
    // Only a minimum the clauses set is counted: one the body sets was never a clauses rule.
    if (clausesMinimum && SearchTemplateJson.minimumUnmatchable(built)) {
      unmatchableMinimum(
          opContext, template.getUrn(), built, SearchTemplateJson.minimumOf(renderedClauses));
    }
    String functionScore =
        template.getFunctionScore() == null
            ? null
            : SearchTemplateMustache.render(
                rewrite(template.getFunctionScore(), opContext, template), context);
    SearchTemplateJson.rejectForbidden(functionScore, "functionScore");
    List<SearchTemplateJson.TermsBoost> boosts =
        template.isClasspathBridge()
            ? List.of()
            : renderBoosts(template.getBoosts(), opContext, resolver);
    SearchTemplateJson.FunctionScoreTail tail =
        template.isClasspathBridge()
            ? SearchTemplateJson.FunctionScoreTail.none()
            : TemplateConfiguredScores.functionScoreTail(opContext, template);
    if (functionScore != null || !boosts.isEmpty() || tail.applies()) {
      built = SearchTemplateJson.wrapFunctionScore(built, functionScore, boosts, tail);
    }

    String renderedRescore = null;
    if (template.getRescore() != null && !scroll) {
      renderedRescore =
          SearchTemplateMustache.render(
              rewrite(template.getRescore(), opContext, template), context);
      SearchTemplateJson.rejectForbidden(renderedRescore, "rescore");
    }
    QueryRescorerBuilder rescore =
        renderedRescore == null ? null : SearchTemplateJson.parseRescore(renderedRescore);
    List<AggregationBuilder> aggregations = null;
    if (template.getAggregations() != null) {
      String renderedAggregations =
          SearchTemplateMustache.render(
              rewrite(template.getAggregations(), opContext, template), context);
      SearchTemplateJson.rejectForbidden(renderedAggregations, "aggregations");
      aggregations = SearchTemplateJson.parseAggregations(renderedAggregations);
      Integer requested = flags == null ? null : flags.getMaxAggValues();
      int cap =
          Math.min(requested == null ? 20 : requested, searchConfiguration.getMaxTermBucketSize());
      if (aggregations != null) {
        aggregations.forEach(
            aggregation -> SearchTemplateJson.clampAggregationSize(aggregation, cap));
      }
      aggregations = aggregations == null ? List.of() : aggregations;
    }
    List<SortBuilder<?>> sorts = null;
    if (template.getSort() != null) {
      String renderedSort =
          SearchTemplateMustache.render(rewrite(template.getSort(), opContext, template), context);
      SearchTemplateJson.rejectForbidden(renderedSort, "sort");
      sorts = SearchTemplateJson.parseSort(renderedSort);
    }
    // A keywordRerank blend never reaches the engine. Its rerank reads it later and keeps keyword
    // order when it cannot, so an unreadable blend does not fail the search here.
    if (template.getKnn() != null && !SearchTemplateCapabilities.keywordRerank(template)) {
      SearchTemplateJson.rejectForbidden(
          SearchTemplateMustache.render(rewrite(template.getKnn(), opContext, template), context),
          "knn");
    }
    Integer leafCap = leafCap();
    int leaves = leafCap == null ? 0 : SearchTemplateJson.countLeaves(built.toString());
    rejectLeafCap(leafCap, leaves);
    // The raw rescore and the engine stage (ranking.rescore) count toward the leaf limit only when
    // the request attaches them; the loader keeps only the nearer of the two. Scroll drops both.
    EngineStage engineStage = null;
    if (rescore != null) {
      int rescoreLeaves = leafCap == null ? 0 : SearchTemplateJson.rescoreLeaves(renderedRescore);
      int queryLeaves = leaves;
      QueryRescorerBuilder raw = rescore;
      engineStage =
          new EngineStage(
              () -> {
                try {
                  rejectLeafCap(leafCap, queryLeaves + rescoreLeaves);
                } catch (RuntimeException e) {
                  SearchTemplateMetrics.renderFailure(opContext, "render");
                  throw e;
                }
                return raw;
              });
    } else if (!scroll && hasEngineStage(template)) {
      engineStage =
          engineStage(
              opContext,
              entitySpecs,
              template,
              context,
              builtContext.rankingFields(),
              bridge,
              leafCap,
              leaves);
    }
    Map<String, RenderedSearchTemplate.NamedClause> named =
        SearchTemplateMatchReport.namedClauses(built, properties);
    built = TemplateConfiguredScores.apply(opContext, template, entitySpecs, built);
    // Scroll drops ranking and twiddlers, so it keeps the urn-only fetch.
    PostProcessComponent post = scroll ? null : postProcess(opContext, template);
    List<String> sourceFields = post == null ? List.of() : List.copyOf(post.sourceFields(template));
    List<String> matchTierFields =
        post == null || SearchTemplateComponents.empty(template.getComponent())
            ? List.of()
            : post.matchTierSourceFields(SearchTemplateComponents.config(template.getComponent()));
    List<String> queriedRoots = RenderedQueryFields.roots(built);
    return new RenderedSearchTemplate(
        built,
        rescore,
        aggregations,
        sorts,
        highlights,
        template.isMatchedFields(),
        queriedRoots,
        query,
        named,
        estimatedClauses,
        sourceFields,
        matchTierFields,
        queriedFieldSources(opContext, queriedRoots),
        template.getSearchType(),
        searchedSynonyms,
        engineStage);
  }

  private static boolean hasEngineStage(@Nonnull MergedSearchTemplate template) {
    return template.getRanking() != null && template.getRanking().hasRescore();
  }

  /**
   * The engine stage, compiled when the request attaches it. The leaf limit then counts the query,
   * {@code queryLeaves}, with the clauses the engine stage adds. Each compile resolves a structured
   * property or a field once, however many formula terms read it, so a neutral signal counts once
   * per search.
   */
  @Nonnull
  private EngineStage engineStage(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull MergedSearchTemplate template,
      @Nonnull Map<String, Object> context,
      @Nonnull RankingFields rankingFields,
      boolean bridge,
      @Nullable Integer leafCap,
      int queryLeaves) {
    return new EngineStage(
        () -> {
          try {
            SignalRescoreCompiler.Compiled compiled =
                rescoreCompiler.compile(
                    template,
                    context,
                    rankingFields,
                    compileMappings(opContext, entitySpecs, bridge));
            if (compiled == null) {
              return null;
            }
            rejectLeafCap(leafCap, queryLeaves + compiled.leafClauses());
            return compiled.rescorer();
          } catch (RuntimeException e) {
            SearchTemplateMetrics.renderFailure(opContext, "render");
            throw e;
          }
        });
  }

  /**
   * The field mappings of one compile, each structured property and field resolved once. Classpath
   * mode treats stored definitions as absent, so a property signal is neutral there.
   */
  @Nonnull
  private RankingFieldMappings compileMappings(
      @Nonnull OperationContext opContext, @Nonnull List<EntitySpec> entitySpecs, boolean bridge) {
    Map<Urn, Optional<String>> properties = new HashMap<>();
    Map<String, Boolean> numbers = new HashMap<>();
    Map<String, Boolean> dates = new HashMap<>();
    return new RankingFieldMappings(
        propertyUrn ->
            properties
                .computeIfAbsent(
                    propertyUrn,
                    urn -> {
                      if (bridge) {
                        SearchTemplateMetrics.neutralSignal(opContext, "classpath");
                        return Optional.empty();
                      }
                      return Optional.ofNullable(numericPropertyField(opContext, entitySpecs, urn));
                    })
                .orElse(null),
        (field, date) ->
            (date ? dates : numbers)
                .computeIfAbsent(field, f -> mappedOnEvery(opContext, entitySpecs, f, date)));
  }

  /**
   * Stored paths for the labels this render reads. {@link V3SearchFieldModel#fullTextFields()} is
   * the mapping from label to source, so this filters that cache instead of walking the registry
   * again.
   */
  @Nonnull
  private static Map<String, List<String>> queriedFieldSources(
      @Nonnull OperationContext opContext, @Nonnull List<String> queriedRoots) {
    Map<String, List<String>> fullText =
        V3SearchFieldModel.forSearchableEntities(opContext.getEntityRegistry()).fullTextFields();
    Map<String, List<String>> selected = new LinkedHashMap<>();
    for (String root : queriedRoots) {
      List<String> sources = fullText.get(root);
      if (sources != null) {
        selected.put(root, sources);
      }
    }
    return selected;
  }

  /**
   * {@code synonyms} is the capped {@code synonyms} list when a section references it. Such a body
   * searches each word's own synonyms, which the synonym graph skips for a word inside a longer
   * phrase, so the matched-field scan takes the list as well.
   */
  /**
   * @param offered the synonyms the context offers a body to loop over
   * @param read the synonyms a render read so far, which a branch the query does not take never
   *     reads
   * @param rankingFields the name fields this render queries, for the engine-stage name signals
   */
  private record TemplateContext(
      @Nonnull Map<String, Object> values,
      int estimatedClauses,
      @Nonnull List<String> offered,
      @Nonnull Set<String> read,
      @Nonnull RankingFields rankingFields) {

    /** The offered synonyms the renders so far read, in the order offered. */
    @Nonnull
    List<String> searchedSynonyms() {
      return offered.stream().filter(read::contains).toList();
    }
  }

  /**
   * The leaf limit a search enforces, or null when none is configured. A plain SearchConfiguration
   * leaves the cap at 0 and templates disabled; that is not a configured limit. An enabled template
   * set with a non-positive cap still rejects every render.
   */
  @Nullable
  private Integer leafCap() {
    if (searchConfiguration.getV3() == null || searchConfiguration.getV3().getTemplates() == null) {
      return null;
    }
    SearchTemplateConfiguration templates = searchConfiguration.getV3().getTemplates();
    if (!templates.isEnabled() && templates.getMaxLeafClauses() <= 0) {
      return null;
    }
    return templates.getMaxLeafClauses();
  }

  /**
   * The write-time sample cannot see every score function on the request schema, so a search counts
   * the DSL it sends: the query, and the rescore it attaches.
   */
  private static void rejectLeafCap(@Nullable Integer cap, int leaves) {
    if (cap != null && leaves > cap) {
      throw new SearchTemplateException(
          "Search template has " + leaves + " leaf clauses and the limit is " + cap);
    }
  }

  @Nonnull
  private TemplateContext context(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull String query,
      @Nonnull MergedSearchTemplate template,
      @Nonnull Set<SearchFieldConfig> queried) {
    String text = query == null ? "" : query;
    String blob = templateBlob(template);
    boolean structured = blob.contains(SearchTemplateContextVariables.STRUCTURED_QUERY);
    if (structured && text.startsWith(SearchQueryBuilder.STRUCTURED_QUERY_PREFIX)) {
      text = text.substring(SearchQueryBuilder.STRUCTURED_QUERY_PREFIX.length());
    }
    text = text.replaceFirst("^:+", "");
    ExactMatchConfiguration exact =
        searchConfiguration.getExactMatch() == null
            ? new ExactMatchConfiguration()
            : searchConfiguration.getExactMatch();
    WordGramConfiguration grams =
        searchConfiguration.getWordGram() == null
            ? new WordGramConfiguration()
            : searchConfiguration.getWordGram();
    PartialConfiguration partial =
        searchConfiguration.getPartial() == null
            ? new PartialConfiguration()
            : searchConfiguration.getPartial();
    String unquoted = CustomizedQueryHandler.unquote(text);
    SearchClauseBudget.FieldCounts fieldCounts =
        clauseBudgetCounts(opContext, entitySpecs, template);
    String budgeted = SearchClauseBudget.firstTermsWithinBudget(text, fieldCounts);
    String operatorEscaped = V3SearchQueryBuilder.escapeSimpleQueryStringOperators(budgeted);
    SearchTemplateNormalizationPolicy.Resolved requestedNormalization =
        SearchTemplateNormalizationPolicy.resolve(template.getNormalization());
    SearchTemplateNormalizationPolicy.Resolved normalization =
        SearchTemplateNormalizationPolicy.budgetClamp(
            requestedNormalization, operatorEscaped, fieldCounts);
    SearchTemplateQueryShape shape =
        SearchTemplateQueryShape.of(
            unquoted, normalization.wildcardMinimumLength(), template.getSynonymGroups());
    String sanitized = V3SearchQueryBuilder.splitAlphanumericTokens(operatorEscaped);
    String fuzzyCandidate =
        V3SearchQueryBuilder.makeFuzzyQuery(
            sanitized,
            normalization.fuzzyTokenThreshold(),
            normalization.mediumFuzzyTokenThreshold(),
            normalization.shortFuzzyEdits(),
            normalization.mediumFuzzyEdits());
    int fuzzyMaxExpansions =
        SearchClauseBudget.fuzzyExpansions(sanitized, operatorEscaped, fieldCounts, fuzzyCandidate);
    String fuzzy =
        fuzzyMaxExpansions > 0 ? fuzzyCandidate : V3SearchQueryBuilder.withoutShortWords(sanitized);
    // A spaceless id is a lookup. Edit distance would turn orderz_20240101 into orderz~1.
    if (SearchTemplateQueryShape.stopOnEmptyLight(shape.raw)) {
      fuzzy = sanitized;
    }
    String broadQuery =
        SearchTemplateNormalizationPolicy.firstTokens(
            operatorEscaped, normalization.broadQueryTokenCap());
    if (!budgeted.equals(text)) {
      SearchTemplateMetrics.clauseBudget(opContext, "terms");
    }
    if (!CustomizedQueryHandler.isQuoted(sanitized)
        && fuzzyCandidate.indexOf('~') >= 0
        && fuzzyMaxExpansions < SearchClauseBudget.MAX_FUZZY_EXPANSIONS) {
      SearchTemplateMetrics.clauseBudget(opContext, "fuzzy");
    }
    if (normalization.synonymCap() < requestedNormalization.synonymCap()) {
      SearchTemplateMetrics.clauseBudget(opContext, "synonyms");
    }
    int estimatedClauses = SearchClauseBudget.estimatedTermClauses(operatorEscaped, fieldCounts);
    List<SearchFieldConfig> queriedFields = withoutStructuredProperties(queried);
    List<String> analyzed = defaultQueryFields(queried);
    List<String> identityFields = SearchTemplateFields.identityAnalyzedFields(queriedFields);
    List<String> defaultWithoutIdentity =
        SearchTemplateFields.withoutLabels(
            analyzed, Set.of("name", "qualifiedName", "id", "email"));
    List<String> lightFields = shape.nameOnly ? List.of() : defaultWithoutIdentity;
    // A spaceless path scores qualifiedName only through the bounded clause. Leaving it in this
    // best_fields list lets one earlier token on a shorter name outrank that segment match.
    if (shape.spacelessDotted) {
      lightFields = SearchTemplateFields.withoutLabel(lightFields, "qualifiedName");
    }
    List<String> nameFields =
        SearchTemplateFields.labelAnalyzedFields(
            queriedFields, SearchTemplateFields.ENTITY_NAME_FIELD);
    List<String> qualifiedNameFields =
        SearchTemplateFields.labelAnalyzedFields(queriedFields, "qualifiedName");
    List<String> idFields = SearchTemplateFields.labelAnalyzedFields(queriedFields, "id");
    List<String> emailFields = keywordQueryBuilder.labelAnalyzedQueryFields(opContext, "email");
    SearchFieldResolver fieldResolver =
        V3SearchFieldModel.forSearchableEntities(opContext.getEntityRegistry()).resolver();
    Map<String, Object> context = new LinkedHashMap<>();
    context.put(SearchTemplateContextVariables.DEFAULT_QUERY_FIELDS, analyzed);
    context.put(
        SearchTemplateContextVariables.DEFAULT_QUERY_FIELDS_JSON,
        SearchTemplateMustache.json(analyzed));
    context.put(
        SearchTemplateContextVariables.DEFAULT_FIELDS_WITHOUT_IDENTITY_JSON,
        SearchTemplateMustache.json(defaultWithoutIdentity));
    context.put(
        SearchTemplateContextVariables.IDENTITY_QUERY_FIELDS_JSON,
        SearchTemplateMustache.json(identityFields));
    context.put(
        SearchTemplateContextVariables.NAME_FIELDS_JSON, SearchTemplateMustache.json(nameFields));
    if (!nameFields.isEmpty()) {
      context.put(SearchTemplateContextVariables.NAME_FIELDS, Boolean.TRUE);
    }
    context.put(
        SearchTemplateContextVariables.QUALIFIED_NAME_FIELDS_JSON,
        SearchTemplateMustache.json(qualifiedNameFields));
    if (!qualifiedNameFields.isEmpty()) {
      context.put(SearchTemplateContextVariables.QUALIFIED_NAME_FIELDS, Boolean.TRUE);
    }
    context.put(
        SearchTemplateContextVariables.ID_FIELDS_JSON, SearchTemplateMustache.json(idFields));
    if (!idFields.isEmpty()) {
      context.put(SearchTemplateContextVariables.ID_FIELDS, Boolean.TRUE);
    }
    context.put(
        SearchTemplateContextVariables.EMAIL_FIELDS_JSON, SearchTemplateMustache.json(emailFields));
    if (!emailFields.isEmpty()) {
      context.put(SearchTemplateContextVariables.EMAIL_FIELDS, Boolean.TRUE);
    }
    context.put(
        SearchTemplateContextVariables.LIGHT_FIELDS_JSON, SearchTemplateMustache.json(lightFields));
    // An empty fields list makes OpenSearch search every field, so templates guard those clauses.
    if (!analyzed.isEmpty()) {
      context.put(SearchTemplateContextVariables.HAS_DEFAULT_QUERY_FIELDS, Boolean.TRUE);
    }
    if (!defaultWithoutIdentity.isEmpty()) {
      context.put(SearchTemplateContextVariables.HAS_DEFAULT_FIELDS_WITHOUT_IDENTITY, Boolean.TRUE);
    }
    if (!lightFields.isEmpty()) {
      context.put(SearchTemplateContextVariables.HAS_LIGHT_FIELDS, Boolean.TRUE);
    }
    context.put(
        SearchTemplateContextVariables.LIGHT_OPERATOR,
        shape.fullyQualifiedName || shape.longExactName ? "AND" : "OR");
    putWildcardFields(context, queriedFields);
    putPrefixFields(context, queriedFields, exact);
    context.put(
        SearchTemplateContextVariables.ENTITY_NAME_FIELD,
        exactPath(fieldResolver, "name", SearchFieldResolver.Intent.EXACT, "name"));
    context.put(
        SearchTemplateContextVariables.DESCRIPTION_FIELD,
        analyzedPath(fieldResolver, "description"));
    context.put(
        SearchTemplateContextVariables.PLATFORM_FIELD,
        exactPath(fieldResolver, "platform", SearchFieldResolver.Intent.FILTER, "platform_urn"));
    context.put(
        SearchTemplateContextVariables.COLUMN_NAME_FIELD,
        exactPath(fieldResolver, "name_1", SearchFieldResolver.Intent.EXACT, "name_1"));
    context.put(
        SearchTemplateContextVariables.COLUMN_QUALIFIED_NAME_FIELD,
        exactPath(
            fieldResolver, "fieldPaths", SearchFieldResolver.Intent.EXACT, "qualifiedName_1"));
    context.put(
        SearchTemplateContextVariables.COLUMN_NAME_TEXT, analyzedPath(fieldResolver, "name_1"));
    context.put(
        SearchTemplateContextVariables.COLUMN_NAME_STEMMED, stemmedPath(fieldResolver, "name_1"));
    context.put(
        SearchTemplateContextVariables.COLUMN_QUALIFIED_NAME_TEXT,
        analyzedPath(fieldResolver, "qualifiedName_1"));
    context.put(
        SearchTemplateContextVariables.COLUMN_QUALIFIED_NAME_STEMMED,
        stemmedPath(fieldResolver, "qualifiedName_1"));
    context.put(
        SearchTemplateContextVariables.COLUMN_DESCRIPTION_TEXT,
        analyzedPath(fieldResolver, "description_1"));
    context.put(
        SearchTemplateContextVariables.COLUMN_DESCRIPTION_STEMMED,
        stemmedPath(fieldResolver, "description_1"));
    String urnExact = exactPath(fieldResolver, "urn", SearchFieldResolver.Intent.EXACT, "urn");
    context.put(SearchTemplateContextVariables.URN_FIELD, urnExact);
    context.put(SearchTemplateContextVariables.URN_EXACT_FIELD, urnExact);
    context.put(
        SearchTemplateContextVariables.URN_FOLDED_FIELD, fieldResolver.lowercaseFullUrnPath("urn"));
    context.put(
        SearchTemplateContextVariables.URN_PARSED_FIELD,
        fieldResolver.lowercaseFullUrnPath("urn_name"));
    context.put(
        SearchTemplateContextVariables.NORMALIZED_KEYWORD, ESUtils.keywordNormalize(unquoted));
    context.put(
        SearchTemplateContextVariables.NAME_KEYWORD,
        exactPath(fieldResolver, "name", SearchFieldResolver.Intent.EXACT, "name"));
    context.put(SearchTemplateContextVariables.NAME_TEXT, analyzedPath(fieldResolver, "name"));
    context.put(SearchTemplateContextVariables.PREFIX_FIELD, analyzedPath(fieldResolver, "name"));
    // The whole-name prefix reads name.lowercase, which a field opts into. The field resolver above
    // is the registry, so it reports the subfield whenever any entity has it. This check is the
    // entities being queried: one name without the subfield drops the clause, and the analyzed
    // prefix stays.
    if (queriedNamesUseLowercase(entitySpecs)) {
      context.put(
          SearchTemplateContextVariables.PREFIX_KEYWORD,
          SearchTemplateFields.lowercaseKeywordPath("name"));
    }
    context.put(
        SearchTemplateContextVariables.QUALIFIED_NAME_KEYWORD,
        exactPath(
            fieldResolver, "qualifiedName", SearchFieldResolver.Intent.EXACT, "qualifiedName"));
    context.put(
        SearchTemplateContextVariables.QUALIFIED_NAME_TEXT,
        analyzedPath(fieldResolver, "qualifiedName"));
    context.put(
        SearchTemplateContextVariables.QUALIFIED_NAME_IDENTITY,
        analyzedPath(fieldResolver, "qualifiedName"));
    context.put(
        SearchTemplateContextVariables.DESCRIPTION_TEXT,
        analyzedPath(fieldResolver, "description"));
    context.put(
        SearchTemplateContextVariables.ID_KEYWORD,
        exactPath(fieldResolver, "id", SearchFieldResolver.Intent.EXACT, "id"));
    context.put(
        SearchTemplateContextVariables.EMAIL_KEYWORD,
        exactPath(fieldResolver, "email", SearchFieldResolver.Intent.EXACT, "email"));
    context.put(SearchTemplateContextVariables.EMAIL_TEXT, analyzedPath(fieldResolver, "email"));
    context.put(SearchTemplateContextVariables.URN_KEYWORD, urnExact);
    context.put(SearchTemplateContextVariables.ENTITY_TYPES, entityTypeNames(entitySpecs));
    putScoreFunctions(context, entitySpecs);
    context.put(
        SearchTemplateContextVariables.QUERY,
        !structured && !shape.normalized.isEmpty() ? shape.normalized : text);
    context.put(SearchTemplateContextVariables.RAW, shape.raw);
    context.put(SearchTemplateContextVariables.ESCAPED, shape.escaped);
    context.put(SearchTemplateContextVariables.NORMALIZED, shape.unsplit);
    context.put(
        SearchTemplateContextVariables.ALPHANUMERIC_SPLIT,
        V3SearchQueryBuilder.withoutRepeatedWords(shape.normalized));
    context.put(SearchTemplateContextVariables.UNQUOTED_QUERY, unquoted);
    context.put(SearchTemplateContextVariables.UNQUOTED, unquoted);
    context.put(SearchTemplateContextVariables.FUZZY_QUERY, fuzzy);
    context.put(SearchTemplateContextVariables.FUZZY, fuzzy);
    context.put(SearchTemplateContextVariables.FUZZY_MAX_EXPANSIONS, fuzzyMaxExpansions);
    context.put(SearchTemplateContextVariables.BROAD_QUERY, broadQuery);
    if (structured) {
      context.put(
          SearchTemplateContextVariables.STRUCTURED_QUERY,
          structuredFragment(opContext, entitySpecs, text, new ArrayList<>(queried)));
    }
    context.put(
        SearchTemplateContextVariables.PREFIX_MAX_EXPANSIONS,
        SearchClauseBudget.prefixExpansions(operatorEscaped));
    context.put(SearchTemplateContextVariables.LIGHT_QUERY_TEXT, shape.lightQueryText);
    context.put(SearchTemplateContextVariables.SHORTENED, shape.shortened);
    context.put(SearchTemplateContextVariables.LAST_SEGMENT, shape.lastSegment);
    context.put(
        SearchTemplateContextVariables.NORMALIZED_LAST_SEGMENT,
        ESUtils.keywordNormalize(shape.lastSegment));
    context.put(SearchTemplateContextVariables.PREFIX_FACTOR, exactNumber(exact.getPrefixFactor()));
    context.put(SearchTemplateContextVariables.EXACT_FACTOR, exactNumber(exact.getExactFactor()));
    context.put(
        SearchTemplateContextVariables.CASE_SENSITIVITY_FACTOR,
        exactNumber(exact.getCaseSensitivityFactor()));
    context.put(
        SearchTemplateContextVariables.TWO_GRAM_FACTOR, exactNumber(grams.getTwoGramFactor()));
    context.put(
        SearchTemplateContextVariables.THREE_GRAM_FACTOR, exactNumber(grams.getThreeGramFactor()));
    context.put(
        SearchTemplateContextVariables.FOUR_GRAM_FACTOR, exactNumber(grams.getFourGramFactor()));
    context.put(SearchTemplateContextVariables.URN_FACTOR, exactNumber(partial.getUrnFactor()));
    context.put(SearchTemplateContextVariables.PARTIAL_FACTOR, exactNumber(partial.getFactor()));
    Set<String> readSynonyms = new LinkedHashSet<>();
    shape.putContext(context, normalization.synonymCap(), readSynonyms);
    context.putAll(template.getParameters());
    if (template.isClasspathBridge()) {
      context.put(SearchTemplateViewer.URN, SearchTemplateViewer.urn(opContext));
      context.put(SearchTemplateViewer.GROUPS, "[]");
      context.put(SearchTemplateViewer.DOMAINS, "[]");
      context.put(SearchTemplateViewer.DOMAIN_LIST, "[]");
    } else {
      context.put(SearchTemplateViewer.URN, SearchTemplateViewer.urn(opContext));
      context.put(
          SearchTemplateViewer.GROUPS,
          blob.contains(SearchTemplateViewer.GROUPS)
              ? SearchTemplateViewer.groupsJson(opContext)
              : "[]");
      context.put(
          SearchTemplateViewer.DOMAINS,
          blob.contains(SearchTemplateViewer.DOMAINS)
              ? SearchTemplateViewer.domainsJson(opContext)
              : "[]");
      context.put(
          SearchTemplateViewer.DOMAIN_LIST,
          blob.contains(SearchTemplateViewer.DOMAIN_LIST)
              ? SearchTemplateViewer.domainListJson(opContext)
              : "[]");
    }
    context.put(SearchTemplateContextVariables.FLAGS, shape.flags());
    // Set after the parameters, so a parameter of the same name does not hide a list.
    context.put(SearchTemplateWordLists.LISTS, template.getLists());
    context.put(SearchTemplateWordLists.LISTS_JSON, template.getListsJson());
    SearchTemplateContextVariables.requireProduced(
        context.keySet(), template.getParameters().keySet());
    return new TemplateContext(
        context,
        estimatedClauses,
        SearchTemplateQueryShape.capped(shape.synonyms, normalization.synonymCap()),
        readSynonyms,
        new RankingFields(
            labelTextFields(queriedFields, SearchTemplateFields.ENTITY_NAME_FIELD),
            labelTextFields(queriedFields, "qualifiedName"),
            String.valueOf(context.get(SearchTemplateContextVariables.NAME_KEYWORD)),
            String.valueOf(context.get(SearchTemplateContextVariables.QUALIFIED_NAME_KEYWORD)),
            String.valueOf(context.get(SearchTemplateContextVariables.ID_KEYWORD))));
  }

  /**
   * Analyzed {@code .text} fields of one label among the queried fields, without boosts. The
   * engine-stage name signals read these, not {@code .stemmed}, so a word matches whole.
   */
  @Nonnull
  private static List<String> labelTextFields(
      @Nonnull List<SearchFieldConfig> fields, @Nonnull String label) {
    Set<String> names = new LinkedHashSet<>();
    for (SearchFieldConfig field : fields) {
      if (label.equals(field.shortName())
          && field.fieldName().endsWith(V3SearchFields.TEXT_SUFFIX)) {
        names.add(field.fieldName());
      }
    }
    return List.copyOf(names);
  }

  private static void putScoreFunctions(
      @Nonnull Map<String, Object> context, @Nonnull List<EntitySpec> entitySpecs) {
    // Supply schema data to Mustache; the template remains the source of the function-score DSL.
    List<Map<String, Object>> valueFunctions = new ArrayList<>();
    Set<String> weightedFields = new HashSet<>();
    entitySpecs.stream()
        .flatMap(spec -> spec.getSearchableFieldSpecs().stream())
        .map(spec -> spec.getSearchableAnnotation())
        .filter(annotation -> weightedFields.add(annotation.getFieldName()))
        .forEach(
            annotation ->
                annotation
                    .getWeightsPerFieldValue()
                    .forEach(
                        (value, weight) -> {
                          Map<String, Object> function = new LinkedHashMap<>();
                          function.put(
                              SearchTemplateContextVariables.FIELD, annotation.getFieldName());
                          function.put(
                              SearchTemplateContextVariables.VALUE_JSON,
                              SearchTemplateMustache.json(value));
                          function.put(
                              SearchTemplateContextVariables.WEIGHT,
                              exactNumber(weight.floatValue()));
                          valueFunctions.add(function);
                        }));
    List<Map<String, Object>> fieldFunctions = new ArrayList<>();
    Set<String> scoreFields = new HashSet<>();
    entitySpecs.stream()
        .flatMap(spec -> spec.getSearchScoreFieldSpecs().stream())
        .map(spec -> spec.getSearchScoreAnnotation())
        .filter(annotation -> scoreFields.add(annotation.getFieldName()))
        .forEach(
            annotation -> {
              Map<String, Object> function = new LinkedHashMap<>();
              function.put(SearchTemplateContextVariables.FIELD, annotation.getFieldName());
              function.put(
                  SearchTemplateContextVariables.FACTOR,
                  exactNumber((float) annotation.getWeight()));
              function.put(
                  SearchTemplateContextVariables.MISSING,
                  exactNumber((float) annotation.getDefaultValue()));
              annotation
                  .getModifier()
                  .ifPresent(
                      modifier ->
                          function.put(
                              SearchTemplateContextVariables.MODIFIER, scoreModifier(modifier)));
              fieldFunctions.add(function);
            });
    context.put(SearchTemplateContextVariables.VALUE_SCORE_FUNCTIONS, valueFunctions);
    context.put(SearchTemplateContextVariables.FIELD_SCORE_FUNCTIONS, fieldFunctions);
  }

  @Nonnull
  private static String scoreModifier(@Nonnull SearchScoreAnnotation.Modifier modifier) {
    return switch (modifier) {
      case LOG -> "log1p";
      case LN -> "ln1p";
      case SQRT -> "sqrt";
      case SQUARE -> "square";
      case RECIPROCAL -> "reciprocal";
    };
  }

  @Nonnull
  private static Map<String, String> renderFragments(
      @Nonnull MergedSearchTemplate template,
      @Nonnull Map<String, Object> context,
      @Nonnull OperationContext opContext) {
    Map<String, String> filled = new LinkedHashMap<>();
    template
        .getQueryFragments()
        .forEach(
            (name, value) -> {
              if (value != null && !value.isEmpty()) {
                filled.put(name, value);
              }
            });
    SearchTemplateHoles.requirePresent(template.getQuery(), filled.keySet());
    Map<String, String> rendered = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : filled.entrySet()) {
      String value =
          SearchTemplateMustache.render(rewrite(entry.getValue(), opContext, template), context);
      if (!value.isBlank()) {
        rendered.put(entry.getKey(), value.trim());
      }
    }
    return rendered;
  }

  @Nullable
  private static String rewrite(
      @Nullable String text,
      @Nonnull OperationContext opContext,
      @Nonnull MergedSearchTemplate template) {
    if (template.isClasspathBridge()) {
      return StructuredPropertyReferences.omitStored(text);
    }
    return StructuredPropertyReferences.rewrite(text, opContext, opContext.getAspectRetriever());
  }

  @Nonnull
  private static List<SearchTemplateJson.TermsBoost> renderBoosts(
      @Nullable SearchTemplateBoostArray boosts,
      @Nonnull OperationContext opContext,
      @Nonnull StructuredPropertyReferences.Resolver resolver) {
    if (boosts == null || boosts.isEmpty()) {
      return List.of();
    }
    List<SearchTemplateJson.TermsBoost> rendered = new ArrayList<>();
    for (SearchTemplateBoost boost : boosts) {
      if (!SearchTemplateViewer.INJECTABLES.contains(boost.getValues())) {
        throw new SearchTemplateException(
            "Search template boost values are not valid: " + boost.getValues());
      }
      String field =
          resolver.resolve(boost.getField(), boost.hasSubfield() ? boost.getSubfield() : null);
      List<String> values = SearchTemplateViewer.list(opContext, boost.getValues());
      if (!values.isEmpty()) {
        rendered.add(new SearchTemplateJson.TermsBoost(field, values, boost.getWeight()));
      }
    }
    return rendered;
  }

  /**
   * The widest index in the request, after this template's add, remove, and replace. A {@code
   * fieldConfiguration} search flag is not applied. Structured-property fields stay in the count:
   * they are queried beside the template body.
   */
  @Nonnull
  private SearchClauseBudget.FieldCounts clauseBudgetCounts(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull MergedSearchTemplate template) {
    boolean bridge = template.isClasspathBridge();
    StructuredPropertyReferences.Resolver resolver =
        bridge
            ? StructuredPropertyReferences.omitting()
            : StructuredPropertyReferences.resolver(opContext, opContext.getAspectRetriever());
    int fields = 0;
    int wordGramFields = 0;
    for (List<EntitySpec> indexSpecs :
        entitySpecs.stream().collect(Collectors.groupingBy(V3IndexKeys::resolve)).values()) {
      List<SearchFieldConfig> applied =
          SearchTemplateFields.applyTemplate(
              keywordQueryBuilder.templateBaseFieldConfigs(opContext, indexSpecs),
              template.getFields(),
              resolver);
      Set<List<String>> plain = new HashSet<>();
      Set<List<String>> grams = new HashSet<>();
      for (SearchFieldConfig field : applied) {
        if (!field.isQueryByDefault()) {
          continue;
        }
        String analyzer = field.analyzer() == null ? "" : field.analyzer();
        if (analyzer.contains("word_gram")) {
          grams.add(List.of(analyzer, field.fieldName()));
        } else {
          plain.add(List.of(analyzer, field.fieldName()));
        }
      }
      fields = Math.max(fields, plain.size());
      wordGramFields = Math.max(wordGramFields, grams.size());
    }
    // Like a word gram field, each of these clauses reads a word once and is never fuzzy
    return new SearchClauseBudget.FieldCounts(fields, wordGramFields + NAME_AND_ID_CLAUSES);
  }

  /**
   * Every Mustache-rendered section of the template, joined. A variable only has to be produced
   * when some section references it. The section text is the signal: the template URN is not,
   * because a copy or a child keeps the hole and changes the URN, and the shipped sets name the
   * same template differently.
   */
  @Nonnull
  private static String templateBlob(@Nonnull MergedSearchTemplate template) {
    return String.join(
        "\n",
        template.getQuery() == null ? "" : template.getQuery(),
        template.getClauses() == null ? "" : template.getClauses(),
        template.getFunctionScore() == null ? "" : template.getFunctionScore(),
        String.join("\n", template.getQueryFragments().values()));
  }

  @Nonnull
  /**
   * Whether every queried entity that has a name field opted into {@code v3.lowercase}. An entity
   * with no name field does not count. One name without the subfield means the shared clause would
   * name a field that index does not have.
   */
  private static boolean queriedNamesUseLowercase(@Nonnull List<EntitySpec> entitySpecs) {
    boolean sawName = false;
    for (EntitySpec spec : entitySpecs) {
      SearchFieldResolver resolver = new SearchFieldResolver(List.of(spec));
      boolean hasName =
          resolver.supports("name", SearchFieldResolver.Intent.EXACT)
              || resolver.supports("name", SearchFieldResolver.Intent.FULL_TEXT);
      if (!hasName) {
        continue;
      }
      sawName = true;
      if (!resolver.hasLowercaseSubfield("name")) {
        return false;
      }
    }
    return sawName;
  }

  private static List<String> entityTypeNames(@Nonnull List<EntitySpec> entitySpecs) {
    List<String> names = new ArrayList<>();
    for (EntitySpec spec : entitySpecs) {
      if (!names.contains(spec.getName())) {
        names.add(spec.getName());
      }
    }
    return names;
  }

  /**
   * {@code (double) float} prints binary noise ({@code 1.1f} becomes {@code 1.100000023841858}).
   */
  private static double exactNumber(float value) {
    return Double.parseDouble(Float.toString(value));
  }

  /**
   * Same fields as {@code V3SearchQueryBuilder#getWildcardContainsQuery}: analyzed {@code name} and
   * {@code title} fields, each boosted by {@code fieldBoost * 0.3}. The pattern is already
   * lowercased, so the clause does not set {@code case_insensitive}.
   */
  private static final float WILDCARD_BOOST_FACTOR = 0.3f;

  /** Matches {@code V3SearchQueryBuilder}'s {@code EXACT_MATCH_BOOST_MULTIPLIER}. */
  private static final float PREFIX_BOOST_MULTIPLIER = 6.0f;

  private static void putWildcardFields(
      @Nonnull Map<String, Object> context, @Nonnull List<SearchFieldConfig> fields) {
    Map<String, Float> boosts = new LinkedHashMap<>();
    for (SearchFieldConfig field : fields) {
      if (!field.isDelimitedSubfield()
          || (!"name".equals(field.shortName()) && !"title".equals(field.shortName()))) {
        continue;
      }
      boosts.merge(field.fieldName(), field.boost(), Math::max);
    }
    if (boosts.isEmpty()) {
      return;
    }
    List<Map<String, Object>> clauses = new ArrayList<>();
    boosts.entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .forEach(
            entry -> {
              Map<String, Object> clause = new LinkedHashMap<>();
              clause.put(SearchTemplateContextVariables.FIELD, entry.getKey());
              clause.put(
                  SearchTemplateContextVariables.BOOST,
                  exactNumber(entry.getValue() * WILDCARD_BOOST_FACTOR));
              clauses.add(clause);
            });
    context.put(SearchTemplateContextVariables.WILDCARD_FIELDS, clauses);
  }

  /**
   * Analyzed {@code name} and {@code qualifiedName} {@code .text} and {@code .stemmed} fields. Each
   * boost is {@code fieldBoost * prefixFactor * caseFactor * 6}. Omitted when prefix matching is
   * off or no field qualifies. {@code exact} and {@code structured} do not read this list.
   */
  private static void putPrefixFields(
      @Nonnull Map<String, Object> context,
      @Nonnull List<SearchFieldConfig> fields,
      @Nonnull ExactMatchConfiguration exact) {
    if (!exact.isWithPrefix()) {
      return;
    }
    float caseFactor =
        exact.getCaseSensitivityFactor() > 0.0f ? exact.getCaseSensitivityFactor() : 1.0f;
    float scale = exact.getPrefixFactor() * caseFactor * PREFIX_BOOST_MULTIPLIER;
    Map<String, Float> boosts = new LinkedHashMap<>();
    for (SearchFieldConfig field : fields) {
      if (field.isWordGramSubfield()) {
        continue;
      }
      String shortName = field.shortName();
      if (!"name".equals(shortName) && !"qualifiedName".equals(shortName)) {
        continue;
      }
      String fieldName = field.fieldName();
      if (!fieldName.endsWith(V3SearchFields.TEXT_SUFFIX)
          && !fieldName.endsWith(V3SearchFields.STEMMED_SUFFIX)) {
        continue;
      }
      boosts.merge(fieldName, field.boost() * scale, Math::max);
    }
    if (boosts.isEmpty()) {
      return;
    }
    List<Map<String, Object>> clauses = new ArrayList<>();
    boosts.entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .forEach(
            entry -> {
              Map<String, Object> clause = new LinkedHashMap<>();
              clause.put(SearchTemplateContextVariables.FIELD, entry.getKey());
              clause.put(SearchTemplateContextVariables.BOOST, exactNumber(entry.getValue()));
              clauses.add(clause);
            });
    context.put(SearchTemplateContextVariables.PREFIX_FIELDS, clauses);
  }

  @Nonnull
  private static String exactPath(
      @Nonnull SearchFieldResolver resolver,
      @Nonnull String field,
      @Nonnull SearchFieldResolver.Intent intent,
      @Nonnull String fallback) {
    return resolver.supports(field, intent) ? resolver.exactPath(field, intent) : fallback;
  }

  @Nonnull
  private static String analyzedPath(@Nonnull SearchFieldResolver resolver, @Nonnull String field) {
    // A field without text or stemmed subfields has no .text mapping.
    if (!resolver.supports(field, SearchFieldResolver.Intent.FULL_TEXT)) {
      return exactPath(resolver, field, SearchFieldResolver.Intent.EXACT, field);
    }
    SearchFieldResolver.Field resolved =
        resolver.resolve(field, SearchFieldResolver.Intent.FULL_TEXT);
    if (resolved.getSubfields().contains(V3SearchFields.TEXT)) {
      return resolved.getPath() + V3SearchFields.TEXT_SUFFIX;
    }
    if (resolved.getSubfields().contains(V3SearchFields.STEMMED)) {
      return resolved.getPath() + V3SearchFields.STEMMED_SUFFIX;
    }
    return resolved.getPath();
  }

  @Nonnull
  private static String stemmedPath(@Nonnull SearchFieldResolver resolver, @Nonnull String field) {
    if (!resolver.supports(field, SearchFieldResolver.Intent.FULL_TEXT)) {
      return exactPath(resolver, field, SearchFieldResolver.Intent.EXACT, field);
    }
    SearchFieldResolver.Field resolved =
        resolver.resolve(field, SearchFieldResolver.Intent.FULL_TEXT);
    if (resolved.getSubfields().contains(V3SearchFields.STEMMED)) {
      return resolved.getPath() + V3SearchFields.STEMMED_SUFFIX;
    }
    if (resolved.getSubfields().contains(V3SearchFields.TEXT)) {
      return resolved.getPath() + V3SearchFields.TEXT_SUFFIX;
    }
    return resolved.getPath();
  }

  /**
   * The write checks reject a clauses minimum with no should clause to count, but a template stored
   * before they did, or a should list this query's shape leaves empty, can still compose one. It
   * matches no document, so it is counted, and logged at most once an hour per template.
   */
  private static void unmatchableMinimum(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull QueryBuilder built,
      @Nullable String written) {
    SearchTemplateMetrics.unmatchableMinimum(opContext, urn);
    if (UNMATCHABLE_MINIMUM_WARNED.asMap().putIfAbsent(urn, Boolean.TRUE) == null) {
      BoolQueryBuilder bool = (BoolQueryBuilder) built;
      log.warn(
          "Search template {} sets clauses minimum_should_match {}, which requires {} should"
              + " clauses, and the search composes {} after pruning, so it matches no document",
          urn,
          written,
          bool.minimumShouldMatch(),
          bool.should().size());
    }
  }

  /**
   * Property clauses the template enabled. Java resolves field paths from the current definitions
   * and does not add a clause the template left unset. A classpath bridge still runs analyzed and
   * exact clauses, and skips name-and-value because that clause reads stored display names.
   */
  @Nonnull
  private static QueryBuilder propertyClauses(
      @Nonnull QueryBuilder built,
      @Nonnull Set<SearchFieldConfig> queried,
      @Nonnull List<StructuredPropertySearchCatalog.IndexedProperty> properties,
      @Nonnull String query,
      @Nullable StructuredPropertyQuery structuredPropertyQuery,
      boolean classpathBridge) {
    List<QueryBuilder> extras = new ArrayList<>();
    if (structuredPropertyQuery != null
        && StructuredPropertyClauses.runs(structuredPropertyQuery.getAnalyzedValue())) {
      extras.addAll(
          analyzedPropertyQueries(
              queried,
              properties,
              query,
              operator(structuredPropertyQuery.getAnalyzedValue()),
              StructuredPropertyClauses.weight(structuredPropertyQuery.getAnalyzedValue())));
    }
    if (structuredPropertyQuery != null
        && StructuredPropertyClauses.runs(structuredPropertyQuery.getExactValue())) {
      extras.addAll(
          valueTerms(
              queried,
              properties,
              query,
              StructuredPropertyClauses.weight(structuredPropertyQuery.getExactValue())));
    }
    if (!classpathBridge) {
      QueryBuilder nameAndValue = nameAndValue(queried, properties, query, structuredPropertyQuery);
      if (nameAndValue != null) {
        extras.add(nameAndValue);
      }
    }
    if (extras.isEmpty()) {
      return built;
    }
    BoolQueryBuilder combined = QueryBuilders.boolQuery().minimumShouldMatch(1);
    combined.should(built);
    extras.forEach(combined::should);
    return combined;
  }

  /**
   * The structured {@code /q} clause, built by {@link StructuredQueryRouting}. The template splices
   * this JSON. It is the user query only: authorization and system filters stay outside the body.
   */
  @Nonnull
  private static String structuredFragment(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull String query,
      @Nonnull List<SearchFieldConfig> queried) {
    List<SearchFieldConfig> shared = new ArrayList<>();
    List<SearchFieldConfig> properties = new ArrayList<>();
    for (SearchFieldConfig field : queried) {
      if (StructuredPropertyUtils.isStructuredPropertyField(field.fieldName())) {
        properties.add(field);
      } else {
        shared.add(field);
      }
    }
    SearchFieldResolver resolver =
        V3SearchFieldModel.forSearchableEntities(opContext.getEntityRegistry()).resolver();
    Optional<QueryBuilder> built =
        StructuredQueryRouting.build(query, shared, properties, resolver);
    return built.map(QueryBuilder::toString).orElse("{\"match_none\":{}}");
  }

  @Nonnull
  private static Operator operator(@Nullable StructuredPropertyClause clause) {
    if (clause != null
        && clause.hasOperator()
        && clause.getOperator() == StructuredPropertyOperator.AND) {
      return Operator.AND;
    }
    return Operator.OR;
  }

  @Nonnull
  private static List<QueryBuilder> analyzedPropertyQueries(
      @Nonnull Set<SearchFieldConfig> queried,
      @Nonnull List<StructuredPropertySearchCatalog.IndexedProperty> properties,
      @Nonnull String query,
      @Nonnull Operator operator,
      float weight) {
    Map<String, List<SearchFieldConfig>> byAnalyzer =
        queried.stream()
            .filter(field -> property(properties, field.fieldName()) != null)
            .filter(
                field ->
                    field.fieldName().endsWith(V3SearchFields.TEXT_SUFFIX)
                        || field.fieldName().endsWith(V3SearchFields.STEMMED_SUFFIX))
            .filter(field -> field.analyzer() != null)
            .collect(java.util.stream.Collectors.groupingBy(SearchFieldConfig::analyzer));
    List<QueryBuilder> clauses = new ArrayList<>();
    byAnalyzer.forEach(
        (analyzer, fields) -> {
          SimpleQueryStringBuilder clause =
              QueryBuilders.simpleQueryStringQuery(query)
                  .analyzer(analyzer)
                  .defaultOperator(operator)
                  .lenient(true);
          fields.forEach(
              field ->
                  clause.field(
                      field.fieldName(), (field.boost() == null ? 1f : field.boost()) * weight));
          clauses.add(clause);
        });
    return clauses;
  }

  @Nonnull
  private static List<QueryBuilder> valueTerms(
      @Nonnull Set<SearchFieldConfig> queried,
      @Nonnull List<StructuredPropertySearchCatalog.IndexedProperty> properties,
      @Nonnull String query,
      float weight) {
    String text = CustomizedQueryHandler.unquote(query);
    SearchTemplateQueryShape shape = SearchTemplateQueryShape.of(text);
    String termValue = shape.nameOnly ? shape.raw : query.trim();
    if (termValue.isEmpty()) {
      return List.of();
    }
    List<QueryBuilder> terms = new ArrayList<>();
    Map<StructuredPropertySearchCatalog.IndexedProperty, Float> selected = new LinkedHashMap<>();
    for (SearchFieldConfig field : queried) {
      StructuredPropertySearchCatalog.IndexedProperty property =
          property(properties, field.fieldName());
      if (property != null) {
        float boost = (field.boost() == null ? 1f : field.boost()) * weight;
        selected.merge(property, boost, Math::max);
      }
    }
    selected.forEach(
        (property, boost) -> {
          terms.add(QueryBuilders.termQuery(property.fieldPath(), termValue).boost(boost));
        });
    return terms;
  }

  @Nullable
  private static QueryBuilder nameAndValue(
      @Nonnull Set<SearchFieldConfig> queried,
      @Nonnull List<StructuredPropertySearchCatalog.IndexedProperty> properties,
      @Nonnull String query,
      @Nullable StructuredPropertyQuery structuredPropertyQuery) {
    if (structuredPropertyQuery == null
        || !StructuredPropertyClauses.runs(structuredPropertyQuery.getNameAndValue())) {
      return null;
    }
    StructuredPropertyClause clause = structuredPropertyQuery.getNameAndValue();
    if (clause == null || !clause.hasWeight() || clause.getWeight() == null) {
      return null;
    }
    float weight = clause.getWeight();
    if (!Float.isFinite(weight) || !(weight > 0f)) {
      return null;
    }
    return StructuredPropertyNameValue.disMax(query, queried, properties, weight);
  }

  @Nonnull
  private static List<SearchFieldConfig> withoutStructuredProperties(
      @Nonnull Set<SearchFieldConfig> queried) {
    List<SearchFieldConfig> fields = new ArrayList<>();
    for (SearchFieldConfig field : queried) {
      if (propertyBase(field.fieldName()) == null) {
        fields.add(field);
      }
    }
    return fields;
  }

  @Nullable
  private static String propertyBase(@Nonnull String fieldName) {
    if (!fieldName.startsWith(STRUCTURED_PROPERTY_MAPPING_FIELD + ".")) {
      return null;
    }
    return StructuredPropertySubfields.strip(fieldName);
  }

  @Nullable
  private static StructuredPropertySearchCatalog.IndexedProperty property(
      @Nonnull List<StructuredPropertySearchCatalog.IndexedProperty> properties,
      @Nonnull String fieldName) {
    for (StructuredPropertySearchCatalog.IndexedProperty property : properties) {
      if (fieldName.equals(property.fieldPath())
          || fieldName.startsWith(property.fieldPath() + ".")
          || fieldName.equals(property.fullTextPath())
          || fieldName.startsWith(property.fullTextPath() + ".")) {
        return property;
      }
    }
    return null;
  }

  @Nullable
  private static PostProcessComponent postProcess(
      @Nonnull OperationContext opContext, @Nonnull MergedSearchTemplate template) {
    com.linkedin.search.template.SearchTemplateComponent spec = template.getComponent();
    if (spec == null
        || SearchTemplateComponents.empty(spec)
        || spec.getMode() != com.linkedin.search.template.SearchTemplateComponentMode.POST_PROCESS
        || !spec.hasName()
        || !spec.hasVersion()
        || spec.getVersion() == null) {
      return null;
    }
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(opContext);
    if (coordinator == null) {
      return null;
    }
    return coordinator
        .components()
        .find(spec.getName(), spec.getVersion())
        .filter(PostProcessComponent.class::isInstance)
        .map(PostProcessComponent.class::cast)
        .orElse(null);
  }

  @Nonnull
  private static List<String> defaultQueryFields(@Nonnull Set<SearchFieldConfig> queried) {
    return SearchTemplateFields.analyzedFields(withoutStructuredProperties(queried));
  }

  @Nonnull
  private static Set<String> removedFields(
      @Nonnull List<SearchFieldConfig> before, @Nonnull Set<SearchFieldConfig> after) {
    Set<String> kept = new HashSet<>();
    for (SearchFieldConfig field : after) {
      kept.add(indexedBase(field.fieldName()));
    }
    Set<String> removed = new LinkedHashSet<>();
    for (SearchFieldConfig field : before) {
      String name = indexedBase(field.fieldName());
      if (!kept.contains(name)) {
        removed.add(name);
      }
    }
    return removed;
  }

  @Nonnull
  private static String indexedBase(@Nonnull String fieldName) {
    String base = propertyBase(fieldName);
    return base == null ? fieldName : base;
  }

  /**
   * The index field of a structured property with a numeric definition, for an engine-stage signal.
   * Null when the definition is missing, unreadable or not a number, or when a searched index does
   * not map the field as a number or its mapping cannot be read: the signal is then neutral rather
   * than failing the search.
   */
  @Nullable
  private String numericPropertyField(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull Urn propertyUrn) {
    try {
      if (opContext.getRetrieverContext() == null
          || opContext.getRetrieverContext().getCachingAspectRetriever() == null) {
        return null;
      }
      Aspect aspect =
          opContext
              .getRetrieverContext()
              .getCachingAspectRetriever()
              .getLatestAspectObject(
                  opContext, propertyUrn, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
      if (aspect == null || aspect.data() == null) {
        log.debug("Engine-stage ranking: no definition for structured property {}", propertyUrn);
        SearchTemplateMetrics.neutralSignal(opContext, "noDefinition");
        return null;
      }
      StructuredPropertyDefinition definition = new StructuredPropertyDefinition(aspect.data());
      if (StructuredPropertyUtils.getLogicalValueType(definition) != LogicalValueType.NUMBER) {
        log.debug("Engine-stage ranking: structured property {} is not numeric", propertyUrn);
        SearchTemplateMetrics.neutralSignal(opContext, "notNumber");
        return null;
      }
      String field =
          STRUCTURED_PROPERTY_MAPPING_FIELD
              + "."
              + StructuredPropertyUtils.toElasticsearchFieldName(propertyUrn, definition);
      IndexFieldMappings.Coverage coverage =
          fieldMappings.coverage(opContext, entitySpecs, field, IndexFieldMappings.NUMERIC_TYPES);
      if (coverage != IndexFieldMappings.Coverage.MAPPED) {
        log.debug(
            "Engine-stage ranking: structured property {} field {} is not mapped as a number on"
                + " every searched index ({})",
            propertyUrn,
            field,
            coverage);
        SearchTemplateMetrics.neutralSignal(opContext, neutralReason(coverage));
        return null;
      }
      return field;
    } catch (RuntimeException e) {
      log.debug(
          "Engine-stage ranking: structured property {} could not be resolved", propertyUrn, e);
      SearchTemplateMetrics.neutralSignal(opContext, "noDefinition");
      return null;
    }
  }

  /**
   * Whether every searched index maps a registry field as a number, or as a date for an age signal.
   * A field the engine-stage signal cannot read there leaves the signal neutral.
   */
  private boolean mappedOnEvery(
      @Nonnull OperationContext opContext,
      @Nonnull List<EntitySpec> entitySpecs,
      @Nonnull String field,
      boolean date) {
    IndexFieldMappings.Coverage coverage =
        fieldMappings.coverage(
            opContext,
            entitySpecs,
            field,
            date ? IndexFieldMappings.DATE_TYPES : IndexFieldMappings.NUMERIC_TYPES);
    if (coverage == IndexFieldMappings.Coverage.MAPPED) {
      return true;
    }
    SearchTemplateMetrics.neutralSignal(opContext, neutralReason(coverage));
    return false;
  }

  @Nonnull
  private static String neutralReason(@Nonnull IndexFieldMappings.Coverage coverage) {
    return coverage == IndexFieldMappings.Coverage.UNREADABLE ? "mappingError" : "unmapped";
  }
}

package com.linkedin.metadata.search.elasticsearch.query.template;

import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.search.template.SearchTemplateDefaultRoute;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRetrieval;
import com.linkedin.search.template.StructuredPropertyQuery;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;

/**
 * Rendered DSL checks. Structural limits run first in {@link SearchTemplatePolicyChecks}.
 * Elasticsearch bodies are parsed. Postgres bodies are rendered only.
 */
public final class SearchTemplateChecks {
  private static final Set<String> CLAUSES_KEYS =
      Set.of("must", "must_not", "filter", "should", "minimum_should_match");

  /**
   * Keys a search sets after the template's parameters (see {@code SearchV3QueryBuilder}), so a
   * parameter of the same name never reaches a search and must not reach the write-time sample.
   */
  private static final Set<String> SET_AFTER_PARAMETERS =
      Set.of(
          SearchTemplateViewer.URN,
          SearchTemplateViewer.GROUPS,
          SearchTemplateViewer.DOMAINS,
          SearchTemplateViewer.DOMAIN_LIST,
          SearchTemplateContextVariables.FLAGS);

  private SearchTemplateChecks() {}

  /** Checks the parent-merged template, which is the body that will render. */
  public static void checkMerged(@Nonnull MergedSearchTemplate merged, int maxLeafClauses) {
    checkMerged(
        merged,
        maxLeafClauses,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        null,
        null,
        null,
        SearchTemplateComponentRegistry.empty());
  }

  public static void checkMerged(
      @Nonnull MergedSearchTemplate merged,
      int maxLeafClauses,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs) {
    checkMerged(
        merged,
        maxLeafClauses,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        context,
        retriever,
        entitySpecs,
        SearchTemplateComponentRegistry.empty());
  }

  public static void checkMerged(
      @Nonnull MergedSearchTemplate merged,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      int maxRankingSignals,
      int maxRankingWindow,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs) {
    checkMerged(
        merged,
        maxLeafClauses,
        maxRoutes,
        maxRoutePatternLength,
        maxRankingSignals,
        maxRankingWindow,
        context,
        retriever,
        entitySpecs,
        SearchTemplateComponentRegistry.empty());
  }

  public static void checkMerged(
      @Nonnull MergedSearchTemplate merged,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs,
      @Nonnull SearchTemplateComponentRegistry registry) {
    checkMerged(
        merged,
        maxLeafClauses,
        maxRoutes,
        maxRoutePatternLength,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        context,
        retriever,
        entitySpecs,
        registry);
  }

  public static void checkMerged(
      @Nonnull MergedSearchTemplate merged,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      int maxRankingSignals,
      int maxRankingWindow,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs,
      @Nonnull SearchTemplateComponentRegistry registry) {
    SearchTemplateCapabilities.requireSemanticApiVersion(merged);
    SearchTemplateGates.legacyProfileId(merged);
    run(
        true,
        merged.isKnnInherited() && SearchTemplateCapabilities.keywordRerank(merged),
        compose(merged),
        maxLeafClauses,
        maxRoutes,
        maxRoutePatternLength,
        maxRankingSignals,
        maxRankingWindow,
        context,
        retriever,
        entitySpecs,
        registry);
  }

  /**
   * The rules over sections a child inherits separately, on one merged template: the {@code knn}
   * shape by the effective combine, similarity with {@code knn} or {@code next}, the native
   * embedding placeholders, {@code profiles} on a keyword rung, ranking beside a {@code knn} that
   * is not keywordRerank, and deprecated {@code model} and {@code field} names that disagree. A
   * parent write runs them on each inheriting child.
   */
  public static void checkInheritedSections(@Nonnull MergedSearchTemplate merged) {
    SearchTemplateCapabilities.requireSemanticApiVersion(merged);
    SearchTemplateGates.legacyProfileId(merged);
    SearchTemplateProperties composed = compose(merged);
    if (merged.getProfiles() != null) {
      SearchTemplateProfilesPolicy.check(merged.getProfiles());
    }
    SearchTemplatePolicyChecks.rejectRouterBody(composed);
    SearchTemplatePolicyChecks.checkMergedSections(composed);
    SearchTemplatePolicyChecks.requireKeywordForRanking(composed);
    String knn = merged.getKnn();
    if (knn != null && SearchTemplateDialect.ELASTICSEARCH.name().equals(merged.getDialect())) {
      String rendered = render(knn, SearchTemplateMustache.validationContext(knn));
      if (rendered != null) {
        checkKnn(rendered, merged.getRetrieval(), true);
      }
    }
  }

  @Nonnull
  private static SearchTemplateProperties compose(@Nonnull MergedSearchTemplate merged) {
    SearchTemplateProperties composed = new SearchTemplateProperties();
    composed.setName("merged");
    composed.setDialect(SearchTemplateDialect.valueOf(merged.getDialect()));
    composed.setApiVersion(merged.getApiVersion());
    if (!merged.getCapabilities().isEmpty()) {
      composed.setCapabilities(new StringArray(merged.getCapabilities()));
    }
    if (merged.getQuery() != null) {
      composed.setQuery(merged.getQuery());
    }
    if (merged.getClauses() != null) {
      composed.setClauses(merged.getClauses());
    }
    if (merged.getFunctionScore() != null) {
      composed.setFunctionScore(merged.getFunctionScore());
    }
    if (merged.getRescore() != null) {
      composed.setRescore(merged.getRescore());
    }
    if (merged.getKnn() != null) {
      composed.setKnn(merged.getKnn());
    }
    if (merged.getRanking() != null) {
      composed.setRanking(merged.getRanking());
    }
    if (merged.getComponent() != null) {
      composed.setComponent(merged.getComponent());
    }
    if (merged.getRetrieval() != null) {
      composed.setRetrieval(merged.getRetrieval());
    }
    if (merged.getProfiles() != null) {
      composed.setProfiles(merged.getProfiles());
    }
    if (merged.getScope() != null) {
      composed.setScope(merged.getScope());
    }
    if (merged.getLadder() != null) {
      composed.setLadder(merged.getLadder());
    }
    if (merged.getAggregations() != null) {
      composed.setAggregations(merged.getAggregations());
    }
    if (merged.getSort() != null) {
      composed.setSort(merged.getSort());
    }
    if (merged.getFields() != null) {
      composed.setFields(merged.getFields());
    }
    if (merged.getBoosts() != null) {
      composed.setBoosts(merged.getBoosts());
    }
    if (merged.getStructuredPropertyQuery() != null) {
      composed.setStructuredPropertyQuery(merged.getStructuredPropertyQuery());
    }
    if (merged.getFieldValueScores() != null) {
      composed.setFieldValueScores(merged.getFieldValueScores());
    }
    if (merged.getScoreMode() != null) {
      composed.setScoreMode(merged.getScoreMode());
    }
    if (merged.getBoostMode() != null) {
      composed.setBoostMode(merged.getBoostMode());
    }
    if (merged.getSearchType() != null) {
      composed.setSearchType(merged.getSearchType());
    }
    if (merged.getFieldFactors() != null) {
      composed.setFieldFactors(merged.getFieldFactors());
    }
    if (merged.getTermWeights() != null) {
      composed.setTermWeights(merged.getTermWeights());
    }
    if (merged.getEntityTypeBoosts() != null) {
      composed.setEntityTypeBoosts(merged.getEntityTypeBoosts());
    }
    if (merged.getNormalization() != null) {
      composed.setNormalization(merged.getNormalization());
    }
    if (!merged.getQueryFragments().isEmpty()) {
      composed.setQueryFragments(new StringMap(merged.getQueryFragments()));
    }
    if (merged.getDefaultRoute() != null) {
      SearchTemplateDefaultRoute route = new SearchTemplateDefaultRoute();
      route.setTemplate(UrnUtils.getUrn(merged.getDefaultRoute()));
      composed.setDefaultRoute(route);
    }
    if (merged.getHighlightFields() != null
        && !SearchTemplateLoader.emptyHighlights(merged.getHighlightFields())) {
      composed.setHighlightFields(merged.getHighlightFields());
    }
    composed.setMatchedFields(merged.isMatchedFields());
    if (!merged.getParameters().isEmpty()) {
      composed.setParameters(new StringMap(merged.getParameters()));
    }
    return composed;
  }

  public static void check(@Nonnull SearchTemplateProperties properties, int maxLeafClauses) {
    check(
        properties,
        maxLeafClauses,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        null,
        null,
        null,
        SearchTemplateComponentRegistry.empty());
  }

  public static void check(
      @Nonnull SearchTemplateProperties properties,
      int maxLeafClauses,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs) {
    check(
        properties,
        maxLeafClauses,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        context,
        retriever,
        entitySpecs,
        SearchTemplateComponentRegistry.empty());
  }

  public static void check(
      @Nonnull SearchTemplateProperties properties,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      int maxRankingSignals,
      int maxRankingWindow,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs) {
    check(
        properties,
        maxLeafClauses,
        maxRoutes,
        maxRoutePatternLength,
        maxRankingSignals,
        maxRankingWindow,
        context,
        retriever,
        entitySpecs,
        SearchTemplateComponentRegistry.empty());
  }

  public static void check(
      @Nonnull SearchTemplateProperties properties,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs,
      @Nonnull SearchTemplateComponentRegistry registry) {
    check(
        properties,
        maxLeafClauses,
        maxRoutes,
        maxRoutePatternLength,
        Integer.MAX_VALUE,
        Integer.MAX_VALUE,
        context,
        retriever,
        entitySpecs,
        registry);
  }

  public static void check(
      @Nonnull SearchTemplateProperties properties,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      int maxRankingSignals,
      int maxRankingWindow,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs,
      @Nonnull SearchTemplateComponentRegistry registry) {
    run(
        false,
        false,
        properties,
        maxLeafClauses,
        maxRoutes,
        maxRoutePatternLength,
        maxRankingSignals,
        maxRankingWindow,
        context,
        retriever,
        entitySpecs,
        registry);
  }

  /**
   * {@code merged} is true for the parent chain merged into one template. Rules that span sections
   * a child can inherit separately run only then.
   */
  private static void run(
      boolean merged,
      boolean knnInherited,
      @Nonnull SearchTemplateProperties properties,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      int maxRankingSignals,
      int maxRankingWindow,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs,
      @Nonnull SearchTemplateComponentRegistry registry) {
    try {
      checkProperties(
          merged,
          knnInherited,
          properties,
          maxLeafClauses,
          maxRoutes,
          maxRoutePatternLength,
          maxRankingSignals,
          maxRankingWindow,
          context,
          retriever,
          entitySpecs,
          registry);
    } catch (SearchTemplateException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new SearchTemplateException("Search template is not valid", e);
    }
  }

  private static void checkProperties(
      boolean merged,
      boolean knnInherited,
      @Nonnull SearchTemplateProperties properties,
      int maxLeafClauses,
      int maxRoutes,
      int maxRoutePatternLength,
      int maxRankingSignals,
      int maxRankingWindow,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever,
      @Nullable Collection<EntitySpec> entitySpecs,
      @Nonnull SearchTemplateComponentRegistry registry) {
    SearchTemplatePolicyChecks.check(
        merged,
        properties,
        maxRoutes,
        maxRoutePatternLength,
        maxRankingSignals,
        maxRankingWindow,
        context,
        retriever,
        entitySpecs,
        registry);
    Map<String, String> fragments = rewriteFragments(properties, context, retriever);
    String query =
        rewrite(section(properties.hasQuery() ? properties.getQuery() : null), context, retriever);
    if (query != null) {
      SearchTemplateHoles.requirePresent(query, fragments.keySet());
    }
    String clauses =
        rewrite(
            section(properties.hasClauses() ? properties.getClauses() : null), context, retriever);
    String functionScore =
        rewrite(
            section(properties.hasFunctionScore() ? properties.getFunctionScore() : null),
            context,
            retriever);
    String rescore =
        rewrite(
            section(properties.hasRescore() ? properties.getRescore() : null), context, retriever);
    String knn = section(properties.hasKnn() ? properties.getKnn() : null);
    String aggregations =
        rewrite(
            section(properties.hasAggregations() ? properties.getAggregations() : null),
            context,
            retriever);
    String sort =
        rewrite(section(properties.hasSort() ? properties.getSort() : null), context, retriever);
    rewriteHighlights(properties, context, retriever);
    String source =
        String.join(
            "\n",
            nullToEmpty(query),
            nullToEmpty(clauses),
            nullToEmpty(functionScore),
            nullToEmpty(rescore),
            nullToEmpty(knn),
            nullToEmpty(aggregations),
            nullToEmpty(sort),
            String.join("\n", fragments.values()));
    rejectUnescaped(query, clauses, functionScore, rescore, knn, aggregations, sort, fragments);
    Map<String, Object> searched =
        spliced(
            sample(source, properties.hasParameters() ? properties.getParameters() : Map.of()),
            fragments);
    String renderedQuery = render(query, searched);
    String renderedClauses = render(clauses, searched);
    String renderedFunctionScore = render(functionScore, searched);
    String renderedRescore = render(rescore, searched);
    // A search reads the knn settings and blend from knn rendered with the bare sample, so they
    // are checked that way; its forbidden-clause check renders knn as the other sections.
    String renderedKnn = render(knn, sample(source, Map.of()));
    String renderedAggregations = render(aggregations, searched);
    String renderedSort = render(sort, searched);
    if (properties.getDialect() != SearchTemplateDialect.ELASTICSEARCH) {
      return;
    }
    rejectForbidden(renderedQuery, "query");
    rejectForbidden(renderedClauses, "clauses");
    rejectForbidden(renderedFunctionScore, "functionScore");
    rejectForbidden(renderedRescore, "rescore");
    rejectForbidden(render(knn, searched), "knn");
    rejectForbidden(renderedAggregations, "aggregations");
    rejectForbidden(renderedSort, "sort");
    if (SearchTemplateJson.isTopLevelFunctionScore(renderedQuery)) {
      throw new SearchTemplateException(
          "Search template query cannot be a top-level function_score");
    }
    if (renderedRescore != null && SearchTemplateJson.boostModeReplace(renderedFunctionScore)) {
      throw new SearchTemplateException(
          "Search template rescore cannot be combined with functionScore.boost_mode replace");
    }
    if (renderedRescore != null && SearchTemplateJson.sortClauseCount(renderedSort) > 0) {
      throw new SearchTemplateException("Search template rescore cannot be combined with sort");
    }
    if (renderedKnn != null) {
      checkKnn(
          renderedKnn,
          properties.hasRetrieval() ? properties.getRetrieval() : null,
          merged || properties.hasRetrieval());
    }
    // A template that inherits a keywordRerank knn and adds a sort keeps keyword order on a sorted
    // search, so an existing sorted child stays writable. Any other knn with a sort is rejected.
    if (renderedKnn != null
        && !knnInherited
        && SearchTemplateJson.sortClauseCount(renderedSort) > 0) {
      throw new SearchTemplateException(
          "Search template knn cannot be combined with a sort that renders clauses at write time."
              + " A sort that renders empty here is accepted: a query it orders keeps that order"
              + " and is not reranked");
    }
    if (renderedQuery != null) {
      SearchTemplateJson.parseQuery(renderedQuery);
    }
    if (renderedAggregations != null) {
      SearchTemplateJson.parseAggregations(renderedAggregations);
    }
    if (renderedSort != null) {
      SearchTemplateJson.parseSort(renderedSort);
    }
    if (renderedClauses != null) {
      rejectUnknownClausesKeys(renderedClauses);
    }
    QueryBuilder composed = composedQuery(renderedQuery, renderedClauses);
    // One aspect can take its should clauses from the body, parameters or fragments it inherits,
    // so only the merged check, which every write runs before commit, judges the minimum.
    if (renderedClauses != null && merged) {
      rejectUnmatchableMinimum(composed, renderedClauses);
      rejectPropertyWrapperMinimum(properties, renderedQuery, renderedClauses);
    }
    int leaves = composedLeaves(composed, renderedFunctionScore);
    leaves += SearchTemplateJson.rescoreLeaves(renderedRescore);
    if (leaves > maxLeafClauses) {
      throw new SearchTemplateException(
          "Search template has " + leaves + " leaf clauses and the limit is " + maxLeafClauses);
    }
  }

  /**
   * The effective combine picks one parser. keywordRerank reads the blend shape, and a rung with no
   * combine keeps the earlier shape, which requires {@code field}. One aspect that sets no
   * retrieval may inherit its combine, so it is only checked as JSON here, and the merged check
   * applies the parser.
   */
  public static void checkKnn(
      @Nonnull String renderedKnn,
      @Nullable SearchTemplateRetrieval retrieval,
      boolean combineKnown) {
    if (!combineKnown) {
      SearchTemplateJson.requireObject(renderedKnn, "knn");
      return;
    }
    String combine = SearchTemplateCapabilities.combine(retrieval);
    if (combine == null) {
      SearchTemplateJson.parseKnn(renderedKnn);
    } else if (SearchTemplateCapabilities.COMBINE_KEYWORD_RERANK.equals(combine)) {
      SearchTemplateJson.parseRerankKnn(renderedKnn);
    } else {
      SearchTemplateJson.requireObject(renderedKnn, "knn");
    }
  }

  /**
   * What the merged write check would reject in a merged template's clauses minimum, or null: a
   * minimum that renders to a value a search rejects, one above its composed query's should clause
   * count, rendered with the write-time sample, or one {@link #propertyWrapperProblem} rejects
   * while its structured-property clauses run. Property references resolve as the write check
   * resolves them. A reference that does not resolve, or a body or clauses that cannot be rendered
   * or parsed, counts as null: the child's own write check reports that, not a parent's.
   */
  @Nullable
  public static String clausesMinimumProblem(
      @Nonnull MergedSearchTemplate merged,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever) {
    String clauses = merged.getClauses();
    if (clauses == null
        || !SearchTemplateDialect.ELASTICSEARCH.name().equals(merged.getDialect())) {
      return null;
    }
    try {
      String query = rewrite(merged.getQuery(), context, retriever);
      String resolvedClauses = rewrite(clauses, context, retriever);
      Map<String, String> fragments = new LinkedHashMap<>();
      merged
          .getQueryFragments()
          .forEach(
              (name, value) -> {
                if (value != null) {
                  fragments.put(name, rewrite(value, context, retriever));
                }
              });
      String source =
          String.join(
              "\n", nullToEmpty(query), resolvedClauses, String.join("\n", fragments.values()));
      Map<String, Object> searched = spliced(sample(source, merged.getParameters()), fragments);
      String renderedQuery = render(query, searched);
      String renderedClauses = render(resolvedClauses, searched);
      if (renderedClauses == null) {
        return null;
      }
      String minimum;
      try {
        minimum = SearchTemplateJson.clausesMinimum(SearchTemplateJson.read(renderedClauses));
      } catch (SearchTemplateException e) {
        // A parent's parameters can render a child's minimum into a value every search rejects.
        return "its clauses " + e.getMessage();
      }
      if (minimum == null) {
        return null;
      }
      String wrapper =
          propertyWrapperProblem(merged.getStructuredPropertyQuery(), minimum, renderedQuery);
      if (wrapper != null) {
        return "its clauses set " + wrapper;
      }
      QueryBuilder built =
          renderedQuery == null
              ? QueryBuilders.matchAllQuery()
              : SearchTemplateJson.parseQueryAsWritten(renderedQuery);
      if (SearchTemplateJson.minimumUnmatchable(
          SearchTemplateJson.mergeClauses(built, renderedClauses))) {
        return "its clauses set minimum_should_match above the should clauses of the query it"
            + " would compose, so it would match no document";
      }
      return null;
    } catch (RuntimeException e) {
      return null;
    }
  }

  /**
   * A clauses minimum that requires a should clause when the composed bool has none matches no
   * document: the engine does not cap the minimum at the should count. Structured-property clauses
   * can add should clauses at search time, but only when such properties exist for the request, so
   * the template is rejected rather than matching nothing wherever they do not.
   */
  private static void rejectUnmatchableMinimum(
      @Nonnull QueryBuilder built, @Nonnull String clauses) {
    String minimum = SearchTemplateJson.clausesMinimum(SearchTemplateJson.read(clauses));
    if (minimum != null && SearchTemplateJson.minimumUnmatchable(built)) {
      throw new SearchTemplateException(
          "Search template clauses set minimum_should_match "
              + minimum
              + ", more should clauses than the composed query has for the write-time sample query,"
              + " so such a query would match no document. Add should clauses or lower the"
              + " minimum");
    }
  }

  private static void rejectPropertyWrapperMinimum(
      @Nonnull final SearchTemplateProperties properties,
      @Nullable final String renderedQuery,
      @Nonnull final String renderedClauses) {
    String minimum = SearchTemplateJson.clausesMinimum(SearchTemplateJson.read(renderedClauses));
    if (minimum == null) {
      return;
    }
    String problem =
        propertyWrapperProblem(
            properties.hasStructuredPropertyQuery()
                ? properties.getStructuredPropertyQuery()
                : null,
            minimum,
            renderedQuery);
    if (problem != null) {
      throw new SearchTemplateException(
          "Search template clauses set "
              + problem
              + ". Set the minimum in the body's own bool instead");
    }
  }

  /**
   * What is wrong with a clauses minimum while structured-property clauses run, or null. A search
   * makes the body one should beside those clauses, with a minimum of 1 that the clauses minimum
   * replaces, only when the request has such properties; otherwise the clauses merge into the body.
   * A minimum of 1 over a body bool with only should clauses and no minimum of its own needs one of
   * them either way. Any other value or body changes its meaning with the request.
   */
  @Nullable
  private static String propertyWrapperProblem(
      @Nullable final StructuredPropertyQuery query,
      @Nonnull final String minimum,
      @Nullable final String renderedQuery) {
    if (!propertyClausesRun(query) || ("1".equals(minimum.trim()) && shouldOnly(renderedQuery))) {
      return null;
    }
    return "minimum_should_match "
        + minimum
        + " while structured-property clauses run, so it would count the body and those clauses"
        + " where the request has such properties and the body's own should clauses where it does"
        + " not. Only 1 over a body bool with only should clauses and no minimum of its own means"
        + " the same in both";
  }

  private static boolean shouldOnly(@Nullable final String renderedQuery) {
    return renderedQuery != null
        && SearchTemplateJson.shouldOnly(SearchTemplateJson.parseQuery(renderedQuery));
  }

  private static boolean propertyClausesRun(@Nullable final StructuredPropertyQuery query) {
    return query != null
        && (StructuredPropertyClauses.runs(query.getAnalyzedValue())
            || StructuredPropertyClauses.runs(query.getExactValue())
            || StructuredPropertyClauses.runs(query.getNameAndValue()));
  }

  /**
   * Clauses are one JSON object, and a key the merge does not read, such as a misspelled minimum,
   * would do nothing: the merge ignores clauses of any other shape.
   */
  private static void rejectUnknownClausesKeys(@Nonnull String clauses) {
    JsonNode parsed = SearchTemplateJson.read(clauses);
    if (!parsed.isObject()) {
      throw new SearchTemplateException("Search template clauses must be a JSON object");
    }
    List<String> unknown = new ArrayList<>();
    parsed
        .fieldNames()
        .forEachRemaining(
            name -> {
              if (!CLAUSES_KEYS.contains(name)) {
                unknown.add(name);
              }
            });
    if (!unknown.isEmpty()) {
      throw new SearchTemplateException(
          "Search template clauses accept must, must_not, filter, should and"
              + " minimum_should_match, not "
              + String.join(", ", unknown));
    }
  }

  @Nullable
  private static QueryBuilder composedQuery(@Nullable String query, @Nullable String clauses) {
    if (query == null && clauses == null) {
      return null;
    }
    QueryBuilder built;
    if (query == null) {
      built = QueryBuilders.matchAllQuery();
    } else if (clauses != null && SearchTemplateJson.minimumOf(clauses) != null) {
      built = SearchTemplateJson.parseQueryAsWritten(query);
    } else {
      built = SearchTemplateJson.parseQuery(query);
    }
    return clauses == null ? built : SearchTemplateJson.mergeClauses(built, clauses);
  }

  private static int composedLeaves(
      @Nullable QueryBuilder composed, @Nullable String functionScore) {
    if (composed == null && functionScore == null) {
      return 0;
    }
    QueryBuilder built = composed == null ? QueryBuilders.matchAllQuery() : composed;
    if (functionScore != null) {
      built =
          SearchTemplateJson.wrapFunctionScore(
              built, functionScore, List.of(), SearchTemplateJson.FunctionScoreTail.none());
    }
    return SearchTemplateJson.countLeaves(built.toString());
  }

  private static void rejectUnescaped(
      @Nullable String query,
      @Nullable String clauses,
      @Nullable String functionScore,
      @Nullable String rescore,
      @Nullable String knn,
      @Nullable String aggregations,
      @Nullable String sort,
      @Nonnull Map<String, String> fragments) {
    Set<String> holes = fragments.keySet();
    SearchTemplateHoles.rejectUnescaped("query", query, holes);
    SearchTemplateHoles.rejectUnescaped("clauses", clauses, holes);
    SearchTemplateHoles.rejectUnescaped("functionScore", functionScore, holes);
    SearchTemplateHoles.rejectUnescaped("rescore", rescore, holes);
    SearchTemplateHoles.rejectUnescaped("knn", knn, holes);
    SearchTemplateHoles.rejectUnescaped("aggregations", aggregations, holes);
    SearchTemplateHoles.rejectUnescaped("sort", sort, holes);
    fragments.forEach(
        (name, value) -> SearchTemplateHoles.rejectUnescaped("queryFragments", value, holes));
  }

  /**
   * The write-time values a template renders with. Both write paths read it, so a section a search
   * renders is checked the same way in each.
   */
  @Nonnull
  private static Map<String, Object> sample(
      @Nonnull final String source, @Nonnull final Map<String, String> parameters) {
    Map<String, Object> mustache =
        new LinkedHashMap<>(SearchTemplateMustache.validationContext(source));
    // Sample values so a stored native mixed query renders to valid JSON at write time.
    mustache.put(SearchTemplateHoles.EMBEDDING_CLAUSES_JSON, "{ \"match_all\": {} }");
    mustache.put("embeddingField", "embeddings.vector");
    putParameters(mustache, parameters);
    return mustache;
  }

  /**
   * The sample plus each rendered query fragment, which a search puts over the template's
   * parameters for every section it renders.
   */
  @Nonnull
  private static Map<String, Object> spliced(
      @Nonnull final Map<String, Object> mustache, @Nonnull final Map<String, String> fragments) {
    Map<String, Object> spliced = new LinkedHashMap<>(mustache);
    for (Map.Entry<String, String> entry : fragments.entrySet()) {
      String rendered = render(entry.getValue(), mustache);
      if (rendered != null) {
        spliced.put(entry.getKey(), rendered);
      }
    }
    return spliced;
  }

  /**
   * Puts the template's parameters over the computed sample values, as a search does, except the
   * viewer and flags keys a search sets after them.
   */
  private static void putParameters(
      @Nonnull final Map<String, Object> mustache, @Nonnull final Map<String, String> parameters) {
    parameters.forEach(
        (key, value) -> {
          if (!SET_AFTER_PARAMETERS.contains(key)) {
            mustache.put(key, value);
          }
        });
  }

  private static void rejectForbidden(@Nullable String json, @Nonnull String section) {
    SearchTemplateJson.rejectForbidden(json, section);
  }

  private static void rewriteHighlights(
      @Nonnull SearchTemplateProperties properties,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever) {
    if (!properties.hasHighlightFields() || properties.getHighlightFields() == null) {
      return;
    }
    var highlights = properties.getHighlightFields();
    rewriteAll(highlights.hasAdd() ? highlights.getAdd() : null, context, retriever);
    rewriteAll(highlights.hasRemove() ? highlights.getRemove() : null, context, retriever);
    rewriteAll(highlights.hasReplace() ? highlights.getReplace() : null, context, retriever);
  }

  private static void rewriteAll(
      @Nullable Iterable<String> names,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever) {
    if (names == null) {
      return;
    }
    for (String name : names) {
      StructuredPropertyReferences.rewrite(name, context, retriever);
    }
  }

  @Nonnull
  private static Map<String, String> rewriteFragments(
      @Nonnull SearchTemplateProperties properties,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever) {
    Map<String, String> fragments = new LinkedHashMap<>();
    if (!properties.hasQueryFragments() || properties.getQueryFragments() == null) {
      return fragments;
    }
    properties
        .getQueryFragments()
        .forEach(
            (name, value) -> {
              if (value != null && !value.isEmpty()) {
                fragments.put(name, rewrite(value, context, retriever));
              }
            });
    return fragments;
  }

  @Nullable
  private static String rewrite(
      @Nullable String text,
      @Nullable OperationFingerprint context,
      @Nullable AspectRetriever retriever) {
    return StructuredPropertyReferences.rewrite(text, context, retriever);
  }

  @Nullable
  private static String render(@Nullable String template, @Nonnull Map<String, Object> context) {
    if (template == null) {
      return null;
    }
    String rendered = SearchTemplateMustache.render(template, context).trim();
    return rendered.isEmpty() ? null : rendered;
  }

  @Nullable
  private static String section(@Nullable String value) {
    if (value == null || value.isBlank()) {
      return null;
    }
    return value;
  }

  @Nonnull
  private static String nullToEmpty(@Nullable String value) {
    return value == null ? "" : value;
  }
}

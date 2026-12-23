package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD;

import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.RankingFieldMappings;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.RankingFields;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.SignalRescoreCompiler;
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
import java.util.regex.Pattern;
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
          SearchTemplateContextVariables.FLAGS,
          SearchTemplateWordLists.LISTS,
          SearchTemplateWordLists.LISTS_JSON);

  // A body that reads one of these renders differently for a one-word query
  private static final Pattern ONE_WORD_KEYS =
      Pattern.compile(
          "\\{\\{[#^&]?\\s*("
              + SearchTemplateContextVariables.NAME_ONLY
              + "|"
              + SearchTemplateContextVariables.HAS_LIGHT_FIELDS
              + "|"
              + SearchTemplateContextVariables.LIGHT_FIELDS_JSON
              + ")\\s*}}");

  /**
   * For each kind of one-word query, a real query with the fewest flags that kind can have and one
   * with the most; {@link #oneWordContexts} lists the flags and the kinds.
   */
  @VisibleForTesting
  static final List<String> FEWEST_FLAGS = List.of("", "a", "a1", "a1!", "a1b2", "a1b2!");

  @VisibleForTesting
  static final List<String> MOST_FLAGS =
      List.of("a.b.c.d-e_f", "a1-b_c_d_e", "a1.b.c.d-e_f", "a1b2c3-d_e_f_g", "a1b2c3.d.e.f-g_h");

  /** The variables a search fills from the query text, all empty for a blank query. */
  private static final List<String> QUERY_TEXT_KEYS =
      List.of(
          SearchTemplateContextVariables.QUERY,
          SearchTemplateContextVariables.RAW,
          SearchTemplateContextVariables.ESCAPED,
          SearchTemplateContextVariables.NORMALIZED,
          SearchTemplateContextVariables.NORMALIZED_KEYWORD,
          SearchTemplateContextVariables.ALPHANUMERIC_SPLIT,
          SearchTemplateContextVariables.UNQUOTED_QUERY,
          SearchTemplateContextVariables.UNQUOTED,
          SearchTemplateContextVariables.FUZZY_QUERY,
          SearchTemplateContextVariables.FUZZY,
          SearchTemplateContextVariables.BROAD_QUERY,
          SearchTemplateContextVariables.LIGHT_QUERY_TEXT,
          SearchTemplateContextVariables.SHORTENED,
          SearchTemplateContextVariables.LAST_SEGMENT,
          SearchTemplateContextVariables.NORMALIZED_LAST_SEGMENT);

  private static final List<String> SYNONYM_KEYS =
      List.of(
          SearchTemplateContextVariables.SYNONYM_QUERIES,
          SearchTemplateContextVariables.SYNONYMS,
          SearchTemplateContextVariables.EXACT_SYNONYMS);

  /** A numeric property field for the write-time engine-stage count; its name adds no clause. */
  private static final String SAMPLE_NUMBER_FIELD =
      STRUCTURED_PROPERTY_MAPPING_FIELD + ".sampleNumber";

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
        merged,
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
    if (!merged.getLists().isEmpty()) {
      composed.setLists(SearchTemplateWordLists.records(merged.getLists()));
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
        null,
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
   * a child can inherit separately run only then. {@code mergedTemplate} is that template, whose
   * engine stage counts toward the leaf limit; null for one aspect.
   */
  private static void run(
      boolean merged,
      boolean knnInherited,
      @Nonnull SearchTemplateProperties properties,
      @Nullable MergedSearchTemplate mergedTemplate,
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
          mergedTemplate,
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
      @Nullable MergedSearchTemplate mergedTemplate,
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
    Map<String, String> parameters =
        properties.hasParameters() ? properties.getParameters() : Map.of();
    // One aspect may read a list its parent sets, so its render reads the sample words. The merged
    // template renders the words it has.
    Map<String, List<String>> lists =
        merged ? SearchTemplateWordLists.values(properties) : Map.of();
    Sections sections =
        new Sections(query, clauses, functionScore, rescore, knn, aggregations, sort);
    Map<String, Object> sampleContext = sample(source, parameters, lists);
    Sections searched = renderSections(sections, fragments, sampleContext);
    if (properties.getDialect() != SearchTemplateDialect.ELASTICSEARCH) {
      return;
    }
    checkRendered(
        searched,
        knnInherited,
        merged,
        properties,
        maxLeafClauses,
        engineStageLeaves(mergedTemplate, sampleContext, searched.rescore(), maxRankingWindow),
        "");
    // A search reads the knn settings and blend from knn rendered with the bare sample, so only
    // that render checks them; the forbidden-clause check renders knn as the other sections.
    String bareKnn = render(knn, sample(source, Map.of(), lists));
    if (bareKnn != null) {
      checkKnn(
          bareKnn,
          properties.hasRetrieval() ? properties.getRetrieval() : null,
          merged || properties.hasRetrieval());
    }
    if (ONE_WORD_KEYS.matcher(source).find()) {
      int wildcardMinimumLength =
          SearchTemplateNormalizationPolicy.resolve(
                  properties.hasNormalization() ? properties.getNormalization() : null)
              .wildcardMinimumLength();
      for (Map<String, Object> oneWord :
          oneWordContexts(source, parameters, lists, wildcardMinimumLength)) {
        Sections rendered = renderSections(sections, fragments, oneWord);
        checkRendered(
            rendered,
            knnInherited,
            merged,
            properties,
            maxLeafClauses,
            engineStageLeaves(mergedTemplate, oneWord, rendered.rescore(), maxRankingWindow),
            " for a one-word query");
      }
    }
  }

  /**
   * The leaf clauses the merged engine stage adds for one render context, compiled as a search
   * compiles it, so a template whose query and engine stage together exceed the limit is rejected
   * when it is written. A structured-property signal, and every number or date field, counts as if
   * it were mapped. A raw rescore runs instead of the engine stage, and a stage this build cannot
   * run adds nothing, since selection rejects it. A vector rung never attaches the engine stage, so
   * it adds nothing there either. A search counts the clauses again, for its own query.
   */
  private static int engineStageLeaves(
      @Nullable MergedSearchTemplate merged,
      @Nonnull Map<String, Object> context,
      @Nullable String renderedRescore,
      int maxRankingWindow) {
    if (merged == null
        || renderedRescore != null
        || merged.getRanking() == null
        || !merged.getRanking().hasRescore()
        || SearchTemplateCapabilities.admitsVectorHits(merged)
        || SignalRescoreCompiler.unsupported(merged.getRanking().getRescore()) != null) {
      return 0;
    }
    SignalRescoreCompiler.Compiled compiled =
        new SignalRescoreCompiler(maxRankingWindow)
            .compile(
                merged,
                context,
                sampleRankingFields(context),
                RankingFieldMappings.allMapped(property -> SAMPLE_NUMBER_FIELD));
    return compiled == null ? 0 : compiled.leafClauses();
  }

  /** The name fields of the render context, as a search reads them for the name signals. */
  @Nonnull
  private static RankingFields sampleRankingFields(@Nonnull Map<String, Object> context) {
    return new RankingFields(
        List.of(String.valueOf(context.get(SearchTemplateContextVariables.NAME_TEXT))),
        List.of(String.valueOf(context.get(SearchTemplateContextVariables.QUALIFIED_NAME_TEXT))),
        String.valueOf(context.get(SearchTemplateContextVariables.NAME_KEYWORD)),
        String.valueOf(context.get(SearchTemplateContextVariables.QUALIFIED_NAME_KEYWORD)),
        String.valueOf(context.get(SearchTemplateContextVariables.ID_KEYWORD)));
  }

  /** The sections of a template that render with the Mustache context. */
  private record Sections(
      @Nullable String query,
      @Nullable String clauses,
      @Nullable String functionScore,
      @Nullable String rescore,
      @Nullable String knn,
      @Nullable String aggregations,
      @Nullable String sort) {}

  /** Renders the fragments, then every section with them, as a search splices them in. */
  @Nonnull
  private static Sections renderSections(
      @Nonnull Sections sections,
      @Nonnull Map<String, String> fragments,
      @Nonnull Map<String, Object> context) {
    Map<String, Object> searched = spliced(context, fragments);
    return new Sections(
        render(sections.query(), searched),
        render(sections.clauses(), searched),
        render(sections.functionScore(), searched),
        render(sections.rescore(), searched),
        render(sections.knn(), searched),
        render(sections.aggregations(), searched),
        render(sections.sort(), searched));
  }

  /**
   * The sample renders nameOnly false, the multi-word branch, with light fields, which a one-word
   * query has none of, so a body that reads either is also checked as real one-word queries render
   * it, each context set from the shape of one query by the code a search uses, so it holds no mix
   * of flags that no query has.
   *
   * <p>The flags that differ between one-word queries: {@code multiWord}, {@code letterDigitParts}
   * and {@code flags.alphanumericSplit}, which a word has when it splits at a letter/digit
   * boundary; {@code longQuery} and {@code longPhrase}, when it splits into four parts or more;
   * {@code flags.exactNameLetterDigit}, when a split word holds only letters, digits, underscores
   * and hyphens and does not start with a hyphen; {@code dotted}, {@code fullyQualifiedName},
   * {@code fqnParts}, {@code deepPath} and {@code spacelessDotted} by its dots; {@code
   * longExactName}, {@code operatorEscaped}, {@code spacelessIdentifier} and {@code
   * wholeIdentifier} by its delimiters, operators and digits; {@code wildcardTerm} by its length;
   * and {@code synonyms} and {@code exactSynonyms}, which come from the synonym files and the
   * template's {@code synonymLists}, so any word can have them or not.
   *
   * <p>The split flags take five combinations: no split, a split into two or three parts or into
   * four or more, each an exact name or not, as {@code a}, {@code a1}, {@code a1!}, {@code a1b2}
   * and {@code a1b2!}. Those words have the fewest other flags their kind can have, and no
   * synonyms; the empty query, from a blank search, is checked with them, since even one character
   * has {@code wildcardTerm} when the template's minimum is one. {@code a.b.c.d-e_f}, {@code
   * a1-b_c_d_e}, {@code a1.b.c.d-e_f}, {@code a1b2c3-d_e_f_g} and {@code a1b2c3.d.e.f-g_h} have the
   * most, with synonyms: every other flag, except the dots an exact name cannot hold. Trailing
   * letters, which change no other flag, lengthen them to the template's {@code
   * wildcardMinimumLength}, so they have {@code wildcardTerm}. So every flag is checked both ways
   * for each kind. A branch on two other flags one way each, such as {@code dotted} without {@code
   * operatorEscaped}, is not checked, and the sample checks none either.
   */
  @Nonnull
  private static List<Map<String, Object>> oneWordContexts(
      @Nonnull String source,
      @Nonnull Map<String, String> parameters,
      @Nonnull Map<String, List<String>> lists,
      int wildcardMinimumLength) {
    Map<String, Object> sample = sample(source, Map.of(), lists);
    List<Map<String, Object>> contexts = new ArrayList<>();
    for (String word : FEWEST_FLAGS) {
      contexts.add(
          oneWordContext(
              sample,
              SearchTemplateQueryShape.of(
                  word, wildcardMinimumLength, SearchTemplateSynonyms.Groups.NONE),
              false));
    }
    for (String word : MOST_FLAGS) {
      String lengthened = word + "z".repeat(Math.max(0, wildcardMinimumLength - word.length()));
      contexts.add(
          oneWordContext(
              sample,
              SearchTemplateQueryShape.of(
                  lengthened, wildcardMinimumLength, SearchTemplateSynonyms.Groups.NONE),
              true));
    }
    // A search puts the template's parameters over the values it computes from the query's shape.
    contexts.forEach(context -> putParameters(context, parameters));
    return contexts;
  }

  @VisibleForTesting
  @Nonnull
  static Map<String, Object> oneWordContext(
      @Nonnull Map<String, Object> sample,
      @Nonnull SearchTemplateQueryShape shape,
      boolean synonyms) {
    Map<String, Object> context = new LinkedHashMap<>(sample);
    shape.putContext(context, SearchTemplateNormalizationPolicy.MAX_SYNONYM_CAP, null);
    // A blank query fills every query-text variable with nothing, so a section that tests the
    // text renders as that search renders it, and no context pairs blank-query flags with text.
    if (shape.raw.isEmpty()) {
      QUERY_TEXT_KEYS.forEach(key -> context.put(key, ""));
    }
    for (String key : SYNONYM_KEYS) {
      if (synonyms) {
        context.put(key, sample.get(key));
      } else {
        context.remove(key);
      }
    }
    context.put(SearchTemplateContextVariables.FLAGS, shape.flags());
    return context;
  }

  /**
   * The checks on the sections as one context renders them, run for the sample and for each
   * one-word context, since a search renders every section from one context. A knn the render keeps
   * cannot be combined with a sort that renders clauses, unless the template inherits a
   * keywordRerank knn, which keeps keyword order on a sorted search so an existing sorted child
   * stays writable. The clauses minimum is judged only on the merged template, which every write
   * checks before commit, since one aspect can take its should clauses from the body, parameters or
   * fragments it inherits. {@code engineStageLeaves} are the clauses the merged engine stage adds
   * to the query for this context. {@code shape} names the context in a message, empty for the
   * sample. A raw rescore beside a sort that renders clauses is rejected. Across a chain the one
   * nearer the served template drops the other unless the sort is only {@code _score} descending,
   * so on a merged template a raw rescore beside any other sort comes from one template.
   */
  private static void checkRendered(
      @Nonnull Sections rendered,
      boolean knnInherited,
      boolean merged,
      @Nonnull SearchTemplateProperties properties,
      int maxLeafClauses,
      int engineStageLeaves,
      @Nonnull String shape) {
    rejectForbidden(rendered.query(), "query");
    rejectForbidden(rendered.clauses(), "clauses");
    rejectForbidden(rendered.functionScore(), "functionScore");
    rejectForbidden(rendered.rescore(), "rescore");
    rejectForbidden(rendered.knn(), "knn");
    rejectForbidden(rendered.aggregations(), "aggregations");
    rejectForbidden(rendered.sort(), "sort");
    if (SearchTemplateJson.isTopLevelFunctionScore(rendered.query())) {
      throw new SearchTemplateException(
          "Search template query cannot be a top-level function_score" + shape);
    }
    if (rendered.rescore() != null
        && SearchTemplateJson.boostModeReplace(rendered.functionScore())) {
      throw new SearchTemplateException(
          "Search template rescore cannot be combined with functionScore.boost_mode replace"
              + shape);
    }
    // A sort of only _score descending keeps relevance order, so the rescore runs beside it, as the
    // loader and the request path treat it.
    if (rendered.rescore() != null
        && SearchTemplateJson.sortClauseCount(rendered.sort()) > 0
        && !SearchTemplatePolicyChecks.scoreOnlySort(rendered.sort())) {
      throw new SearchTemplateException(
          "Search template rescore cannot be combined with a sort other than _score descending"
              + shape);
    }
    if (rendered.knn() != null
        && !knnInherited
        && SearchTemplateJson.sortClauseCount(rendered.sort()) > 0) {
      throw new SearchTemplateException(
          "Search template knn cannot be combined with a sort that renders clauses at write time"
              + shape
              + ". A sort that renders empty here is accepted: a query it orders keeps that order"
              + " and is not reranked");
    }
    if (rendered.query() != null) {
      SearchTemplateJson.parseQuery(rendered.query());
    }
    if (rendered.aggregations() != null) {
      SearchTemplateJson.parseAggregations(rendered.aggregations());
    }
    if (rendered.sort() != null) {
      SearchTemplateJson.parseSort(rendered.sort());
    }
    if (rendered.clauses() != null) {
      rejectUnknownClausesKeys(rendered.clauses());
    }
    QueryBuilder composed = composedQuery(rendered.query(), rendered.clauses());
    if (rendered.clauses() != null && merged) {
      rejectUnmatchableMinimum(composed, rendered.clauses());
      rejectPropertyWrapperMinimum(properties, rendered.query(), rendered.clauses());
    }
    int leaves = composedLeaves(composed, rendered.functionScore());
    leaves += SearchTemplateJson.rescoreLeaves(rendered.rescore());
    leaves += engineStageLeaves;
    if (leaves > maxLeafClauses) {
      throw new SearchTemplateException(
          "Search template has "
              + leaves
              + " leaf clauses"
              + shape
              + " and the limit is "
              + maxLeafClauses);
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
      Map<String, Object> searched =
          spliced(sample(source, merged.getParameters(), merged.getLists()), fragments);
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
    SearchTemplateWordLists.rejectRawWords("query", query);
    SearchTemplateWordLists.rejectRawWords("clauses", clauses);
    SearchTemplateWordLists.rejectRawWords("functionScore", functionScore);
    SearchTemplateWordLists.rejectRawWords("rescore", rescore);
    SearchTemplateWordLists.rejectRawWords("knn", knn);
    SearchTemplateWordLists.rejectRawWords("aggregations", aggregations);
    SearchTemplateWordLists.rejectRawWords("sort", sort);
    fragments.forEach(
        (name, value) -> SearchTemplateWordLists.rejectRawWords("queryFragments", value));
  }

  /**
   * The write-time values a template renders with. Both write paths read it, so a section a search
   * renders is checked the same way in each. A list in {@code lists} renders its words; any other
   * list the source reads renders the sample words.
   */
  @Nonnull
  private static Map<String, Object> sample(
      @Nonnull final String source,
      @Nonnull final Map<String, String> parameters,
      @Nonnull final Map<String, List<String>> lists) {
    Map<String, Object> mustache =
        new LinkedHashMap<>(SearchTemplateMustache.validationContext(source));
    // Sample values so a stored native mixed query renders to valid JSON at write time.
    mustache.put(SearchTemplateHoles.EMBEDDING_CLAUSES_JSON, "{ \"match_all\": {} }");
    mustache.put("embeddingField", "embeddings.vector");
    putParameters(mustache, parameters);
    if (!lists.isEmpty()) {
      SearchTemplateMustache.putLists(mustache, lists);
    }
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

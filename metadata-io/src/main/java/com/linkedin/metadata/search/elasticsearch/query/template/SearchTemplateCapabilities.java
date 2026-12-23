package com.linkedin.metadata.search.elasticsearch.query.template;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.SignalRescoreCompiler;
import com.linkedin.search.template.SearchTemplateComponentMode;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateRetrieval;
import com.linkedin.search.template.SearchTemplateRetrievalBridge;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;

/**
 * Sections this process can run. Keyword retrieval and engine rescore are supported. A stored
 * section outside that set fails the search after parent merge. {@link #API_VERSION} is the
 * template and Mustache-context contract. {@link #SUPPORTED} is the capability names a template may
 * declare.
 */
public final class SearchTemplateCapabilities {
  /** Template and Mustache-context contract stored when a write omits it. */
  public static final int API_VERSION = 1;

  /**
   * Contract that adds the semantic fields: retrieval {@code combine}, {@code querySource}, {@code
   * anchor}, {@code profileScore}, {@code minSimilarity}, and {@code vectorBody}, plus {@code
   * profiles}, {@code scope}, and route {@code match}. A template that sets one must resolve to
   * this version, so a release that does not read those fields rejects the template instead of
   * running it without them.
   */
  public static final int SEMANTIC_API_VERSION = 2;

  /** Contracts this process implements. */
  public static final Set<Integer> API_VERSIONS = Set.of(API_VERSION, SEMANTIC_API_VERSION);

  /**
   * Required by a template that sets any engine-stage ({@code ranking.rescore}) value, so a build
   * that does not run the engine stage rejects the template instead of serving it without one. It
   * differs from the {@link SignalRescoreCompiler#REJECTION_CODE} rejection code, since both are
   * read by {@code rejectionDetail}.
   */
  public static final String RANKING_RESCORE = "rankingRescore";

  /**
   * Capability names a template may declare. A name outside this set is rejected at write and at
   * load. Declaring a name does not turn on a section the template did not store.
   */
  public static final Set<String> SUPPORTED =
      Set.copyOf(
          List.of(
              "keyword",
              "rescore",
              "functionScore",
              "routes",
              "ladder",
              "aggregations",
              "structuredPropertyQuery",
              "fieldValueScores",
              "fieldFactors",
              "termWeights",
              "entityTypeBoosts",
              "normalization",
              "fieldOverrides",
              "highlights",
              "sort",
              "boosts",
              "queryFragments",
              "component",
              "rankingSignals",
              "rankingFormula",
              RANKING_RESCORE));

  /** Stored ranking preset. The wire value is what a template writes. */
  public enum Preset {
    NONE("none"),
    USAGE("usage"),
    USAGE_AND_MATCH_TIER("usageAndMatchTier");

    private final String wire;

    Preset(String wire) {
      this.wire = wire;
    }

    @Nonnull
    public String wire() {
      return wire;
    }

    public boolean is(@Nullable String value) {
      return wire.equals(value);
    }
  }

  /** How a ranking window is chosen. The wire value is what a template writes. */
  public enum WindowSizer {
    FIXED("fixed"),
    TOKEN_CURVE("tokenCurve");

    private final String wire;

    WindowSizer(String wire) {
      this.wire = wire;
    }

    @Nonnull
    public String wire() {
      return wire;
    }

    public boolean is(@Nullable String value) {
      return wire.equals(value);
    }
  }

  public static final Set<String> PRESETS =
      Set.of(Preset.NONE.wire(), Preset.USAGE.wire(), Preset.USAGE_AND_MATCH_TIER.wire());
  public static final Set<String> SIZERS =
      Set.of(WindowSizer.FIXED.wire(), WindowSizer.TOKEN_CURVE.wire());
  public static final Set<String> FUSIONS =
      Set.of("interleave", "weightedBlend", "fillFreeSlots", "keywordPreferred");
  public static final Set<String> FACETS = Set.of("firstMember", "patchFromMembers", "candidates");
  public static final Set<String> MODES = Set.of("keyword", "vector");

  public static final String COMBINE_VECTOR = "vector";
  public static final String COMBINE_KEYWORD_RERANK = "keywordRerank";

  /** Closed {@code retrieval.combine} values. Unset is keyword. */
  public static final Set<String> COMBINES =
      Set.of(COMBINE_VECTOR, COMBINE_KEYWORD_RERANK, "vectorThenKeyword", "vectorFilter");

  /**
   * A template reaches a vector rung and a {@link #legacyKnn} rung. The search cache runs the first
   * once per page, and the second reranks the first cache batch, so bind rejects the template.
   */
  public static final String VECTOR_WITH_LEGACY_KNN = "vectorWithLegacyKnn";

  /** A failed vector rung follows the ladder's {@code next}. */
  public static final String ON_FAILURE_NEXT = "next";

  /** Closed {@code retrieval.onFailure} values. Unset is {@code fail}: the search fails. */
  public static final Set<String> ON_FAILURES = Set.of("fail", ON_FAILURE_NEXT);

  /**
   * A scope leaves out a requested type on a request that does not walk a ladder, so no other rung
   * could serve that type: scroll, filter, aggregation, and count.
   */
  public static final String SCOPE_NOT_WALKED = "scopeNotWalked";

  public static final String QUERY_SOURCE_ANCHOR_ENTITY = "anchorEntity";
  public static final Set<String> QUERY_SOURCES = Set.of("text", QUERY_SOURCE_ANCHOR_ENTITY);
  public static final String PROFILE_SCORE_WEIGHTED_SUM = "weightedSum";
  public static final Set<String> PROFILE_SCORES = Set.of("best", PROFILE_SCORE_WEIGHTED_SUM);
  public static final Set<String> ANCHOR_URN_PARAMETERS = Set.of("raw");

  // Closed retrieval total, facets, page, and authorization values: the ones the design doc
  // defines, for combine: vector. No release reads them yet. Page and authorization have no value
  // yet, so any value is rejected.
  public static final Set<String> RETRIEVAL_TOTALS = Set.of("candidates");
  public static final Set<String> RETRIEVAL_FACETS = Set.of("candidateUrns");
  public static final Set<String> RETRIEVAL_PAGES = Set.of();
  public static final Set<String> RETRIEVAL_AUTHORIZATIONS = Set.of();

  /**
   * {@code embeddingClausesJson} and {@code embeddingField} under any Mustache tag: variable,
   * unescaped, triple braces, section, inverted section, or section end.
   */
  private static final Pattern EMBEDDING_PLACEHOLDER =
      Pattern.compile("\\{\\{\\{?\\s*[&#^/]?\\s*(?:embeddingClausesJson|embeddingField)\\s*}?}}");

  private SearchTemplateCapabilities() {}

  /**
   * Stores contract version 1 when the caller omits {@code apiVersion}. An explicit value is left
   * unchanged so a later check can reject it.
   */
  public static void stampApiVersion(@Nonnull SearchTemplateProperties properties) {
    if (!properties.hasApiVersion() || properties.getApiVersion() == null) {
      properties.setApiVersion(API_VERSION);
    }
  }

  public static void requireDeclared(@Nonnull SearchTemplateProperties properties) {
    Integer apiVersion = properties.hasApiVersion() ? properties.getApiVersion() : null;
    Collection<String> capabilities =
        properties.hasCapabilities() ? properties.getCapabilities() : null;
    requireDeclared(apiVersion, capabilities);
  }

  public static void requireContract(@Nonnull MergedSearchTemplate template) {
    requireDeclared(template.getApiVersion(), template.getCapabilities());
  }

  public static void requireDeclared(
      @Nullable Integer apiVersion, @Nullable Collection<String> capabilities) {
    if (apiVersion != null && !API_VERSIONS.contains(apiVersion)) {
      throw new SearchTemplateException(
          "Search template apiVersion "
              + apiVersion
              + " is not supported. This release implements "
              + API_VERSION
              + " and "
              + SEMANTIC_API_VERSION);
    }
    if (capabilities == null) {
      return;
    }
    for (String capability : capabilities) {
      if (capability == null || capability.isBlank() || !SUPPORTED.contains(capability)) {
        throw new SearchTemplateException(
            "Search template capability is not supported: " + capability);
      }
    }
  }

  /**
   * Scroll drops {@code knn}, so a knn section does not fail a scroll. On a search, document rerank
   * is advertised only when the request includes the Document entity.
   */
  public static void requireSupported(
      @Nonnull MergedSearchTemplate template,
      boolean documentRerank,
      boolean scroll,
      @Nonnull SearchTemplateComponentRegistry registry,
      @Nonnull SearchTemplateGates gates) {
    requireContract(template);
    String code = rejectionCode(template, documentRerank, scroll, registry, gates);
    if (code != null) {
      throw unsupported(rejectionDetail(template, code));
    }
    com.linkedin.search.template.SearchTemplateComponent component = template.getComponent();
    if (!SearchTemplateComponents.empty(component)) {
      registry
          .require(component.getName(), component.getVersion(), component.getMode())
          .validate(component.getMode(), SearchTemplateComponents.config(component));
    }
  }

  /**
   * Fails a template whose resolved embedding profiles this build cannot run for the requested
   * entity types, or, on scroll, whose scope leaves out a requested type. Checked after {@link
   * #requireSupported}, when the request is known.
   */
  public static void requireResolvable(
      @Nonnull MergedSearchTemplate template,
      @Nonnull SearchTemplateGates gates,
      @Nullable Collection<String> entityTypes,
      @Nullable String system,
      boolean documentRerank,
      boolean scroll) {
    String code = resolvableRejection(template, gates, entityTypes, system, documentRerank, scroll);
    if (code != null) {
      throw unsupported(rejectionDetail(template, code));
    }
  }

  /**
   * Fails a template whose scope leaves out a requested type, for a filter, aggregation, or count,
   * which render the bound template once and do not walk a ladder. Scroll is checked at bind.
   */
  public static void requireWholeScope(
      @Nonnull MergedSearchTemplate template, @Nonnull Collection<String> entityTypes) {
    if (leavesOut(template, entityTypes)) {
      throw unsupported(rejectionDetail(template, SCOPE_NOT_WALKED));
    }
  }

  private static boolean leavesOut(
      @Nonnull MergedSearchTemplate template, @Nonnull Collection<String> entityTypes) {
    return !SearchTemplateGates.assigned(template, entityTypes).containsAll(entityTypes);
  }

  /** Bounded reason {@link #requireResolvable} fails, or null. */
  @Nullable
  static String resolvableRejection(
      @Nonnull MergedSearchTemplate template,
      @Nonnull SearchTemplateGates gates,
      @Nullable Collection<String> entityTypes,
      @Nullable String system,
      boolean documentRerank,
      boolean scroll) {
    if (scroll && entityTypes != null && leavesOut(template, entityTypes)) {
      return SCOPE_NOT_WALKED;
    }
    return gates.bindingRejection(template, entityTypes, system, documentRerank);
  }

  /**
   * Bounded reason a merged template cannot run, or null when its sections are runnable. {@code
   * rankingPreset} and {@code rankingWindow} for the window stage (the top-level ranking fields),
   * {@code rescoreSignals} for an engine stage ({@code ranking.rescore}) this build cannot compile,
   * {@code knn}, {@code vectorScroll}, {@code mergeJoin}, {@code retrievalMode}, {@code
   * retrievalBridge}, {@code retrievalCandidateCap}, or a code from {@link
   * SearchTemplateGates#rejectionCode}.
   */
  @Nullable
  public static String rejectionCode(
      @Nonnull MergedSearchTemplate template,
      boolean documentRerank,
      boolean scroll,
      @Nonnull SearchTemplateComponentRegistry registry,
      @Nonnull SearchTemplateGates gates) {
    com.linkedin.search.template.SearchTemplateComponent component = template.getComponent();
    if (!SearchTemplateComponents.empty(component)) {
      String name = component.hasName() ? component.getName() : null;
      Integer version = component.hasVersion() ? component.getVersion() : null;
      if (name == null
          || name.isBlank()
          || version == null
          || !component.hasMode()
          || component.getMode() == null
          || registry.find(name, version).isEmpty()) {
        return "component";
      }
      if (component.getMode() == SearchTemplateComponentMode.OWN_RUNG && scroll) {
        return "componentScroll";
      }
      // An own-rung component returns its own hits, which the rung's scope cannot restrict
      if (component.getMode() == SearchTemplateComponentMode.OWN_RUNG
          && template.getScope() != null) {
        return "componentScope";
      }
    }
    SearchTemplateRanking ranking = template.getRanking();
    if (ranking != null) {
      boolean signals =
          ranking.hasSignals() && ranking.getSignals() != null && !ranking.getSignals().isEmpty();
      String preset = ranking.hasPreset() ? ranking.getPreset() : null;
      if (!signals && StringUtils.isNotBlank(preset) && !Preset.NONE.is(preset)) {
        return "rankingPreset";
      }
      String sizer = ranking.hasWindowSizer() ? ranking.getWindowSizer() : null;
      if (!signals && StringUtils.isNotBlank(sizer) && !WindowSizer.FIXED.is(sizer)) {
        return "rankingWindow";
      }
      // Scroll and vector rungs never attach the engine stage, so it cannot fail them.
      if (!scroll
          && !admitsVectorHits(template)
          && SignalRescoreCompiler.unsupported(engineStage(ranking)) != null) {
        return SignalRescoreCompiler.REJECTION_CODE;
      }
    }
    // keywordRerank serves keyword order when the rerank cannot run, so it is not a capability
    // failure. Only the legacy shape, a knn with no combine that is not read as keywordRerank, runs
    // its knn through document rerank. With a combine, knn carries the blend or the deprecated
    // profile names, and the gates decide.
    if (template.getKnn() != null
        && !scroll
        && !documentRerank
        && effectiveCombine(template) == null) {
      return "knn";
    }
    // A vector rung has no keyword query for a scroll cursor to continue.
    if (scroll && admitsVectorHits(template)) {
      return "vectorScroll";
    }
    if (template.getLadder() != null
        && template.getLadder().hasJoin()
        && template.getLadder().getJoin() != null
        && "merge".equalsIgnoreCase(template.getLadder().getJoin())) {
      return "mergeJoin";
    }
    String gate = gates.rejectionCode(template, documentRerank);
    if (gate != null) {
      return gate;
    }
    SearchTemplateRetrieval retrieval = template.getRetrieval();
    if (retrieval == null) {
      return null;
    }
    // A legacy vector mode is the vector combine, which the gates decide.
    String mode = retrieval.hasMode() ? retrieval.getMode() : null;
    if (mode != null
        && !mode.isBlank()
        && !"keyword".equals(mode)
        && !COMBINE_VECTOR.equals(mode)) {
      return "retrievalMode";
    }
    SearchTemplateRetrievalBridge bridge = retrieval.hasBridge() ? retrieval.getBridge() : null;
    if (bridge != null && !SearchTemplateLoader.emptyRetrieval(retrievalWithBridge(bridge))) {
      return "retrievalBridge";
    }
    // Write rejects it too; a template stored before that check fails here.
    if (retrieval.getCandidateCap() != null && retrieval.getCandidateCap() < 1) {
      return "retrievalCandidateCap";
    }
    return null;
  }

  @Nonnull
  private static String rejectionDetail(
      @Nonnull MergedSearchTemplate template, @Nonnull String code) {
    SearchTemplateRanking ranking = template.getRanking();
    SearchTemplateRetrieval retrieval = template.getRetrieval();
    return switch (code) {
      case "component" -> "component";
      case "componentScroll" -> "component scroll";
      case "componentScope" -> "own-rung component on a scoped rung";
      case "rankingPreset" -> "ranking preset " + ranking.getPreset();
      case "rankingWindow" -> "ranking windowSizer " + ranking.getWindowSizer();
      case SignalRescoreCompiler.REJECTION_CODE -> {
        String reason = SignalRescoreCompiler.unsupported(engineStage(ranking));
        yield reason == null ? code : reason;
      }
      case "knn" -> "knn";
      case "mergeJoin" -> "merge join";
      case "retrievalMode" -> "retrieval mode " + retrieval.getMode();
      case SearchTemplateGates.KEYWORD_PROFILES -> "profiles on a keyword rung";
      case SearchTemplateGates.PROFILE_SCOPE -> "profiles that do not cover the scope";
      case SearchTemplateGates.MIN_SIMILARITY -> "minSimilarity on a profile that is not cosine";
      case "retrievalBridge" -> "retrieval bridge";
      case "vectorScroll" -> "vector retrieval on scroll";
      case SCOPE_NOT_WALKED ->
          "scope that leaves out a requested entity type on a request that does not walk";
      case "retrievalCandidateCap" -> "retrieval candidateCap below 1";
      default ->
          SearchTemplateGates.CAPABILITIES.contains(code)
              ? "capability " + code + ", which this build does not run"
              : code;
    };
  }

  @Nullable
  private static SearchTemplateRankingRescore engineStage(@Nullable SearchTemplateRanking ranking) {
    return ranking != null && ranking.hasRescore() ? ranking.getRescore() : null;
  }

  /**
   * The effective combine: {@code retrieval.combine}, else {@code vector} when {@code mode} is
   * vector, else null for keyword.
   */
  @Nullable
  public static String combine(@Nullable SearchTemplateRetrieval retrieval) {
    if (retrieval == null) {
      return null;
    }
    if (retrieval.hasCombine() && StringUtils.isNotBlank(retrieval.getCombine())) {
      return retrieval.getCombine();
    }
    if (retrieval.hasMode() && COMBINE_VECTOR.equals(retrieval.getMode())) {
      return COMBINE_VECTOR;
    }
    return null;
  }

  /**
   * The combine a merged template runs: {@link #combine(SearchTemplateRetrieval)}, else
   * keywordRerank for a knn section that names both {@code model} and {@code field}, the earlier
   * keywordRerank shape. Those names stay opaque, so the rerank resolves the entity default. A knn
   * with only a field stays the legacy document rerank.
   */
  @Nullable
  public static String effectiveCombine(@Nonnull MergedSearchTemplate template) {
    String combine = combine(template.getRetrieval());
    if (combine != null) {
      return combine;
    }
    JsonNode knn = SearchTemplateGates.readKnn(template.getKnn());
    return knn != null && namesText(knn, "model") && namesText(knn, "field")
        ? COMBINE_KEYWORD_RERANK
        : null;
  }

  private static boolean namesText(@Nonnull JsonNode node, @Nonnull String key) {
    return node.path(key).isTextual() && StringUtils.isNotBlank(node.path(key).asText());
  }

  /**
   * True when a body cites the native embedding placeholders, which only the later native mixed
   * query renders.
   */
  public static boolean citesEmbeddingPlaceholders(@Nullable String body) {
    return body != null && EMBEDDING_PLACEHOLDER.matcher(body).find();
  }

  // Every body section is scanned: a citation outside the native query sections never renders,
  // so it must fail closed rather than serve an empty value. The write check in
  // SearchTemplatePolicyChecks scans the same sections.
  static boolean citesEmbeddingPlaceholders(@Nonnull MergedSearchTemplate template) {
    if (citesEmbeddingPlaceholders(template.getQuery())
        || citesEmbeddingPlaceholders(template.getClauses())
        || citesEmbeddingPlaceholders(template.getFunctionScore())
        || citesEmbeddingPlaceholders(template.getRescore())
        || citesEmbeddingPlaceholders(template.getKnn())
        || citesEmbeddingPlaceholders(template.getAggregations())
        || citesEmbeddingPlaceholders(template.getSort())) {
      return true;
    }
    for (String fragment : template.getQueryFragments().values()) {
      if (citesEmbeddingPlaceholders(fragment)) {
        return true;
      }
    }
    return false;
  }

  /** Rejects a merged template that sets a semantic field but resolves to an earlier contract. */
  public static void requireSemanticApiVersion(@Nonnull MergedSearchTemplate template) {
    if (template.getApiVersion() < SEMANTIC_API_VERSION && usesSemanticFields(template)) {
      throw new SearchTemplateException(
          "Search template semantic fields require apiVersion " + SEMANTIC_API_VERSION);
    }
  }

  private static boolean usesSemanticFields(@Nonnull MergedSearchTemplate template) {
    SearchTemplateRetrieval retrieval = template.getRetrieval();
    if (retrieval != null
        && ((retrieval.hasCombine() && StringUtils.isNotBlank(retrieval.getCombine()))
            || (retrieval.hasQuerySource() && StringUtils.isNotBlank(retrieval.getQuerySource()))
            || retrieval.hasAnchor()
            || (retrieval.hasProfileScore() && StringUtils.isNotBlank(retrieval.getProfileScore()))
            || retrieval.hasMinSimilarity()
            || (retrieval.hasVectorBody() && StringUtils.isNotBlank(retrieval.getVectorBody())))) {
      return true;
    }
    if (template.getProfiles() != null
        || template.isProfilesSet()
        || template.getScope() != null
        || citesEmbeddingPlaceholders(template)) {
      return true;
    }
    for (SearchTemplateRoutes.Compiled route : template.getRoutes()) {
      if (route.match() != null) {
        return true;
      }
    }
    return false;
  }

  public static boolean keywordRerank(@Nonnull MergedSearchTemplate template) {
    return COMBINE_KEYWORD_RERANK.equals(effectiveCombine(template));
  }

  /**
   * Whether the rung's scope assigns it Document from the requested types. A rung searches only its
   * assigned types, so a request that can run document rerank reranks a rung only when this holds.
   * Unset scope assigns the whole request.
   */
  public static boolean assignsDocument(
      @Nonnull MergedSearchTemplate template, @Nonnull Collection<String> entityTypes) {
    return SearchTemplateHybrid.includesDocument(
        SearchTemplateGates.assigned(template, entityTypes));
  }

  /** A knn section that no combine reads, such as a field-only knn: the legacy document rerank. */
  public static boolean legacyKnn(@Nonnull MergedSearchTemplate template) {
    return template.getKnn() != null && effectiveCombine(template) == null;
  }

  /** The rung retrieves by corpus kNN: {@code combine: vector}, or the legacy vector mode. */
  public static boolean vectorRetrieval(@Nonnull MergedSearchTemplate template) {
    return COMBINE_VECTOR.equals(effectiveCombine(template));
  }

  /** Any combine other than keywordRerank lets the vector leg admit hits. */
  public static boolean admitsVectorHits(@Nonnull MergedSearchTemplate template) {
    String combine = effectiveCombine(template);
    return combine != null && !COMBINE_KEYWORD_RERANK.equals(combine);
  }

  /**
   * Bridge presence is the capability. Other retrieval fields may be unset, so emptiness is checked
   * on a retrieval that contains only the bridge.
   */
  @Nonnull
  private static SearchTemplateRetrieval retrievalWithBridge(
      @Nonnull SearchTemplateRetrievalBridge bridge) {
    SearchTemplateRetrieval retrieval = new SearchTemplateRetrieval();
    retrieval.setBridge(bridge);
    return retrieval;
  }

  @Nonnull
  private static SearchTemplateException unsupported(@Nonnull String section) {
    return new SearchTemplateException("Search template section is not supported: " + section);
  }
}

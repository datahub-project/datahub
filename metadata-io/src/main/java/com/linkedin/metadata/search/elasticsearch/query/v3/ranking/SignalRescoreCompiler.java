package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.search.elasticsearch.query.template.MergedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCapabilities;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateContextVariables;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateJson;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.RankingValueAggregation;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.common.lucene.search.function.CombineFunction;
import org.opensearch.common.lucene.search.function.FunctionScoreQuery;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.functionscore.FunctionScoreQueryBuilder.FilterFunctionBuilder;
import org.opensearch.index.query.functionscore.ScoreFunctionBuilders;
import org.opensearch.search.rescore.QueryRescoreMode;
import org.opensearch.search.rescore.QueryRescorerBuilder;

/**
 * Compiles a template's engine-stage ranking ({@code ranking.rescore}) into one native rescore: a
 * {@link QueryRescorerBuilder} whose rescore query is built from {@code function_score} queries
 * with filter and weight functions. No scripts. Every input comes from the merged template and the
 * render context of the search, so a template write changes the ranking at query time. The defaults
 * below apply when the template leaves a field unset; the design is in {@code
 * docs/developers/search-v3-design.md}.
 *
 * <p>The engine stage runs inside the search engine on the top window of each shard, before the
 * hits are fetched. The window stage, the top-level ranking fields, is for a {@code postProcess}
 * component that implements it. This class compiles only the engine stage; it reads the window
 * stage's {@code window} so the engine window covers it.
 *
 * <p>Each signal contributes {@code pow(normalized, boost)}, and a {@code function_score}
 * multiplies the contributions ({@code score_mode: multiply}), so a document no function matches
 * scores 1.0, the neutral contribution. A flag signal (a boolean, keyword or name condition) writes
 * its condition once: its false weight on every document it applies to, and the ratio of its true
 * weight to its false weight on those that also meet the condition, so the two multiply to the true
 * weight. When the true weight is 1.0, the false weight goes on the documents that do not meet the
 * condition instead; when the ratio is outside the weight bounds, the true weight goes on the
 * condition and the false weight on its negation. Every function is restricted to the entity types
 * the signal applies to, and a weight of exactly 1.0 is left out.
 *
 * <p>Every weight a signal compiles to, and every coefficient of a formula with more than one
 * monomial, is a float from {@link #MIN_WEIGHT} to {@link #MAX_WEIGHT}. A normalization of 0 reads
 * as {@link #MIN_WEIGHT}; any other weight outside the bounds, or not finite as a float, is
 * rejected. With {@code L} and {@code Pmax} the smallest and the largest product the signals can
 * give, the engine stage is also rejected when {@code L < 1e-30}, {@code Pmax > 1e30}, or {@code
 * Pmax / L} is not finite as a float. The rescorer combines the first-stage score {@code q} and the
 * product {@code P}:
 *
 * <ul>
 *   <li>No {@code SCORE} signal: {@code tailWeight * q + 1 + P / Pmax} in the window, {@code
 *       tailWeight * q} outside it ({@code score_mode: total}, {@code query_weight} {@code
 *       tailWeight}, {@code rescore_query_weight} 1). The rescore query is a {@code bool} that sums
 *       a {@code constant_score} of 1 and the product, which one more unfiltered weight in each
 *       {@code function_score} scales by {@code 1 / Pmax}; a {@code function_score} multiplies in
 *       double. A window hit scores from 1 to {@code 2 + tailWeight * q} (more when a {@code NONE}
 *       value is above 1), and a tail hit stays below every window hit while {@code q < 1 /
 *       tailWeight}. The query score counts inside the window too: a gap {@code tailWeight * dq}
 *       larger than a product gap {@code dP / Pmax} outweighs it, and a rare large weight, which
 *       raises {@code Pmax}, makes that easier. The float sum resolves products down to about
 *       {@code Pmax * 6e-8}; below that they read as equal, and {@code tailWeight * q} orders hits
 *       with equal products by query score.
 *   <li>A {@code SCORE} signal: {@code q * P / L} in the window, {@code q} outside it ({@code
 *       score_mode: multiply}, {@code rescore_query_weight} {@code 1 / L}). Its normalization and
 *       boost are not applied.
 * </ul>
 *
 * <p>A continuous signal (a number, a structured property, or an age) compiles to a range with an
 * exact contribution at each end and a decay function between them; {@link RankingCurves} fits them
 * and {@link RankingCurveClauses} writes the clauses. The engine stage approximates the curves
 * where a native function cannot follow them:
 *
 * <ul>
 *   <li>{@code LINEAR} and {@code LINEAR_DECAY} are exact for a boost of 1; with another boost the
 *       ends are exact and the middle is a line between them.
 *   <li>{@code SIGMOID} and {@code LOG_SIGMOID} are a {@code gauss} decay with exact ends. {@code
 *       LOG_SIGMOID} is also exact at its log-space midpoint when an offset can make it so.
 *   <li>{@code NONE} is the value itself through {@code field_value_factor}, with the boost snapped
 *       to 0.5, 1 or 2. A value below 1, and a missing value, read as 1, so the signal never lowers
 *       a score. It has no largest value, so {@code Pmax} counts it as 1, and a value above 1 can
 *       lift a window hit above 2. An age has no native {@code NONE} form and is not supported.
 *   <li>{@code valueAggregation} {@code SUM} reads as {@code MAX}, and {@code AVERAGE} splits the
 *       range as {@code MAX} does. On a multi-valued field the decay is exact for {@code MAX} on an
 *       increasing curve and {@code MIN} on a decreasing one. For {@code MAX} on a decreasing
 *       curve, and for {@code AVERAGE}, a document with a value below the range reads the low end's
 *       contribution; for {@code MIN} on an increasing curve, a document with a value above the
 *       range reads the high end's. No document reads below the curve's smallest contribution.
 *       {@code AVERAGE} inside the range is the decay at the average distance from the origin.
 *   <li>A missing number reads as 0. A missing structured property or age is neutral. A structured
 *       property that does not resolve to a numeric definition is neutral too, since selection
 *       cannot see the definition.
 *   <li>An age is measured from the engine's {@code now} through date math, so the compiled rescore
 *       is the same for every search of a template.
 * </ul>
 *
 * <p>A {@code formula} is a polynomial in the signal contributions ({@link RankingPolynomial}).
 * Each monomial {@code c · Π s^k} compiles to its own {@code function_score}: a signal raised to
 * {@code k} is compiled with its boost multiplied by {@code k}, which raises every weight, decay
 * weight and decay ratio to {@code k}, and {@code c} is one more unfiltered weight ({@code c /
 * Pmax} without a {@code SCORE} signal). The monomials are summed by a {@code bool} {@code should};
 * a single monomial's coefficient cancels against {@code L} and {@code Pmax}, so it is left out. A
 * signal no monomial names contributes nothing. {@code L} and {@code Pmax} are the sums over
 * monomials of {@code c} times the product of each signal's smallest, or largest, contribution
 * raised to its exponent. A {@code SCORE} signal in a formula must appear in every monomial with
 * the same exponent: it is factored out, its exponent ignored, and it selects the multiply row. A
 * {@code NONE} signal's exponent is the boost's snapped exponent times {@code k}, and must again be
 * 0.5, 1 or 2, the exponents {@code field_value_factor} has. {@link #checkFormula} rejects any
 * other shape, at write time and in selection.
 */
@Slf4j
public final class SignalRescoreCompiler {
  /** Selection rejection code for an engine stage this build cannot run. */
  public static final String REJECTION_CODE = "rescoreSignals";

  /** Engine window per shard when {@code ranking.rescore.window} is unset. */
  public static final int DEFAULT_WINDOW = 100;

  /** {@code ranking.rescore.tailWeight} when unset. */
  public static final double DEFAULT_TAIL_WEIGHT = 1e-5;

  /** Largest {@code ranking.rescore.tailWeight} a template may store. */
  public static final double MAX_TAIL_WEIGHT = 1e-3;

  /**
   * Smallest {@code ranking.rescore.tailWeight} a template may store. Below it {@code tailWeight *
   * q} no longer orders hits at float precision, and a weight below about {@code 1.4e-45} reads as
   * 0, which scores every hit past the window 0.
   */
  public static final double MIN_TAIL_WEIGHT = 1e-12;

  /**
   * Largest {@code Pmax / L} with a {@code SCORE} signal. The rescorer multiplies {@code q * P / L}
   * in float, so a wider range would overflow to infinity for ordinary query scores.
   */
  static final double MAX_SCORE_RANGE = 1e30;

  /**
   * {@code NON_PRODUCTION_NAME} words when a signal sets no {@code keywordMatch} {@code values}.
   */
  public static final List<String> DEFAULT_NON_PRODUCTION_TERMS =
      List.of(
          "test",
          "testing",
          "staging",
          "stage",
          "tmp",
          "temp",
          "scratch",
          "sandbox",
          "nonprod",
          "non_prod",
          "dev",
          "deprecated");

  /**
   * Smallest weight a function carries. A normalization can give 0 (for example {@code NONE} on a
   * false flag), which reads as this weight, so every weight, and so {@code L}, is positive.
   */
  public static final double MIN_WEIGHT = 1e-6;

  /** Largest weight a signal, or a coefficient of a formula with several monomials, compiles to. */
  public static final double MAX_WEIGHT = 1e6;

  /** Smallest {@code L}. Keeps {@code 1 / L} finite as the rescorer's float weight. */
  static final double MIN_LOWER_BOUND = 1e-30;

  /**
   * Largest {@code Pmax}. Keeps {@code c / Pmax} a normal float for every coefficient {@code c}.
   */
  static final double MAX_UPPER_BOUND = 1e30;

  /** Kinds compiled to continuous curves. */
  private static final Set<RankingSignalKind> CONTINUOUS_KINDS =
      Set.of(
          RankingSignalKind.FIELD_NUMBER,
          RankingSignalKind.FIELD_AGE_DAYS,
          RankingSignalKind.STRUCTURED_PROPERTY);

  /** Kinds compiled to a true and a false weight. */
  private static final Set<RankingSignalKind> FLAG_KINDS =
      Set.of(
          RankingSignalKind.FIELD_BOOLEAN,
          RankingSignalKind.FIELD_KEYWORD,
          RankingSignalKind.NAME_MATCH,
          RankingSignalKind.QUALIFIED_NAME_MATCH,
          RankingSignalKind.ALL_TERMS_MATCH,
          RankingSignalKind.NON_PRODUCTION_NAME,
          RankingSignalKind.BACKUP_NAME);

  /** Deployment ceiling on any ranking window ({@code maxRankingWindow}), a guardrail. */
  private final int maxRankingWindow;

  public SignalRescoreCompiler(int maxRankingWindow) {
    this.maxRankingWindow = maxRankingWindow;
  }

  /**
   * Why this build cannot run the merged engine stage, or null when it can. Selection fails with
   * {@link #REJECTION_CODE} when this is not null, rather than running without the signal.
   * Unsupported: what {@link #checkFormula} rejects (a formula shape, a weight or coefficient
   * outside the weight bounds, or products the rescorer cannot carry), {@code TAG_WEIGHTS}
   * normalized other than {@code NONE}, an age normalized {@code NONE}, {@code SYSTEM_TAG}, and a
   * kind or normalization this build does not know.
   */
  @Nullable
  public static String unsupported(@Nullable SearchTemplateRankingRescore rescore) {
    if (rescore == null) {
      return null;
    }
    if (rescore.hasTailWeight()
        && rescore.getTailWeight() != null
        && !(rescore.getTailWeight() >= MIN_TAIL_WEIGHT
            && rescore.getTailWeight() <= MAX_TAIL_WEIGHT)) {
      return "ranking.rescore tailWeight is outside " + MIN_TAIL_WEIGHT + " to " + MAX_TAIL_WEIGHT;
    }
    List<RankingSignal> all = new ArrayList<>();
    for (List<RankingSignal> signals : signalLists(rescore)) {
      for (RankingSignal signal : signals) {
        String reason = unsupported(signal);
        if (reason != null) {
          return "ranking.rescore signal " + signal.getName() + ": " + reason;
        }
        all.add(signal);
      }
    }
    try {
      checkFormula(rescore.hasFormula() ? rescore.getFormula() : null, all);
    } catch (SearchTemplateException e) {
      return "ranking.rescore formula: " + e.getMessage();
    }
    return null;
  }

  /**
   * Rejects an engine stage this compiler cannot run over {@code signals}, the resolved
   * engine-stage list, with {@code formula} (blank is the product of every signal): one {@link
   * RankingPolynomial#expand} rejects, a {@code SCORE} signal that is not in every monomial with
   * the same exponent, a {@code NONE} number raised to an exponent {@code field_value_factor} does
   * not have, a weight or coefficient outside the weight bounds, or {@code L} and {@code Pmax}
   * outside the bounds the rescorer carries. The bounds checked are the widest any search can
   * compile: every condition may hold or not, and every signal may be neutral.
   *
   * @throws SearchTemplateException naming the reason
   */
  public static void checkFormula(@Nullable String formula, @Nonnull List<RankingSignal> signals) {
    Terms terms = terms(signals, formula);
    boolean single = terms.monomials().size() == 1;
    double lowerBound = 0;
    double upperBound = 0;
    for (RankingPolynomial.Monomial monomial : terms.monomials()) {
      double coefficient = coefficient(monomial, single);
      Range range = new Range(coefficient, coefficient);
      for (RankingSignal signal : signals) {
        double exponent = exponent(monomial, signal);
        if (signal.getKind() != RankingSignalKind.SCORE && exponent != 0) {
          range = range.times(widest(signal, exponent));
        }
      }
      lowerBound += range.smallest();
      upperBound += range.largest();
    }
    checkProducts(lowerBound, upperBound, terms.score());
  }

  /**
   * Rejects a signal whose weights, at its own boost, are outside the weight bounds. For the
   * engine-stage write check; {@link #checkFormula} checks them at each monomial's exponent.
   *
   * @throws SearchTemplateException naming the weight
   */
  static void checkWeights(@Nonnull RankingSignal signal) {
    if (signal.getKind() != RankingSignalKind.SCORE) {
      widest(signal, 1.0);
    }
  }

  @Nullable
  private static String unsupported(@Nonnull RankingSignal signal) {
    RankingSignalKind kind = signal.getKind();
    if (kind == RankingSignalKind.SCORE) {
      return null;
    }
    if (kind == null
        || (!CONTINUOUS_KINDS.contains(kind)
            && !FLAG_KINDS.contains(kind)
            && kind != RankingSignalKind.TAG_WEIGHTS)) {
      return "kind " + kind;
    }
    RankingNormalizationType type = normalizationType(signal);
    if (type == RankingNormalizationType.$UNKNOWN
        || (kind == RankingSignalKind.TAG_WEIGHTS && type != RankingNormalizationType.NONE)) {
      return "normalization " + type;
    }
    // field_value_factor reads the stored date, not an age.
    if (kind == RankingSignalKind.FIELD_AGE_DAYS && type == RankingNormalizationType.NONE) {
      return "normalization " + type + " on an age";
    }
    return null;
  }

  /**
   * The engine-stage rescorer for one search, or null when there is nothing to run: the merged
   * template has no engine-stage signals, it is a vector rung (which orders by vector score), or no
   * signal yields a function for this query.
   *
   * @param template the merged template being served
   * @param renderContext the Mustache context the template body renders with; query-dependent
   *     signals read the query text ({@code unquoted}) and {@code exactSynonyms} from it
   * @param fields the name fields the search queries, for the name-based signals
   * @param mappings how the searched indices map the fields the continuous signals read; a signal
   *     whose field is not mapped on every searched index is neutral
   * @throws SearchTemplateException when {@link #unsupported} reports the engine stage, which
   *     selection rejects before a search compiles it
   */
  @Nullable
  public Compiled compile(
      @Nonnull MergedSearchTemplate template,
      @Nonnull Map<String, Object> renderContext,
      @Nonnull RankingFields fields,
      @Nonnull RankingFieldMappings mappings) {
    SearchTemplateRanking ranking = template.getRanking();
    SearchTemplateRankingRescore rescore =
        ranking != null && ranking.hasRescore() ? ranking.getRescore() : null;
    if (rescore == null
        || !rescore.hasSignals()
        || rescore.getSignals() == null
        || rescore.getSignals().isEmpty()
        || SearchTemplateCapabilities.admitsVectorHits(template)) {
      return null;
    }
    String reason = unsupported(rescore);
    if (reason != null) {
      throw new SearchTemplateException(
          "Search template engine-stage ranking is not supported: " + reason);
    }
    String query = text(renderContext.get(SearchTemplateContextVariables.UNQUOTED));
    List<String> synonyms =
        RankingSignalClauses.synonymTexts(
            renderContext.get(SearchTemplateContextVariables.EXACT_SYNONYMS),
            SearchTemplateContextVariables.SYNONYM);

    List<RankingSignal> signals = rescore.getSignals();
    Terms terms = terms(signals, rescore.hasFormula() ? rescore.getFormula() : null);
    List<RankingPolynomial.Monomial> monomials = terms.monomials();
    boolean single = monomials.size() == 1;
    List<List<FilterFunctionBuilder>> functionLists = new ArrayList<>(monomials.size());
    List<Double> coefficients = new ArrayList<>(monomials.size());
    double lowerBound = 0;
    double upperBound = 0;
    boolean anyFunction = false;
    for (RankingPolynomial.Monomial monomial : monomials) {
      List<FilterFunctionBuilder> functions = new ArrayList<>();
      double coefficient = coefficient(monomial, single);
      Range range = new Range(coefficient, coefficient);
      for (RankingSignal signal : signals) {
        double exponent = exponent(monomial, signal);
        if (signal.getKind() == RankingSignalKind.SCORE || exponent == 0) {
          continue;
        }
        range =
            range.times(
                compileSignal(signal, exponent, query, synonyms, fields, mappings, functions));
      }
      anyFunction |= !functions.isEmpty();
      lowerBound += range.smallest();
      upperBound += range.largest();
      functionLists.add(functions);
      coefficients.add(coefficient);
    }
    if (!anyFunction) {
      return null;
    }
    checkProducts(lowerBound, upperBound, terms.score());

    List<QueryBuilder> queries = new ArrayList<>(monomials.size() + 1);
    if (!terms.score()) {
      queries.add(QueryBuilders.constantScoreQuery(QueryBuilders.matchAllQuery()).boost(1.0f));
    }
    for (int i = 0; i < functionLists.size(); i++) {
      List<FilterFunctionBuilder> functions = functionLists.get(i);
      float scale =
          (float) (terms.score() ? coefficients.get(i) : coefficients.get(i) / upperBound);
      if (scale != 1.0f || functions.isEmpty()) {
        functions.add(new FilterFunctionBuilder(ScoreFunctionBuilders.weightFactorFunction(scale)));
      }
      queries.add(
          QueryBuilders.functionScoreQuery(
                  QueryBuilders.matchAllQuery(), functions.toArray(new FilterFunctionBuilder[0]))
              .scoreMode(FunctionScoreQuery.ScoreMode.MULTIPLY)
              .boostMode(CombineFunction.REPLACE));
    }
    QueryBuilder rescoreQuery = queries.get(0);
    if (queries.size() > 1) {
      // A bool scores the sum of its matching should clauses, and every clause matches all.
      BoolQueryBuilder sum = QueryBuilders.boolQuery();
      queries.forEach(sum::should);
      rescoreQuery = sum;
    }
    QueryRescorerBuilder rescorer =
        new QueryRescorerBuilder(rescoreQuery)
            .windowSize(
                RankingWindow.engineWindow(
                    ranking, rescore, query, DEFAULT_WINDOW, maxRankingWindow));
    if (terms.score()) {
      rescorer
          .setScoreMode(QueryRescoreMode.Multiply)
          .setQueryWeight(1.0f)
          .setRescoreQueryWeight((float) (1.0 / lowerBound));
    } else {
      rescorer
          .setScoreMode(QueryRescoreMode.Total)
          .setQueryWeight((float) tailWeight(rescore))
          .setRescoreQueryWeight(1.0f);
    }
    return new Compiled(rescorer, SearchTemplateJson.countLeaves(rescoreQuery.toString()));
  }

  /**
   * The monomials the engine stage runs, with every {@code SCORE} signal factored out, and whether
   * one was: an unset formula is the product of every signal, and any {@code SCORE} signal selects
   * the multiply row.
   */
  @Nonnull
  private static Terms terms(@Nonnull List<RankingSignal> signals, @Nullable String formula) {
    if (formula == null || formula.isBlank()) {
      List<String> names = new ArrayList<>();
      boolean score = false;
      for (RankingSignal signal : signals) {
        if (signal.getKind() == RankingSignalKind.SCORE) {
          score = true;
        } else if (signal.getName() != null) {
          names.add(signal.getName());
        }
      }
      return new Terms(RankingPolynomial.product(names).monomials(), score);
    }
    Map<String, RankingSignal> byName = new LinkedHashMap<>();
    for (RankingSignal signal : signals) {
      if (signal.getName() != null) {
        byName.putIfAbsent(signal.getName(), signal);
      }
    }
    List<RankingPolynomial.Monomial> monomials =
        RankingPolynomial.expand(formula, byName.keySet()).monomials();
    Set<String> factored = new HashSet<>();
    for (RankingSignal signal : byName.values()) {
      if (signal.getKind() != RankingSignalKind.SCORE) {
        continue;
      }
      double exponent = monomials.get(0).exponent(signal.getName());
      for (RankingPolynomial.Monomial monomial : monomials) {
        if (monomial.exponent(signal.getName()) != exponent) {
          throw new SearchTemplateException(
              "Search template engine-stage formula must raise SCORE signal "
                  + signal.getName()
                  + " to the same exponent in every term");
        }
      }
      if (exponent > 0) {
        factored.add(signal.getName());
      }
    }
    List<RankingPolynomial.Monomial> result = new ArrayList<>(monomials.size());
    for (RankingPolynomial.Monomial monomial : monomials) {
      Map<String, Double> exponents = new LinkedHashMap<>(monomial.exponents());
      exponents.keySet().removeAll(factored);
      for (Map.Entry<String, Double> entry : exponents.entrySet()) {
        RankingSignal signal = byName.get(entry.getKey());
        if (CONTINUOUS_KINDS.contains(signal.getKind())
            && normalizationType(signal) == RankingNormalizationType.NONE) {
          double exponent = RankingCurves.noneExponent(boost(signal)) * entry.getValue();
          if (exponent != 0.5 && exponent != 1.0 && exponent != 2.0) {
            throw new SearchTemplateException(
                "Search template engine-stage formula raises NONE signal "
                    + signal.getName()
                    + " to "
                    + exponent
                    + "; field_value_factor has only 0.5, 1 and 2");
          }
        }
      }
      result.add(new RankingPolynomial.Monomial(monomial.coefficient(), exponents));
    }
    return new Terms(result, !factored.isEmpty());
  }

  /** The monomials of an engine stage, and whether a factored {@code SCORE} selects multiply. */
  private record Terms(@Nonnull List<RankingPolynomial.Monomial> monomials, boolean score) {}

  /**
   * The smallest and the largest contribution a signal, a monomial or a product can give. Every
   * contribution is positive, so the bounds of a product are the products of the bounds.
   */
  private record Range(double smallest, double largest) {
    static final Range NEUTRAL = new Range(1.0, 1.0);

    @Nonnull
    static Range of(double first, double... rest) {
      Range range = new Range(first, first);
      for (double value : rest) {
        range = range.including(value);
      }
      return range;
    }

    @Nonnull
    Range including(double value) {
      return new Range(Math.min(smallest, value), Math.max(largest, value));
    }

    /** This range, widened to the neutral 1.0 when the signal can also be neutral. */
    @Nonnull
    Range orNeutral(boolean neutral) {
      return neutral ? including(1.0) : this;
    }

    @Nonnull
    Range times(@Nonnull Range other) {
      return new Range(smallest * other.smallest, largest * other.largest);
    }
  }

  /** The coefficient a monomial compiles to: none (1.0) when it is the only one. */
  private static double coefficient(@Nonnull RankingPolynomial.Monomial monomial, boolean single) {
    return single ? 1.0 : bounded((float) monomial.coefficient(), "formula coefficient");
  }

  private static double exponent(
      @Nonnull RankingPolynomial.Monomial monomial, @Nonnull RankingSignal signal) {
    return signal.getName() == null ? 0 : monomial.exponent(signal.getName());
  }

  /**
   * Rejects products the rescorer cannot carry: {@code L} below {@link #MIN_LOWER_BOUND}, {@code
   * Pmax} above {@link #MAX_UPPER_BOUND}, or {@code Pmax / L} beyond the float range, or above
   * {@link #MAX_SCORE_RANGE} with a {@code SCORE} signal.
   */
  private static void checkProducts(double lowerBound, double upperBound, boolean score) {
    double range = upperBound / lowerBound;
    if (!(lowerBound >= MIN_LOWER_BOUND)
        || !(upperBound <= MAX_UPPER_BOUND)
        || !Float.isFinite((float) range)
        || (score && !(range <= MAX_SCORE_RANGE))) {
      throw new SearchTemplateException(
          "Search template engine-stage ranking products range from "
              + lowerBound
              + " to "
              + upperBound
              + ", beyond what the rescorer carries");
    }
  }

  private static double boost(@Nonnull RankingSignal signal) {
    return signal.hasBoost() && signal.getBoost() != null ? signal.getBoost() : 1.0;
  }

  /**
   * The widest range of {@code signal} raised to {@code exponent} that any search can compile, with
   * every weight it can carry checked: both sides of a condition, both ends of a curve, a missing
   * value, every tag, and the neutral 1.0.
   */
  @Nonnull
  private static Range widest(@Nonnull RankingSignal signal, double exponent) {
    RankingSignalKind kind = signal.getKind();
    double boost = boost(signal) * exponent;
    if (kind == RankingSignalKind.TAG_WEIGHTS) {
      return tagRange(tagWeights(signal, boost));
    }
    RankingNormalizationType type = normalizationType(signal);
    if (type == RankingNormalizationType.$UNKNOWN) {
      return Range.NEUTRAL;
    }
    RankingNormalization normalization = signal.getNormalization();
    if (CONTINUOUS_KINDS.contains(kind)) {
      if (type == RankingNormalizationType.NONE) {
        return Range.NEUTRAL;
      }
      if (type != RankingNormalizationType.BOOLEAN) {
        RankingCurves.Fit fit = RankingCurves.fit(normalization, boost);
        if (fit == null) {
          return Range.NEUTRAL;
        }
        Range range = Range.of(1.0, fit.lowWeight(), fit.highWeight());
        return kind == RankingSignalKind.FIELD_NUMBER
            ? range.including(RankingCurves.contribution(normalization, 0, boost))
            : range;
      }
    } else if (!FLAG_KINDS.contains(kind)) {
      return Range.NEUTRAL;
    }
    return Range.of(
        1.0,
        RankingCurves.contribution(normalization, 1, boost),
        RankingCurves.contribution(normalization, 0, boost));
  }

  /**
   * Adds the functions of {@code signal} raised to {@code exponent} and returns the range of its
   * contribution, raised likewise, counting the neutral 1.0 when the signal can also be neutral (an
   * entity-type restriction, or a missing value that reads as neutral). Since a contribution is
   * {@code pow(normalized, boost)}, its power is the same signal with {@code boost * exponent}.
   */
  @Nonnull
  private static Range compileSignal(
      @Nonnull RankingSignal signal,
      double exponent,
      @Nonnull String query,
      @Nonnull List<String> synonyms,
      @Nonnull RankingFields fields,
      @Nonnull RankingFieldMappings mappings,
      @Nonnull List<FilterFunctionBuilder> functions) {
    QueryBuilder applicability = RankingSignalClauses.applicability(signal);
    double boost = boost(signal) * exponent;
    if (signal.getKind() == RankingSignalKind.TAG_WEIGHTS) {
      return compileTags(signal, applicability, boost, functions);
    }
    if (CONTINUOUS_KINDS.contains(signal.getKind())) {
      RankingCurveClauses.Axis axis = axis(signal, mappings);
      return axis == null
          ? Range.NEUTRAL
          : compileContinuous(
              signal,
              axis,
              applicability,
              boost,
              RankingCurves.noneExponent(boost(signal)) * exponent,
              functions);
    }
    RankingNormalization normalization = signal.getNormalization();
    double whenTrue = RankingCurves.contribution(normalization, 1, boost);
    double whenFalse = RankingCurves.contribution(normalization, 0, boost);
    QueryBuilder condition = condition(signal, query, synonyms, fields);
    if (condition == null) {
      // The condition cannot hold for this search: every document it applies to is false.
      add(functions, applicability, whenFalse);
      return Range.of(whenFalse).orNeutral(applicability != null);
    }
    double holdsWeight =
        addFlag(
            functions,
            applicability,
            RankingSignalClauses.when(applicability, condition),
            RankingSignalClauses.unless(applicability, condition),
            whenTrue,
            whenFalse);
    return Range.of(holdsWeight, whenFalse).orNeutral(applicability != null);
  }

  /**
   * Adds a flag that is {@code whenTrue} on the documents {@code holds} matches and {@code
   * whenFalse} on the others {@code applies} matches (every document when null), and returns the
   * weight the {@code holds} documents get, as the engine multiplies it. {@code fails} is {@code
   * applies} less {@code holds}. The condition is written once: {@code whenFalse} on {@code
   * applies} and {@code whenTrue / whenFalse} on {@code holds}; or, when {@code whenTrue} is 1.0,
   * {@code whenFalse} on {@code fails}. A ratio outside the weight bounds writes {@code whenTrue}
   * on {@code holds} and {@code whenFalse} on {@code fails}.
   */
  private static double addFlag(
      @Nonnull List<FilterFunctionBuilder> functions,
      @Nullable QueryBuilder applies,
      @Nonnull QueryBuilder holds,
      @Nonnull QueryBuilder fails,
      double whenTrue,
      double whenFalse) {
    if (whenTrue == 1.0) {
      add(functions, fails, whenFalse);
      return whenTrue;
    }
    float ratio = (float) (whenTrue / whenFalse);
    if (ratio >= (float) MIN_WEIGHT && ratio <= MAX_WEIGHT) {
      add(functions, applies, whenFalse);
      add(functions, holds, ratio);
      return whenFalse * ratio;
    }
    add(functions, holds, whenTrue);
    add(functions, fails, whenFalse);
    return whenTrue;
  }

  /**
   * A continuous signal: a range with exact ends and a decay between them, a {@code BOOLEAN} split
   * at 0, or {@code NONE} as the value raised to {@code noneExponent}. A missing number reads as 0;
   * a missing age or structured property is neutral.
   */
  @Nonnull
  private static Range compileContinuous(
      @Nonnull RankingSignal signal,
      @Nonnull RankingCurveClauses.Axis axis,
      @Nullable QueryBuilder applicability,
      double boost,
      double noneExponent,
      @Nonnull List<FilterFunctionBuilder> functions) {
    RankingNormalization normalization = signal.getNormalization();
    RankingNormalizationType type = normalizationType(signal);
    if (type == RankingNormalizationType.NONE) {
      // Values below 1, and missing values, clamp to 1: the signal is never below neutral.
      functions.add(
          new FilterFunctionBuilder(
              RankingSignalClauses.when(applicability, RankingCurveClauses.atLeastOne(axis)),
              RankingCurveClauses.fieldValue(axis, noneExponent)));
      return Range.NEUTRAL;
    }
    boolean missingIsZero = signal.getKind() == RankingSignalKind.FIELD_NUMBER;
    boolean neutral = applicability != null || !missingIsZero;
    RankingCurveClauses.Aggregation aggregation = aggregation(signal);
    if (type == RankingNormalizationType.BOOLEAN) {
      QueryBuilder positive = RankingCurveClauses.positive(axis, aggregation);
      double whenTrue = RankingCurves.contribution(normalization, 1, boost);
      double whenFalse = RankingCurves.contribution(normalization, 0, boost);
      // A missing number reads as 0, which is false, so the false side needs no field.
      double holdsWeight =
          addFlag(
              functions,
              missingIsZero
                  ? applicability
                  : RankingSignalClauses.when(applicability, axis.exists()),
              RankingSignalClauses.when(applicability, positive),
              missingIsZero
                  ? RankingSignalClauses.unless(applicability, positive)
                  : RankingSignalClauses.when(
                      applicability,
                      QueryBuilders.boolQuery().filter(axis.exists()).mustNot(positive)),
              whenTrue,
              whenFalse);
      return Range.of(holdsWeight, whenFalse).orNeutral(neutral);
    }
    RankingCurves.Fit fit = RankingCurves.fit(normalization, boost);
    if (fit == null) {
      throw new SearchTemplateException(
          "Search template engine-stage ranking cannot compile normalization " + type);
    }
    Range range = Range.of(fit.lowWeight(), fit.highWeight()).orNeutral(neutral);
    if (missingIsZero) {
      // A decay scores its weight on a document without the field, so missing needs its own
      // function and every other function requires the field.
      double whenMissing = RankingCurves.contribution(normalization, 0, boost);
      add(functions, RankingSignalClauses.when(applicability, axis.missing()), whenMissing);
      range = range.including(whenMissing);
    }
    if (fit.constant()) {
      add(functions, RankingSignalClauses.when(applicability, axis.exists()), fit.lowWeight());
      return range;
    }
    RankingCurveClauses.Partition partition =
        RankingCurveClauses.partition(axis, fit.low(), fit.high(), aggregation, fit.originAtHigh());
    add(
        functions,
        RankingSignalClauses.when(applicability, partition.atOrBelowLow()),
        fit.lowWeight());
    add(
        functions,
        RankingSignalClauses.when(applicability, partition.atOrAboveHigh()),
        fit.highWeight());
    functions.add(
        new FilterFunctionBuilder(
            RankingSignalClauses.when(applicability, partition.between()),
            axis.decay(fit, RankingCurveClauses.mode(aggregation, fit.originAtHigh()))));
    if (partition.beyondLow() != null) {
      add(
          functions,
          RankingSignalClauses.when(applicability, partition.beyondLow()),
          fit.lowWeight());
    }
    if (partition.beyondHigh() != null) {
      add(
          functions,
          RankingSignalClauses.when(applicability, partition.beyondHigh()),
          fit.highWeight());
    }
    return range;
  }

  /**
   * The field a continuous signal reads, or null when there is none, which leaves the signal
   * neutral: a structured property that does not resolve to a numeric field every searched index
   * maps, or a field a searched index does not map as a number (a date, for an age).
   */
  @Nullable
  private static RankingCurveClauses.Axis axis(
      @Nonnull RankingSignal signal, @Nonnull RankingFieldMappings mappings) {
    if (signal.getKind() == RankingSignalKind.STRUCTURED_PROPERTY) {
      Urn property = signal.hasPropertyUrn() ? signal.getPropertyUrn() : null;
      String field = property == null ? null : mappings.numericProperty().apply(property);
      if (field == null || field.isBlank()) {
        log.debug(
            "Engine-stage signal {} is neutral: structured property {} has no numeric field",
            signal.getName(),
            property);
        return null;
      }
      return RankingCurveClauses.Axis.number(field);
    }
    String field = signal.hasField() ? signal.getField() : null;
    if (field == null || field.isBlank()) {
      return null;
    }
    boolean age = signal.getKind() == RankingSignalKind.FIELD_AGE_DAYS;
    if (!mappings.mapped().test(field, age)) {
      log.debug(
          "Engine-stage signal {} is neutral: field {} is not mapped as a {} on every searched index",
          signal.getName(),
          field,
          age ? "date" : "number");
      return null;
    }
    return age ? RankingCurveClauses.Axis.age(field) : RankingCurveClauses.Axis.number(field);
  }

  /**
   * How a signal's values combine, in value space. On an age, the newest timestamp ({@code MAX},
   * the default) is the smallest age and the oldest ({@code MIN}) the largest. {@code SUM} has no
   * native form and reads as {@code MAX}.
   */
  @Nonnull
  private static RankingCurveClauses.Aggregation aggregation(@Nonnull RankingSignal signal) {
    RankingValueAggregation aggregation =
        signal.hasValueAggregation() ? signal.getValueAggregation() : null;
    boolean age = signal.getKind() == RankingSignalKind.FIELD_AGE_DAYS;
    if (aggregation == RankingValueAggregation.AVERAGE) {
      return RankingCurveClauses.Aggregation.AVERAGE;
    }
    if (aggregation == RankingValueAggregation.MIN) {
      return age ? RankingCurveClauses.Aggregation.MAX : RankingCurveClauses.Aggregation.MIN;
    }
    return age ? RankingCurveClauses.Aggregation.MIN : RankingCurveClauses.Aggregation.MAX;
  }

  /**
   * One function per tag. A document with several tags gets the product of their weights, so the
   * smallest contribution is the product of every weight below 1 and the largest the product of
   * every weight above 1.
   */
  @Nonnull
  private static Range compileTags(
      @Nonnull RankingSignal signal,
      @Nullable QueryBuilder applicability,
      double boost,
      @Nonnull List<FilterFunctionBuilder> functions) {
    Map<String, Double> weights = tagWeights(signal, boost);
    weights.forEach(
        (tag, weight) ->
            add(
                functions,
                RankingSignalClauses.when(applicability, RankingSignalClauses.tag(tag)),
                weight));
    return tagRange(weights);
  }

  /** Each tag's compiled weight, sorted so the same template always renders the same rescore. */
  @Nonnull
  private static Map<String, Double> tagWeights(@Nonnull RankingSignal signal, double boost) {
    Map<String, Double> weights = new TreeMap<>();
    if (signal.hasTagWeights() && signal.getTagWeights() != null) {
      for (Map.Entry<String, Double> entry : new TreeMap<>(signal.getTagWeights()).entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null) {
          weights.put(entry.getKey(), weight(entry.getValue(), boost));
        }
      }
    }
    return weights;
  }

  @Nonnull
  private static Range tagRange(@Nonnull Map<String, Double> weights) {
    double smallest = 1.0;
    double largest = 1.0;
    for (double weight : weights.values()) {
      if (weight < 1.0) {
        smallest *= weight;
      } else {
        largest *= weight;
      }
    }
    return new Range(smallest, largest);
  }

  @Nullable
  private static QueryBuilder condition(
      @Nonnull RankingSignal signal,
      @Nonnull String query,
      @Nonnull List<String> synonyms,
      @Nonnull RankingFields fields) {
    return switch (signal.getKind()) {
      case FIELD_BOOLEAN -> RankingSignalClauses.fieldBoolean(signal);
      case FIELD_KEYWORD -> RankingSignalClauses.fieldKeyword(signal);
      case BACKUP_NAME -> RankingSignalClauses.backupName(fields);
      case NON_PRODUCTION_NAME ->
          RankingSignalClauses.nonProductionName(signal, fields, DEFAULT_NON_PRODUCTION_TERMS);
      case NAME_MATCH -> RankingSignalClauses.nameMatch(query, synonyms, fields);
      case ALL_TERMS_MATCH -> RankingSignalClauses.allTermsMatch(query, fields);
      case QUALIFIED_NAME_MATCH -> RankingSignalClauses.qualifiedNameMatch(query, fields);
      default ->
          throw new SearchTemplateException(
              "Search template engine-stage ranking cannot compile kind " + signal.getKind());
    };
  }

  /**
   * {@code pow(value, boost)} as the float the engine stores for a function weight, so {@code L}
   * and {@code Pmax} are computed from the weights the engine multiplies. A value of 0 or less
   * reads as {@link #MIN_WEIGHT}.
   *
   * @throws SearchTemplateException when the weight is not finite as a float, above {@link
   *     #MAX_WEIGHT}, or below {@link #MIN_WEIGHT}
   */
  static double weight(double value, double boost) {
    if (!(value > 0)) {
      return (float) MIN_WEIGHT;
    }
    return bounded((float) Math.pow(value, boost), "weight");
  }

  private static double bounded(float weight, @Nonnull String what) {
    if (!Float.isFinite(weight) || weight > MAX_WEIGHT || weight < (float) MIN_WEIGHT) {
      throw new SearchTemplateException(
          "Search template engine-stage ranking "
              + what
              + " "
              + weight
              + " is outside "
              + MIN_WEIGHT
              + " to "
              + MAX_WEIGHT);
    }
    return weight;
  }

  /** Adds a weight function unless the weight is neutral. A null filter matches every document. */
  private static void add(
      @Nonnull List<FilterFunctionBuilder> functions,
      @Nullable QueryBuilder filter,
      double weight) {
    if (weight == 1.0) {
      return;
    }
    functions.add(
        filter == null
            ? new FilterFunctionBuilder(ScoreFunctionBuilders.weightFactorFunction((float) weight))
            : new FilterFunctionBuilder(
                filter, ScoreFunctionBuilders.weightFactorFunction((float) weight)));
  }

  private static double tailWeight(@Nonnull SearchTemplateRankingRescore rescore) {
    return rescore.hasTailWeight() && rescore.getTailWeight() != null
        ? rescore.getTailWeight()
        : DEFAULT_TAIL_WEIGHT;
  }

  @Nonnull
  private static RankingNormalizationType normalizationType(@Nonnull RankingSignal signal) {
    RankingNormalization normalization =
        signal.hasNormalization() ? signal.getNormalization() : null;
    return normalization == null || normalization.getType() == null
        ? RankingNormalizationType.$UNKNOWN
        : normalization.getType();
  }

  @Nonnull
  private static List<List<RankingSignal>> signalLists(
      @Nonnull SearchTemplateRankingRescore rescore) {
    List<List<RankingSignal>> lists = new ArrayList<>(2);
    if (rescore.hasSignals() && rescore.getSignals() != null) {
      lists.add(rescore.getSignals());
    }
    if (rescore.hasAdd() && rescore.getAdd() != null) {
      lists.add(rescore.getAdd());
    }
    return lists;
  }

  @Nonnull
  private static String text(@Nullable Object value) {
    return value == null ? "" : value.toString().trim();
  }

  /** A compiled engine stage and the leaf clauses it adds, for the template's clause budget. */
  public record Compiled(@Nonnull QueryRescorerBuilder rescorer, int leafClauses) {}
}

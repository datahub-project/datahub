package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.opensearch.common.lucene.search.function.FieldValueFactorFunction;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.ExistsQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.search.MultiValueMode;
import org.testng.annotations.Test;

public class RankingCurvesTest {
  private static final double DELTA = 1e-6;
  private static final RankingCurveClauses.Axis AXIS = RankingCurveClauses.Axis.number("usage");

  @Test
  public void normalizeFollowsTheDefinitions() {
    RankingNormalization linear =
        normalization(RankingNormalizationType.LINEAR)
            .setInputMin(0.0)
            .setInputMax(100.0)
            .setOutputMin(1.0)
            .setOutputMax(3.0);
    assertEquals(RankingCurves.normalize(linear, -5), 1.0, DELTA);
    assertEquals(RankingCurves.normalize(linear, 50), 2.0, DELTA);
    assertEquals(RankingCurves.normalize(linear, 500), 3.0, DELTA);

    // Defaults: input 0 to 1000, steepness 6, output 1 to 2.
    RankingNormalization sigmoid = normalization(RankingNormalizationType.SIGMOID);
    assertEquals(RankingCurves.normalize(sigmoid, 0), 1 + 1 / (1 + Math.exp(3)), DELTA);
    assertEquals(RankingCurves.normalize(sigmoid, 500), 1.5, DELTA);

    RankingNormalization logSigmoid =
        normalization(RankingNormalizationType.LOG_SIGMOID).setInputMin(0.0).setInputMax(1023.0);
    // log2(31 + 1) = 5 is halfway to log2(1023 + 1) = 10.
    assertEquals(RankingCurves.normalize(logSigmoid, 31), 1.5, DELTA);

    RankingNormalization decay =
        normalization(RankingNormalizationType.LINEAR_DECAY)
            .setScale(10.0)
            .setOutputMin(0.5)
            .setOutputMax(2.0);
    assertEquals(RankingCurves.normalize(decay, -3), 2.0, DELTA);
    assertEquals(RankingCurves.normalize(decay, 5), 1.25, DELTA);
    assertEquals(RankingCurves.normalize(decay, 30), 0.5, DELTA);

    RankingNormalization bool =
        normalization(RankingNormalizationType.BOOLEAN).setTrueValue(1.5).setFalseValue(0.5);
    assertEquals(RankingCurves.normalize(bool, 1), 1.5, DELTA);
    assertEquals(RankingCurves.normalize(bool, 0), 0.5, DELTA);
    assertEquals(RankingCurves.normalize(normalization(RankingNormalizationType.NONE), 7), 7.0);
  }

  @Test
  public void aLinearFitIsTheLineForBoostOneAndExactAtTheEndsOtherwise() {
    RankingNormalization linear =
        normalization(RankingNormalizationType.LINEAR)
            .setInputMin(10.0)
            .setInputMax(110.0)
            .setOutputMin(1.0)
            .setOutputMax(3.0);

    RankingCurves.Fit fit = RankingCurves.fit(linear, 1.0);

    assertEquals(fit.decay(), RankingCurves.Decay.LINEAR);
    assertTrue(fit.originAtHigh());
    assertEquals(fit.origin(), 110.0, DELTA);
    assertEquals(fit.scale(), 100.0, DELTA);
    assertEquals(fit.offset(), 0.0);
    assertEquals(fit.weight(), 3.0, DELTA);
    assertEquals(fit.decayRatio(), 1.0 / 3.0, DELTA);
    for (double x = 10; x <= 110; x += 12.5) {
      assertEquals(fit.at(x), RankingCurves.contribution(linear, x, 1.0), DELTA);
    }

    RankingCurves.Fit boosted = RankingCurves.fit(linear, 2.0);
    assertEquals(boosted.lowWeight(), 1.0, DELTA);
    assertEquals(boosted.highWeight(), 9.0, DELTA);
    assertEquals(boosted.at(10), RankingCurves.contribution(linear, 10, 2.0), DELTA);
    assertEquals(boosted.at(110), RankingCurves.contribution(linear, 110, 2.0), DELTA);
  }

  @Test
  public void aLogSigmoidFitIsExactAtItsEndsAndItsLogSpaceMidpoint() {
    RankingNormalization logSigmoid =
        normalization(RankingNormalizationType.LOG_SIGMOID)
            .setInputMin(0.0)
            .setInputMax(10_000.0)
            .setOutputMin(1.0)
            .setOutputMax(2.0);

    RankingCurves.Fit fit = RankingCurves.fit(logSigmoid, 1.5);

    assertEquals(fit.decay(), RankingCurves.Decay.GAUSS);
    assertTrue(fit.offset() > 0);
    assertEquals(fit.offset() + fit.scale(), 10_000.0, DELTA);
    double midpoint = Math.sqrt(10_001.0) - 1;
    assertEquals(fit.at(midpoint), RankingCurves.contribution(logSigmoid, midpoint, 1.5), 1e-4);
    assertEquals(fit.at(0), RankingCurves.contribution(logSigmoid, 0, 1.5), DELTA);
    assertEquals(fit.at(10_000), RankingCurves.contribution(logSigmoid, 10_000, 1.5), DELTA);
    // Just inside the ends, the gauss meets them.
    assertEquals(fit.at(1e-6), fit.lowWeight(), 1e-4);
    assertEquals(fit.at(10_000 - 1e-6), fit.highWeight(), 1e-4);
  }

  @Test
  public void aSigmoidFitHasNoOffset() {
    RankingCurves.Fit fit = RankingCurves.fit(normalization(RankingNormalizationType.SIGMOID), 1.0);

    assertEquals(fit.decay(), RankingCurves.Decay.GAUSS);
    assertEquals(fit.offset(), 0.0);
    assertEquals(fit.scale(), 1000.0, DELTA);
  }

  @Test
  public void aDecreasingCurvePutsTheOriginAtTheLowEnd() {
    RankingNormalization decay =
        normalization(RankingNormalizationType.LINEAR_DECAY)
            .setScale(180.0)
            .setOutputMin(0.5)
            .setOutputMax(2.0);

    RankingCurves.Fit fit = RankingCurves.fit(decay, 2.0);

    assertFalse(fit.originAtHigh());
    assertEquals(fit.low(), 0.0);
    assertEquals(fit.high(), 180.0);
    assertEquals(fit.weight(), 4.0, DELTA);
    assertEquals(fit.decayRatio(), 0.0625, DELTA);
    assertEquals(fit.at(0), 4.0, DELTA);
    assertEquals(fit.at(180), 0.25, DELTA);

    // A negative steepness turns a sigmoid around.
    RankingNormalization falling =
        normalization(RankingNormalizationType.SIGMOID).setSteepness(-6.0);
    RankingCurves.Fit fallingFit = RankingCurves.fit(falling, 1.0);
    assertFalse(fallingFit.originAtHigh());
    assertTrue(fallingFit.decayRatio() > 0 && fallingFit.decayRatio() < 1);
    assertEquals(fallingFit.at(0), RankingCurves.contribution(falling, 0, 1.0), DELTA);
    assertEquals(fallingFit.at(1000), RankingCurves.contribution(falling, 1000, 1.0), DELTA);
  }

  @Test
  public void aFlatOrEmptyCurveIsConstant() {
    RankingCurves.Fit flat =
        RankingCurves.fit(normalization(RankingNormalizationType.SIGMOID).setSteepness(0.0), 1.0);
    assertTrue(flat.constant());
    assertEquals(flat.lowWeight(), 1.5, DELTA);

    // inputMin above the default inputMax: every value reads outputMin.
    RankingCurves.Fit empty =
        RankingCurves.fit(normalization(RankingNormalizationType.LINEAR).setInputMin(5000.0), 1.0);
    assertTrue(empty.constant());
    assertEquals(empty.lowWeight(), 1.0, DELTA);

    assertNull(RankingCurves.fit(normalization(RankingNormalizationType.BOOLEAN), 1.0));
    assertNull(RankingCurves.fit(normalization(RankingNormalizationType.NONE), 1.0));
  }

  @Test
  public void anEndPastTheWeightBoundsIsRejected() {
    RankingNormalization overflow =
        normalization(RankingNormalizationType.LINEAR)
            .setInputMin(0.0)
            .setInputMax(100.0)
            .setOutputMax(1e13);

    assertThrows(SearchTemplateException.class, () -> RankingCurves.fit(overflow, 3.0));
    assertThrows(SearchTemplateException.class, () -> RankingCurves.fit(overflow, 1.0));
  }

  @Test
  public void aMinimumWithAValuePastTheHighEndReadsTheHighEndNotTheDecay() {
    RankingNormalization linear =
        normalization(RankingNormalizationType.LINEAR)
            .setInputMin(0.0)
            .setInputMax(100.0)
            .setOutputMin(0.5)
            .setOutputMax(3.0);
    RankingCurves.Fit fit = RankingCurves.fit(linear, 1.0);
    RankingCurveClauses.Partition partition =
        RankingCurveClauses.partition(
            AXIS, fit.low(), fit.high(), RankingCurveClauses.Aggregation.MIN, fit.originAtHigh());
    MultiValueMode mode =
        RankingCurveClauses.mode(RankingCurveClauses.Aggregation.MIN, fit.originAtHigh());
    double[] values = {50, 1e6};

    // The decay would read the value farthest from the origin, 1e6, and fall to 0.
    assertEquals(decay(fit, mode, values), 0.0, DELTA);
    assertFalse(matches(partition.between(), values));
    assertEquals(contribution(fit, partition, mode, values), fit.highWeight(), DELTA);
  }

  /**
   * Every document, whatever its values, meets exactly one part of the partition and reads at least
   * the curve's smallest contribution, for every aggregation and curve direction.
   */
  @Test
  public void noMultiValuedDocumentReadsBelowTheCurvesSmallestContribution() {
    List<RankingNormalization> curves =
        List.of(
            normalization(RankingNormalizationType.LINEAR)
                .setInputMin(0.0)
                .setInputMax(100.0)
                .setOutputMin(0.5)
                .setOutputMax(3.0),
            normalization(RankingNormalizationType.LINEAR_DECAY)
                .setScale(100.0)
                .setOutputMin(0.5)
                .setOutputMax(2.0),
            normalization(RankingNormalizationType.SIGMOID).setInputMin(0.0).setInputMax(100.0),
            normalization(RankingNormalizationType.SIGMOID)
                .setInputMin(0.0)
                .setInputMax(100.0)
                .setSteepness(-6.0),
            normalization(RankingNormalizationType.LOG_SIGMOID)
                .setInputMin(0.0)
                .setInputMax(100.0));
    double[] candidates = {-1e6, -1, 0, 0.5, 30, 50, 70, 99.5, 100, 101, 1e6};
    List<double[]> documents = new ArrayList<>();
    for (double first : candidates) {
      documents.add(new double[] {first});
      for (double second : candidates) {
        documents.add(new double[] {first, second});
        documents.add(new double[] {first, second, 50});
      }
    }
    for (RankingNormalization curve : curves) {
      RankingCurves.Fit fit = RankingCurves.fit(curve, 1.0);
      for (RankingCurveClauses.Aggregation aggregation : RankingCurveClauses.Aggregation.values()) {
        RankingCurveClauses.Partition partition =
            RankingCurveClauses.partition(
                AXIS, fit.low(), fit.high(), aggregation, fit.originAtHigh());
        MultiValueMode mode = RankingCurveClauses.mode(aggregation, fit.originAtHigh());
        for (double[] values : documents) {
          double contribution = contribution(fit, partition, mode, values);
          assertTrue(
              contribution >= fit.smallest() - DELTA,
              curve.getType() + " " + aggregation + " " + Arrays.toString(values));
        }
      }
    }
  }

  @Test
  public void noneSnapsTheBoostToTheNearestModifier() {
    assertEquals(RankingCurves.noneModifier(0.3), FieldValueFactorFunction.Modifier.SQRT);
    assertEquals(RankingCurves.noneModifier(0.5), FieldValueFactorFunction.Modifier.SQRT);
    assertEquals(RankingCurves.noneModifier(1.2), FieldValueFactorFunction.Modifier.NONE);
    assertEquals(RankingCurves.noneModifier(1.8), FieldValueFactorFunction.Modifier.SQUARE);
    assertEquals(RankingCurves.noneModifier(3.0), FieldValueFactorFunction.Modifier.SQUARE);
  }

  @Test
  public void anAgeDurationIsWholeDaysOrSeconds() {
    assertEquals(RankingCurveClauses.date(0), "now");
    assertEquals(RankingCurveClauses.date(30), "now-30d");
    assertEquals(RankingCurveClauses.date(-2), "now+2d");
    assertEquals(RankingCurveClauses.date(0.5), "now-43200s");
    assertEquals(RankingCurveClauses.duration(0, true), "1s");
  }

  /** The contribution of the one part of {@code partition} a document with {@code values} meets. */
  private static double contribution(
      RankingCurves.Fit fit,
      RankingCurveClauses.Partition partition,
      MultiValueMode mode,
      double[] values) {
    List<Double> met = new ArrayList<>();
    if (matches(partition.atOrBelowLow(), values)) {
      met.add(fit.lowWeight());
    }
    if (matches(partition.atOrAboveHigh(), values)) {
      met.add(fit.highWeight());
    }
    if (partition.beyondLow() != null && matches(partition.beyondLow(), values)) {
      met.add(fit.lowWeight());
    }
    if (partition.beyondHigh() != null && matches(partition.beyondHigh(), values)) {
      met.add(fit.highWeight());
    }
    if (matches(partition.between(), values)) {
      met.add(decay(fit, mode, values));
    }
    assertEquals(met.size(), 1, Arrays.toString(values));
    return met.get(0);
  }

  /**
   * The engine's decay: {@code multi_value_mode} over the per-value distances {@code max(0, |v -
   * origin| - offset)}, then the decay curve at that distance, times the weight.
   */
  private static double decay(RankingCurves.Fit fit, MultiValueMode mode, double[] values) {
    double[] distances =
        Arrays.stream(values)
            .map(value -> Math.max(0, Math.abs(value - fit.origin()) - fit.offset()))
            .toArray();
    double distance =
        switch (mode) {
          case MIN -> Arrays.stream(distances).min().orElseThrow();
          case MAX -> Arrays.stream(distances).max().orElseThrow();
          case AVG -> Arrays.stream(distances).average().orElseThrow();
          default -> throw new IllegalArgumentException(mode.toString());
        };
    double ratio =
        fit.decay() == RankingCurves.Decay.LINEAR
            ? Math.max(0, 1 - (1 - fit.decayRatio()) * distance / fit.scale())
            : Math.exp(Math.log(fit.decayRatio()) * Math.pow(distance / fit.scale(), 2));
    return fit.weight() * ratio;
  }

  /** Whether a document with {@code values} on the axis field meets {@code query}. */
  private static boolean matches(QueryBuilder query, double[] values) {
    if (query instanceof ExistsQueryBuilder) {
      return values.length > 0;
    }
    if (query instanceof RangeQueryBuilder range) {
      return Arrays.stream(values).anyMatch(value -> inRange(range, value));
    }
    if (query instanceof BoolQueryBuilder bool) {
      return bool.filter().stream().allMatch(clause -> matches(clause, values))
          && bool.must().stream().allMatch(clause -> matches(clause, values))
          && bool.mustNot().stream().noneMatch(clause -> matches(clause, values))
          && (bool.should().isEmpty()
              || bool.should().stream().anyMatch(clause -> matches(clause, values)));
    }
    throw new IllegalArgumentException(query.getName());
  }

  private static boolean inRange(RangeQueryBuilder range, double value) {
    if (range.from() != null) {
      double from = ((Number) range.from()).doubleValue();
      if (range.includeLower() ? value < from : value <= from) {
        return false;
      }
    }
    if (range.to() != null) {
      double to = ((Number) range.to()).doubleValue();
      return range.includeUpper() ? value <= to : value < to;
    }
    return true;
  }

  private static RankingNormalization normalization(RankingNormalizationType type) {
    return new RankingNormalization().setType(type);
  }
}

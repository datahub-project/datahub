package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.functionscore.DecayFunctionBuilder;
import org.opensearch.index.query.functionscore.FieldValueFactorFunctionBuilder;
import org.opensearch.index.query.functionscore.ScoreFunctionBuilders;
import org.opensearch.search.MultiValueMode;

/**
 * Filter clauses and score functions for the continuous engine-stage signals. Every clause is
 * written in value space: the number a signal reads, which is the stored number for a numeric field
 * or a structured property, and the age in days for a date. An age clause becomes a date range
 * against the engine's {@code now}, so the compiled rescore is the same for every search of a
 * template and the age is measured when the shard runs it.
 *
 * <p>The ranges partition the documents that have the field by their aggregated value, so each
 * document meets at most one of a signal's functions. With {@code MAX} the aggregated value is at
 * least {@code high} when any value is; with {@code MIN} it is when every value is. A decay reads
 * the per-value distances {@code max(0, |v - origin| - offset)} combined by its {@code
 * multi_value_mode}. That is the aggregated value's distance for {@code MAX} on an increasing curve
 * and {@code MIN} on a decreasing one, whatever the other values. Elsewhere a value past the far
 * end of the range could take the decay below the curve's smallest contribution, so the middle only
 * holds documents for which the decay is exact or, for {@code AVERAGE}, whose every value is in the
 * range; the rest read the end they reach past ({@link Partition#beyondLow}, {@link
 * Partition#beyondHigh}).
 */
final class RankingCurveClauses {
  private static final double SECONDS_PER_DAY = 86_400;
  private static final String NOW = "now";

  private RankingCurveClauses() {}

  /**
   * How the values of one document combine, in value space. An average partitions as a maximum, and
   * its decay averages the per-value distances.
   */
  enum Aggregation {
    MAX,
    MIN,
    AVERAGE
  }

  /** A numeric field read as numbers, or a date field read as ages in days. */
  record Axis(@Nonnull String field, boolean age) {
    static Axis number(@Nonnull String field) {
      return new Axis(field, false);
    }

    static Axis age(@Nonnull String field) {
      return new Axis(field, true);
    }

    @Nonnull
    QueryBuilder exists() {
      return QueryBuilders.existsQuery(field);
    }

    @Nonnull
    QueryBuilder missing() {
      return QueryBuilders.boolQuery().mustNot(exists());
    }

    /** Some value is above {@code value}, or at least it when {@code inclusive}. */
    @Nonnull
    QueryBuilder above(double value, boolean inclusive) {
      RangeQueryBuilder range = QueryBuilders.rangeQuery(field);
      if (!age) {
        return inclusive ? range.gte(value) : range.gt(value);
      }
      // An older date is a larger age.
      return inclusive ? range.lte(date(value)) : range.lt(date(value));
    }

    /** Some value is below {@code value}, or at most it when {@code inclusive}. */
    @Nonnull
    QueryBuilder below(double value, boolean inclusive) {
      RangeQueryBuilder range = QueryBuilders.rangeQuery(field);
      if (!age) {
        return inclusive ? range.lte(value) : range.lt(value);
      }
      return inclusive ? range.gte(date(value)) : range.gt(date(value));
    }

    /** Some value lies strictly between {@code low} and {@code high}. */
    @Nonnull
    QueryBuilder between(double low, double high) {
      RangeQueryBuilder range = QueryBuilders.rangeQuery(field);
      return age ? range.gt(date(high)).lt(date(low)) : range.gt(low).lt(high);
    }

    /**
     * The decay function of {@code fit}'s middle, on this field. On a date the origin is the
     * engine's {@code now} less the origin age, and scale and offset are durations.
     */
    @Nonnull
    DecayFunctionBuilder<?> decay(@Nonnull RankingCurves.Fit fit, @Nonnull MultiValueMode mode) {
      Object origin = age ? date(fit.origin()) : fit.origin();
      Object scale = age ? duration(fit.scale(), true) : fit.scale();
      Object offset = age ? duration(fit.offset(), false) : fit.offset();
      DecayFunctionBuilder<?> decay =
          fit.decay() == RankingCurves.Decay.LINEAR
              ? ScoreFunctionBuilders.linearDecayFunction(
                  field, origin, scale, offset, fit.decayRatio())
              : ScoreFunctionBuilders.gaussDecayFunction(
                  field, origin, scale, offset, fit.decayRatio());
      decay.setMultiValueMode(mode);
      decay.setWeight((float) fit.weight());
      return decay;
    }
  }

  /**
   * The documents in each part of a range, by their aggregated value. {@code between} holds the
   * documents the decay reads; {@code beyondLow} and {@code beyondHigh}, when not null, hold the
   * documents whose aggregated value is strictly inside the range but whose decay is not exact,
   * because a value lies below {@code low} or above {@code high}. They read the contribution of the
   * end they reach past.
   */
  record Partition(
      @Nonnull QueryBuilder atOrBelowLow,
      @Nonnull QueryBuilder between,
      @Nonnull QueryBuilder atOrAboveHigh,
      @Nullable QueryBuilder beyondLow,
      @Nullable QueryBuilder beyondHigh) {}

  /**
   * Splits the documents that have the field at {@code low} and {@code high}: the aggregated value
   * at most {@code low}, strictly between, or at least {@code high}. The middle is split again
   * where the decay toward {@code originAtHigh} is not exact: for {@code MIN} on an increasing
   * curve a value above {@code high} would be the farthest from the origin, and for {@code MAX} on
   * a decreasing curve, or for {@code AVERAGE}, a value below {@code low} would be farthest or pull
   * the average past the far end. The parts are disjoint.
   */
  @Nonnull
  static Partition partition(
      @Nonnull Axis axis,
      double low,
      double high,
      @Nonnull Aggregation aggregation,
      boolean originAtHigh) {
    if (aggregation == Aggregation.MIN) {
      QueryBuilder atOrBelowLow = axis.below(low, true);
      QueryBuilder atOrAboveHigh =
          QueryBuilders.boolQuery().filter(axis.exists()).mustNot(axis.below(high, false));
      if (!originAtHigh) {
        return new Partition(
            atOrBelowLow, middleAboveLow(axis, low, high), atOrAboveHigh, null, null);
      }
      QueryBuilder aboveHigh = axis.above(high, false);
      return new Partition(
          atOrBelowLow,
          middleAboveLow(axis, low, high).mustNot(aboveHigh),
          atOrAboveHigh,
          null,
          middleAboveLow(axis, low, high).filter(aboveHigh));
    }
    QueryBuilder atOrBelowLow =
        QueryBuilders.boolQuery().filter(axis.exists()).mustNot(axis.above(low, false));
    QueryBuilder atOrAboveHigh = axis.above(high, true);
    if (aggregation == Aggregation.MAX && originAtHigh) {
      return new Partition(
          atOrBelowLow, middleBelowHigh(axis, low, high), atOrAboveHigh, null, null);
    }
    QueryBuilder belowLow = axis.below(low, false);
    return new Partition(
        atOrBelowLow,
        middleBelowHigh(axis, low, high).mustNot(belowLow),
        atOrAboveHigh,
        middleBelowHigh(axis, low, high).filter(belowLow),
        null);
  }

  /** Some value strictly between {@code low} and {@code high}, and none at or below {@code low}. */
  @Nonnull
  private static BoolQueryBuilder middleAboveLow(@Nonnull Axis axis, double low, double high) {
    return QueryBuilders.boolQuery().filter(axis.between(low, high)).mustNot(axis.below(low, true));
  }

  /**
   * Some value strictly between {@code low} and {@code high}, and none at or above {@code high}.
   */
  @Nonnull
  private static BoolQueryBuilder middleBelowHigh(@Nonnull Axis axis, double low, double high) {
    return QueryBuilders.boolQuery()
        .filter(axis.between(low, high))
        .mustNot(axis.above(high, true));
  }

  /**
   * Documents whose aggregated value is above 0, the true side of a {@code BOOLEAN} normalization.
   */
  @Nonnull
  static QueryBuilder positive(@Nonnull Axis axis, @Nonnull Aggregation aggregation) {
    if (aggregation == Aggregation.MIN) {
      return QueryBuilders.boolQuery().filter(axis.exists()).mustNot(axis.below(0, true));
    }
    return axis.above(0, false);
  }

  /**
   * Documents whose every value is at least 1, for a {@code NONE} signal. {@code
   * field_value_factor} reads the smallest value of a multi-valued field, so this keeps it at 1 or
   * more.
   */
  @Nonnull
  static QueryBuilder atLeastOne(@Nonnull Axis axis) {
    return QueryBuilders.boolQuery().filter(axis.exists()).mustNot(axis.below(1, false));
  }

  /**
   * {@code field_value_factor} with factor 1 and the modifier the boost snaps to. A missing value
   * reads as 1, the neutral contribution.
   */
  @Nonnull
  static FieldValueFactorFunctionBuilder fieldValue(@Nonnull Axis axis, double boost) {
    return ScoreFunctionBuilders.fieldValueFactorFunction(axis.field())
        .factor(1.0f)
        .missing(1.0)
        .modifier(RankingCurves.noneModifier(boost));
  }

  /**
   * The decay's {@code multi_value_mode}: the aggregated value is the one nearest the origin when
   * the origin is the end it moves toward, else the farthest. {@link #partition} keeps the
   * documents for which the farthest value is not the aggregated one out of the decay.
   */
  @Nonnull
  static MultiValueMode mode(@Nonnull Aggregation aggregation, boolean originAtHigh) {
    return switch (aggregation) {
      case AVERAGE -> MultiValueMode.AVG;
      case MAX -> originAtHigh ? MultiValueMode.MIN : MultiValueMode.MAX;
      case MIN -> originAtHigh ? MultiValueMode.MAX : MultiValueMode.MIN;
    };
  }

  /** The date {@code days} ago, as date math on the engine's {@code now}. */
  @Nonnull
  static String date(double days) {
    if (days == 0) {
      return NOW;
    }
    return NOW + (days > 0 ? "-" : "+") + duration(Math.abs(days), false);
  }

  /**
   * {@code days} as a duration: whole days, else whole seconds, since date math has no fractional
   * unit. At least one second when {@code positive}, as a decay scale must be.
   */
  @Nonnull
  static String duration(double days, boolean positive) {
    if (days == Math.rint(days) && (days != 0 || !positive)) {
      return (long) days + "d";
    }
    long seconds = Math.round(days * SECONDS_PER_DAY);
    return (positive ? Math.max(1, seconds) : seconds) + "s";
  }
}

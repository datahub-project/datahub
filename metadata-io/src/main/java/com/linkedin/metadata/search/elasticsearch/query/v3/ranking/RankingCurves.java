package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.common.lucene.search.function.FieldValueFactorFunction;

/**
 * The normalization curves of the engine-stage ranking, and how a continuous signal fits a native
 * decay function. The definitions here are exact: {@link #normalize} is the value a signal's
 * normalization gives a raw value, and {@link #contribution} raises it to the boost. The engine
 * cannot evaluate them directly without a script, so {@link #fit} reduces a curve to a range with
 * exact endpoint contributions and a decay between them.
 *
 * <p>Unset normalization fields read these defaults: {@code inputMin} 0, {@code inputMax} 1000,
 * {@code steepness} 6, {@code scale} 180, {@code outputMin} 1, {@code outputMax} 2, {@code
 * trueValue} 1 and {@code falseValue} 1.
 *
 * <ul>
 *   <li>{@code LINEAR}: the value clamped to {@code [inputMin, inputMax]}, mapped linearly onto
 *       {@code [outputMin, outputMax]}.
 *   <li>{@code SIGMOID}: the clamped value's position in the input range {@code p}, then {@code
 *       outputMin + (outputMax - outputMin) / (1 + exp(-(p - 0.5) * steepness))}.
 *   <li>{@code LOG_SIGMOID}: the same sigmoid of the position of {@code log2(max(0, value) + 1)}
 *       between {@code log2(max(0, inputMin) + 1)} and {@code log2(max(0, inputMax) + 1)}.
 *   <li>{@code LINEAR_DECAY}: {@code outputMax - (value / scale) * (outputMax - outputMin)},
 *       clamped to the output range. Meant for an age in days: {@code outputMax} at age 0, {@code
 *       outputMin} from {@code scale} days on.
 *   <li>{@code BOOLEAN}: {@code trueValue} for a value above 0, else {@code falseValue}.
 *   <li>{@code NONE}: the value itself.
 * </ul>
 *
 * <p>An input range that is empty ({@code inputMax <= inputMin}, possible when only one bound is
 * set) gives {@code outputMin} for every value.
 */
final class RankingCurves {
  static final double DEFAULT_INPUT_MIN = 0.0;
  static final double DEFAULT_INPUT_MAX = 1000.0;
  static final double DEFAULT_STEEPNESS = 6.0;
  static final double DEFAULT_SCALE = 180.0;
  static final double DEFAULT_OUTPUT_MIN = 1.0;
  static final double DEFAULT_OUTPUT_MAX = 2.0;
  static final double DEFAULT_TRUE_VALUE = 1.0;
  static final double DEFAULT_FALSE_VALUE = 1.0;

  private static final double LOG2 = Math.log(2);

  private RankingCurves() {}

  /** The decay function a curve's middle compiles to. */
  enum Decay {
    LINEAR,
    GAUSS
  }

  /**
   * A curve reduced to a range {@code [low, high]} with exact contributions at both ends. A value
   * at or below {@code low} contributes {@code lowWeight}, at or above {@code high} {@code
   * highWeight}. A value strictly between reads a decay function whose origin is the end with the
   * larger contribution ({@link #originAtHigh}), with {@code weight} at the origin, {@code decay}
   * (in (0, 1)) at {@code offset + scale} from it, and no decay within {@code offset}. The decay
   * reaches the far end exactly: {@code offset + scale == high - low}.
   *
   * <p>A constant curve ({@link #constant}) has no middle: every value contributes {@code
   * lowWeight}.
   */
  record Fit(
      double low,
      double high,
      double lowWeight,
      double highWeight,
      boolean constant,
      @Nullable Decay decay,
      boolean originAtHigh,
      double offset,
      double scale,
      double decayRatio) {

    /** The origin of the decay, in value units. */
    double origin() {
      return originAtHigh ? high : low;
    }

    /** The weight of the decay at its origin: the larger end contribution. */
    double weight() {
      return Math.max(lowWeight, highWeight);
    }

    /** The smallest contribution the curve gives. */
    double smallest() {
      return Math.min(lowWeight, highWeight);
    }

    /** The decay's contribution at {@code value}, for a value in the range. */
    double at(double value) {
      if (constant) {
        return lowWeight;
      }
      if (value <= low) {
        return lowWeight;
      }
      if (value >= high) {
        return highWeight;
      }
      double distance = Math.max(0, Math.abs(value - origin()) - offset);
      double ratio =
          decay == Decay.LINEAR
              ? Math.max(0, 1 - (1 - decayRatio) * distance / scale)
              : Math.exp(Math.log(decayRatio) * (distance / scale) * (distance / scale));
      return weight() * ratio;
    }
  }

  /**
   * The normalized value of {@code value} under {@code normalization}. A missing normalization
   * passes the value through, as {@code NONE}.
   */
  static double normalize(@Nullable RankingNormalization normalization, double value) {
    RankingNormalizationType type = type(normalization);
    if (normalization == null) {
      return value;
    }
    return switch (type) {
      case SIGMOID -> sigmoid(normalization, value, false);
      case LOG_SIGMOID -> sigmoid(normalization, value, true);
      case LINEAR -> linear(normalization, value);
      case LINEAR_DECAY -> linearDecay(normalization, value);
      case BOOLEAN ->
          value > 0
              ? or(normalization.getTrueValue(), DEFAULT_TRUE_VALUE)
              : or(normalization.getFalseValue(), DEFAULT_FALSE_VALUE);
      default -> value;
    };
  }

  /**
   * {@code pow(normalize(value), boost)}, held to the bounds every function weight is ({@link
   * SignalRescoreCompiler#weight}).
   *
   * @throws SearchTemplateException when the contribution is outside those bounds
   */
  static double contribution(
      @Nullable RankingNormalization normalization, double value, double boost) {
    return SignalRescoreCompiler.weight(normalize(normalization, value), boost);
  }

  /**
   * The range and decay a range-normalized curve compiles to, or null for {@code BOOLEAN} and
   * {@code NONE}, which have no range. {@code LINEAR} and {@code LINEAR_DECAY} fit a {@code linear}
   * decay, which is exact for a boost of 1. {@code SIGMOID} and {@code LOG_SIGMOID} fit a {@code
   * gauss} decay: both ends are exact and the middle is approximate. For {@code LOG_SIGMOID} the
   * offset is chosen so the curve is also exact at the log-space midpoint of the range, where most
   * of its change happens; when no offset in {@code [0, high - low)} fits, the offset is 0. Both
   * ends must have equal contributions (a constant curve) or a ratio in {@code (0, 1)}.
   *
   * @throws SearchTemplateException when an end's contribution is outside the weight bounds
   */
  @Nullable
  static Fit fit(@Nonnull RankingNormalization normalization, double boost) {
    RankingNormalizationType type = type(normalization);
    double low;
    double high;
    Decay decay;
    switch (type) {
      case LINEAR -> {
        low = inputMin(normalization);
        high = inputMax(normalization);
        decay = Decay.LINEAR;
      }
      case SIGMOID -> {
        low = inputMin(normalization);
        high = inputMax(normalization);
        decay = Decay.GAUSS;
      }
      case LOG_SIGMOID -> {
        // The log transform reads every value at or below 0 as 0.
        low = Math.max(0, inputMin(normalization));
        high =
            inputMin(normalization) < inputMax(normalization)
                ? Math.max(0, inputMax(normalization))
                : low;
        decay = Decay.GAUSS;
      }
      case LINEAR_DECAY -> {
        low = 0;
        high = or(normalization.getScale(), DEFAULT_SCALE);
        decay = Decay.LINEAR;
      }
      default -> {
        return null;
      }
    }
    double lowWeight = contribution(normalization, low, boost);
    if (!(high > low)) {
      return constant(low, lowWeight);
    }
    double highWeight = contribution(normalization, high, boost);
    boolean originAtHigh = highWeight > lowWeight;
    double top = Math.max(lowWeight, highWeight);
    double ratio = Math.min(lowWeight, highWeight) / top;
    if (!(ratio > 0) || !Double.isFinite(ratio)) {
      // Both ends are bounded weights, so this is an overflow, not a flat curve.
      throw new SearchTemplateException(
          "Search template engine-stage ranking curve has no finite ratio between its ends");
    }
    if (ratio >= 1) {
      return constant(low, lowWeight);
    }
    double range = high - low;
    double offset = 0;
    if (type == RankingNormalizationType.LOG_SIGMOID) {
      double midpoint = Math.sqrt((low + 1) * (high + 1)) - 1;
      offset =
          gaussOffset(
              range,
              originAtHigh ? high - midpoint : midpoint - low,
              contribution(normalization, midpoint, boost) / top,
              ratio);
    }
    return new Fit(
        low,
        high,
        lowWeight,
        highWeight,
        false,
        decay,
        originAtHigh,
        offset,
        range - offset,
        ratio);
  }

  /**
   * The {@code field_value_factor} modifier for a {@code NONE} signal: the boost snapped to the
   * nearest exponent the engine has, 0.5 ({@code sqrt}), 1 ({@code none}) or 2 ({@code square}).
   */
  @Nonnull
  static FieldValueFactorFunction.Modifier noneModifier(double boost) {
    if (boost < 0.75) {
      return FieldValueFactorFunction.Modifier.SQRT;
    }
    if (boost > 1.5) {
      return FieldValueFactorFunction.Modifier.SQUARE;
    }
    return FieldValueFactorFunction.Modifier.NONE;
  }

  /** The exponent {@link #noneModifier} applies: 0.5, 1 or 2. */
  static double noneExponent(double boost) {
    return switch (noneModifier(boost)) {
      case SQRT -> 0.5;
      case SQUARE -> 2.0;
      default -> 1.0;
    };
  }

  /**
   * The offset {@code o} at which a gauss decay of {@code weight 1} and {@code decay} at distance
   * {@code range} passes through {@code target} at distance {@code distance}: with {@code scale =
   * range - o}, {@code exp(ln(decay) * ((distance - o) / (range - o))^2) = target}. Solved in
   * closed form; 0 when no offset in {@code [0, range)} gives it.
   */
  static double gaussOffset(double range, double distance, double target, double decay) {
    if (!(target > decay && target < 1) || !(distance > 0 && distance < range)) {
      return 0;
    }
    double root = Math.sqrt(Math.log(target) / Math.log(decay));
    double offset = (distance - root * range) / (1 - root);
    return Double.isFinite(offset) && offset >= 0 && offset < range ? offset : 0;
  }

  @Nonnull
  private static Fit constant(double low, double weight) {
    return new Fit(low, low, weight, weight, true, null, false, 0, 0, 1);
  }

  private static double sigmoid(
      @Nonnull RankingNormalization normalization, double value, boolean log) {
    double inputMin = inputMin(normalization);
    double inputMax = inputMax(normalization);
    double outputMin = outputMin(normalization);
    if (inputMax <= inputMin) {
      return outputMin;
    }
    double low = inputMin;
    double high = inputMax;
    double x = value;
    if (log) {
      low = log2(inputMin);
      high = log2(inputMax);
      x = log2(value);
    }
    double clamped = Math.max(low, Math.min(x, high));
    double position = high > low ? (clamped - low) / (high - low) : 0;
    double steepness = or(normalization.getSteepness(), DEFAULT_STEEPNESS);
    double sigmoid = 1.0 / (1.0 + Math.exp(-(position - 0.5) * steepness));
    return outputMin + (outputMax(normalization) - outputMin) * sigmoid;
  }

  private static double linear(@Nonnull RankingNormalization normalization, double value) {
    double inputMin = inputMin(normalization);
    double inputMax = inputMax(normalization);
    double outputMin = outputMin(normalization);
    if (inputMax <= inputMin) {
      return outputMin;
    }
    double clamped = Math.max(inputMin, Math.min(value, inputMax));
    return outputMin
        + (outputMax(normalization) - outputMin) * (clamped - inputMin) / (inputMax - inputMin);
  }

  private static double linearDecay(@Nonnull RankingNormalization normalization, double value) {
    double scale = or(normalization.getScale(), DEFAULT_SCALE);
    double outputMin = outputMin(normalization);
    double outputMax = outputMax(normalization);
    if (scale <= 0) {
      return outputMin;
    }
    double decayed = outputMax - (value / scale) * (outputMax - outputMin);
    return Math.max(outputMin, Math.min(outputMax, decayed));
  }

  private static double log2(double value) {
    return Math.log(Math.max(0, value) + 1) / LOG2;
  }

  @Nonnull
  private static RankingNormalizationType type(@Nullable RankingNormalization normalization) {
    return normalization == null || normalization.getType() == null
        ? RankingNormalizationType.NONE
        : normalization.getType();
  }

  private static double inputMin(@Nonnull RankingNormalization normalization) {
    return or(normalization.getInputMin(), DEFAULT_INPUT_MIN);
  }

  private static double inputMax(@Nonnull RankingNormalization normalization) {
    return or(normalization.getInputMax(), DEFAULT_INPUT_MAX);
  }

  private static double outputMin(@Nonnull RankingNormalization normalization) {
    return or(normalization.getOutputMin(), DEFAULT_OUTPUT_MIN);
  }

  private static double outputMax(@Nonnull RankingNormalization normalization) {
    return or(normalization.getOutputMax(), DEFAULT_OUTPUT_MAX);
  }

  private static double or(@Nullable Double value, double fallback) {
    return value == null || !Double.isFinite(value) ? fallback : value;
  }
}

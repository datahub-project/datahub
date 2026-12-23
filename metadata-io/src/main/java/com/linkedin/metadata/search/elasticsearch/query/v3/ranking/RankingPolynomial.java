package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nonnull;
import net.objecthunter.exp4j.operator.Operator;
import net.objecthunter.exp4j.tokenizer.FunctionToken;
import net.objecthunter.exp4j.tokenizer.NumberToken;
import net.objecthunter.exp4j.tokenizer.OperatorToken;
import net.objecthunter.exp4j.tokenizer.Token;
import net.objecthunter.exp4j.tokenizer.VariableToken;

/**
 * An engine-stage formula expanded into a sum of monomials {@code c · Π s^k}. The grammar of {@link
 * RankingFormulaCheck} ({@code +}, {@code *}, {@code pow(x, number)}, non-negative literals,
 * parentheses, signal names) has no minus or division, so every formula it accepts is a polynomial
 * in the signal contributions with non-negative coefficients. The engine stage runs one {@code
 * function_score} per monomial and sums them, so this class also holds the compiler's limits on the
 * shape:
 *
 * <ul>
 *   <li>{@code pow(x, k)} needs a constant {@code k}, at most {@link #MAX_POWER}. A single monomial
 *       (a signal, a product, a number) takes any such {@code k}: {@code pow(a * b, 0.5)} is {@code
 *       a^0.5 · b^0.5}. A sum takes only a whole {@code k} from 1 to {@link #MAX_SUM_POWER}, which
 *       expands by the distributive law.
 *   <li>No expansion step may hold more than {@link #MAX_MONOMIALS} monomials. Since every
 *       coefficient is non-negative, a step only shrinks by multiplying by 0.
 *   <li>A monomial whose coefficient is 0 is dropped, and a formula left with none is rejected.
 *   <li>Every coefficient stays inside the engine's float range, since it becomes a function
 *       weight.
 * </ul>
 */
public final class RankingPolynomial {
  /** Most monomials an engine-stage formula expands to. */
  public static final int MAX_MONOMIALS = 16;

  /** Largest whole power a sum is raised to. */
  public static final int MAX_SUM_POWER = 3;

  /**
   * Largest power of one {@code pow}. A power multiplies a signal's boost, which raises its weights
   * to it, so a larger one would push a bounded weight past what the engine stage carries.
   */
  public static final int MAX_POWER = MAX_SUM_POWER;

  private final List<Monomial> monomials;

  private RankingPolynomial(@Nonnull List<Monomial> monomials) {
    this.monomials = List.copyOf(monomials);
  }

  /**
   * One term {@code coefficient · Π signal^exponent}. Every exponent is positive; a signal that is
   * not in {@code exponents} does not appear in the term.
   */
  public record Monomial(double coefficient, @Nonnull Map<String, Double> exponents) {
    public Monomial {
      exponents = Collections.unmodifiableMap(new TreeMap<>(exponents));
    }

    /** The exponent of {@code signal} in this term, 0 when it does not appear. */
    public double exponent(@Nonnull String signal) {
      return exponents.getOrDefault(signal, 0.0);
    }
  }

  /** The expanded monomials, in the order the expansion first produced them. Never empty. */
  @Nonnull
  public List<Monomial> monomials() {
    return monomials;
  }

  /** The product of every named signal, the meaning of an unset formula. */
  @Nonnull
  public static RankingPolynomial product(@Nonnull List<String> signals) {
    Map<String, Double> exponents = new LinkedHashMap<>();
    for (String signal : signals) {
      exponents.merge(signal, 1.0, Double::sum);
    }
    return new RankingPolynomial(List.of(new Monomial(1.0, exponents)));
  }

  /**
   * Parses and expands {@code formula} over {@code signalNames}.
   *
   * @throws SearchTemplateException when the formula is not in the grammar, names a variable that
   *     is not a signal, or has a shape the engine stage cannot run
   */
  @Nonnull
  public static RankingPolynomial expand(
      @Nonnull String formula, @Nonnull Set<String> signalNames) {
    Token[] tokens = RankingFormulaCheck.tokens(formula, signalNames);
    Deque<Terms> stack = new ArrayDeque<>();
    for (Token token : tokens) {
      switch (token.getType()) {
        case Token.TOKEN_NUMBER -> stack.push(Terms.constant(((NumberToken) token).getValue()));
        case Token.TOKEN_VARIABLE -> stack.push(Terms.signal(((VariableToken) token).getName()));
        case Token.TOKEN_OPERATOR ->
            stack.push(operate(((OperatorToken) token).getOperator(), stack));
        case Token.TOKEN_FUNCTION -> {
          if (!"pow".equals(((FunctionToken) token).getFunction().getName())) {
            throw invalid("function is not allowed");
          }
          Terms exponent = pop(stack);
          stack.push(pow(pop(stack), exponent));
        }
        default -> throw invalid("token is not allowed");
      }
    }
    if (stack.size() != 1) {
      throw invalid("is not one expression");
    }
    Terms result = stack.pop();
    if (result.terms.isEmpty()) {
      throw invalid("is 0 for every document");
    }
    List<Monomial> monomials = new ArrayList<>(result.terms.size());
    for (Map.Entry<Map<String, Double>, Double> term : result.terms.entrySet()) {
      monomials.add(new Monomial(term.getValue(), term.getKey()));
    }
    return new RankingPolynomial(monomials);
  }

  @Nonnull
  private static Terms operate(@Nonnull Operator operator, @Nonnull Deque<Terms> stack) {
    if (!"+".equals(operator.getSymbol()) && !"*".equals(operator.getSymbol())) {
      throw invalid("operator is not allowed: " + operator.getSymbol());
    }
    if (operator.getNumOperands() == 1) {
      // Unary plus.
      return pop(stack);
    }
    Terms right = pop(stack);
    Terms left = pop(stack);
    return "+".equals(operator.getSymbol()) ? left.plus(right) : left.times(right);
  }

  @Nonnull
  private static Terms pow(@Nonnull Terms base, @Nonnull Terms exponent) {
    Double k = exponent.constantValue();
    if (k == null) {
      throw invalid("pow exponent must be a number");
    }
    if (k > MAX_POWER) {
      throw invalid("pow takes an exponent of at most " + MAX_POWER);
    }
    if (base.terms.size() <= 1) {
      return base.power(k);
    }
    if (k != Math.rint(k) || k < 1 || k > MAX_SUM_POWER) {
      throw invalid("pow of a sum takes a whole exponent from 1 to " + MAX_SUM_POWER);
    }
    Terms result = base;
    for (int i = 1; i < k; i++) {
      result = result.times(base);
    }
    return result;
  }

  @Nonnull
  private static Terms pop(@Nonnull Deque<Terms> stack) {
    if (stack.isEmpty()) {
      throw invalid("is missing an operand");
    }
    return stack.pop();
  }

  @Nonnull
  private static SearchTemplateException invalid(@Nonnull String reason) {
    return new SearchTemplateException("Search template engine-stage formula " + reason);
  }

  /**
   * A polynomial during expansion: exponents (sorted by signal, so equal terms meet) to
   * coefficients. Empty is 0.
   */
  private static final class Terms {
    private final LinkedHashMap<Map<String, Double>, Double> terms;

    private Terms(@Nonnull LinkedHashMap<Map<String, Double>, Double> terms) {
      if (terms.size() > MAX_MONOMIALS) {
        throw invalid("expands to more than " + MAX_MONOMIALS + " terms");
      }
      for (double coefficient : terms.values()) {
        float weight = (float) coefficient;
        if (!Float.isFinite(weight) || weight == 0) {
          throw invalid("has a coefficient outside the engine's float range");
        }
      }
      this.terms = terms;
    }

    static Terms constant(double value) {
      LinkedHashMap<Map<String, Double>, Double> terms = new LinkedHashMap<>();
      add(terms, Map.of(), value);
      return new Terms(terms);
    }

    static Terms signal(@Nonnull String name) {
      LinkedHashMap<Map<String, Double>, Double> terms = new LinkedHashMap<>();
      terms.put(Map.of(name, 1.0), 1.0);
      return new Terms(terms);
    }

    /** The value when this is a number, else null. 0 is the empty polynomial. */
    Double constantValue() {
      if (terms.isEmpty()) {
        return 0.0;
      }
      if (terms.size() == 1 && terms.keySet().iterator().next().isEmpty()) {
        return terms.values().iterator().next();
      }
      return null;
    }

    Terms plus(@Nonnull Terms other) {
      LinkedHashMap<Map<String, Double>, Double> sum = new LinkedHashMap<>(terms);
      other.terms.forEach((exponents, coefficient) -> add(sum, exponents, coefficient));
      return new Terms(sum);
    }

    Terms times(@Nonnull Terms other) {
      LinkedHashMap<Map<String, Double>, Double> product = new LinkedHashMap<>();
      for (Map.Entry<Map<String, Double>, Double> left : terms.entrySet()) {
        for (Map.Entry<Map<String, Double>, Double> right : other.terms.entrySet()) {
          TreeMap<String, Double> exponents = new TreeMap<>(left.getKey());
          right.getKey().forEach((signal, k) -> exponents.merge(signal, k, Double::sum));
          add(product, exponents, left.getValue() * right.getValue());
          if (product.size() > MAX_MONOMIALS) {
            throw invalid("expands to more than " + MAX_MONOMIALS + " terms");
          }
        }
      }
      return new Terms(product);
    }

    /** A single monomial, or 0, raised to {@code k >= 0}. {@code pow(x, 0)} is 1. */
    Terms power(double k) {
      LinkedHashMap<Map<String, Double>, Double> result = new LinkedHashMap<>();
      if (k == 0) {
        add(result, Map.of(), 1.0);
        return new Terms(result);
      }
      for (Map.Entry<Map<String, Double>, Double> term : terms.entrySet()) {
        TreeMap<String, Double> exponents = new TreeMap<>();
        term.getKey().forEach((signal, exponent) -> exponents.put(signal, exponent * k));
        add(result, exponents, Math.pow(term.getValue(), k));
      }
      return new Terms(result);
    }

    /** Adds a term, dropping zero coefficients and signals raised to 0. */
    private static void add(
        @Nonnull Map<Map<String, Double>, Double> terms,
        @Nonnull Map<String, Double> exponents,
        double coefficient) {
      if (coefficient == 0) {
        return;
      }
      TreeMap<String, Double> key = new TreeMap<>();
      exponents.forEach(
          (signal, k) -> {
            if (!Double.isFinite(k)) {
              throw invalid("has an exponent that is not a finite number");
            }
            if (k != 0) {
              key.put(signal, k);
            }
          });
      Map<String, Double> frozen = Collections.unmodifiableMap(key);
      double merged = terms.getOrDefault(frozen, 0.0) + coefficient;
      terms.put(frozen, merged);
    }
  }
}

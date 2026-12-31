package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class RankingPolynomialTest {
  private static final Set<String> SIGNALS = Set.of("a", "b", "c");

  @Test
  public void aProductIsOneMonomial() {
    assertEquals(terms("2 * a * b * a"), List.of(term(2, Map.of("a", 2.0, "b", 1.0))));
    assertEquals(
        RankingPolynomial.product(List.of("a", "b")).monomials(),
        List.of(term(1, Map.of("a", 1.0, "b", 1.0))));
  }

  @Test
  public void aSumCollectsLikeTermsInOrder() {
    assertEquals(
        terms("a + 3 * b + a + 1"),
        List.of(term(2, Map.of("a", 1.0)), term(3, Map.of("b", 1.0)), term(1, Map.of())));
  }

  @Test
  public void powFoldsIntoASignalOrAProductForAnExponentUpToThree() {
    assertEquals(terms("pow(a, 0.5) * a"), List.of(term(1, Map.of("a", 1.5))));
    assertEquals(terms("pow(2 * a * b, 2)"), List.of(term(4, Map.of("a", 2.0, "b", 2.0))));
    assertEquals(terms("pow(a, 0) + b"), List.of(term(1, Map.of()), term(1, Map.of("b", 1.0))));
    assertEquals(terms("pow(a, 3)"), List.of(term(1, Map.of("a", 3.0))));

    for (String formula : List.of("pow(a, 4)", "pow(a * b, 3.5)", "pow(2, 4) * a")) {
      assertThrows(formula, SearchTemplateException.class, () -> terms(formula));
    }
  }

  @Test
  public void powOfASumExpandsForAWholeExponentUpToThree() {
    assertEquals(
        terms("pow(a + b, 2)"),
        List.of(
            term(1, Map.of("a", 2.0)),
            term(2, Map.of("a", 1.0, "b", 1.0)),
            term(1, Map.of("b", 2.0))));
    assertEquals(terms("pow(a + b + c, 3)").size(), 10);

    for (String formula :
        List.of(
            "pow(a + b, 1.5)", "pow(a + b, 4)", "pow(a + b, 0)", "pow(a, b)", "pow(a, b + 1)")) {
      assertThrows(formula, SearchTemplateException.class, () -> terms(formula));
    }
  }

  @Test
  public void moreThanSixteenMonomialsAreRejected() {
    assertEquals(RankingPolynomial.expand(sum(16), names(16)).monomials().size(), 16);
    assertThrows(SearchTemplateException.class, () -> RankingPolynomial.expand(sum(17), names(17)));
    // (a + b + c + 1)^3 has 20 monomials.
    assertThrows(SearchTemplateException.class, () -> terms("pow(a + b + c + 1, 3)"));
  }

  @Test
  public void zeroCoefficientsAreDroppedAndNothingLeftIsRejected() {
    assertEquals(terms("0 * a + b"), List.of(term(1, Map.of("b", 1.0))));
    assertEquals(terms("pow(0, 2) * c + b"), List.of(term(1, Map.of("b", 1.0))));
    assertThrows(SearchTemplateException.class, () -> terms("0 * (a + b)"));
    assertThrows(SearchTemplateException.class, () -> terms("0"));
  }

  @Test
  public void theGrammarStillApplies() {
    for (String formula : List.of("a - b", "a / b", "d + a", "sqrt(a)", "a +")) {
      assertThrows(formula, SearchTemplateException.class, () -> terms(formula));
    }
  }

  private static List<RankingPolynomial.Monomial> terms(String formula) {
    return RankingPolynomial.expand(formula, SIGNALS).monomials();
  }

  private static RankingPolynomial.Monomial term(
      double coefficient, Map<String, Double> exponents) {
    return new RankingPolynomial.Monomial(coefficient, exponents);
  }

  private static String sum(int signals) {
    return String.join(" + ", names(signals));
  }

  private static Set<String> names(int signals) {
    List<String> names = new ArrayList<>();
    for (int i = 1; i <= signals; i++) {
      names.add("s" + i);
    }
    return new LinkedHashSet<>(names);
  }
}

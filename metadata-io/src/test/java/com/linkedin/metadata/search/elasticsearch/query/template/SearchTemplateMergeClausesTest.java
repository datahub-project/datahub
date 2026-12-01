package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import java.util.List;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.testng.annotations.Test;

/** Template clauses carry the merged bool's minimum_should_match; the merge infers none. */
public class SearchTemplateMergeClausesTest {
  private static final String SCORE_ONLY =
      "{ \"must\": [ { \"bool\": { \"should\": [ { \"match_all\": { \"boost\": 0.0 } } ] } } ] }";

  @Test
  public void clausesSetTheMinimumForAShouldOnlyBody() {
    BoolQueryBuilder merged =
        (BoolQueryBuilder)
            SearchTemplateJson.mergeClauses(
                shouldOnly(),
                "{ \"minimum_should_match\": 1, \"must\": [ { \"match_all\": { \"boost\": 0.0 } } ] }");
    assertEquals(merged.minimumShouldMatch(), "1");
    assertEquals(merged.should().size(), 2);
    assertEquals(merged.must().size(), 1);

    assertEquals(
        ((BoolQueryBuilder)
                SearchTemplateJson.mergeClauses(
                    shouldOnly(), "{ \"minimum_should_match\": \"2<50%\" }"))
            .minimumShouldMatch(),
        "2<50%");
    assertEquals(
        ((BoolQueryBuilder)
                SearchTemplateJson.mergeClauses(shouldOnly(), "{ \"minimum_should_match\": 0 }"))
            .minimumShouldMatch(),
        "0");
  }

  @Test
  public void withoutAMinimumTheMergeAddsNone() {
    // Elasticsearch then treats the body's should clauses as optional next to the clause's must.
    assertNull(
        ((BoolQueryBuilder) SearchTemplateJson.mergeClauses(shouldOnly(), SCORE_ONLY))
            .minimumShouldMatch());
    QueryBuilder disMax = QueryBuilders.disMaxQuery().add(QueryBuilders.termQuery("name", "x"));
    BoolQueryBuilder wrapped =
        (BoolQueryBuilder) SearchTemplateJson.mergeClauses(disMax, SCORE_ONLY);
    assertSame(wrapped.must().get(0), disMax);
    assertNull(wrapped.minimumShouldMatch());
    // The template's minimum passes through as written. With no should clause to satisfy it, the
    // engine matches no document.
    BoolQueryBuilder minimumOnly =
        (BoolQueryBuilder)
            SearchTemplateJson.mergeClauses(disMax, "{ \"minimum_should_match\": 1 }");
    assertSame(minimumOnly.must().get(0), disMax);
    assertEquals(minimumOnly.minimumShouldMatch(), "1");
    assertTrue(minimumOnly.should().isEmpty());
  }

  @Test
  public void aClauseMinimumReplacesTheBodysAndOtherwiseTheBodysStays() {
    BoolQueryBuilder explicit = shouldOnly().minimumShouldMatch(2);
    assertEquals(
        ((BoolQueryBuilder) SearchTemplateJson.mergeClauses(explicit, SCORE_ONLY))
            .minimumShouldMatch(),
        "2");
    BoolQueryBuilder replaced = shouldOnly().minimumShouldMatch(2);
    assertEquals(
        ((BoolQueryBuilder)
                SearchTemplateJson.mergeClauses(replaced, "{ \"minimum_should_match\": 1 }"))
            .minimumShouldMatch(),
        "1");
    BoolQueryBuilder nulled = shouldOnly().minimumShouldMatch(2);
    assertEquals(
        ((BoolQueryBuilder)
                SearchTemplateJson.mergeClauses(nulled, "{ \"minimum_should_match\": null }"))
            .minimumShouldMatch(),
        "2");
  }

  @Test
  public void aClauseMinimumIsAnIntegerOrASpecTheEngineReads() {
    for (String valid : List.of("1", "-1", "\"-1\"", "\"75%\"", "\"2<50%\"", "\"3<-1 5<-25%\"")) {
      SearchTemplateJson.mergeClauses(shouldOnly(), "{ \"minimum_should_match\": " + valid + " }");
    }
    for (String invalid :
        List.of("[]", "{}", "true", "1.5", "\"abc\"", "\"2<nope\"", "\"3<-1 5<nope\"")) {
      assertThrows(
          SearchTemplateException.class,
          () ->
              SearchTemplateJson.mergeClauses(
                  shouldOnly(), "{ \"minimum_should_match\": " + invalid + " }"));
    }
  }

  /**
   * A minimum that renders blank, such as a Mustache section the query leaves off, sets none, so
   * the body's own minimum stays.
   */
  @Test
  public void aBlankMinimumKeepsTheBodysMinimum() {
    for (String blank : List.of("\"\"", "\"  \"")) {
      QueryBuilder merged =
          SearchTemplateJson.mergeClauses(
              shouldOnly().minimumShouldMatch(2), "{ \"minimum_should_match\": " + blank + " }");
      assertEquals(((BoolQueryBuilder) merged).minimumShouldMatch(), "2", blank);
    }
  }

  @Test
  public void aMinimumAboveTheShouldCountIsUnmatchable() {
    assertFalse(SearchTemplateJson.minimumUnmatchable(QueryBuilders.matchAllQuery()));
    assertFalse(SearchTemplateJson.minimumUnmatchable(QueryBuilders.boolQuery()));
    assertTrue(
        SearchTemplateJson.minimumUnmatchable(
            QueryBuilders.boolQuery().must(QueryBuilders.matchAllQuery()).minimumShouldMatch(1)));
    assertFalse(SearchTemplateJson.minimumUnmatchable(shouldOnly().minimumShouldMatch(2)));
    assertTrue(SearchTemplateJson.minimumUnmatchable(shouldOnly().minimumShouldMatch(3)));
    assertFalse(SearchTemplateJson.minimumUnmatchable(shouldOnly().minimumShouldMatch("100%")));
    assertFalse(SearchTemplateJson.minimumUnmatchable(shouldOnly().minimumShouldMatch("-1")));
  }

  /** A match_none should clause counts toward the minimum but never matches. */
  @Test
  public void aMatchNoneShouldCountsButCannotMatch() {
    BoolQueryBuilder oneOfTwo =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.matchAllQuery())
            .should(new MatchNoneQueryBuilder());
    assertFalse(SearchTemplateJson.minimumUnmatchable(oneOfTwo.minimumShouldMatch("50%")));
    BoolQueryBuilder oneOfThree =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.matchAllQuery())
            .should(new MatchNoneQueryBuilder())
            .should(new MatchNoneQueryBuilder());
    assertTrue(SearchTemplateJson.minimumUnmatchable(oneOfThree.minimumShouldMatch("67%")));
    assertTrue(
        SearchTemplateJson.minimumUnmatchable(
            QueryBuilders.boolQuery().should(new MatchNoneQueryBuilder()).minimumShouldMatch(1)));
  }

  private static BoolQueryBuilder shouldOnly() {
    return QueryBuilders.boolQuery()
        .should(QueryBuilders.termQuery("name", "orders"))
        .should(QueryBuilders.termQuery("id", "orders"));
  }
}

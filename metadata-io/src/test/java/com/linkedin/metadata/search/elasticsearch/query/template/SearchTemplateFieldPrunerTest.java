package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Set;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.testng.annotations.Test;

public class SearchTemplateFieldPrunerTest {

  @Test
  public void testEmptyFieldListsAndBlankKeysAreDropped() throws Exception {
    String rendered =
        """
        {"dis_max": {"queries": [
          {"simple_query_string": {"query": "orders", "fields": []}},
          {"term": {"": {"value": "orders"}}},
          {"exists": {"field": ""}},
          {"multi_match": {"query": "orders", "fields": ["", "name.text^2"]}}
        ]}}
        """;

    JsonNode pruned = read(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of()));

    JsonNode queries = pruned.path("dis_max").path("queries");
    assertEquals(queries.size(), 1, pruned.toString());
    assertEquals(queries.get(0).path("multi_match").path("fields").toString(), "[\"name.text^2\"]");
  }

  @Test
  public void testRequiredShouldThatEmptiesPrunesTheBool() {
    String rendered =
        """
        {"bool": {
          "filter": [{"term": {"platform": "hive"}}],
          "should": [{"simple_query_string": {"query": "orders", "fields": []}}],
          "minimum_should_match": 1
        }}
        """;

    assertNull(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of()));
  }

  @Test
  public void testOptionalShouldThatEmptiesKeepsTheBool() throws Exception {
    String rendered =
        """
        {"bool": {
          "filter": [{"term": {"platform": "hive"}}],
          "should": [{"simple_query_string": {"query": "orders", "fields": []}}]
        }}
        """;

    JsonNode pruned = read(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of()));

    assertEquals(pruned.path("bool").path("filter").size(), 1);
    assertEquals(pruned.path("bool").has("should"), false);
  }

  @Test
  public void testExplicitQueryStringWithEmptyFieldsIsKept() throws Exception {
    String rendered =
        """
        {"bool": {"should": [
          {"query_string": {"query": "structuredProperties.hidden_label:gold", "fields": []}},
          {"query_string": {"query": "orders", "fields": []}},
          {"simple_query_string": {"query": "structuredProperties.hidden_label:gold", "fields": []}}
        ]}}
        """;

    JsonNode pruned = read(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of()));

    JsonNode should = pruned.path("bool").path("should");
    assertEquals(should.size(), 1, pruned.toString());
    JsonNode query = should.get(0).path("query_string");
    assertEquals(query.path("query").asText(), "structuredProperties.hidden_label:gold");
    assertEquals(query.has("fields"), false, pruned.toString());
  }

  @Test
  public void testExplicitQueryStringKeepsTheClauseWhenEveryListedFieldIsRemoved()
      throws Exception {
    String rendered =
        """
        {"query_string": {"query": "structuredProperties.hidden_label:gold", "fields": ["description.text"]}}
        """;

    JsonNode pruned =
        read(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of("description")));

    assertEquals(
        pruned.path("query_string").path("query").asText(),
        "structuredProperties.hidden_label:gold");
    assertEquals(pruned.path("query_string").has("fields"), false, pruned.toString());
  }

  @Test
  public void testFullyPrunedBodyIsNull() {
    String rendered =
        """
        {"dis_max": {"queries": [{"simple_query_string": {"query": "orders", "fields": []}}]}}
        """;

    assertNull(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of()));
  }

  @Test
  public void testRemovedFieldIsDropped() throws Exception {
    String rendered =
        """
        {"multi_match": {"query": "orders", "fields": ["description.text", "name.text"]}}
        """;

    JsonNode pruned =
        read(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of("description")));

    assertEquals(pruned.path("multi_match").path("fields").toString(), "[\"name.text\"]");
  }

  @Test
  public void testObjectBoolClausesAreKept() throws Exception {
    String rendered =
        """
        {"bool": {
          "must": {"match": {"name": "orders"}},
          "filter": {"term": {"platform": "hive"}}
        }}
        """;

    JsonNode pruned = read(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of()));

    assertEquals(pruned.path("bool").path("must").size(), 1, pruned.toString());
    assertEquals(
        pruned.path("bool").path("must").get(0).path("match").path("name").asText(), "orders");
    assertEquals(pruned.path("bool").path("filter").size(), 1, pruned.toString());
    assertEquals(
        pruned.path("bool").path("filter").get(0).path("term").path("platform").asText(), "hive");
  }

  @Test
  public void testObjectClauseOnRemovedFieldIsDropped() throws Exception {
    String rendered =
        """
        {"bool": {
          "filter": [{"term": {"platform": "hive"}}],
          "must": {"match": {"description": "orders"}}
        }}
        """;

    JsonNode pruned =
        read(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of("description")));

    assertEquals(pruned.path("bool").path("filter").size(), 1, pruned.toString());
    assertEquals(pruned.path("bool").has("must"), false, pruned.toString());
  }

  @Test
  public void testObjectClauseThatEmptiesTheBoolIsNull() {
    String rendered =
        """
        {"bool": {"must": {"match": {"description": "orders"}}}}
        """;

    assertNull(SearchTemplateFieldPruner.pruneRendered(rendered, Set.of("description")));
  }

  @Test
  public void testClausesBodyWithObjectFilterIsKept() throws Exception {
    String clauses =
        """
        {"filter": {"term": {"platform": "hive"}}}
        """;

    JsonNode pruned = read(SearchTemplateFieldPruner.pruneRenderedClauses(clauses, Set.of()));

    assertEquals(pruned.path("filter").size(), 1, pruned.toString());
    assertEquals(pruned.path("filter").get(0).path("term").path("platform").asText(), "hive");
  }

  @Test
  public void testClausesWithNoRemainingListAreNull() {
    String clauses =
        """
        {"should": [{"term": {"": {"value": "orders"}}}]}
        """;

    assertNull(SearchTemplateFieldPruner.pruneRenderedClauses(clauses, Set.of()));
  }

  @Test
  public void testClausesMinimumStaysForTheMergedBool() throws Exception {
    // The minimum counts the merged bool's should clauses, which include the body's, so emptying
    // the clauses' own should list keeps their filter and the minimum, and the pruned clause stays
    // as match_none.
    String clauses =
        """
        {"filter": [{"term": {"platform": "hive"}}],
         "should": [{"match": {"description": "orders"}}],
         "minimum_should_match": 1}
        """;

    JsonNode pruned =
        read(SearchTemplateFieldPruner.pruneRenderedClauses(clauses, Set.of("description")));

    assertEquals(pruned.path("filter").size(), 1, pruned.toString());
    assertEquals(pruned.path("should").size(), 1, pruned.toString());
    assertTrue(pruned.path("should").get(0).has("match_none"), pruned.toString());
    assertEquals(pruned.path("minimum_should_match").asInt(), 1, pruned.toString());
  }

  @Test
  public void testClausesMinimumCountsEveryShouldClauseTheTemplateWrote() throws Exception {
    for (String minimum : new String[] {"\"50%\"", "\"-1\"", "-1", "\"2<50%\""}) {
      String clauses =
          "{\"should\": [{\"term\": {\"platform\": \"hive\"}}, {\"match\": {\"description\": \"orders\"}}],"
              + " \"minimum_should_match\": "
              + minimum
              + "}";

      JsonNode pruned =
          read(SearchTemplateFieldPruner.pruneRenderedClauses(clauses, Set.of("description")));

      assertEquals(pruned.path("should").size(), 2, pruned.toString());
      assertEquals(pruned.path("should").get(0).path("term").path("platform").asText(), "hive");
      assertTrue(pruned.path("should").get(1).has("match_none"), pruned.toString());
      assertEquals(pruned.path("minimum_should_match").toString(), minimum, pruned.toString());
    }
  }

  @Test
  public void testEveryPrunedClausesShouldKeepsItsPlace() throws Exception {
    String clauses =
        """
        {"should": [{"match": {"description": "orders"}}, {"match": {"description": "daily"}}],
         "minimum_should_match": "-1"}
        """;

    JsonNode pruned =
        read(SearchTemplateFieldPruner.pruneRenderedClauses(clauses, Set.of("description")));

    assertEquals(pruned.path("should").size(), 2, pruned.toString());
    for (JsonNode clause : pruned.path("should")) {
      assertTrue(clause.has("match_none"), pruned.toString());
    }
  }

  @Test
  public void testAClausesShouldWithNoFieldsKeepsItsPlaceUnderAMinimum() throws Exception {
    // A field list the template renders can be empty, such as name fields the request does not
    // query. Such a clause searches nothing, so under a minimum it stays in the count as
    // match_none.
    String clauses =
        """
        {"filter": [{"term": {"platform": "hive"}}],
         "should": [{"multi_match": {"query": "orders", "fields": []}},
                    {"term": {"platform": "hive"}}],
         "minimum_should_match": 2}
        """;

    JsonNode pruned = read(SearchTemplateFieldPruner.pruneRenderedClauses(clauses, Set.of()));

    assertEquals(pruned.path("should").size(), 2, pruned.toString());
    assertTrue(pruned.path("should").get(0).has("match_none"), pruned.toString());
    assertEquals(
        pruned.path("should").get(1).path("term").path("platform").asText(),
        "hive",
        pruned.toString());
    assertEquals(pruned.path("minimum_should_match").asInt(), 2, pruned.toString());
  }

  @Test
  public void testNullClausesMinimumPrunesAsWithoutOne() {
    String clauses =
        """
        {"should": [{"match": {"description": "orders"}}], "minimum_should_match": null}
        """;

    assertNull(SearchTemplateFieldPruner.pruneRenderedClauses(clauses, Set.of("description")));
  }

  @Test
  public void testClausesThatOnlySetTheMinimumAreKept() throws Exception {
    JsonNode pruned =
        read(
            SearchTemplateFieldPruner.pruneRenderedClauses(
                "{\"minimum_should_match\": 1}", Set.of()));

    assertEquals(pruned.path("minimum_should_match").asInt(), 1, pruned.toString());
  }

  @Test
  public void testPruneOfEmptiedQueryIsMatchNone() {
    QueryBuilder built =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("description", "orders"));

    QueryBuilder pruned = SearchTemplateFieldPruner.prune(built, Set.of("description"));

    assertTrue(pruned instanceof MatchNoneQueryBuilder, pruned.toString());
  }

  @Test
  public void testPruneLeavesMatchNoneAlone() {
    QueryBuilder pruned =
        SearchTemplateFieldPruner.prune(new MatchNoneQueryBuilder(), Set.of("description"));

    assertTrue(pruned instanceof MatchNoneQueryBuilder, pruned.toString());
  }

  private static JsonNode read(String json) throws Exception {
    return SearchTemplateMappers.JSON.readTree(json);
  }
}

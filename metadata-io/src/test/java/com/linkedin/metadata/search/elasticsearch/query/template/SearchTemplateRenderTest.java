package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_FULLTEXT_URN;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.StringDataSchema;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.TestEntitySpecBuilder;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.config.search.StructuredPropertyQueryConfiguration;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchRequestHandler;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.MatchEvidence;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.MatchedFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.StructuredPropertySearchCatalog;
import com.linkedin.metadata.search.elasticsearch.query.v3.RenderedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.v3.SearchV3QueryBuilder;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.search.template.HighlightFieldOverrides;
import com.linkedin.search.template.SearchFieldBoost;
import com.linkedin.search.template.SearchFieldBoostArray;
import com.linkedin.search.template.SearchFieldOverrides;
import com.linkedin.search.template.SearchTemplateBoost;
import com.linkedin.search.template.SearchTemplateBoostArray;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateLadder;
import com.linkedin.search.template.SearchTemplateLadderStop;
import com.linkedin.search.template.SearchTemplateLadderStopArray;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRetrieval;
import com.linkedin.search.template.StructuredPropertyClause;
import com.linkedin.search.template.StructuredPropertyQuery;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Section behavior that does not depend on a schema golden. */
public class SearchTemplateRenderTest {
  private static final String HOLE_QUERY =
      """
      {
        "dis_max": {
          "queries": [
            { "match_all": {} }
            {{#extraDisMaxQueries}}
            ,{{&extraDisMaxQueries}}
            {{/extraDisMaxQueries}}
          ]
        }
      }
      """;

  private SearchTemplateFixtures.Harness harness;
  private EntitySpec dataset;

  @BeforeMethod
  public void setup() {
    harness = new SearchTemplateFixtures.Harness();
    harness.setup();
    harness.installCatalog();
    dataset = harness.registry.getEntitySpec("dataset");
    harness.useRuntime(
        new SearchTemplateCoordinator(
            harness.elastic(),
            null,
            harness.loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
  }

  @Test
  public void testHostileQueryCannotInsertScript() {
    // Write checks reject {{&payload}}. This store skips those checks. Render still rejects
    // the raw splice when it becomes a script.
    SearchTemplateProperties hostile =
        template("Triple", "{ \"match\": { \"name\": { \"query\": \"{{&payload}}\" } } }");
    hostile.setParameters(
        new StringMap(
            Map.of(
                "payload",
                "x\" } }, \"script\": { \"source\": \"return 1\" }, \"match\": { \"name\": { \"query\": \"y")));
    harness.store("urn:li:searchTemplate:triple", hostile);
    SearchTemplateException injected =
        expectThrows(
            SearchTemplateException.class,
            () -> render("urn:li:searchTemplate:triple", "orders", false));
    assertTrue(injected.getMessage().contains("script"), injected.getMessage());

    SearchTemplateProperties safe =
        template("Triple", "{ \"match\": { \"name\": { \"query\": \"{{&payload}}\" } } }");
    safe.setParameters(new StringMap(Map.of("payload", "orders")));
    harness.store("urn:li:searchTemplate:triple", safe);
    assertFalse(render("urn:li:searchTemplate:triple", "orders", false).contains("script"));
  }

  @Test
  public void testLiveLeafCapUsesTheRenderedBody() {
    harness.store(
        "urn:li:searchTemplate:cap",
        template(
            "Cap",
            "{ \"bool\": { \"should\": [ { \"match_all\": {} }, { \"match_all\": {} } ] } }"));
    assertThrows(
        SearchTemplateException.class,
        () -> render("urn:li:searchTemplate:cap", "orders", false, capped(1)));
    assertFalse(render("urn:li:searchTemplate:cap", "orders", false, capped(1024)).isEmpty());
  }

  @Test
  public void testUnsetQueryIsMatchAllAndParametersSubstitute() {
    SearchTemplateProperties unset = template("Unset", null);
    harness.store("urn:li:searchTemplate:unset", unset);
    assertTrue(render("urn:li:searchTemplate:unset", "orders", false).contains("match_all"));

    SearchTemplateProperties scored = template("Boost", null);
    scored.setQuery(
        "{ \"term\": { \"urn\": { \"value\": \"abc\", \"boost\": {{deprecatedBoost}} } } }");
    scored.setParameters(new StringMap(Map.of("deprecatedBoost", "2.5")));
    harness.store("urn:li:searchTemplate:boost", scored);
    assertTrue(render("urn:li:searchTemplate:boost", "orders", false).contains("\"boost\" : 2.5"));
  }

  @Test
  public void testClausesAndPropertyTermsSitInsideFunctionScore() throws Exception {
    SearchTemplateProperties properties = template("Clauses", "{ \"match_all\": {} }");
    properties.setClauses(
        """
        {
          "must": [ { "term": { "platform": "from-must" } } ],
          "filter": [ { "term": { "removed": false } } ],
          "should": [ { "term": { "env": "from-should" } } ],
          "must_not": [ { "term": { "status": "from-must-not" } } ]
        }
        """);
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    exactValue(properties);
    harness.store("urn:li:searchTemplate:clauses", properties);
    JsonNode root =
        SearchTemplateFixtures.JSON.readTree(
            render("urn:li:searchTemplate:clauses", "orders", true));
    assertTrue(root.has("function_score"));
    assertEquals(root.size(), 1);
    JsonNode bool = root.get("function_score").get("query").get("bool");
    assertNotNull(bool);
    String must = bool.get("must").toString();
    String should = bool.get("should").toString();
    String mustNot = bool.get("must_not").toString();
    assertTrue(must.contains("from-must"));
    assertFalse(should.contains("from-must"));
    assertFalse(should.contains("from-must-not"));
    assertTrue(should.contains("from-should"));
    assertTrue(mustNot.contains("from-must-not"));
    assertTrue(bool.get("filter").toString().contains("\"removed\""));
    assertTrue(should.contains(harness.property("certification.status").fieldPath()));
    assertFalse(should.contains(harness.property("certification.status").fieldPath() + ".keyword"));
  }

  /**
   * A should-only body keeps needing one of its clauses through the whole render, and an explicit
   * minimum written in the template is kept.
   */
  @Test
  public void testClauseMinimumSurvivesTheRender() throws Exception {
    String functionScore =
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }";
    SearchTemplateProperties required =
        template(
            "ShouldOnly",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    required.setClauses(
        "{ \"minimum_should_match\": 1, \"must\": [ { \"match_all\": { \"boost\": 0.0 } } ] }");
    required.setFunctionScore(functionScore);
    harness.store("urn:li:searchTemplate:shouldOnly", required);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:shouldOnly", "orders", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "1");
  }

  /** Clauses whose required should clause targets an empty field match nothing on their own. */
  @Test
  public void testPrunedRequiredClauseShouldStillRequiresAShouldClause() throws Exception {
    SearchTemplateProperties required =
        template(
            "MustOnly",
            "{ \"bool\": { \"must\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    required.setClauses(
        "{ \"minimum_should_match\": 1, \"filter\": [ { \"term\": { \"platform\": \"hive\" } } ],"
            + " \"should\": [ { \"term\": { \"\": { \"value\": \"{{unquoted}}\" } } } ] }");
    required.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    harness.store("urn:li:searchTemplate:prunedShould", required);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:prunedShould", "orders", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "1");
    assertEquals(bool.get("filter").size(), 1, bool.toString());
    assertEquals(bool.get("should").size(), 1, bool.toString());
    assertTrue(bool.get("should").get(0).has("match_none"), bool.toString());
  }

  /**
   * A pruned clause should still counts beside the body's should clauses. The body is pruned on its
   * own first, so a body clause on an empty field is dropped and does not count.
   */
  @Test
  public void testPrunedClauseShouldCountsBesideTheBodysShouldClauses() throws Exception {
    SearchTemplateProperties counted =
        template(
            "ShouldOnlyCounted",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } },"
                + " { \"term\": { \"\": { \"value\": \"{{unquoted}}\" } } } ] } }");
    counted.setClauses(
        "{ \"minimum_should_match\": 1,"
            + " \"should\": [ { \"term\": { \"\": { \"value\": \"{{unquoted}}\" } } } ] }");
    counted.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    harness.store("urn:li:searchTemplate:shouldOnlyCounted", counted);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:shouldOnlyCounted", "orders", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "1");
    assertEquals(bool.get("should").size(), 2, bool.toString());
    assertTrue(bool.get("should").get(0).has("term"), bool.toString());
    assertTrue(bool.get("should").get(1).has("match_none"), bool.toString());
  }

  /** A clauses minimum that needs a should clause the composed query lacks is rejected. */
  @Test
  public void testAClausesMinimumWithNoShouldToCountIsRejected() {
    String clauses =
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1 }";
    SearchTemplateProperties disMax =
        template(
            "NoShould",
            "{ \"dis_max\": { \"queries\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    disMax.setClauses(clauses);
    assertThrows(SearchTemplateException.class, () -> checkWritten("noShould", disMax));
    SearchTemplateProperties shouldOnly =
        template(
            "ShouldToCount",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    shouldOnly.setClauses(clauses);
    checkWritten("shouldToCount", shouldOnly);
    SearchTemplateProperties percent =
        template(
            "PercentOfNone",
            "{ \"dis_max\": { \"queries\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    percent.setClauses(
        clauses.replace("\"minimum_should_match\": 1", "\"minimum_should_match\": \"50%\""));
    checkWritten("percentOfNone", percent);
  }

  /**
   * A child that sets only clauses inherits its parent's body, so its own check accepts the minimum
   * and the merged check decides from the body it inherits.
   */
  @Test
  public void testAnInheritedShouldBodyCountsForAChildsClausesMinimum() {
    String clauses =
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1 }";
    harness.store(
        "urn:li:searchTemplate:shouldParent",
        template(
            "ShouldParent",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }"));
    SearchTemplateProperties child = template("MinimumChild", null);
    child.setParent(UrnUtils.getUrn("urn:li:searchTemplate:shouldParent"));
    child.setClauses(clauses);
    harness.store("urn:li:searchTemplate:minimumChild", child);
    SearchTemplateChecks.check(child, 1024);
    SearchTemplateChecks.checkMerged(
        harness.loader.load(harness.opContext, "urn:li:searchTemplate:minimumChild"), 1024);

    SearchTemplateProperties replaced =
        template(
            "MinimumChildDisMax",
            "{ \"dis_max\": { \"queries\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    replaced.setParent(UrnUtils.getUrn("urn:li:searchTemplate:shouldParent"));
    replaced.setClauses(clauses);
    harness.store("urn:li:searchTemplate:minimumChildDisMax", replaced);
    assertThrows(
        SearchTemplateException.class,
        () ->
            SearchTemplateChecks.checkMerged(
                harness.loader.load(harness.opContext, "urn:li:searchTemplate:minimumChildDisMax"),
                1024));
  }

  /** A clauses minimum above the composed should count is rejected, whatever form it takes. */
  @Test
  public void testAClausesMinimumAboveTheShouldCountIsRejected() {
    String oneShould =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    String disMax =
        "{ \"dis_max\": { \"queries\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    String filter = "{ \"filter\": [ { \"term\": { \"removed\": false } } ], ";
    SearchTemplateProperties two = template("TwoOfOne", oneShould);
    two.setClauses(filter + "\"minimum_should_match\": 2 }");
    assertThrows(SearchTemplateException.class, () -> checkWritten("twoOfOne", two));
    // A single aspect may inherit what it counts, so only the merged check judges the minimum.
    SearchTemplateChecks.check(two, 1024);
    SearchTemplateProperties one = template("OneOfOne", oneShould);
    one.setClauses(filter + "\"minimum_should_match\": 1 }");
    checkWritten("oneOfOne", one);
    SearchTemplateProperties conditional = template("ConditionalOfNone", disMax);
    conditional.setClauses(filter + "\"minimum_should_match\": \"-1<1\" }");
    assertThrows(
        SearchTemplateException.class, () -> checkWritten("conditionalOfNone", conditional));
    SearchTemplateProperties zero = template("ZeroOfNone", disMax);
    zero.setClauses(filter + "\"minimum_should_match\": \"2<50%\" }");
    checkWritten("zeroOfNone", zero);
  }

  /**
   * When structured-property clauses run, a clauses minimum replaces the wrapper's 1 and would
   * count those clauses too, so only 1 is accepted there; a body sets its own minimum instead.
   */
  @Test
  public void testAClausesMinimumBesidePropertyClausesMustBeOne() {
    String twoShould =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } },"
            + " { \"term\": { \"id\": \"{{unquoted}}\" } } ] } }";
    String filter = "{ \"filter\": [ { \"term\": { \"removed\": false } } ], ";
    SearchTemplateProperties two = template("TwoBesideProperties", twoShould);
    two.setClauses(filter + "\"minimum_should_match\": 2 }");
    checkWritten("twoWithoutProperties", two);
    exactValue(two);
    assertThrows(SearchTemplateException.class, () -> checkWritten("twoBesideProperties", two));
    SearchTemplateProperties one = template("OneBesideProperties", twoShould);
    one.setClauses(filter + "\"minimum_should_match\": 1 }");
    exactValue(one);
    checkWritten("oneBesideProperties", one);
  }

  /**
   * Beside structured-property clauses, a clauses minimum of 1 means the same with and without them
   * only over a should-only body bool, so any other body is rejected.
   */
  @Test
  public void testAClausesMinimumBesidePropertyClausesNeedsAShouldOnlyBody() {
    String filter = "{ \"filter\": [ { \"term\": { \"removed\": false } } ], ";
    SearchTemplateProperties disMax =
        template(
            "DisMaxBesideProperties",
            "{ \"dis_max\": { \"queries\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    disMax.setClauses(
        filter
            + "\"should\": [ { \"term\": { \"id\": \"{{unquoted}}\" } } ],"
            + " \"minimum_should_match\": 1 }");
    exactValue(disMax);
    assertThrows(
        SearchTemplateException.class, () -> checkWritten("disMaxBesideProperties", disMax));
    SearchTemplateProperties ownMinimum =
        template(
            "OwnMinimumBesideProperties",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } },"
                + " { \"term\": { \"id\": \"{{unquoted}}\" } } ], \"minimum_should_match\": 2 } }");
    ownMinimum.setClauses(filter + "\"minimum_should_match\": 1 }");
    exactValue(ownMinimum);
    assertThrows(
        SearchTemplateException.class,
        () -> checkWritten("ownMinimumBesideProperties", ownMinimum));
    SearchTemplateProperties mustNot =
        template(
            "MustNotBesideProperties",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ],"
                + " \"must_not\": [ { \"term\": { \"removed\": true } } ] } }");
    mustNot.setClauses(filter + "\"minimum_should_match\": 1 }");
    exactValue(mustNot);
    assertThrows(
        SearchTemplateException.class, () -> checkWritten("mustNotBesideProperties", mustNot));
  }

  /**
   * Under a clauses minimum, a should-only body whose every should clause is pruned leaves the
   * count whole when no structured-property clauses wrap it, so the clauses' should clauses alone
   * meet the minimum.
   */
  @Test
  public void testAPrunedShouldOnlyBodyKeepsTheClausesShouldUnderAMinimum() throws Exception {
    String certification = "urn:li:structuredProperty:certification.status";
    SearchTemplateProperties properties =
        template(
            "PrunedShouldOnlyBody",
            ("{ \"bool\": { \"should\": [ { \"match\": { \"{{%s}}.text\":"
                    + " { \"query\": \"{{query}}\" } } } ] } }")
                .formatted(certification));
    properties.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1,"
            + " \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] }");
    SearchFieldOverrides fields = new SearchFieldOverrides();
    fields.setRemove(new StringArray(certification));
    properties.setFields(fields);
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    harness.store("urn:li:searchTemplate:prunedShouldOnlyBody", properties);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:prunedShouldOnlyBody", "gold", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertNull(bool.get("must"), bool.toString());
    assertEquals(bool.get("minimum_should_match").asText(), "1");
    assertEquals(bool.get("filter").size(), 1, bool.toString());
    assertEquals(bool.get("should").size(), 1, bool.toString());
    assertTrue(bool.get("should").get(0).toString().contains("\"urn\""), bool.toString());
  }

  /**
   * An emptied body is judged as JSON, so a clause left on a blank field name does not fail the
   * search. The clauses' should clauses must then meet the minimum alone, and the body's own
   * minimum, which the clauses minimum replaces, does not stop them. The minimum keeps requiring
   * what it required of the query the template wrote, three clauses here: "100%" of the two that
   * remain would require only those two, so it requires three and matches nothing, while "50%" of
   * three requires one, as it did.
   */
  @Test
  public void testAnEmptiedShouldBodyKeepsTheWrittenRequirement() throws Exception {
    for (Map.Entry<String, String> minimum : Map.of("\"100%\"", "3", "\"50%\"", "50%").entrySet()) {
      String name = "emptiedShouldBody" + minimum.getValue().replace("%", "Percent");
      SearchTemplateProperties properties =
          template(
              name,
              "{ \"bool\": { \"should\": [ { \"term\": { \"\": { \"value\": \"{{unquoted}}\" } } } ],"
                  + " \"minimum_should_match\": 2 } }");
      properties.setClauses(
          "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": "
              + minimum.getKey()
              + ", \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } },"
              + " { \"term\": { \"id\": \"{{unquoted}}\" } } ] }");
      properties.setFunctionScore(
          "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
      harness.store("urn:li:searchTemplate:" + name, properties);
      JsonNode bool =
          SearchTemplateFixtures.JSON
              .readTree(render("urn:li:searchTemplate:" + name, "orders", true))
              .get("function_score")
              .get("query")
              .get("bool");
      assertNull(bool.get("must"), bool.toString());
      assertEquals(bool.get("minimum_should_match").asText(), minimum.getValue(), bool.toString());
      assertEquals(bool.get("should").size(), 2, bool.toString());
      assertFalse(bool.get("should").toString().contains("match_none"), bool.toString());
    }
  }

  /**
   * Pruning leaves fewer should clauses, and a percentage, negative or conditional minimum computed
   * over fewer would require fewer, down to none, so the should clauses would turn optional beside
   * the filter and the search would match every document the filter allows, for any text. The
   * minimum keeps requiring what it required of the query the template wrote, and one written as
   * none stays none.
   */
  @Test
  public void testPruningKeepsTheWrittenRequirement() throws Exception {
    String blank = "{ \"term\": { \"\": { \"value\": \"{{unquoted}}\" } } }";
    String urn = "{ \"term\": { \"urn\": \"{{unquoted}}\" } }";
    String emptied = "{ \"bool\": { \"should\": [ " + blank + " ] } }";
    String partial = "{ \"bool\": { \"should\": [ " + urn + ", " + blank + ", " + blank + " ] } }";
    String id = "{ \"term\": { \"id\": \"{{unquoted}}\" } }";
    Map<String, List<String>> cases =
        Map.of(
            "emptiedHalf", List.of(emptied, "\"50%\"", urn, "1"),
            "emptiedLessOne", List.of(emptied, "\"-1\"", urn, "1"),
            "partialThird", List.of(partial, "\"34%\"", id, "1"),
            "partialTwoThirds",
                List.of(
                    "{ \"bool\": { \"should\": [ " + urn + ", " + blank + " ] } }",
                    "\"67%\"",
                    id,
                    "2"),
            "emptiedNone", List.of(emptied, "0", urn, "0"),
            "renderedEmpty", List.of("{ \"bool\": { \"should\": [ ] } }", "1", urn, "1"));
    for (Map.Entry<String, List<String>> entry : cases.entrySet()) {
      List<String> c = entry.getValue();
      SearchTemplateProperties properties = template(entry.getKey(), c.get(0));
      properties.setClauses(
          "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": "
              + c.get(1)
              + ", \"should\": [ "
              + c.get(2)
              + " ] }");
      properties.setFunctionScore(
          "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
      harness.store("urn:li:searchTemplate:" + entry.getKey(), properties);
      JsonNode bool =
          SearchTemplateFixtures.JSON
              .readTree(render("urn:li:searchTemplate:" + entry.getKey(), "orders", true))
              .get("function_score")
              .get("query")
              .get("bool");
      assertNull(bool.get("must"), entry.getKey() + " " + bool);
      assertTrue(
          bool.get("should").toString().contains(c.get(2).contains("urn") ? "urn" : "\"id\""),
          entry.getKey() + " " + bool);
      assertEquals(
          bool.get("minimum_should_match").asText(), c.get(3), entry.getKey() + " " + bool);
    }
  }

  /**
   * A body written as one query stays required under a clauses minimum, even when the search folds
   * it into a bool: a case-insensitive wildcard becomes one for text with an upper-case letter. The
   * clauses merge into a bool around it, as for any body that is not a bool, so a minimum that
   * computes to none over their own should clause leaves the wildcard required instead of optional
   * beside the filter.
   */
  @Test
  public void testAFoldedWildcardBodyStaysRequiredUnderAClausesMinimum() throws Exception {
    for (String minimum : List.of("0", "\"50%\"", "\"-1\"")) {
      String name = "foldedWildcard" + Math.abs(minimum.hashCode());
      SearchTemplateProperties properties =
          template(
              name,
              "{ \"wildcard\": { \"name\": { \"value\": \"{{unquoted}}*\","
                  + " \"case_insensitive\": true } } }");
      properties.setClauses(
          "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": "
              + minimum
              + ", \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] }");
      properties.setFunctionScore(
          "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
      harness.store("urn:li:searchTemplate:" + name, properties);
      JsonNode bool =
          SearchTemplateFixtures.JSON
              .readTree(render("urn:li:searchTemplate:" + name, "Foo", true))
              .get("function_score")
              .get("query")
              .get("bool");
      assertNotNull(bool.get("must"), minimum + " " + bool);
      assertTrue(bool.get("must").toString().contains("wildcard"), minimum + " " + bool);
      assertEquals(bool.get("should").size(), 1, minimum + " " + bool);
    }
  }

  /**
   * Under a clauses minimum, a case-insensitive wildcard in the body's should list stays one clause
   * when the search folds it for text with an upper-case letter: the written and lowercase patterns
   * share its place, so the minimum counts it once and the two patterns cannot meet it together
   * without the template's other should clauses.
   */
  @Test
  public void testAFoldedWildcardInTheBodysShouldListCountsOnce() throws Exception {
    SearchTemplateProperties properties =
        template(
            "FoldedWildcardShould",
            "{ \"bool\": { \"should\": [ { \"wildcard\": { \"name\": { \"value\":"
                + " \"*{{unquoted}}*\", \"case_insensitive\": true } } },"
                + " { \"term\": { \"platform\": \"hive\" } } ] } }");
    properties.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 2,"
            + " \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] }");
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    harness.store("urn:li:searchTemplate:foldedWildcardShould", properties);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:foldedWildcardShould", "Foo", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "2", bool.toString());
    assertEquals(bool.get("should").size(), 3, bool.toString());
    JsonNode folded = bool.get("should").get(0).get("bool");
    assertNotNull(folded, bool.toString());
    assertEquals(folded.get("should").size(), 2, bool.toString());
  }

  /**
   * Only the body's should list, which the clauses minimum counts, keeps a folded wildcard as one
   * clause. A must list keeps the fold every search uses, the lowercase pattern beside the written
   * one, so a clauses minimum changes nothing there.
   */
  @Test
  public void testAFoldedWildcardInTheBodysMustListFoldsAsEverySearchDoes() throws Exception {
    SearchTemplateProperties properties =
        template(
            "FoldedWildcardMust",
            "{ \"bool\": { \"must\": [ { \"wildcard\": { \"name\": { \"value\":"
                + " \"*{{unquoted}}*\", \"case_insensitive\": true } } } ],"
                + " \"should\": [ { \"term\": { \"platform\": \"hive\" } } ] } }");
    properties.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1,"
            + " \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] }");
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    harness.store("urn:li:searchTemplate:foldedWildcardMust", properties);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:foldedWildcardMust", "Foo", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("must").size(), 2, bool.toString());
    assertTrue(bool.get("must").get(0).has("wildcard"), bool.toString());
    assertTrue(bool.get("must").get(1).has("wildcard"), bool.toString());
    assertEquals(bool.get("should").size(), 2, bool.toString());
  }

  /**
   * Beside structured-property clauses the body stays one should of the wrapper, parsed as every
   * search parses it, so its own percentage minimum counts both folded patterns of a wildcard, as
   * it always did, and still requires one of them.
   */
  @Test
  public void testABodyBesidePropertyClausesKeepsTheFoldEverySearchUses() throws Exception {
    SearchTemplateProperties properties =
        template(
            "FoldedBesideProperties",
            "{ \"bool\": { \"should\": [ { \"wildcard\": { \"name\": { \"value\":"
                + " \"*{{unquoted}}*\", \"case_insensitive\": true } } } ],"
                + " \"filter\": [ { \"term\": { \"removed\": false } } ],"
                + " \"minimum_should_match\": \"50%\" } }");
    properties.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1 }");
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    exactValue(properties);
    harness.store("urn:li:searchTemplate:foldedBesideProperties", properties);
    JsonNode wrapper =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:foldedBesideProperties", "Foo", true))
            .get("function_score")
            .get("query")
            .get("bool");
    JsonNode body = wrapper.get("should").get(0).get("bool");
    assertNotNull(body, wrapper.toString());
    assertEquals(body.get("should").size(), 2, wrapper.toString());
    assertEquals(body.get("minimum_should_match").asText(), "50%", wrapper.toString());
  }

  /**
   * Beside structured-property clauses a clauses minimum replaces the wrapper's 1, and a write
   * accepts only 1 there. A minimum stored before that check that computes to none keeps the
   * wrapper requiring one of its should clauses, so the body and the property clauses do not turn
   * optional beside the filter.
   */
  @Test
  public void testAPropertyWrapperKeepsRequiringOneUnderAStoredZeroMinimum() throws Exception {
    SearchTemplateProperties properties =
        template(
            "PropertyZeroMinimum",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    properties.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 0 }");
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    exactValue(properties);
    harness.store("urn:li:searchTemplate:propertyZeroMinimum", properties);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:propertyZeroMinimum", "orders", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "1", bool.toString());
    assertTrue(
        bool.get("should")
            .toString()
            .contains(harness.property("certification.status").fieldPath()),
        bool.toString());
  }

  /**
   * An emptied should-only body searches nothing when the clauses have no should clause of their
   * own that can match, or when structured-property clauses wrap it: an empty bool would match
   * every document.
   */
  @Test
  public void testAnEmptiedShouldBodyStillMatchesNothingOnItsOwn() throws Exception {
    String body =
        "{ \"bool\": { \"should\": [ { \"term\": { \"\": { \"value\": \"{{unquoted}}\" } } } ] } }";
    String functionScore =
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }";
    SearchTemplateProperties minimumOnly = template("EmptiedMinimumOnly", body);
    minimumOnly.setClauses("{ \"minimum_should_match\": 1 }");
    minimumOnly.setFunctionScore(functionScore);
    harness.store("urn:li:searchTemplate:emptiedMinimumOnly", minimumOnly);
    String rendered = render("urn:li:searchTemplate:emptiedMinimumOnly", "orders", true);
    assertTrue(rendered.contains("match_none"), rendered);
    assertFalse(rendered.contains("match_all"), rendered);

    // Every should clause of the clauses was pruned too, so no clause reads the text: a 50%
    // minimum over what is left would require none and admit every document the filter allows.
    SearchTemplateProperties nothingLeft = template("EmptiedNothingLeft", body);
    nothingLeft.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": \"50%\","
            + " \"should\": [ { \"term\": { \"\": { \"value\": \"{{unquoted}}\" } } } ] }");
    nothingLeft.setFunctionScore(functionScore);
    harness.store("urn:li:searchTemplate:emptiedNothingLeft", nothingLeft);
    JsonNode required =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:emptiedNothingLeft", "orders", true))
            .get("function_score")
            .get("query")
            .get("bool")
            .get("must");
    assertNotNull(required, "the emptied body is not required");
    assertTrue(required.toString().contains("match_none"), required.toString());

    SearchTemplateProperties wrapped = template("EmptiedBesideProperties", body);
    wrapped.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1,"
            + " \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] }");
    wrapped.setFunctionScore(functionScore);
    exactValue(wrapped);
    harness.store("urn:li:searchTemplate:emptiedBesideProperties", wrapped);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:emptiedBesideProperties", "orders", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "1");
    for (JsonNode clause : bool.get("should")) {
      assertFalse(clause.has("bool") && clause.get("bool").isEmpty(), "an empty bool: " + bool);
    }
    assertTrue(bool.get("should").get(0).has("match_none"), bool.toString());
  }

  /**
   * A search puts the template's parameters over the computed shape flags, so the write check does
   * too: a should clause that a parameter keeps on is counted.
   */
  @Test
  public void testTheWriteCheckCountsShouldClausesTheParametersKeep() {
    SearchTemplateProperties properties =
        template(
            "ParameterKeepsShould",
            "{ \"bool\": { \"should\": [ {{^longQuery}}{ \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + "{{/longQuery}} ] } }");
    properties.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1 }");
    properties.setParameters(new StringMap(Map.of("longQuery", "")));
    checkWritten("parameterKeepsShould", properties);
    properties.removeParameters();
    assertThrows(
        SearchTemplateException.class, () -> checkWritten("noParameterKeepsShould", properties));
  }

  /**
   * A search sets the viewer and flags keys after the template's parameters, so a parameter named
   * after one cannot hide a section from the write check that a search still renders.
   */
  @Test
  public void testParametersCannotHideASectionTheViewerKeyRenders() {
    for (String key : List.of("viewerUrn", "flags")) {
      SearchTemplateProperties properties =
          template(
              "Hidden " + key,
              "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                  + " {{#"
                  + key
                  + "}}, { \"script\": { \"script\": { \"source\": \"1\" } } }{{/"
                  + key
                  + "}} ] } }");
      properties.setParameters(new StringMap(Map.of(key, "")));
      SearchTemplateException rejected =
          expectThrows(
              SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 1024));
      assertTrue(rejected.getMessage().contains("script"), key + ": " + rejected.getMessage());
    }
  }

  /**
   * A search puts the query fragments over the template's parameters for every section, so a
   * parameter named after a fragment cannot hide a clauses section that every search renders.
   */
  @Test
  public void testParametersCannotHideASectionAFragmentRenders() {
    SearchTemplateProperties properties = template("FragmentSection", HOLE_QUERY);
    properties.setQueryFragments(
        new StringMap(Map.of("extraDisMaxQueries", "{ \"term\": { \"label\": \"x\" } }")));
    properties.setClauses(
        "{ \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } {{#extraDisMaxQueries}},"
            + " { \"script\": { \"script\": { \"source\": \"1\" } } }{{/extraDisMaxQueries}} ] }");
    properties.setParameters(new StringMap(Map.of("extraDisMaxQueries", "")));
    SearchTemplateException rejected =
        expectThrows(
            SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 1024));
    assertTrue(rejected.getMessage().contains("script"), rejected.getMessage());
  }

  /** Clauses that are not one JSON object are rejected, since the merge would ignore them. */
  @Test
  public void testClausesThatAreNotAnObjectAreRejected() {
    for (String clauses : List.of("[]", "\"x\"")) {
      SearchTemplateProperties properties =
          template(
              "NotAnObject",
              "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
      properties.setClauses(clauses);
      assertThrows(
          clauses,
          SearchTemplateException.class,
          () -> SearchTemplateChecks.check(properties, 1024));
    }
  }

  /**
   * A search that composes a clauses minimum above its should count is counted, each time; one
   * whose body sets that minimum is not, because its clauses set none.
   */
  @Test
  public void testASearchCountsOnlyAnUnmatchableClausesMinimum() {
    String oneShould = "\"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ]";
    SearchTemplateProperties clausesMinimum =
        template("ClausesMinimum", "{ \"bool\": { " + oneShould + " } }");
    clausesMinimum.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 2 }");
    harness.store("urn:li:searchTemplate:clausesMinimum", clausesMinimum);
    SearchTemplateProperties bodyMinimum =
        template("BodyMinimum", "{ \"bool\": { " + oneShould + ", \"minimum_should_match\": 2 } }");
    bodyMinimum.setClauses("{ \"filter\": [ { \"term\": { \"removed\": false } } ] }");
    harness.store("urn:li:searchTemplate:bodyMinimum", bodyMinimum);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    OperationContext metered =
        harness.opContext.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.TEST.toBuilder()
                    .metricUtils(MetricUtils.builder().registry(registry).build())
                    .build())
            .build(harness.opContext.getSessionActorContext(), false);

    renderWith(metered, "urn:li:searchTemplate:bodyMinimum");
    assertNull(registry.find(SearchTemplateMetrics.UNMATCHABLE_MINIMUM).counter());
    renderWith(metered, "urn:li:searchTemplate:clausesMinimum");
    renderWith(metered, "urn:li:searchTemplate:clausesMinimum");
    assertEquals(registry.find(SearchTemplateMetrics.UNMATCHABLE_MINIMUM).counter().count(), 2.0);
  }

  /** A clauses key the merge does not read is rejected, so a misspelled minimum does not vanish. */
  @Test
  public void testAnUnknownClausesKeyIsRejected() {
    String oneShould =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    for (String key : List.of("minimumShouldMatch", "boost")) {
      SearchTemplateProperties properties = template("Unknown " + key, oneShould);
      properties.setClauses(
          "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"" + key + "\": 1 }");
      assertThrows(
          key, SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 1024));
    }
  }

  /** With structured-property clauses, a clauses minimum replaces the property wrapper's 1. */
  @Test
  public void testAClausesMinimumReplacesThePropertyWrappersOne() throws Exception {
    SearchTemplateProperties properties =
        template(
            "PropertyMinimum",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    properties.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 2 }");
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    exactValue(properties);
    harness.store("urn:li:searchTemplate:propertyMinimum", properties);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:propertyMinimum", "orders", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "2");
    assertEquals(bool.get("filter").size(), 1, bool.toString());
    assertTrue(
        bool.get("should")
            .toString()
            .contains(harness.property("certification.status").fieldPath()),
        bool.toString());
  }

  /** A clauses should on a removed field stays match_none through the merged query's pruning. */
  @Test
  public void testARemovedFieldsClausesShouldStaysMatchNone() throws Exception {
    String certification = "urn:li:structuredProperty:certification.status";
    SearchTemplateProperties properties =
        template(
            "RemovedClause",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }");
    properties.setClauses(
        ("{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1,"
                + " \"should\": [ { \"match\": { \"{{%s}}.text\": { \"query\": \"{{query}}\" } } } ] }")
            .formatted(certification));
    SearchFieldOverrides fields = new SearchFieldOverrides();
    fields.setRemove(new StringArray(certification));
    properties.setFields(fields);
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    harness.store("urn:li:searchTemplate:removedClause", properties);
    JsonNode bool =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:removedClause", "gold", true))
            .get("function_score")
            .get("query")
            .get("bool");
    assertEquals(bool.get("minimum_should_match").asText(), "1");
    assertEquals(bool.get("filter").size(), 1, bool.toString());
    assertTrue(bool.get("should").toString().contains("match_none"), bool.toString());
    assertFalse(
        bool.toString().contains(harness.property("certification.status").fieldPath()),
        bool.toString());
  }

  @Test
  public void testBoostListRendersOneWeightAndCannotBeSpoofed() {
    SearchTemplateProperties weighted = template("Viewer", "{ \"match_all\": {} }");
    SearchTemplateBoost viewer = new SearchTemplateBoost();
    viewer.setField("urn");
    viewer.setValues(SearchTemplateViewer.URN);
    viewer.setWeight(2.5);
    weighted.setBoosts(new SearchTemplateBoostArray(viewer));
    harness.store("urn:li:searchTemplate:viewer", weighted);
    String rendered = render("urn:li:searchTemplate:viewer", "orders", false);
    assertTrue(rendered.contains("\"weight\" : 2.5"));
    assertTrue(rendered.contains("\"terms\""));
    assertTrue(rendered.contains(SearchTemplateViewer.urn(harness.opContext)));

    SearchTemplateProperties empty = template("Domains", "{ \"match_all\": {} }");
    SearchTemplateBoost domains = new SearchTemplateBoost();
    domains.setField("domains");
    domains.setValues(SearchTemplateViewer.DOMAIN_LIST);
    domains.setWeight(1.5);
    empty.setBoosts(new SearchTemplateBoostArray(domains));
    empty.setParameters(
        new StringMap(Map.of(SearchTemplateViewer.DOMAIN_LIST, "[\"urn:li:domain:spoof\"]")));
    harness.store("urn:li:searchTemplate:domains", empty);
    String spoofed = render("urn:li:searchTemplate:domains", "orders", false);
    assertFalse(spoofed.contains("spoof"));
    assertFalse(spoofed.contains("1.5"));
    assertFalse(spoofed.contains("\"terms\""));
  }

  @Test
  public void testFieldAddAndReplacePlaceValueTerms() {
    SearchFieldBoost add = new SearchFieldBoost();
    add.setFieldName(harness.property("hidden.label").urn());
    add.setBoost(6.0f);
    SearchFieldOverrides added = new SearchFieldOverrides();
    added.setAdd(new SearchFieldBoostArray(add));
    SearchTemplateProperties addTemplate = template("Add", "{ \"match_all\": {} }");
    addTemplate.setFields(added);
    exactValue(addTemplate);
    harness.store("urn:li:searchTemplate:add", addTemplate);
    String withAdd = render("urn:li:searchTemplate:add", "orders", true);
    assertTrue(withAdd.contains(harness.property("hidden.label").fieldPath()));
    assertFalse(withAdd.contains(harness.property("hidden.label").fieldPath() + ".keyword"));
    assertTrue(withAdd.contains("\"boost\" : 6.0"));

    SearchFieldBoost only = new SearchFieldBoost();
    only.setFieldName(harness.property("certification.status").urn());
    only.setBoost(3.0f);
    SearchFieldOverrides replace = new SearchFieldOverrides();
    replace.setReplace(new SearchFieldBoostArray(only));
    SearchTemplateProperties replaceTemplate = template("Replace", "{ \"match_all\": {} }");
    replaceTemplate.setFields(replace);
    exactValue(replaceTemplate);
    harness.store("urn:li:searchTemplate:replace", replaceTemplate);
    String replaced = render("urn:li:searchTemplate:replace", "orders", true);
    assertTrue(replaced.contains(harness.property("certification.status").fieldPath()));
    assertFalse(
        replaced.contains(harness.property("certification.status").fieldPath() + ".keyword"));
    assertFalse(replaced.contains(harness.property("summary.notes").fieldPath()));
    assertFalse(replaced.contains(harness.property("owner.ref").fieldPath()));
    assertFalse(replaced.contains(harness.property("contract.id").fieldPath()));
    assertFalse(replaced.contains(harness.property("hidden.label").fieldPath()));
  }

  @Test
  public void testHighlightReplaceAndAggregationClamp() {
    SearchTemplateProperties properties = template("Facets", "{ \"match_all\": {} }");
    HighlightFieldOverrides highlights = new HighlightFieldOverrides();
    highlights.setReplace(new StringArray("glossaryTerm"));
    properties.setHighlightFields(highlights);
    properties.setAggregations(
        "{ \"templateFacet\": { \"terms\": { \"field\": \"platform.keyword\", \"size\": 500 } } }");
    harness.store("urn:li:searchTemplate:facets", properties);
    OperationContext bound =
        harness
            .opContext
            .withResolvedSearchTemplate(
                new ResolvedSearchTemplate("urn:li:searchTemplate:facets", 1L, "fulltext", null))
            .withSearchFlags(flags -> flags.setMaxAggValues(200));
    SearchRequest request = request(bound, harness.elastic());
    assertNull(request.source().highlighter());
    TermsAggregationBuilder facet =
        request.source().aggregations().getAggregatorFactories().stream()
            .filter(aggregation -> "templateFacet".equals(aggregation.getName()))
            .map(TermsAggregationBuilder.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(facet.size(), 50);
  }

  @Test
  public void testScrollKeepsTemplateSortAndDropsRescoreAndKnn() {
    SearchTemplateProperties sorted = template("Sorted", "{ \"match_all\": {} }");
    sorted.setSort("[ { \"name\": { \"order\": \"asc\" } } ]");
    harness.store("urn:li:searchTemplate:sorted", sorted);
    SearchRequest request = scrollRequest("urn:li:searchTemplate:sorted");
    assertTrue(
        request.source().sorts().stream()
            .anyMatch(
                sort ->
                    sort instanceof FieldSortBuilder field && "name".equals(field.getFieldName())));
    assertTrue(request.source().rescores() == null || request.source().rescores().isEmpty());

    SearchTemplateProperties rescored = template("Rescored", "{ \"match_all\": {} }");
    rescored.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} }, \"query_weight\": 1.0, \"rescore_query_weight\": 1.0 } }");
    harness.store("urn:li:searchTemplate:rescored", rescored);
    SearchRequest withoutRescore = scrollRequest("urn:li:searchTemplate:rescored");
    assertTrue(
        withoutRescore.source().rescores() == null || withoutRescore.source().rescores().isEmpty());
    assertFalse(withoutRescore.source().toString().contains("embeddings"));

    SearchTemplateProperties knn = template("Knn", "{ \"match_all\": {} }");
    knn.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    harness.store(SEARCH_TEMPLATE_FULLTEXT_URN, knn);
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            harness.elastic(),
            null,
            harness.loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    OperationContext scrolled = coordinator.bind(harness.opContext, "customer orders", true);
    assertNotNull(scrolled.getSearchContext().getResolvedSearchTemplate());
    assertFalse(scrolled.getSearchContext().getResolvedSearchTemplate().isKnnApplied());
  }

  @Test
  public void testSupportedRankingAndKeywordRetrievalRender() {
    SearchTemplateProperties properties =
        template("Keyword", "{ \"term\": { \"name.keyword\": \"orders\" } }");
    SearchTemplateRanking ranking = new SearchTemplateRanking();
    ranking.setPreset("none");
    ranking.setWindowSizer("fixed");
    properties.setRanking(ranking);
    SearchTemplateRetrieval retrieval = new SearchTemplateRetrieval();
    retrieval.setMode("keyword");
    properties.setRetrieval(retrieval);
    SearchTemplateChecks.check(properties, 1024);
    harness.store(SEARCH_TEMPLATE_FULLTEXT_URN, properties);
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            harness.elastic(),
            null,
            harness.loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    OperationContext bound = coordinator.bind(harness.opContext, "customer orders");
    assertNotNull(bound.getSearchContext().getResolvedSearchTemplate());
    assertTrue(
        new SearchV3QueryBuilder(harness.loader, new SearchConfiguration(), null)
            .render(bound, List.of(TestEntitySpecBuilder.getSpec()), "customer orders", true)
            .toString()
            .contains("orders"));
  }

  @Test
  public void testUnsetHoleIsAbsentFromFulltext() {
    harness.installShippedTemplates();
    String rendered = render(SEARCH_TEMPLATE_FULLTEXT_URN, "customer orders", true);
    assertFalse(rendered.contains("extraDisMaxQueries"), rendered);
  }

  @Test
  public void testFilledHoleJoinsFulltextDisMaxAtTheFragmentBoost() throws Exception {
    harness.installShippedTemplates();
    String certification = "urn:li:structuredProperty:certification.status";
    String path = harness.property("certification.status").fieldPath();
    SearchTemplateProperties child = template("Business name", null);
    child.setParent(UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN));
    child.setQueryFragments(
        new StringMap(
            Map.of(
                "extraDisMaxQueries",
                """
                {
                  "constant_score": {
                    "_name": "exact",
                    "boost": 1000,
                    "filter": {
                      "term": {
                        "{{%s}}.keyword": {
                          "value": "{{unquoted}}",
                          "case_insensitive": true
                        }
                      }
                    }
                  }
                }
                """
                    .formatted(certification))));
    SearchFieldBoost added = new SearchFieldBoost();
    added.setFieldName(certification);
    added.setBoost(4.0);
    SearchFieldOverrides fields = new SearchFieldOverrides();
    fields.setAdd(new SearchFieldBoostArray(added));
    child.setFields(fields);
    harness.store("urn:li:searchTemplate:businessName", child);
    String rendered = render("urn:li:searchTemplate:businessName", "customer orders", true);
    assertFalse(rendered.contains(certification), rendered);
    assertEquals(
        constantScoreBoost(SearchTemplateFixtures.JSON.readTree(rendered), path), 1000.0, rendered);
    assertTrue(rendered.contains("\"value\" : \"customer orders\""), rendered);
  }

  @Test
  public void testHoleAcceptsSeveralBranchesAndDropsAnEmptyFragment() {
    SearchTemplateProperties parent = template("Parent", HOLE_QUERY);
    parent.setQueryFragments(
        new StringMap(
            Map.of("extraDisMaxQueries", "{ \"term\": { \"label\": \"from-parent\" } }")));
    harness.store("urn:li:searchTemplate:holeParent", parent);

    SearchTemplateProperties several = template("Several", null);
    several.setParent(UrnUtils.getUrn("urn:li:searchTemplate:holeParent"));
    several.setQueryFragments(
        new StringMap(
            Map.of(
                "extraDisMaxQueries",
                "{ \"term\": { \"a\": \"one\" } }, { \"term\": { \"b\": \"two\" } }")));
    harness.store("urn:li:searchTemplate:several", several);
    String branches = render("urn:li:searchTemplate:several", "orders", false);
    assertTrue(branches.contains("\"one\""), branches);
    assertTrue(branches.contains("\"two\""), branches);
    assertTrue(branches.contains("from-parent"), branches);

    SearchTemplateProperties dropped = template("Dropped", null);
    dropped.setParent(UrnUtils.getUrn("urn:li:searchTemplate:holeParent"));
    dropped.setQueryFragments(new StringMap(Map.of("extraDisMaxQueries", "")));
    harness.store("urn:li:searchTemplate:dropped", dropped);
    String empty = render("urn:li:searchTemplate:dropped", "orders", false);
    assertFalse(empty.contains("from-parent"), empty);
    assertTrue(empty.contains("match_all"), empty);
  }

  @Test
  public void testHoleJoinsFragmentsDownTheParentChain() throws Exception {
    SearchTemplateProperties root = template("Root", HOLE_QUERY);
    root.setQueryFragments(
        new StringMap(Map.of("extraDisMaxQueries", "{ \"term\": { \"label\": \"from-root\" } }")));
    harness.store("urn:li:searchTemplate:holeRoot", root);

    SearchTemplateProperties child = template("Child", null);
    child.setParent(UrnUtils.getUrn("urn:li:searchTemplate:holeRoot"));
    child.setQueryFragments(
        new StringMap(Map.of("extraDisMaxQueries", "{ \"term\": { \"label\": \"from-child\" } }")));
    harness.store("urn:li:searchTemplate:holeChild", child);

    SearchTemplateProperties grandchild = template("Grandchild", null);
    grandchild.setParent(UrnUtils.getUrn("urn:li:searchTemplate:holeChild"));
    grandchild.setQueryFragments(
        new StringMap(
            Map.of("extraDisMaxQueries", "{ \"term\": { \"label\": \"from-grandchild\" } }")));
    harness.store("urn:li:searchTemplate:holeGrandchild", grandchild);

    JsonNode queries =
        SearchTemplateFixtures.JSON
            .readTree(render("urn:li:searchTemplate:holeGrandchild", "orders", false))
            .get("dis_max")
            .get("queries");
    assertEquals(queries.size(), 4);
    assertEquals(termValue(queries.get(1), "label"), "from-root");
    assertEquals(termValue(queries.get(2), "label"), "from-child");
    assertEquals(termValue(queries.get(3), "label"), "from-grandchild");
  }

  @Test
  public void testFragmentsDoNotSeeEachOther() throws Exception {
    SearchTemplateProperties parent =
        template(
            "Two holes",
            """
            {
              "bool": {
                "should": [
                  { "match_all": {} }
                  {{#first}}
                  ,{{&first}}
                  {{/first}}
                  {{#second}}
                  ,{{&second}}
                  {{/second}}
                ]
              }
            }
            """);
    parent.setQueryFragments(
        new StringMap(
            Map.of(
                "first",
                "{ \"term\": { \"a\": \"{{unquoted}}\" } }",
                "second",
                "{ \"term\": { \"b\": \"{{first}}\" } }")));
    harness.store("urn:li:searchTemplate:twoHoles", parent);
    String rendered = render("urn:li:searchTemplate:twoHoles", "orders", false);
    JsonNode root = SearchTemplateFixtures.JSON.readTree(rendered);
    assertEquals(termValue(root, "a"), "orders", rendered);
    assertEquals(termValue(root, "b"), "", rendered);
  }

  @Test
  public void testRenderFailsWhenAFilledHoleIsMissing() {
    SearchTemplateProperties properties = template("Missing", "{ \"match_all\": {} }");
    properties.setQueryFragments(
        new StringMap(Map.of("extraDisMaxQueries", "{ \"match_all\": {} }")));
    harness.store("urn:li:searchTemplate:missingHole", properties);
    assertThrows(
        SearchTemplateException.class,
        () -> render("urn:li:searchTemplate:missingHole", "orders", false));
  }

  @Test
  public void testBodyReferenceRendersAnalyzedPath() {
    String certification = "urn:li:structuredProperty:certification.status";
    String path = harness.property("certification.status").fieldPath();
    SearchTemplateProperties properties =
        template(
            "Analyzed path",
            "{ \"match\": { \"{{" + certification + "}}.text\": { \"query\": \"{{query}}\" } } }");
    harness.store("urn:li:searchTemplate:analyzedPath", properties);
    String rendered = render("urn:li:searchTemplate:analyzedPath", "gold", true);
    assertTrue(rendered.contains(path + ".text"), rendered);
    assertFalse(rendered.contains(certification), rendered);
  }

  @Test
  public void testRemovingFieldStripsBodyClauses() {
    String certification = "urn:li:structuredProperty:certification.status";
    String path = harness.property("certification.status").fieldPath();
    SearchTemplateProperties properties =
        template(
            "Strip removed",
            """
            {
              "bool": {
                "should": [
                  { "term": { "{{%s}}.keyword": { "value": "{{query}}" } } },
                  {
                    "simple_query_string": {
                      "query": "{{query}}",
                      "fields": ["{{%s}}.text^3", "name.text^10"]
                    }
                  }
                ]
              }
            }
            """
                .formatted(certification, certification));
    SearchFieldOverrides fields = new SearchFieldOverrides();
    fields.setRemove(new StringArray(certification));
    properties.setFields(fields);
    harness.store("urn:li:searchTemplate:stripRemoved", properties);
    String rendered = render("urn:li:searchTemplate:stripRemoved", "gold", true);
    assertFalse(rendered.contains(path), rendered);
    assertTrue(rendered.contains("name.text^10") || rendered.contains("name.text"), rendered);
  }

  @Test
  public void testOverrideChangesListAndValueTermNotNameAndValueWeight() {
    harness.installShippedTemplates();
    String certification = "urn:li:structuredProperty:certification.status";
    SearchTemplateProperties weighted = template("Override weight", null);
    weighted.setParent(UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN));
    StructuredPropertyQuery section = new StructuredPropertyQuery();
    StructuredPropertyClause nameAndValue = new StructuredPropertyClause();
    nameAndValue.setWeight(8.0f);
    section.setNameAndValue(nameAndValue);
    weighted.setStructuredPropertyQuery(section);
    SearchFieldBoost boost = new SearchFieldBoost();
    boost.setFieldName(certification);
    boost.setBoost(9.0);
    SearchFieldOverrides override = new SearchFieldOverrides();
    override.setOverride(new SearchFieldBoostArray(boost));
    weighted.setFields(override);
    harness.store("urn:li:searchTemplate:overrideWeight", weighted);
    String mixed =
        render("urn:li:searchTemplate:overrideWeight", "certification status gold", true);
    assertTrue(mixed.contains(harness.property("certification.status").fieldPath() + ".text^9"));
    assertTrue(mixed.contains("\"boost\" : 9.0"));
    assertTrue(mixed.contains("\"boost\" : 8.0"));
    assertTrue(
        mixed.contains(
            "\"_name\" : \""
                + SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.NAME_AND_VALUE)
                + "\""));
    assertFalse(mixed.contains("\"boost\" : 900.0"));

    SearchTemplateProperties number = template("Number stays typed", "{ \"match_all\": {} }");
    SearchFieldBoost numberBoost = new SearchFieldBoost();
    numberBoost.setFieldName("urn:li:structuredProperty:priority.rank");
    numberBoost.setBoost(1.0);
    SearchFieldOverrides numberFields = new SearchFieldOverrides();
    numberFields.setOverride(new SearchFieldBoostArray(numberBoost));
    number.setFields(numberFields);
    SearchTemplateChecks.check(number, 1024, harness.opContext, harness.retriever, null);
    harness.store("urn:li:searchTemplate:numberExact", number);
    assertThrows(
        SearchTemplateException.class,
        () -> render("urn:li:searchTemplate:numberExact", "gold", true));
  }

  @Test
  public void testStructuredPropertyMatchReportsUrnValueAndMode() {
    String urn = harness.property("certification.status").urn();
    String path = harness.property("certification.status").fieldPath();
    String summary = harness.property("summary.notes").fieldPath();
    BoolQueryBuilder unique = QueryBuilders.boolQuery();
    unique.should(
        QueryBuilders.termQuery(path + ".keyword", "Gold")
            .queryName(SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.EXACT)));
    unique.should(
        QueryBuilders.termQuery(path + ".keyword", "gold")
            .queryName(
                SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.NAME_AND_VALUE)));
    Map<String, RenderedSearchTemplate.NamedClause> namedClauses =
        SearchTemplateMatchReport.namedClauses(unique, indexedProperties());

    Map<String, Set<String>> matched = new LinkedHashMap<>();
    matched.put(path, Set.of("Gold"));
    matched.put(SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.EXACT), Set.of(""));
    matched.put(
        SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.NAME_AND_VALUE),
        Set.of("gold"));
    matched.put("name", Set.of("orders"));
    Map<String, Object> properties = new LinkedHashMap<>();
    properties.put(path.substring(path.indexOf('.') + 1), "Gold");
    List<MatchedField> fields =
        SearchTemplateMatchReport.fields(
            matched, Map.of("structuredProperties", properties), "Gold", namedClauses);
    assertEquals(fields.size(), 3);
    assertTrue(fields.stream().filter(field -> urn.equals(field.getName())).count() == 2);
    assertTrue(
        fields.stream()
            .anyMatch(field -> urn.equals(field.getName()) && "Gold".equals(field.getValue())));
    assertTrue(
        fields.stream()
            .anyMatch(field -> urn.equals(field.getName()) && "gold".equals(field.getValue())));
    assertTrue(fields.stream().anyMatch(field -> "name".equals(field.getName())));
    List<MatchEvidence> explained =
        SearchTemplateMatchReport.explain(
            matched, Map.of("structuredProperties", properties), "Gold", namedClauses);
    assertEquals(explained.size(), 2);
    MatchEvidence exact =
        explained.stream()
            .filter(field -> SearchTemplateMatchReport.EXACT.equals(field.mode()))
            .findFirst()
            .orElseThrow();
    assertEquals(exact.field(), urn);
    assertEquals(exact.value(), "Gold");
    assertEquals(exact.subfield(), path + ".keyword");
    assertEquals(exact.query(), "Gold");
    MatchEvidence named =
        explained.stream()
            .filter(field -> SearchTemplateMatchReport.NAME_AND_VALUE.equals(field.mode()))
            .findFirst()
            .orElseThrow();
    assertEquals(named.field(), urn);
    assertEquals(named.value(), "gold");
    assertEquals(named.subfield(), path + ".keyword");
    assertEquals(named.query(), "Gold");

    BoolQueryBuilder reused = QueryBuilders.boolQuery();
    reused.should(
        QueryBuilders.termQuery(path + ".keyword", "Gold")
            .queryName(SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.EXACT)));
    reused.should(
        QueryBuilders.termQuery(summary + ".keyword", "Gold")
            .queryName(SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.EXACT)));
    namedClauses = SearchTemplateMatchReport.namedClauses(reused, indexedProperties());
    Map<String, Set<String>> again = new LinkedHashMap<>();
    again.put(SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.EXACT), Set.of("Gold"));
    again.put(path, Set.of("Gold"));
    List<MatchedField> unset =
        SearchTemplateMatchReport.fields(again, Map.of(), "Gold", namedClauses);
    assertTrue(unset.stream().anyMatch(field -> path.equals(field.getName())));
    assertTrue(SearchTemplateMatchReport.explain(again, Map.of(), "Gold", namedClauses).isEmpty());

    MatchedFields ordinary = new MatchedFields("orders", 3);
    List<MatchEvidence> word =
        ordinary.explain(Map.of("name", "customer orders"), List.of("name"), Map.of());
    assertEquals(word.size(), 1);
    assertEquals(word.get(0).field(), "name");
    assertEquals(word.get(0).value(), "customer orders");
    assertEquals(word.get(0).subfield(), "name.stemmed");
    assertEquals(word.get(0).mode(), MatchEvidence.WORD);
    assertEquals(word.get(0).query(), "orders");
    List<MatchEvidence> exactName =
        new MatchedFields("Gold", 3).explain(Map.of("name", "Gold"), List.of("name"), Map.of());
    assertEquals(exactName.get(0).mode(), MatchEvidence.EXACT);
    assertEquals(exactName.get(0).subfield(), "name");
    assertEquals(exactName.get(0).query(), "Gold");
    List<MatchEvidence> prefix =
        new MatchedFields("Go", 2).explain(Map.of("name", "Gold"), List.of("name"), Map.of());
    assertEquals(prefix.get(0).mode(), MatchEvidence.PREFIX);
    assertEquals(prefix.get(0).subfield(), "name");
    assertEquals(prefix.get(0).query(), "Go");
  }

  @Test
  public void testLadderNextRendersOnlyItsOwnSections() {
    SearchTemplateProperties previous = template("Previous", "{ \"match_all\": {} }");
    previous.setClauses("{ \"must\": [ { \"term\": { \"platform\": \"parent-rung\" } } ] }");
    previous.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    StructuredPropertyQuery weight = new StructuredPropertyQuery();
    StructuredPropertyClause nameAndValue = new StructuredPropertyClause();
    nameAndValue.setWeight(8.0f);
    weight.setNameAndValue(nameAndValue);
    previous.setStructuredPropertyQuery(weight);
    SearchTemplateLadder ladder = new SearchTemplateLadder();
    SearchTemplateLadderStop stop = new SearchTemplateLadderStop();
    stop.setMinHits(1);
    ladder.setStop(new SearchTemplateLadderStopArray(stop));
    ladder.setNext(UrnUtils.getUrn("urn:li:searchTemplate:served"));
    previous.setLadder(ladder);
    harness.store("urn:li:searchTemplate:previous", previous);

    SearchTemplateProperties served =
        template("Served", "{ \"term\": { \"name.keyword\": \"served-rung\" } }");
    harness.store("urn:li:searchTemplate:served", served);

    OperationContext bound =
        harness.opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate("urn:li:searchTemplate:previous", 1L, "fulltext", null));
    String own =
        new SearchV3QueryBuilder(harness.loader, new SearchConfiguration(), null)
            .render(bound, List.of(dataset), "certification status gold", true)
            .toString();
    assertTrue(own.contains("parent-rung"));
    assertTrue(own.contains("\"tie_breaker\" : 0.0"));

    String next =
        new SearchV3QueryBuilder(harness.loader, new SearchConfiguration(), null)
            .render(
                bound,
                List.of(dataset),
                "certification status gold",
                true,
                "urn:li:searchTemplate:served",
                false)
            .query()
            .toString();
    assertTrue(next.contains("served-rung"));
    assertFalse(next.contains("parent-rung"));
    assertFalse(next.contains("function_score"));
    assertFalse(next.contains("\"tie_breaker\" : 0.0"));
  }

  /**
   * Query-by-default fixture values are searched from the request catalog on both paths. A
   * classpath template still drops a field add and name-and-value, which need stored property
   * definitions.
   */
  @Test
  public void testClasspathBridgeQueriesFixtureValuesWithoutNameAndValue() {
    String urn = "urn:li:searchTemplate:fixtureValues";
    SearchTemplateProperties properties = fixtureValueTemplate();
    harness.store(urn, properties);
    assertFixtureValues(render(urn, "certification status gold", true), false);

    SearchTemplateLoader classpath =
        new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH, Map.of(urn, properties));
    OperationContext bound =
        harness.opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(urn, 1L, "fulltext", null));
    String bridged =
        new SearchV3QueryBuilder(classpath, new SearchConfiguration(), null)
            .render(bound, List.of(dataset), "certification status gold", true)
            .toString();
    assertFixtureValues(bridged, true);
  }

  private SearchTemplateProperties fixtureValueTemplate() {
    SearchFieldBoost hidden = new SearchFieldBoost();
    hidden.setFieldName(harness.property("hidden.label").urn());
    hidden.setBoost(6.0f);
    SearchFieldOverrides fields = new SearchFieldOverrides();
    fields.setAdd(new SearchFieldBoostArray(hidden));
    SearchTemplateProperties properties = template("Fixture values", "{ \"match_all\": {} }");
    properties.setFields(fields);
    StructuredPropertyQuery section = new StructuredPropertyQuery();
    section.setAnalyzedValue(new StructuredPropertyClause());
    section.setExactValue(new StructuredPropertyClause());
    StructuredPropertyClause nameAndValue = new StructuredPropertyClause();
    nameAndValue.setWeight(8.0f);
    section.setNameAndValue(nameAndValue);
    properties.setStructuredPropertyQuery(section);
    return properties;
  }

  private void assertFixtureValues(String query, boolean classpathBridge) {
    for (String qualifiedName :
        List.of("certification.status", "summary.notes", "owner.ref", "contract.id")) {
      assertTrue(query.contains(harness.property(qualifiedName).fieldPath()), qualifiedName);
    }
    for (String qualifiedName :
        List.of("notes.internal", "priority.rank", "due.on", "chart.only")) {
      assertFalse(query.contains(harness.property(qualifiedName).fieldPath()), qualifiedName);
    }
    String hidden = harness.property("hidden.label").fieldPath();
    if (classpathBridge) {
      assertFalse(query.contains(hidden), query);
      assertFalse(
          query.contains(
              "\"_name\" : \""
                  + SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.NAME_AND_VALUE)
                  + "\""),
          query);
    } else {
      assertTrue(query.contains(hidden), query);
      assertTrue(
          query.contains(
              "\"_name\" : \""
                  + SearchTemplateMatchReport.queryName(SearchTemplateMatchReport.NAME_AND_VALUE)
                  + "\""),
          query);
    }
  }

  @Test
  public void testTwoDotLightQueryUsesAnd() throws Exception {
    harness.installShippedTemplates();
    String fqn = render("urn:li:searchTemplate:light", "my_db.analytics.orders", true);
    assertEquals(multiMatchOperator(fqn, "my_db.analytics.orders"), "AND", fqn);
    String dotted = render("urn:li:searchTemplate:light", "sales.orders", true);
    assertEquals(multiMatchOperator(dotted, "sales.orders"), "OR", dotted);
    assertFalse(dotted.contains("\"boost\" : 50.0"), dotted);
  }

  @Test
  public void testLightQueryDoesNotScoreANamePrefix() throws Exception {
    harness.installShippedTemplates();
    String rendered = render("urn:li:searchTemplate:light", "sample", true);
    assertFalse(rendered.contains("constant_score"), rendered);
    assertFalse(rendered.contains("name.lowercase"), rendered);
  }

  @Test
  public void testSpacelessDottedTiersUseSegmentBoundaries() throws Exception {
    harness.installShippedTemplates();
    String light = render("urn:li:searchTemplate:light", "analytics.pet_details", true);
    assertSpacelessDottedTiers(light);
    String spaced = render("urn:li:searchTemplate:light", "high speed aircraft .", true);
    assertFalse(spaced.contains("constant_score"), spaced);
    assertFalse(spaced.contains("\"boost\" : 16.0"), spaced);
    assertFalse(spaced.contains("\"boost\" : 32.0"), spaced);
    String fulltext = render(SEARCH_TEMPLATE_FULLTEXT_URN, "analytics.pet_details", true);
    assertSpacelessDottedTiers(fulltext);
    assertFalse(fulltext.contains("\"boost\" : 50.0"), fulltext);
    Set<String> deep =
        wildcardValues(
            SearchTemplateFixtures.JSON.readTree(
                render("urn:li:searchTemplate:light", "my_db.analytics.orders", true)));
    assertTrue(deep.contains("my_db.analytics.*"), deep.toString());
    assertTrue(deep.contains("*.my_db.analytics"), deep.toString());
    assertTrue(deep.contains("*.my_db.analytics.*"), deep.toString());
    assertFalse(deep.contains("analytics.*"), deep.toString());
    assertFalse(deep.contains("my_db.*"), deep.toString());
  }

  private static void assertSpacelessDottedTiers(String rendered) throws Exception {
    JsonNode query = SearchTemplateFixtures.JSON.readTree(rendered);
    List<JsonNode> constants = new ArrayList<>();
    collect(query, "constant_score", constants);
    assertTrue(constants.isEmpty(), rendered);
    assertFalse(rendered.contains("\"boost\" : 16.0"), rendered);
    assertFalse(rendered.contains("\"boost\" : 32.0"), rendered);
    assertTrue(hasFieldedQuery(query, "qualifiedName.text", "analytics.pet_details"), rendered);
    assertTrue(hasFieldedQuery(query, "name.text", "pet_details"), rendered);
    assertTrue(wildcardValues(query).contains("analytics.pet_details.*"), rendered);
    assertTrue(wildcardValues(query).contains("*.analytics.pet_details"), rendered);
    assertTrue(wildcardValues(query).contains("*.analytics.pet_details.*"), rendered);
    assertTrue(wildcardValues(query).contains("analytics.*"), rendered);
    assertTrue(wildcardValues(query).contains("*.analytics"), rendered);
    assertTrue(wildcardValues(query).contains("*.analytics.*"), rendered);
    assertFalse(wildcardValues(query).contains("*analytics.*"), rendered);
    List<JsonNode> wildcards = new ArrayList<>();
    collect(query, "wildcard", wildcards);
    for (JsonNode wildcard : wildcards) {
      assertFalse(wildcard.toString().contains("case_insensitive"), wildcard.toString());
    }
  }

  @Test
  public void testSpacelessDottedWildcardFoldsCaseOnTheKeywordRoot() throws Exception {
    harness.installShippedTemplates();
    String rendered = render("urn:li:searchTemplate:light", "Analytics.Pet_Details", true);
    JsonNode query = SearchTemplateFixtures.JSON.readTree(rendered);
    List<JsonNode> wildcards = new ArrayList<>();
    collect(query, "wildcard", wildcards);
    assertFalse(wildcards.isEmpty(), rendered);
    for (JsonNode wildcard : wildcards) {
      assertFalse(wildcard.toString().contains("case_insensitive"), wildcard.toString());
    }
    assertTrue(rendered.contains("case_insensitive"), rendered);
    Set<String> values = wildcardValues(query);
    assertTrue(values.contains("Analytics.Pet_Details.*"), values.toString());
    assertTrue(values.contains("analytics.pet_details.*"), values.toString());
    assertTrue(values.contains("*.Analytics"), values.toString());
    assertTrue(values.contains("*.analytics"), values.toString());
  }

  private static boolean hasFieldedQuery(JsonNode root, String field, String value) {
    List<JsonNode> queries = new ArrayList<>();
    collect(root, "simple_query_string", queries);
    for (JsonNode query : queries) {
      if (!value.equals(query.path("query").asText())) {
        continue;
      }
      for (JsonNode listed : query.path("fields")) {
        String name = listed.asText();
        int caret = name.lastIndexOf('^');
        if (field.equals(caret > 0 ? name.substring(0, caret) : name)) {
          return true;
        }
      }
    }
    return false;
  }

  private static Set<String> wildcardValues(JsonNode node) {
    List<JsonNode> wildcards = new ArrayList<>();
    collect(node, "wildcard", wildcards);
    Set<String> values = new LinkedHashSet<>();
    for (JsonNode wildcard : wildcards) {
      wildcard.forEach(
          clause -> {
            JsonNode value = clause.get("value");
            if (value == null) {
              value = clause.get("wildcard");
            }
            if (value != null && value.isTextual()) {
              values.add(value.asText());
            }
          });
    }
    return values;
  }

  @Test
  public void testFulltextWildcardUsesDelimitedFields() throws Exception {
    harness.installShippedTemplates();
    String rendered =
        render(
            SEARCH_TEMPLATE_FULLTEXT_URN,
            "orders",
            List.of(dataset, harness.registry.getEntitySpec("chart")));
    List<JsonNode> wildcards = new ArrayList<>();
    collect(SearchTemplateFixtures.JSON.readTree(rendered), "wildcard", wildcards);
    assertFalse(wildcards.isEmpty(), rendered);
    boolean name = false;
    for (JsonNode wildcard : wildcards) {
      if (!wildcard.isObject()) {
        continue;
      }
      assertFalse(wildcard.toString().contains("case_insensitive"), wildcard.toString());
      assertEquals(wildcard.size(), 1, wildcard.toString());
      String field = wildcard.fieldNames().next();
      JsonNode clause = wildcard.get(field);
      JsonNode pattern = clause.get("value");
      if (pattern == null) {
        pattern = clause.get("wildcard");
      }
      assertEquals(pattern.asText(), "*orders*");
      JsonNode boost = clause.get("boost");
      if (boost == null) {
        boost = wildcard.get("boost");
      }
      assertTrue(boost != null && boost.isNumber(), wildcard.toString());
      assertTrue(
          "name.text".equals(field) || "name.stemmed".equals(field) || field.startsWith("title."),
          field);
      if (field.startsWith("name.")) {
        name = true;
      }
    }
    assertTrue(name, rendered);
  }

  @Test
  public void testWholeNamePrefixRequiresLowercaseSubfield() {
    String withLowercase = render("urn:li:searchTemplate:autocomplete", "orders", true);
    assertTrue(withLowercase.contains("name.lowercase"), withLowercase);

    String withoutLowercase =
        render("urn:li:searchTemplate:autocomplete", "orders", List.of(nameWithoutLowercaseSpec()));
    assertFalse(withoutLowercase.contains("name.lowercase"), withoutLowercase);
  }

  /** A name field that did not opt into {@code v3.lowercase}. */
  private static EntitySpec nameWithoutLowercaseSpec() {
    DataMap v3 = new DataMap();
    v3.put("searchLabel", "name");
    v3.put("queryByDefault", true);
    DataMap annotation = new DataMap();
    annotation.put("fieldType", "TEXT");
    annotation.put("fieldName", "name");
    annotation.put("v3", v3);
    SearchableAnnotation parsed =
        SearchableAnnotation.fromPegasusAnnotationObject(
            annotation, "name", DataSchema.Type.STRING, "test");
    SearchableFieldSpec name =
        new SearchableFieldSpec(new PathSpec("name"), parsed, new StringDataSchema());
    EntitySpec spec = mock(EntitySpec.class);
    when(spec.getName()).thenReturn("customentity");
    when(spec.getSearchGroup()).thenReturn(null);
    when(spec.getAspectSpecs()).thenReturn(Collections.emptyList());
    when(spec.getSearchableFieldSpecs()).thenReturn(List.of(name));
    when(spec.getSearchScoreFieldSpecs()).thenReturn(Collections.emptyList());
    return spec;
  }

  private String render(String urn, String query, boolean datasetSpec) {
    return render(urn, query, datasetSpec, new SearchConfiguration());
  }

  private String render(String urn, String query, boolean datasetSpec, SearchConfiguration search) {
    OperationContext bound =
        harness.opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(urn, 1L, "fulltext", null));
    QueryBuilder rendered =
        new SearchV3QueryBuilder(harness.loader, search, null)
            .render(
                bound,
                List.of(datasetSpec ? dataset : TestEntitySpecBuilder.getSpec()),
                query,
                true);
    return rendered.toString();
  }

  /** Stores a template without its write checks, then runs the merged check a write runs. */
  private void checkWritten(String name, SearchTemplateProperties properties) {
    String urn = "urn:li:searchTemplate:" + name;
    harness.store(urn, properties);
    SearchTemplateChecks.checkMerged(harness.loader.load(harness.opContext, urn), 1024);
  }

  private void renderWith(OperationContext opContext, String urn) {
    new SearchV3QueryBuilder(harness.loader, new SearchConfiguration(), null)
        .render(
            opContext.withResolvedSearchTemplate(
                new ResolvedSearchTemplate(urn, 1L, "fulltext", null)),
            List.of(dataset),
            "orders",
            true);
  }

  private String render(String urn, String query, List<EntitySpec> specs) {
    OperationContext bound =
        harness.opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(urn, 1L, "fulltext", null));
    return new SearchV3QueryBuilder(harness.loader, new SearchConfiguration(), null)
        .render(bound, specs, query, true)
        .toString();
  }

  private static String multiMatchOperator(String rendered, String query) throws Exception {
    List<JsonNode> matches = new ArrayList<>();
    collect(SearchTemplateFixtures.JSON.readTree(rendered), "multi_match", matches);
    for (JsonNode match : matches) {
      JsonNode text = match.get("query");
      if (text != null && query.equals(text.asText()) && match.has("operator")) {
        return match.get("operator").asText();
      }
    }
    return null;
  }

  private static void collect(JsonNode node, String field, List<JsonNode> found) {
    if (node == null) {
      return;
    }
    if (node.isObject()) {
      JsonNode value = node.get(field);
      if (value != null) {
        found.add(value);
      }
      node.forEach(child -> collect(child, field, found));
      return;
    }
    if (node.isArray()) {
      node.forEach(child -> collect(child, field, found));
    }
  }

  private static SearchConfiguration capped(int maxLeafClauses) {
    SearchTemplateConfiguration templates = new SearchTemplateConfiguration();
    templates.setMaxLeafClauses(maxLeafClauses);
    SearchV3Configuration v3 = new SearchV3Configuration();
    v3.setTemplates(templates);
    SearchConfiguration search = new SearchConfiguration();
    search.setV3(v3);
    return search;
  }

  private SearchRequest scrollRequest(String urn) {
    OperationContext bound =
        harness.opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(urn, 1L, "fulltext", null));
    return SearchRequestHandler.getBuilder(
            bound,
            TestEntitySpecBuilder.getSpec(),
            harness.elastic(),
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG)
        .getSearchRequest(bound, "orders", null, null, null, "pit", "1m", 10, List.of());
  }

  private SearchRequest request(OperationContext context, ElasticSearchConfiguration elastic) {
    return SearchRequestHandler.getBuilder(
            context,
            TestEntitySpecBuilder.getSpec(),
            elastic,
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG)
        .getSearchRequest(context, "orders", null, null, 0, 10, List.of());
  }

  private List<StructuredPropertySearchCatalog.IndexedProperty> indexedProperties() {
    return new StructuredPropertySearchCatalog(
            StructuredPropertyQueryConfiguration.builder()
                .cacheTtlSeconds(300)
                .defaultTextWeight(0.8f)
                .stemmedFactor(0.5f)
                .pageSize(500)
                .maxProperties(1000)
                .build())
        .indexed(harness.opContext, List.of(dataset));
  }

  private static Double constantScoreBoost(JsonNode node, String field) {
    if (node == null) {
      return null;
    }
    if (node.isObject()) {
      JsonNode score = node.get("constant_score");
      if (score != null && score.toString().contains(field) && score.has("boost")) {
        return score.get("boost").asDouble();
      }
      Double found = null;
      var fields = node.fields();
      while (fields.hasNext()) {
        found = constantScoreBoost(fields.next().getValue(), field);
        if (found != null) {
          return found;
        }
      }
      return null;
    }
    if (node.isArray()) {
      for (JsonNode child : node) {
        Double found = constantScoreBoost(child, field);
        if (found != null) {
          return found;
        }
      }
    }
    return null;
  }

  private static String termValue(JsonNode node, String field) {
    if (node == null) {
      return null;
    }
    if (node.isObject()) {
      JsonNode term = node.get("term");
      if (term != null && term.has(field)) {
        JsonNode value = term.get(field);
        if (value.isObject() && value.has("value")) {
          return value.get("value").asText();
        }
        return value.asText();
      }
      String found = null;
      var fields = node.fields();
      while (fields.hasNext()) {
        found = termValue(fields.next().getValue(), field);
        if (found != null) {
          return found;
        }
      }
      return null;
    }
    if (node.isArray()) {
      for (JsonNode child : node) {
        String found = termValue(child, field);
        if (found != null) {
          return found;
        }
      }
    }
    return null;
  }

  private static void exactValue(SearchTemplateProperties properties) {
    StructuredPropertyQuery section = new StructuredPropertyQuery();
    section.setExactValue(new StructuredPropertyClause());
    properties.setStructuredPropertyQuery(section);
  }

  private static SearchTemplateProperties template(String name, String query) {
    SearchTemplateProperties properties = new SearchTemplateProperties();
    properties.setName(name);
    properties.setDialect(SearchTemplateDialect.ELASTICSEARCH);
    properties.setEditable(true);
    if (query != null) {
      properties.setQuery(query);
    }
    return properties;
  }
}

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
import com.linkedin.search.template.SearchTemplateNormalization;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRetrieval;
import com.linkedin.search.template.StructuredPropertyClause;
import com.linkedin.search.template.StructuredPropertyQuery;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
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

  /** exactSynonyms holds the whole query's synonyms and leaves out each word's. */
  @Test
  public void testExactSynonymsLeaveOutWordSynonyms() {
    SearchTemplateProperties properties =
        template(
            "ExactSynonyms",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{#exactSynonyms}}, { \"term\": { \"urn\": \"{{synonym}}\" } }{{/exactSynonyms}} ] } }");
    harness.store("urn:li:searchTemplate:exactSynonyms", properties);
    assertTrue(render("urn:li:searchTemplate:exactSynonyms", "prod", true).contains("production"));
    assertFalse(
        render("urn:li:searchTemplate:exactSynonyms", "prod orders", true).contains("production"));
    SearchTemplateProperties capped =
        template(
            "ExactSynonymsCapped",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{#exactSynonyms}}, { \"term\": { \"urn\": \"{{synonym}}\" } }{{/exactSynonyms}} ] } }");
    SearchTemplateNormalization noSynonyms = new SearchTemplateNormalization();
    noSynonyms.setSynonymCap(0);
    capped.setNormalization(noSynonyms);
    harness.store("urn:li:searchTemplate:exactSynonymsCapped", capped);
    assertFalse(
        render("urn:li:searchTemplate:exactSynonymsCapped", "prod", true).contains("production"));
  }

  /**
   * A body that loops synonyms searches each word's own synonyms, so the render carries the list it
   * rendered, after the cap, to matched fields. A body that reads only exactSynonyms, or no list,
   * carries none.
   */
  @Test
  public void testABodyThatLoopsSynonymsCarriesTheRenderedList() {
    String loop =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
            + " {{#synonyms}}, { \"term\": { \"urn\": \"{{synonym}}\" } }{{/synonyms}} ] } }";
    harness.store("urn:li:searchTemplate:loops", template("Loops", loop));
    SearchTemplateProperties capped = template("LoopsCapped", loop);
    SearchTemplateNormalization oneSynonym = new SearchTemplateNormalization();
    oneSynonym.setSynonymCap(1);
    capped.setNormalization(oneSynonym);
    harness.store("urn:li:searchTemplate:loopsCapped", capped);
    harness.store(
        "urn:li:searchTemplate:exactOnly",
        template(
            "ExactOnly",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{#exactSynonyms}}, { \"term\": { \"urn\": \"{{synonym}}\" } }{{/exactSynonyms}}"
                + " ] } }"));
    harness.store(
        "urn:li:searchTemplate:noList",
        template("NoList", "{ \"term\": { \"urn\": \"{{unquoted}}\" } }"));

    // prod and dev each have a synonym line; the whole query has none
    List<String> synonyms = SearchTemplateQueryShape.of("prod dev").synonyms;
    assertTrue(synonyms.size() > 1, synonyms.toString());
    assertEquals(rendered("urn:li:searchTemplate:loops", "prod dev").synonyms(), synonyms);
    assertEquals(
        rendered("urn:li:searchTemplate:loopsCapped", "prod dev").synonyms(),
        synonyms.subList(0, 1));
    assertEquals(rendered("urn:li:searchTemplate:exactOnly", "prod").synonyms(), List.of());
    assertEquals(rendered("urn:li:searchTemplate:noList", "prod dev").synonyms(), List.of());
  }

  /**
   * Template lists look the query and its tokens up as typed, as they did before matched fields
   * read synonyms, so the shipped templates take the synonyms of staging and data platform for
   * those queries only, not for another spelling of them.
   */
  @Test
  public void testTheShippedTemplatesTakeTemplateSynonymsAsTyped() {
    harness.installShippedTemplates();
    for (String urn : List.of(SEARCH_TEMPLATE_FULLTEXT_URN, "urn:li:searchTemplate:light")) {
      assertTrue(render(urn, "staging", true).contains("stg"), urn);
      assertTrue(render(urn, "data platform", true).contains("dataplatform"), urn);
      for (String query : List.of("staging.", "Staging!")) {
        assertFalse(render(urn, query, true).contains("stg"), urn + " " + query);
      }
      for (String query :
          List.of("data-platform", "Data.Platform", "data  platform", "data-platform team")) {
        assertFalse(render(urn, query, true).contains("dataplatform"), urn + " " + query);
      }
    }
  }

  @Test
  public void testNameOnlySectionFollowsTheTypedWords() {
    SearchTemplateProperties properties =
        template(
            "NameOnly",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{#nameOnly}}, { \"term\": { \"id\": \"{{unquoted}}\" } }{{/nameOnly}} ] } }");
    harness.store("urn:li:searchTemplate:nameOnly", properties);
    assertTrue(render("urn:li:searchTemplate:nameOnly", "orders2017", true).contains("\"id\""));
    assertFalse(render("urn:li:searchTemplate:nameOnly", "orders daily", true).contains("\"id\""));
  }

  /**
   * Write checks count the multi-word branch of nameOnly, the larger one in the shipped light body.
   */
  @Test
  public void testWriteChecksCountTheMultiWordBranchOfNameOnly() {
    SearchTemplateProperties properties =
        template(
            "NameOnlyCount",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{^nameOnly}}, { \"term\": { \"id\": \"{{unquoted}}\" } }{{/nameOnly}}"
                + " {{#nameOnly}}{{/nameOnly}} ] } }");
    SearchTemplateChecks.check(properties, 2);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 1));
  }

  /** Write checks parse the multi-word branch of nameOnly, so a malformed one is rejected. */
  @Test
  public void testWriteChecksRejectAMalformedMultiWordBranchOfNameOnly() {
    SearchTemplateProperties dangling =
        template(
            "NameOnlyDangling",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{^nameOnly}}, { \"term\": { \"id\": \"{{unquoted}}\" } },{{/nameOnly}} ] } }");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(dangling, 10));
  }

  /** Write checks also count the one-word branch of nameOnly, as a one-word query renders it. */
  @Test
  public void testWriteChecksCountTheOneWordBranchOfNameOnly() {
    SearchTemplateProperties properties =
        template(
            "NameOnlyOneWordCount",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{#nameOnly}}, { \"term\": { \"id\": \"{{unquoted}}\" } }{{/nameOnly}} ] } }");
    SearchTemplateChecks.check(properties, 2);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 1));
  }

  /** Write checks also parse the one-word branch of nameOnly, so a malformed one is rejected. */
  @Test
  public void testWriteChecksRejectAMalformedOneWordBranchOfNameOnly() {
    SearchTemplateProperties dangling =
        template(
            "NameOnlyOneWordDangling",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{#nameOnly}}, { \"term\": { \"id\": \"{{unquoted}}\" } },{{/nameOnly}} ] } }");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(dangling, 10));
  }

  /**
   * The one-word branch of nameOnly gets the sample's rules, such as no top-level function_score.
   */
  @Test
  public void testWriteChecksRejectATopLevelFunctionScoreInTheOneWordBranch() {
    SearchTemplateProperties properties =
        template(
            "NameOnlyFunctionScore",
            "{{#nameOnly}}{ \"function_score\": { \"query\": { \"match_all\": {} } } }{{/nameOnly}}"
                + "{{^nameOnly}}{ \"match_all\": {} }{{/nameOnly}}");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 10));
  }

  /**
   * The one-word branch of nameOnly gets the sample's rules across sections too: no rescore with
   * boost_mode replace or with a sort, and no knn with a sort.
   */
  @Test
  public void testWriteChecksApplyTheCrossSectionRulesToTheOneWordBranch() {
    String rescore =
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} } } }";
    String oneWordSort = "[ {{#nameOnly}}{ \"_score\": { \"order\": \"desc\" } }{{/nameOnly}} ]";
    SearchTemplateProperties replace = template("NameOnlyReplace", "{ \"match_all\": {} }");
    replace.setFunctionScore(
        "{ \"functions\": [], \"boost_mode\":"
            + " {{#nameOnly}}\"replace\"{{/nameOnly}}{{^nameOnly}}\"multiply\"{{/nameOnly}} }");
    replace.setRescore(rescore);
    SearchTemplateProperties sortedRescore =
        template("NameOnlyRescoreSort", "{ \"match_all\": {} }");
    sortedRescore.setRescore(rescore);
    sortedRescore.setSort(oneWordSort);
    SearchTemplateProperties sortedKnn = template("NameOnlyKnnSort", "{ \"match_all\": {} }");
    sortedKnn.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    sortedKnn.setSort(oneWordSort);
    for (SearchTemplateProperties properties : List.of(replace, sortedRescore, sortedKnn)) {
      assertThrows(
          properties.getName(),
          SearchTemplateException.class,
          () -> SearchTemplateChecks.check(properties, 10));
    }
  }

  /**
   * The one-word queries reach every combination of the split flags, an exact name or not, once
   * with the fewest other flags and once with the most: every other flag but the dots, which an
   * exact name cannot hold.
   */
  @Test
  public void testOneWordQueriesReachEveryCombinationOfTheSplitFlags() {
    Set<List<Boolean>> combinations =
        Set.of(
            List.of(false, false, false),
            List.of(true, false, true),
            List.of(true, false, false),
            List.of(true, true, true),
            List.of(true, true, false));
    Set<List<Boolean>> fewest = new LinkedHashSet<>();
    for (String word : SearchTemplateChecks.FEWEST_FLAGS) {
      SearchTemplateQueryShape shape = SearchTemplateQueryShape.of(word);
      assertTrue(shape.nameOnly, word);
      assertEquals(shape.letterDigitQuery != null, shape.multiWord, word);
      fewest.add(List.of(shape.multiWord, shape.longQuery, shape.exactNameLetterDigit()));
      assertFalse(
          shape.dotted
              || shape.operatorEscaped
              || shape.longExactName
              || SearchTemplateQueryShape.stopOnEmptyLight(word),
          word);
    }
    Set<List<Boolean>> most = new LinkedHashSet<>();
    for (String word : SearchTemplateChecks.MOST_FLAGS) {
      SearchTemplateQueryShape shape = SearchTemplateQueryShape.of(word);
      assertTrue(shape.nameOnly, word);
      most.add(List.of(shape.multiWord, shape.longQuery, shape.exactNameLetterDigit()));
      assertTrue(
          shape.operatorEscaped
              && shape.longExactName
              && SearchTemplateQueryShape.stopOnEmptyLight(word)
              && shape.wholeIdentifier != null
              && shape.wildcardTerm != null,
          word);
      assertEquals(
          shape.deepPath && shape.spacelessDotted && shape.fqnQuery != null,
          !shape.exactNameLetterDigit(),
          word);
    }
    assertEquals(fewest, combinations);
    assertEquals(most, combinations);
  }

  /**
   * The one-word branch is rendered as real one-word queries render it: a malformed branch that
   * some query reaches is rejected, such as one for a split word that is not an exact name, or for
   * a word without a dot, and one that no query reaches, an exact name with a dot, is not.
   */
  @Test
  public void testWriteChecksRenderTheOneWordBranchAsRealQueries() {
    for (List<String> branch :
        List.of(
            List.of("{{#multiWord}}{{^longQuery}}", "{{/longQuery}}{{/multiWord}}"),
            List.of("{{^letterDigitParts}}", "{{/letterDigitParts}}"),
            List.of("{{#flags.exactNameLetterDigit}}", "{{/flags.exactNameLetterDigit}}"),
            List.of(
                "{{#multiWord}}{{^flags.exactNameLetterDigit}}",
                "{{/flags.exactNameLetterDigit}}{{/multiWord}}"),
            List.of("{{^dotted}}", "{{/dotted}}"))) {
      assertThrows(
          branch.get(0),
          SearchTemplateException.class,
          () -> SearchTemplateChecks.check(danglingOneWordBranch(branch), 10));
    }
    SearchTemplateChecks.check(
        danglingOneWordBranch(
            List.of(
                "{{#flags.exactNameLetterDigit}}{{#dotted}}",
                "{{/dotted}}{{/flags.exactNameLetterDigit}}")),
        10);
  }

  private static SearchTemplateProperties danglingOneWordBranch(List<String> branch) {
    return template(
        "NameOnlyShapeDangling",
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
            + " {{#nameOnly}}"
            + branch.get(0)
            + ", { \"term\": { \"id\": \"{{unquoted}}\" } },"
            + branch.get(1)
            + "{{/nameOnly}} ] } }");
  }

  /**
   * With a wildcard minimum of two characters, a one-character word has no wildcardTerm, and with
   * one, the empty query of a blank search still has none, so that branch is checked either way.
   */
  @Test
  public void testWriteChecksRenderAOneWordQueryWithoutAWildcardTerm() {
    for (int minimum : List.of(1, 2)) {
      SearchTemplateProperties dangling =
          danglingOneWordBranch(List.of("{{^wildcardTerm}}", "{{/wildcardTerm}}"));
      SearchTemplateNormalization normalization = new SearchTemplateNormalization();
      normalization.setWildcardMinimumLength(minimum);
      dangling.setNormalization(normalization);
      assertThrows(
          String.valueOf(minimum),
          SearchTemplateException.class,
          () -> SearchTemplateChecks.check(dangling, 10));
    }
  }

  /**
   * A one-word query has no light fields, so a body that renders a clause only for them must still
   * be valid JSON without them, and its one-word branch is not counted with them.
   */
  @Test
  public void testWriteChecksRenderAOneWordQueryWithoutLightFields() {
    SearchTemplateProperties leadingComma =
        template(
            "LightFieldsLeadingComma",
            "{ \"bool\": { \"should\": [ {{#hasLightFields}}{ \"match_all\": {} }{{/hasLightFields}}"
                + " {{#nameOnly}}, { \"term\": { \"id\": \"{{unquoted}}\" } }{{/nameOnly}} ] } }");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(leadingComma, 10));
    SearchTemplateProperties counted =
        template(
            "LightFieldsCount",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{#hasLightFields}}, { \"term\": { \"name\": \"{{unquoted}}\" } }{{/hasLightFields}}"
                + " {{#nameOnly}}, { \"term\": { \"id\": \"{{unquoted}}\" } }{{/nameOnly}} ] } }");
    SearchTemplateChecks.check(counted, 2);
    // No nameOnly section: reading hasLightFields is enough to check the one-word render
    SearchTemplateProperties dangling =
        template(
            "LightFieldsDangling",
            "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + " {{^hasLightFields}}, { \"term\": { \"id\": \"{{unquoted}}\" } },{{/hasLightFields}}"
                + " ] } }");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(dangling, 10));
  }

  /**
   * For a query of each kind of one word, the write check's context has the sections a search's
   * context has, and the same light fields, synonyms aside: they come from the synonym files, which
   * any word can be in or not.
   */
  @Test
  public void testOneWordWriteContextsHoldTheSectionsOfTheSearchContext() throws Exception {
    List<String> sections =
        List.of(
            SearchTemplateContextVariables.NAME_ONLY,
            SearchTemplateContextVariables.MULTI_WORD,
            SearchTemplateContextVariables.LONG_QUERY,
            SearchTemplateContextVariables.LONG_PHRASE,
            SearchTemplateContextVariables.DOTTED_QUERY,
            SearchTemplateContextVariables.DOTTED,
            SearchTemplateContextVariables.FULLY_QUALIFIED_NAME,
            SearchTemplateContextVariables.DEEP_PATH,
            SearchTemplateContextVariables.LONG_EXACT_NAME,
            SearchTemplateContextVariables.OPERATOR_ESCAPED,
            SearchTemplateContextVariables.SPACELESS_IDENTIFIER,
            SearchTemplateContextVariables.WHOLE_IDENTIFIER,
            SearchTemplateContextVariables.LETTER_DIGIT_PARTS,
            SearchTemplateContextVariables.FQN_PARTS,
            SearchTemplateContextVariables.SPACELESS_DOTTED,
            SearchTemplateContextVariables.WILDCARD_TERM,
            SearchTemplateContextVariables.HAS_LIGHT_FIELDS,
            SearchTemplateContextVariables.FLAGS
                + "."
                + SearchTemplateContextVariables.ALPHANUMERIC_SPLIT,
            SearchTemplateContextVariables.FLAGS
                + "."
                + SearchTemplateContextVariables.EXACT_NAME_LETTER_DIGIT);
    StringBuilder body =
        new StringBuilder(
            "{ \"bool\": { \"should\": [ { \"term\": { \"probe\": \"{{lightFieldsJson}}\" } }");
    for (String section : sections) {
      body.append(" {{#")
          .append(section)
          .append("}}, { \"term\": { \"probe\": \"")
          .append(section)
          .append("\" } }{{/")
          .append(section)
          .append("}}");
    }
    body.append(" ] } }");
    harness.store("urn:li:searchTemplate:probe", template("Probe", body.toString()));
    Map<String, Object> sample = SearchTemplateMustache.validationContext(body.toString());
    List<String> words = new ArrayList<>(SearchTemplateChecks.FEWEST_FLAGS);
    words.addAll(SearchTemplateChecks.MOST_FLAGS);
    for (String word : words) {
      String written =
          SearchTemplateJson.parseQuery(
                  SearchTemplateMustache.render(
                      body.toString(),
                      SearchTemplateChecks.oneWordContext(
                          sample, SearchTemplateQueryShape.of(word), false)))
              .toString();
      List<String> searched = probes(render("urn:li:searchTemplate:probe", word, true));
      assertTrue(searched.contains(SearchTemplateContextVariables.NAME_ONLY), word);
      assertEquals(probes(written), searched, word);
    }
  }

  /**
   * A blank query fills its query-text variables with nothing, as a search does, so the blank
   * one-word context never renders a section that tests the text beside the blank-query flags.
   */
  @Test
  public void testTheBlankOneWordContextHasNoQueryText() {
    Map<String, Object> sample = SearchTemplateMustache.validationContext("{}");
    Map<String, Object> blank =
        SearchTemplateChecks.oneWordContext(sample, SearchTemplateQueryShape.of(""), false);
    for (String key :
        List.of(
            SearchTemplateContextVariables.QUERY,
            SearchTemplateContextVariables.RAW,
            SearchTemplateContextVariables.UNQUOTED,
            SearchTemplateContextVariables.NORMALIZED,
            SearchTemplateContextVariables.FUZZY)) {
      assertEquals(blank.get(key), "", key);
    }
    Map<String, Object> word =
        SearchTemplateChecks.oneWordContext(sample, SearchTemplateQueryShape.of("a"), false);
    assertEquals(
        word.get(SearchTemplateContextVariables.RAW),
        sample.get(SearchTemplateContextVariables.RAW));
  }

  private static List<String> probes(String rendered) throws Exception {
    List<String> values = new ArrayList<>();
    for (JsonNode probe : SearchTemplateFixtures.JSON.readTree(rendered).findValues("probe")) {
      values.add(probe.path("value").asText());
    }
    return values;
  }

  /**
   * A search renders knn and sort from one context, so the knn rule reads both from one render: a
   * knn that only the one-word branch renders cannot sit beside a sort, and a one-word render
   * without the knn may sort.
   */
  @Test
  public void testWriteChecksReadKnnAndSortFromOneRender() {
    String knn = "{ \"field\": \"embeddings.vector\", \"k\": 10 }";
    SearchTemplateProperties oneWordKnn = template("OneWordKnn", "{ \"match_all\": {} }");
    oneWordKnn.setKnn("{{#nameOnly}}" + knn + "{{/nameOnly}}");
    oneWordKnn.setSort("[ { \"_score\": { \"order\": \"desc\" } } ]");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(oneWordKnn, 10));
    SearchTemplateProperties sampleKnn = template("SampleKnn", "{ \"match_all\": {} }");
    sampleKnn.setKnn("{{^nameOnly}}" + knn + "{{/nameOnly}}");
    sampleKnn.setSort("[ {{#nameOnly}}{ \"_score\": { \"order\": \"desc\" } }{{/nameOnly}} ]");
    SearchTemplateChecks.check(sampleKnn, 10);
  }

  /** The one-word branch of nameOnly in aggregations and sort is parsed too. */
  @Test
  public void testWriteChecksRejectAMalformedOneWordBranchOfAggregationsAndSort() {
    SearchTemplateProperties aggregations =
        template("NameOnlyAggregations", "{ \"match_all\": {} }");
    aggregations.setAggregations(
        "{ \"facet\": { \"terms\": { \"field\": \"platform.keyword\" } }{{#nameOnly}},{{/nameOnly}} }");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(aggregations, 10));
    SearchTemplateProperties sort = template("NameOnlySort", "{ \"match_all\": {} }");
    sort.setSort("[ { \"name\": { \"order\": \"asc\" } }{{#nameOnly}},{{/nameOnly}} ]");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(sort, 10));
  }

  /**
   * multiWord counts the words after the letter/digit split, so a one-word query such as orders2017
   * has it and a plain word does not. The one-word branch is checked both ways.
   */
  @Test
  public void testWriteChecksRejectAMalformedOneWordBranchWithAndWithoutMultiWord() {
    for (String section : List.of("{{^multiWord}}", "{{#multiWord}}")) {
      SearchTemplateProperties dangling =
          template(
              "NameOnlyMultiWordDangling",
              "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } }"
                  + " {{#nameOnly}}"
                  + section
                  + ", { \"term\": { \"id\": \"{{unquoted}}\" } },{{/multiWord}}{{/nameOnly}} ] } }");
      assertThrows(
          section, SearchTemplateException.class, () -> SearchTemplateChecks.check(dangling, 10));
    }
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

    MatchedFields ordinary = new MatchedFields("orders", 3, List.of());
    List<MatchEvidence> word =
        ordinary.explain(Map.of("name", "customer orders"), List.of("name"), Map.of());
    assertEquals(word.size(), 1);
    assertEquals(word.get(0).field(), "name");
    assertEquals(word.get(0).value(), "customer orders");
    assertEquals(word.get(0).subfield(), "name.stemmed");
    assertEquals(word.get(0).mode(), MatchEvidence.WORD);
    assertEquals(word.get(0).query(), "orders");
    List<MatchEvidence> exactName =
        new MatchedFields("Gold", 3, List.of())
            .explain(Map.of("name", "Gold"), List.of("name"), Map.of());
    assertEquals(exactName.get(0).mode(), MatchEvidence.EXACT);
    assertEquals(exactName.get(0).subfield(), "name");
    assertEquals(exactName.get(0).query(), "Gold");
    List<MatchEvidence> prefix =
        new MatchedFields("Go", 2, List.of())
            .explain(Map.of("name", "Gold"), List.of("name"), Map.of());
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

  private RenderedSearchTemplate rendered(String urn, String query) {
    OperationContext bound =
        harness.opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(urn, 1L, "fulltext", null));
    return new SearchV3QueryBuilder(harness.loader, new SearchConfiguration(), null)
        .render(bound, List.of(dataset), query, true, null, false);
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

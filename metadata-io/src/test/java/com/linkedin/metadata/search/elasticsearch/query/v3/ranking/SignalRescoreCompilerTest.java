package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.DoubleMap;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.search.elasticsearch.query.template.MergedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCapabilities;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateContextVariables;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateGates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateJson;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateMustache;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateWordLists;
import com.linkedin.search.template.RankingBooleanMatch;
import com.linkedin.search.template.RankingBooleanOperator;
import com.linkedin.search.template.RankingBooleanValue;
import com.linkedin.search.template.RankingBooleanValueArray;
import com.linkedin.search.template.RankingKeywordMatch;
import com.linkedin.search.template.RankingKeywordPresence;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.RankingValueAggregation;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateRetrieval;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.opensearch.search.rescore.QueryRescoreMode;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.testng.annotations.Test;

public class SignalRescoreCompilerTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String URN = "urn:li:searchTemplate:test";
  private static final double DELTA = 1e-6;
  private static final RankingFields FIELDS =
      new RankingFields(
          List.of("name.text"), List.of("qualifiedName.text"), "name", "qualifiedName", "id");
  private static final SignalRescoreCompiler COMPILER = new SignalRescoreCompiler(1000);
  private static final RankingFieldMappings NO_PROPERTIES = RankingFieldMappings.NO_PROPERTIES;
  private static final Urn TIER = UrnUtils.getUrn("urn:li:structuredProperty:tier");

  @Test
  public void aFlagWritesItsConditionOnceAndTotalModeScalesTheProduct() throws Exception {
    SignalRescoreCompiler.Compiled compiled =
        compile(rescore(flag("hasOwners", RankingSignalKind.FIELD_BOOLEAN, 1.2, 0.5)), "orders");

    JsonNode rescoreQuery = rescoreQuery(compiled);
    JsonNode should = rescoreQuery.at("/bool/should");
    assertEquals(should.size(), 2);
    assertTrue(should.at("/0/constant_score/filter/match_all").isObject());
    assertEquals(should.at("/0/constant_score/boost").asDouble(), 1.0, DELTA);
    JsonNode body = should.at("/1/function_score");
    assertTrue(body.at("/query/match_all").isObject());
    assertEquals(body.get("score_mode").asText(), "multiply");
    assertEquals(body.get("boost_mode").asText(), "replace");
    // The false weight on every document, the true/false ratio on the condition, then 1 / Pmax.
    JsonNode functions = body.get("functions");
    assertEquals(functions.size(), 3);
    assertTrue(functions.at("/0/filter/match_all").isObject());
    assertEquals(functions.at("/0/weight").asDouble(), 0.5, DELTA);
    assertTrue(functions.at("/1/filter/term/hasOwners/value").asBoolean());
    assertEquals(functions.at("/1/weight").asDouble(), 1.2 / 0.5, DELTA);
    assertTrue(functions.at("/2/filter/match_all").isObject());
    assertEquals(functions.at("/2/weight").asDouble(), 1 / 1.2, DELTA);
    assertEquals(rescoreQuery.toString().split("hasOwners", -1).length - 1, 1);

    QueryRescorerBuilder rescorer = compiled.rescorer();
    assertEquals(rescorer.getScoreMode(), QueryRescoreMode.Total);
    assertEquals(rescorer.getQueryWeight(), (float) SignalRescoreCompiler.DEFAULT_TAIL_WEIGHT);
    assertEquals(rescorer.getRescoreQueryWeight(), 1.0f);
    assertEquals(rescorer.windowSize().intValue(), SignalRescoreCompiler.DEFAULT_WINDOW);
    assertEquals(
        compiled.leafClauses(),
        SearchTemplateJson.countLeaves(rescorer.getRescoreQuery().toString()));
  }

  @Test
  public void totalModeKeepsTheQueryScoreOrderOfWindowHitsWithTheSameProduct() throws Exception {
    RankingSignal nameMatch = flag("nameMatch", RankingSignalKind.NAME_MATCH, 1000.0, 1.0);
    RankingSignal tags =
        signal("tags", RankingSignalKind.TAG_WEIGHTS, RankingNormalizationType.NONE, 1.0);
    Map<String, Double> demoting = new HashMap<>();
    for (int i = 0; i < 8; i++) {
      demoting.put("urn:li:tag:demoted" + i, 0.1);
    }
    tags.setTagWeights(new DoubleMap(demoting));

    SignalRescoreCompiler.Compiled compiled = compile(rescore(nameMatch, tags), "orders");

    // P = Pmax: the name matches and no tag demotes.
    Predicate<JsonNode> best =
        filter -> filter.has("match_all") || filter.at("/term/name").isObject();
    // P = L: every tag demotes and the name does not match.
    Predicate<JsonNode> worst =
        filter -> filter.has("match_all") || filter.at("/term/tags_urn").isObject();
    for (Predicate<JsonNode> hit : List.of(best, worst)) {
      float lower = windowScore(compiled, 10f, hit);
      float higher = windowScore(compiled, 11f, hit);
      assertTrue(higher > lower, lower + " vs " + higher);
      assertTrue(lower > 1.0f && higher < 2.001f, lower + " to " + higher);
    }
    assertTrue(windowScore(compiled, 10f, worst) < windowScore(compiled, 10f, best));
    // A tail hit is only tailWeight * q, below every window hit for q up to 1 / tailWeight.
    assertTrue(1e5f * compiled.rescorer().getQueryWeight() <= windowScore(compiled, 0f, worst));
  }

  @Test
  public void scoreSignalSelectsMultiplyAndNeutralWeightsAreSkipped() throws Exception {
    SearchTemplateRankingRescore rescore =
        rescore(
            signal("bm25", RankingSignalKind.SCORE, RankingNormalizationType.LOG_SIGMOID, 3.0),
            flag("deprecated", RankingSignalKind.FIELD_BOOLEAN, 0.5, 1.0),
            flag("hasDescription", RankingSignalKind.FIELD_BOOLEAN, 1.2, 1.0));
    rescore.setTailWeight(1e-4);

    SignalRescoreCompiler.Compiled compiled = compile(rescore, "orders");

    JsonNode functions = functions(compiled);
    assertEquals(functions.size(), 2);
    assertEquals(functions.at("/0/weight").asDouble(), 0.5, DELTA);
    assertEquals(functions.at("/1/weight").asDouble(), 1.2, DELTA);
    assertEquals(compiled.rescorer().getScoreMode(), QueryRescoreMode.Multiply);
    assertEquals(compiled.rescorer().getQueryWeight(), 1.0f);
    assertEquals(compiled.rescorer().getRescoreQueryWeight(), 2.0f, DELTA);
  }

  @Test
  public void applicabilityWrapsEveryFilterAndCountsTheNeutralValueInTheBounds() throws Exception {
    RankingSignal restricted = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 2.0, 1.5);
    restricted.setEntityTypes(new StringArray(List.of("dataset")));
    RankingSignal excluded = flag("plain", RankingSignalKind.FIELD_BOOLEAN, 2.0, 0.5);
    excluded.setExcludedEntityTypes(new StringArray(List.of("tag")));

    SignalRescoreCompiler.Compiled compiled = compile(rescore(restricted, excluded), "orders");

    JsonNode functions = functions(compiled);
    assertEquals(functions.size(), 5);
    assertEquals(functions.at("/0/filter/terms/_entityType/0").asText(), "dataset");
    assertEquals(functions.at("/0/weight").asDouble(), 1.5, DELTA);
    JsonNode owned = functions.at("/1/filter/bool/filter");
    assertEquals(owned.at("/0/terms/_entityType/0").asText(), "dataset");
    assertTrue(owned.at("/1/term/owned/value").asBoolean());
    assertEquals(functions.at("/1/weight").asDouble(), 2.0 / 1.5, DELTA);
    assertEquals(functions.at("/2/filter/bool/must_not/0/terms/_entityType/0").asText(), "tag");
    assertEquals(
        functions.at("/3/filter/bool/filter/0/bool/must_not/0/terms/_entityType/0").asText(),
        "tag");
    // owned is neutral, 1.5 or 2; plain is neutral, 0.5 or 2. Pmax = 2 * 2, L = 1 * 0.5.
    assertEquals(functions.at("/4/weight").asDouble(), 0.25, DELTA);
    assertEquals(inverseLowerBound(restricted, excluded), 2.0f, DELTA);
  }

  @Test
  public void aTrueWeightOfOneWritesTheFalseWeightOnTheNegation() throws Exception {
    RankingSignal signal =
        signal("hasOwners", RankingSignalKind.FIELD_BOOLEAN, RankingNormalizationType.NONE, 1.0);
    signal.setField("hasOwners");

    SignalRescoreCompiler.Compiled compiled = compile(rescore(signal), "orders");

    // NONE reads the false side as 0, which floors to MIN_WEIGHT; Pmax = 1, so no scale.
    JsonNode functions = functions(compiled);
    assertEquals(functions.size(), 1);
    assertTrue(functions.at("/0/filter/bool/must_not/0/term/hasOwners").isObject());
    assertEquals(functions.at("/0/weight").asDouble(), SignalRescoreCompiler.MIN_WEIGHT, 1e-9);
    assertEquals(inverseLowerBound(signal), 1e6f, 1.0f);
  }

  @Test
  public void booleanMatchCombinesValuesByOperator() throws Exception {
    RankingSignal signal = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 1.2, 1.0);
    signal.setBooleanMatch(
        new RankingBooleanMatch()
            .setOperator(RankingBooleanOperator.OR)
            .setValues(
                new RankingBooleanValueArray(
                    List.of(RankingBooleanValue.FALSE, RankingBooleanValue.NOT_EXISTS))));

    JsonNode bool = functions(compile(rescore(signal), "orders")).at("/0/filter/bool");

    assertEquals(bool.at("/should/0/term/owned/value").asBoolean(), false);
    assertTrue(bool.at("/should/1/bool/must_not/0/exists").isObject());
    assertEquals(bool.get("minimum_should_match").asText(), "1");
  }

  @Test
  public void keywordMatchReadsValuesExcludedValuesAndPresence() throws Exception {
    RankingSignal signal = flag("tier", RankingSignalKind.FIELD_KEYWORD, 1.5, 1.0);
    signal.setField("tier");
    signal.setKeywordMatch(
        new RankingKeywordMatch()
            .setOperator(RankingBooleanOperator.AND)
            .setValues(new StringArray(List.of("gold", "certified")))
            .setExcludedValues(new StringArray(List.of("retired")))
            .setPresence(RankingKeywordPresence.EXISTS));

    JsonNode condition = functions(compile(rescore(signal), "orders")).at("/0/filter/bool/filter");

    JsonNode values = condition.at("/0/bool");
    assertEquals(values.at("/filter/0/bool/filter/0/term/tier/value").asText(), "gold");
    assertEquals(values.at("/filter/0/bool/filter/1/term/tier/value").asText(), "certified");
    assertEquals(values.at("/must_not/0/terms/tier/0").asText(), "retired");
    assertTrue(condition.at("/1/exists").isObject());
  }

  @Test
  public void nameMatchTermsTheNameKeywordForTheQueryAndEachExactSynonym() throws Exception {
    Map<String, Object> context = context(" Orders ");
    context.put(
        SearchTemplateContextVariables.EXACT_SYNONYMS,
        SearchTemplateMustache.synonymElements(List.of("purchases"), null));
    RankingSignal signal = flag("nameMatch", RankingSignalKind.NAME_MATCH, 1.3, 1.0);

    JsonNode functions =
        functions(COMPILER.compile(template(rescore(signal)), context, FIELDS, NO_PROPERTIES));

    // The condition, then the 1 / Pmax scale.
    assertEquals(functions.size(), 2);
    JsonNode should = functions.at("/0/filter/bool/should");
    assertEquals(should.size(), 2);
    assertEquals(should.at("/0/term/name/value").asText(), "Orders");
    assertTrue(should.at("/0/term/name/case_insensitive").asBoolean());
    assertEquals(should.at("/1/term/name/value").asText(), "purchases");
  }

  @Test
  public void queryDependentSignalsCompileToTheFalseWeightWhenTheyCannotHold() throws Exception {
    RankingSignal nameMatch = flag("nameMatch", RankingSignalKind.NAME_MATCH, 1.3, 0.8);
    nameMatch.setEntityTypes(new StringArray(List.of("dataset")));
    RankingSignal fqn = flag("fqnMatch", RankingSignalKind.QUALIFIED_NAME_MATCH, 100.0, 0.9);

    JsonNode functions = functions(compile(rescore(nameMatch, fqn), "*"));

    assertEquals(functions.size(), 3);
    assertEquals(functions.at("/0/filter/terms/_entityType/0").asText(), "dataset");
    assertEquals(functions.at("/0/weight").asDouble(), 0.8, DELTA);
    assertTrue(functions.at("/1/filter/match_all").isObject());
    assertEquals(functions.at("/1/weight").asDouble(), 0.9, DELTA);
    // Pmax = 1 (nameMatch is neutral outside datasets) * 0.9.
    assertEquals(functions.at("/2/weight").asDouble(), 1 / 0.9, DELTA);

    // A single token cannot match every term, and a false weight of 1 leaves nothing to run.
    assertNull(
        compile(rescore(flag("allTerms", RankingSignalKind.ALL_TERMS_MATCH, 1.5, 1.0)), "orders"));
  }

  @Test
  public void allTermsMatchNeedsTwoTokensAndReadsOnlyTheNameTextFields() throws Exception {
    RankingSignal signal = flag("allTerms", RankingSignalKind.ALL_TERMS_MATCH, 1.5, 0.9);
    RankingFields fields =
        new RankingFields(
            List.of("name.text", "displayName.text"), List.of(), "name", "qualifiedName", "id");

    JsonNode should =
        functions(
                COMPILER.compile(
                    template(rescore(signal)), context("orders_daily"), fields, NO_PROPERTIES))
            .at("/1/filter/bool/should");

    assertEquals(should.size(), 2);
    assertEquals(should.at("/0/match/name.text/query").asText(), "orders daily");
    assertEquals(should.at("/0/match/name.text/operator").asText(), "AND");
    assertEquals(should.at("/1/match/displayName.text/query").asText(), "orders daily");

    RankingFields noText = new RankingFields(List.of(), List.of(), "name", "qualifiedName", "id");
    JsonNode falseOnly =
        functions(
            COMPILER.compile(
                template(rescore(signal)), context("orders daily"), noText, NO_PROPERTIES));
    assertEquals(falseOnly.size(), 2);
    assertTrue(falseOnly.at("/0/filter/match_all").isObject());
    assertEquals(falseOnly.at("/0/weight").asDouble(), 0.9, DELTA);
  }

  @Test
  public void qualifiedNameMatchTermsTheKeywordsAndPhrasesTheSegments() throws Exception {
    RankingSignal signal = flag("fqnMatch", RankingSignalKind.QUALIFIED_NAME_MATCH, 100.0, 1.0);

    JsonNode should =
        functions(compile(rescore(signal), "prod.sales.orders")).at("/0/filter/bool/should");

    assertEquals(should.size(), 4);
    assertEquals(should.at("/0/term/qualifiedName/value").asText(), "prod.sales.orders");
    assertTrue(should.at("/0/term/qualifiedName/case_insensitive").asBoolean());
    assertEquals(should.at("/1/term/id/value").asText(), "prod.sales.orders");
    assertEquals(
        should.at("/2/match_phrase/qualifiedName.text/query").asText(), "prod sales orders");
    assertEquals(should.at("/3/match_phrase/qualifiedName.text/query").asText(), "sales orders");

    assertNull(compile(rescore(signal), "orders"));
  }

  @Test
  public void nameConventionSignalsReadTheirFields() throws Exception {
    RankingSignal nonProd = flag("nonProd", RankingSignalKind.NON_PRODUCTION_NAME, 0.5, 1.0);
    RankingSignal backup = flag("backup", RankingSignalKind.BACKUP_NAME, 0.4, 1.0);

    JsonNode functions = functions(compile(rescore(nonProd, backup), "orders"));

    JsonNode nonProdFields = functions.at("/0/filter/bool/should");
    assertEquals(
        nonProdFields.at("/0/terms/name.text").size(),
        SignalRescoreCompiler.DEFAULT_NON_PRODUCTION_TERMS.size());
    assertTrue(nonProdFields.at("/1/terms/qualifiedName.text").isArray());
    JsonNode backupPrefixes = functions.at("/1/filter/bool/should");
    assertEquals(backupPrefixes.at("/0/prefix/name/value").asText(), "safe_");
    assertTrue(backupPrefixes.at("/0/prefix/name/case_insensitive").asBoolean());
    assertEquals(backupPrefixes.at("/1/prefix/name/value").asText(), "__");

    nonProd.setKeywordMatch(
        new RankingKeywordMatch()
            .setOperator(RankingBooleanOperator.AND)
            .setValues(new StringArray(List.of("Sandbox", "copy"))));
    JsonNode custom = functions(compile(rescore(nonProd), "orders")).at("/0/filter/bool/should");
    assertEquals(custom.at("/0/bool/filter/0/term/name.text/value").asText(), "sandbox");
    assertEquals(custom.at("/0/bool/filter/1/term/name.text/value").asText(), "copy");
  }

  @Test
  public void excludedNonProductionWordsNarrowTheDefaults() throws Exception {
    RankingSignal nonProd = flag("nonProd", RankingSignalKind.NON_PRODUCTION_NAME, 0.5, 1.0);
    nonProd.setKeywordMatch(
        new RankingKeywordMatch().setExcludedValues(new StringArray(List.of("Dev"))));

    JsonNode condition = functions(compile(rescore(nonProd), "orders")).at("/0/filter/bool");

    assertEquals(
        condition.at("/filter/0/bool/should/0/terms/name.text").size(),
        SignalRescoreCompiler.DEFAULT_NON_PRODUCTION_TERMS.size());
    assertEquals(condition.at("/must_not/0/bool/should/0/terms/name.text/0").asText(), "dev");
  }

  @Test
  public void aListReferenceCompilesLikeTheSameWordsInline() throws Exception {
    RankingSignal inline = flag("nonProd", RankingSignalKind.NON_PRODUCTION_NAME, 0.5, 1.0);
    inline.setKeywordMatch(
        new RankingKeywordMatch()
            .setValues(new StringArray(List.of("sandbox", "scratch")))
            .setExcludedValues(new StringArray(List.of("prod"))));
    RankingSignal listed = flag("nonProd", RankingSignalKind.NON_PRODUCTION_NAME, 0.5, 1.0);
    listed.setKeywordMatch(
        new RankingKeywordMatch().setValuesList("nonProd").setExcludedValuesList("live"));
    SearchTemplateRanking resolved =
        SearchTemplateWordLists.resolveRanking(
            new SearchTemplateRanking().setRescore(rescore(listed)),
            Map.of("nonProd", List.of("sandbox", "scratch"), "live", List.of("prod")));

    assertEquals(
        rescoreQuery(
            COMPILER.compile(builder(resolved).build(), context("orders"), FIELDS, NO_PROPERTIES)),
        rescoreQuery(compile(rescore(inline), "orders")));
    assertThrows(
        SearchTemplateException.class,
        () ->
            SearchTemplateWordLists.resolveRanking(
                new SearchTemplateRanking().setRescore(rescore(listed)),
                Map.of("nonProd", List.of("sandbox"))));
  }

  @Test
  public void tagWeightsAddOneFunctionPerTagAndMultiplyTheBounds() throws Exception {
    RankingSignal tags =
        signal("tags", RankingSignalKind.TAG_WEIGHTS, RankingNormalizationType.NONE, 1.0);
    tags.setTagWeights(
        new DoubleMap(
            Map.of("urn:li:tag:gold", 2.0, "urn:li:tag:legacy", 0.5, "urn:li:tag:old", 0.4)));

    JsonNode functions = functions(compile(rescore(tags), "orders"));

    assertEquals(functions.size(), 4);
    assertEquals(functions.at("/0/filter/term/tags_urn/value").asText(), "urn:li:tag:gold");
    assertEquals(functions.at("/0/weight").asDouble(), 2.0, DELTA);
    assertEquals(functions.at("/3/weight").asDouble(), 0.5, DELTA);
    assertEquals(inverseLowerBound(tags), 1 / (0.5 * 0.4), 1e-4);
  }

  @Test
  public void windowIsSizedClampedToTheWindowStageAndCapped() {
    SearchTemplateRankingRescore rescore =
        rescore(flag("owned", RankingSignalKind.FIELD_BOOLEAN, 1.2, 1.0));
    rescore.setWindow(200).setWindowSizer("tokenCurve");
    assertEquals(compile(rescore, "orders").rescorer().windowSize().intValue(), 50);

    SearchTemplateRanking ranking =
        new SearchTemplateRanking()
            .setRescore(rescore)
            .setSignals(
                new RankingSignalArray(
                    List.of(flag("described", RankingSignalKind.FIELD_BOOLEAN, 1.1, 1.0))))
            .setWindow(150);
    assertEquals(windowFor(new SignalRescoreCompiler(1000), ranking), 150);
    assertEquals(windowFor(new SignalRescoreCompiler(120), ranking), 120);
  }

  @Test
  public void tokenCurveFollowsTheQueryShape() {
    assertEquals(RankingWindow.tokenCurve("orders", 200), 50);
    assertEquals(RankingWindow.tokenCurve("daily orders", 200), 75);
    assertEquals(RankingWindow.tokenCurve("a b c d", 200), 100);
    assertEquals(RankingWindow.tokenCurve("a b c d e", 200), 75);
    assertEquals(RankingWindow.tokenCurve("a b c d e f", 200), 50);
    assertEquals(RankingWindow.tokenCurve("db.orders", 200), 200);
    assertEquals(RankingWindow.tokenCurve("a.b.c.d", 200), 100);
    assertEquals(RankingWindow.tokenCurve("a b c", 30), 30);
    assertEquals(RankingWindow.size("orders", 200, null), 200);
  }

  @Test
  public void nothingCompilesWithoutSignalsOrOnAVectorRung() {
    assertNull(COMPILER.compile(builder(null).build(), context("orders"), FIELDS, NO_PROPERTIES));
    assertNull(
        COMPILER.compile(
            template(new SearchTemplateRankingRescore()),
            context("orders"),
            FIELDS,
            NO_PROPERTIES));

    SearchTemplateRankingRescore rescore =
        rescore(flag("owned", RankingSignalKind.FIELD_BOOLEAN, 1.2, 1.0));
    MergedSearchTemplate vector =
        builder(new SearchTemplateRanking().setRescore(rescore))
            .retrieval(new SearchTemplateRetrieval().setCombine("vector"))
            .build();
    assertNull(COMPILER.compile(vector, context("orders"), FIELDS, NO_PROPERTIES));
    MergedSearchTemplate rerank =
        builder(new SearchTemplateRanking().setRescore(rescore))
            .retrieval(new SearchTemplateRetrieval().setCombine("keywordRerank"))
            .build();
    assertNotNull(COMPILER.compile(rerank, context("orders"), FIELDS, NO_PROPERTIES));
  }

  @Test
  public void unsupportedReportsWhatThisBuildCannotCompile() {
    RankingSignal score =
        signal("bm25", RankingSignalKind.SCORE, RankingNormalizationType.SIGMOID, 2.0);
    assertNull(SignalRescoreCompiler.unsupported(rescore(score)));

    SearchTemplateRankingRescore formula = rescore(score);
    formula.setFormula("pow(bm25 + 1, 0.5)");
    assertNotNull(SignalRescoreCompiler.unsupported(formula));
    assertNull(
        SignalRescoreCompiler.unsupported(
            rescore(
                signal(
                    "usage", RankingSignalKind.FIELD_NUMBER, RankingNormalizationType.LINEAR, 1.0),
                signal(
                    "tier",
                    RankingSignalKind.STRUCTURED_PROPERTY,
                    RankingNormalizationType.NONE,
                    1.0),
                signal(
                    "owned",
                    RankingSignalKind.FIELD_BOOLEAN,
                    RankingNormalizationType.SIGMOID,
                    1.0))));
    assertNotNull(
        SignalRescoreCompiler.unsupported(
            rescore(
                signal(
                    "tags",
                    RankingSignalKind.TAG_WEIGHTS,
                    RankingNormalizationType.BOOLEAN,
                    1.0))));
    assertNotNull(
        SignalRescoreCompiler.unsupported(
            rescore(flag("systemTag", RankingSignalKind.SYSTEM_TAG, 0.3, 1.0))));

    SearchTemplateRankingRescore added = rescore(score);
    added.setAdd(
        new RankingSignalArray(
            List.of(
                signal(
                    "age", RankingSignalKind.FIELD_AGE_DAYS, RankingNormalizationType.NONE, 1.0))));
    assertNotNull(SignalRescoreCompiler.unsupported(added));

    assertThrows(
        SearchTemplateException.class,
        () -> COMPILER.compile(template(formula), context("orders"), FIELDS, NO_PROPERTIES));
  }

  @Test
  public void aWeightPastTheBoundsIsRejected() {
    RankingSignal usage =
        number("usage", RankingSignalKind.FIELD_NUMBER, RankingNormalizationType.LINEAR, 3.0);
    usage.getNormalization().setInputMin(0.0).setInputMax(100.0).setOutputMax(1e13);
    SearchTemplateRankingRescore overflow = rescore(usage);

    assertNotNull(SignalRescoreCompiler.unsupported(overflow));
    assertThrows(SearchTemplateException.class, () -> compile(overflow, "orders"));

    // A power multiplies the boost, so a weight within the bounds can leave them.
    RankingSignal owned = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 1000.0, 1.0);
    SearchTemplateRankingRescore cubed = rescore(owned);
    assertNull(SignalRescoreCompiler.unsupported(cubed));
    cubed.setFormula("pow(owned, 3)");
    assertNotNull(SignalRescoreCompiler.unsupported(cubed));
    assertThrows(
        SearchTemplateException.class,
        () -> SignalRescoreCompiler.checkFormula("pow(owned, 3)", List.of(owned)));
  }

  @Test
  public void productsTheRescorerCannotCarryAreRejected() {
    assertNull(SignalRescoreCompiler.unsupported(rescore(demotingTags(4))));
    // Eleven tags of 0.001 put L near 1e-33, below the 1e-30 floor.
    assertNotNull(SignalRescoreCompiler.unsupported(rescore(demotingTags(11))));
    assertThrows(
        SearchTemplateException.class,
        () -> SignalRescoreCompiler.checkFormula(null, List.of(demotingTags(11))));
  }

  @Test
  public void aSumRunsOneFunctionScorePerMonomialAndSumsTheBounds() throws Exception {
    RankingSignal owned = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 2.0, 0.5);
    RankingSignal described = flag("described", RankingSignalKind.FIELD_BOOLEAN, 3.0, 1.0);
    RankingSignal unused = flag("unused", RankingSignalKind.FIELD_BOOLEAN, 5.0, 0.1);
    SearchTemplateRankingRescore rescore = rescore(owned, described, unused);
    rescore.setFormula("owned + 2 * described");

    SignalRescoreCompiler.Compiled compiled = compile(rescore, "orders");

    JsonNode should = rescoreQuery(compiled).at("/bool/should");
    assertEquals(should.size(), 3);
    assertTrue(should.at("/0/constant_score").isObject());
    // Pmax = 2 + 2 * 3, so each monomial is scaled by its coefficient over 8.
    JsonNode ownedTerm = should.at("/1/function_score/functions");
    assertEquals(ownedTerm.size(), 3);
    assertEquals(ownedTerm.at("/0/weight").asDouble(), 0.5, DELTA);
    assertEquals(ownedTerm.at("/1/weight").asDouble(), 4.0, DELTA);
    assertEquals(ownedTerm.at("/2/weight").asDouble(), 1 / 8.0, DELTA);
    // described: its true weight (its false weight is 1), then 2 / 8, unfiltered.
    JsonNode describedTerm = should.at("/2/function_score/functions");
    assertEquals(describedTerm.size(), 2);
    assertEquals(describedTerm.at("/0/weight").asDouble(), 3.0, DELTA);
    assertTrue(describedTerm.at("/1/filter/match_all").isObject());
    assertEquals(describedTerm.at("/1/weight").asDouble(), 0.25, DELTA);
    assertEquals(should.at("/2/function_score/score_mode").asText(), "multiply");
    // unused is in no monomial, so it contributes nothing.
    assertFalse(compiled.rescorer().getRescoreQuery().toString().contains("unused"));
    assertEquals(compiled.rescorer().getScoreMode(), QueryRescoreMode.Total);
    assertEquals(compiled.rescorer().getRescoreQueryWeight(), 1.0f);
    assertEquals(
        compiled.leafClauses(),
        SearchTemplateJson.countLeaves(compiled.rescorer().getRescoreQuery().toString()));

    // L = 0.5 + 2 * 1, and with a SCORE signal the coefficient is the weight.
    SearchTemplateRankingRescore scored = withScore(owned, described, unused);
    scored.setFormula("bm25 * (owned + 2 * described)");
    SignalRescoreCompiler.Compiled multiplied = compile(scored, "orders");
    assertEquals(multiplied.rescorer().getRescoreQueryWeight(), 1 / 2.5f, DELTA);
    assertEquals(
        rescoreQuery(multiplied).at("/bool/should/1/function_score/functions/1/weight").asDouble(),
        2.0,
        DELTA);
  }

  @Test
  public void powRaisesEveryWeightAndDecayOfTheSignal() throws Exception {
    RankingSignal owned = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 2.0, 0.5);
    SearchTemplateRankingRescore rescore = rescore(owned, linearUsage());
    rescore.setFormula("3 * pow(owned, 2) * usage");

    SignalRescoreCompiler.Compiled compiled = compile(rescore, "orders");

    // One monomial: no sum of monomials, and its coefficient cancels against Pmax.
    JsonNode functions = functions(compiled);
    assertEquals(functions.size(), 7);
    assertEquals(functions.at("/0/weight").asDouble(), 0.25, DELTA);
    assertEquals(functions.at("/1/weight").asDouble(), 16.0, DELTA);
    assertTrue(functions.at("/5/linear").isObject());
    assertEquals(functions.at("/6/weight").asDouble(), 1 / (4.0 * 3.0), DELTA);
    SearchTemplateRankingRescore scored = withScore(owned, linearUsage());
    scored.setFormula("bm25 * 3 * pow(owned, 2) * usage");
    assertEquals(
        compile(scored, "orders").rescorer().getRescoreQueryWeight(), 1 / (0.25f * 0.5f), 1e-3);

    rescore.setFormula("pow(usage, 2)");
    JsonNode squared = functions(compile(rescore, "orders"));
    assertEquals(squared.at("/0/weight").asDouble(), 0.25, DELTA);
    assertEquals(squared.at("/2/weight").asDouble(), 9.0, DELTA);
    assertEquals(squared.at("/3/weight").asDouble(), 9.0, DELTA);
    assertEquals(squared.at("/3/linear/usage/decay").asDouble(), Math.pow(0.5 / 3.0, 2), DELTA);
  }

  @Test
  public void powOfASumExpandsAndTheBoundsSumItsMonomials() throws Exception {
    RankingSignal owned = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 2.0, 0.5);
    RankingSignal described = flag("described", RankingSignalKind.FIELD_BOOLEAN, 3.0, 0.8);
    SearchTemplateRankingRescore rescore = rescore(owned, described);
    rescore.setFormula("pow(owned + described, 2)");

    SignalRescoreCompiler.Compiled compiled = compile(rescore, "orders");

    // Pmax = 4 + 2 * 2 * 3 + 9.
    JsonNode should = rescoreQuery(compiled).at("/bool/should");
    assertEquals(should.size(), 4);
    assertEquals(should.at("/1/function_score/functions/0/weight").asDouble(), 0.25, DELTA);
    assertEquals(should.at("/1/function_score/functions/1/weight").asDouble(), 16.0, DELTA);
    assertEquals(should.at("/2/function_score/functions/4/weight").asDouble(), 2 / 25.0, DELTA);
    assertEquals(should.at("/3/function_score/functions/0/weight").asDouble(), 0.64, DELTA);

    SearchTemplateRankingRescore scored = withScore(owned, described);
    scored.setFormula("bm25 * pow(owned + described, 2)");
    double lowerBound = 0.25 + 2 * 0.5 * 0.8 + 0.64;
    assertEquals(
        compile(scored, "orders").rescorer().getRescoreQueryWeight(), 1 / lowerBound, 1e-4);
  }

  @Test
  public void aScoreSignalIsFactoredOutOnlyWhenEveryMonomialCarriesItAlike() throws Exception {
    RankingSignal bm25 =
        signal("bm25", RankingSignalKind.SCORE, RankingNormalizationType.LOG_SIGMOID, 3.0);
    RankingSignal owned = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 2.0, 0.5);
    RankingSignal described = flag("described", RankingSignalKind.FIELD_BOOLEAN, 3.0, 1.0);

    for (String formula :
        List.of("bm25 * (owned + described)", "pow(bm25, 2) * owned + described * pow(bm25, 2)")) {
      SearchTemplateRankingRescore rescore = rescore(bm25, owned, described);
      rescore.setFormula(formula);
      assertNull(SignalRescoreCompiler.unsupported(rescore), formula);
      SignalRescoreCompiler.Compiled compiled = compile(rescore, "orders");
      assertEquals(compiled.rescorer().getScoreMode(), QueryRescoreMode.Multiply, formula);
      assertEquals(rescoreQuery(compiled).at("/bool/should").size(), 2, formula);
      assertEquals(compiled.rescorer().getRescoreQueryWeight(), 1 / 1.5f, DELTA, formula);
    }

    // A formula that leaves the SCORE signal out does not multiply by the query score.
    SearchTemplateRankingRescore without = rescore(bm25, owned, described);
    without.setFormula("owned + described");
    assertEquals(compile(without, "orders").rescorer().getScoreMode(), QueryRescoreMode.Total);

    for (String formula :
        List.of("bm25 * owned + described", "pow(bm25, 2) * owned + bm25 * described")) {
      SearchTemplateRankingRescore rescore = rescore(bm25, owned, described);
      rescore.setFormula(formula);
      assertNotNull(SignalRescoreCompiler.unsupported(rescore), formula);
      assertThrows(SearchTemplateException.class, () -> compile(rescore, "orders"));
    }
  }

  @Test
  public void aNonePowerMustBeOneFieldValueFactorHas() throws Exception {
    RankingSignal usage =
        number("usage", RankingSignalKind.FIELD_NUMBER, RankingNormalizationType.NONE, 1.0);
    SearchTemplateRankingRescore rescore = rescore(usage);

    rescore.setFormula("pow(usage, 2)");
    assertEquals(
        functions(compile(rescore, "orders")).at("/0/field_value_factor/modifier").asText(),
        "square");
    rescore.setFormula("pow(usage, 0.5)");
    assertEquals(
        functions(compile(rescore, "orders")).at("/0/field_value_factor/modifier").asText(),
        "sqrt");
    rescore.setFormula("pow(usage, 3)");
    assertNotNull(SignalRescoreCompiler.unsupported(rescore));
  }

  @Test
  public void aFormulaTooLargeToRunFailsSelection() {
    List<RankingSignal> signals = new ArrayList<>();
    List<String> names = new ArrayList<>();
    for (int i = 1; i <= RankingPolynomial.MAX_MONOMIALS + 1; i++) {
      signals.add(flag("s" + i, RankingSignalKind.FIELD_BOOLEAN, 2.0, 1.0));
      names.add("s" + i);
    }
    SearchTemplateRankingRescore rescore =
        new SearchTemplateRankingRescore()
            .setSignals(new RankingSignalArray(signals))
            .setFormula(String.join(" + ", names));

    assertNotNull(SignalRescoreCompiler.unsupported(rescore));
    assertEquals(
        SearchTemplateCapabilities.rejectionCode(
            template(rescore),
            false,
            false,
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()),
        SignalRescoreCompiler.REJECTION_CODE);

    rescore.setFormula(String.join(" + ", names.subList(0, RankingPolynomial.MAX_MONOMIALS)));
    assertNull(
        SearchTemplateCapabilities.rejectionCode(
            template(rescore),
            false,
            false,
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
  }

  @Test
  public void aNumberCompilesExactEndsADecayBetweenAndItsMissingValue() throws Exception {
    RankingSignal usage = linearUsage();

    SignalRescoreCompiler.Compiled compiled = compile(rescore(usage), "orders");

    JsonNode functions = functions(compiled);
    assertEquals(functions.size(), 5);
    // Missing reads as 0, so it gets c(0) and every other function requires the field.
    assertTrue(functions.at("/0/filter/bool/must_not/0/exists").isObject());
    assertEquals(functions.at("/0/weight").asDouble(), 0.5, DELTA);
    assertTrue(functions.at("/1/filter/bool/filter/0/exists").isObject());
    assertEquals(functions.at("/1/filter/bool/must_not/0/range/usage/from").asDouble(), 0.0);
    assertEquals(functions.at("/1/weight").asDouble(), 0.5, DELTA);
    assertEquals(functions.at("/2/filter/range/usage/from").asDouble(), 100.0);
    assertTrue(functions.at("/2/filter/range/usage/include_lower").asBoolean());
    assertEquals(functions.at("/2/weight").asDouble(), 3.0, DELTA);
    JsonNode decay = functions.at("/3/linear");
    assertEquals(decay.at("/usage/origin").asDouble(), 100.0, DELTA);
    assertEquals(decay.at("/usage/scale").asDouble(), 100.0, DELTA);
    assertEquals(decay.at("/usage/decay").asDouble(), 0.5 / 3.0, DELTA);
    assertEquals(decay.get("multi_value_mode").asText(), "MIN");
    assertEquals(functions.at("/3/weight").asDouble(), 3.0, DELTA);
    assertEquals(functions.at("/3/filter/bool/filter/0/range/usage/from").asDouble(), 0.0, DELTA);
    assertEquals(functions.at("/4/weight").asDouble(), 1 / 3.0, DELTA);
    assertEquals(inverseLowerBound(usage), 2.0f, DELTA);
  }

  @Test
  public void aDecreasingCurvePutsTheOriginAtTheLowEnd() throws Exception {
    RankingSignal staleness =
        number(
            "staleness",
            RankingSignalKind.FIELD_NUMBER,
            RankingNormalizationType.LINEAR_DECAY,
            2.0);
    staleness.getNormalization().setScale(10.0).setOutputMin(0.5).setOutputMax(2.0);

    JsonNode functions = functions(compile(rescore(staleness), "orders"));

    // c(0) = 2^2 at the origin, c(10) = 0.5^2 at the far end.
    JsonNode decay = functions.at("/3/linear");
    assertEquals(decay.at("/staleness/origin").asDouble(), 0.0, DELTA);
    assertEquals(decay.at("/staleness/scale").asDouble(), 10.0, DELTA);
    assertEquals(decay.at("/staleness/decay").asDouble(), 0.25 / 4.0, DELTA);
    assertEquals(decay.get("multi_value_mode").asText(), "MAX");
    assertEquals(functions.at("/3/weight").asDouble(), 4.0, DELTA);
    assertEquals(functions.at("/0/weight").asDouble(), 4.0, DELTA);
    assertEquals(functions.at("/1/weight").asDouble(), 4.0, DELTA);
    assertEquals(functions.at("/2/weight").asDouble(), 0.25, DELTA);
    // MAX reads the value farthest from the low origin, so a value below it leaves the decay for
    // the low end's weight.
    assertEquals(
        functions.at("/3/filter/bool/must_not/1/range/staleness/to").asDouble(), 0.0, DELTA);
    assertEquals(functions.at("/4/filter/bool/filter/1/range/staleness/to").asDouble(), 0.0, DELTA);
    assertFalse(functions.at("/4/filter/bool/filter/1/range/staleness/include_upper").asBoolean());
    assertEquals(functions.at("/4/weight").asDouble(), 4.0, DELTA);
  }

  @Test
  public void valueAggregationPicksThePartitionAndTheDecayMode() throws Exception {
    assertEquals(decayMode(RankingValueAggregation.MIN), "MAX");
    assertEquals(decayMode(RankingValueAggregation.AVERAGE), "AVG");
    assertEquals(decayMode(RankingValueAggregation.SUM), "MIN");

    // With MIN, the low end holds a document when any value is at or below it, and a value above
    // the high end leaves the decay for the high end's weight.
    RankingSignal minimum = linearUsage();
    minimum.setValueAggregation(RankingValueAggregation.MIN);
    JsonNode functions = functions(compile(rescore(minimum), "orders"));
    assertEquals(functions.at("/1/filter/range/usage/to").asDouble(), 0.0);
    assertTrue(functions.at("/1/filter/range/usage/include_upper").asBoolean());
    assertEquals(functions.at("/4/filter/bool/filter/1/range/usage/from").asDouble(), 100.0);
    assertEquals(functions.at("/4/weight").asDouble(), 3.0, DELTA);
  }

  @Test
  public void aStructuredPropertyReadsItsResolvedFieldAndIsNeutralWhenMissing() throws Exception {
    RankingSignal tier =
        signal("tier", RankingSignalKind.STRUCTURED_PROPERTY, RankingNormalizationType.LINEAR, 1.0);
    tier.setPropertyUrn(TIER);
    tier.getNormalization().setInputMin(0.0).setInputMax(10.0).setOutputMin(0.5).setOutputMax(2.0);
    RankingFieldMappings resolver =
        RankingFieldMappings.allMapped(
            urn -> TIER.equals(urn) ? "structuredProperties.tier" : null);

    JsonNode functions =
        functions(COMPILER.compile(template(rescore(tier)), context("orders"), FIELDS, resolver));

    assertEquals(functions.size(), 4);
    assertTrue(functions.at("/2/linear/structuredProperties.tier").isObject());
    assertEquals(functions.at("/3/weight").asDouble(), 0.5, DELTA);
    // A missing property is neutral, so the bound is the low end: 0.5.
    assertEquals(
        COMPILER
            .compile(template(withScore(tier)), context("orders"), FIELDS, resolver)
            .rescorer()
            .getRescoreQueryWeight(),
        2.0f,
        DELTA);

    tier.getNormalization().setOutputMin(1.5);
    assertEquals(
        COMPILER
            .compile(template(withScore(tier)), context("orders"), FIELDS, resolver)
            .rescorer()
            .getRescoreQueryWeight(),
        1.0f,
        DELTA);

    // Not numeric, or no definition: neutral, so nothing compiles.
    assertNull(COMPILER.compile(template(rescore(tier)), context("orders"), FIELDS, NO_PROPERTIES));
  }

  /**
   * A number or age signal on a field a searched index does not map is neutral, since a decay on an
   * unmapped field fails that index's shards. An age asks for a date mapping.
   */
  @Test
  public void aNumberOrAgeSignalOnAnUnmappedFieldIsNeutral() throws Exception {
    RankingSignal usage =
        number("usage", RankingSignalKind.FIELD_NUMBER, RankingNormalizationType.LINEAR, 1.0);
    RankingSignal age =
        number("age", RankingSignalKind.FIELD_AGE_DAYS, RankingNormalizationType.LINEAR_DECAY, 1.0);
    List<String> asked = new ArrayList<>();
    RankingFieldMappings unmapped =
        new RankingFieldMappings(
            urn -> null,
            (field, date) -> {
              asked.add(field + ":" + date);
              return false;
            });

    assertNull(COMPILER.compile(template(rescore(usage)), context("orders"), FIELDS, unmapped));
    assertNull(COMPILER.compile(template(rescore(age)), context("orders"), FIELDS, unmapped));
    assertEquals(asked, List.of("usage:false", "age:true"));
    assertNotNull(
        COMPILER.compile(template(rescore(usage)), context("orders"), FIELDS, NO_PROPERTIES));
  }

  @Test
  public void noneIsTheValueThroughFieldValueFactorClampedToOne() throws Exception {
    RankingSignal usage =
        number("usage", RankingSignalKind.FIELD_NUMBER, RankingNormalizationType.NONE, 2.0);

    SignalRescoreCompiler.Compiled compiled = compile(rescore(usage), "orders");

    JsonNode functions = functions(compiled);
    assertEquals(functions.size(), 1);
    assertTrue(functions.at("/0/filter/bool/filter/0/exists").isObject());
    assertEquals(functions.at("/0/filter/bool/must_not/0/range/usage/to").asDouble(), 1.0);
    assertFalse(functions.at("/0/filter/bool/must_not/0/range/usage/include_upper").asBoolean());
    assertEquals(functions.at("/0/field_value_factor/field").asText(), "usage");
    assertEquals(functions.at("/0/field_value_factor/factor").asDouble(), 1.0, DELTA);
    assertEquals(functions.at("/0/field_value_factor/missing").asDouble(), 1.0, DELTA);
    assertEquals(functions.at("/0/field_value_factor/modifier").asText(), "square");
    assertEquals(inverseLowerBound(usage), 1.0f, DELTA);

    usage.setBoost(0.6);
    assertEquals(
        functions(compile(rescore(usage), "orders")).at("/0/field_value_factor/modifier").asText(),
        "sqrt");
  }

  @Test
  public void anAgeDecaysFromTheEnginesNow() throws Exception {
    RankingSignal freshness =
        number(
            "modified",
            RankingSignalKind.FIELD_AGE_DAYS,
            RankingNormalizationType.LINEAR_DECAY,
            1.0);
    freshness.getNormalization().setScale(30.0).setOutputMin(0.5).setOutputMax(2.0);

    JsonNode functions = functions(compile(rescore(freshness), "orders"));

    // A missing age is neutral: no missing function. The newest value is exact, so no part of the
    // range leaves the decay.
    assertEquals(functions.size(), 4);
    // The newest value at or after now: the full weight.
    assertEquals(functions.at("/0/filter/range/modified/from").asText(), "now");
    assertEquals(functions.at("/0/weight").asDouble(), 2.0, DELTA);
    // Every value at least 30 days old: the low weight.
    assertEquals(functions.at("/1/filter/bool/must_not/0/range/modified/from").asText(), "now-30d");
    assertEquals(functions.at("/1/weight").asDouble(), 0.5, DELTA);
    JsonNode decay = functions.at("/2/linear");
    assertEquals(decay.at("/modified/origin").asText(), "now");
    assertEquals(decay.at("/modified/scale").asText(), "30d");
    assertEquals(decay.at("/modified/decay").asDouble(), 0.25, DELTA);
    assertEquals(decay.get("multi_value_mode").asText(), "MIN");
    assertEquals(functions.at("/3/weight").asDouble(), 0.5, DELTA);

    freshness.setValueAggregation(RankingValueAggregation.MIN);
    assertEquals(
        functions(compile(rescore(freshness), "orders")).at("/2/linear/multi_value_mode").asText(),
        "MAX");
  }

  @Test
  public void aFlagKindReadsItsNormalizationAtOneAndZero() throws Exception {
    RankingSignal owned =
        signal("owned", RankingSignalKind.FIELD_BOOLEAN, RankingNormalizationType.LINEAR, 1.0);
    owned.setField("owned");
    owned.getNormalization().setInputMin(0.0).setInputMax(1.0).setOutputMin(0.5).setOutputMax(2.0);

    JsonNode functions = functions(compile(rescore(owned), "orders"));

    assertEquals(functions.at("/0/weight").asDouble(), 0.5, DELTA);
    assertEquals(functions.at("/1/weight").asDouble(), 2.0 / 0.5, DELTA);
  }

  /**
   * The engine's float32 window score of a hit with first-stage score {@code q} whose filters are
   * those {@code matches} accepts: {@code query_weight * q + rescore_query_weight * s}, with {@code
   * s} the sum of the rescore query's clauses and each {@code function_score} the product of its
   * matching weights.
   */
  private static float windowScore(
      SignalRescoreCompiler.Compiled compiled, float q, Predicate<JsonNode> matches)
      throws Exception {
    double sum = 0;
    for (JsonNode clause : rescoreQuery(compiled).at("/bool/should")) {
      if (clause.has("constant_score")) {
        sum += clause.at("/constant_score/boost").asDouble();
        continue;
      }
      double product = 1;
      for (JsonNode function : clause.at("/function_score/functions")) {
        if (matches.test(function.get("filter"))) {
          product *= (float) function.get("weight").asDouble();
        }
      }
      sum += product;
    }
    QueryRescorerBuilder rescorer = compiled.rescorer();
    float primary = q * rescorer.getQueryWeight();
    return primary + (float) sum * rescorer.getRescoreQueryWeight();
  }

  private static RankingSignal demotingTags(int count) {
    RankingSignal tags =
        signal("tags", RankingSignalKind.TAG_WEIGHTS, RankingNormalizationType.NONE, 1.0);
    Map<String, Double> weights = new HashMap<>();
    for (int i = 0; i < count; i++) {
      weights.put("urn:li:tag:demoted" + i, 0.001);
    }
    return tags.setTagWeights(new DoubleMap(weights));
  }

  private static String decayMode(RankingValueAggregation aggregation) throws Exception {
    RankingSignal usage = linearUsage();
    usage.setValueAggregation(aggregation);
    return functions(compile(rescore(usage), "orders")).at("/3/linear/multi_value_mode").asText();
  }

  private static RankingSignal linearUsage() {
    RankingSignal usage =
        number("usage", RankingSignalKind.FIELD_NUMBER, RankingNormalizationType.LINEAR, 1.0);
    usage
        .getNormalization()
        .setInputMin(0.0)
        .setInputMax(100.0)
        .setOutputMin(0.5)
        .setOutputMax(3.0);
    return usage;
  }

  private static RankingSignal number(
      String name, RankingSignalKind kind, RankingNormalizationType type, double boost) {
    return signal(name, kind, type, boost).setField(name);
  }

  private static int windowFor(SignalRescoreCompiler compiler, SearchTemplateRanking ranking) {
    return compiler
        .compile(builder(ranking).build(), context("orders"), FIELDS, NO_PROPERTIES)
        .rescorer()
        .windowSize();
  }

  private static SignalRescoreCompiler.Compiled compile(
      SearchTemplateRankingRescore rescore, String query) {
    return COMPILER.compile(template(rescore), context(query), FIELDS, NO_PROPERTIES);
  }

  /** {@code 1 / L} of {@code signals}: the multiply row's rescore weight, with a SCORE signal. */
  private static float inverseLowerBound(RankingSignal... signals) {
    SignalRescoreCompiler.Compiled compiled = compile(withScore(signals), "orders");
    assertEquals(compiled.rescorer().getScoreMode(), QueryRescoreMode.Multiply);
    return compiled.rescorer().getRescoreQueryWeight();
  }

  private static JsonNode rescoreQuery(SignalRescoreCompiler.Compiled compiled) throws Exception {
    assertNotNull(compiled);
    return JSON.readTree(compiled.rescorer().getRescoreQuery().toString());
  }

  /**
   * A flag whose true-to-false ratio is outside the weight bounds keeps two functions, one on the
   * condition and one on its negation, rather than a ratio weight it cannot carry.
   */
  @Test
  public void aFlagRatioOutsideTheBoundsFallsBackToTwoFunctions() throws Exception {
    RankingSignal ratio = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 2.0, 0.5);
    RankingSignal wide = flag("wide", RankingSignalKind.FIELD_BOOLEAN, 1000.0, 1e-4);

    assertFalse(functions(compile(rescore(ratio), "orders")).toString().contains("must_not"));
    JsonNode fallback = functions(compile(rescore(wide), "orders"));
    assertTrue(fallback.toString().contains("must_not"), fallback.toString());
    for (JsonNode function : fallback) {
      double weight = function.path("weight").asDouble(1.0);
      assertTrue(
          weight >= SignalRescoreCompiler.MIN_WEIGHT * (1 - 1e-6)
              && weight <= SignalRescoreCompiler.MAX_WEIGHT * (1 + 1e-6),
          fallback.toString());
    }
  }

  /**
   * With a SCORE signal the rescorer multiplies the query score by {@code P / L} in float, so a
   * product range that would overflow for ordinary scores is rejected; without SCORE it is not.
   */
  @Test
  public void aScoreRankingRejectsAProductRangeTheFloatProductCannotCarry() {
    RankingSignal[] wide = {
      flag("a", RankingSignalKind.FIELD_BOOLEAN, 1e6, 1e-6),
      flag("b", RankingSignalKind.FIELD_BOOLEAN, 1e6, 1e-6),
      flag("c", RankingSignalKind.FIELD_BOOLEAN, 1e6, 1e-6)
    };

    assertNull(SignalRescoreCompiler.unsupported(rescore(wide)));
    assertNotNull(SignalRescoreCompiler.unsupported(withScore(wide)));
  }

  /** A tailWeight outside its bounds fails selection, whatever the write check let through. */
  @Test
  public void aTailWeightOutsideItsBoundsIsUnsupported() {
    RankingSignal owned = flag("owned", RankingSignalKind.FIELD_BOOLEAN, 2.0, 1.0);

    assertNull(SignalRescoreCompiler.unsupported(rescore(owned).setTailWeight(1e-12)));
    assertNotNull(SignalRescoreCompiler.unsupported(rescore(owned).setTailWeight(1e-13)));
    assertNotNull(SignalRescoreCompiler.unsupported(rescore(owned).setTailWeight(1e-2)));
  }

  /**
   * The functions of the first monomial: in total mode the {@code function_score} after the
   * constant 1, in multiply mode the rescore query itself or the first clause of its sum.
   */
  private static JsonNode functions(SignalRescoreCompiler.Compiled compiled) throws Exception {
    JsonNode query = rescoreQuery(compiled);
    if (compiled.rescorer().getScoreMode() == QueryRescoreMode.Total) {
      assertTrue(query.at("/bool/should/0/constant_score").isObject());
      return query.at("/bool/should/1/function_score/functions");
    }
    return query.has("function_score")
        ? query.at("/function_score/functions")
        : query.at("/bool/should/0/function_score/functions");
  }

  private static Map<String, Object> context(String query) {
    Map<String, Object> context = new HashMap<>();
    context.put(SearchTemplateContextVariables.UNQUOTED, query);
    context.put(SearchTemplateContextVariables.EXACT_SYNONYMS, List.of());
    return context;
  }

  private static MergedSearchTemplate template(SearchTemplateRankingRescore rescore) {
    return builder(new SearchTemplateRanking().setRescore(rescore)).build();
  }

  private static MergedSearchTemplate.MergedSearchTemplateBuilder builder(
      SearchTemplateRanking ranking) {
    return MergedSearchTemplate.builder()
        .urn(URN)
        .dialect(SearchTemplateDialect.ELASTICSEARCH.name())
        .queryFragments(Map.of())
        .parameters(Map.of())
        .chain(List.of(URN))
        .ranking(ranking);
  }

  private static SearchTemplateRankingRescore rescore(RankingSignal... signals) {
    return new SearchTemplateRankingRescore().setSignals(new RankingSignalArray(List.of(signals)));
  }

  /** {@code signals} after a {@code bm25} SCORE signal, which selects the multiply row. */
  private static SearchTemplateRankingRescore withScore(RankingSignal... signals) {
    List<RankingSignal> all = new ArrayList<>();
    all.add(signal("bm25", RankingSignalKind.SCORE, RankingNormalizationType.LOG_SIGMOID, 1.0));
    all.addAll(List.of(signals));
    return new SearchTemplateRankingRescore().setSignals(new RankingSignalArray(all));
  }

  private static RankingSignal flag(
      String name, RankingSignalKind kind, double whenTrue, double whenFalse) {
    RankingSignal signal = signal(name, kind, RankingNormalizationType.BOOLEAN, 1.0);
    signal.getNormalization().setTrueValue(whenTrue).setFalseValue(whenFalse);
    if (kind == RankingSignalKind.FIELD_BOOLEAN) {
      signal.setField(name);
    }
    return signal;
  }

  private static RankingSignal signal(
      String name, RankingSignalKind kind, RankingNormalizationType type, double boost) {
    return new RankingSignal()
        .setName(name)
        .setKind(kind)
        .setBoost(boost)
        .setNormalization(new RankingNormalization().setType(type));
  }
}

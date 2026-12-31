package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_FULLTEXT_URN;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.TestEntitySpecBuilder;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.ExactMatchConfiguration;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchFieldConfig;
import com.linkedin.metadata.search.elasticsearch.query.v3.SearchV3QueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.SignalRescoreCompiler;
import com.linkedin.search.template.HighlightFieldOverrides;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.SearchFieldBoost;
import com.linkedin.search.template.SearchFieldBoostArray;
import com.linkedin.search.template.SearchFieldOverrides;
import com.linkedin.search.template.SearchTemplateBoost;
import com.linkedin.search.template.SearchTemplateBoostArray;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateLadder;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateSearchType;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class SearchTemplateMergeTest extends SearchTemplateFixture {
  @Test
  public void testRenderAndParentMerge() {
    SearchTemplateProperties fulltext = body("Fulltext", FULLTEXT_QUERY, null);
    fulltext.setFunctionScore(
        """
        { "functions": [], "score_mode": "multiply", "boost_mode": "multiply" }
        """);
    fulltext.setParameters(new StringMap(Map.of("deprecatedBoost", "0.25")));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, fulltext, 50L);
    String child = "urn:li:searchTemplate:mergeChild";
    SearchTemplateProperties lineage = parentOf("Child", SEARCH_TEMPLATE_FULLTEXT_URN);
    store(child, lineage, 20L);

    SearchTemplateRenderer renderer =
        new SearchTemplateRenderer(loader, new SearchConfiguration(), null);
    OperationContext bound =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(child, 50L, "fulltext", null));
    String rendered =
        renderer.render(bound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true).toString();
    assertTrue(rendered.contains("simple_query_string"));
    assertTrue(rendered.contains("orders"));
    assertTrue(rendered.contains("function_score"));
    assertTrue(rendered.contains("multiply"));
    assertTrue(bound.getSearchContext().getResolvedSearchTemplate().getHighlightFields().isEmpty());

    MergedSearchTemplate merged = loader.load(opContext, child);
    assertTrue(merged.getChain().contains(SEARCH_TEMPLATE_FULLTEXT_URN));
    assertEquals(merged.getLastModified(), 50L);
    fulltext.setQuery("{ \"term\": { \"name\": \"{{query}}\" } }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, fulltext);
    assertTrue(loader.load(opContext, child).getQuery().contains("bool"));
    expire();
    assertTrue(loader.load(opContext, child).getQuery().contains("term"));
  }

  @Test
  public void testSearchTypeInheritsUntilTheChildSetsIt() {
    String parent = "urn:li:searchTemplate:searchTypeParent";
    String child = "urn:li:searchTemplate:searchTypeChild";
    SearchTemplateProperties parentBody = body("Parent", "{ \"match_all\": {} }", null);
    store(parent, parentBody);
    assertNull(loader.load(opContext, parent).getSearchType());

    parentBody.setSearchType(SearchTemplateSearchType.DFS_QUERY_THEN_FETCH);
    store(parent, parentBody);
    store(child, parentOf("Child", parent));
    expire();
    assertEquals(
        loader.load(opContext, child).getSearchType(),
        SearchTemplateSearchType.DFS_QUERY_THEN_FETCH);

    SearchTemplateProperties override = parentOf("Child", parent);
    override.setSearchType(SearchTemplateSearchType.QUERY_THEN_FETCH);
    store(child, override);
    expire();
    assertEquals(
        loader.load(opContext, child).getSearchType(), SearchTemplateSearchType.QUERY_THEN_FETCH);
  }

  @Test
  public void testFieldLayersIgnoreSearchTier() {
    List<SearchFieldConfig> pdl =
        SearchTemplateFields.pdlQueryFields(List.of(TestEntitySpecBuilder.getSpec()));
    assertFalse(pdl.isEmpty());
    assertTrue(pdl.stream().noneMatch(field -> field.fieldName().contains("_search.tier")));
    SearchFieldOverrides remove = new SearchFieldOverrides();
    remove.setRemove(new StringArray(pdl.get(0).fieldName()));
    List<SearchFieldConfig> without = SearchTemplateFields.applyTemplate(pdl, remove);
    assertEquals(without.size(), pdl.size() - 1);
    SearchFieldOverrides replace = new SearchFieldOverrides();
    SearchFieldBoost boost = new SearchFieldBoost();
    boost.setFieldName("name");
    boost.setBoost(10.0);
    replace.setReplace(new SearchFieldBoostArray(boost));
    List<SearchFieldConfig> replaced = SearchTemplateFields.applyTemplate(pdl, replace);
    assertEquals(replaced.size(), 1);
    assertEquals(replaced.get(0).fieldName(), "name");
    String existing = pdl.get(0).fieldName();
    SearchFieldOverrides override = new SearchFieldOverrides();
    SearchFieldBoost weight = new SearchFieldBoost();
    weight.setFieldName(existing);
    weight.setBoost(10.0);
    override.setOverride(new SearchFieldBoostArray(weight));
    List<SearchFieldConfig> overridden = SearchTemplateFields.applyTemplate(pdl, override);
    assertEquals(overridden.size(), pdl.size());
    assertEquals(
        overridden.stream()
            .filter(field -> field.fieldName().equals(existing))
            .findFirst()
            .get()
            .boost(),
        10.0f);
    SearchFieldOverrides missing = new SearchFieldOverrides();
    SearchFieldBoost unknown = new SearchFieldBoost();
    unknown.setFieldName("notAQueriedField");
    unknown.setBoost(3.0);
    missing.setOverride(new SearchFieldBoostArray(unknown));
    assertThrows(
        SearchTemplateException.class, () -> SearchTemplateFields.applyTemplate(pdl, missing));
    assertEquals(
        SearchTemplateFields.applyTemplate(pdl, new SearchFieldOverrides()).size(), pdl.size());
    assertEquals(
        SearchTemplateFields.applyHighlight(
                SearchTemplateFields.pdlHighlightFields(List.of(TestEntitySpecBuilder.getSpec())),
                new HighlightFieldOverrides())
            .size(),
        pdl.size());
  }

  @Test
  public void testChecks() {
    SearchTemplateProperties ok = body("Ok", "{ \"match_all\": {} }", LIST_SCORE);
    SearchTemplateChecks.check(ok, 1024);

    SearchTemplateProperties removed = body("Removed", "{ \"term\": { \"removed\": true } }", null);
    SearchTemplateChecks.check(removed, 1024);
    SearchTemplateProperties entityType =
        body("Type", "{ \"term\": { \"_entityType\": \"dataset\" } }", null);
    SearchTemplateChecks.check(entityType, 1024);

    SearchTemplateProperties script =
        body("Script", "{ \"script\": { \"script\": { \"source\": \"1\" } } }", null);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(script, 1024));

    SearchTemplateProperties lookup =
        body(
            "Lookup",
            "{ \"terms\": { \"user\": { \"index\": \"users\", \"id\": \"1\", \"path\": \"followers\" } } }",
            null);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(lookup, 1024));

    SearchTemplateProperties minScore = body("Min", "{ \"match_all\": {} }", null);
    minScore.setFunctionScore("{ \"functions\": [], \"min_score\": 1 }");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(minScore, 1024));

    SearchTemplateProperties rescoreReplace = body("Rescore", "{ \"match_all\": {} }", LIST_SCORE);
    rescoreReplace.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} } } }");
    assertThrows(
        SearchTemplateException.class, () -> SearchTemplateChecks.check(rescoreReplace, 1024));

    SearchTemplateProperties partial =
        body("Partial", "{ \"match_all\": {} } {{> /etc/passwd}}", null);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(partial, 1024));

    SearchTemplateProperties unknown =
        body("Unknown", "{ \"no_such_query\": { \"foo\": \"bar\" } }", null);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(unknown, 1024));

    SearchTemplateProperties knn = body("Knn", "{ \"match_all\": {} }", null);
    knn.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    SearchTemplateChecks.check(knn, 1024);

    SearchTemplateProperties knnScript = body("KnnScript", "{ \"match_all\": {} }", null);
    knnScript.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10, \"script\": {} }");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(knnScript, 1024));

    SearchTemplateProperties knnSort = body("KnnSort", "{ \"match_all\": {} }", null);
    knnSort.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    knnSort.setSort("[ { \"_score\": { \"order\": \"desc\" } } ]");
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(knnSort, 1024));

    SearchTemplateProperties sortedRescore = body("Sorted", "{ \"match_all\": {} }", null);
    sortedRescore.setSort("[ { \"urn\": { \"order\": \"asc\" } } ]");
    sortedRescore.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} } } }");
    assertThrows(
        SearchTemplateException.class, () -> SearchTemplateChecks.check(sortedRescore, 1024));

    StringBuilder clauses = new StringBuilder();
    for (int i = 0; i < 5; i++) {
      if (i > 0) {
        clauses.append(", ");
      }
      clauses.append("{ \"match_all\": {} }");
    }
    SearchTemplateProperties probe =
        body("Probe", "{ \"bool\": { \"should\": [ " + clauses + " ] } }", null);
    SearchTemplateException overflow =
        expectThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(probe, 4));
    assertTrue(overflow.getMessage().contains("leaf clauses"));

    SearchTemplateProperties postgres = body("Pg", "to_tsquery('simple', '{{query}}')", null);
    postgres.setDialect(SearchTemplateDialect.POSTGRES);
    postgres.setFunctionScore("not json {{query}}");
    SearchTemplateChecks.check(postgres, 1024);
  }

  @Test
  public void testUnescapedUserTextIsRejected() {
    assertThrows(
        SearchTemplateException.class,
        () ->
            SearchTemplateChecks.check(
                body("Triple", "{ \"match\": { \"name\": { \"query\": \"{{{query}}}\" } } }", null),
                1024));
    assertThrows(
        SearchTemplateException.class,
        () ->
            SearchTemplateChecks.check(
                body("Delimiter", "{ \"match_all\": {} } {{=<% %>=}}", null), 1024));
    for (String name : List.of("query", "raw", "escaped", "unquoted", "notAContextName")) {
      assertThrows(
          SearchTemplateException.class,
          () ->
              SearchTemplateChecks.check(
                  body(
                      "Unescaped",
                      "{ \"match\": { \"name\": { \"query\": \"{{&" + name + "}}\" } } }",
                      null),
                  1024));
    }
    SearchTemplateChecks.check(
        body(
            "Fields",
            "{ \"simple_query_string\": { \"query\": \"{{query}}\", \"fields\": {{&defaultQueryFieldsJson}} } }",
            null),
        1024);
    SearchTemplateChecks.check(
        body(
            "Structured",
            "{ \"bool\": { \"should\": [ {{&structuredQuery}}, { \"match_all\": {} } ], \"minimum_should_match\": 1 } }",
            null),
        1024);
    SearchTemplateChecks.check(body("Hole", HOLE_QUERY, null), 1024);
  }

  @Test
  public void testSynonymSampleIsCountedAtTheCap() {
    assertEquals(
        ((List<?>) SearchTemplateMustache.validationContext("").get("synonyms")).size(),
        SearchTemplateNormalizationPolicy.MAX_SYNONYM_CAP);
    String heavy = synonymBlock(200);
    Map<String, Object> once = new LinkedHashMap<>(SearchTemplateMustache.validationContext(heavy));
    once.put("synonyms", List.of("production"));
    int oneCopy = SearchTemplateJson.countLeaves(SearchTemplateMustache.render(heavy, once));
    assertTrue(oneCopy <= 1024, String.valueOf(oneCopy));
    assertTrue(oneCopy * SearchTemplateNormalizationPolicy.MAX_SYNONYM_CAP > 1024);
    assertThrows(
        SearchTemplateException.class,
        () -> SearchTemplateChecks.check(body("Heavy", heavy, null), 1024));
    SearchTemplateChecks.check(body("Within", synonymBlock(1), null), 1024);
  }

  private static String synonymBlock(int copies) {
    StringBuilder clauses = new StringBuilder();
    for (int i = 0; i < copies; i++) {
      if (i > 0) {
        clauses.append(',');
      }
      clauses.append("{ \"match_all\": {} }");
    }
    return """
        {
          "bool": {
            "should": [
              {{#synonyms}}
              %s,
              {{/synonyms}}
              { "match_all": {} }
            ]
          }
        }
        """
        .formatted(clauses);
  }

  @Test
  public void testRenderUsesEntityTypesFactorsAndStripsColons() {
    SearchConfiguration search = new SearchConfiguration();
    ExactMatchConfiguration exact = new ExactMatchConfiguration();
    exact.setPrefixFactor(1.1f);
    search.setExactMatch(exact);
    String entityName = TestEntitySpecBuilder.getSpec().getName();
    store(
        SEARCH_TEMPLATE_FULLTEXT_URN,
        body(
            "Fulltext",
            "{ \"term\": { \""
                + entityName
                + "\": { \"value\": \"{{query}}\", \"boost\": {{prefixFactor}} } } }",
            null));
    store(
        "urn:li:searchTemplate:other",
        body("Other", "{ \"term\": { \"name\": \"{{query}}-other\" } }", null));
    SearchTemplateRenderer renderer = new SearchTemplateRenderer(loader, search, null);
    OperationContext bound =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    String rendered =
        renderer
            .render(bound, List.of(TestEntitySpecBuilder.getSpec()), ":orders", true)
            .toString();
    assertTrue(
        rendered.contains("\"boost\" : 1.1") || rendered.contains("\"boost\":1.1"), rendered);
    assertFalse(rendered.contains("1.100000023841858"), rendered);
    assertFalse(rendered.contains(":orders"), rendered);
    assertTrue(rendered.contains("orders"), rendered);

    OperationContext other =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate("urn:li:searchTemplate:other", 1L, "fulltext", null));
    String otherRendered =
        renderer.render(other, List.of(TestEntitySpecBuilder.getSpec()), "orders", true).toString();
    assertTrue(otherRendered.contains("orders-other"), otherRendered);
    assertFalse(otherRendered.contains("1.1"), otherRendered);
  }

  @Test
  public void testKnnInheritsUnlessCleared() {
    SearchTemplateProperties fulltext = body("Fulltext", "{ \"match_all\": {} }", null);
    fulltext.setKnn(
        "{ \"field\": \"embeddings.vector\", \"k\": 50, \"keyword_weight\": 0.5, \"vector_weight\": 2.0 }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, fulltext);
    SearchTemplateProperties child = parentOf("Child", SEARCH_TEMPLATE_FULLTEXT_URN);
    child.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    store("urn:li:searchTemplate:child", child);
    MergedSearchTemplate inherited = loader.load(opContext, "urn:li:searchTemplate:child");
    assertTrue(inherited.getKnn().contains("embeddings.vector"));
    assertTrue(inherited.getFunctionScore().contains("multiply"));
    assertTrue(inherited.getQuery().contains("match_all"));

    SearchTemplateProperties keywordOnly = parentOf("Keyword", SEARCH_TEMPLATE_FULLTEXT_URN);
    keywordOnly.setKnn(" ");
    store("urn:li:searchTemplate:keywordOnly", keywordOnly);
    assertNull(loader.load(opContext, "urn:li:searchTemplate:keywordOnly").getKnn());
    assertTrue(
        loader
            .load(opContext, "urn:li:searchTemplate:keywordOnly")
            .getQuery()
            .contains("match_all"));

    EntityIndexVersionConfiguration indexV3 = new EntityIndexVersionConfiguration();
    indexV3.setEnabled(true);
    indexV3.setKeywordReadEnabled(true);
    ElasticSearchConfiguration elastic = v3Config();
    elastic.getEntityIndex().setV3(indexV3);
    SemanticSearchConfiguration semanticSearch = new SemanticSearchConfiguration();
    semanticSearch.setEnabled(true);
    elastic.getEntityIndex().setSemanticSearch(semanticSearch);
    elastic.getSearch().getV3().setTemplates(templates);
    SearchTemplateCoordinator semanticCoordinator =
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    templates.getDefaults().put("fulltext", Map.of("default", "urn:li:searchTemplate:child"));
    assertThrows(
        SearchTemplateException.class,
        () ->
            new SearchTemplateCoordinator(
                    v3Config(),
                    null,
                    loader,
                    ForkJoinPool.commonPool(),
                    SearchTemplateComponentRegistry.empty(),
                    SearchTemplateGates.none())
                .bind(opContext, "customer orders"));
    OperationContext semanticBound =
        semanticCoordinator.bind(opContext, "customer orders", false, List.of("document"));
    assertEquals(
        semanticBound.getSearchContext().getResolvedSearchTemplate().getUrn(),
        "urn:li:searchTemplate:child");

    templates.getDefaults().put("fulltext", Map.of("default", "urn:li:searchTemplate:keywordOnly"));
    OperationContext keywordBound = semanticCoordinator.bind(opContext, "customer orders");
    assertFalse(keywordBound.getSearchContext().getResolvedSearchTemplate().isKnnApplied());
    String key = keywordBound.getSearchContext().getResolvedSearchTemplate().cacheKeyComponent();
    keywordBound.getSearchContext().getResolvedSearchTemplate().setKnn(true, 1f, 1f, 100);
    assertEquals(
        keywordBound.getSearchContext().getResolvedSearchTemplate().cacheKeyComponent(), key);
    assertFalse(key.endsWith("@knn"));
  }

  @Test
  public void testContractSectionsCapabilitiesAndPlaceholders() {
    SearchTemplateProperties mergeNext = body("Merge", "{ \"match_all\": {} }", null);
    mergeNext.setLadder(parallelLadder("merge", "urn:li:searchTemplate:fulltext", false));
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(mergeNext, 1024));

    SearchTemplateProperties anyNext = body("Any", "{ \"match_all\": {} }", null);
    anyNext.setLadder(parallelLadder("any", "urn:li:searchTemplate:fulltext", false));
    SearchTemplateChecks.check(anyNext, 1024);

    SearchTemplateProperties unknown = body("Rank", "{ \"match_all\": {} }", null);
    SearchTemplateRanking badPreset = new SearchTemplateRanking();
    badPreset.setPreset("popularity");
    unknown.setRanking(badPreset);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(unknown, 1024));

    SearchTemplateLadder keywordFacets = parallelLadder("merge", null, true);
    keywordFacets.setFacets("candidates");
    SearchTemplateProperties facets = body("Facets", "{ \"match_all\": {} }", null);
    facets.setLadder(keywordFacets);
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(facets, 1024));

    SearchTemplateRanking supported = new SearchTemplateRanking();
    supported.setPreset("none");
    supported.setWindowSizer("fixed");
    SearchTemplateProperties none = body("None", "{ \"match_all\": {} }", null);
    none.setRanking(supported);
    SearchTemplateChecks.check(none, 1024);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, none);
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            v3Config(),
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    assertNotNull(
        coordinator
            .bind(opContext, "customer orders")
            .getSearchContext()
            .getResolvedSearchTemplate());

    SearchTemplateProperties usage = body("Usage", "{ \"match_all\": {} }", null);
    SearchTemplateRanking usageRanking = new SearchTemplateRanking();
    usageRanking.setPreset("usage");
    usage.setRanking(usageRanking);
    SearchTemplateChecks.check(usage, 1024);
    store("urn:li:searchTemplate:usage", usage);
    templates.getDefaults().put("fulltext", Map.of("default", "urn:li:searchTemplate:usage"));
    assertThrows(
        SearchTemplateException.class, () -> coordinator.bind(opContext, "customer orders"));
    templates.getDefaults().put("fulltext", Map.of("default", SEARCH_TEMPLATE_FULLTEXT_URN));

    HighlightFieldOverrides overrides = new HighlightFieldOverrides();
    overrides.setReplace(new StringArray("onlyThis"));
    none.setHighlightFields(overrides);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, none);
    expire();
    OperationContext highlighted =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    assertEquals(
        new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
            .render(
                highlighted,
                List.of(TestEntitySpecBuilder.getSpec()),
                "customer orders",
                true,
                null,
                false)
            .highlights(),
        List.of("onlyThis"));

    SearchTemplateProperties placeholders =
        body(
            "Placeholders",
            """
            {
              "bool": {
                "should": [
                  { "match": { "name": "{{raw}}" } },
                  { "match": { "name": "{{fuzzy}}" } },
                  { "match": { "name": "{{unquoted}}" } }
                  {{#flags.alphanumericSplit}}
                  ,{ "match": { "name": "{{alphanumericSplit}}" } }
                  {{/flags.alphanumericSplit}}
                ]
              }
            }
            """,
            null);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, placeholders);
    expire();
    OperationContext shaped =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    String rendered =
        new SearchTemplateRenderer(loader, new SearchConfiguration(), null)
            .render(shaped, List.of(TestEntitySpecBuilder.getSpec()), "orders2017", true)
            .toString();
    assertTrue(rendered.contains("orders2017"), rendered);
    assertTrue(rendered.contains("orders 2017"), rendered);
  }

  @Test
  public void testFunctionScoreFilterSnippetMustParse() {
    String score =
        """
        {
          "functions": [
            { "filter": { "terms": { "domains": {{&domainsJson}} } }, "weight": 1.5 }
          ],
          "score_mode": "multiply",
          "boost_mode": "multiply"
        }
        """;
    assertThrows(
        SearchTemplateException.class,
        () -> SearchTemplateChecks.check(body("Domains", "{ \"match_all\": {} }", score), 1024));
    String broken =
        """
        {
          "functions": [
            { "filter": { "match": "orders" }, "weight": 1.5 }
          ],
          "score_mode": "multiply",
          "boost_mode": "multiply"
        }
        """;
    assertThrows(
        SearchTemplateException.class,
        () -> SearchTemplateChecks.check(body("Broken", "{ \"match_all\": {} }", broken), 1024));
  }

  @Test
  public void testFieldOverrideMergesWithParentAndReplaceDiscardsIt() {
    String parentUrn = "urn:li:searchTemplate:parentFields";
    SearchTemplateProperties parent = body("Parent", "{ \"match_all\": {} }", null);
    SearchFieldOverrides parentFields = new SearchFieldOverrides();
    SearchFieldBoost added = new SearchFieldBoost();
    added.setFieldName("description");
    added.setBoost(2.0);
    parentFields.setAdd(new SearchFieldBoostArray(added));
    parent.setFields(parentFields);
    store(parentUrn, parent);

    SearchTemplateProperties child = parentOf("Child", parentUrn);
    SearchFieldOverrides childFields = new SearchFieldOverrides();
    SearchFieldBoost weight = new SearchFieldBoost();
    weight.setFieldName("description");
    weight.setBoost(9.0);
    childFields.setOverride(new SearchFieldBoostArray(weight));
    child.setFields(childFields);
    MergedSearchTemplate merged =
        loader.preview(opContext, retriever, "urn:li:searchTemplate:childFields", child);
    assertEquals(merged.getFields().getAdd().get(0).getBoost(), 2.0);
    assertEquals(merged.getFields().getOverride().get(0).getBoost(), 9.0);

    SearchFieldOverrides replaced = new SearchFieldOverrides();
    SearchFieldBoost only = new SearchFieldBoost();
    only.setFieldName("name");
    only.setBoost(1.0);
    replaced.setReplace(new SearchFieldBoostArray(only));
    child.setFields(replaced);
    MergedSearchTemplate replacement =
        loader.preview(opContext, retriever, "urn:li:searchTemplate:childFields", child);
    assertFalse(replacement.getFields().hasAdd());
    assertEquals(replacement.getFields().getReplace().size(), 1);
    assertEquals(replacement.getFields().getReplace().get(0).getFieldName(), "name");
  }

  @Test
  public void testEmptyBoostsDropInheritedList() {
    String parentUrn = "urn:li:searchTemplate:parentBoosts";
    SearchTemplateProperties parent = body("Parent", "{ \"match_all\": {} }", null);
    SearchTemplateBoost boost = new SearchTemplateBoost();
    boost.setField("domains");
    boost.setValues(SearchTemplateViewer.DOMAIN_LIST);
    boost.setWeight(1.5);
    parent.setBoosts(new SearchTemplateBoostArray(boost));
    store(parentUrn, parent);

    SearchTemplateProperties child = parentOf("Child", parentUrn);
    child.setBoosts(new SearchTemplateBoostArray());
    MergedSearchTemplate merged =
        loader.preview(opContext, retriever, "urn:li:searchTemplate:childBoosts", child);
    assertNull(merged.getBoosts());
  }

  private static final String RAW_RESCORE =
      "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} } } }";

  @Test
  public void testRankingRescoreInheritsDropsReplacesAndPatches() {
    String parent = "urn:li:searchTemplate:engineParent";
    store(
        parent,
        engineStaged(
            "Parent",
            new SearchTemplateRankingRescore()
                .setWindow(50)
                .setTailWeight(1e-4)
                .setSignals(signals(flag("hasDescription", 1.0), flag("hasOwners", 1.0)))));

    MergedSearchTemplate inherited = engineChild(parent, null);
    assertEquals(engineSignals(inherited), List.of("hasDescription", "hasOwners"));
    assertEquals(inherited.getRanking().getRescore().getWindow(), Integer.valueOf(50));

    assertNull(engineChild(parent, new SearchTemplateRankingRescore()).getRanking());

    MergedSearchTemplate replaced =
        engineChild(
            parent, new SearchTemplateRankingRescore().setSignals(signals(flag("hasDomain", 1.0))));
    assertEquals(engineSignals(replaced), List.of("hasDomain"));
    assertEquals(replaced.getRanking().getRescore().getWindow(), Integer.valueOf(50));
    assertEquals(replaced.getRanking().getRescore().getTailWeight(), 1e-4);

    MergedSearchTemplate patched =
        engineChild(
            parent,
            new SearchTemplateRankingRescore()
                .setRemove(new StringArray("hasDescription"))
                .setAdd(signals(flag("hasOwners", 2.0), flag("hasDomain", 1.0))));
    SearchTemplateRankingRescore patchedStage = patched.getRanking().getRescore();
    assertEquals(engineSignals(patched), List.of("hasOwners", "hasDomain"));
    assertEquals(patchedStage.getSignals().get(0).getBoost(), 2.0);
    assertFalse(patchedStage.hasAdd());
    assertFalse(patchedStage.hasRemove());

    MergedSearchTemplate emptied =
        engineChild(
            parent, new SearchTemplateRankingRescore().setSignals(new RankingSignalArray()));
    assertFalse(emptied.getRanking().getRescore().hasSignals());
    assertEquals(emptied.getRanking().getRescore().getWindow(), Integer.valueOf(50));

    expectThrows(
        SearchTemplateException.class,
        () ->
            engineChild(
                parent, new SearchTemplateRankingRescore().setRemove(new StringArray("hasTags"))));
  }

  /** A patch that changes what a formula's signal is re-checks the formula's shape after merge. */
  @Test
  public void testRankingRescoreFormulaIsCheckedAfterPatches() {
    String parent = "urn:li:searchTemplate:engineFormulaParent";
    store(
        parent,
        engineStaged(
            "Parent",
            new SearchTemplateRankingRescore()
                .setSignals(signals(flag("hasOwners", 1.0), flag("hasDomain", 1.0)))
                .setFormula("hasOwners * hasDomain + hasOwners")));
    assertEquals(
        engineChild(parent, null).getRanking().getRescore().getFormula(),
        "hasOwners * hasDomain + hasOwners");

    RankingSignal score = new RankingSignal();
    score.setName("hasDomain");
    score.setKind(RankingSignalKind.SCORE);
    score.setNormalization(new RankingNormalization().setType(RankingNormalizationType.NONE));
    // A SCORE signal must be in every monomial with the same exponent.
    expectThrows(
        SearchTemplateException.class,
        () -> engineChild(parent, new SearchTemplateRankingRescore().setAdd(signals(score))));
  }

  @Test
  public void testRankingRescoreBesideAReferenceMergesOntoTheReferencedEngineStage() {
    String library = "urn:li:searchTemplate:engineLibrary";
    SearchTemplateProperties shared = body("Library", "{ \"match_all\": {} }", null);
    shared.setCapabilities(
        new StringArray(List.of("rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE)));
    shared.setRanking(
        new SearchTemplateRanking()
            .setSignals(signals(flag("isCurated", 1.0)))
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setWindow(40)
                    .setSignals(signals(flag("hasDescription", 1.0)))));
    store(library, shared);

    MergedSearchTemplate both = referencing(library, null);
    assertEquals(windowSignals(both), List.of("isCurated"));
    assertEquals(engineSignals(both), List.of("hasDescription"));
    assertTrue(both.getChain().contains(library));

    MergedSearchTemplate patched =
        referencing(
            library,
            new SearchTemplateRankingRescore()
                .setWindow(80)
                .setAdd(signals(flag("hasOwners", 1.0))));
    assertEquals(windowSignals(patched), List.of("isCurated"));
    assertEquals(engineSignals(patched), List.of("hasDescription", "hasOwners"));
    assertEquals(patched.getRanking().getRescore().getWindow(), Integer.valueOf(80));

    MergedSearchTemplate dropped = referencing(library, new SearchTemplateRankingRescore());
    assertEquals(windowSignals(dropped), List.of("isCurated"));
    assertFalse(dropped.getRanking().hasRescore());
  }

  @Test
  public void testTheEngineStageNearerTheServedTemplateWins() {
    String raw = "urn:li:searchTemplate:engineRaw";
    SearchTemplateProperties rawParent = body("Raw", "{ \"match_all\": {} }", null);
    rawParent.setRescore(RAW_RESCORE);
    store(raw, rawParent);
    MergedSearchTemplate overRaw =
        engineChild(
            raw,
            new SearchTemplateRankingRescore().setSignals(signals(flag("hasDescription", 1.0))));
    assertNull(overRaw.getRescore());
    assertEquals(engineSignals(overRaw), List.of("hasDescription"));

    String engine = "urn:li:searchTemplate:engineOverRaw";
    SearchTemplateProperties engineParent = parentOf("Engine", raw);
    engineParent.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    engineParent.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(signals(flag("hasDescription", 1.0)))));
    store(engine, engineParent);
    SearchTemplateProperties rawChild = parentOf("RawChild", engine);
    rawChild.setRescore(RAW_RESCORE);
    MergedSearchTemplate overEngine = preview("engineRawChild", rawChild);
    assertEquals(overEngine.getRescore(), RAW_RESCORE);
    assertNull(overEngine.getRanking());

    // An empty engine stage drops the inherited one and does not bring back the raw one above it
    MergedSearchTemplate neither = engineChild(engine, new SearchTemplateRankingRescore());
    assertNull(neither.getRescore());
    assertNull(neither.getRanking());

    // A reference brings its target's engine stage in at the template that sets the reference
    String library = "urn:li:searchTemplate:engineNearLibrary";
    store(
        library,
        engineStaged(
            "Library",
            new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0)))));
    SearchTemplateProperties referencing = parentOf("Referencing", raw);
    referencing.setRanking(new SearchTemplateRanking().setTemplate(library));
    MergedSearchTemplate referenced = preview("engineReferencingRaw", referencing);
    assertNull(referenced.getRescore());
    assertEquals(engineSignals(referenced), List.of("hasOwners"));

    SearchTemplateProperties both =
        engineStaged(
            "Both", new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0))));
    both.setRescore(RAW_RESCORE);
    expectThrows(SearchTemplateException.class, () -> preview("engineBoth", both));
  }

  @Test
  public void testTheEngineStageCapabilityIsReadAtTheTemplateThatSetIt() {
    String parent = "urn:li:searchTemplate:engineCapable";
    store(
        parent,
        engineStaged(
            "Capable",
            new SearchTemplateRankingRescore().setSignals(signals(flag("hasDescription", 1.0)))));

    SearchTemplateProperties custom = parentOf("Custom", parent);
    custom.setCapabilities(new StringArray("keyword"));
    MergedSearchTemplate loaded = preview("engineCustom", custom);
    assertEquals(engineSignals(loaded), List.of("hasDescription"));
    assertFalse(loaded.getCapabilities().contains(SearchTemplateCapabilities.RANKING_RESCORE));
    SearchTemplateChecks.checkMerged(loaded, 1024);

    SearchTemplateProperties referencing = body("Referencing", "{ \"match_all\": {} }", null);
    referencing.setCapabilities(new StringArray("keyword"));
    referencing.setRanking(new SearchTemplateRanking().setTemplate(parent));
    assertEquals(
        engineSignals(preview("engineCustomReference", referencing)), List.of("hasDescription"));

    SearchTemplateProperties adds = parentOf("Adds", parent);
    adds.setCapabilities(new StringArray("keyword"));
    adds.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore().setAdd(signals(flag("hasOwners", 1.0)))));
    expectThrows(SearchTemplateException.class, () -> preview("engineAdds", adds));

    SearchTemplateProperties formula = parentOf("Formula", parent);
    formula.setCapabilities(new StringArray("keyword"));
    formula.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setFormula("hasDescription")));
    expectThrows(SearchTemplateException.class, () -> preview("engineFormula", formula));

    // A section that sets only the window still needs the capability, so an older build fails
    SearchTemplateProperties window = parentOf("Window", parent);
    window.setCapabilities(new StringArray("keyword"));
    window.setRanking(
        new SearchTemplateRanking().setRescore(new SearchTemplateRankingRescore().setWindow(50)));
    expectThrows(SearchTemplateException.class, () -> preview("engineWindow", window));
  }

  /**
   * An engine stage that resolves to no signal compiles to nothing, so it cannot replace a raw
   * rescore. A child's own section is rejected. A referenced one leaves the raw rescore in place on
   * a load, so a target edit cannot fail the referring template, and its write is rejected. An
   * explicit empty one drops both.
   */
  @Test
  public void testAnEngineStageThatScoresNothingCannotReplaceARawRescore() {
    String raw = "urn:li:searchTemplate:scoresNothingRaw";
    SearchTemplateProperties rawParent = body("Raw", "{ \"match_all\": {} }", null);
    rawParent.setRescore(RAW_RESCORE);
    store(raw, rawParent);

    expectThrows(
        SearchTemplateException.class,
        () -> engineChild(raw, new SearchTemplateRankingRescore().setWindow(50)));
    expectThrows(
        SearchTemplateException.class,
        () ->
            engineChild(
                raw,
                new SearchTemplateRankingRescore().setWindowSizer("fixed").setTailWeight(1e-4)));

    String library = "urn:li:searchTemplate:scoresNothingLibrary";
    store(library, engineStaged("Library", new SearchTemplateRankingRescore().setWindow(30)));
    SearchTemplateProperties referencing = parentOf("Referencing", raw);
    referencing.setRanking(new SearchTemplateRanking().setTemplate(library));
    MergedSearchTemplate kept = preview("scoresNothingReferencing", referencing);
    assertEquals(kept.getRescore(), RAW_RESCORE);
    assertNull(kept.getRanking());
    expectThrows(
        SearchTemplateException.class, () -> previewWrite("scoresNothingReferencing", referencing));

    MergedSearchTemplate dropped = engineChild(raw, new SearchTemplateRankingRescore());
    assertNull(dropped.getRescore());
    assertNull(dropped.getRanking());

    // A window beside signals scores them, so it replaces the raw rescore
    MergedSearchTemplate scored =
        engineChild(
            raw,
            new SearchTemplateRankingRescore()
                .setWindow(50)
                .setSignals(signals(flag("hasDescription", 1.0))));
    assertNull(scored.getRescore());
    assertEquals(engineSignals(scored), List.of("hasDescription"));
  }

  /**
   * A raw rescore beside a reference would drop the engine stage the reference brings on the same
   * template, so a write of that pair is rejected. A load keeps the raw rescore and the target's
   * window stage, so a target that gains an engine stage cannot fail it. A target with only a
   * window stage keeps the raw rescore.
   */
  @Test
  public void testARawRescoreBesideAReferenceToAnEngineStageIsRejectedOnWrite() {
    String engineLibrary = "urn:li:searchTemplate:rawBesideEngineLibrary";
    store(
        engineLibrary,
        engineStaged(
            "Engine library",
            new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0)))));
    SearchTemplateProperties engineReference =
        body("Engine reference", "{ \"match_all\": {} }", null);
    engineReference.setCapabilities(new StringArray("rankingSignals"));
    engineReference.setRescore(RAW_RESCORE);
    engineReference.setRanking(new SearchTemplateRanking().setTemplate(engineLibrary));
    expectThrows(
        SearchTemplateException.class, () -> previewWrite("rawBesideEngine", engineReference));
    MergedSearchTemplate loaded = preview("rawBesideEngine", engineReference);
    assertEquals(loaded.getRescore(), RAW_RESCORE);
    assertNull(loaded.getRanking());

    String windowLibrary = "urn:li:searchTemplate:rawBesideWindowLibrary";
    SearchTemplateProperties window = body("Window library", "{ \"match_all\": {} }", null);
    window.setCapabilities(new StringArray("rankingSignals"));
    window.setRanking(new SearchTemplateRanking().setSignals(signals(flag("isCurated", 1.0))));
    store(windowLibrary, window);
    SearchTemplateProperties windowReference =
        body("Window reference", "{ \"match_all\": {} }", null);
    windowReference.setCapabilities(new StringArray("rankingSignals"));
    windowReference.setRescore(RAW_RESCORE);
    windowReference.setRanking(new SearchTemplateRanking().setTemplate(windowLibrary));
    MergedSearchTemplate kept = preview("rawBesideWindow", windowReference);
    assertEquals(kept.getRescore(), RAW_RESCORE);
    assertEquals(windowSignals(kept), List.of("isCurated"));
    assertEquals(previewWrite("rawBesideWindow", windowReference).getRescore(), RAW_RESCORE);
  }

  /** A template's own sort would replace its own engine stage, unless it is only the score. */
  @Test
  public void testAnEngineStageBesideItsOwnSortIsRejectedUnlessTheSortIsTheScore() {
    SearchTemplateRankingRescore stage =
        new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0)));
    SearchTemplateProperties sorted = engineStaged("Sorted", stage);
    sorted.setSort("[ { \"urn\": { \"order\": \"asc\" } } ]");
    expectThrows(SearchTemplateException.class, () -> preview("engineSorted", sorted));

    SearchTemplateProperties byScore = engineStaged("By score", stage);
    byScore.setSort("[ { \"_score\": { \"order\": \"desc\" } } ]");
    assertEquals(engineSignals(preview("engineByScore", byScore)), List.of("hasOwners"));

    // A child's sort under a ranked parent is its own choice and drops the inherited stage
    String parent = "urn:li:searchTemplate:engineSortedParent";
    store(parent, engineStaged("Parent", stage));
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setSort("[ { \"urn\": { \"order\": \"asc\" } } ]");
    MergedSearchTemplate sortedChild = preview("engineSortedChild", child);
    assertNull(sortedChild.getRanking());
    assertEquals(sortedChild.getSort(), "[ { \"urn\": { \"order\": \"asc\" } } ]");
  }

  /**
   * Set at different templates, a sort that orders by more than the score and an engine stage of
   * either kind do not merge: the one nearer the served template wins. A score-only sort keeps the
   * engine stage.
   */
  @Test
  public void testTheNearerOfASortAndAnEngineStageWins() {
    String sort = "[ { \"urn\": { \"order\": \"asc\" } } ]";
    SearchTemplateRankingRescore stage =
        new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0)));
    String sorted = "urn:li:searchTemplate:nearestSorted";
    SearchTemplateProperties sortedParent = body("Sorted", "{ \"match_all\": {} }", null);
    sortedParent.setSort(sort);
    store(sorted, sortedParent);

    MergedSearchTemplate engineOverSort = engineChild(sorted, stage);
    assertEquals(engineSignals(engineOverSort), List.of("hasOwners"));
    assertNull(engineOverSort.getSort());

    SearchTemplateProperties rawChild = parentOf("Raw child", sorted);
    rawChild.setRescore(RAW_RESCORE);
    MergedSearchTemplate rawOverSort = preview("nearestRawChild", rawChild);
    assertEquals(rawOverSort.getRescore(), RAW_RESCORE);
    assertNull(rawOverSort.getSort());
    SearchTemplateChecks.checkMerged(rawOverSort, 1024);

    String library = "urn:li:searchTemplate:nearestLibrary";
    store(library, engineStaged("Library", stage));
    SearchTemplateProperties referencing = parentOf("Referencing", sorted);
    referencing.setRanking(new SearchTemplateRanking().setTemplate(library));
    MergedSearchTemplate referenceOverSort = preview("nearestReferencing", referencing);
    assertEquals(engineSignals(referenceOverSort), List.of("hasOwners"));
    assertNull(referenceOverSort.getSort());

    String engine = "urn:li:searchTemplate:nearestEngine";
    store(engine, engineStaged("Engine", stage));
    SearchTemplateProperties sortOverEngine = parentOf("Sort over engine", engine);
    sortOverEngine.setSort(sort);
    MergedSearchTemplate sortWins = preview("nearestSortOverEngine", sortOverEngine);
    assertEquals(sortWins.getSort(), sort);
    assertNull(sortWins.getRanking());

    String raw = "urn:li:searchTemplate:nearestRaw";
    SearchTemplateProperties rawParent = body("Raw", "{ \"match_all\": {} }", null);
    rawParent.setRescore(RAW_RESCORE);
    store(raw, rawParent);
    SearchTemplateProperties sortOverRaw = parentOf("Sort over raw", raw);
    sortOverRaw.setSort(sort);
    MergedSearchTemplate rawDropped = preview("nearestSortOverRaw", sortOverRaw);
    assertEquals(rawDropped.getSort(), sort);
    assertNull(rawDropped.getRescore());
    SearchTemplateChecks.checkMerged(rawDropped, 1024);

    // A sort below a reference drops the engine stage it brings, and a later section starts anew
    String referenced = "urn:li:searchTemplate:nearestReferenced";
    SearchTemplateProperties referencedParent = body("Referenced", "{ \"match_all\": {} }", null);
    referencedParent.setRanking(new SearchTemplateRanking().setTemplate(library));
    store(referenced, referencedParent);
    String sortBelowReference = "urn:li:searchTemplate:nearestSortBelowReference";
    SearchTemplateProperties sortBelow = parentOf("Sort below", referenced);
    sortBelow.setSort(sort);
    store(sortBelowReference, sortBelow);
    assertNull(preview("nearestSortBelow", sortBelow).getRanking());
    MergedSearchTemplate restarted =
        engineChild(
            sortBelowReference,
            new SearchTemplateRankingRescore().setAdd(signals(flag("hasDomain", 1.0))));
    assertEquals(engineSignals(restarted), List.of("hasDomain"));
    assertNull(restarted.getSort());

    String scoreSorted = "urn:li:searchTemplate:nearestScoreSorted";
    SearchTemplateProperties scoreParent = body("Score sorted", "{ \"match_all\": {} }", null);
    scoreParent.setSort("[ { \"_score\": { \"order\": \"desc\" } } ]");
    store(scoreSorted, scoreParent);
    MergedSearchTemplate both = engineChild(scoreSorted, stage);
    assertEquals(engineSignals(both), List.of("hasOwners"));
    assertEquals(both.getSort(), "[ { \"_score\": { \"order\": \"desc\" } } ]");
  }

  /**
   * A ranking that stops referencing a template drops the engine-stage sections that patched the
   * reference, whether it clears the reference or sets an inline field.
   */
  @Test
  public void testAnInlineRankingDropsTheEngineStagePatchesOfAnInheritedReference() {
    String library = "urn:li:searchTemplate:inlineLibrary";
    store(
        library,
        engineStaged(
            "Library",
            new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0)))));

    String added = "urn:li:searchTemplate:inlineAddParent";
    store(
        added,
        patchedReference(
            library, new SearchTemplateRankingRescore().setAdd(signals(flag("hasDomain", 1.0)))));
    MergedSearchTemplate inline =
        preview("inlineChild", inlineChild(added, new SearchTemplateRanking()));
    MergedSearchTemplate cleared =
        preview("clearedChild", inlineChild(added, new SearchTemplateRanking().setTemplate("")));
    for (MergedSearchTemplate merged : List.of(inline, cleared)) {
      assertEquals(windowSignals(merged), List.of("isCurated"));
      assertFalse(merged.getRanking().hasRescore());
    }

    String removed = "urn:li:searchTemplate:inlineRemoveParent";
    store(
        removed,
        patchedReference(
            library, new SearchTemplateRankingRescore().setRemove(new StringArray("hasOwners"))));
    MergedSearchTemplate afterRemove =
        preview("inlineAfterRemove", inlineChild(removed, new SearchTemplateRanking()));
    assertEquals(windowSignals(afterRemove), List.of("isCurated"));
    assertFalse(afterRemove.getRanking().hasRescore());
  }

  /**
   * A child that goes inline with a field other than signals also drops the reference, and with it
   * the window-stage add and remove that patched the target.
   */
  @Test
  public void testAnInlineRankingDropsTheWindowPatchesOfAnInheritedReference() {
    String library = "urn:li:searchTemplate:windowPatchLibrary";
    SearchTemplateProperties target = body("Library", "{ \"match_all\": {} }", null);
    target.setCapabilities(new StringArray("rankingSignals"));
    target.setRanking(
        new SearchTemplateRanking()
            .setSignals(signals(flag("isCurated", 1.0), flag("hasOwners", 1.0))));
    store(library, target);

    for (SearchTemplateRanking patch :
        List.of(
            new SearchTemplateRanking().setAdd(signals(flag("hasDomain", 1.0))),
            new SearchTemplateRanking().setRemove(new StringArray("hasOwners")))) {
      String patched = "urn:li:searchTemplate:windowPatchParent";
      SearchTemplateProperties parent = body("Patched", "{ \"match_all\": {} }", null);
      parent.setCapabilities(new StringArray("rankingSignals"));
      parent.setRanking(patch.setTemplate(library));
      store(patched, parent);
      assertFalse(windowSignals(preview("windowPatchParent", parent)).isEmpty());

      SearchTemplateProperties child = parentOf("Inline", patched);
      child.setCapabilities(new StringArray("rankingSignals"));
      child.setRanking(new SearchTemplateRanking().setWindow(20));
      SearchTemplateRanking merged = preview("windowPatchChild", child).getRanking();
      assertEquals(merged.getWindow(), Integer.valueOf(20));
      assertFalse(merged.hasTemplate());
      assertTrue(merged.getSignals() == null || merged.getSignals().isEmpty());
      assertFalse(merged.hasAdd());
      assertFalse(merged.hasRemove());
    }
  }

  /**
   * A template's own ordering sort beside its reference keeps the sort, so a target that gains an
   * engine stage cannot reorder it, and the target's window stage still runs. Its write is rejected
   * while the target has an engine stage.
   */
  @Test
  public void testAnOwnOrderingSortBesideAReferenceKeepsTheSort() {
    String sort = "[ { \"urn\": { \"order\": \"asc\" } } ]";
    String library = "urn:li:searchTemplate:sortedReferenceLibrary";
    SearchTemplateProperties target = body("Library", "{ \"match_all\": {} }", null);
    target.setCapabilities(new StringArray("rankingSignals"));
    target.setRanking(new SearchTemplateRanking().setSignals(signals(flag("isCurated", 1.0))));
    store(library, target);
    SearchTemplateProperties referencing = body("Referencing", "{ \"match_all\": {} }", null);
    referencing.setCapabilities(new StringArray("rankingSignals"));
    referencing.setRanking(new SearchTemplateRanking().setTemplate(library));
    referencing.setSort(sort);

    MergedSearchTemplate windowOnly = previewWrite("sortedReferencing", referencing);
    assertEquals(windowOnly.getSort(), sort);
    assertEquals(windowSignals(windowOnly), List.of("isCurated"));

    target.setCapabilities(
        new StringArray(List.of("rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE)));
    target.getRanking().setRescore(engineStage());
    store(library, target);
    MergedSearchTemplate loaded = preview("sortedReferencing", referencing);
    assertEquals(loaded.getSort(), sort);
    assertEquals(windowSignals(loaded), List.of("isCurated"));
    assertFalse(loaded.getRanking().hasRescore());
    expectThrows(
        SearchTemplateException.class, () -> previewWrite("sortedReferencing", referencing));
  }

  /**
   * Under a raw rescore, a section beside a reference that sets no signal of its own relies on the
   * target's. When the target loses them, a load keeps the raw rescore rather than failing; a write
   * of that template is rejected.
   */
  @Test
  public void testASignalLessSectionBesideAReferenceKeepsTheRawRescoreOnLoad() {
    String raw = "urn:li:searchTemplate:patchedRawRoot";
    SearchTemplateProperties rawRoot = body("Raw", "{ \"match_all\": {} }", null);
    rawRoot.setRescore(RAW_RESCORE);
    store(raw, rawRoot);
    String library = "urn:li:searchTemplate:patchedRawLibrary";
    store(library, engineStaged("Library", engineStage()));
    SearchTemplateProperties child = parentOf("Patching", raw);
    child.setCapabilities(
        new StringArray(List.of("rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE)));
    child.setRanking(
        new SearchTemplateRanking()
            .setTemplate(library)
            .setRescore(new SearchTemplateRankingRescore().setWindow(10)));

    MergedSearchTemplate replaced = previewWrite("patchedRawChild", child);
    assertNull(replaced.getRescore());
    assertEquals(engineSignals(replaced), List.of("hasOwners"));

    store(library, engineStaged("Library", new SearchTemplateRankingRescore().setWindow(5)));
    MergedSearchTemplate kept = preview("patchedRawChild", child);
    assertEquals(kept.getRescore(), RAW_RESCORE);
    assertTrue(kept.getRanking() == null || !kept.getRanking().hasRescore());
    expectThrows(SearchTemplateException.class, () -> previewWrite("patchedRawChild", child));
  }

  private static SearchTemplateProperties patchedReference(
      String target, SearchTemplateRankingRescore patch) {
    SearchTemplateProperties properties = body("Patched", "{ \"match_all\": {} }", null);
    properties.setCapabilities(
        new StringArray(List.of("rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE)));
    properties.setRanking(new SearchTemplateRanking().setTemplate(target).setRescore(patch));
    return properties;
  }

  /** A child of {@code parent} whose ranking is {@code ranking} with inline window signals. */
  private static SearchTemplateProperties inlineChild(
      String parent, SearchTemplateRanking ranking) {
    SearchTemplateProperties child = parentOf("Inline", parent);
    child.setCapabilities(new StringArray("rankingSignals"));
    child.setRanking(ranking.setSignals(signals(flag("isCurated", 1.0))));
    return child;
  }

  /**
   * Dropping the ranking drops the engine stage that replaced a raw rescore, so a later section
   * that scores no signal replaces nothing. A raw rescore that the dropped ranking never replaced
   * is still in effect, so that section is rejected.
   */
  @Test
  public void testADroppedRankingEndsTheRawRescoreReplacement() {
    String raw = "urn:li:searchTemplate:droppedRaw";
    SearchTemplateProperties rawRoot = body("Raw", "{ \"match_all\": {} }", null);
    rawRoot.setRescore(RAW_RESCORE);
    store(raw, rawRoot);
    String replaced = "urn:li:searchTemplate:droppedReplaced";
    SearchTemplateProperties replacing = parentOf("Replacing", raw);
    replacing.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    replacing.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0)))));
    store(replaced, replacing);
    String dropped = "urn:li:searchTemplate:droppedRanking";
    SearchTemplateProperties dropping = parentOf("Dropping", replaced);
    dropping.setRanking(new SearchTemplateRanking());
    store(dropped, dropping);

    MergedSearchTemplate windowOnly =
        engineChild(dropped, new SearchTemplateRankingRescore().setWindow(10));
    assertNull(windowOnly.getRescore());
    assertEquals(windowOnly.getRanking().getRescore().getWindow(), Integer.valueOf(10));

    String rawKept = "urn:li:searchTemplate:droppedRawKept";
    SearchTemplateProperties keeping = parentOf("Keeping", raw);
    keeping.setRanking(new SearchTemplateRanking());
    store(rawKept, keeping);
    expectThrows(
        SearchTemplateException.class,
        () -> engineChild(rawKept, new SearchTemplateRankingRescore().setWindow(10)));
  }

  /**
   * A later release can add a field to the ranking, its engine stage or a signal. This release
   * fails the template rather than reading the section without it.
   */
  @Test
  public void testARankingFieldThisReleaseDoesNotKnowFailsTheLoad() {
    SearchTemplateRanking ranking = new SearchTemplateRanking();
    ranking.data().put("future", "other");
    SearchTemplateProperties onRanking = engineStaged("On ranking", engineStage());
    onRanking.setRanking(ranking.setRescore(engineStage()));

    SearchTemplateRankingRescore rescore = engineStage();
    rescore.data().put("future", "other");
    SearchTemplateProperties onRescore = engineStaged("On rescore", rescore);

    RankingSignal engineSignal = flag("hasOwners", 1.0);
    engineSignal.data().put("future", "other");
    SearchTemplateProperties onEngineSignal =
        engineStaged(
            "On engine signal",
            new SearchTemplateRankingRescore().setSignals(signals(engineSignal)));

    RankingSignal windowSignal = flag("isCurated", 1.0);
    windowSignal.data().put("future", "other");
    SearchTemplateProperties onWindowAdd = body("On window add", "{ \"match_all\": {} }", null);
    onWindowAdd.setCapabilities(new StringArray("rankingSignals"));
    onWindowAdd.setRanking(new SearchTemplateRanking().setAdd(signals(windowSignal)));

    Map<String, SearchTemplateProperties> futures =
        Map.of(
            "futureRanking", onRanking,
            "futureRescore", onRescore,
            "futureEngineSignal", onEngineSignal,
            "futureWindowAdd", onWindowAdd);
    futures.forEach(
        (id, properties) -> {
          String urn = "urn:li:searchTemplate:" + id;
          store(urn, properties);
          assertThrows(id, SearchTemplateException.class, () -> loader.load(opContext, urn));
        });
  }

  private static SearchTemplateRankingRescore engineStage() {
    return new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners", 1.0)));
  }

  @Test
  public void testAnEngineStageThisBuildCannotCompileFailsSelection() {
    RankingSignal usage = flag("usage", 1.0);
    usage.setKind(RankingSignalKind.FIELD_NUMBER);
    usage.setNormalization(new RankingNormalization().setType(RankingNormalizationType.NONE));
    MergedSearchTemplate continuous =
        preview(
            "engineContinuous",
            engineStaged(
                "Continuous",
                new SearchTemplateRankingRescore()
                    .setSignals(signals(flag("hasDescription", 1.0), usage))));
    assertNull(rejectionCode(continuous));

    // An age has no native NONE form.
    RankingSignal age = flag("lastModifiedAt", 1.0);
    age.setKind(RankingSignalKind.FIELD_AGE_DAYS);
    age.setNormalization(new RankingNormalization().setType(RankingNormalizationType.NONE));
    MergedSearchTemplate rawAge =
        preview(
            "engineRawAge",
            engineStaged(
                "RawAge",
                new SearchTemplateRankingRescore()
                    .setSignals(signals(flag("hasDescription", 1.0), age))));
    assertEquals(rejectionCode(rawAge), SignalRescoreCompiler.REJECTION_CODE);

    // A formula the compiler can run passes selection.
    MergedSearchTemplate formula =
        preview(
            "engineFormulaStage",
            engineStaged(
                "Formula",
                new SearchTemplateRankingRescore()
                    .setSignals(signals(flag("hasDescription", 1.0)))
                    .setFormula("hasDescription")));
    assertNull(rejectionCode(formula));

    MergedSearchTemplate flags =
        preview(
            "engineFlags",
            engineStaged(
                "Flags",
                new SearchTemplateRankingRescore()
                    .setSignals(signals(flag("hasDescription", 1.0)))));
    assertNull(rejectionCode(flags));
  }

  @Nullable
  private static String rejectionCode(MergedSearchTemplate template) {
    return SearchTemplateCapabilities.rejectionCode(
        template,
        false,
        false,
        SearchTemplateComponentRegistry.empty(),
        SearchTemplateGates.none());
  }

  private MergedSearchTemplate preview(String id, SearchTemplateProperties properties) {
    return loader.preview(opContext, retriever, "urn:li:searchTemplate:" + id, properties);
  }

  private MergedSearchTemplate previewWrite(String id, SearchTemplateProperties properties) {
    return loader.previewWrite(
        opContext, retriever, "urn:li:searchTemplate:" + id, properties, Map.of());
  }

  /** A child of {@code parent} that sets {@code rescore}, or no ranking when it is null. */
  private MergedSearchTemplate engineChild(
      String parent, @Nullable SearchTemplateRankingRescore rescore) {
    SearchTemplateProperties child = parentOf("Child", parent);
    if (rescore != null) {
      child.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
      child.setRanking(new SearchTemplateRanking().setRescore(rescore));
    }
    return preview("engineChild", child);
  }

  private MergedSearchTemplate referencing(
      String target, @Nullable SearchTemplateRankingRescore rescore) {
    SearchTemplateProperties properties = body("Referencing", "{ \"match_all\": {} }", null);
    properties.setCapabilities(
        new StringArray(List.of("rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE)));
    SearchTemplateRanking ranking = new SearchTemplateRanking().setTemplate(target);
    if (rescore != null) {
      ranking.setRescore(rescore);
    }
    properties.setRanking(ranking);
    return preview("engineReferencing", properties);
  }

  private static SearchTemplateProperties engineStaged(
      String name, SearchTemplateRankingRescore rescore) {
    SearchTemplateProperties properties = body(name, "{ \"match_all\": {} }", null);
    properties.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    properties.setRanking(new SearchTemplateRanking().setRescore(rescore));
    return properties;
  }

  private static RankingSignal flag(String field, double boost) {
    RankingSignal signal = new RankingSignal();
    signal.setName(field);
    signal.setKind(RankingSignalKind.FIELD_BOOLEAN);
    signal.setField(field);
    signal.setNormalization(new RankingNormalization().setType(RankingNormalizationType.BOOLEAN));
    signal.setBoost(boost);
    return signal;
  }

  private static RankingSignalArray signals(RankingSignal... signals) {
    return new RankingSignalArray(List.of(signals));
  }

  private static List<String> engineSignals(MergedSearchTemplate merged) {
    return merged.getRanking().getRescore().getSignals().stream()
        .map(RankingSignal::getName)
        .toList();
  }

  private static List<String> windowSignals(MergedSearchTemplate merged) {
    return merged.getRanking().getSignals().stream().map(RankingSignal::getName).toList();
  }
}

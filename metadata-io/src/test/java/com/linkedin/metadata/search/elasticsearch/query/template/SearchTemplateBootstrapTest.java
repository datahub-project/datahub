package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.TestEntitySpecBuilder;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.v3.SearchV3QueryBuilder;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRetrieval;
import com.linkedin.search.template.SearchTemplateRouteArray;
import com.linkedin.search.template.SearchTemplateSearchType;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Shipped bootstrap templates fill storage, and system update ignores storage. */
public class SearchTemplateBootstrapTest {
  private static final String STRUCTURED = "urn:li:searchTemplate:structured";
  private static final String ENTRY = "urn:li:searchTemplate:searchLight";
  private static final String SEARCH = "urn:li:searchTemplate:search";
  private static final String FULLTEXT = "urn:li:searchTemplate:fulltext";
  private static final String LIGHT = "urn:li:searchTemplate:light";
  private static final String EXACT = "urn:li:searchTemplate:exact";
  private static final String FULLTEXT_COLUMNS = "urn:li:searchTemplate:fulltext-columns";
  private static final String EXACT_COLUMNS = "urn:li:searchTemplate:exact-columns";
  private static final String STRUCTURED_COLUMNS = "urn:li:searchTemplate:structured-columns";
  private static final String STRUCTURED_EXACT_COLUMNS =
      "urn:li:searchTemplate:structuredExact-columns";
  private static final String SEARCH_COLUMNS = "urn:li:searchTemplate:searchColumns";
  private static final String SEMANTIC = "urn:li:searchTemplate:semantic";
  private static final String SIMILARITY = "urn:li:searchTemplate:similarity";
  // The description version 18 wrote, before the URN route, which the semantic revert restores
  private static final String VERSION_18_SEMANTIC_DESCRIPTION =
      "Semantic search. Embeds the query and retrieves one window of nearest neighbors for the"
          + " requested entity types that semantic search covers, inside the caller's filter and"
          + " the default search filters. The page, the total, and the facets cover those"
          + " neighbors. An entity type that semantic search does not cover is left out, and a"
          + " request with no such type returns no results.";
  private static final String PROPERTY = "urn:li:structuredProperty:retention";
  private static final String PROPERTY_QUERY =
      "{\"match\": {\"name\": \"{{query}} {{urn:li:structuredProperty:retention}}\"}}";

  private SearchTemplateFixtures.Harness harness;

  @BeforeMethod
  public void setup() {
    harness = new SearchTemplateFixtures.Harness();
    harness.setup();
  }

  @Test
  public void testBootstrapRenderKeepsJsonQuotes() {
    String rendered = SearchTemplateBootstrap.render("stamp: {{auditStamp}}\n", "fixture");

    assertTrue(rendered.contains("urn:li:corpuser:"));
    assertFalse(rendered.contains("&quot;"));
    assertFalse(rendered.contains("&amp;"));
  }

  @Test
  public void testClasspathIgnoresStorage() {
    harness.store(STRUCTURED, marker("STORED-MARKER"));
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    MergedSearchTemplate structured = loader.load(harness.opContext, STRUCTURED);
    MergedSearchTemplate entry = loader.load(harness.opContext, ENTRY);

    assertTrue(structured.isClasspathBridge());
    assertFalse(structured.getQuery().contains("STORED-MARKER"));
    assertFalse(structured.getQuery().contains("{{=<% %>=}}"));
    assertFalse(structured.getQuery().contains("<%={{ }}=%>"));
    assertTrue(entry.isClasspathBridge());
    assertTrue(entry.getChain().contains(SEARCH));
    assertFalse(entry.getRoutes().isEmpty());
    verify(harness.retriever, never()).getLatestAspectObject(any(), any(), any());
    expectThrows(
        SearchTemplateException.class,
        () -> loader.load(harness.opContext, "urn:li:searchTemplate:does-not-exist"));
  }

  @Test
  public void testShippedListSkipsDfsAndTextTemplatesLeaveItUnset() {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    assertEquals(
        loader.load(harness.opContext, "urn:li:searchTemplate:list").getSearchType(),
        SearchTemplateSearchType.QUERY_THEN_FETCH);
    assertEquals(
        loader.load(harness.opContext, "urn:li:searchTemplate:listUrn").getSearchType(),
        SearchTemplateSearchType.QUERY_THEN_FETCH);
    assertNull(loader.load(harness.opContext, "urn:li:searchTemplate:fulltext").getSearchType());
    assertNull(loader.load(harness.opContext, "urn:li:searchTemplate:light").getSearchType());
    assertNull(loader.load(harness.opContext, "urn:li:searchTemplate:exact").getSearchType());
    assertNull(loader.load(harness.opContext, "urn:li:searchTemplate:identity").getSearchType());
  }

  @Test
  public void testStoragePrefersStoredAspect() {
    harness.store(STRUCTURED, marker("STORED-MARKER"));
    MergedSearchTemplate structured = harness.loader.load(harness.opContext, STRUCTURED);
    MergedSearchTemplate entry = harness.loader.load(harness.opContext, ENTRY);

    assertFalse(structured.isClasspathBridge());
    assertTrue(structured.getQuery().contains("STORED-MARKER"));
    assertTrue(entry.isClasspathBridge());
    assertTrue(entry.getChain().contains(SEARCH));
    assertFalse(entry.getRoutes().isEmpty());
  }

  @Test
  public void testClasspathDropsStructuredPropertyReference() {
    SearchTemplateProperties bridge = marker(PROPERTY_QUERY);
    SearchTemplateLoader loader =
        new SearchTemplateLoader(
            0, SearchTemplateSource.CLASSPATH, Map.of("urn:li:searchTemplate:bridge", bridge));
    String rendered = render(loader, "urn:li:searchTemplate:bridge");

    assertFalse(rendered.contains("structuredProperty"));
    assertFalse(rendered.contains("structuredProperties"));
    verify(harness.retriever, never())
        .getLatestAspectObject(any(), eq(UrnUtils.getUrn(PROPERTY)), any());
  }

  @Test
  public void testStorageResolvesStructuredPropertyReference() {
    StructuredPropertyDefinition definition = new StructuredPropertyDefinition();
    definition.setQualifiedName("retention");
    definition.setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"));
    definition.setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")));
    harness.definitions.put(UrnUtils.getUrn(PROPERTY), definition);
    harness.store("urn:li:searchTemplate:bridge", marker(PROPERTY_QUERY));

    String rendered = render(harness.loader, "urn:li:searchTemplate:bridge");

    assertFalse(rendered.contains("{{urn:li:structuredProperty:retention}}"));
    assertTrue(rendered.contains("structuredProperties"));
    verify(harness.retriever)
        .getLatestAspectObject(
            any(), eq(UrnUtils.getUrn(PROPERTY)), eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME));
  }

  @Test
  public void testShippedTemplatesValidateAsASet() {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    Set<String> urns = SearchTemplateBootstrap.urns();
    assertTrue(urns.contains(STRUCTURED));
    assertTrue(urns.contains(ENTRY));
    assertFalse(urns.contains("urn:li:searchTemplate:lineage"));
    assertFalse(urns.contains("urn:li:searchTemplate:browseV2"));
    assertFalse(urns.contains("urn:li:searchTemplate:browseV2List"));
    assertFalse(urns.contains("urn:li:searchTemplate:browseV2Fulltext"));
    assertTrue(urns.contains("urn:li:searchTemplate:listUrn"));
    for (String urn : urns) {
      SearchTemplateProperties shipped = SearchTemplateBootstrap.get(urn);
      SearchTemplateChecks.check(shipped, 1024);
      SearchTemplateChecks.checkMerged(loader.load(harness.opContext, urn), 1024);
    }

    SearchTemplateProperties fulltext =
        SearchTemplateBootstrap.get("urn:li:searchTemplate:fulltext");
    MergedSearchTemplate list = loader.load(harness.opContext, "urn:li:searchTemplate:list");
    MergedSearchTemplate listUrn = loader.load(harness.opContext, "urn:li:searchTemplate:listUrn");
    MergedSearchTemplate autocomplete =
        loader.load(harness.opContext, "urn:li:searchTemplate:autocomplete");
    assertNull(list.getEntityTypeBoosts());
    assertNull(listUrn.getEntityTypeBoosts());
    assertNull(autocomplete.getEntityTypeBoosts());
    assertNull(listUrn.getFunctionScore());
    assertNull(listUrn.getBoosts());
    assertTrue(fulltext.hasEntityTypeBoosts());
    assertTrue(listUrn.getSort().contains("\"urn\""));
    Map<String, Object> context =
        SearchTemplateMustache.validationContext(fulltext.getFunctionScore());
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> fieldFunctions =
        (List<Map<String, Object>>) context.get("fieldScoreFunctions");
    assertEquals(fieldFunctions.size(), 1);
    assertEquals(fieldFunctions.get(0).get("modifier"), "log1p");
    assertFalse(context.containsKey("modifier"));

    SearchTemplateProperties nested =
        marker(
            """
            {
              "bool": {
                "should": [
                  {{#fieldScoreFunctions}}
                  {{#notARealSection}}
                  { "match_all": {} }
                  {{/notARealSection}}
                  {{/fieldScoreFunctions}}
                ]
              }
            }
            """);
    SearchTemplateException error =
        expectThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(nested, 1024));
    assertTrue(error.getMessage().contains("notARealSection"));
    assertFalse(error.getMessage().contains("leaf clauses"));
  }

  /**
   * fulltext reranks with the default blend and no floor, and light inherits that rerank rather
   * than restating it. semantic is one vector window with no cap, floor, or next, and one route
   * that sends an entity URN to similarity. similarity is the anchor's neighbors, 500 at most,
   * above a cosine of 0.8, without the anchor itself. None selects an embedding profile or an
   * entity scope, so each entity type resolves to its registry default.
   */
  @Test
  public void testShippedKeywordTemplatesRerankAndSemanticRetrievesByVector() {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    MergedSearchTemplate fulltext = loader.load(harness.opContext, FULLTEXT);
    MergedSearchTemplate light = loader.load(harness.opContext, LIGHT);
    MergedSearchTemplate semantic = loader.load(harness.opContext, SEMANTIC);
    MergedSearchTemplate similarity = loader.load(harness.opContext, SIMILARITY);

    assertTrue(SearchTemplateCapabilities.keywordRerank(fulltext));
    SearchTemplateRerankKnn blend = SearchTemplateJson.parseRerankKnn(fulltext.getKnn());
    assertEquals(blend.others(), SearchTemplateRerankKnn.KEEP_KEYWORD_PLACES);
    assertNull(blend.blendFloor());
    assertNull(blend.model());
    assertNull(blend.field());
    assertEquals(blend.vectorWeight(), SearchTemplateRerankKnn.DEFAULT_VECTOR_WEIGHT);
    assertTrue(SearchTemplateCapabilities.keywordRerank(light));
    assertEquals(light.getRetrieval(), fulltext.getRetrieval());
    assertEquals(light.getKnn(), fulltext.getKnn());
    SearchTemplateProperties storedLight = SearchTemplateBootstrap.get(LIGHT);
    assertFalse(storedLight.hasRetrieval());
    assertFalse(storedLight.hasKnn());

    assertTrue(SearchTemplateCapabilities.vectorRetrieval(semantic));
    SearchTemplateRetrieval vector = semantic.getRetrieval();
    assertNull(vector.getCandidateCap());
    assertFalse(vector.hasMinSimilarity());
    assertNull(vector.getOnFailure());
    assertNull(semantic.getKnn());
    assertNull(semantic.getLadder());
    // A miss stays on semantic: no default target, and the one route has no conditions
    assertEquals(semantic.getRoutes().size(), 1);
    assertEquals(semantic.getRoutes().get(0).target(), SIMILARITY);
    assertNull(semantic.getRoutes().get(0).match());
    assertNull(semantic.getDefaultRoute());

    assertTrue(SearchTemplateCapabilities.vectorRetrieval(similarity));
    SearchTemplateRetrieval anchored = similarity.getRetrieval();
    assertEquals(anchored.getQuerySource(), SearchTemplateCapabilities.QUERY_SOURCE_ANCHOR_ENTITY);
    assertEquals(anchored.getCandidateCap().intValue(), 500);
    assertEquals(anchored.getMinSimilarity(), 0.8f);
    assertEquals(anchored.getAnchor().getUrnParameter(), "raw");
    assertTrue(anchored.getAnchor().isExcludeSelf());
    assertNull(similarity.getKnn());
    assertNull(similarity.getLadder());
    assertTrue(similarity.getRoutes().isEmpty());

    for (MergedSearchTemplate template : List.of(fulltext, light, semantic, similarity)) {
      assertNull(template.getProfiles(), template.getUrn());
      assertFalse(template.isProfilesSet(), template.getUrn());
      assertNull(template.getScope(), template.getUrn());
      assertNull(SearchTemplateGates.legacyProfileId(template), template.getUrn());
    }
  }

  /**
   * The revert seed writes fulltext back without its keywordRerank sections, as the previous seed
   * wrote it. Over the shipped templates, every template an earlier release can select then
   * resolves to contract 1 with no retrieval or knn. semantic and similarity stay: no earlier
   * release selects them.
   */
  @Test
  public void testRevertSeedRestoresTheKeywordOnlyTemplates() {
    Map<String, SearchTemplateProperties> revert =
        SearchTemplateFixtures.readSeed("/bootstrap_mcps/search-templates-revert.yaml");
    assertEquals(revert.keySet(), Set.of(FULLTEXT));
    SearchTemplateProperties keywordOnly = SearchTemplateFixtures.readShipped().get(FULLTEXT);
    keywordOnly.removeRetrieval();
    keywordOnly.removeKnn();
    keywordOnly.setApiVersion(SearchTemplateCapabilities.API_VERSION);
    assertEquals(revert.get(FULLTEXT), keywordOnly);
    SearchTemplateChecks.check(revert.get(FULLTEXT), 1024);

    SearchTemplateFixtures.readShipped().forEach(harness::store);
    revert.forEach(harness::store);
    for (String urn : SearchTemplateBootstrap.urns()) {
      if (SEMANTIC.equals(urn) || SIMILARITY.equals(urn)) {
        continue;
      }
      MergedSearchTemplate merged = harness.loader.load(harness.opContext, urn);
      assertEquals(merged.getApiVersion(), SearchTemplateCapabilities.API_VERSION, urn);
      assertNull(merged.getRetrieval(), urn);
      assertNull(merged.getKnn(), urn);
    }
  }

  /**
   * The semantic revert seed writes semantic back as the previous seed wrote it, without the URN
   * route and the description sentence that names it. Over the shipped templates, semantic then has
   * no route, so a release without similarity embeds a URN query again.
   */
  @Test
  public void testSemanticRevertSeedDropsTheUrnRoute() {
    Map<String, SearchTemplateProperties> revert =
        SearchTemplateFixtures.readSeed("/bootstrap_mcps/search-templates-semantic-revert.yaml");
    assertEquals(revert.keySet(), Set.of(SEMANTIC));
    SearchTemplateProperties unrouted = SearchTemplateFixtures.readShipped().get(SEMANTIC);
    unrouted.setRoutes(new SearchTemplateRouteArray());
    unrouted.setDescription(VERSION_18_SEMANTIC_DESCRIPTION);
    assertEquals(revert.get(SEMANTIC), unrouted);
    SearchTemplateChecks.check(revert.get(SEMANTIC), 1024);

    SearchTemplateFixtures.readShipped().forEach(harness::store);
    revert.forEach(harness::store);
    assertTrue(harness.loader.load(harness.opContext, SEMANTIC).getRoutes().isEmpty());
  }

  /**
   * A custom child of fulltext that sets its own knn and no retrieval keeps the reading that knn
   * had before: a knn with only a field is the legacy document rerank. A child that leaves knn
   * unset inherits keywordRerank.
   */
  @Test
  public void testChildKnnKeepsItsLegacyReadingUnderTheShippedRerank() {
    SearchTemplateProperties legacy = child("Legacy");
    legacy.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    harness.store("urn:li:searchTemplate:legacyChild", legacy);
    harness.store("urn:li:searchTemplate:plainChild", child("Plain"));

    MergedSearchTemplate legacyMerged =
        harness.loader.load(harness.opContext, "urn:li:searchTemplate:legacyChild");
    assertNull(SearchTemplateCapabilities.effectiveCombine(legacyMerged));
    assertEquals(legacyMerged.getKnn(), legacy.getKnn());
    assertFalse(legacyMerged.isKnnInherited());
    MergedSearchTemplate plainMerged =
        harness.loader.load(harness.opContext, "urn:li:searchTemplate:plainChild");
    assertTrue(SearchTemplateCapabilities.keywordRerank(plainMerged));
    assertTrue(plainMerged.isKnnInherited());
  }

  /**
   * A child that sets its own keywordRerank combine, as the revert preflight asks, keeps the blend
   * its parent chain sets, so its rerank does not fall back to the default blend.
   */
  @Test
  public void testOwnKeywordRerankKeepsTheInheritedBlend() {
    SearchTemplateProperties tuned = child("Tuned");
    tuned.setKnn("{ \"vectorWeight\": 0.3, \"others\": \"keepKeywordPlaces\" }");
    harness.store("urn:li:searchTemplate:tunedChild", tuned);
    SearchTemplateProperties restated = child("Restated");
    restated.setParent(UrnUtils.getUrn("urn:li:searchTemplate:tunedChild"));
    restated.setApiVersion(SearchTemplateCapabilities.SEMANTIC_API_VERSION);
    restated.setRetrieval(
        new SearchTemplateRetrieval()
            .setCombine(SearchTemplateCapabilities.COMBINE_KEYWORD_RERANK));
    harness.store("urn:li:searchTemplate:restatedChild", restated);

    MergedSearchTemplate merged =
        harness.loader.load(harness.opContext, "urn:li:searchTemplate:restatedChild");
    assertTrue(SearchTemplateCapabilities.keywordRerank(merged));
    assertEquals(merged.getKnn(), tuned.getKnn());
    assertTrue(merged.isKnnInherited());
  }

  /**
   * A child's own retrieval drops only an inherited blend without a field. Under a parent whose knn
   * names a field, a child that sets its own retrieval keeps that knn, the legacy document rerank.
   */
  @Test
  public void testOwnRetrievalKeepsAnInheritedLegacyFieldKnn() {
    SearchTemplateProperties legacy = child("Legacy");
    legacy.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    harness.store("urn:li:searchTemplate:legacyChild", legacy);
    SearchTemplateProperties keyword = child("Keyword");
    keyword.setParent(UrnUtils.getUrn("urn:li:searchTemplate:legacyChild"));
    keyword.setRetrieval(new SearchTemplateRetrieval().setMode("keyword"));
    harness.store("urn:li:searchTemplate:keywordGrandchild", keyword);

    MergedSearchTemplate merged =
        harness.loader.load(harness.opContext, "urn:li:searchTemplate:keywordGrandchild");
    assertEquals(merged.getKnn(), legacy.getKnn());
    assertTrue(SearchTemplateCapabilities.legacyKnn(merged));
  }

  /**
   * A child's own legacy field knn below a retrieval that sets keywordRerank drops only that
   * combine. The rest of the retrieval, here its keyword mode, still applies to the child.
   */
  @Test
  public void testOwnLegacyKnnDropsOnlyTheInheritedCombine() {
    SearchTemplateProperties keyword = child("Keyword");
    keyword.setApiVersion(SearchTemplateCapabilities.SEMANTIC_API_VERSION);
    keyword.setRetrieval(
        new SearchTemplateRetrieval()
            .setMode("keyword")
            .setCombine(SearchTemplateCapabilities.COMBINE_KEYWORD_RERANK));
    harness.store("urn:li:searchTemplate:keywordChild", keyword);
    SearchTemplateProperties legacy = child("Legacy");
    legacy.setParent(UrnUtils.getUrn("urn:li:searchTemplate:keywordChild"));
    legacy.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    harness.store("urn:li:searchTemplate:legacyGrandchild", legacy);

    MergedSearchTemplate merged =
        harness.loader.load(harness.opContext, "urn:li:searchTemplate:legacyGrandchild");
    assertEquals(merged.getRetrieval(), new SearchTemplateRetrieval().setMode("keyword"));
    assertEquals(merged.getKnn(), legacy.getKnn());
    assertTrue(SearchTemplateCapabilities.legacyKnn(merged));
  }

  private static SearchTemplateProperties child(String name) {
    SearchTemplateProperties properties = new SearchTemplateProperties();
    properties.setName(name);
    properties.setDialect(SearchTemplateDialect.ELASTICSEARCH);
    properties.setEditable(true);
    properties.setParent(UrnUtils.getUrn(FULLTEXT));
    return properties;
  }

  /**
   * A quoted query matches a description holding its phrase, at any length. The phrase is the text
   * as typed, analyzed as the index analyzes descriptions: the letter/digit split would look for
   * {@code cargo} and {@code 2018}, which the index never holds apart. Four or more tokens keep the
   * high boost that lets a pasted description rank its holder first.
   */
  @Test
  public void testQuotedQueryMatchesDescriptionPhrase() throws Exception {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    JsonNode shortPhrase =
        descriptionPhrase(
            SearchTemplateFixtures.JSON.readTree(
                render(loader, "urn:li:searchTemplate:exact", "\"cargo2018 vessels\"")));
    assertEquals(shortPhrase.path("query").asText(), "cargo2018 vessels");
    assertEquals(shortPhrase.path("analyzer").asText(), "v3_text");
    assertEquals(shortPhrase.path("slop").asInt(), 0);
    assertEquals(shortPhrase.path("boost").asDouble(), 1.0d);

    JsonNode longPhrase =
        descriptionPhrase(
            SearchTemplateFixtures.JSON.readTree(
                render(
                    loader,
                    "urn:li:searchTemplate:exact",
                    "\"basic information about a customer\"")));
    assertEquals(longPhrase.path("query").asText(), "basic information about a customer");
    assertEquals(longPhrase.path("boost").asDouble(), 100.0d);
  }

  /**
   * A compound synonym requires every word. The original one-token query stays lenient. Fulltext
   * repeats the synonym on the shared fields, name, and qualifiedName. Id and email stay literal. A
   * single word skips the shared fields on the light query and keeps name and qualifiedName. The
   * light query itself also matches id and email.
   */
  @Test
  public void testCompoundSynonymRequiresEveryToken() throws Exception {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    JsonNode fulltext =
        SearchTemplateFixtures.JSON.readTree(
            render(loader, "urn:li:searchTemplate:fulltext", "dataPlatform"));
    assertClause(fulltext, "simple_query_string", "data platform", "default_operator", "and", 3);
    assertClause(fulltext, "simple_query_string", "dataPlatform~2", "default_operator", "or", 4);

    JsonNode light =
        SearchTemplateFixtures.JSON.readTree(
            render(loader, "urn:li:searchTemplate:light", "dataPlatform"));
    assertClause(light, "multi_match", "data platform", "operator", "and", 2);
    assertClause(light, "multi_match", "dataPlatform", "operator", "or", 4);
  }

  @Test
  public void testExactColumnsMergesExactShouldClausesAndAddsExactColumnTerm() throws Exception {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    EntitySpec dataset = harness.registry.getEntitySpec("dataset");

    for (String query : List.of("\"loan_id\"", "\"basic information about a customer\"")) {
      JsonNode exact = SearchTemplateFixtures.JSON.readTree(render(loader, EXACT, query, dataset));
      JsonNode exactColumns =
          SearchTemplateFixtures.JSON.readTree(render(loader, EXACT_COLUMNS, query, dataset));

      JsonNode exactBool = exact.path("function_score").path("query").path("bool");
      JsonNode exactColumnsBool = exactColumns.path("function_score").path("query").path("bool");
      assertEquals(exactColumnsBool.path("minimum_should_match").asText(), "1", query);

      List<JsonNode> exactShould = arrayElements(exactBool.path("should"));
      List<JsonNode> exactColumnsShould = arrayElements(exactColumnsBool.path("should"));
      assertEquals(exactColumnsShould.size(), exactShould.size() + 1, query);
      for (JsonNode parentClause : exactShould) {
        assertTrue(exactColumnsShould.contains(parentClause), query + " missing " + parentClause);
      }

      if (query.split(" ").length >= 4) {
        assertTrue(exactColumns.toString().contains("description"), query);
      }

      List<JsonNode> exactColumnClauses = findExactColumnClauses(exactColumns);
      assertEquals(exactColumnClauses.size(), 1, query);
      JsonNode disMax = exactColumnClauses.get(0);
      assertEquals(disMax.path("_name").asText(), "exactColumn", query);
      List<JsonNode> exactTerms = arrayElements(disMax.path("queries"));
      assertEquals(exactTerms.size(), 2, disMax.toString());
      String expectedValue = query.substring(1, query.length() - 1);
      JsonNode leafTerm = exactTerms.get(0).path("term").get("name_1");
      JsonNode qualifiedTerm = exactTerms.get(1).path("term").get("qualifiedName_1");
      assertTrue(leafTerm != null && leafTerm.isObject(), disMax.toString());
      assertTrue(qualifiedTerm != null && qualifiedTerm.isObject(), disMax.toString());
      for (JsonNode termField : List.of(leafTerm, qualifiedTerm)) {
        assertEquals(termField.path("value").asText(), expectedValue, query);
        assertEquals(termField.path("boost").asDouble(), 8.0d, query);
        assertTrue(termField.path("case_insensitive").asBoolean(), query);
        assertTrue(termField.path("_name").isMissingNode(), termField.toString());
      }
    }
  }

  @Test
  public void testFulltextColumnsKeepsParentClausesAndAddsColumnClauses() throws Exception {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    EntitySpec dataset = harness.registry.getEntitySpec("dataset");

    JsonNode fulltext =
        SearchTemplateFixtures.JSON.readTree(render(loader, FULLTEXT, "loan_id", dataset));
    JsonNode fulltextColumns =
        SearchTemplateFixtures.JSON.readTree(render(loader, FULLTEXT_COLUMNS, "loan_id", dataset));

    List<JsonNode> parentQueries = disMaxQueries(fulltext);
    List<JsonNode> childQueries = disMaxQueries(fulltextColumns);
    assertEquals(childQueries.size(), parentQueries.size() + 2);
    for (JsonNode parentClause : parentQueries) {
      assertTrue(childQueries.contains(parentClause), "Missing parent clause: " + parentClause);
    }

    List<JsonNode> exactColumnClauses = findExactColumnClauses(fulltextColumns);
    assertEquals(exactColumnClauses.size(), 1);
    JsonNode exactDisMax = exactColumnClauses.get(0);
    assertEquals(exactDisMax.path("_name").asText(), "exactColumn");
    List<JsonNode> exactTerms = arrayElements(exactDisMax.path("queries"));
    assertEquals(exactTerms.size(), 2, exactDisMax.toString());
    JsonNode leafTerm = exactTerms.get(0).path("term").get("name_1");
    JsonNode qualifiedTerm = exactTerms.get(1).path("term").get("qualifiedName_1");
    assertTrue(leafTerm != null && leafTerm.isObject(), exactDisMax.toString());
    assertTrue(qualifiedTerm != null && qualifiedTerm.isObject(), exactDisMax.toString());
    for (JsonNode termBody : List.of(leafTerm, qualifiedTerm)) {
      assertEquals(termBody.path("value").asText(), "loan_id");
      assertEquals(termBody.path("boost").asDouble(), 50.0d);
      assertTrue(termBody.path("case_insensitive").asBoolean());
      assertTrue(termBody.path("_name").isMissingNode(), termBody.toString());
    }

    JsonNode columnSimpleQuery = findColumnSimpleQuery(fulltextColumns);
    assertEquals(
        columnSimpleQuery.path("default_operator").asText().toLowerCase(Locale.ROOT), "and");
    List<String> columnFields = new ArrayList<>();
    columnSimpleQuery.path("fields").forEach(f -> columnFields.add(f.asText()));
    assertTrue(
        columnFields.stream().anyMatch(f -> f.startsWith("name_1.text^")), "" + columnFields);
    assertTrue(
        columnFields.stream().anyMatch(f -> f.startsWith("name_1.stemmed^")), "" + columnFields);
    assertTrue(
        columnFields.stream().anyMatch(f -> f.startsWith("qualifiedName_1.text^")),
        "" + columnFields);
    assertTrue(
        columnFields.stream().anyMatch(f -> f.startsWith("qualifiedName_1.stemmed^")),
        "" + columnFields);
    assertTrue(columnFields.stream().anyMatch(f -> f.startsWith("description_1.text^")));
    assertTrue(columnFields.stream().anyMatch(f -> f.startsWith("description_1.stemmed^")));

    for (String nonColumnTemplate : List.of(FULLTEXT, EXACT, LIGHT)) {
      String query = EXACT.equals(nonColumnTemplate) ? "\"loan_id\"" : "loan_id";
      JsonNode rendered =
          SearchTemplateFixtures.JSON.readTree(render(loader, nonColumnTemplate, query, dataset));
      assertTrue(
          findExactColumnClauses(rendered).isEmpty(),
          nonColumnTemplate + " must not contain exactColumn");
    }
  }

  @Test
  public void testSearchColumnsRoutingAndDefaultLightUnchanged() {
    harness.installShippedTemplates();
    harness.templates.getDefaults().put("fulltext", new HashMap<>(Map.of("default", SEARCH)));
    harness
        .templates
        .getSurfaces()
        .put(
            SearchTemplateSurfaces.SEARCH_ENTITIES,
            new HashMap<>(Map.of("fulltext", new HashMap<>(Map.of("default", ENTRY)))));
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            harness.elastic(),
            null,
            harness.loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());

    OperationContext columnsContext =
        harness
            .opContext
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES)
            .withSearchFlags(
                flags ->
                    flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(SEARCH_COLUMNS)));

    Map<String, String> expectedRoutes =
        Map.of(
            "loan_id",
            FULLTEXT_COLUMNS,
            "customer email address",
            FULLTEXT_COLUMNS,
            "\"loan_id\"",
            EXACT_COLUMNS,
            "*",
            "urn:li:searchTemplate:list",
            "",
            "urn:li:searchTemplate:list",
            "urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)",
            "urn:li:searchTemplate:identity",
            SearchQueryBuilder.STRUCTURED_QUERY_PREFIX + "name:loan",
            STRUCTURED_COLUMNS,
            SearchQueryBuilder.STRUCTURED_QUERY_PREFIX + "\"loan\"",
            STRUCTURED_EXACT_COLUMNS,
            SearchQueryBuilder.STRUCTURED_QUERY_PREFIX
                + "urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)",
            "urn:li:searchTemplate:identity",
            SearchQueryBuilder.STRUCTURED_QUERY_PREFIX + "*",
            "urn:li:searchTemplate:list");

    for (Map.Entry<String, String> entry : expectedRoutes.entrySet()) {
      OperationContext bound =
          coordinator.bind(columnsContext, entry.getKey(), false, List.of("dataset"));
      assertEquals(
          bound.getSearchContext().getResolvedSearchTemplate().getUrn(),
          entry.getValue(),
          "Query: " + entry.getKey());
    }

    // Without the searchColumns flag, interactive SEARCH_ENTITIES still starts at light
    OperationContext defaultInteractive =
        coordinator.bind(
            harness.opContext.withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES),
            "loan_id",
            false,
            List.of("dataset"));
    assertEquals(defaultInteractive.getSearchContext().getResolvedSearchTemplate().getUrn(), LIGHT);
  }

  @Test
  public void testStructuredColumnsTemplateAddsColumnFieldsAndExactColumn() throws Exception {
    SearchTemplateLoader loader = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
    EntitySpec dataset = harness.registry.getEntitySpec("dataset");
    List<String> expectedColumnFields =
        List.of(
            "name_1.text^2.0",
            "name_1.stemmed^1.0",
            "qualifiedName_1.text^2.0",
            "qualifiedName_1.stemmed^1.0",
            "description_1.text^0.5",
            "description_1.stemmed^0.25");

    JsonNode structuredColumns =
        SearchTemplateFixtures.JSON.readTree(
            render(
                loader,
                STRUCTURED_COLUMNS,
                SearchQueryBuilder.STRUCTURED_QUERY_PREFIX + "loan_id",
                dataset));
    List<JsonNode> exactColumnClauses = findExactColumnClauses(structuredColumns);
    assertEquals(exactColumnClauses.size(), 1);
    for (JsonNode term : arrayElements(exactColumnClauses.get(0).path("queries"))) {
      JsonNode body = term.path("term").elements().next();
      assertEquals(body.path("value").asText(), "loan_id");
      assertEquals(body.path("boost").asDouble(), 8.0d);
    }

    List<JsonNode> queryStrings = new ArrayList<>();
    collectQueryStrings(structuredColumns, queryStrings);
    assertEquals(queryStrings.size(), 1, structuredColumns.toString());
    List<String> renderedFields = new ArrayList<>();
    queryStrings.get(0).path("fields").forEach(f -> renderedFields.add(f.asText()));
    assertTrue(
        renderedFields.containsAll(expectedColumnFields),
        "Expected column fields in " + renderedFields);

    // Default structured template renders neither column fields nor exactColumn
    JsonNode plainStructured =
        SearchTemplateFixtures.JSON.readTree(
            render(
                loader,
                STRUCTURED,
                SearchQueryBuilder.STRUCTURED_QUERY_PREFIX + "loan_id",
                dataset));
    assertTrue(findExactColumnClauses(plainStructured).isEmpty());
    List<JsonNode> plainQueryStrings = new ArrayList<>();
    collectQueryStrings(plainStructured, plainQueryStrings);
    assertEquals(plainQueryStrings.size(), 1);
    List<String> plainFields = new ArrayList<>();
    plainQueryStrings.get(0).path("fields").forEach(f -> plainFields.add(f.asText()));
    for (String columnField : expectedColumnFields) {
      assertFalse(plainFields.contains(columnField), "Unexpected " + columnField);
    }

    // In a mixed query, only the unqualified term carries column fields
    JsonNode mixed =
        SearchTemplateFixtures.JSON.readTree(
            render(
                loader,
                STRUCTURED_COLUMNS,
                SearchQueryBuilder.STRUCTURED_QUERY_PREFIX + "name:orders city",
                dataset));
    List<JsonNode> mixedQueryStrings = new ArrayList<>();
    collectQueryStrings(mixed, mixedQueryStrings);
    assertEquals(mixedQueryStrings.size(), 1, mixed.toString());
    assertEquals(mixedQueryStrings.get(0).path("query").asText(), "city");
    List<String> cityFields = new ArrayList<>();
    mixedQueryStrings.get(0).path("fields").forEach(f -> cityFields.add(f.asText()));
    assertTrue(cityFields.containsAll(expectedColumnFields), "Expected column fields on city");
  }

  private static void collectQueryStrings(JsonNode node, List<JsonNode> out) {
    if (node == null || node.isNull()) {
      return;
    }
    if (node.isObject()) {
      if (node.has("query_string")) {
        out.add(node.get("query_string"));
      }
      node.fields().forEachRemaining(entry -> collectQueryStrings(entry.getValue(), out));
    } else if (node.isArray()) {
      node.forEach(item -> collectQueryStrings(item, out));
    }
  }

  private String render(SearchTemplateLoader loader, String urn) {
    return render(loader, urn, "orders");
  }

  private String render(SearchTemplateLoader loader, String urn, String query) {
    return render(loader, urn, query, TestEntitySpecBuilder.getSpec());
  }

  private String render(SearchTemplateLoader loader, String urn, String query, EntitySpec spec) {
    OperationContext bound =
        harness.opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(urn, 1L, "fulltext", null));
    return new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
        .render(bound, List.of(spec), query, true)
        .toString();
  }

  private static List<JsonNode> arrayElements(JsonNode array) {
    List<JsonNode> elements = new ArrayList<>();
    if (array != null && array.isArray()) {
      array.forEach(elements::add);
    }
    return elements;
  }

  private static List<JsonNode> disMaxQueries(JsonNode node) {
    for (JsonNode disMax : node.findValues("dis_max")) {
      if (disMax.has("queries") && disMax.get("queries").isArray()) {
        return arrayElements(disMax.get("queries"));
      }
    }
    throw new AssertionError("No dis_max queries in " + node);
  }

  private static List<JsonNode> findExactColumnClauses(JsonNode node) {
    List<JsonNode> found = new ArrayList<>();
    collectNamedClauses(node, "exactColumn", found);
    return found;
  }

  private static void collectNamedClauses(JsonNode node, String name, List<JsonNode> found) {
    if (node == null) {
      return;
    }
    if (node.isObject()) {
      if (name.equals(node.path("_name").asText())) {
        found.add(node);
      }
      node.fields().forEachRemaining(entry -> collectNamedClauses(entry.getValue(), name, found));
    } else if (node.isArray()) {
      node.forEach(child -> collectNamedClauses(child, name, found));
    }
  }

  private static JsonNode findColumnSimpleQuery(JsonNode node) {
    for (JsonNode sqs : node.findValues("simple_query_string")) {
      JsonNode fields = sqs.path("fields");
      if (fields.isArray()) {
        for (JsonNode field : fields) {
          if (field.asText().startsWith("name_1.")) {
            return sqs;
          }
        }
      }
    }
    throw new AssertionError("No column simple_query_string in " + node);
  }

  private static JsonNode descriptionPhrase(JsonNode node) {
    for (JsonNode match : node.findValues("match_phrase")) {
      var fields = match.fields();
      while (fields.hasNext()) {
        var field = fields.next();
        if (field.getKey().contains("description")) {
          return field.getValue();
        }
      }
    }
    throw new AssertionError(node.toString());
  }

  private static void assertClause(
      JsonNode node,
      String clause,
      String query,
      String operatorField,
      String operator,
      int expected) {
    List<JsonNode> matches = new ArrayList<>();
    collectClauses(node, clause, query, matches);
    assertEquals(matches.size(), expected, clause + " " + query);
    for (JsonNode match : matches) {
      assertEquals(match.path(operatorField).asText().toLowerCase(Locale.ROOT), operator);
    }
  }

  private static void collectClauses(
      JsonNode node, String clause, String query, List<JsonNode> matches) {
    if (node == null) {
      return;
    }
    if (node.isObject()) {
      JsonNode body = node.get(clause);
      if (body != null && query.equals(body.path("query").asText())) {
        matches.add(body);
      }
      node.fields()
          .forEachRemaining(entry -> collectClauses(entry.getValue(), clause, query, matches));
    } else if (node.isArray()) {
      node.forEach(child -> collectClauses(child, clause, query, matches));
    }
  }

  private static SearchTemplateProperties marker(String query) {
    SearchTemplateProperties properties = new SearchTemplateProperties();
    properties.setName("Marker");
    properties.setDialect(SearchTemplateDialect.ELASTICSEARCH);
    properties.setEditable(false);
    properties.setQuery(query);
    return properties;
  }
}

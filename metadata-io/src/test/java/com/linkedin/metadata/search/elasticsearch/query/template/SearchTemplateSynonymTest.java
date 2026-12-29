package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchFieldConfig;
import com.linkedin.search.template.SearchFieldBoost;
import com.linkedin.search.template.SearchFieldBoostArray;
import com.linkedin.search.template.SearchFieldOverrides;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.testng.annotations.Test;

public class SearchTemplateSynonymTest {

  @Test
  public void testEquivalenceExpansionsSkipExplicitRules() {
    List<String> prod = SearchTemplateSynonyms.expansions("prod");
    assertFalse(prod.isEmpty(), prod.toString());
    assertFalse(prod.contains("prod"), prod.toString());
    for (String other : prod) {
      List<String> back = SearchTemplateSynonyms.expansions(other);
      assertTrue(back.contains("prod"), other);
      assertFalse(back.contains(other), back.toString());
    }
    assertTrue(SearchTemplateSynonyms.expansions("cac").isEmpty());
    assertFalse(SearchTemplateSynonyms.expansions("cac").contains("customer"));
    assertEquals(SearchTemplateSynonyms.expansions(""), List.of());
  }

  /** A term on several lines takes the members of all of them; other terms keep their own line. */
  @Test
  public void testATermOnSeveralLinesTakesEveryLinesMembers() {
    Map<String, List<String>> catalog =
        SearchTemplateSynonyms.parse(
            List.of(
                "# a comment",
                "org, organization",
                "Organization, organisation",
                "cac => cac, customer"));
    assertEquals(catalog.get("organization"), List.of("org", "organisation"));
    assertEquals(catalog.get("org"), List.of("organization"));
    assertEquals(catalog.get("organisation"), List.of("organization"));
    assertNull(catalog.get("cac"));
  }

  @Test
  public void hyphenatedPhrasesAreFoundByTheirWords() {
    SearchTemplateSynonyms.SynonymGraph graph =
        SearchTemplateSynonyms.SynonymGraph.of(List.of("mfa, multi-factor authentication, 2fa"));
    assertTrue(graph.expand("multi factor authentication").contains("mfa"));
    assertTrue(graph.expand("enable multi-factor authentication now").contains("2fa"));
    assertTrue(graph.expand("multi factor").isEmpty());
  }

  /**
   * Matched fields take synonyms as the analyzers' synonym graph applies them: at each word the
   * longest input that starts there wins and covers its words, which get no synonyms of their own.
   * The input of an explicit rule covers its words too and adds the rule's outputs, but not one
   * word of a multi-word term on the rule.
   */
  @Test
  public void matchExpansionsTakeTheLongestInputAtEachWord() {
    SearchTemplateSynonyms.SynonymGraph platform =
        SearchTemplateSynonyms.SynonymGraph.of(
            List.of("data platform, dataplatform", "platform, pltfm"));
    assertEquals(platform.expand("data platform"), List.of("dataplatform"));
    assertEquals(platform.expand("platform team"), List.of("pltfm"));
    SearchTemplateSynonyms.SynonymGraph mfa =
        SearchTemplateSynonyms.SynonymGraph.of(
            List.of(
                "mfa, multi-factor authentication, 2fa",
                "auth, authentication, authorize, authorization"));
    assertEquals(mfa.expand("multi-factor authentication"), List.of("mfa", "2fa"));
    assertEquals(mfa.expand("authentication"), List.of("auth", "authorize", "authorization"));
    SearchTemplateSynonyms.SynonymGraph explicit =
        SearchTemplateSynonyms.SynonymGraph.of(
            List.of(
                "cac, customer acquisition cost => cac, customer, acquisition, cost",
                "customer, client"));
    assertEquals(explicit.expand("customer acquisition cost"), List.of("cac"));
    assertEquals(explicit.expand("cac"), List.of());
    assertEquals(explicit.expand("customer churn"), List.of("client"));
  }

  /**
   * The analyzers parse a rule through ASCII folding and lower case, and the scan folds the query,
   * so an accented rule term is found by its folded words, and its members come back folded.
   */
  @Test
  public void matchExpansionsFoldAccentedRuleTerms() {
    SearchTemplateSynonyms.SynonymGraph graph =
        SearchTemplateSynonyms.SynonymGraph.of(
            List.of("Café Crème, coffee shop, espresso", "Naïve => simple"));
    assertEquals(graph.expand("cafe creme"), List.of("coffee shop", "espresso"));
    assertEquals(graph.expand("Café Crème"), List.of("coffee shop", "espresso"));
    assertEquals(graph.expand("espresso"), List.of("cafe creme", "coffee shop"));
    assertEquals(graph.expand("naive"), List.of("simple"));
  }

  /**
   * Template lists look the whole query and each of its tokens up as typed, lower case, as they
   * always have, so another spelling of a phrase is not found. The matched-field graph reads the
   * query by its words, as the analyzers split them, and finds it.
   */
  @Test
  public void templateListsReadTheQueryAsTyped() {
    Map<String, List<String>> mfa =
        SearchTemplateSynonyms.lastLines(List.of("mfa, multi-factor authentication, 2fa"));
    assertEquals(mfa.get("multi-factor authentication"), List.of("mfa", "2fa"));
    assertNull(mfa.get("multi factor authentication"));
    assertEquals(SearchTemplateSynonyms.wholeQuery("Data Platform"), List.of("dataplatform"));
    for (String query : List.of("data-platform", "Data.Platform", "staging.")) {
      assertTrue(SearchTemplateSynonyms.wholeQuery(query).isEmpty(), query);
      assertTrue(SearchTemplateSynonyms.expansions(query).isEmpty(), query);
      assertFalse(SearchTemplateSynonyms.matchExpansions(query).isEmpty(), query);
    }
    assertFalse(SearchTemplateSynonyms.expansions("data-platform team").contains("dataplatform"));
    assertTrue(SearchTemplateSynonyms.wholeQuery("s3").contains("s_3"));
    assertTrue(SearchTemplateSynonyms.wholeQuery("s_3").contains("s3"));
  }

  /**
   * A line that lists two spellings of a phrase gives each spelling the other, whichever comes
   * last: each spelling is its own term, and a keyword clause compares them as different values.
   */
  @Test
  public void templateListsGiveEachSpellingOfAPhraseTheOther() {
    for (String line :
        List.of(
            "mfa, multi-factor authentication, multi factor authentication",
            "mfa, multi factor authentication, multi-factor authentication")) {
      Map<String, List<String>> catalog = SearchTemplateSynonyms.lastLines(List.of(line));
      assertEquals(
          Set.copyOf(catalog.get("multi-factor authentication")),
          Set.of("mfa", "multi factor authentication"),
          line);
      assertEquals(
          Set.copyOf(catalog.get("multi factor authentication")),
          Set.of("mfa", "multi-factor authentication"),
          line);
      assertEquals(
          Set.copyOf(catalog.get("mfa")),
          Set.of("multi-factor authentication", "multi factor authentication"),
          line);
    }
  }

  /**
   * A term listed twice on a line is one member, so a template list renders it once, and the
   * synonym cap, which takes the first members of the list, counts distinct members, as it does for
   * {@code synonyms}.
   */
  @Test
  public void templateListsHoldEachMemberOnce() {
    assertEquals(
        SearchTemplateSynonyms.lastLines(List.of("pii, personal data, pii")).get("personal data"),
        List.of("pii"));
    assertEquals(
        SearchTemplateSynonyms.lastLines(List.of("q, a, a, b")).get("q"), List.of("a", "b"));
  }

  /**
   * Template lists keep the last line that lists a term, as they always have; the matched-field
   * view takes every line.
   */
  @Test
  public void templateListsKeepATermsLastLine() {
    List<String> lines = List.of("org, organization", "organization, organisation");
    assertEquals(
        SearchTemplateSynonyms.lastLines(lines).get("organization"), List.of("organisation"));
    assertEquals(
        SearchTemplateSynonyms.parse(lines).get("organization"), List.of("org", "organisation"));
    assertTrue(
        SearchTemplateSynonyms.matchExpansions("data platform team").contains("dataplatform"));
    assertFalse(SearchTemplateSynonyms.expansions("data platform team").contains("dataplatform"));
  }

  /** A word's synonym is not a synonym of a longer query, so the whole-query list leaves it out. */
  @Test
  public void testWholeQuerySynonymsLeaveOutWordSynonyms() {
    assertEquals(
        SearchTemplateSynonyms.wholeQuery("prod"), SearchTemplateSynonyms.expansions("prod"));
    assertFalse(SearchTemplateSynonyms.expansions("prod orders").isEmpty());
    assertTrue(SearchTemplateSynonyms.wholeQuery("prod orders").isEmpty());
    assertTrue(SearchTemplateSynonyms.wholeQuery("data platform").contains("dataplatform"));
    assertEquals(SearchTemplateSynonyms.wholeQuery(" "), List.of());

    SearchTemplateQueryShape phrase = SearchTemplateQueryShape.of("prod orders");
    assertFalse(phrase.synonyms.isEmpty());
    assertTrue(phrase.exactSynonyms.isEmpty());
    assertEquals(
        SearchTemplateQueryShape.of("Data Platform").exactSynonyms, List.of("dataplatform"));
    // A body may branch on the list at write time.
    SearchTemplateMustache.validationContext(
        "{{#exactSynonyms}}{ \"term\": { \"name\": \"{{synonym}}\" } }{{/exactSynonyms}}");
  }

  /**
   * Matched fields take no rendered exactSynonyms list, and need none: the list is not empty only
   * when the whole query is a term of an equivalence line, and the synonym graph the scan reads
   * takes that term at the first word and gives it the members of every line that lists it. Checked
   * for every term of the synonym files the analyzers load.
   */
  @Test
  public void testMatchExpansionsHoldEveryWholeQuerySynonym() throws IOException {
    List<String> lines = new ArrayList<>();
    for (Resource file :
        new PathMatchingResourcePatternResolver()
            .getResources("classpath*:elasticsearch/synonyms/*.txt")) {
      try (InputStream in = file.getInputStream()) {
        lines.addAll(new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList());
      }
    }
    Set<String> terms = SearchTemplateSynonyms.parse(lines).keySet();
    assertFalse(terms.isEmpty());
    for (String term : terms) {
      List<String> graph = SearchTemplateSynonyms.matchExpansions(term);
      for (String synonym : SearchTemplateSynonyms.wholeQuery(term)) {
        assertTrue(graph.contains(SearchTemplateSynonyms.fold(synonym)), term + ": " + synonym);
      }
    }
  }

  /**
   * The matched-field graph and the whole-query list read repeated whitespace inside the query as
   * one space, as the analyzers split words. The legacy token list reads the query as typed.
   */
  @Test
  public void testRepeatedSpacesInsideTheQueryFindTheSamePhraseInTheGraph() {
    List<String> phrase = SearchTemplateSynonyms.matchExpansions("data platform");
    assertTrue(phrase.contains("dataplatform"), phrase.toString());
    assertEquals(SearchTemplateSynonyms.matchExpansions("Data  platform"), phrase);
    assertEquals(SearchTemplateSynonyms.matchExpansions(" data \t platform "), phrase);
    assertEquals(SearchTemplateSynonyms.wholeQuery("data  platform"), List.of("dataplatform"));
    assertEquals(SearchTemplateSynonyms.wholeQuery(" Data \t platform "), List.of("dataplatform"));
    // A no-break space, as a copied query can hold, separates words too
    assertEquals(
        SearchTemplateSynonyms.wholeQuery("data\u00a0platform\u00a0"), List.of("dataplatform"));
    assertFalse(SearchTemplateSynonyms.expansions("data  platform").contains("dataplatform"));
  }

  @Test
  public void testEmptySynonymListRendersNoClauses() {
    String template = "{{#synonymQueries}}{{.}}{{/synonymQueries}}";
    List<String> prodExpansions = SearchTemplateSynonyms.expansions("prod");
    assertFalse(prodExpansions.isEmpty(), prodExpansions.toString());
    Map<String, Object> prod = new LinkedHashMap<>();
    prod.put("synonymQueries", prodExpansions);
    assertEquals(SearchTemplateMustache.render(template, prod), String.join("", prodExpansions));

    Map<String, Object> cac = new LinkedHashMap<>();
    cac.put("synonymQueries", SearchTemplateSynonyms.expansions("cac"));
    assertEquals(SearchTemplateMustache.render(template, cac), "");

    Map<String, Object> empty = new LinkedHashMap<>();
    empty.put("synonymQueries", List.of());
    assertEquals(SearchTemplateMustache.render(template, empty), "");
  }

  @Test
  public void testQueryShape() {
    SearchTemplateQueryShape orders = SearchTemplateQueryShape.of("orders2017");
    assertEquals(orders.normalized, "orders 2017");
    assertEquals(orders.wholeIdentifier, "orders2017");
    assertEquals(orders.letterDigitQuery, "orders 2017");
    SearchTemplateQueryShape job = SearchTemplateQueryShape.of("load_job-0001");
    assertEquals(job.wholeIdentifier, "load_job-0001");
    assertEquals(job.letterDigitQuery, null);
    assertEquals(SearchTemplateQueryShape.of("lake/events").wholeIdentifier, "lake/events");
    assertEquals(SearchTemplateQueryShape.of("lake events").wholeIdentifier, null);
    assertEquals(SearchTemplateQueryShape.of("orders").fuzzyQuery, "orders~1");
    assertEquals(SearchTemplateQueryShape.of("name").fuzzyQuery, "name");
    assertEquals(SearchTemplateQueryShape.of("qualified").fuzzyQuery, "qualified~2");
    assertEquals(SearchTemplateQueryShape.of("orders").wildcardTerm, "orders");
    assertEquals(SearchTemplateQueryShape.of("orders2017").wildcardTerm, "orders2017");
    assertEquals(SearchTemplateQueryShape.of("name").wildcardTerm, null);
    assertTrue(SearchTemplateQueryShape.of("db.schema.table").nameOnly);
    assertFalse(SearchTemplateQueryShape.of("hello db.table").nameOnly);
    assertTrue(SearchTemplateQueryShape.stopOnEmptyLight("1234567"));
    assertTrue(SearchTemplateQueryShape.stopOnEmptyLight("a.b.c.d"));
    assertFalse(SearchTemplateQueryShape.stopOnEmptyLight("orders"));
    assertFalse(SearchTemplateQueryShape.stopOnEmptyLight("orders 2017"));
    assertTrue(SearchTemplateQueryShape.of("orders2017").exactNameLetterDigit());
    assertTrue(SearchTemplateQueryShape.of("cargo2017").exactNameLetterDigit());
    assertFalse(SearchTemplateQueryShape.of("sales orders2017").exactNameLetterDigit());
    assertTrue(SearchTemplateQueryShape.of("fleet_v2").exactNameLetterDigit());
    assertFalse(SearchTemplateQueryShape.of("orders2017!").exactNameLetterDigit());
    assertTrue(SearchTemplateQueryShape.isIdentity("urn:li:corpuser:alice"));
    assertTrue(
        SearchTemplateQueryShape.isIdentity("urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)"));
    assertTrue(SearchTemplateQueryShape.isIdentity("gs://bucket/path"));
    assertTrue(SearchTemplateQueryShape.isIdentity("s3:\\/\\/bucket\\/key"));
    assertTrue(SearchTemplateQueryShape.isIdentity("hdfs:\\/\\/warehouse\\/events"));
    assertFalse(SearchTemplateQueryShape.isIdentity("orders"));
    assertFalse(SearchTemplateQueryShape.isIdentity("urn:orders"));
    assertFalse(SearchTemplateQueryShape.isIdentity("URN:orders"));
    assertFalse(SearchTemplateQueryShape.isIdentity("urn:"));
    assertFalse(SearchTemplateQueryShape.isIdentity("urn:li:"));
    assertEquals(SearchTemplateQueryShape.of("s3://bucket/path/object").lastSegment, "object");
    assertEquals(
        SearchTemplateQueryShape.of("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)")
            .lastSegment,
        "db.table");
    assertEquals(SearchTemplateQueryShape.of("db.schema.table").fqnQuery, "db schema table");
  }

  @Test
  public void testSpacelessDottedSegments() {
    SearchTemplateQueryShape pet = SearchTemplateQueryShape.of("analytics.pet_details");
    assertTrue(pet.spacelessDotted);
    assertEquals(pet.terminalSegment, "pet_details");
    assertEquals(pet.qualifierSegments, List.of("analytics"));

    SearchTemplateQueryShape orders = SearchTemplateQueryShape.of("my_db.analytics.orders");
    assertTrue(orders.spacelessDotted);
    assertEquals(orders.terminalSegment, "orders");
    assertEquals(orders.qualifierSegments, List.of("my_db", "analytics"));

    for (String query :
        List.of(
            "orders.",
            "high speed aircraft .",
            "urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)")) {
      SearchTemplateQueryShape shape = SearchTemplateQueryShape.of(query);
      assertFalse(shape.spacelessDotted, query);
      assertNull(shape.terminalSegment, query);
      assertEquals(shape.qualifierSegments, List.of(), query);
    }
    assertEquals(SearchTemplateQueryShape.wildcardLiteral("a*b?c\\d"), "a\\*b\\?c\\\\d");
  }

  @Test
  public void testLogicalRootOverridesRespectDegree() {
    List<SearchFieldConfig> base =
        List.of(
            field("name.text", 10),
            field("name.stemmed", 5),
            field("name_1.text", 4),
            field("name_1.stemmed", 2));
    SearchFieldOverrides remove = new SearchFieldOverrides();
    remove.setRemove(new StringArray("name"));
    List<SearchFieldConfig> withoutRoot = SearchTemplateFields.applyTemplate(base, remove);
    assertEquals(
        withoutRoot.stream().map(SearchFieldConfig::fieldName).toList(),
        List.of("name_1.text", "name_1.stemmed"));

    SearchFieldBoost degreeOne = new SearchFieldBoost().setFieldName("name_1").setBoost(7.0);
    SearchFieldOverrides override = new SearchFieldOverrides();
    override.setOverride(new SearchFieldBoostArray(degreeOne));
    List<SearchFieldConfig> overridden = SearchTemplateFields.applyTemplate(base, override);
    assertEquals(
        overridden.stream()
            .filter(field -> field.fieldName().startsWith("name_1."))
            .map(SearchFieldConfig::boost)
            .toList(),
        List.of(7.0f, 7.0f));
    assertEquals(overridden.get(0).boost(), 10.0f);
  }

  private static SearchFieldConfig field(String name, float boost) {
    return SearchFieldConfig.detectSubFieldType(
        name, boost, SearchableAnnotation.FieldType.TEXT, true);
  }
}

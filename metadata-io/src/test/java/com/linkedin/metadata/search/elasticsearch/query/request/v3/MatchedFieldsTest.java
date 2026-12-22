package com.linkedin.metadata.search.elasticsearch.query.request.v3;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFields;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSynonyms;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class MatchedFieldsTest {

  @Test
  public void testStructuredPropertyStopsAtTheFirstMatch() {
    Map<String, Object> nested =
        Map.of(
            "structuredProperties", Map.of("businessName", List.of("Orders", "Customer Orders")));
    List<MatchedField> matched =
        new MatchedFields("customer orders", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(nested, List.of("structuredProperties.businessName", "name"));

    assertEquals(names(matched), List.of("structuredProperties.businessName"));
    assertEquals(matched.get(0).getValue(), "Orders");

    Map<String, Object> flat =
        Map.of("structuredProperties.businessName", List.of("Customer Orders Daily", "Orders"));
    assertEquals(
        new MatchedFields("orders", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(flat, List.of("structuredProperties.businessName"))
            .get(0)
            .getValue(),
        "Customer Orders Daily");
  }

  @Test
  public void testReportsTheFirstMatchingValuePerFieldInFieldOrder() {
    Map<String, Object> source =
        Map.of(
            "description", "Daily orders by region",
            "name", "orders",
            "fieldPaths", List.of("region", "order_id", "order_total"),
            "platform", "urn:li:dataPlatform:hive");

    List<MatchedField> matched =
        new MatchedFields("order", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("name", "platform", "fieldPaths", "description"));

    assertEquals(names(matched), List.of("name", "fieldPaths", "description"));
    assertEquals(matched.get(1).getValue(), "order_id");
  }

  @Test
  public void testMatchesWordPrefixesIgnoringCaseAndAccents() {
    Map<String, Object> source = Map.of("name", "Café Revenue");

    assertEquals(
        names(
            new MatchedFields("CAFE rev", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name"))),
        List.of("name"));
    // Only the start of a word matches
    assertTrue(
        new MatchedFields("venue", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("name"))
            .isEmpty());
  }

  @Test
  public void testStopWordsAndUrnPartsNeverMatch() {
    Map<String, Object> source =
        Map.of("urn", "urn:li:corpuser:jdoe", "description", "the table of contents");

    assertTrue(
        new MatchedFields("li", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("urn"))
            .isEmpty());
    assertTrue(
        new MatchedFields("ur", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("urn"))
            .isEmpty());
    assertTrue(
        new MatchedFields("th", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("description"))
            .isEmpty());
    assertEquals(
        names(
            new MatchedFields("jdo", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("urn"))),
        List.of("urn"));
  }

  @Test
  public void testQueryWordFindsWordsWithTheSameStem() {
    assertEquals(
        names(
            new MatchedFields("tables", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "sales table"), List.of("name"))),
        List.of("name"));
    // Words that only share a prefix with the query word do not stem alike
    assertTrue(
        new MatchedFields("dbs", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "db"), List.of("name"))
            .isEmpty());
    assertTrue(
        new MatchedFields("card", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "car rental"), List.of("name"))
            .isEmpty());
  }

  /** A synonym from the analyzers' synonym files matches a field, as it matched the document. */
  @Test
  public void testSynonymsOfTheQueryMatch() {
    Map<String, Object> source = Map.of("name", "stg_orders");
    // stg and staging are one equivalence line in the synonym file; neither is a prefix or stem
    // of the other
    assertEquals(
        names(
            new MatchedFields("staging", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name"))),
        List.of("name"));
    assertEquals(
        names(
            new MatchedFields("staging events", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name"))),
        List.of("name"));
    assertTrue(
        new MatchedFields("development", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("name"))
            .isEmpty());
  }

  /**
   * Synonyms are looked up on the folded words of the query, before short words are dropped, as the
   * analyzers expand them. A synonym match is a word match on the stemmed subfield.
   */
  @Test
  public void testSynonymsOfShortAndQuotedWordsMatch() {
    // s3 and s_3 are one equivalence line; s3 is shorter than the minimum word length
    MatchedFields shortWord = new MatchedFields("s3", 3, Integer.MAX_VALUE, List.of(), Set.of());
    assertTrue(shortWord.hasQueryWords());
    assertEquals(names(shortWord.find(Map.of("name", "s_3"), List.of("name"))), List.of("name"));
    MatchedFields quoted = new MatchedFields("\"STG\"", 0, Integer.MAX_VALUE, List.of(), Set.of());
    List<MatchEvidence> evidence =
        quoted.explain(Map.of("name", "staging"), List.of("name"), Map.of());
    assertEquals(evidence.size(), 1);
    assertEquals(evidence.get(0).mode(), MatchEvidence.WORD);
    assertEquals(evidence.get(0).subfield(), "name" + V3SearchFields.STEMMED_SUFFIX);
  }

  /**
   * A multi-word synonym matches as a phrase: a value that holds its words in order reports the
   * field at the synonym level, after a typed word, while its words alone, apart, or out of order
   * do not.
   */
  @Test
  public void testMultiWordSynonymMatchesOnlyAsAPhrase() {
    // "dataplatform" and "data platform" are one equivalence line in the synonym file
    MatchedFields dataplatform =
        new MatchedFields("dataplatform", 3, Integer.MAX_VALUE, List.of(), Set.of());
    List<MatchEvidence> phrase =
        dataplatform.explain(Map.of("name", "Data Platform Handbook"), List.of("name"), Map.of());
    assertEquals(phrase.size(), 1);
    assertEquals(phrase.get(0).mode(), MatchEvidence.WORD);
    assertEquals(phrase.get(0).value(), "Data Platform Handbook");
    // A stop word between the words keeps its position in the index, so the words are not a
    // phrase. The parts of an identifier around its underscores share one position, so they are
    // not one either.
    for (String value :
        List.of(
            "customer_data",
            "data",
            "platform data",
            "data team platform",
            "data the platforms",
            "data_platform",
            "data_the_platform")) {
      assertTrue(dataplatform.find(Map.of("name", value), List.of("name")).isEmpty(), value);
    }
    // Each camelCase part takes the next position, and an identifier's part sits at the position
    // right after the word before it, so these hold the phrase
    for (String value : List.of("dataPlatformTeam", "the dataPlatform", "data customer_platform")) {
      assertEquals(
          names(dataplatform.find(Map.of("name", value), List.of("name"))), List.of("name"), value);
    }
    // A long value is cut around the phrase, which here starts inside a word: after a camelCase
    // change, or after an underscore, in a part that shares its position with the q's. The word
    // can hold the phrase's first word earlier, inside another part.
    for (String head : List.of("", "metadata")) {
      for (String tail : List.of("DataPlatform", "_data Platform")) {
        String longValue = head + "q".repeat(250) + tail;
        List<MatchEvidence> cut =
            dataplatform.explain(Map.of("name", longValue), List.of("name"), Map.of());
        assertEquals(cut.size(), 1, head + tail);
        assertTrue(cut.get(0).value().endsWith(tail), cut.get(0).value());
      }
    }
    // A typed word beats the phrase synonym across fields
    Map<String, Object> source = new HashMap<>();
    source.put("name", "Data Platform Handbook");
    source.put("description", "the dataplatform runbook");
    assertEquals(
        names(dataplatform.find(source, List.of("name", "description"))),
        List.of("description", "name"));
  }

  /**
   * A value word's positions as OpenSearch's _analyze API gives them for the V3 index analyzers,
   * with min_length 3: each camelCase part takes the next position, the parts around underscores
   * share their token's position, the whole token included, and a dropped word keeps an empty
   * position. Each stem starts where its text does in the word.
   */
  @Test
  public void testValuePositionsFollowTheIndexAnalyzers() {
    MatchedFields matcher =
        new MatchedFields("dataplatform", 3, Integer.MAX_VALUE, List.of(), Set.of());
    assertEquals(matcher.positions("the"), List.of(new MatchedFields.Position(Map.of())));
    assertEquals(
        matcher.positions("data_platform"),
        List.of(new MatchedFields.Position(Map.of("data_platform", 0, "data", 0, "platform", 5))));
    assertEquals(
        matcher.positions("foo_"),
        List.of(new MatchedFields.Position(Map.of("foo_", 0, "foo", 0))));
    assertEquals(
        matcher.positions("fooBar_bazQux"),
        List.of(
            new MatchedFields.Position(
                Map.of("foobar_bazqux", 0, "foobar", 0, "bazqux", 7, "foo", 0)),
            new MatchedFields.Position(Map.of("bar_baz", 3, "bar", 3, "baz", 7)),
            new MatchedFields.Position(Map.of("qux", 10))));
    assertEquals(
        matcher.positions("xxDataPlatform"),
        List.of(
            new MatchedFields.Position(Map.of("xxdataplatform", 0)),
            new MatchedFields.Position(Map.of("data", 2)),
            new MatchedFields.Position(Map.of("platform", 6))));
  }

  /**
   * The index analyzers drop a word longer than their v3_max_token_length whole, before they split
   * it, so no word inside it matches; one of exactly that length is kept. The search analyzers drop
   * such a query word too, so only a keyword clause, which compares the whole value, can match it.
   */
  @Test
  public void testAWordTheAnalyzersDropMatchesNothing() {
    int max = 20;
    MatchedFields dataplatform = new MatchedFields("dataplatform", 3, max, List.of(), Set.of());
    MatchedFields prefix = new MatchedFields("xxx", 3, max, List.of(), Set.of());
    String dropped = "x".repeat(max + 1 - "DataPlatform".length()) + "DataPlatform";
    assertTrue(dataplatform.find(Map.of("name", dropped), List.of("name")).isEmpty());
    assertTrue(prefix.find(Map.of("name", dropped), List.of("name")).isEmpty());
    String kept = dropped.substring(1);
    assertEquals(names(dataplatform.find(Map.of("name", kept), List.of("name"))), List.of("name"));
    assertEquals(names(prefix.find(Map.of("name", kept), List.of("name"))), List.of("name"));
    MatchedFields droppedQuery = new MatchedFields(dropped, 3, max, List.of(), Set.of("tags"));
    assertEquals(
        names(droppedQuery.find(Map.of("tags", dropped, "name", dropped), List.of("name", "tags"))),
        List.of("tags"));
  }

  /**
   * A phrase inside a longer query has the one-word synonyms of its equivalence line, as the
   * synonym graph matches it there. A word of a multi-word synonym still does not match alone.
   */
  @Test
  public void testSynonymsOfAPhraseInsideTheQueryMatch() {
    assertEquals(
        names(
            new MatchedFields("data platform team", 3, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "dataplatform"), List.of("name"))),
        List.of("name"));
    assertTrue(
        new MatchedFields("dataplatform team", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "data"), List.of("name"))
            .isEmpty());
  }

  /**
   * A one-word output of an explicit synonym rule is a synonym too, as the analyzers emit it, but
   * one word of a multi-word term on the rule is not a synonym of its inputs.
   */
  @Test
  public void testExplicitRuleOutputsMatchAsSynonyms() {
    // The synonym file has bigquery, big query => bigquery, big, query and cac, customer
    // acquisition cost => cac, customer, acquisition, cost
    assertEquals(
        names(
            new MatchedFields("big query", 3, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "bigquery"), List.of("name"))),
        List.of("name"));
    assertEquals(
        names(
            new MatchedFields(
                    "customer acquisition cost", 3, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "cac"), List.of("name"))),
        List.of("name"));
    for (String name : List.of("query_logs", "QueryHistory", "big_table")) {
      assertTrue(
          new MatchedFields("bigquery", 3, Integer.MAX_VALUE, List.of(), Set.of())
              .find(Map.of("name", name), List.of("name"))
              .isEmpty(),
          name);
    }
    assertTrue(
        new MatchedFields("cac", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "customer_ltv"), List.of("name"))
            .isEmpty());
  }

  /**
   * Across the paths that report one name, a typed match is reported ahead of a synonym-only one.
   * Typed matches on several paths of a name are all kept.
   */
  @Test
  public void testTypedWordsWinAcrossThePathsOfOneName() {
    Map<String, Object> source = new HashMap<>();
    source.put("name", "stg_orders");
    source.put("editedName", "Staging Orders");
    List<String> paths = List.of("name", "editedName");
    Map<String, String> names = Map.of("editedName", "name");
    List<MatchedField> perPath =
        new MatchedFields("staging", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, paths, names);
    assertEquals(perPath.size(), 1);
    assertEquals(perPath.get(0).getValue(), "Staging Orders");
    List<MatchedField> perName =
        new MatchedFields("staging", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .firstPerName(source, Map.of("name", paths), false)
            .matched();
    assertEquals(perName.size(), 1);
    assertEquals(perName.get(0).getName(), "name");
    assertEquals(perName.get(0).getValue(), "Staging Orders");
    source.put("name", "staging_orders");
    assertEquals(
        new MatchedFields("staging", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, paths, names)
            .size(),
        2);
  }

  /**
   * Values that hold a typed word are reported ahead of synonym-only ones, so the first of several
   * names is a typed match when there is one.
   */
  @Test
  public void testTypedMatchesAreReportedBeforeSynonymOnlyOnes() {
    // prod and production are one equivalence line; the key holds only the synonym
    Map<String, Object> source = new HashMap<>();
    source.put("name", "prod-oncall");
    source.put("displayName", "Production Support");
    assertEquals(
        names(
            new MatchedFields("production support", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name", "displayName"))),
        List.of("displayName", "name"));
  }

  /** A path listed under two names reports both. */
  @Test
  public void testAPathListedUnderTwoNamesReportsBoth() {
    Map<String, List<String>> pathsByName = new LinkedHashMap<>();
    pathsByName.put("name", List.of("name", "alias"));
    pathsByName.put("alias", List.of("alias"));
    List<MatchedField> matched =
        new MatchedFields("orders", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .firstPerName(Map.of("name", "unrelated", "alias", "orders_term"), pathsByName, false)
            .matched();
    assertEquals(names(matched), List.of("name", "alias"));
    assertEquals(matched.get(0).getValue(), "orders_term");
  }

  /** A value holding a typed word is reported ahead of one that holds only a synonym. */
  @Test
  public void testTypedWordsWinOverSynonyms() {
    List<MatchedField> tags =
        new MatchedFields("staging", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("tags", List.of("stg", "staging")), List.of("tags"));
    assertEquals(tags.size(), 1);
    assertEquals(tags.get(0).getValue(), "staging");
  }

  /**
   * Only the last query word matches as a prefix, as the phrase prefix does; the others match whole
   * words or their stems. Words shorter than the minimum length are dropped, as the analyzers drop
   * them.
   */
  @Test
  public void testOnlyTheLastQueryWordMatchesAsAPrefix() {
    Map<String, Object> source = Map.of("name", "datasets");

    assertTrue(
        new MatchedFields("data platform", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("name"))
            .isEmpty());
    assertEquals(
        names(
            new MatchedFields("platform data", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name"))),
        List.of("name"));
    assertTrue(
        new MatchedFields("da", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("name"))
            .isEmpty());
    // A minus is plain text, as in the query, so the word after it matches too
    assertEquals(
        names(
            new MatchedFields("orders -datasets", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name"))),
        List.of("name"));
  }

  /**
   * A snake_case identifier matches whole and by its parts, as the analyzers index it, even when
   * every part is too short to match on its own.
   */
  @Test
  public void testIdentifiersMatchWholeAndByTheirParts() {
    Map<String, Object> source = Map.of("fieldPaths", List.of("db_name", "db_id", "customer_id"));

    List<MatchedField> whole =
        new MatchedFields("db_id", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("fieldPaths"));
    assertEquals(whole.get(0).getValue(), "db_id");
    List<MatchedField> part =
        new MatchedFields("customers report", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("fieldPaths"));
    assertEquals(part.get(0).getValue(), "customer_id");
  }

  /**
   * A stored word also matches by the words inside it at a change from lower to upper case, as the
   * index analyzers split it. A capitalized word and an acronym stay whole there, and a query word
   * stays whole, as the search analyzers keep it.
   */
  @Test
  public void testStoredCamelCaseWordsMatchByTheirParts() {
    Map<String, Object> source = Map.of("name", "stgOrders");
    assertEquals(
        names(
            new MatchedFields("orders", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name"))),
        List.of("name"));
    // stg and staging are one equivalence line in the synonym file
    assertEquals(
        names(
            new MatchedFields("staging", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, List.of("name"))),
        List.of("name"));
    List<MatchEvidence> evidence =
        new MatchedFields("daily orders", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .explain(source, List.of("name"), Map.of());
    assertEquals(evidence.get(0).query(), "orders");
    assertTrue(
        new MatchedFields("ample", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "Sample"), List.of("name"))
            .isEmpty());
    assertTrue(
        new MatchedFields("parser", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "XMLParser"), List.of("name"))
            .isEmpty());
    assertTrue(
        new MatchedFields("stgOrders", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "orders"), List.of("name"))
            .isEmpty());
  }

  /**
   * A word found only inside a camelCase word ranks below one the value holds as a word, so a key
   * such as DataEngineering does not hide its display name. Across names, the whole word is
   * reported first.
   */
  @Test
  public void testWholeWordsWinOverCamelCaseParts() {
    Map<String, Object> group = new HashMap<>();
    group.put("name", "DataEngineering");
    group.put("displayName", "Data Engineering");
    List<MatchedField> perName =
        new MatchedFields("data engineering", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .firstPerName(group, Map.of("name", List.of("name", "displayName")), false)
            .matched();
    assertEquals(perName.size(), 1);
    assertEquals(perName.get(0).getValue(), "Data Engineering");

    Map<String, Object> source = new HashMap<>();
    source.put("name", "salesOrders");
    source.put("displayName", "Orders");
    List<String> paths = List.of("name", "displayName");
    MatchedFields orders = new MatchedFields("orders", 3, Integer.MAX_VALUE, List.of(), Set.of());
    List<MatchedField> perPath = orders.find(source, paths, Map.of("displayName", "name"));
    assertEquals(perPath.size(), 1);
    assertEquals(perPath.get(0).getValue(), "Orders");
    assertEquals(names(orders.find(source, paths)), List.of("displayName", "name"));
  }

  /**
   * A prefix of a word glued from camelCase parts counts with the parts, so a value that holds the
   * query as a word wins over the key. The whole glued word still counts as a word, and a prefix
   * that no part holds still matches.
   */
  @Test
  public void testAPrefixOfAGluedCamelCaseWordCountsWithItsParts() {
    Map<String, Object> group = new HashMap<>();
    group.put("name", "DataEngineering");
    group.put("displayName", "Data Engineering");
    Map<String, List<String>> paths = Map.of("name", List.of("name", "displayName"));
    assertEquals(
        new MatchedFields("data", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .firstPerName(group, paths, false)
            .matched()
            .get(0)
            .getValue(),
        "Data Engineering");
    assertEquals(
        new MatchedFields("dataengineering", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .firstPerName(group, paths, false)
            .matched()
            .get(0)
            .getValue(),
        "DataEngineering");
    assertEquals(
        names(
            new MatchedFields("dataeng", 3, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "DataEngineering"), List.of("name"))),
        List.of("name"));
  }

  /**
   * A prefix of an underscore part counts as a word, as the part itself does, unless that part is
   * glued from camelCase parts: for orders dail, stgOrders_daily ranks with Daily report, as it
   * does for orders daily, and for stg it ranks below a value that holds stg as a word.
   */
  @Test
  public void testAPrefixOfAnUnderscorePartCountsAsAWord() {
    Map<String, Object> source = new HashMap<>();
    source.put("name", "stgOrders_daily");
    source.put("description", "Daily report");
    List<String> fields = List.of("name", "description");
    for (String query : List.of("orders daily", "orders dail")) {
      assertEquals(
          names(
              new MatchedFields(query, 3, Integer.MAX_VALUE, List.of(), Set.of())
                  .find(source, fields)),
          fields,
          query);
    }
    source.put("description", "stg tables");
    assertEquals(
        names(
            new MatchedFields("stg", 3, Integer.MAX_VALUE, List.of(), Set.of())
                .find(source, fields)),
        List.of("description", "name"));
  }

  /**
   * When no query word is long enough for the analyzers, the hit matched on a keyword clause, so a
   * value that equals the query matches at the typed level, ahead of a synonym. A value that only
   * starts with the query matched no clause: the keyword clauses compare whole values.
   */
  @Test
  public void testAShortQueryMatchesTheValuesTheKeywordClausesMatch() {
    // s3 is shorter than the minimum word length; s3 and s_3 are one equivalence line
    Map<String, Object> source = new HashMap<>();
    source.put("name", "s_3");
    source.put("displayName", "S3");
    source.put("qualifiedName", "s3_exports.daily");
    source.put("description", "copied from s3");
    assertEquals(
        names(
            new MatchedFields(
                    "s3",
                    3,
                    Integer.MAX_VALUE,
                    List.of(),
                    Set.of("name", "displayName", "qualifiedName"))
                .find(source, List.of("name", "displayName", "qualifiedName", "description"))),
        List.of("displayName", "name"));
  }

  /**
   * The explanation of a short query says what matched: a value equal to the query, as the keyword
   * clause compares it, is exact on the keyword root, and a value that starts with the query but
   * matched through a synonym is a word match.
   */
  @Test
  public void testAShortQueryExplainsAKeywordMatchAsExact() {
    // s3 is shorter than the minimum word length; s3 and s_3 are one equivalence line
    List<MatchEvidence> exact =
        new MatchedFields("\"s3\"", 3, Integer.MAX_VALUE, List.of(), Set.of("displayName"))
            .explain(Map.of("displayName", "S3"), List.of("displayName"), Map.of());
    assertEquals(exact.size(), 1);
    assertEquals(exact.get(0).mode(), MatchEvidence.EXACT);
    assertEquals(exact.get(0).subfield(), "displayName");
    List<MatchEvidence> synonym =
        new MatchedFields("s3", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .explain(Map.of("name", "S3 s_3"), List.of("name"), Map.of());
    assertEquals(synonym.size(), 1);
    assertEquals(synonym.get(0).mode(), MatchEvidence.WORD);
    assertEquals(synonym.get(0).subfield(), "name" + V3SearchFields.STEMMED_SUFFIX);
  }

  /**
   * A short query with no synonym compares only whole values, so a value longer than the query is
   * no match and its words are not read, but a value that folds longer, such as ß for ss, still is.
   */
  @Test
  public void testAShortQueryComparesOnlyValuesThatCanFoldToIt() {
    MatchedFields ss = new MatchedFields("ss", 3, Integer.MAX_VALUE, List.of(), Set.of("name"));
    assertEquals(names(ss.find(Map.of("name", "ß"), List.of("name"))), List.of("name"));
    assertTrue(ss.find(Map.of("name", "ss ".repeat(70_000)), List.of("name")).isEmpty());
  }

  /**
   * Words fold as the analyzers fold them: ASCII folding keeps the vowel signs of an Indic word and
   * turns ß into ss.
   */
  @Test
  public void testWordsFoldAsTheAnalyzersFoldThem() {
    MatchedFields indic = new MatchedFields("नाम", 3, Integer.MAX_VALUE, List.of(), Set.of());
    assertTrue(indic.hasQueryWords());
    assertEquals(names(indic.find(Map.of("name", "ग्राहक नाम"), List.of("name"))), List.of("name"));
    assertEquals(
        names(
            new MatchedFields("strasse", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "Straße"), List.of("name"))),
        List.of("name"));
    assertEquals(
        names(
            new MatchedFields("Straße", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "strasse"), List.of("name"))),
        List.of("name"));
  }

  /**
   * The stem overrides apply before stemming, as in the analyzers: customer does not stem to
   * custom.
   */
  @Test
  public void testStemOverridesApplyBeforeStemming() {
    assertTrue(
        new MatchedFields("customer", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("name", "Custom fields"), List.of("name"))
            .isEmpty());
    assertEquals(
        names(
            new MatchedFields("customers", 0, Integer.MAX_VALUE, List.of(), Set.of())
                .find(Map.of("name", "customer"), List.of("name"))),
        List.of("name"));
  }

  /**
   * A query with no word, such as *, or a blank one has nothing a field could match. A query of
   * only stop words or short words still matched a keyword clause, which compares whole values.
   */
  @Test
  public void testQueryWithoutWordsHasNothingToMatch() {
    assertFalse(new MatchedFields("*", 3, Integer.MAX_VALUE, List.of(), Set.of()).hasQueryWords());
    assertFalse(new MatchedFields("  ", 3, Integer.MAX_VALUE, List.of(), Set.of()).hasQueryWords());
    assertFalse(
        new MatchedFields("\"\"", 3, Integer.MAX_VALUE, List.of(), Set.of()).hasQueryWords());
    assertTrue(
        new MatchedFields("the of", 0, Integer.MAX_VALUE, List.of(), Set.of()).hasQueryWords());
    assertTrue(new MatchedFields("id", 3, Integer.MAX_VALUE, List.of(), Set.of()).hasQueryWords());
    assertTrue(
        new MatchedFields("orders", 3, Integer.MAX_VALUE, List.of(), Set.of()).hasQueryWords());
  }

  /**
   * A short query with no synonym line, such as id, matched a keyword clause, so a value that
   * equals it is reported as an exact match, and a value that only holds it as a word is not.
   */
  @Test
  public void testAShortQueryWithoutSynonymsReportsAnEqualValue() {
    assertTrue(SearchTemplateSynonyms.matchExpansions("id").isEmpty());
    MatchedFields id = new MatchedFields("id", 3, Integer.MAX_VALUE, List.of(), Set.of("name"));
    Map<String, Object> source = new HashMap<>();
    source.put("name", "ID");
    source.put("description", "the id of the order");
    List<String> fields = List.of("name", "description");
    assertEquals(names(id.find(source, fields)), List.of("name"));
    List<MatchEvidence> evidence = id.explain(source, fields, Map.of());
    assertEquals(evidence.get(0).mode(), MatchEvidence.EXACT);
  }

  /**
   * A short or stop-word query matched only a keyword clause, so an equal value is exact evidence
   * only on a field such a clause searched. An analyzed description that equals the query did not
   * match through a keyword clause, and is not reported.
   */
  @Test
  public void testAShortQueryReportsAnEqualValueOnlyOnAKeywordSearchedField() {
    Map<String, Object> source = new HashMap<>();
    source.put("name", "id");
    source.put("description", "id");
    List<String> fields = List.of("description", "name");
    MatchedFields keywordOnName =
        new MatchedFields("id", 3, Integer.MAX_VALUE, List.of(), Set.of("name"));
    assertEquals(names(keywordOnName.find(source, fields)), List.of("name"));
    assertEquals(keywordOnName.explain(source, fields, Map.of()).size(), 1);
    assertTrue(
        new MatchedFields("id", 3, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("description", "id"), List.of("description"))
            .isEmpty());

    Map<String, Object> stopWord = new HashMap<>();
    stopWord.put("name", "The");
    stopWord.put("description", "the");
    MatchedFields the = new MatchedFields("the", 4, Integer.MAX_VALUE, List.of(), Set.of("name"));
    assertEquals(names(the.find(stopWord, fields)), List.of("name"));
    // A stored path is checked as well as its label
    assertEquals(
        names(
            new MatchedFields("id", 3, Integer.MAX_VALUE, List.of(), Set.of("_aspects.doc.title"))
                .find(
                    Map.of("_aspects", Map.of("doc", Map.of("title", "ID"))),
                    List.of("_aspects.doc.title"),
                    Map.of("_aspects.doc.title", "name"))),
        List.of("name"));
  }

  @Test
  public void testLongValuesAreCutAroundTheMatch() {
    String value = "x".repeat(300) + " revenue " + "y".repeat(300);

    String matched =
        new MatchedFields("revenue", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("description", value), List.of("description"))
            .get(0)
            .getValue();

    assertEquals(matched.length(), 200);
    assertTrue(matched.contains("revenue"), matched);
  }

  @Test
  public void testLongValuesAreCutAroundTheMatchingWord() {
    // An accented word matches its folded query word
    String accented = "x".repeat(300) + " café " + "y".repeat(300);
    assertTrue(
        new MatchedFields("cafe", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("description", accented), List.of("description"))
            .get(0)
            .getValue()
            .contains("café"));
    // The query word inside a longer word that does not match is not the anchor
    String embedded = "metadata " + "x".repeat(300) + " data " + "y".repeat(300);
    assertTrue(
        new MatchedFields("data", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(Map.of("description", embedded), List.of("description"))
            .get(0)
            .getValue()
            .contains(" data "));
  }

  @Test
  public void testNulledUrnLabelReportsTheStoredParsedName() {
    Map<String, Object> source = new HashMap<>();
    source.put("tags", null);
    source.put("_aspects", Map.of("globalTags", Map.of("tags__urn_name", List.of("Confidential"))));

    assertTrue(
        new MatchedFields("confidential", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(source, List.of("tags"))
            .isEmpty());
    List<MatchedField> matched =
        new MatchedFields("confidential", 0, Integer.MAX_VALUE, List.of(), Set.of())
            .find(
                source,
                List.of("_aspects.globalTags.tags__urn_name"),
                Map.of("_aspects.globalTags.tags__urn_name", "tags"));

    assertEquals(names(matched), List.of("tags"));
    assertEquals(matched.get(0).getValue(), "Confidential");
  }

  private static List<String> names(List<MatchedField> matchedFields) {
    return matchedFields.stream().map(MatchedField::getName).toList();
  }
}

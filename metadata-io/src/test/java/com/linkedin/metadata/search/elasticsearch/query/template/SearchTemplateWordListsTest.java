package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_FULLTEXT_URN;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.validation.SearchTemplateValidator;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.search.elasticsearch.query.v3.RenderedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.v3.SearchV3QueryBuilder;
import com.linkedin.search.template.RankingKeywordMatch;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.SearchTemplateNormalization;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateWordList;
import com.linkedin.search.template.SearchTemplateWordListMap;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

/** Named word lists: merge, write rules, and the synonyms, ranking, and bodies that read them. */
public class SearchTemplateWordListsTest extends SearchTemplateFixture {
  private static final String MATCH_ALL = "{ \"match_all\": {} }";
  private static final String PARENT = "urn:li:searchTemplate:listsParent";
  private static final String CHILD = "urn:li:searchTemplate:listsChild";

  @Test
  public void testListsMergePerNameDownTheChain() {
    SearchTemplateProperties parent = body("Parent", MATCH_ALL, null);
    parent.setLists(
        lists(
            Map.of(
                "kept", values("x", "y"),
                "replaced", values("old"),
                "patched", values("a", "b", "c"),
                "dropped", values("gone"))));
    store(PARENT, parent);
    SearchTemplateProperties child = parentOf("Child", PARENT);
    child.setLists(
        lists(
            Map.of(
                "replaced", values(" r ", "r", "s"),
                "patched", patch(List.of("d", "a"), List.of("b")),
                "dropped", new SearchTemplateWordList(),
                "added", patch(List.of("n"), List.of()))));
    store(CHILD, child);

    assertEquals(
        loader.load(opContext, CHILD).getLists(),
        Map.of(
            "kept", List.of("x", "y"),
            "replaced", List.of("r", "s"),
            "patched", List.of("a", "c", "d"),
            "added", List.of("n")));
    assertEquals(loader.load(opContext, PARENT).getLists().get("patched"), List.of("a", "b", "c"));
  }

  /**
   * A later release can add a field to a word list. This release fails the template rather than
   * reading the list without it.
   */
  @Test
  public void testAWordListFieldThisReleaseDoesNotKnowFailsTheLoad() {
    SearchTemplateWordList future = values("a");
    future.data().put("intersect", "other");
    SearchTemplateProperties properties = body("Future", MATCH_ALL, null);
    properties.setLists(lists(Map.of("words", future)));
    store(CHILD, properties);

    assertThrows(SearchTemplateException.class, () -> loader.load(opContext, CHILD));
  }

  @Test
  public void testEachListLimitIsCheckedAtWriteTime() {
    SearchTemplateChecks.check(withLists(Map.of("names", values("a", "b"))), 1024);

    Map<String, SearchTemplateWordList> tooMany = new HashMap<>();
    for (int i = 0; i <= SearchTemplateWordLists.MAX_LISTS; i++) {
      tooMany.put("list" + i, values("w"));
    }
    Map<String, SearchTemplateWordList> tooManyWords = new HashMap<>();
    for (int i = 0;
        i <= SearchTemplateWordLists.MAX_WORDS / SearchTemplateWordLists.MAX_LIST_WORDS;
        i++) {
      tooManyWords.put("list" + i, values(words(SearchTemplateWordLists.MAX_LIST_WORDS)));
    }
    List<Map<String, SearchTemplateWordList>> invalid =
        List.of(
            tooMany,
            tooManyWords,
            Map.of("long", values(words(SearchTemplateWordLists.MAX_LIST_WORDS + 1))),
            Map.of("long", values("w".repeat(SearchTemplateWordLists.MAX_WORD_LENGTH + 1))),
            Map.of("control", values("tab\there")),
            Map.of("blank", values("  ")),
            Map.of("1st", values("a")),
            Map.of("both", values("a").setAdd(new StringArray("b"))),
            Map.of("both", patch(List.of("a"), List.of("a"))));
    for (Map<String, SearchTemplateWordList> lists : invalid) {
      assertThrows(
          String.valueOf(lists.keySet()),
          SearchTemplateException.class,
          () -> SearchTemplateChecks.check(withLists(lists), 1024));
    }
  }

  /** The word total holds for the merged template, so a child cannot pass it by inheriting. */
  @Test
  public void testTheWordTotalCountsTheInheritedLists() {
    SearchTemplateValidator validator = templateValidator();
    Map<String, SearchTemplateWordList> half = new HashMap<>();
    for (int i = 0; i < 3; i++) {
      half.put("parent" + i, values(words(SearchTemplateWordLists.MAX_LIST_WORDS)));
    }
    store(PARENT, withLists(half));
    SearchTemplateProperties child = parentOf("Child", PARENT);
    Map<String, SearchTemplateWordList> rest = new HashMap<>();
    for (int i = 0; i < 2; i++) {
      rest.put("child" + i, values(words(SearchTemplateWordLists.MAX_LIST_WORDS)));
    }
    child.setLists(lists(rest));
    assertTrue(validate(validator, holeContext(), write("listsChild", child)).isEmpty());

    rest.put("child2", values("one"));
    child.setLists(lists(rest));
    assertFalse(validate(validator, holeContext(), write("listsChild", child)).isEmpty());
  }

  @Test
  public void testSynonymListsAddToTheFileSynonymsAndStayCapped() {
    SearchTemplateProperties properties = body("Synonyms", MATCH_ALL, null);
    properties.setLists(
        lists(Map.of("vocabulary", values("glimmerdusk, thornwhistle", "prod, liveside, onair"))));
    properties.setNormalization(
        new SearchTemplateNormalization().setSynonymLists(new StringArray("vocabulary")));
    store(CHILD, properties);
    SearchTemplateSynonyms.Groups groups = loader.load(opContext, CHILD).getSynonymGroups();

    SearchTemplateQueryShape shape = SearchTemplateQueryShape.of("glimmerdusk", 5, groups);
    assertEquals(shape.synonyms, List.of("thornwhistle"));
    assertEquals(shape.exactSynonyms, List.of("thornwhistle"));
    assertTrue(SearchTemplateQueryShape.of("glimmerdusk").synonyms.isEmpty());
    // Added after the file's synonyms of the same word
    List<String> prod = SearchTemplateQueryShape.of("prod", 5, groups).synonyms;
    assertEquals(prod.subList(0, prod.size() - 2), SearchTemplateSynonyms.expansions("prod"));
    assertEquals(prod.subList(prod.size() - 2, prod.size()), List.of("liveside", "onair"));

    Map<String, Object> context = new HashMap<>();
    SearchTemplateQueryShape.of("prod", 5, groups).putContext(context, 2, null);
    assertEquals(((List<?>) context.get(SearchTemplateContextVariables.SYNONYMS)).size(), 2);

    // Each lookup, the whole query and then each word, adds the file's synonyms and then the
    // template's, so on a longer query an earlier word's template synonym comes before a later
    // word's file synonyms, and the cap can cut those
    List<String> twoWords = SearchTemplateQueryShape.of("glimmerdusk prod", 5, groups).synonyms;
    assertEquals(twoWords.get(0), "thornwhistle");
    assertEquals(
        twoWords.subList(1, twoWords.size() - 2), SearchTemplateSynonyms.expansions("prod"));
  }

  @Test
  public void testASynonymLineIsDistinctTermsWithoutQueryOperators() {
    for (List<String> lines :
        List.of(
            List.of("Stg, stg"),
            List.of("foo, bar*"),
            List.of("foo, -prod"),
            List.of("foo, x|y"),
            List.of("foo, (bar)"),
            List.of("foo, \"bar\""),
            List.of("foo, bar~2"))) {
      SearchTemplateProperties properties = synonymTemplate(lines);
      assertThrows(
          lines.toString(), SearchTemplateException.class, () -> preview("synonyms", properties));
    }

    SearchTemplateSynonyms.Groups groups =
        preview("synonyms", synonymTemplate(List.of("shop, e-commerce, Web Store")))
            .getSynonymGroups();
    assertEquals(
        SearchTemplateQueryShape.of("shop", 5, groups).exactSynonyms,
        List.of("e-commerce", "web store"));
  }

  /** A term on two lines, in one list or two, is rejected, so list order cannot change it. */
  @Test
  public void testASynonymTermOnTwoLinesIsRejected() {
    assertThrows(
        SearchTemplateException.class,
        () ->
            preview(
                "synonyms",
                synonymTemplate(List.of("glimmerdusk, thornwhistle", "Glimmerdusk, quillmoth"))));

    SearchTemplateProperties twoLists = body("Synonyms", MATCH_ALL, null);
    twoLists.setLists(
        lists(
            Map.of(
                "first", values("glimmerdusk, thornwhistle"),
                "second", values("quillmoth, glimmerdusk"))));
    twoLists.setNormalization(
        new SearchTemplateNormalization().setSynonymLists(new StringArray("first", "second")));
    assertThrows(SearchTemplateException.class, () -> preview("twoLists", twoLists));
  }

  /** A patch on a list no ancestor has would make an empty list, so it is rejected. */
  @Test
  public void testAPatchThatWouldCreateAnEmptyListIsRejected() {
    SearchTemplateProperties parent = body("Parent", MATCH_ALL, null);
    parent.setLists(lists(Map.of("marks", values("a"))));
    store(PARENT, parent);

    for (SearchTemplateWordList patch :
        List.of(
            patch(List.of(), List.of("a")),
            new SearchTemplateWordList().setAdd(new StringArray()))) {
      SearchTemplateProperties child = parentOf("Child", PARENT);
      child.setLists(lists(Map.of("absent", patch)));
      assertThrows(
          String.valueOf(patch), SearchTemplateException.class, () -> preview("child", child));
    }

    // A patch on an inherited list may empty it, and add creates a list with words
    SearchTemplateProperties child = parentOf("Child", PARENT);
    child.setLists(
        lists(
            Map.of(
                "marks", patch(List.of(), List.of("a")), "added", patch(List.of("n"), List.of()))));
    assertEquals(
        preview("child", child).getLists(), Map.of("marks", List.of(), "added", List.of("n")));
  }

  @Test
  public void testASearchQueriesATemplateSynonymAndTheMatchedFieldScanReadsIt() {
    SearchTemplateProperties fulltext =
        body(
            "Fulltext",
            """
            { "bool": { "should": [
              { "match": { "name": "{{query}}" } }
              {{#synonyms}}, { "match": { "name": "{{synonym}}" } }{{/synonyms}}
            ] } }
            """,
            null);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, fulltext);
    assertFalse(rendered("glimmerdusk").query().toString().contains("thornwhistle"));

    fulltext.setLists(lists(Map.of("vocabulary", values("glimmerdusk, thornwhistle"))));
    fulltext.setNormalization(
        new SearchTemplateNormalization().setSynonymLists(new StringArray("vocabulary")));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, fulltext);
    expire();
    RenderedSearchTemplate rendered = rendered("glimmerdusk");
    assertTrue(rendered.query().toString().contains("thornwhistle"));
    assertEquals(rendered.synonyms(), List.of("thornwhistle"));
  }

  @Test
  public void testSynonymListsMergeLikeRoutesAndANamedListMustExist() {
    SearchTemplateProperties parent = body("Parent", MATCH_ALL, null);
    parent.setLists(lists(Map.of("vocabulary", values("glimmerdusk, thornwhistle"))));
    parent.setNormalization(
        new SearchTemplateNormalization().setSynonymLists(new StringArray("vocabulary")));
    store(PARENT, parent);
    store(CHILD, parentOf("Inherits", PARENT));
    assertFalse(loader.load(opContext, CHILD).getSynonymGroups().members().isEmpty());

    SearchTemplateProperties cleared = parentOf("Clears", PARENT);
    cleared.setNormalization(new SearchTemplateNormalization().setSynonymLists(new StringArray()));
    assertEquals(
        preview("cleared", cleared).getSynonymGroups(), SearchTemplateSynonyms.Groups.NONE);

    SearchTemplateProperties dropped = parentOf("Drops", PARENT);
    dropped.setLists(lists(Map.of("vocabulary", new SearchTemplateWordList())));
    assertThrows(SearchTemplateException.class, () -> preview("dropped", dropped));

    SearchTemplateProperties absent = body("Absent", MATCH_ALL, null);
    absent.setNormalization(
        new SearchTemplateNormalization().setSynonymLists(new StringArray("absent")));
    assertThrows(SearchTemplateException.class, () -> preview("absent", absent));
  }

  @Test
  public void testASynonymListWithAnExplicitRuleIsRejectedAtWriteTime() {
    SearchTemplateValidator validator = templateValidator();
    SearchTemplateProperties parent = body("Parent", MATCH_ALL, null);
    parent.setLists(lists(Map.of("vocabulary", values("stg => staging"))));
    store(PARENT, parent);
    // The parent's list is only words until a template reads it as synonyms
    assertTrue(validate(validator, holeContext(), write("listsParent", parent)).isEmpty());

    SearchTemplateProperties child = parentOf("Child", PARENT);
    child.setNormalization(
        new SearchTemplateNormalization().setSynonymLists(new StringArray("vocabulary")));
    assertFalse(validate(validator, holeContext(), write("listsChild", child)).isEmpty());

    parent.setLists(lists(Map.of("vocabulary", values("stg, staging"))));
    store(PARENT, parent);
    assertTrue(validate(validator, holeContext(), write("listsChild", child)).isEmpty());
  }

  @Test
  public void testARankingListReferenceResolvesAtLoad() {
    SearchTemplateProperties parent = ranked(keyword(listed("nonProd", null)));
    parent.setLists(lists(Map.of("nonProd", values("sandbox", "scratch"))));
    store(PARENT, parent);
    SearchTemplateProperties child = parentOf("Adds", PARENT);
    child.setCapabilities(new StringArray("rankingSignals"));
    child.setRanking(
        new SearchTemplateRanking()
            .setAdd(
                new RankingSignalArray(
                    List.of(keyword(listed(null, "nonProd")).setName("stage").setField("stage")))));
    store(CHILD, child);

    RankingKeywordMatch resolved =
        signalNamed(loader.load(opContext, PARENT).getRanking(), "tier").getKeywordMatch();
    assertEquals(resolved.getValues(), List.of("sandbox", "scratch"));
    assertFalse(resolved.hasValuesList());
    // A signal a child adds resolves against the merged lists too
    RankingKeywordMatch excluded =
        signalNamed(loader.load(opContext, CHILD).getRanking(), "stage").getKeywordMatch();
    assertEquals(excluded.getExcludedValues(), List.of("sandbox", "scratch"));
    assertFalse(excluded.hasExcludedValuesList());

    SearchTemplateProperties replaced = parentOf("Replaces", PARENT);
    replaced.setLists(lists(Map.of("nonProd", values("tmp"))));
    assertEquals(
        preview("replaced", replaced)
            .getRanking()
            .getSignals()
            .get(0)
            .getKeywordMatch()
            .getValues(),
        List.of("tmp"));

    SearchTemplateProperties dropped = parentOf("Drops", PARENT);
    dropped.setLists(lists(Map.of("nonProd", new SearchTemplateWordList())));
    assertThrows(SearchTemplateException.class, () -> preview("dropped", dropped));

    // The two sides are compared once the list resolves
    RankingKeywordMatch overlapping = listed(null, "nonProd").setValues(new StringArray("sandbox"));
    SearchTemplateProperties both = ranked(keyword(overlapping));
    both.setLists(lists(Map.of("nonProd", values("sandbox"))));
    SearchTemplateChecks.check(both, 1024);
    assertThrows(SearchTemplateException.class, () -> preview("both", both));
  }

  /**
   * A ranking read through {@code ranking.template} is resolved against the lists of the template
   * it names, which keeps it self-contained: the referring template's list of the same name does
   * not change it.
   */
  @Test
  public void testAReferencedRankingResolvesAgainstItsOwnLists() {
    SearchTemplateProperties target = ranked(keyword(listed("tiers", null)));
    target.setLists(lists(Map.of("tiers", values("gold"))));
    store(PARENT, target);
    SearchTemplateProperties referrer = body("Referrer", MATCH_ALL, null);
    referrer.setCapabilities(new StringArray("rankingSignals"));
    referrer.setRanking(new SearchTemplateRanking().setTemplate(PARENT));
    referrer.setLists(lists(Map.of("tiers", values("silver"))));
    store(CHILD, referrer);

    assertEquals(
        signalNamed(loader.load(opContext, CHILD).getRanking(), "tier")
            .getKeywordMatch()
            .getValues(),
        List.of("gold"));
  }

  /**
   * A list reference in the engine stage resolves at load as one in the window stage does, on a
   * {@code NON_PRODUCTION_NAME} signal as on a keyword signal.
   */
  @Test
  public void testAListReferenceResolvesInTheEngineStage() {
    RankingSignal nonProd = nonProduction("nonProd", "nonProd");
    SearchTemplateProperties parent = body("Ranked", MATCH_ALL, null);
    parent.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    parent.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(new RankingSignalArray(List.of(nonProd)))));
    parent.setLists(lists(Map.of("nonProd", values("sandbox", "scratch"))));
    store(PARENT, parent);

    RankingKeywordMatch resolved =
        loader
            .load(opContext, PARENT)
            .getRanking()
            .getRescore()
            .getSignals()
            .get(0)
            .getKeywordMatch();
    assertEquals(resolved.getValues(), List.of("sandbox", "scratch"));
    assertFalse(resolved.hasValuesList());

    SearchTemplateProperties replaced = parentOf("Replaces", PARENT);
    replaced.setLists(lists(Map.of("nonProd", values("tmp"))));
    assertEquals(
        preview("replaced", replaced)
            .getRanking()
            .getRescore()
            .getSignals()
            .get(0)
            .getKeywordMatch()
            .getValues(),
        List.of("tmp"));
  }

  /**
   * An engine stage read through {@code ranking.template} resolves against the target's lists, as a
   * window stage does. A signal added beside the reference belongs to the referring template and
   * resolves against its lists.
   */
  @Test
  public void testAReferencedEngineStageResolvesAgainstItsOwnLists() {
    SearchTemplateProperties target = body("Target", MATCH_ALL, null);
    target.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    target.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(
                        new RankingSignalArray(List.of(nonProduction("inTarget", "marks"))))));
    target.setLists(lists(Map.of("marks", values("gold"))));
    store(PARENT, target);
    SearchTemplateProperties referrer = body("Referrer", MATCH_ALL, null);
    referrer.setCapabilities(
        new StringArray(List.of("rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE)));
    referrer.setRanking(
        new SearchTemplateRanking()
            .setTemplate(PARENT)
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setAdd(new RankingSignalArray(List.of(nonProduction("added", "marks"))))));
    referrer.setLists(lists(Map.of("marks", values("silver"))));
    store(CHILD, referrer);

    List<RankingSignal> engine =
        loader.load(opContext, CHILD).getRanking().getRescore().getSignals();
    assertEquals(engine.size(), 2);
    assertEquals(engine.get(0).getName(), "inTarget");
    assertEquals(engine.get(0).getKeywordMatch().getValues(), List.of("gold"));
    assertEquals(engine.get(1).getName(), "added");
    assertEquals(engine.get(1).getKeywordMatch().getValues(), List.of("silver"));
  }

  /** An empty list is a list, but a signal side read from it has no word, so the load fails. */
  @Test
  public void testAListThatResolvesEmptyFailsTheSignal() {
    SearchTemplateProperties properties = ranked(keyword(listed("tiers", null)));
    properties.setLists(lists(Map.of("tiers", values())));
    SearchTemplateChecks.check(properties, 1024);
    store(CHILD, properties);

    assertThrows(SearchTemplateException.class, () -> loader.load(opContext, CHILD));
  }

  /** The walk reaches a grandchild, and the rejection names the template it would break. */
  @Test
  public void testAParentWriteThatDropsAListAGrandchildReadsIsRejected() {
    SearchTemplateValidator validator = templateValidator();
    SearchTemplateProperties parent = body("Parent", MATCH_ALL, null);
    parent.setLists(lists(Map.of("marks", values("a"))));
    store(PARENT, parent);
    store(CHILD, parentOf("Child", PARENT));
    String grandchild = "urn:li:searchTemplate:listsGrandchild";
    SearchTemplateProperties reader =
        body("Grandchild", "{ \"terms\": { \"name\": {{&listsJson.marks}} } }", null);
    reader.setParent(UrnUtils.getUrn(CHILD));
    assertTrue(validate(validator, holeContext(), write("listsGrandchild", reader)).isEmpty());
    store(grandchild, reader);

    List<AspectValidationException> errors =
        validate(validator, holeContext(), write("listsParent", body("Parent", MATCH_ALL, null)));
    assertFalse(errors.isEmpty());
    assertTrue(errors.get(0).getMessage().contains(grandchild), errors.toString());
  }

  /**
   * A body that loops a list writes a clause per word, so a parent that grows the list past the
   * child's clause cap is rejected. The child was valid before.
   */
  @Test
  public void testAParentWriteThatGrowsAListPastAChildsClauseCapIsRejected() {
    templates.setMaxLeafClauses(16);
    SearchTemplateValidator validator = templateValidator();
    SearchTemplateProperties parent = body("Parent", MATCH_ALL, null);
    parent.setLists(lists(Map.of("marks", values("a", "b"))));
    store(PARENT, parent);
    SearchTemplateProperties child =
        body(
            "Child",
            """
            { "bool": { "should": [
              {{#lists.marks}}{ "term": { "name": "{{.}}" } }, {{/lists.marks}}
              { "match_all": {} }
            ] } }
            """,
            null);
    child.setParent(UrnUtils.getUrn(PARENT));
    assertTrue(validate(validator, holeContext(), write("listsChild", child)).isEmpty());
    store(CHILD, child);

    SearchTemplateProperties grown = body("Parent", MATCH_ALL, null);
    grown.setLists(lists(Map.of("marks", values(words(40)))));
    assertFalse(validate(validator, holeContext(), write("listsParent", grown)).isEmpty());
    SearchTemplateProperties kept = body("Parent", MATCH_ALL, null);
    kept.setLists(lists(Map.of("marks", values("a", "b", "c"))));
    assertTrue(validate(validator, holeContext(), write("listsParent", kept)).isEmpty());
  }

  @Test
  public void testAParentWriteThatDropsAListAChildReadsIsRejected() {
    SearchTemplateValidator validator = templateValidator();
    SearchTemplateProperties parent = body("Parent", MATCH_ALL, null);
    parent.setLists(lists(Map.of("nonProd", values("sandbox"))));
    store(PARENT, parent);
    SearchTemplateProperties child = ranked(keyword(listed("nonProd", null)));
    child.setParent(UrnUtils.getUrn(PARENT));
    child.removeQuery();
    assertTrue(validate(validator, holeContext(), write("listsChild", child)).isEmpty());
    store(CHILD, child);

    SearchTemplateProperties dropping = body("Parent", MATCH_ALL, null);
    assertFalse(validate(validator, holeContext(), write("listsParent", dropping)).isEmpty());
    SearchTemplateProperties keeping = body("Parent", MATCH_ALL, null);
    keeping.setLists(lists(Map.of("nonProd", values("sandbox", "scratch"))));
    assertTrue(validate(validator, holeContext(), write("listsParent", keeping)).isEmpty());
  }

  @Test
  public void testABodyWritesListWordsEscapedOrAsAnEncodedArray() throws Exception {
    List<String> words = List.of("say \"hi\"", "back\\slash", "plain");
    SearchTemplateProperties fulltext =
        body(
            "Fulltext",
            """
            { "bool": {
              "should": [
                {{#lists.marks}}{ "term": { "name": "{{.}}" } }, {{/lists.marks}}
                { "match_all": {} }
              ],
              "filter": [ { "terms": { "name": {{&listsJson.marks}} } } ]
            } }
            """,
            null);
    fulltext.setLists(lists(Map.of("marks", values(words.toArray(String[]::new)))));
    SearchTemplateChecks.check(fulltext, 1024);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, fulltext);
    SearchTemplateChecks.checkMerged(loader.load(opContext, SEARCH_TEMPLATE_FULLTEXT_URN), 1024);

    JsonNode bool =
        SearchTemplateFixtures.JSON.readTree(renderStored("orders", false)).path("bool");
    List<String> terms = new ArrayList<>();
    bool.path("should")
        .forEach(
            clause -> {
              if (clause.has("term")) {
                terms.add(clause.at("/term/name/value").asText());
              }
            });
    assertEquals(terms, words);
    List<String> encoded = new ArrayList<>();
    bool.at("/filter/0/terms/name").forEach(word -> encoded.add(word.asText()));
    assertEquals(encoded, words);
  }

  @Test
  public void testABodyCannotWriteAListWordRaw() {
    for (String body :
        List.of(
            "{ \"terms\": { \"name\": [ {{#lists.marks}}\"{{&.}}\", {{/lists.marks}}\"x\" ] } }",
            "{ \"terms\": { \"name\": {{&lists.marks}} } }",
            "{ \"terms\": { \"name\": [ \"{{lists}}\" ] } }")) {
      SearchTemplateProperties properties = body("Raw", body, null);
      properties.setLists(lists(Map.of("marks", values("a"))));
      assertThrows(
          body, SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 1024));
    }
  }

  /**
   * Inside a list section the scope is a word, so any raw tag there could write it unescaped. The
   * scan reads the tags as Mustache does: a comment that holds a close tag, a nested section of the
   * same name, and an inverted section around the tag do not hide it.
   */
  @Test
  public void testARawTagInsideAListSectionIsRejectedHoweverItIsWrapped() {
    for (String body :
        List.of(
            "[ {{#lists.marks}}\"{{&trim}}\", {{/lists.marks}}\"x\" ]",
            "[ {{#lists.marks}}{{#lists.marks}}{{/lists.marks}}\"{{&trim}}\", {{/lists.marks}}\"x\" ]",
            "[ {{#lists.marks}}{{!{{/lists.marks}}\"{{&trim}}\", {{/lists.marks}}\"x\" ]",
            "[ {{#lists.marks}}{{^multiWord}}\"{{& trim }}\", {{/multiWord}}{{/lists.marks}}\"x\" ]")) {
      assertThrows(
          body,
          SearchTemplateException.class,
          () -> SearchTemplateWordLists.rejectRawWords("query", body));
    }

    // The encoded list stays raw inside a section, and a raw tag after the section closes is not a
    // word
    SearchTemplateWordLists.rejectRawWords(
        "query", "[ {{#lists.marks}}{{&listsJson.marks}}, {{/lists.marks}}\"x\" ]");
    SearchTemplateWordLists.rejectRawWords(
        "query", "[ {{#lists.marks}}\"{{.}}\", {{/lists.marks}}{{&fragment}} ]");
    SearchTemplateWordLists.rejectRawWords("query", "[ {{!{{#lists.marks}}}}\"{{&fragment}}\" ]");
  }

  /** The write check reaches the scan: a body only the scan rejects fails the write. */
  @Test
  public void testTheWriteCheckRejectsARawTagOnlyTheScanFinds() {
    String body =
        "{{#trim}}{{/trim}}{ \"terms\": { \"name\": [ {{#lists.marks}}{{!{{/lists.marks}}\"{{&trim}}\","
            + " {{/lists.marks}}\"x\" ] } }";
    SearchTemplateProperties properties = body("Raw", body, null);
    properties.setLists(lists(Map.of("marks", values("a"))));

    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(properties, 1024));
  }

  /**
   * A tag reads a value as a map key, a list or a scalar, never as a Java member: {@code {{&trim}}}
   * on a string in scope writes nothing rather than the string unescaped.
   */
  @Test
  public void testATagCannotCallAJavaMethodOnAValue() {
    assertEquals(
        SearchTemplateMustache.render("[{{#q}}{{&trim}}{{/q}}]", Map.of("q", " a\"b ")), "[]");
    assertEquals(
        SearchTemplateMustache.render(
            "{{#lists.marks}}{{&toUpperCase}}{{/lists.marks}}",
            Map.of("lists", Map.of("marks", List.of("a\"b")))),
        "");
    assertEquals(
        SearchTemplateMustache.render(
            "{{flags.on}} {{#items}}{{.}};{{/items}} {{&raw}}",
            Map.of("flags", Map.of("on", "yes"), "items", List.of("x", "y"), "raw", "{}")),
        "yes x;y; {}");
  }

  @Test
  public void testABodyThatReadsAListTheTemplateLacksIsRejected() {
    SearchTemplateProperties properties =
        body("Missing", "{ \"terms\": { \"name\": {{&listsJson.marks}} } }", null);
    // One aspect may read a parent's list
    SearchTemplateChecks.check(properties, 1024);
    assertFalse(
        validate(templateValidator(), holeContext(), write("listsMissing", properties)).isEmpty());

    properties.setLists(lists(Map.of("marks", values("a"))));
    assertTrue(
        validate(templateValidator(), holeContext(), write("listsMissing", properties)).isEmpty());
  }

  private RenderedSearchTemplate rendered(String query) {
    OperationContext bound =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    return new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
        .render(
            bound, List.of(registry.getEntitySpec(DATASET_ENTITY_NAME)), query, true, null, false);
  }

  private MergedSearchTemplate preview(String id, SearchTemplateProperties properties) {
    return loader.preview(opContext, retriever, "urn:li:searchTemplate:" + id, properties);
  }

  private static ChangeMCP write(String id, SearchTemplateProperties properties) {
    return item(
        UrnUtils.getUrn("urn:li:searchTemplate:" + id), USER, ChangeType.UPSERT, properties);
  }

  private static SearchTemplateProperties withLists(Map<String, SearchTemplateWordList> lists) {
    SearchTemplateProperties properties = body("Lists", MATCH_ALL, null);
    properties.setLists(lists(lists));
    return properties;
  }

  private static SearchTemplateWordListMap lists(Map<String, SearchTemplateWordList> lists) {
    return new SearchTemplateWordListMap(new LinkedHashMap<>(lists));
  }

  private static SearchTemplateWordList values(String... words) {
    return new SearchTemplateWordList().setValues(new StringArray(List.of(words)));
  }

  private static SearchTemplateWordList patch(List<String> add, List<String> remove) {
    SearchTemplateWordList list = new SearchTemplateWordList();
    if (!add.isEmpty()) {
      list.setAdd(new StringArray(add));
    }
    if (!remove.isEmpty()) {
      list.setRemove(new StringArray(remove));
    }
    return list;
  }

  private static String[] words(int count) {
    List<String> words = new ArrayList<>(Collections.nCopies(count, ""));
    for (int i = 0; i < count; i++) {
      words.set(i, "w" + i);
    }
    return words.toArray(String[]::new);
  }

  private static RankingKeywordMatch listed(String valuesList, String excludedValuesList) {
    RankingKeywordMatch match = new RankingKeywordMatch();
    if (valuesList != null) {
      match.setValuesList(valuesList);
    }
    if (excludedValuesList != null) {
      match.setExcludedValuesList(excludedValuesList);
    }
    return match;
  }

  private static SearchTemplateProperties synonymTemplate(List<String> lines) {
    SearchTemplateProperties properties = body("Synonyms", MATCH_ALL, null);
    properties.setLists(lists(Map.of("vocabulary", values(lines.toArray(String[]::new)))));
    properties.setNormalization(
        new SearchTemplateNormalization().setSynonymLists(new StringArray("vocabulary")));
    return properties;
  }

  private static RankingSignal signalNamed(SearchTemplateRanking ranking, String name) {
    List<RankingSignal> signals = new ArrayList<>();
    if (ranking.hasSignals()) {
      signals.addAll(ranking.getSignals());
    }
    if (ranking.hasAdd()) {
      signals.addAll(ranking.getAdd());
    }
    return signals.stream()
        .filter(signal -> name.equals(signal.getName()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no signal " + name + " in " + ranking));
  }

  /** A {@code NON_PRODUCTION_NAME} signal whose marking words are the list {@code list}. */
  private static RankingSignal nonProduction(String name, String list) {
    return new RankingSignal()
        .setName(name)
        .setKind(RankingSignalKind.NON_PRODUCTION_NAME)
        .setBoost(1.0)
        .setKeywordMatch(listed(list, null))
        .setNormalization(
            new RankingNormalization()
                .setType(RankingNormalizationType.BOOLEAN)
                .setTrueValue(0.5)
                .setFalseValue(1.0));
  }

  private static RankingSignal keyword(RankingKeywordMatch match) {
    return new RankingSignal()
        .setName("tier")
        .setKind(RankingSignalKind.FIELD_KEYWORD)
        .setField("tier")
        .setBoost(1.0)
        .setKeywordMatch(match)
        .setNormalization(
            new RankingNormalization()
                .setType(RankingNormalizationType.BOOLEAN)
                .setTrueValue(0.5)
                .setFalseValue(1.0));
  }

  private static SearchTemplateProperties ranked(RankingSignal signal) {
    SearchTemplateProperties properties = body("Ranked", MATCH_ALL, null);
    properties.setCapabilities(new StringArray("rankingSignals"));
    properties.setRanking(
        new SearchTemplateRanking().setSignals(new RankingSignalArray(List.of(signal))));
    return properties;
  }
}

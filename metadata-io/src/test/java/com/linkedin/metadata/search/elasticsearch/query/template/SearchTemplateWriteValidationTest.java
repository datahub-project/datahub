package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_FULLTEXT_URN;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_LIST_URN;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.DataHubSearchConfig;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.TestEntitySpecBuilder;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.validation.SearchTemplateValidator;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.SignalRescoreCompiler;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.SearchFieldBoost;
import com.linkedin.search.template.SearchFieldBoostArray;
import com.linkedin.search.template.SearchFieldOverrides;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateLadder;
import com.linkedin.search.template.SearchTemplateProfiles;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateRetrieval;
import com.linkedin.search.template.StructuredPropertyClause;
import com.linkedin.search.template.StructuredPropertyQuery;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class SearchTemplateWriteValidationTest extends SearchTemplateFixture {
  /**
   * System update writes the shipped templates as one batch as the system actor, then a revert seed
   * the same way over them. The write validator accepts each, so the blocking bootstrap step that
   * writes them does not fail.
   */
  @Test
  public void testValidatorAcceptsTheShippedAndRevertSeeds() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    Map<String, SearchTemplateProperties> shipped = SearchTemplateFixtures.readShipped();
    List<AspectValidationException> shippedErrors =
        validateBatch(validator, retrieverContext, shipped);
    assertTrue(shippedErrors.isEmpty(), String.valueOf(shippedErrors));

    shipped.forEach(this::store);
    for (String revert :
        List.of(
            "/bootstrap_mcps/search-templates-revert.yaml",
            "/bootstrap_mcps/search-templates-semantic-revert.yaml")) {
      List<AspectValidationException> revertErrors =
          validateBatch(validator, retrieverContext, SearchTemplateFixtures.readSeed(revert));
      assertTrue(revertErrors.isEmpty(), revert + " " + revertErrors);
    }
  }

  /**
   * Custom children written over the shipped fulltext. One that adds a sort stays writable, because
   * a sorted search keeps keyword order. One that sets only a blend, or sets profiles, relies on
   * the inherited keywordRerank, so the validator rejects the revert seed until each sets its own
   * combine.
   */
  @Test
  public void testCustomChildrenOverTheShippedFulltext() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    SearchTemplateFixtures.readShipped().forEach(this::store);

    SearchTemplateProperties sorted = parentOf("Sorted", SEARCH_TEMPLATE_FULLTEXT_URN);
    sorted.setSort("[{ \"urn\": { \"order\": \"asc\" } }]");
    assertTrue(validate(validator, retrieverContext, write("sorted", sorted)).isEmpty());

    SearchTemplateProperties blend = parentOf("Blend", SEARCH_TEMPLATE_FULLTEXT_URN);
    blend.setKnn("{ \"vectorWeight\": 0.5, \"others\": \"keepKeywordPlaces\" }");
    SearchTemplateProperties profiled = parentOf("Profiled", SEARCH_TEMPLATE_FULLTEXT_URN);
    profiled.setProfiles(
        new SearchTemplateProfiles().setReplace(new StringArray(List.of("custom"))));
    for (Map.Entry<String, SearchTemplateProperties> child :
        Map.of("blend", blend, "profiled", profiled).entrySet()) {
      assertTrue(
          validate(validator, retrieverContext, write(child.getKey(), child.getValue())).isEmpty(),
          child.getKey());
      store("urn:li:searchTemplate:" + child.getKey(), child.getValue());
    }
    Map<String, SearchTemplateProperties> revert =
        SearchTemplateFixtures.readSeed("/bootstrap_mcps/search-templates-revert.yaml");
    assertFalse(validateBatch(validator, retrieverContext, revert).isEmpty());

    // The documented preflight: each child sets its own combine, and the revert is accepted
    for (Map.Entry<String, SearchTemplateProperties> child :
        Map.of("blend", blend, "profiled", profiled).entrySet()) {
      child.getValue().setApiVersion(2);
      child.getValue().setRetrieval(new SearchTemplateRetrieval().setCombine("keywordRerank"));
      store("urn:li:searchTemplate:" + child.getKey(), child.getValue());
    }
    List<AspectValidationException> fixed = validateBatch(validator, retrieverContext, revert);
    assertTrue(fixed.isEmpty(), String.valueOf(fixed));
  }

  /**
   * A child whose own retrieval replaces the combine does not take the shipped blend: the v17
   * fulltext write is accepted over it, and it stays a plain keyword rung. The sort exemption
   * covers only an inherited keywordRerank, so a sorted child of a vector parent with a knn, or of
   * a parent with a legacy field knn, is rejected.
   */
  @Test
  public void testShippedBlendOverOwnRetrievalAndOtherKnnParents() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    SearchTemplateFixtures.readShipped().forEach(this::store);
    SearchTemplateFixtures.readSeed("/bootstrap_mcps/search-templates-revert.yaml")
        .forEach(this::store);
    SearchTemplateProperties keyword = parentOf("Keyword", SEARCH_TEMPLATE_FULLTEXT_URN);
    keyword.setRetrieval(new SearchTemplateRetrieval().setMode("keyword"));
    store("urn:li:searchTemplate:keywordChild", keyword);
    SearchTemplateProperties reset = parentOf("Reset", SEARCH_TEMPLATE_FULLTEXT_URN);
    reset.setRetrieval(new SearchTemplateRetrieval());
    store("urn:li:searchTemplate:resetChild", reset);

    List<AspectValidationException> upgrade =
        validateBatch(validator, retrieverContext, SearchTemplateFixtures.readShipped());
    assertTrue(upgrade.isEmpty(), String.valueOf(upgrade));
    SearchTemplateFixtures.readShipped().forEach(this::store);
    MergedSearchTemplate child = loader.load(opContext, "urn:li:searchTemplate:keywordChild");
    assertNull(child.getKnn());
    assertNull(SearchTemplateCapabilities.effectiveCombine(child));
    assertNull(loader.load(opContext, "urn:li:searchTemplate:resetChild").getKnn());

    SearchTemplateProperties vector = body("Vector", "{ \"match_all\": {} }", null);
    vector.setApiVersion(2);
    vector.setRetrieval(new SearchTemplateRetrieval().setCombine("vector"));
    vector.setKnn("{ \"vectorWeight\": 0.5 }");
    store("urn:li:searchTemplate:vectorParent", vector);
    SearchTemplateProperties sorted = parentOf("Sorted", "urn:li:searchTemplate:vectorParent");
    sorted.setSort("[{ \"urn\": { \"order\": \"asc\" } }]");
    assertFalse(validate(validator, retrieverContext, write("sortedVector", sorted)).isEmpty());

    SearchTemplateProperties legacy = body("Legacy", "{ \"match_all\": {} }", null);
    legacy.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    store("urn:li:searchTemplate:legacyParent", legacy);
    SearchTemplateProperties sortedLegacy =
        parentOf("SortedLegacy", "urn:li:searchTemplate:legacyParent");
    sortedLegacy.setSort("[{ \"urn\": { \"order\": \"asc\" } }]");
    assertFalse(
        validate(validator, retrieverContext, write("sortedLegacy", sortedLegacy)).isEmpty());
  }

  /**
   * A child inherits its parent's retrieval, so a parent stored with a retrieval value no build
   * defines fails the child's write, while the stored parent still loads.
   */
  @Test
  public void testAnInheritedUnknownRetrievalValueFailsTheChildsWrite() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    store("urn:li:searchTemplate:plainParent", body("Plain", "{ \"match_all\": {} }", null));
    assertTrue(
        validate(
                validator,
                retrieverContext,
                write("plainChild", parentOf("PlainChild", "urn:li:searchTemplate:plainParent")))
            .isEmpty());

    SearchTemplateProperties paged = body("Paged", "{ \"match_all\": {} }", null);
    paged.setRetrieval(new SearchTemplateRetrieval().setPage("cursor"));
    store("urn:li:searchTemplate:pagedParent", paged);
    assertEquals(
        loader.load(opContext, "urn:li:searchTemplate:pagedParent").getRetrieval().getPage(),
        "cursor");
    assertFalse(
        validate(
                validator,
                retrieverContext,
                write("pagedChild", parentOf("PagedChild", "urn:li:searchTemplate:pagedParent")))
            .isEmpty());
  }

  private static final String RAW_RESCORE =
      "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} } } }";

  @Test
  public void testARawRescoreSitsBesideWindowStageSignalsButNotBesideAnEngineStage() {
    SearchTemplateProperties windowStage = ranked("Window stage", "rankingSignals");
    windowStage.setRescore(RAW_RESCORE);
    windowStage.setRanking(new SearchTemplateRanking().setSignals(signals(flag("hasOwners"))));
    SearchTemplateChecks.check(windowStage, 1024);

    SearchTemplateProperties engineStage = ranked("Engine stage", "rankingRescore");
    engineStage.setRescore(RAW_RESCORE);
    engineStage.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    assertThrows(
        SearchTemplateException.class, () -> SearchTemplateChecks.check(engineStage, 1024));
  }

  @Test
  public void testAnEngineStageNeedsTheCapabilityAndKeywordRetrieval() {
    List<SearchTemplateRankingRescore> scoring =
        List.of(
            new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners"))),
            new SearchTemplateRankingRescore().setAdd(signals(flag("hasOwners"))),
            new SearchTemplateRankingRescore()
                .setFormula("hasOwners")
                .setAdd(signals(flag("hasOwners"))));
    for (SearchTemplateRankingRescore rescore : scoring) {
      SearchTemplateProperties without = ranked("Without", "keyword");
      without.setRanking(new SearchTemplateRanking().setRescore(rescore));
      assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(without, 1024));
      SearchTemplateProperties with = ranked("With", "rankingRescore");
      with.setRanking(new SearchTemplateRanking().setRescore(rescore));
      SearchTemplateChecks.check(with, 1024);
    }

    // Window fields alone still need the capability, so a build without the engine stage fails
    SearchTemplateProperties windowOnly = ranked("Window only", "keyword");
    windowOnly.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setWindow(200).setTailWeight(1e-4)));
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(windowOnly, 1024));
    windowOnly.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    SearchTemplateChecks.check(windowOnly, 1024);

    SearchTemplateProperties besideReference =
        ranked("Beside reference", "rankingSignals", "rankingRescore");
    besideReference.setRanking(
        new SearchTemplateRanking()
            .setTemplate(SEARCH_TEMPLATE_FULLTEXT_URN)
            .setRescore(new SearchTemplateRankingRescore().setAdd(signals(flag("hasOwners")))));
    SearchTemplateChecks.check(besideReference, 1024);

    SearchTemplateProperties withKnn = ranked("Knn", "rankingRescore");
    withKnn.setKnn("{ \"field\": \"embedding\" }");
    withKnn.setRetrieval(new SearchTemplateRetrieval().setMode("keyword"));
    SearchTemplateChecks.check(withKnn, 1024);
    withKnn.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    assertThrows(SearchTemplateException.class, () -> SearchTemplateChecks.check(withKnn, 1024));
  }

  @Test
  public void testEngineStageFieldsAreChecked() {
    SearchTemplateProperties largestTail = ranked("Largest tail", "rankingRescore");
    largestTail.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setTailWeight(SignalRescoreCompiler.MAX_TAIL_WEIGHT)
                    .setWindowSizer("tokenCurve")
                    .setWindow(100)
                    .setSignals(signals(flag("hasOwners"), score()))));
    SearchTemplateChecks.check(largestTail, 1024);

    SearchTemplateProperties smallestTail = ranked("Smallest tail", "rankingRescore");
    smallestTail.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setTailWeight(SignalRescoreCompiler.MIN_TAIL_WEIGHT)
                    .setSignals(signals(flag("hasOwners")))));
    SearchTemplateChecks.check(smallestTail, 1024);

    List<SearchTemplateRankingRescore> invalid =
        List.of(
            new SearchTemplateRankingRescore().setTailWeight(0.0),
            new SearchTemplateRankingRescore().setTailWeight(1e-13),
            new SearchTemplateRankingRescore().setTailWeight(2e-3),
            new SearchTemplateRankingRescore().setWindowSizer("popularity"),
            new SearchTemplateRankingRescore().setWindow(0),
            new SearchTemplateRankingRescore()
                .setSignals(signals(flag("hasOwners")))
                .setRemove(new StringArray("hasDomain")),
            new SearchTemplateRankingRescore()
                .setSignals(new RankingSignalArray())
                .setWindowSizer("tokenCurve"),
            new SearchTemplateRankingRescore().setRemove(new StringArray(" ")),
            new SearchTemplateRankingRescore()
                .setSignals(signals(flag("hasOwners")))
                .setFormula("hasDomain"),
            new SearchTemplateRankingRescore()
                .setSignals(signals(flag("hasOwners"), flag("hasOwners"))));
    for (SearchTemplateRankingRescore rescore : invalid) {
      SearchTemplateProperties properties = ranked("Invalid", "rankingRescore");
      properties.setRanking(new SearchTemplateRanking().setRescore(rescore));
      assertThrows(
          String.valueOf(rescore),
          SearchTemplateException.class,
          () -> SearchTemplateChecks.check(properties, 1024));
    }
  }

  /**
   * The engine stage runs a formula as native functions, so a shape it cannot run is rejected at
   * write time, not only in selection.
   */
  @Test
  public void testAnEngineStageFormulaTheCompilerCannotRunIsRejected() {
    SearchTemplateProperties valid = ranked("Valid formula", "rankingRescore");
    valid.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(signals(flag("hasOwners"), flag("hasDomain"), score()))
                    .setFormula("bm25 * pow(hasOwners + 2 * hasDomain, 3)")));
    SearchTemplateChecks.check(valid, 1024);

    for (String formula :
        List.of(
            "pow(hasOwners + hasDomain, 0.5)",
            "pow(hasOwners, hasDomain)",
            "pow(hasOwners + hasDomain + bm25 + 1, 3)",
            "bm25 * hasOwners + hasDomain",
            "0 * hasOwners")) {
      SearchTemplateProperties properties = ranked("Invalid formula", "rankingRescore");
      properties.setRanking(
          new SearchTemplateRanking()
              .setRescore(
                  new SearchTemplateRankingRescore()
                      .setSignals(signals(flag("hasOwners"), flag("hasDomain"), score()))
                      .setFormula(formula)));
      assertThrows(
          formula,
          SearchTemplateException.class,
          () -> SearchTemplateChecks.check(properties, 1024));
    }
  }

  /**
   * A custom child that writes its own capabilities over a parent with an engine stage stays
   * writable and loadable: the parent's capabilities cover the stage it set.
   */
  @Test
  public void testACustomChildWithItsOwnCapabilitiesInheritsTheEngineStage() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    SearchTemplateProperties parent = ranked("Engine parent", "rankingRescore");
    parent.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    assertTrue(validate(validator, retrieverContext, write("engineParent", parent)).isEmpty());
    store("urn:li:searchTemplate:engineParent", parent);

    SearchTemplateProperties child = parentOf("Custom", "urn:li:searchTemplate:engineParent");
    child.setCapabilities(new StringArray("keyword"));
    List<AspectValidationException> errors =
        validate(validator, retrieverContext, write("engineCustom", child));
    assertTrue(errors.isEmpty(), String.valueOf(errors));
    store("urn:li:searchTemplate:engineCustom", child);
    assertEquals(
        loader
            .load(opContext, "urn:li:searchTemplate:engineCustom")
            .getRanking()
            .getRescore()
            .getSignals()
            .size(),
        1);
  }

  /**
   * One aspect's formula is checked against its own signals only when it sets them. A formula over
   * inherited or referenced signals is checked on the merged template.
   */
  @Test
  public void testAnEngineStageFormulaIsCheckedAgainstTheMergedSignals() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    SearchTemplateProperties parent = ranked("Engine parent", "rankingRescore");
    parent.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    store("urn:li:searchTemplate:formulaParent", parent);

    SearchTemplateProperties child = parentOf("Formula", "urn:li:searchTemplate:formulaParent");
    child.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    child.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setFormula("hasOwners")));
    List<AspectValidationException> inherited =
        validate(validator, retrieverContext, write("formulaChild", child));
    assertTrue(inherited.isEmpty(), String.valueOf(inherited));

    SearchTemplateProperties referrer =
        ranked("Referrer", "rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE);
    referrer.setRanking(
        new SearchTemplateRanking()
            .setTemplate("urn:li:searchTemplate:formulaParent")
            .setRescore(new SearchTemplateRankingRescore().setFormula("hasOwners")));
    List<AspectValidationException> referenced =
        validate(validator, retrieverContext, write("formulaReferrer", referrer));
    assertTrue(referenced.isEmpty(), String.valueOf(referenced));

    child.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setFormula("hasDomain")));
    assertFalse(validate(validator, retrieverContext, write("formulaChild", child)).isEmpty());
  }

  /**
   * An engine stage that scores no signal cannot replace an inherited raw rescore, and a raw
   * rescore cannot sit beside a reference that brings an engine stage. An explicit empty engine
   * stage drops the raw rescore.
   */
  @Test
  public void testAWriteCannotLoseARawRescoreToAnEngineStageThatDoesNotRun() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    SearchTemplateProperties raw = body("Raw", "{ \"match_all\": {} }", null);
    raw.setRescore(RAW_RESCORE);
    store("urn:li:searchTemplate:rawParent", raw);

    SearchTemplateProperties windowOnly =
        parentOf("Window only", "urn:li:searchTemplate:rawParent");
    windowOnly.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    windowOnly.setRanking(
        new SearchTemplateRanking().setRescore(new SearchTemplateRankingRescore().setWindow(50)));
    assertFalse(validate(validator, retrieverContext, write("windowOnly", windowOnly)).isEmpty());

    SearchTemplateProperties dropped = parentOf("Dropped", "urn:li:searchTemplate:rawParent");
    dropped.setRanking(new SearchTemplateRanking().setRescore(new SearchTemplateRankingRescore()));
    List<AspectValidationException> errors =
        validate(validator, retrieverContext, write("dropped", dropped));
    assertTrue(errors.isEmpty(), String.valueOf(errors));

    SearchTemplateProperties library = ranked("Library", "rankingRescore");
    library.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    store("urn:li:searchTemplate:engineLibrary", library);
    SearchTemplateProperties beside = ranked("Beside", "rankingSignals");
    beside.setRescore(RAW_RESCORE);
    beside.setRanking(
        new SearchTemplateRanking().setTemplate("urn:li:searchTemplate:engineLibrary"));
    assertFalse(validate(validator, retrieverContext, write("beside", beside)).isEmpty());
  }

  /**
   * A target's edit cannot fail the load of a template that references it. A raw rescore beside a
   * reference keeps running when the target gains an engine stage, and an inherited raw rescore
   * stays when the referenced engine stage loses its signals. A write of the referring template in
   * either state is rejected.
   */
  @Test
  public void testATargetEditCannotFailTheLoadOfATemplateThatReferencesIt() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    String target = "urn:li:searchTemplate:referenceTarget";
    SearchTemplateProperties windowTarget = ranked("Target", "rankingSignals");
    windowTarget.setRanking(new SearchTemplateRanking().setSignals(signals(flag("isCurated"))));
    store(target, windowTarget);
    String referrer = "urn:li:searchTemplate:rawReferrer";
    SearchTemplateProperties rawReferrer = ranked("Raw referrer", "rankingSignals");
    rawReferrer.setRescore(RAW_RESCORE);
    rawReferrer.setRanking(new SearchTemplateRanking().setTemplate(target));
    List<AspectValidationException> accepted =
        validate(validator, retrieverContext, write("rawReferrer", rawReferrer));
    assertTrue(accepted.isEmpty(), String.valueOf(accepted));
    store(referrer, rawReferrer);

    SearchTemplateProperties engineTarget =
        ranked("Target", "rankingSignals", SearchTemplateCapabilities.RANKING_RESCORE);
    engineTarget.setRanking(
        new SearchTemplateRanking()
            .setSignals(signals(flag("isCurated")))
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    List<AspectValidationException> targetWrite =
        validate(validator, retrieverContext, write("referenceTarget", engineTarget));
    assertTrue(targetWrite.isEmpty(), String.valueOf(targetWrite));
    store(target, engineTarget);
    expire();
    MergedSearchTemplate kept = loader.load(opContext, referrer);
    assertEquals(kept.getRescore(), RAW_RESCORE);
    assertEquals(kept.getRanking().getSignals().size(), 1);
    assertFalse(kept.getRanking().hasRescore());
    assertFalse(validate(validator, retrieverContext, write("rawReferrer", rawReferrer)).isEmpty());

    String rawParent = "urn:li:searchTemplate:referrerRawParent";
    SearchTemplateProperties raw = body("Raw", "{ \"match_all\": {} }", null);
    raw.setRescore(RAW_RESCORE);
    store(rawParent, raw);
    String library = "urn:li:searchTemplate:signalLibrary";
    store(
        library,
        engineStaged(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    String child = "urn:li:searchTemplate:referringChild";
    SearchTemplateProperties referring = parentOf("Referring", rawParent);
    referring.setCapabilities(new StringArray("rankingSignals"));
    referring.setRanking(new SearchTemplateRanking().setTemplate(library));
    List<AspectValidationException> replacing =
        validate(validator, retrieverContext, write("referringChild", referring));
    assertTrue(replacing.isEmpty(), String.valueOf(replacing));
    store(child, referring);
    assertNull(loader.load(opContext, child).getRescore());

    store(library, engineStaged(new SearchTemplateRankingRescore().setWindow(30)));
    expire();
    MergedSearchTemplate rawKept = loader.load(opContext, child);
    assertEquals(rawKept.getRescore(), RAW_RESCORE);
    assertNull(rawKept.getRanking());
    assertFalse(
        validate(validator, retrieverContext, write("referringChild", referring)).isEmpty());
  }

  /**
   * Set at different templates, a sort that orders by more than the score and an engine stage do
   * not merge: the nearer one wins, so a child whose sort or engine stage drops the other is
   * writable. One template that sets a raw rescore and such a sort is still rejected.
   */
  @Test
  public void testAChildWhoseSortOrEngineStageDropsTheInheritedOtherIsWritable() {
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    String sort = "[ { \"urn\": { \"order\": \"asc\" } } ]";
    SearchTemplateProperties sorted = body("Sorted", "{ \"match_all\": {} }", null);
    sorted.setSort(sort);
    store("urn:li:searchTemplate:sortedParent", sorted);
    SearchTemplateProperties raw = body("Raw", "{ \"match_all\": {} }", null);
    raw.setRescore(RAW_RESCORE);
    store("urn:li:searchTemplate:rawUnderSortParent", raw);
    store(
        "urn:li:searchTemplate:engineUnderSortParent",
        engineStaged(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));

    SearchTemplateProperties rawChild = parentOf("Raw child", "urn:li:searchTemplate:sortedParent");
    rawChild.setRescore(RAW_RESCORE);
    SearchTemplateProperties engineChild =
        parentOf("Engine child", "urn:li:searchTemplate:sortedParent");
    engineChild.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    engineChild.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    SearchTemplateProperties sortOverRaw =
        parentOf("Sort over raw", "urn:li:searchTemplate:rawUnderSortParent");
    sortOverRaw.setSort(sort);
    SearchTemplateProperties sortOverEngine =
        parentOf("Sort over engine", "urn:li:searchTemplate:engineUnderSortParent");
    sortOverEngine.setSort(sort);
    Map.of(
            "rawOverSort", rawChild,
            "engineOverSort", engineChild,
            "sortOverRaw", sortOverRaw,
            "sortOverEngine", sortOverEngine)
        .forEach(
            (id, child) -> {
              List<AspectValidationException> errors =
                  validate(validator, retrieverContext, write(id, child));
              assertTrue(errors.isEmpty(), id + " " + errors);
            });

    SearchTemplateProperties both = body("Both", "{ \"match_all\": {} }", null);
    both.setRescore(RAW_RESCORE);
    both.setSort(sort);
    assertFalse(validate(validator, retrieverContext, write("rawAndSort", both)).isEmpty());

    // A sort of only _score descending keeps the rescore, on one template or under a raw parent
    String scoreOnly = "[ { \"_score\": { \"order\": \"desc\" } } ]";
    SearchTemplateProperties scored = body("Scored", "{ \"match_all\": {} }", null);
    scored.setRescore(RAW_RESCORE);
    scored.setSort(scoreOnly);
    SearchTemplateProperties scoredChild =
        parentOf("Scored child", "urn:li:searchTemplate:rawUnderSortParent");
    scoredChild.setSort(scoreOnly);
    Map.of("rawAndScoreSort", scored, "scoreSortUnderRaw", scoredChild)
        .forEach(
            (id, template) -> {
              List<AspectValidationException> errors =
                  validate(validator, retrieverContext, write(id, template));
              assertTrue(errors.isEmpty(), id + " " + errors);
            });
  }

  /**
   * A parent write reruns the merged checks on each child with an engine stage, so it cannot push a
   * child that patches the parent's engine stage past the ranking signal cap.
   */
  @Test
  public void testAParentWriteCannotPushAChildsEngineStagePastTheSignalCap() {
    templates.setMaxRankingSignals(2);
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    String parent = "urn:li:searchTemplate:capParent";
    store(
        parent,
        engineStaged(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    SearchTemplateProperties child = parentOf("Patching", parent);
    child.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    child.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setAdd(signals(flag("hasDomain")))));
    List<AspectValidationException> childWrite =
        validate(validator, retrieverContext, write("capChild", child));
    assertTrue(childWrite.isEmpty(), String.valueOf(childWrite));
    store("urn:li:searchTemplate:capChild", child);

    SearchTemplateProperties grown =
        engineStaged(
            new SearchTemplateRankingRescore()
                .setSignals(signals(flag("hasOwners"), flag("hasDescription"))));
    assertFalse(validate(validator, retrieverContext, write("capParent", grown)).isEmpty());

    SearchTemplateProperties swapped =
        engineStaged(
            new SearchTemplateRankingRescore().setSignals(signals(flag("hasDescription"))));
    List<AspectValidationException> kept =
        validate(validator, retrieverContext, write("capParent", swapped));
    assertTrue(kept.isEmpty(), String.valueOf(kept));
  }

  private static SearchTemplateProperties engineStaged(SearchTemplateRankingRescore rescore) {
    SearchTemplateProperties properties =
        ranked("Engine stage", SearchTemplateCapabilities.RANKING_RESCORE);
    properties.setRanking(new SearchTemplateRanking().setRescore(rescore));
    return properties;
  }

  @Test
  public void testAnEngineStageBesideItsOwnSortIsRejected() {
    SearchTemplateProperties sorted = ranked("Sorted", "rankingRescore");
    sorted.setRanking(
        new SearchTemplateRanking()
            .setRescore(new SearchTemplateRankingRescore().setSignals(signals(flag("hasOwners")))));
    for (String sort :
        List.of(
            "[ { \"urn\": { \"order\": \"asc\" } } ]",
            "[ { \"_score\": { \"order\": \"asc\" } } ]",
            "[ \"_score\", { \"urn\": { \"order\": \"asc\" } } ]")) {
      sorted.setSort(sort);
      assertThrows(
          sort, SearchTemplateException.class, () -> SearchTemplateChecks.check(sorted, 1024));
    }
    sorted.setSort("[ { \"_score\": { \"order\": \"desc\" } } ]");
    SearchTemplateChecks.check(sorted, 1024);
  }

  /** The deployment's ranking caps hold at write time for the engine stage too. */
  @Test
  public void testTheRankingCapsHoldForTheEngineStage() {
    templates.setMaxRankingSignals(2);
    templates.setMaxRankingWindow(100);
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();

    SearchTemplateProperties two = ranked("Two", "rankingRescore");
    two.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setWindow(100)
                    .setSignals(signals(flag("hasOwners"), flag("hasDomain")))));
    List<AspectValidationException> errors =
        validate(validator, retrieverContext, write("twoSignals", two));
    assertTrue(errors.isEmpty(), String.valueOf(errors));

    SearchTemplateProperties three = ranked("Three", "rankingRescore");
    three.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(
                        signals(flag("hasOwners"), flag("hasDomain"), flag("hasDescription")))));
    assertFalse(validate(validator, retrieverContext, write("threeSignals", three)).isEmpty());

    SearchTemplateProperties wide = ranked("Wide", "rankingRescore");
    wide.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setWindow(200)
                    .setSignals(signals(flag("hasOwners")))));
    assertFalse(validate(validator, retrieverContext, write("wideWindow", wide)).isEmpty());
  }

  private static SearchTemplateProperties ranked(String name, String... capabilities) {
    SearchTemplateProperties properties = body(name, "{ \"match_all\": {} }", null);
    properties.setCapabilities(new StringArray(List.of(capabilities)));
    return properties;
  }

  private static RankingSignal flag(String field) {
    RankingSignal signal = new RankingSignal();
    signal.setName(field);
    signal.setKind(RankingSignalKind.FIELD_BOOLEAN);
    signal.setField(field);
    signal.setNormalization(new RankingNormalization().setType(RankingNormalizationType.BOOLEAN));
    signal.setBoost(1.0);
    return signal;
  }

  /** A SCORE signal with a normalization and boost the engine stage ignores, which is allowed. */
  private static RankingSignal score() {
    RankingSignal signal = new RankingSignal();
    signal.setName("bm25");
    signal.setKind(RankingSignalKind.SCORE);
    signal.setNormalization(
        new RankingNormalization().setType(RankingNormalizationType.LOG_SIGMOID).setScale(10.0));
    signal.setBoost(2.0);
    return signal;
  }

  private static RankingSignalArray signals(RankingSignal... signals) {
    return new RankingSignalArray(List.of(signals));
  }

  private static ChangeMCP write(String id, SearchTemplateProperties properties) {
    return item(
        UrnUtils.getUrn("urn:li:searchTemplate:" + id), USER, ChangeType.UPSERT, properties);
  }

  /** Both validation phases of one system-actor batch that upserts {@code templates}. */
  private List<AspectValidationException> validateBatch(
      SearchTemplateValidator validator,
      RetrieverContext retrieverContext,
      Map<String, SearchTemplateProperties> templates) {
    List<ChangeMCP> writes =
        templates.entrySet().stream()
            .map(
                entry ->
                    item(
                        UrnUtils.getUrn(entry.getKey()),
                        SYSTEM,
                        ChangeType.UPSERT,
                        entry.getValue()))
            .toList();
    List<AspectValidationException> errors =
        validator
            .validateProposed(opContext, writes, retrieverContext, null)
            .collect(Collectors.toCollection(ArrayList::new));
    validator.validatePreCommit(opContext, writes, retrieverContext).forEach(errors::add);
    return errors;
  }

  @Test
  public void testValidator() {
    SearchConfiguration search = new SearchConfiguration();
    SearchV3Configuration v3 = new SearchV3Configuration();
    v3.setTemplates(templates);
    search.setV3(v3);
    SearchTemplateValidator validator =
        new SearchTemplateValidator(loader, search)
            .setConfig(
                AspectPluginConfig.builder()
                    .className(SearchTemplateValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(
                        List.of("CREATE", "CREATE_ENTITY", "DELETE", "UPDATE", "UPSERT", "PATCH"))
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName(SEARCH_TEMPLATE_ENTITY_NAME)
                                .aspectName("*")
                                .build()))
                    .build());
    RetrieverContext retrieverContext =
        RetrieverContext.builder()
            .graphRetriever(GraphRetriever.EMPTY)
            .searchRetriever(SearchRetriever.EMPTY)
            .cachingAspectRetriever(retriever)
            .build();

    // The shipped fulltext as bootstrap stores it: a system template by editable: false
    SearchTemplateProperties shippedFulltext = body("Fulltext", "{ \"match_all\": {} }", null);
    shippedFulltext.setEditable(false);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, shippedFulltext);
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN),
                    USER,
                    ChangeType.UPSERT,
                    body("Fulltext", "{ \"match_all\": {} }", null)))
            .isEmpty());
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN), USER, ChangeType.DELETE, null))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Fulltext", "{ \"match_all\": {} }", null)))
            .isEmpty());
    // The system may remove a system template; replacing it is a bootstrap re-run
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN), SYSTEM, ChangeType.DELETE, null))
            .isEmpty());

    Urn custom = UrnUtils.getUrn("urn:li:searchTemplate:custom");
    SearchTemplateProperties locked = body("Locked", "{ \"match_all\": {} }", null);
    locked.setEditable(false);
    store(custom.toString(), locked);
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(
                    custom, USER, ChangeType.UPSERT, body("Locked", "{ \"match_all\": {} }", null)))
            .isEmpty());

    SearchTemplateProperties child = body("Child", null, null);
    child.setParent(UrnUtils.getUrn("urn:li:searchTemplate:missing"));
    assertFalse(
        validate(validator, retrieverContext, item(custom, SYSTEM, ChangeType.UPSERT, child))
            .isEmpty());

    SearchTemplateProperties parent = body("Parent", "{ \"match_all\": {} }", null);
    parent.setDialect(SearchTemplateDialect.POSTGRES);
    store("urn:li:searchTemplate:pgParent", parent);
    SearchTemplateProperties mismatch = body("Mismatch", "{ \"match_all\": {} }", null);
    mismatch.setParent(UrnUtils.getUrn("urn:li:searchTemplate:pgParent"));
    assertFalse(
        validate(validator, retrieverContext, item(custom, SYSTEM, ChangeType.UPSERT, mismatch))
            .isEmpty());

    store(SEARCH_TEMPLATE_LIST_URN, body("List", "{ \"match_all\": {} }", LIST_SCORE));
    SearchTemplateProperties inheritedRescore = body("Inherited rescore", null, null);
    inheritedRescore.setParent(UrnUtils.getUrn(SEARCH_TEMPLATE_LIST_URN));
    inheritedRescore.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} } } }");
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(custom, SYSTEM, ChangeType.UPSERT, inheritedRescore))
            .isEmpty());

    Urn patched = UrnUtils.getUrn("urn:li:searchTemplate:patched");
    assertTrue(
        validate(validator, retrieverContext, item(patched, SYSTEM, ChangeType.PATCH, null))
            .isEmpty());
    ChangeMCP applied =
        change(
            patched,
            body("Patched", "{ \"script\": { \"script\": { \"source\": \"1\" } } }", null));
    assertFalse(
        validator
            .validatePreCommit(opContext, List.of(applied), retrieverContext)
            .collect(Collectors.toList())
            .isEmpty());
  }

  @Test
  public void testDeleteRejectsARemainingChild() {
    String parent = "urn:li:searchTemplate:custom";
    String child = "urn:li:searchTemplate:child";
    store(parent, body("Custom", "{ \"match_all\": {} }", null));
    store(child, parentOf("Child", parent));
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    Urn parentUrn = UrnUtils.getUrn(parent);
    assertTrue(
        validate(validator, retrieverContext, item(parentUrn, SYSTEM, ChangeType.DELETE, null))
            .stream()
            .anyMatch(exception -> exception.getMessage().contains("still a parent")));

    String alone = "urn:li:searchTemplate:alone";
    store(alone, body("Alone", "{ \"match_all\": {} }", null));
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(alone), SYSTEM, ChangeType.DELETE, null))
            .isEmpty());

    ChangeMCP deleteParent = item(parentUrn, SYSTEM, ChangeType.DELETE, null);
    ChangeMCP deleteChild = item(UrnUtils.getUrn(child), SYSTEM, ChangeType.DELETE, null);
    assertTrue(
        validator
            .validateProposed(opContext, List.of(deleteParent, deleteChild), retrieverContext, null)
            .findAny()
            .isEmpty());

    SearchTemplateProperties moved = parentOf("Child", alone);
    ChangeMCP reparent = item(UrnUtils.getUrn(child), SYSTEM, ChangeType.UPSERT, moved);
    assertTrue(
        validator
            .validateProposed(opContext, List.of(deleteParent, reparent), retrieverContext, null)
            .findAny()
            .isEmpty());

    SearchTemplateProperties cleared = body("Child", null, null);
    ChangeMCP clearParent = item(UrnUtils.getUrn(child), SYSTEM, ChangeType.UPSERT, cleared);
    assertTrue(
        validator
            .validateProposed(opContext, List.of(deleteParent, clearParent), retrieverContext, null)
            .findAny()
            .isEmpty());

    SearchTemplateProperties kept = parentOf("Child", parent);
    ChangeMCP keepParent = item(UrnUtils.getUrn(child), SYSTEM, ChangeType.UPSERT, kept);
    assertTrue(
        validator
            .validateProposed(opContext, List.of(deleteParent, keepParent), retrieverContext, null)
            .findAny()
            .isPresent());

    store("urn:li:searchTemplate:other", parentOf("Other", parent));
    assertTrue(
        validator
            .validateProposed(opContext, List.of(deleteParent, deleteChild), retrieverContext, null)
            .findAny()
            .isPresent());
  }

  @Test
  public void testSameBatchDeleteRejectsANewChild() {
    String parent = "urn:li:searchTemplate:custom";
    store(parent, body("Custom", "{ \"match_all\": {} }", null));
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    ChangeMCP deleteParent = item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.DELETE, null);
    ChangeMCP createChild =
        item(
            UrnUtils.getUrn("urn:li:searchTemplate:newChild"),
            SYSTEM,
            ChangeType.UPSERT,
            parentOf("New", parent));
    assertTrue(
        validator
            .validateProposed(opContext, List.of(deleteParent, createChild), retrieverContext, null)
            .anyMatch(exception -> exception.getMessage().contains("still a parent")));
    assertTrue(
        validator
            .validatePreCommit(opContext, List.of(deleteParent, createChild), retrieverContext)
            .anyMatch(exception -> exception.getMessage().contains("parent not found")));

    SearchTemplateProperties rewritten = body("Custom", "{ \"match_all\": {} }", null);
    ChangeMCP recreate = item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, rewritten);
    assertTrue(
        validator
            .validateProposed(
                opContext, List.of(deleteParent, recreate, createChild), retrieverContext, null)
            .findAny()
            .isEmpty());
  }

  @Test
  public void testParentQueryKeepsHolesAnInheritingChildFills() {
    String parent = "urn:li:searchTemplate:custom";
    store(parent, body("Custom", HOLE_QUERY, null));
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setQueryFragments(new StringMap(Map.of("extraDisMaxQueries", FILLED_HOLE)));
    store("urn:li:searchTemplate:child", child);
    SearchTemplateProperties grandchild = parentOf("Grandchild", "urn:li:searchTemplate:child");
    grandchild.setQueryFragments(new StringMap(Map.of("extraDisMaxQueries", FILLED_HOLE)));
    store("urn:li:searchTemplate:grandchild", grandchild);

    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", "{ \"match_all\": {} }", null)))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", HOLE_QUERY, null)))
            .isEmpty());
  }

  /**
   * A child's clauses minimum counts the should clauses of the body it inherits, so a parent write
   * that leaves none is rejected and one that keeps them passes.
   */
  @Test
  public void testParentQueryKeepsTheShouldClauseAChildsMinimumNeeds() {
    String parent = "urn:li:searchTemplate:custom";
    String shouldOnly =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    // The second spelling escapes the key, which JSON reads as the same key.
    for (String key : List.of("minimum_should_match", "minimum\\u005fshould_match")) {
      store(parent, body("Custom", shouldOnly, null));
      SearchTemplateProperties child = parentOf("Child", parent);
      child.setClauses(
          "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"" + key + "\": 1 }");
      store("urn:li:searchTemplate:child", child);

      SearchTemplateValidator validator = templateValidator();
      RetrieverContext retrieverContext = holeContext();
      assertFalse(
          validate(
                  validator,
                  retrieverContext,
                  item(
                      UrnUtils.getUrn(parent),
                      SYSTEM,
                      ChangeType.UPSERT,
                      body("Custom", "{ \"match_all\": {} }", null)))
              .isEmpty(),
          key);
      assertTrue(
          validate(
                  validator,
                  retrieverContext,
                  item(
                      UrnUtils.getUrn(parent),
                      SYSTEM,
                      ChangeType.UPSERT,
                      body("Custom", shouldOnly, null)))
              .isEmpty(),
          key);
    }
  }

  /**
   * A parent write rechecks only the minimum rule on its children, so a child broken by something
   * else, such as a deleted structured property, does not block it.
   */
  @Test
  public void testAChildBrokenByOtherDriftDoesNotBlockItsParent() {
    String parent = "urn:li:searchTemplate:custom";
    String shouldOnly =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    store(parent, body("Custom", shouldOnly, null));
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setClauses(
        "{ \"filter\": [ { \"term\": { \"{{urn:li:structuredProperty:missing}}\": \"x\" } } ],"
            + " \"minimum_should_match\": 1 }");
    store("urn:li:searchTemplate:child", child);

    assertTrue(
        validate(
                templateValidator(),
                holeContext(),
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", shouldOnly, null)))
            .isEmpty());
  }

  /**
   * A child whose minimum already had no should clause to count under its stored parent does not
   * block a parent write that does not cause it.
   */
  @Test
  public void testAChildAlreadyLackingAShouldDoesNotBlockItsParent() {
    String parent = "urn:li:searchTemplate:custom";
    store(parent, body("Custom", "{ \"match_all\": {} }", null));
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1 }");
    store("urn:li:searchTemplate:child", child);

    assertTrue(
        validate(
                templateValidator(),
                holeContext(),
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", "{ \"match_all\": {} }", null)))
            .isEmpty());
  }

  /**
   * A child that sets its own query and inherits the parent's clauses minimum is judged on its own
   * body, so a body with no should clause is rejected, and a parent write that adds the minimum is
   * rejected while such a child inherits it.
   */
  @Test
  public void testAnInheritedClausesMinimumCountsTheChildsOwnBody() {
    String parent = "urn:li:searchTemplate:custom";
    String shouldOnly =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    String disMax =
        "{ \"dis_max\": { \"queries\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    String filter = "{ \"filter\": [ { \"term\": { \"removed\": false } } ]";
    SearchTemplateProperties withMinimum = body("Custom", shouldOnly, null);
    withMinimum.setClauses(filter + ", \"minimum_should_match\": 1 }");
    store(parent, withMinimum);
    SearchTemplateProperties child = body("Child", disMax, null);
    child.setParent(UrnUtils.getUrn(parent));
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn("urn:li:searchTemplate:child"),
                    SYSTEM,
                    ChangeType.UPSERT,
                    child))
            .isEmpty());

    SearchTemplateProperties withoutMinimum = body("Custom", shouldOnly, null);
    withoutMinimum.setClauses(filter + " }");
    store(parent, withoutMinimum);
    store("urn:li:searchTemplate:child", child);
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, withMinimum))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, withoutMinimum))
            .isEmpty());
  }

  /**
   * A child that owns its query and clauses can still take its should clause from a parent's query
   * fragment, so a parent write that drops the fragment is rejected.
   */
  @Test
  public void testAParentFragmentThatGaveAChildItsShouldIsRechecked() {
    String parent = "urn:li:searchTemplate:custom";
    SearchTemplateProperties withFragment = body("Custom", null, null);
    withFragment.setQueryFragments(
        new StringMap(Map.of("extraShould", "{ \"term\": { \"urn\": \"{{unquoted}}\" } }")));
    store(parent, withFragment);
    SearchTemplateProperties child =
        body(
            "Child",
            "{ \"bool\": { \"must\": [ { \"match_all\": {} } ], \"should\": ["
                + " {{#extraShould}}{{&extraShould}}{{/extraShould}} ] } }",
            null);
    child.setParent(UrnUtils.getUrn(parent));
    child.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1 }");
    store("urn:li:searchTemplate:child", child);

    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, body("Custom", null, null)))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, withFragment))
            .isEmpty());
  }

  /**
   * A child that owns its query and clauses can take its should clause from a parent's fragment or
   * parameter, so its own write is judged on what it inherits and is accepted.
   */
  @Test
  public void testAChildsOwnWriteCountsTheShouldItInherits() {
    String parent = "urn:li:searchTemplate:custom";
    String clauses =
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 1 }";
    SearchTemplateProperties withFragment = body("Custom", null, null);
    withFragment.setQueryFragments(
        new StringMap(Map.of("extraShould", "{ \"term\": { \"urn\": \"{{unquoted}}\" } }")));
    store(parent, withFragment);
    SearchTemplateProperties fragmentChild =
        body(
            "FragmentChild",
            "{ \"bool\": { \"must\": [ { \"match_all\": {} } ], \"should\": ["
                + " {{#extraShould}}{{&extraShould}}{{/extraShould}} ] } }",
            null);
    fragmentChild.setParent(UrnUtils.getUrn(parent));
    fragmentChild.setClauses(clauses);
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn("urn:li:searchTemplate:fragmentChild"),
                    SYSTEM,
                    ChangeType.UPSERT,
                    fragmentChild))
            .isEmpty());

    String parameterParent = "urn:li:searchTemplate:parameterParent";
    SearchTemplateProperties withParameter = body("ParameterParent", null, null);
    withParameter.setParameters(new StringMap(Map.of("longQuery", "")));
    store(parameterParent, withParameter);
    SearchTemplateProperties parameterChild =
        body(
            "ParameterChild",
            "{ \"bool\": { \"should\": [ {{^longQuery}}{ \"term\": { \"urn\": \"{{unquoted}}\" } }"
                + "{{/longQuery}} ] } }",
            null);
    parameterChild.setParent(UrnUtils.getUrn(parameterParent));
    parameterChild.setClauses(clauses);
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn("urn:li:searchTemplate:parameterChild"),
                    SYSTEM,
                    ChangeType.UPSERT,
                    parameterChild))
            .isEmpty());
  }

  /**
   * A child that filters on a structured property is rechecked like any other: its reference
   * resolves, so a parent write that leaves the child's minimum nothing to count is rejected.
   */
  @Test
  public void testAParentWriteIsRecheckedForAChildFilteringOnAProperty() {
    definitions.put(
        UrnUtils.getUrn("urn:li:structuredProperty:certification"),
        definition("certification", "string", null));
    String parent = "urn:li:searchTemplate:custom";
    String shouldOnly =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    store(parent, body("Custom", shouldOnly, null));
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setClauses(
        "{ \"filter\": [ { \"term\": { \"{{urn:li:structuredProperty:certification}}\": \"gold\" } } ],"
            + " \"minimum_should_match\": 1 }");
    store("urn:li:searchTemplate:child", child);

    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", "{ \"match_all\": {} }", null)))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", shouldOnly, null)))
            .isEmpty());
  }

  /**
   * A parent write that turns on structured-property clauses for a child whose clauses minimum is
   * not 1 is rejected, since the child's minimum would then count those clauses too.
   */
  @Test
  public void testAParentWriteThatTurnsOnPropertyClausesUnderAChildsMinimumIsRejected() {
    String parent = "urn:li:searchTemplate:custom";
    String twoShould =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } },"
            + " { \"term\": { \"id\": \"{{unquoted}}\" } } ] } }";
    store(parent, body("Custom", twoShould, null));
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ], \"minimum_should_match\": 2 }");
    store("urn:li:searchTemplate:child", child);

    SearchTemplateProperties withProperties = body("Custom", twoShould, null);
    StructuredPropertyQuery propertyQuery = new StructuredPropertyQuery();
    propertyQuery.setExactValue(new StructuredPropertyClause());
    withProperties.setStructuredPropertyQuery(propertyQuery);
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, withProperties))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", twoShould, null)))
            .isEmpty());
  }

  /**
   * A parent write that turns a child's inherited should-only body into another shape, while
   * structured-property clauses run, is rejected: the child's clauses minimum of 1 would then mean
   * something different with and without those clauses.
   */
  @Test
  public void testAParentWriteThatReshapesTheBodyUnderAChildsPropertyMinimumIsRejected() {
    String parent = "urn:li:searchTemplate:custom";
    String shouldOnly =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    String disMax =
        "{ \"dis_max\": { \"queries\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    StructuredPropertyQuery propertyQuery = new StructuredPropertyQuery();
    propertyQuery.setExactValue(new StructuredPropertyClause());
    SearchTemplateProperties stored = body("Custom", shouldOnly, null);
    stored.setStructuredPropertyQuery(propertyQuery);
    store(parent, stored);
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ],"
            + " \"should\": [ { \"term\": { \"id\": \"{{unquoted}}\" } } ],"
            + " \"minimum_should_match\": 1 }");
    store("urn:li:searchTemplate:child", child);

    SearchTemplateProperties reshaped = body("Custom", disMax, null);
    reshaped.setStructuredPropertyQuery(propertyQuery);
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, reshaped))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, stored))
            .isEmpty());
  }

  /**
   * A parent's parameters can render an inheriting child's clauses minimum into a value every
   * search rejects, so a parent write that does is rejected.
   */
  @Test
  public void testAParentParameterThatMakesAChildsMinimumInvalidIsRejected() {
    String parent = "urn:li:searchTemplate:custom";
    String shouldOnly =
        "{ \"bool\": { \"should\": [ { \"term\": { \"urn\": \"{{unquoted}}\" } } ] } }";
    SearchTemplateProperties valid = body("Custom", shouldOnly, null);
    valid.setParameters(new StringMap(Map.of("childMinimum", "1")));
    store(parent, valid);
    SearchTemplateProperties child = parentOf("Child", parent);
    child.setClauses(
        "{ \"filter\": [ { \"term\": { \"removed\": false } } ],"
            + " \"minimum_should_match\": \"{{childMinimum}}\" }");
    store("urn:li:searchTemplate:child", child);

    SearchTemplateProperties invalid = body("Custom", shouldOnly, null);
    invalid.setParameters(new StringMap(Map.of("childMinimum", "abc")));
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    assertFalse(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, invalid))
            .isEmpty());
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(parent), SYSTEM, ChangeType.UPSERT, valid))
            .isEmpty());
  }

  @Test
  public void testChildThatSetsQueryStopsTheHoleWalk() {
    String parent = "urn:li:searchTemplate:custom";
    store(parent, body("Custom", HOLE_QUERY, null));
    SearchTemplateProperties child = body("Child", "{ \"match_all\": {} }", null);
    child.setParent(UrnUtils.getUrn(parent));
    store("urn:li:searchTemplate:child", child);
    SearchTemplateProperties grandchild = parentOf("Grandchild", "urn:li:searchTemplate:child");
    grandchild.setQueryFragments(new StringMap(Map.of("missingHole", FILLED_HOLE)));
    store("urn:li:searchTemplate:grandchild", grandchild);
    assertTrue(
        validate(
                templateValidator(),
                holeContext(),
                item(
                    UrnUtils.getUrn(parent),
                    SYSTEM,
                    ChangeType.UPSERT,
                    body("Custom", "{ \"match_all\": {} }", null)))
            .isEmpty());
  }

  @Test
  public void testScrollLeavesAnUnreadNextUnchecked() {
    String entry = "urn:li:searchTemplate:scrollEntry";
    SearchTemplateProperties properties = body("Scroll", "{ \"match_all\": {} }", null);
    SearchTemplateLadder ladder = new SearchTemplateLadder();
    ladder.setNext(UrnUtils.getUrn("urn:li:searchTemplate:missing-next"));
    properties.setLadder(ladder);
    store(entry, properties);
    templates.getDefaults().put("fulltext", Map.of("default", entry));
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            v3Config(),
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    assertThrows(
        SearchTemplateException.class, () -> coordinator.bind(opContext, "customer orders"));
    OperationContext scrolled = coordinator.bind(opContext, "customer orders", true);
    assertEquals(scrolled.getSearchContext().getResolvedSearchTemplate().getUrn(), entry);
    assertFalse(
        scrolled
            .getSearchContext()
            .getResolvedSearchTemplate()
            .cacheKeyComponent()
            .contains("missing-next"));
  }

  @Test
  public void testWriteTimePlaceholdersUseRuntimeFieldPaths() {
    Map<String, Object> context = SearchTemplateMustache.validationContext("");
    assertEquals(context.get("nameKeyword"), SearchTemplateFields.keywordPath("name"));
    assertEquals(context.get("nameText"), SearchTemplateFields.textPath("name"));
    assertEquals(context.get("columnNameField"), SearchTemplateFields.keywordPath("name_1"));
    assertEquals(
        context.get("columnQualifiedNameField"),
        SearchTemplateFields.keywordPath("qualifiedName_1"));
    assertEquals(context.get("columnNameText"), SearchTemplateFields.textPath("name_1"));
    assertEquals(context.get("columnNameStemmed"), "name_1.stemmed");
    assertEquals(
        context.get("columnQualifiedNameText"), SearchTemplateFields.textPath("qualifiedName_1"));
    assertEquals(context.get("columnQualifiedNameStemmed"), "qualifiedName_1.stemmed");
    assertEquals(
        context.get("columnDescriptionText"), SearchTemplateFields.textPath("description_1"));
    assertEquals(context.get("columnDescriptionStemmed"), "description_1.stemmed");
    assertEquals(context.get("entityNameField"), SearchTemplateFields.keywordPath("name"));
    assertEquals(context.get("descriptionField"), SearchTemplateFields.textPath("description"));
    assertEquals(context.get("urnExactField"), "urn");
    assertEquals(context.get("urnFoldedField"), "urn.lowercase");
    assertEquals(context.get("urnParsedField"), "urn_name.lowercase");
    assertEquals(context.get("normalizedLastSegment"), "orders");
    assertFalse(String.valueOf(context.get("qualifiedNameKeyword")).contains("_search."));
    assertFalse(String.valueOf(context.get("idKeyword")).contains("_search."));
  }

  @Test
  public void testWriteTimeOverrideDoesNotAssumeRuntimeCatalog() {
    Urn property = UrnUtils.getUrn("urn:li:structuredProperty:certification.status");
    StructuredPropertyDefinition defined = definition("certification.status", "string", null);
    DataHubSearchConfig config = new DataHubSearchConfig();
    config.setQueryByDefault(true);
    config.setBoostScore(3.0);
    defined.setSearchConfiguration(config);
    definitions.put(property, defined);
    SearchTemplateProperties template = body("Override", "{ \"match_all\": {} }", null);
    SearchFieldOverrides fields = new SearchFieldOverrides();
    SearchFieldBoost override = new SearchFieldBoost();
    override.setFieldName("structuredProperties.certification.status");
    override.setBoost(4.0);
    fields.setOverride(new SearchFieldBoostArray(override));
    template.setFields(fields);
    assertThrows(
        SearchTemplateException.class,
        () ->
            SearchTemplateChecks.check(
                template, 1024, opContext, retriever, List.of(TestEntitySpecBuilder.getSpec())));
  }

  @Test
  public void testProposedSkipsTheMergedRender() {
    String parent = "urn:li:searchTemplate:custom";
    store(parent, body("Custom", "{ not-json", null));
    SearchTemplateProperties child = parentOf("Child", parent);
    store("urn:li:searchTemplate:child", child);
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = holeContext();
    ChangeMCP change =
        item(UrnUtils.getUrn("urn:li:searchTemplate:child"), SYSTEM, ChangeType.UPSERT, child);
    assertTrue(
        validator
            .validateProposed(opContext, List.of(change), retrieverContext, null)
            .findAny()
            .isEmpty());
    assertFalse(
        validator
            .validatePreCommit(opContext, List.of(change), retrieverContext)
            .findAny()
            .isEmpty());
  }

  @Test
  public void testLastChildPageIsRevalidatedBeforeTheCap() {
    String over = "urn:li:searchTemplate:over";
    store(over, body("Over", "{ \"match_all\": {} }", null));
    inherit(over, "over", 104);
    String exact = "urn:li:searchTemplate:exact";
    store(exact, body("Exact", "{ \"match_all\": {} }", null));
    inherit(exact, "exact", 100);

    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = pagedChildren();
    assertTrue(
        validate(validator, retrieverContext, queryWrite(over)).stream()
            .anyMatch(exception -> exception.getMessage().contains("more inheriting children")));
    assertTrue(
        validate(
                validator,
                retrieverContext,
                item(UrnUtils.getUrn(over), SYSTEM, ChangeType.DELETE, null))
            .stream()
            .anyMatch(exception -> exception.getMessage().contains("more inheriting children")));
    assertTrue(validate(validator, retrieverContext, queryWrite(exact)).isEmpty());
  }

  @Test
  public void testParallelMemberWithNextIsRejected() {
    String member = "urn:li:searchTemplate:member";
    SearchTemplateProperties memberBody = body("Member", "{ \"match_all\": {} }", null);
    memberBody.setLadder(stopLadder(1, "urn:li:searchTemplate:fallback"));
    store(member, memberBody);
    SearchTemplateValidator validator = templateValidator();
    RetrieverContext retrieverContext = retrieverContext();
    assertTrue(
        validate(validator, retrieverContext, queryWrite("urn:li:searchTemplate:group", member))
            .stream()
            .anyMatch(exception -> exception.getMessage().contains("must be one query")));

    String leaf = "urn:li:searchTemplate:leaf";
    SearchTemplateProperties leafBody = body("Leaf", "{ \"match_all\": {} }", null);
    leafBody.setLadder(stopLadder(1, null));
    store(leaf, leafBody);
    assertTrue(
        validate(validator, retrieverContext, queryWrite("urn:li:searchTemplate:group", leaf))
            .isEmpty());
  }

  @Test
  public void testInheritedLadderCycleIsRejected() {
    String left = "urn:li:searchTemplate:left";
    String inherited = "urn:li:searchTemplate:inherited";
    String parent = "urn:li:searchTemplate:ladderParent";
    SearchTemplateProperties parentBody = body("Parent", "{ \"match_all\": {} }", null);
    parentBody.setLadder(stopLadder(1, left));
    store(parent, parentBody);
    store(inherited, parentOf("Inherited", parent));
    SearchTemplateProperties writing = body("Left", "{ \"match_all\": {} }", null);
    writing.setLadder(stopLadder(1, inherited));
    assertTrue(
        validate(
                templateValidator(),
                retrieverContext(),
                item(UrnUtils.getUrn(left), SYSTEM, ChangeType.UPSERT, writing))
            .stream()
            .anyMatch(exception -> exception.getMessage().contains("ladder cycle")));
  }

  private static ChangeMCP queryWrite(String urn) {
    return item(
        UrnUtils.getUrn(urn),
        SYSTEM,
        ChangeType.UPSERT,
        body("Written", "{ \"match_all\": {} }", null));
  }

  private static ChangeMCP queryWrite(String urn, String member) {
    SearchTemplateProperties group = body("Group", "{ \"match_all\": {} }", null);
    SearchTemplateLadder ladder = new SearchTemplateLadder();
    ladder.setParallel(new UrnArray(UrnUtils.getUrn(member)));
    ladder.setJoin("any");
    group.setLadder(ladder);
    return item(UrnUtils.getUrn(urn), SYSTEM, ChangeType.UPSERT, group);
  }

  private void inherit(String parent, String prefix, int count) {
    for (int i = 0; i < count; i++) {
      store(String.format("urn:li:searchTemplate:%s%03d", prefix, i), parentOf("Child", parent));
    }
  }

  private RetrieverContext pagedChildren() {
    return RetrieverContext.builder()
        .graphRetriever(GraphRetriever.EMPTY)
        .searchRetriever(fullPageScroll())
        .cachingAspectRetriever(retriever)
        .build();
  }

  private SearchRetriever fullPageScroll() {
    return (entities, filters, scrollId, count, sortCriteria, searchFlags) -> {
      String parent = parentFilter(filters);
      List<Urn> matches = new ArrayList<>();
      if (parent != null) {
        for (Map.Entry<Urn, SearchTemplateProperties> entry : stored.entrySet()) {
          SearchTemplateProperties properties = entry.getValue();
          if (properties.hasParent()
              && properties.getParent() != null
              && parent.equals(properties.getParent().toString())) {
            matches.add(entry.getKey());
          }
        }
      }
      matches.sort(Comparator.comparing(Urn::toString));
      int start = scrollId == null ? 0 : Integer.parseInt(scrollId);
      int end = Math.min(start + 100, matches.size());
      SearchEntityArray found = new SearchEntityArray();
      for (Urn urn : matches.subList(start, end)) {
        found.add(new SearchEntity().setEntity(urn));
      }
      ScrollResult result = new ScrollResult();
      result.setEntities(found);
      result.setNumEntities(matches.size());
      result.setPageSize(found.size());
      if (found.size() == 100) {
        result.setScrollId(Integer.toString(end));
      }
      return result;
    };
  }
}

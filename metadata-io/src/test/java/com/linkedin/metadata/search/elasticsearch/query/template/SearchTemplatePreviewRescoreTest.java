package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_FULLTEXT_URN;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.elasticsearch.query.v3.RenderedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.v3.SearchV3QueryBuilder;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A shadow render and a dry render attach the rescorer as a search in relevance order does, and an
 * engine-stage compile resolves each signal's field once.
 */
public class SearchTemplatePreviewRescoreTest extends SearchTemplateFixture {
  private static final String MATCH_ALL = "{ \"match_all\": {} }";
  // Three leaves; the match_all body adds one
  private static final String THREE_TERM_RESCORE =
      "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"bool\": { \"should\": ["
          + " { \"term\": { \"a\": \"1\" } }, { \"term\": { \"b\": \"2\" } },"
          + " { \"term\": { \"c\": \"3\" } } ] } } } }";

  private SimpleMeterRegistry meters;

  @BeforeMethod
  public void withMetrics() {
    meters = new SimpleMeterRegistry();
    opContext =
        opContext.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.TEST.toBuilder()
                    .metricUtils(MetricUtils.builder().registry(meters).build())
                    .build())
            .build(opContext.getSessionActorContext(), false);
  }

  /**
   * A shadow of a page search attaches the raw rescore, so one that takes the search over the leaf
   * limit fails the shadow as it would fail the search. A scrolling shadow attaches none.
   */
  @Test
  public void testAShadowCountsARescoreOverTheLeafLimitAsAFailure() {
    SearchTemplateProperties rescored = body("Fulltext", MATCH_ALL, null);
    rescored.setRescore(THREE_TERM_RESCORE);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, rescored);
    // The query alone fits under the limit, and the query with the rescore does not
    templates.setMaxLeafClauses(queryLeaves());
    SearchTemplateCoordinator coordinator = coordinator();

    coordinator.shadow(opContext, List.of(dataset()), "orders", true, false, true);
    assertNull(coordinator.lastShadowDsl());
    assertEquals(count(SearchTemplateMetrics.RENDER_FAILURE, "stage", "shadow"), 1.0);
    assertEquals(count(SearchTemplateMetrics.RENDER_FAILURE, "stage", "render"), 1.0);

    coordinator.shadow(opContext, List.of(dataset()), "orders", true, true, true);
    assertNotNull(coordinator.lastShadowDsl());
    assertEquals(count(SearchTemplateMetrics.RENDER_FAILURE, "stage", "shadow"), 1.0);
  }

  /** The dry render counts the leaves the search sends, its rescorer's included. */
  @Test
  public void testTheDryRenderCountsTheRescorerLeaves() {
    SearchTemplateProperties rescored = body("Fulltext", MATCH_ALL, null);
    rescored.setRescore(THREE_TERM_RESCORE);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, rescored);
    int queryLeaves = queryLeaves();

    SearchTemplateDryRender page =
        coordinator().preview(opContext, "orders", List.of(DATASET_ENTITY_NAME), false, null);
    assertEquals(page.clauseCount(), queryLeaves + 3);
    assertEquals(SearchTemplateJson.countLeaves(page.queryDsl()), queryLeaves);

    templates.setMaxLeafClauses(queryLeaves);
    SearchTemplateCoordinator limited = coordinator();
    assertEquals(
        limited
            .preview(opContext, "orders", List.of(DATASET_ENTITY_NAME), true, null)
            .clauseCount(),
        queryLeaves);
    assertThrows(
        SearchTemplateException.class,
        () -> limited.preview(opContext, "orders", List.of(DATASET_ENTITY_NAME), false, null));
  }

  /**
   * {@code pow(rank + owned, 2)} reads {@code rank} in two of its three terms. The structured
   * property behind it has no definition, so it is neutral, and the compile resolves and counts it
   * once.
   */
  @Test
  public void testANeutralSignalInSeveralFormulaTermsCountsOnce() {
    SearchTemplateProperties ranked = body("Fulltext", MATCH_ALL, null);
    ranked.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    ranked.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(
                        new RankingSignalArray(
                            List.of(
                                new RankingSignal()
                                    .setName("rank")
                                    .setKind(RankingSignalKind.STRUCTURED_PROPERTY)
                                    .setPropertyUrn(
                                        UrnUtils.getUrn("urn:li:structuredProperty:undefinedRank"))
                                    .setBoost(1.0)
                                    .setNormalization(
                                        new RankingNormalization()
                                            .setType(RankingNormalizationType.LINEAR_DECAY)
                                            .setScale(100.0)
                                            .setOutputMin(1.0)
                                            .setOutputMax(10.0)),
                                new RankingSignal()
                                    .setName("owned")
                                    .setKind(RankingSignalKind.FIELD_BOOLEAN)
                                    .setField("hasOwners")
                                    .setBoost(1.0)
                                    .setNormalization(
                                        new RankingNormalization()
                                            .setType(RankingNormalizationType.BOOLEAN)
                                            .setTrueValue(2.0)
                                            .setFalseValue(1.0)))))
                    .setFormula("pow(rank + owned, 2)")));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, ranked);
    templates.setMaxLeafClauses(1024);
    SearchV3QueryBuilder builder = new SearchV3QueryBuilder(loader, v3Config().getSearch(), null);
    RenderedSearchTemplate rendered =
        builder.render(
            opContext.withResolvedSearchTemplate(
                new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null)),
            List.of(dataset()),
            "orders",
            true,
            null,
            false);

    assertNotNull(rendered.engineStage());
    assertNotNull(rendered.engineStage().attach());
    assertEquals(count(SearchTemplateMetrics.NEUTRAL_SIGNAL, "reason", "noDefinition"), 1.0);
  }

  /** The leaves of the dataset query alone, read from a scroll's dry render under no real limit. */
  private int queryLeaves() {
    templates.setMaxLeafClauses(1024);
    return coordinator()
        .preview(opContext, "orders", List.of(DATASET_ENTITY_NAME), true, null)
        .clauseCount();
  }

  private SearchTemplateCoordinator coordinator() {
    return new SearchTemplateCoordinator(
        v3Config(),
        null,
        loader,
        ForkJoinPool.commonPool(),
        SearchTemplateComponentRegistry.empty(),
        SearchTemplateGates.none());
  }

  private EntitySpec dataset() {
    return registry.getEntitySpec(DATASET_ENTITY_NAME);
  }

  private double count(String name, String... tags) {
    Counter counter = meters.find(name).tags(tags).counter();
    return counter == null ? 0 : counter.count();
  }
}

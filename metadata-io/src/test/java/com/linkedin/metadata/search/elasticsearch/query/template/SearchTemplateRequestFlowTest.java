package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_FULLTEXT_URN;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_LIST_BY_URN_URN;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_LIST_URN;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_SEARCH_URN;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_STRUCTURED_URN;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.SessionActorIdentity;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.domain.Domains;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.TestEntitySpecBuilder;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.ExactMatchConfiguration;
import com.linkedin.metadata.config.search.PartialConfiguration;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.WordGramConfiguration;
import com.linkedin.metadata.config.search.custom.CustomSearchConfiguration;
import com.linkedin.metadata.config.search.custom.FieldConfiguration;
import com.linkedin.metadata.config.search.custom.HighlightFields;
import com.linkedin.metadata.config.search.custom.SearchFields;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ExplainMatch;
import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFieldModel;
import com.linkedin.metadata.search.elasticsearch.query.ESSearchDAO;
import com.linkedin.metadata.search.elasticsearch.query.MatchedFieldSourceRequests;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.request.AggregationQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.request.PreparedSearchRequest;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchHitMatches;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchRequestHandler;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchTemplateRequestApplier;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.HighlightCarry;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.StageMatchedFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.V3SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.v3.RenderedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.v3.SearchV3QueryBuilder;
import com.linkedin.metadata.search.utils.SearchUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.PolicyMatchCondition;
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
import com.linkedin.search.template.SearchTemplateComponentMode;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateSearchType;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.core.CountRequest;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.testng.annotations.Test;

public class SearchTemplateRequestFlowTest extends SearchTemplateFixture {
  @Test
  public void testBoundTemplateKeepsItsFulltextSelectionThroughFlagDefaults() {
    installShippedRoutes();
    ElasticSearchConfiguration elastic = v3Config();
    elastic.getSearch().getV3().setTemplates(templates);
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());

    OperationContext unset =
        opContext.withSearchFlags(flags -> new SearchFlags()).withSearchSurface(null);
    OperationContext structured =
        coordinator.bind(unset, "orders", false, List.of(DATASET_ENTITY_NAME));
    assertFalse(structured.getSearchContext().getSearchFlags().isFulltext());
    assertFalse(
        SearchUtils.applyDefaultSearchFlags(
                structured.getSearchContext().getSearchFlags(),
                "orders",
                new SearchFlags().setFulltext(true))
            .isFulltext());

    OperationContext fulltext =
        coordinator.bind(opContext, "orders", false, List.of(DATASET_ENTITY_NAME));
    assertTrue(fulltext.getSearchContext().getSearchFlags().isFulltext());
  }

  @Test
  public void testTemplateQueryCannotBypassSoftDeleteFilter() {
    SearchTemplateProperties properties =
        body("Fulltext", "{ \"term\": { \"removed\": true } }", null);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, properties);
    ElasticSearchConfiguration elastic = v3Config();
    elastic.getSearch().getV3().setTemplates(templates);
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));

    SearchRequestHandler handler =
        SearchRequestHandler.getBuilder(
            opContext,
            TestEntitySpecBuilder.getSpec(),
            elastic,
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG);
    String hidden =
        handler
            .getSearchRequest(opContext, "orders", null, null, 0, 10, List.of())
            .source()
            .query()
            .toString();
    assertTrue(hidden.contains("\"value\" : true"), hidden);
    assertTrue(hidden.contains("\"must_not\""), hidden);
    assertEquals(occurrences(hidden, "\"removed\""), 2);

    OperationContext includingDeleted =
        opContext.withSearchFlags(flags -> flags.setIncludeSoftDeleted(true));
    String visible =
        handler
            .getSearchRequest(includingDeleted, "orders", null, null, 0, 10, List.of())
            .source()
            .query()
            .toString();
    assertEquals(occurrences(visible, "\"removed\""), 1);
  }

  /**
   * A child of a ranked parent inherits its engine stage, and its own sort replaces it, as a caller
   * sort does: the engines reject any sort but the score beside a rescore. A sort by the score
   * alone keeps relevance order, so it keeps the engine stage, as a caller's does. Without a sort
   * the child's request carries the rescorer.
   */
  @Test
  public void testOwnSortReplacesAnInheritedEngineStage() {
    SearchTemplateFixtures.readShipped().forEach(this::store);
    SearchTemplateProperties ranked =
        SearchTemplateFixtures.readShipped().get(SEARCH_TEMPLATE_FULLTEXT_URN);
    ranked.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    ranked.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(
                        new RankingSignalArray(
                            List.of(
                                new RankingSignal()
                                    .setName("nameMatch")
                                    .setKind(RankingSignalKind.NAME_MATCH)
                                    .setBoost(1.0)
                                    .setNormalization(
                                        new RankingNormalization()
                                            .setType(RankingNormalizationType.BOOLEAN)
                                            .setTrueValue(2.0)
                                            .setFalseValue(1.0)))))));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, ranked);
    String sortedUrn = "urn:li:searchTemplate:sortedChild";
    String rankedUrn = "urn:li:searchTemplate:rankedChild";
    SearchTemplateProperties sorted = parentOf("Sorted", SEARCH_TEMPLATE_FULLTEXT_URN);
    sorted.setSort("[{ \"urn\": { \"order\": \"asc\" } }]");
    store(sortedUrn, sorted);
    store(rankedUrn, parentOf("Ranked", SEARCH_TEMPLATE_FULLTEXT_URN));
    String scoreSortedUrn = "urn:li:searchTemplate:scoreSortedChild";
    SearchTemplateProperties scoreSorted = parentOf("Score sorted", SEARCH_TEMPLATE_FULLTEXT_URN);
    scoreSorted.setSort("[{ \"_score\": \"desc\" }]");
    store(scoreSortedUrn, scoreSorted);
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    Map<String, SearchRequest> requests = new HashMap<>();
    for (String urn : List.of(sortedUrn, rankedUrn, scoreSortedUrn)) {
      OperationContext searching =
          opContext.withSearchFlags(
              flags -> flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(urn)));
      requests.put(
          urn,
          SearchRequestHandler.getBuilder(
                  searching,
                  TestEntitySpecBuilder.getSpec(),
                  elastic,
                  null,
                  QueryFilterRewriteChain.EMPTY,
                  TEST_SEARCH_SERVICE_CONFIG)
              .getSearchRequest(searching, "customer orders", null, null, 0, 10, List.of()));
    }
    SearchRequest sortedRequest = requests.get(sortedUrn);
    assertTrue(
        sortedRequest.source().rescores() == null || sortedRequest.source().rescores().isEmpty());
    assertTrue(
        sortedRequest.source().sorts().stream()
            .anyMatch(
                sort ->
                    sort instanceof FieldSortBuilder field && "urn".equals(field.getFieldName())));
    SearchRequest rankedRequest = requests.get(rankedUrn);
    assertEquals(rankedRequest.source().rescores().size(), 1);
    assertEquals(rankedRequest.source().sorts().size(), 1);
    assertTrue(rankedRequest.source().sorts().get(0) instanceof ScoreSortBuilder);
    SearchRequest scoreSortedRequest = requests.get(scoreSortedUrn);
    assertEquals(scoreSortedRequest.source().rescores().size(), 1);
    assertEquals(scoreSortedRequest.source().sorts().size(), 1);
    assertTrue(scoreSortedRequest.source().sorts().get(0) instanceof ScoreSortBuilder);
  }

  /**
   * The engine stage counts toward the leaf limit only on a request that attaches it. Under a limit
   * the query alone fits and the query with the engine stage does not, a caller-sorted search and a
   * count run, and a search in relevance order fails.
   */
  @Test
  public void testEngineStageCountsTowardTheLeafLimitOnlyWhereItIsAttached() {
    SearchTemplateProperties ranked = body("Fulltext", "{ \"match_all\": {} }", null);
    ranked.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    ranked.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(
                        new RankingSignalArray(
                            List.of(flag("hasOwners"), flag("hasDomain"), flag("deprecated"))))));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, ranked);
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(coordinator(elastic));
    SearchRequest unlimited = pageRequest(elastic, "orders", null, 0, 10, List.of());
    int engineStageLeaves =
        SearchTemplateJson.countLeaves(
            ((QueryRescorerBuilder) unlimited.source().rescores().get(0))
                .getRescoreQuery()
                .toString());

    // The match_all body is one leaf, fewer than the engine stage adds
    templates.setMaxLeafClauses(engineStageLeaves);
    ElasticSearchConfiguration limited = v3Config();
    useRuntime(coordinator(limited));
    SearchRequest sorted =
        pageRequest(
            limited,
            "orders",
            List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
            0,
            10,
            List.of());
    assertTrue(sorted.source().rescores() == null || sorted.source().rescores().isEmpty());
    SearchRequest count = pageRequest(limited, "orders", null, 0, 0, List.of());
    assertTrue(count.source().rescores() == null || count.source().rescores().isEmpty());
    assertThrows(
        SearchTemplateException.class,
        () -> pageRequest(limited, "orders", null, 0, 10, List.of()));
  }

  /** A raw rescore, like the engine stage, counts toward the leaf limit only where it is sent. */
  @Test
  public void testRawRescoreCountsTowardTheLeafLimitOnlyWhereItIsAttached() {
    SearchTemplateProperties rescored = body("Fulltext", "{ \"match_all\": {} }", null);
    rescored.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"bool\": { \"should\": ["
            + " { \"term\": { \"a\": \"1\" } }, { \"term\": { \"b\": \"2\" } },"
            + " { \"term\": { \"c\": \"3\" } } ] } } } }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, rescored);
    // The match_all body is one leaf; the rescore adds three
    templates.setMaxLeafClauses(2);
    ElasticSearchConfiguration limited = v3Config();
    useRuntime(coordinator(limited));

    SearchRequest sorted =
        pageRequest(
            limited,
            "orders",
            List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
            0,
            10,
            List.of());
    assertTrue(sorted.source().rescores() == null || sorted.source().rescores().isEmpty());
    SearchRequest count = pageRequest(limited, "orders", null, 0, 0, List.of());
    assertTrue(count.source().rescores() == null || count.source().rescores().isEmpty());
    assertThrows(
        SearchTemplateException.class,
        () -> pageRequest(limited, "orders", null, 0, 10, List.of()));
  }

  /**
   * A rescored request's preference names the search, not the page: every page, sort and facet
   * choice of one search reaches the same shard copies, so ties keep one order across its pages,
   * while another query or another search context spreads across the copies.
   */
  @Test
  public void testRescorePreferenceFollowsTheSearchAndNotThePage() {
    SearchTemplateProperties rescored = body("Fulltext", "{ \"match_all\": {} }", null);
    rescored.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} }, \"query_weight\": 1.0, \"rescore_query_weight\": 1.0 } }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, rescored);
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(coordinator(elastic));
    String first = pageRequest(elastic, "customer orders", null, 0, 10, List.of()).preference();
    assertNotNull(first);
    assertFalse(first.startsWith("_"));
    assertEquals(
        pageRequest(elastic, "customer orders", null, 10, 10, List.of("platform")).preference(),
        first);
    assertEquals(
        pageRequest(
                elastic,
                "customer orders",
                List.of(new SortCriterion().setField("_score").setOrder(SortOrder.DESCENDING)),
                20,
                5,
                List.of())
            .preference(),
        first);
    assertNotEquals(
        pageRequest(elastic, "customer invoices", null, 0, 10, List.of()).preference(), first);

    OperationContext otherContext = opContext.withSearchFlags(flags -> flags.setMaxAggValues(5));
    assertNotEquals(otherContext.getSearchContextId(), opContext.getSearchContextId());
    String other =
        SearchRequestHandler.getBuilder(
                otherContext,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(otherContext, "customer orders", null, null, 0, 10, List.of())
            .preference();
    assertNotEquals(other, first);
  }

  /**
   * Only a request that attaches a rescore names a preference: a scroll, a scroll over a point in
   * time, and a count attach none, so they keep adaptive replica selection. Another filter is
   * another search, so it spreads across the copies.
   */
  @Test
  public void testRescorePreferenceOnlyOnARescoredSearchAndFollowsTheFilter() {
    SearchTemplateProperties rescored = body("Fulltext", "{ \"match_all\": {} }", null);
    rescored.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} }, \"query_weight\": 1.0, \"rescore_query_weight\": 1.0 } }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, rescored);
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(coordinator(elastic));
    SearchRequestHandler handler =
        SearchRequestHandler.getBuilder(
            opContext,
            TestEntitySpecBuilder.getSpec(),
            elastic,
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG);

    SearchRequest scroll =
        handler.getSearchRequest(
            opContext, "customer orders", null, null, null, null, null, 10, List.of());
    assertTrue(scroll.source().rescores() == null || scroll.source().rescores().isEmpty());
    assertNull(scroll.preference());
    SearchRequest pit =
        handler.getSearchRequest(
            opContext, "customer orders", null, null, null, "pit-id", "5m", 10, List.of());
    assertNotNull(pit.source().pointInTimeBuilder());
    assertNull(pit.preference());
    assertNull(pageRequest(elastic, "customer orders", null, 0, 0, List.of()).preference());

    String unfiltered =
        pageRequest(elastic, "customer orders", null, 0, 10, List.of()).preference();
    String first =
        handler
            .getSearchRequest(
                opContext,
                "customer orders",
                urnFilter("urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)"),
                null,
                0,
                10,
                List.of())
            .preference();
    String second =
        handler
            .getSearchRequest(
                opContext,
                "customer orders",
                urnFilter("urn:li:dataset:(urn:li:dataPlatform:hive,invoices,PROD)"),
                null,
                0,
                10,
                List.of())
            .preference();
    assertNotNull(first);
    assertNotEquals(first, unfiltered);
    assertNotEquals(first, second);
  }

  @Nonnull
  private static Filter urnFilter(@Nonnull String urn) {
    return new Filter()
        .setOr(
            new ConjunctiveCriterionArray(
                CriterionUtils.buildConjunctiveCriterion(
                    CriterionUtils.buildCriterion("urn", Condition.EQUAL, urn))));
  }

  @Nonnull
  private SearchTemplateCoordinator coordinator(@Nonnull ElasticSearchConfiguration elastic) {
    return new SearchTemplateCoordinator(
        elastic,
        null,
        loader,
        ForkJoinPool.commonPool(),
        SearchTemplateComponentRegistry.empty(),
        SearchTemplateGates.none());
  }

  /** One page of a fulltext search through the template handler. */
  @Nonnull
  private SearchRequest pageRequest(
      @Nonnull ElasticSearchConfiguration elastic,
      @Nonnull String query,
      @Nullable List<SortCriterion> sort,
      int from,
      int size,
      @Nonnull List<String> facets) {
    return SearchRequestHandler.getBuilder(
            opContext,
            TestEntitySpecBuilder.getSpec(),
            elastic,
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG)
        .getSearchRequest(opContext, query, null, sort, from, size, facets);
  }

  /** A {@code FIELD_BOOLEAN} engine-stage signal on {@code field}. */
  @Nonnull
  private static RankingSignal flag(@Nonnull String field) {
    return new RankingSignal()
        .setName(field)
        .setKind(RankingSignalKind.FIELD_BOOLEAN)
        .setField(field)
        .setBoost(1.0)
        .setNormalization(
            new RankingNormalization()
                .setType(RankingNormalizationType.BOOLEAN)
                .setTrueValue(2.0)
                .setFalseValue(1.0));
  }

  @Test
  public void testSearchRequestKeepsSystemFiltersHighlightingAndTemplateSections() {
    SearchTemplateProperties properties = body("Fulltext", "{ \"match_all\": {} }", null);
    properties.setAggregations(
        "{ \"platform\": { \"terms\": { \"field\": \"platform.keyword\", \"size\": 20 } }, \"_entityType\": { \"terms\": { \"field\": \"_entityType\", \"size\": 1 } } }");
    properties.setSort("[ { \"name\": { \"order\": \"asc\" } } ]");
    properties.setFunctionScore(
        "{ \"functions\": [], \"score_mode\": \"multiply\", \"boost_mode\": \"multiply\" }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, properties);

    ElasticSearchConfiguration elastic = v3Config();
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    useRuntime(coordinator);
    OperationContext searching =
        opContext.withSearchFlags(
            flags ->
                flags.setFulltext(true).setSkipAggregates(false).setIncludeDefaultFacets(true));
    SearchRequest request =
        SearchRequestHandler.getBuilder(
                searching,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(
                searching,
                "customer orders",
                null,
                null,
                0,
                10,
                List.of("platform", "_entityType"));
    String query = request.source().query().toString();
    assertTrue(query.contains("match_all"), query);
    assertTrue(query.contains("removed"), query);
    // This template names no highlight fields. An empty highlighter is omitted.
    assertNull(request.source().highlighter());
    List<String> aggregationNames =
        request.source().aggregations().getAggregatorFactories().stream()
            .map(aggregation -> aggregation.getName())
            .collect(Collectors.toList());
    assertEquals(aggregationNames.stream().filter("platform"::equals).count(), 1);
    assertEquals(aggregationNames.stream().filter("_entityType"::equals).count(), 1);
    assertTrue(request.source().rescores() == null || request.source().rescores().isEmpty());
    assertTrue(
        request.source().sorts().stream()
            .anyMatch(
                sort ->
                    sort instanceof FieldSortBuilder field && "name".equals(field.getFieldName())));
    assertTrue(
        request.source().sorts().stream()
            .anyMatch(
                sort ->
                    sort instanceof FieldSortBuilder field && "urn".equals(field.getFieldName())));

    SearchTemplateProperties rescored = body("Fulltext", "{ \"match_all\": {} }", null);
    rescored.setAggregations(
        "{ \"platform\": { \"terms\": { \"field\": \"platform.keyword\", \"size\": 20 } } }");
    rescored.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} }, \"query_weight\": 1.0, \"rescore_query_weight\": 1.0 } }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, rescored);
    expire();
    SearchRequest rescoredRequest =
        SearchRequestHandler.getBuilder(
                searching,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(searching, "customer orders", null, null, 0, 10, List.of());
    assertFalse(rescoredRequest.source().rescores().isEmpty());
    SearchRequest scoreSort =
        SearchRequestHandler.getBuilder(
                searching,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(
                searching,
                "customer orders",
                null,
                List.of(new SortCriterion().setField("_score").setOrder(SortOrder.DESCENDING)),
                0,
                10,
                List.of());
    assertFalse(scoreSort.source().rescores().isEmpty());
    assertEquals(scoreSort.source().sorts().size(), 1);
    assertTrue(scoreSort.source().sorts().get(0) instanceof ScoreSortBuilder);
    assertEquals(
        ((ScoreSortBuilder) scoreSort.source().sorts().get(0)).order(),
        org.opensearch.search.sort.SortOrder.DESC);
    assertNotNull(scoreSort.preference());
    // The engines reject any sort beside a rescore except _score alone, so no urn tie-break. A
    // preference per search keeps tied scores in one order across its pages instead.
    assertEquals(rescoredRequest.source().sorts().size(), 1);
    assertTrue(rescoredRequest.source().sorts().get(0) instanceof ScoreSortBuilder);
    assertEquals(
        ((ScoreSortBuilder) rescoredRequest.source().sorts().get(0)).order(),
        org.opensearch.search.sort.SortOrder.DESC);
    assertNotNull(rescoredRequest.preference());
    assertFalse(rescoredRequest.preference().startsWith("_"));
    SearchRequest countOnly =
        SearchRequestHandler.getBuilder(
                searching,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(searching, "customer orders", null, null, 0, 0, List.of("platform"));
    assertNull(countOnly.source().highlighter());
    assertTrue(countOnly.source().rescores() == null || countOnly.source().rescores().isEmpty());
    assertTrue(
        countOnly.source().aggregations().getAggregatorFactories().stream()
            .anyMatch(aggregation -> "platform".equals(aggregation.getName())));

    SearchRequest callerSort =
        SearchRequestHandler.getBuilder(
                searching,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(
                searching,
                "customer orders",
                null,
                List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
                0,
                10,
                List.of());
    assertFalse(
        callerSort.source().sorts().stream()
            .anyMatch(
                sort ->
                    sort instanceof FieldSortBuilder field && "name".equals(field.getFieldName())));
    assertTrue(callerSort.source().rescores() == null || callerSort.source().rescores().isEmpty());

    OperationContext skipAggregates =
        searching.withSearchFlags(flags -> flags.setSkipAggregates(true));
    SearchRequest skipped =
        SearchRequestHandler.getBuilder(
                skipAggregates,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(
                skipAggregates, "customer orders", null, null, 0, 10, List.of("platform"));
    assertTrue(skipped.source().aggregations() == null);

    OperationContext callerFacetsOnly =
        searching.withSearchFlags(flags -> flags.setIncludeDefaultFacets(false));
    SearchRequest callerOnly =
        SearchRequestHandler.getBuilder(
                callerFacetsOnly,
                TestEntitySpecBuilder.getSpec(),
                elastic,
                null,
                QueryFilterRewriteChain.EMPTY,
                TEST_SEARCH_SERVICE_CONFIG)
            .getSearchRequest(
                callerFacetsOnly,
                "customer orders",
                null,
                null,
                0,
                10,
                List.of("textFieldOverride"));
    List<String> callerNames =
        callerOnly.source().aggregations().getAggregatorFactories().stream()
            .map(aggregation -> aggregation.getName())
            .collect(Collectors.toList());
    assertEquals(callerNames, List.of("textFieldOverride"));
  }

  @Test
  public void testFieldConfigurationAndCustomHighlights() {
    String removed = "description";
    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", FULLTEXT_QUERY, null));
    CustomSearchConfiguration custom =
        CustomSearchConfiguration.builder()
            .fieldConfigurations(
                Map.of(
                    "narrow",
                    FieldConfiguration.builder()
                        .searchFields(SearchFields.builder().remove(List.of(removed)).build())
                        .highlightFields(HighlightFields.builder().remove(List.of(removed)).build())
                        .build()))
            .build();
    SearchTemplateRenderer renderer =
        new SearchTemplateRenderer(loader, new SearchConfiguration(), custom);
    OperationContext labeled =
        opContext
            .withSearchFlags(flags -> flags.setFulltext(true).setFieldConfiguration("narrow"))
            .withResolvedSearchTemplate(
                new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    String rendered =
        renderer
            .render(labeled, List.of(TestEntitySpecBuilder.getSpec()), "orders", true)
            .toString();
    // A fieldConfiguration flag names a custom-search label. Template queries do not read it.
    OperationContext unlabeled =
        opContext
            .withSearchFlags(flags -> flags.setFulltext(true))
            .withResolvedSearchTemplate(
                new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    assertEquals(
        rendered,
        renderer
            .render(unlabeled, List.of(TestEntitySpecBuilder.getSpec()), "orders", true)
            .toString());
    assertTrue(
        labeled.getSearchContext().getResolvedSearchTemplate().getHighlightFields().isEmpty());

    OperationContext customHighlights =
        labeled.withSearchFlags(
            flags -> flags.setCustomHighlightingFields(new StringArray("customHighlight")));
    assertEquals(
        new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
            .render(
                customHighlights,
                List.of(TestEntitySpecBuilder.getSpec()),
                "orders",
                true,
                null,
                false)
            .highlights(),
        List.of("customHighlight"));
  }

  @Test
  public void testV3KeywordReadOffIgnoresInstalledTemplates() {
    store(
        SEARCH_TEMPLATE_FULLTEXT_URN,
        body("Fulltext", "{ \"term\": { \"name\": \"from-template\" } }", null));
    ElasticSearchConfiguration elastic = v3Config();
    elastic.getEntityIndex().getV3().setKeywordReadEnabled(false);
    EntityIndexVersionConfiguration v2 = new EntityIndexVersionConfiguration();
    v2.setEnabled(true);
    elastic.getEntityIndex().setV2(v2);
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    SearchConfiguration search = new SearchConfiguration();
    search.setPartial(new PartialConfiguration());
    search.setExactMatch(new ExactMatchConfiguration());
    search.setWordGram(new WordGramConfiguration());
    String rendered =
        new SearchQueryBuilder(search, null)
            .buildQuery(opContext, List.of(TestEntitySpecBuilder.getSpec()), "orders", true)
            .toString();
    assertFalse(rendered.contains("from-template"), rendered);
  }

  @Test
  public void testBindReplacesThePreviousResolution() {
    SearchTemplateProperties fulltext = body("Fulltext", FULLTEXT_QUERY, null);
    fulltext.setRoutes(routes(route("^\\*?$", SEARCH_TEMPLATE_LIST_URN)));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, fulltext);
    store(SEARCH_TEMPLATE_LIST_URN, body("List", "{ \"match_all\": {} }", LIST_SCORE));
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            v3Config(),
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    OperationContext first = coordinator.bind(opContext, "customer orders");
    OperationContext second = coordinator.bind(first, "*");
    assertEquals(
        first.getSearchContext().getResolvedSearchTemplate().getUrn(),
        SEARCH_TEMPLATE_FULLTEXT_URN);
    assertEquals(
        second.getSearchContext().getResolvedSearchTemplate().getUrn(), SEARCH_TEMPLATE_LIST_URN);
    assertNull(second.getSearchContext().getSearchFlags().getSearchTemplate());
  }

  @Test
  public void testStampHookWritesApiVersionAndTheMergeStaysCached() {
    Urn custom = UrnUtils.getUrn("urn:li:searchTemplate:custom");
    SearchTemplateProperties properties = body("Custom", "{ \"match_all\": {} }", null);
    ChangeMCP change =
        ChangeItemImpl.builder()
            .urn(custom)
            .aspectName(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(properties)
            .auditStamp(new AuditStamp().setTime(5L).setActor(SYSTEM))
            .build(retriever);
    new SearchTemplateStampHook()
        .setConfig(
            pluginConfig(
                SearchTemplateStampHook.class.getName(),
                List.of("CREATE", "UPSERT", "UPDATE", "PATCH", "RESTATE")))
        .writeMutation(opContext, List.of(change), retrieverContext())
        .count();
    assertEquals(properties.getApiVersion().intValue(), SearchTemplateCapabilities.API_VERSION);

    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", "{ \"match_all\": {} }", null));
    assertTrue(
        loader.load(opContext, SEARCH_TEMPLATE_FULLTEXT_URN).getQuery().contains("match_all"));
    store(
        SEARCH_TEMPLATE_FULLTEXT_URN,
        body("Fulltext", "{ \"term\": { \"name\": \"next\" } }", null));
    assertTrue(
        loader.load(opContext, SEARCH_TEMPLATE_FULLTEXT_URN).getQuery().contains("match_all"));
  }

  @Test
  public void testViewerPlaceholderAndQueryByDefaultFields() {
    SearchTemplateProperties viewed =
        body("Viewed", "{ \"term\": { \"urn\": \"{{viewerUrn}}\" } }", null);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, viewed);
    ElasticSearchConfiguration elastic = v3Config();
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    OperationContext bound = coordinator.bind(opContext, "customer orders");
    String key = bound.getSearchContext().getResolvedSearchTemplate().cacheKeyComponent();
    assertTrue(key.contains("@viewer=" + opContext.getSessionActorContext().getActorUrn()));
    String rendered =
        new SearchTemplateRenderer(loader, new SearchConfiguration(), null)
            .render(bound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true)
            .toString();
    assertTrue(rendered.contains(opContext.getSessionActorContext().getActorUrn().toString()));

    SearchTemplateProperties plain = body("Fulltext", FULLTEXT_QUERY, null);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, plain);
    expire();
    OperationContext plainBound = coordinator.bind(opContext, "customer orders");
    assertFalse(
        plainBound
            .getSearchContext()
            .getResolvedSearchTemplate()
            .cacheKeyComponent()
            .contains("@viewer="));
    List<String> expected =
        SearchTemplateFields.analyzedFields(
            new V3SearchQueryBuilder(elastic.getSearch(), null)
                .searchedFieldConfigs(opContext, List.of(TestEntitySpecBuilder.getSpec())));
    String fields =
        new SearchTemplateRenderer(loader, new SearchConfiguration(), null)
            .render(plainBound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true)
            .toString();
    for (String field : expected) {
      assertTrue(fields.contains(field), field);
    }
    assertFalse(fields.contains("textFieldOverride^1.0"), fields);
  }

  @Test
  public void testDomainsJsonIsInjectedAndCannotBeSpoofed() {
    SearchTemplateProperties scored = body("Fulltext", FULLTEXT_QUERY, null);
    SearchTemplateBoost boost = new SearchTemplateBoost();
    boost.setField("domains");
    boost.setValues(SearchTemplateViewer.DOMAIN_LIST);
    boost.setWeight(1.5);
    scored.setBoosts(new SearchTemplateBoostArray(boost));
    scored.setParameters(
        new StringMap(Map.of(SearchTemplateViewer.DOMAIN_LIST, "[\"urn:li:domain:spoof\"]")));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, scored);
    ElasticSearchConfiguration elastic = v3Config();
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    OperationContext bound = coordinator.bind(opContext, "customer orders");
    assertTrue(
        bound
            .getSearchContext()
            .getResolvedSearchTemplate()
            .cacheKeyComponent()
            .contains("@domains=[]"));
    String rendered =
        new SearchTemplateRenderer(loader, new SearchConfiguration(), null)
            .render(bound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true)
            .toString();
    assertFalse(rendered.contains("spoof"));
    assertFalse(rendered.contains("1.5"));
    String weighted =
        SearchTemplateJson.wrapFunctionScore(
                QueryBuilders.matchAllQuery(),
                null,
                List.of(
                    new SearchTemplateJson.TermsBoost(
                        "domains", List.of("urn:li:domain:finance"), 1.5)),
                SearchTemplateJson.FunctionScoreTail.none())
            .toString();
    assertTrue(weighted.contains("1.5"));
    assertTrue(weighted.contains("urn:li:domain:finance"));
    assertTrue(weighted.contains("terms"));

    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", FULLTEXT_QUERY, null));
    expire();
    OperationContext plain = coordinator.bind(opContext, "customer orders");
    assertFalse(
        plain
            .getSearchContext()
            .getResolvedSearchTemplate()
            .cacheKeyComponent()
            .contains("@domains="));
  }

  @Test
  public void testViewerDomainBoostChangesRenderedListAndCacheIdentity() {
    Urn finance = UrnUtils.getUrn("urn:li:domain:finance");
    when(retriever.getLatestAspectObject(any(), eq(USER), eq("domains")))
        .thenReturn(new Aspect(new Domains().setDomains(new UrnArray(finance)).data()));

    SearchTemplateProperties scored = body("List", "{ \"match_all\": {} }", null);
    SearchTemplateBoost boost = new SearchTemplateBoost();
    boost.setField("domains_urn");
    boost.setValues(SearchTemplateViewer.DOMAINS);
    boost.setWeight(1.25);
    scored.setBoosts(new SearchTemplateBoostArray(boost));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, scored);

    OperationContext financeViewer =
        opContext.asSession(
            RequestContext.TEST,
            Authorizer.EMPTY,
            new Authentication(new Actor(ActorType.USER, USER.getId()), ""));
    Urn other = UrnUtils.getUrn("urn:li:corpuser:other");
    OperationContext otherViewer =
        opContext.asSession(
            RequestContext.TEST,
            Authorizer.EMPTY,
            new Authentication(new Actor(ActorType.USER, other.getId()), ""));
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            v3Config(),
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    OperationContext financeBound = coordinator.bind(financeViewer, "customer orders");
    OperationContext otherBound = coordinator.bind(otherViewer, "customer orders");

    String financeKey =
        financeBound.getSearchContext().getResolvedSearchTemplate().cacheKeyComponent();
    String otherKey = otherBound.getSearchContext().getResolvedSearchTemplate().cacheKeyComponent();
    assertTrue(financeKey.contains("@domains=[\"urn:li:domain:finance\"]"), financeKey);
    assertTrue(otherKey.contains("@domains=[]"), otherKey);
    assertFalse(financeKey.equals(otherKey));

    SearchTemplateRenderer renderer =
        new SearchTemplateRenderer(loader, new SearchConfiguration(), null);
    String financeQuery =
        renderer
            .render(financeBound, List.of(TestEntitySpecBuilder.getSpec()), "customer orders", true)
            .toString();
    String otherQuery =
        renderer
            .render(otherBound, List.of(TestEntitySpecBuilder.getSpec()), "customer orders", true)
            .toString();
    assertTrue(financeQuery.contains("domains_urn"), financeQuery);
    assertTrue(financeQuery.contains("urn:li:domain:finance"), financeQuery);
    assertTrue(financeQuery.contains("1.25"), financeQuery);
    assertFalse(otherQuery.contains("1.25"), otherQuery);
  }

  @Test
  public void testShippedListRendersViewerOwnerAndGroupBoosts() {
    installShippedRoutes();
    Map<String, Object> searchLight = new HashMap<>();
    searchLight.put("default", "urn:li:searchTemplate:searchLight");
    templates.setSurfaces(
        Map.of(SearchTemplateSurfaces.SEARCH_ENTITIES, Map.of("fulltext", searchLight)));
    Urn team = UrnUtils.getUrn("urn:li:corpGroup:rankTeam");
    Authorizer authorizer =
        new Authorizer() {
          @Override
          public Optional<SessionActorIdentity> resolveSessionActorIdentity(Urn actorUrn) {
            return Optional.of(new SessionActorIdentity(actorUrn, List.of(team), Set.of()));
          }

          @Override
          public List<Urn> getActorGroups(Urn actorUrn) {
            return List.of(team);
          }
        };
    OperationContext viewer =
        OperationContext.asSession(
                opContext,
                RequestContext.TEST,
                authorizer,
                new Authentication(new Actor(ActorType.USER, USER.getId()), ""),
                false)
            .withSearchFlags(flags -> flags.setFulltext(true))
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES);
    for (String templateUrn : SearchTemplateBootstrap.urns()) {
      store(templateUrn, SearchTemplateBootstrap.get(templateUrn));
    }
    SearchTemplateLoader storage = new SearchTemplateLoader(0, SearchTemplateSource.STORAGE);
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            v3Config(),
            null,
            storage,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    OperationContext bound = coordinator.bind(viewer, "*");
    assertEquals(
        bound.getSearchContext().getResolvedSearchTemplate().getUrn(), SEARCH_TEMPLATE_LIST_URN);
    MergedSearchTemplate list = storage.load(bound, SEARCH_TEMPLATE_LIST_URN);
    assertNotNull(list.getFunctionScore());
    assertFalse(list.isClasspathBridge());
    assertNotNull(list.getBoosts());
    String rendered =
        new SearchTemplateRenderer(storage, new SearchConfiguration(), null)
            .render(bound, List.of(TestEntitySpecBuilder.getSpec()), "*", true)
            .toString();

    assertTrue(rendered.contains(USER.toString()), rendered);
    assertTrue(rendered.contains(team.toString()), rendered);
    assertTrue(rendered.contains("owners_urn"), rendered);
    String key = bound.getSearchContext().getResolvedSearchTemplate().cacheKeyComponent();
    assertTrue(key.contains("@viewer=" + USER), key);
    assertTrue(key.contains("@groups=[\"" + team + "\"]"), key);
  }

  @Test
  public void testDomainListFromPoliciesKeepsSeeds() {
    Urn finance = UrnUtils.getUrn("urn:li:domain:finance");
    Urn child = UrnUtils.getUrn("urn:li:domain:payments");
    Set<Urn> urns =
        SearchTemplateViewer.domainUrnsFromPolicies(
            List.of(
                domainPolicy(
                    PoliciesConfig.ACTIVE_POLICY_STATE,
                    PolicyMatchCondition.EQUALS,
                    finance.toString(),
                    "urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"),
                domainPolicy(
                    PoliciesConfig.ACTIVE_POLICY_STATE,
                    PolicyMatchCondition.NOT_EQUALS,
                    "urn:li:domain:other"),
                domainPolicy(
                    PoliciesConfig.ACTIVE_POLICY_STATE,
                    PolicyMatchCondition.STARTS_WITH,
                    "urn:li:domain:fin"),
                domainPolicy(
                    PoliciesConfig.INACTIVE_POLICY_STATE,
                    PolicyMatchCondition.EQUALS,
                    "urn:li:domain:closed"),
                new DataHubPolicyInfo()
                    .setDisplayName("all")
                    .setDescription("all")
                    .setType("METADATA")
                    .setState(PoliciesConfig.ACTIVE_POLICY_STATE)
                    .setPrivileges(new StringArray("VIEW_ENTITY_PAGE"))
                    .setActors(new DataHubActorFilter())));
    assertEquals(urns, Set.of(finance));
    Set<Urn> expanded = SearchTemplateViewer.includeSeeds(Set.of(finance), seed -> Set.of(child));
    assertTrue(expanded.contains(finance));
    assertTrue(expanded.contains(child));
  }

  @Test
  public void testAggregateAndBrowseSurfacesResolveCompleteQueries() {
    SearchTemplateConfiguration previous = templates;
    SearchTemplateConfiguration shipped = new SearchTemplateConfiguration();
    shipped.setEnabled(true);
    SearchTemplateFixtures.setShippedLimits(shipped);
    Map<String, Object> search = new HashMap<>();
    search.put("default", SEARCH_TEMPLATE_SEARCH_URN);
    Map<String, Object> structured = new HashMap<>();
    structured.put("default", SEARCH_TEMPLATE_STRUCTURED_URN);
    shipped.setDefaults(Map.of("fulltext", search, "structured", structured));
    shipped.setSurfaces(
        Map.of(
            SearchTemplateSurfaces.AGGREGATE_ENTITIES,
            Map.of("fulltext", search),
            SearchTemplateSurfaces.SCROLL_ENTITIES,
            Map.of("fulltext", search)));
    templates = shipped;
    try {
      ElasticSearchConfiguration elastic = v3Config();
      SearchTemplateLoader classpath = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
      useRuntime(
          new SearchTemplateCoordinator(
              elastic,
              null,
              classpath,
              ForkJoinPool.commonPool(),
              SearchTemplateComponentRegistry.empty(),
              SearchTemplateGates.none()));

      OperationContext aggregate =
          opContext.withSearchSurface(SearchTemplateSurfaces.AGGREGATE_ENTITIES);
      assertEquals(
          routeChain(aggregate, "*"),
          List.of(SEARCH_TEMPLATE_SEARCH_URN, SEARCH_TEMPLATE_LIST_BY_URN_URN));
      assertEquals(
          routeChain(aggregate, "orders"),
          List.of(SEARCH_TEMPLATE_SEARCH_URN, SEARCH_TEMPLATE_FULLTEXT_URN));
      assertFalse(routeChain(aggregate, "orders").contains("urn:li:searchTemplate:light"));

      OperationContext browsing =
          opContext.withSearchSurface(null).withResolvedSearchTemplate(null);
      assertEquals(
          routeChain(browsing, "*"),
          List.of(SEARCH_TEMPLATE_SEARCH_URN, SEARCH_TEMPLATE_LIST_BY_URN_URN));
      assertEquals(
          routeChain(browsing, "orders"),
          List.of(SEARCH_TEMPLATE_SEARCH_URN, SEARCH_TEMPLATE_FULLTEXT_URN));
      assertNull(classpath.load(opContext, SEARCH_TEMPLATE_LIST_BY_URN_URN).getFunctionScore());
      assertNotNull(classpath.load(opContext, SEARCH_TEMPLATE_FULLTEXT_URN).getFunctionScore());

      SearchRequestHandler handler =
          SearchRequestHandler.getBuilder(
              browsing,
              TestEntitySpecBuilder.getSpec(),
              elastic,
              null,
              QueryFilterRewriteChain.EMPTY,
              TEST_SEARCH_SERVICE_CONFIG);
      String star = handler.getQuery(browsing, "*", true).toString();
      assertTrue(star.contains("match_all"), star);
      assertFalse(star.contains("function_score"), star);
      String keyword = handler.getQuery(browsing, "orders", true).toString();
      assertTrue(keyword.contains("simple_query_string"), keyword);
      assertTrue(keyword.contains("function_score"), keyword);

      OperationContext counting =
          aggregate.withSearchFlags(
              flags ->
                  flags.setFulltext(true).setSkipAggregates(false).setIncludeDefaultFacets(true));
      SearchRequest request =
          SearchRequestHandler.getBuilder(
                  counting,
                  TestEntitySpecBuilder.getSpec(),
                  elastic,
                  null,
                  QueryFilterRewriteChain.EMPTY,
                  TEST_SEARCH_SERVICE_CONFIG)
              .getSearchRequest(counting, "orders", null, null, 0, 0, List.of("_entityType"));
      assertNull(request.source().highlighter());
      assertTrue(request.source().rescores() == null || request.source().rescores().isEmpty());
      assertTrue(
          request.source().aggregations().getAggregatorFactories().stream()
              .anyMatch(aggregation -> "_entityType".equals(aggregation.getName())));
    } finally {
      templates = previous;
      useRuntime(null);
    }
  }

  @Test
  public void testHighlightFieldsAreApplied() {
    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", "{ \"match_all\": {} }", null));
    SearchTemplateProperties template = body("Highlights", "{ \"match_all\": {} }", null);
    HighlightFieldOverrides highlights = new HighlightFieldOverrides();
    highlights.setAdd(new StringArray("tags_1"));
    template.setHighlightFields(highlights);
    store("urn:li:searchTemplate:highlights", template);
    OperationContext bound =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate("urn:li:searchTemplate:highlights", 1L, "fulltext", null));
    assertTrue(
        new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
            .render(bound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true, null, false)
            .highlights()
            .contains("tags_1"));

    OperationContext adjusted =
        bound.withSearchFlags(
            flags -> {
              HighlightFieldOverrides request = new HighlightFieldOverrides();
              request.setRemove(new StringArray("tags_1"));
              request.setAdd(new StringArray("name.ngram"));
              return flags.setHighlightFields(request);
            });
    assertEquals(
        new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
            .render(adjusted, List.of(TestEntitySpecBuilder.getSpec()), "orders", true, null, false)
            .highlights(),
        List.of("name"));

    OperationContext override =
        bound.withSearchFlags(
            flags -> flags.setCustomHighlightingFields(new StringArray("description.delimited")));
    assertEquals(
        new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
            .render(override, List.of(TestEntitySpecBuilder.getSpec()), "orders", true, null, false)
            .highlights(),
        List.of("description"));

    OperationContext skipped = override.withSearchFlags(flags -> flags.setSkipHighlighting(true));
    assertTrue(
        new SearchV3QueryBuilder(loader, new SearchConfiguration(), null)
            .render(skipped, List.of(TestEntitySpecBuilder.getSpec()), "orders", true, null, false)
            .highlights()
            .isEmpty());
  }

  @Test
  public void testUnsetHighlightFieldsHighlightNothing() {
    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", "{ \"match_all\": {} }", null));
    OperationContext bound =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    new SearchTemplateRenderer(loader, new SearchConfiguration(), null)
        .render(bound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true);
    assertTrue(bound.getSearchContext().getResolvedSearchTemplate().getHighlightFields().isEmpty());
  }

  @Test
  public void testChildHighlightRemoveChangesTheParentSet() {
    String parentUrn = "urn:li:searchTemplate:parentHighlights";
    SearchTemplateProperties parent = body("Parent", "{ \"match_all\": {} }", null);
    HighlightFieldOverrides parentHighlights = new HighlightFieldOverrides();
    parentHighlights.setAdd(new StringArray("name", "description"));
    parent.setHighlightFields(parentHighlights);
    store(parentUrn, parent);

    SearchTemplateProperties child = parentOf("Child", parentUrn);
    HighlightFieldOverrides childHighlights = new HighlightFieldOverrides();
    childHighlights.setRemove(new StringArray("name"));
    child.setHighlightFields(childHighlights);
    MergedSearchTemplate merged =
        loader.preview(opContext, retriever, "urn:li:searchTemplate:childHighlights", child);
    assertTrue(merged.getHighlightFields().getAdd().contains("description"));
    assertFalse(merged.getHighlightFields().getAdd().contains("name"));

    SearchTemplateProperties cleared = parentOf("Cleared", parentUrn);
    cleared.setHighlightFields(new HighlightFieldOverrides());
    assertNull(
        loader
            .preview(opContext, retriever, "urn:li:searchTemplate:clearedHighlights", cleared)
            .getHighlightFields());
  }

  @Test
  public void testHighlightNameIsNotExpanded() {
    SearchTemplateProperties template = body("Highlights", "{ \"match_all\": {} }", null);
    HighlightFieldOverrides highlights = new HighlightFieldOverrides();
    highlights.setAdd(new StringArray("tags_1"));
    template.setHighlightFields(highlights);
    store("urn:li:searchTemplate:literalHighlight", template);
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    OperationContext bound =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(
                "urn:li:searchTemplate:literalHighlight", 1L, "fulltext", null));
    SearchRequest request = searchRequest(bound, elastic, "orders");
    assertNull(request.source().highlighter());

    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", "{ \"match_all\": {} }", null));
    OperationContext empty =
        opContext.withResolvedSearchTemplate(
            new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    SearchRequest blank = searchRequest(empty, elastic, "orders");
    assertNull(blank.source().highlighter());
  }

  @Test
  public void testTemplateSearchReportsAMatchedFieldFromSource() throws Exception {
    SearchTemplateProperties template =
        body("Fulltext", "{ \"match\": { \"name.text\": { \"query\": \"{{query}}\" } } }", null);
    SearchFieldOverrides fields = new SearchFieldOverrides();
    SearchFieldBoost name = new SearchFieldBoost();
    name.setFieldName("name");
    name.setBoost(1.0);
    SearchFieldBoost tags = new SearchFieldBoost();
    tags.setFieldName("tags");
    tags.setBoost(1.0);
    SearchFieldBoostArray added = new SearchFieldBoostArray();
    added.add(name);
    added.add(tags);
    fields.setAdd(added);
    template.setFields(fields);
    HighlightFieldOverrides highlights = new HighlightFieldOverrides();
    highlights.setAdd(new StringArray("name"));
    template.setHighlightFields(highlights);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, template);
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    OperationContext searching =
        opContext
            .withSearchFlags(
                flags -> flags.setFulltext(true).setSkipHighlighting(false).setSkipAggregates(true))
            .withResolvedSearchTemplate(
                new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    SearchRequestHandler handler =
        SearchRequestHandler.getBuilder(
            searching,
            registry.getEntitySpec(DATASET_ENTITY_NAME),
            elastic,
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG);
    PreparedSearchRequest prepared =
        handler.prepareSearchRequest(
            searching, "orders", null, null, 0, 10, List.of(), null, false);
    SearchResponse response =
        parseSearchResponse(
            """
        {
          "took": 1,
          "timed_out": false,
          "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
          "hits": {
            "total": {"value": 1, "relation": "eq"},
            "max_score": 1.0,
            "hits": [{
              "_index": "test",
              "_id": "1",
              "_score": 1.0,
              "matched_queries": ["exactName"],
              "_source": {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:hive,SampleTable,PROD)",
                "name": "customer orders",
                "tags": ["finance"]
              }
            }]
          }
        }
        """);
    assertNull(prepared.request().source().highlighter());
    assertTrue(
        Arrays.stream(prepared.request().source().fetchSource().includes())
            .anyMatch(path -> "name".equals(path) || path.startsWith("name.")),
        Arrays.toString(prepared.request().source().fetchSource().includes()));
    SearchResult result =
        handler.extractResult(searching, response, null, 0, 10, prepared.template());
    assertEquals(result.getEntities().size(), 1);
    List<MatchedField> matched = result.getEntities().get(0).getMatchedFields();
    assertTrue(
        matched.stream()
            .anyMatch(
                field ->
                    "name".equals(field.getName()) && "customer orders".equals(field.getValue())),
        matched.toString());
    assertFalse(
        matched.stream().anyMatch(field -> "tags".equals(field.getName())), matched.toString());
    assertFalse(
        matched.stream().anyMatch(field -> "exactName".equals(field.getName())),
        matched.toString());
    assertFalse(result.getEntities().get(0).hasExplainMatches());

    OperationContext explaining = searching.withSearchFlags(flags -> flags.setIncludeExplain(true));
    SearchResult explained =
        handler.extractResult(explaining, response, null, 0, 10, prepared.template());
    ExplainMatch explainedName =
        explained.getEntities().get(0).getExplainMatches().stream()
            .filter(evidence -> "name".equals(evidence.getField()))
            .findFirst()
            .orElseThrow();
    assertEquals(explainedName.getValue(), "customer orders");
    assertEquals(explainedName.getSubfield(), "name.stemmed");
    assertEquals(explainedName.getMode(), "word");
    assertEquals(explainedName.getQuery(), "orders");
  }

  @Test
  public void testDatasetSearchRejectsKnnWhileScrollDoesNot() {
    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", "{ \"match_all\": {} }", null));
    SearchTemplateProperties child = parentOf("Child", SEARCH_TEMPLATE_FULLTEXT_URN);
    child.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    store("urn:li:searchTemplate:knnChild", child);
    EntityIndexVersionConfiguration indexV3 = new EntityIndexVersionConfiguration();
    indexV3.setEnabled(true);
    indexV3.setKeywordReadEnabled(true);
    ElasticSearchConfiguration elastic = v3Config();
    elastic.getEntityIndex().setV3(indexV3);
    elastic.getSearch().getV3().setTemplates(templates);
    templates.getDefaults().put("fulltext", Map.of("default", "urn:li:searchTemplate:knnChild"));
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    assertThrows(
        SearchTemplateException.class,
        () -> coordinator.bind(opContext, "customer orders", false, List.of("dataset")));
    OperationContext scrolled =
        coordinator.bind(opContext, "customer orders", true, List.of("dataset"));
    assertEquals(
        scrolled.getSearchContext().getResolvedSearchTemplate().getUrn(),
        "urn:li:searchTemplate:knnChild");

    SearchTemplateProperties deferredKnn = body("Deferred kNN", "{ \"match_all\": {} }", null);
    deferredKnn.setKnn("{ \"field\": \"embeddings.vector\", \"k\": 10 }");
    store("urn:li:searchTemplate:deferredKnn", deferredKnn);
    SearchTemplateProperties keyword = body("Keyword", "{ \"match_all\": {} }", null);
    keyword.setLadder(stopLadder(1, "urn:li:searchTemplate:deferredKnn"));
    store("urn:li:searchTemplate:keyword", keyword);
    templates.getDefaults().put("fulltext", Map.of("default", "urn:li:searchTemplate:keyword"));
    OperationContext deferred =
        coordinator.bind(opContext, "customer orders", false, List.of("dataset"));
    assertEquals(
        deferred.getSearchContext().getResolvedSearchTemplate().getUrn(),
        "urn:li:searchTemplate:keyword");
  }

  @Test
  public void testCountOnlyKeepsLexicalQueryAndFacetsWithoutHitDecorations() {
    SearchTemplateProperties properties =
        body("Fulltext", "{ \"term\": { \"name\": \"{{query}}\" } }", null);
    properties.setHighlightFields(highlights("name"));
    properties.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} }, \"query_weight\": 1.0, \"rescore_query_weight\": 1.0 } }");
    properties.setAggregations(
        "{ \"platform\": { \"terms\": { \"field\": \"platform.keyword\", \"size\": 5000 } }, \"_entityType\": { \"terms\": { \"field\": \"stolen\", \"size\": 1 } }, \"textFieldOverride\": { \"terms\": { \"field\": \"stolen\", \"size\": 5000 } } }");
    store(SEARCH_TEMPLATE_FULLTEXT_URN, properties);
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    OperationContext searching =
        opContext.withSearchFlags(
            flags ->
                flags
                    .setFulltext(true)
                    .setSkipAggregates(false)
                    .setIncludeDefaultFacets(true)
                    .setSkipHighlighting(false)
                    .setGetSuggestions(true)
                    .setMaxAggValues(7));
    try {
      SearchRequest hits = searchRequest(searching, elastic, "customer orders", 10);
      SearchRequest count = searchRequest(searching, elastic, "customer orders", 0);
      assertTrue(hits.source().query().toString().contains("customer orders"));
      assertTrue(count.source().query().toString().contains("customer orders"));
      assertNull(hits.source().highlighter());
      assertFalse(hits.source().rescores().isEmpty());
      assertNotNull(hits.source().suggest());
      assertNull(count.source().highlighter());
      assertTrue(count.source().rescores() == null || count.source().rescores().isEmpty());
      assertNull(count.source().suggest());
      assertReservedFacets(count, 7);
      assertEquals(termsAggregation(count, "platform").size(), 7);
      assertEquals(termsAggregation(count, "platform").field(), "platform.keyword");
    } finally {
      useRuntime(null);
    }
  }

  @Test
  public void testAggregateRequestKeepsJavaTermsAggregation() {
    installShippedRoutes();
    SearchTemplateProperties list =
        pinned("List", "{ \"term\": { \"templateMarker\": \"list-body\" } }");
    list.setHighlightFields(highlights("name"));
    list.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} }, \"query_weight\": 1.0, \"rescore_query_weight\": 1.0 } }");
    list.setAggregations(
        "{ \"platform\": { \"terms\": { \"field\": \"stolen\", \"size\": 5000 } }, \"groups\": { \"terms\": { \"field\": \"browsePathV2\", \"size\": 3 } } }");
    store(SEARCH_TEMPLATE_LIST_BY_URN_URN, list);
    expire();
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    try {
      ESSearchDAO dao =
          new ESSearchDAO(
              false, elastic, null, QueryFilterRewriteChain.EMPTY, TEST_SEARCH_SERVICE_CONFIG);
      SearchRequest request =
          dao.buildAggregateByValue(opContext, List.of(DATASET_ENTITY_NAME), "platform", null, 10);
      String query = request.source().query().toString();
      assertTrue(query.contains("list-body"), query);
      assertTrue(query.contains("removed"), query);
      assertEquals(request.source().size(), 0);
      assertNull(request.source().highlighter());
      assertTrue(request.source().rescores() == null || request.source().rescores().isEmpty());
      assertNull(request.source().suggest());
      assertEquals(request.source().aggregations().getAggregatorFactories().size(), 1);
      TermsAggregationBuilder platform = termsAggregation(request, "platform");
      assertEquals(platform.size(), 10);
      assertFalse("stolen".equals(platform.field()));
    } finally {
      useRuntime(null);
    }
  }

  @Test
  public void testFilterCountAndAggregateRenderOneTemplate() {
    installShippedRoutes();
    store(
        SEARCH_TEMPLATE_LIST_URN,
        pinned("List", "{ \"term\": { \"templateMarker\": \"list-body\" } }"));
    store(
        SEARCH_TEMPLATE_LIST_BY_URN_URN,
        pinned("List by URN", "{ \"term\": { \"templateMarker\": \"complete-list-body\" } }"));
    store(
        "urn:li:searchTemplate:customList",
        pinned("Custom", "{ \"term\": { \"templateMarker\": \"custom-body\" } }"));
    ElasticSearchConfiguration elastic = v3Config();
    useRuntime(
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    ESSearchDAO dao =
        new ESSearchDAO(
            false, elastic, null, QueryFilterRewriteChain.EMPTY, TEST_SEARCH_SERVICE_CONFIG);

    String filterQuery =
        dao.buildFilterRequest(opContext, DATASET_ENTITY_NAME, null, null, 0, 10)
            .source()
            .query()
            .toString();
    String countQuery =
        dao.buildDocCountRequest(opContext, DATASET_ENTITY_NAME, null).query().toString();
    String occupancyCountQuery =
        dao.buildDocCountRequest(
                opContext.withSkipTemplateExecution(true), DATASET_ENTITY_NAME, null)
            .query()
            .toString();
    String aggregateQuery =
        dao.buildAggregateByValue(opContext, List.of(DATASET_ENTITY_NAME), "platform", null, 10)
            .source()
            .query()
            .toString();
    assertTrue(filterQuery.contains("complete-list-body"), filterQuery);
    assertTrue(countQuery.contains("complete-list-body"), countQuery);
    assertFalse(occupancyCountQuery.contains("list-body"), occupancyCountQuery);
    assertTrue(aggregateQuery.contains("complete-list-body"), aggregateQuery);
    assertTrue(
        dao
            .buildAggregateByValue(opContext, List.of(DATASET_ENTITY_NAME), "platform", null, 10)
            .source()
            .aggregations()
            .getAggregatorFactories()
            .stream()
            .anyMatch(aggregation -> "platform".equals(aggregation.getName())));

    SearchRequestHandler handler =
        SearchRequestHandler.getBuilder(
            opContext,
            TestEntitySpecBuilder.getSpec(),
            elastic,
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG);
    String searchQuery =
        handler
            .getSearchRequest(opContext, "*", null, null, 0, 10, List.of())
            .source()
            .query()
            .toString();
    String scrollQuery =
        handler
            .prepareSearchRequest(opContext, "*", null, null, 0, 10, List.of(), null, true)
            .request()
            .source()
            .query()
            .toString();
    String browseQuery = handler.getQuery(opContext, "*", true).toString();
    String lineageQuery =
        handler
            .getQuery(
                opContext.withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES), "*", true)
            .toString();
    String keywordQuery =
        handler
            .getSearchRequest(opContext, "customer orders", null, null, 0, 10, List.of())
            .source()
            .query()
            .toString();
    assertTrue(searchQuery.contains("list-body"), searchQuery);
    assertTrue(scrollQuery.contains("complete-list-body"), scrollQuery);
    assertTrue(browseQuery.contains("complete-list-body"), browseQuery);
    assertTrue(lineageQuery.contains("list-body"), lineageQuery);
    assertTrue(keywordQuery.contains("simple_query_string"), keywordQuery);
    assertTrue(keywordQuery.contains("customer orders"), keywordQuery);
    assertFalse(keywordQuery.contains("list-body"), keywordQuery);

    OperationContext explicit =
        opContext.withSearchFlags(
            flags -> flags.setSearchTemplate(UrnUtils.getUrn("urn:li:searchTemplate:customList")));
    String explicitQuery =
        dao.buildFilterRequest(explicit, DATASET_ENTITY_NAME, null, null, 0, 10)
            .source()
            .query()
            .toString();
    assertTrue(explicitQuery.contains("custom-body"), explicitQuery);
    assertFalse(explicitQuery.contains("list-body"), explicitQuery);

    useRuntime(null);
    String legacy =
        dao.buildFilterRequest(opContext, DATASET_ENTITY_NAME, null, null, 0, 10)
            .source()
            .query()
            .toString();
    CountRequest legacyCount = dao.buildDocCountRequest(opContext, DATASET_ENTITY_NAME, null);
    String legacyAggregate =
        dao.buildAggregateByValue(opContext, List.of(DATASET_ENTITY_NAME), "platform", null, 10)
            .source()
            .query()
            .toString();
    assertFalse(legacy.contains("templateMarker"), legacy);
    assertFalse(legacyCount.query().toString().contains("templateMarker"));
    assertFalse(legacyAggregate.contains("templateMarker"), legacyAggregate);
  }

  @Test
  public void testClauseBudgetStaysOnTheRenderedTemplate() {
    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", FULLTEXT_QUERY, null));
    OperationContext bound =
        opContext
            .withSearchFlags(flags -> flags.setFulltext(true))
            .withResolvedSearchTemplate(
                new ResolvedSearchTemplate(SEARCH_TEMPLATE_FULLTEXT_URN, 1L, "fulltext", null));
    SearchV3QueryBuilder builder =
        new SearchV3QueryBuilder(loader, new SearchConfiguration(), null);
    RenderedSearchTemplate first =
        builder.render(
            bound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true, null, false);
    RenderedSearchTemplate second =
        builder.render(
            bound, List.of(TestEntitySpecBuilder.getSpec()), "orders", true, null, false);
    assertTrue(first.estimatedClauses() > 0);
    assertEquals(second.estimatedClauses(), first.estimatedClauses());
  }

  @Test
  public void testRequestApplierAppliesTemplateSort() {
    SearchTemplateRequestApplier applier =
        new SearchTemplateRequestApplier(
            mock(AggregationQueryBuilder.class),
            25,
            List.of(TestEntitySpecBuilder.getSpec()),
            null,
            3,
            () -> Integer.MAX_VALUE,
            null);
    RenderedSearchTemplate template =
        new RenderedSearchTemplate(
            QueryBuilders.matchAllQuery(),
            null,
            null,
            List.of(new FieldSortBuilder("name.keyword")),
            List.of(),
            true,
            List.of(),
            "orders",
            Map.of(),
            12,
            List.of(),
            List.of(),
            Map.of(),
            null,
            List.of(),
            null);
    SearchSourceBuilder source = new SearchSourceBuilder();
    SearchFlags flags = new SearchFlags().setSkipHighlighting(true).setSkipAggregates(true);
    applier.apply(opContext, source, flags, null, List.of(), template, false, 10, "orders");
    assertEquals(source.sorts().size(), 2);
    assertEquals(((FieldSortBuilder) source.sorts().get(0)).getFieldName(), "name.keyword");
    assertEquals(((FieldSortBuilder) source.sorts().get(1)).getFieldName(), "urn");
  }

  @Test
  public void testRequestApplierMatchesFieldsOnlyForQueryWords() {
    SearchTemplateRequestApplier applier =
        new SearchTemplateRequestApplier(
            mock(AggregationQueryBuilder.class),
            25,
            List.of(opContext.getEntityRegistry().getEntitySpec(DATASET_ENTITY_NAME)),
            null,
            3,
            () -> Integer.MAX_VALUE,
            new V3SearchQueryBuilder(v3Config().getSearch(), null));
    SearchHit hit = new SearchHit(1);
    hit.sourceRef(
        new BytesArray(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"orders\"}"));

    Function<SearchHit, SearchHitMatches> words =
        applier.matchedFieldsOf(opContext, queriedNameTemplate("orders"));
    Function<SearchHit, SearchHitMatches> matchAll =
        applier.matchedFieldsOf(opContext, queriedNameTemplate("*"));

    assertTrue(
        words.apply(hit).matched().stream().anyMatch(field -> "name".equals(field.getName())),
        words.apply(hit).toString());
    assertTrue(matchAll.apply(hit).matched().isEmpty(), matchAll.apply(hit).toString());
    assertTrue(matchAll.apply(hit).explain().isEmpty(), matchAll.apply(hit).toString());
  }

  /**
   * The matched fields of a response are worked out on its first hit, so a response with none, such
   * as a count's, reads no analyzer settings.
   */
  @Test
  public void testRequestApplierReadsTheMaxWordLengthOnTheFirstHit() {
    AtomicInteger reads = new AtomicInteger();
    SearchTemplateRequestApplier applier =
        new SearchTemplateRequestApplier(
            mock(AggregationQueryBuilder.class),
            25,
            List.of(opContext.getEntityRegistry().getEntitySpec(DATASET_ENTITY_NAME)),
            null,
            3,
            () -> {
              reads.incrementAndGet();
              return Integer.MAX_VALUE;
            },
            new V3SearchQueryBuilder(v3Config().getSearch(), null));

    Function<SearchHit, SearchHitMatches> matched =
        applier.matchedFieldsOf(opContext, queriedNameTemplate("orders"));

    assertEquals(reads.get(), 0);
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"orders\"}");
    assertTrue(
        matched.apply(hit).matched().stream().anyMatch(field -> "name".equals(field.getName())));
    matched.apply(hit);
    assertEquals(reads.get(), 1);
  }

  /**
   * A query too short for the analyzers matched only on the keyword clauses, so only a field such a
   * clause compared reports an exact match: a description searched as analyzed text that equals the
   * query is no match. The same holds for a stop word.
   */
  @Test
  public void testAShortQueryReportsAnExactMatchOnlyOnAFieldAKeywordClauseSearched() {
    for (String query : List.of("id", "the")) {
      SearchHit hit =
          sourceHit(
              "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                  + "\"name\":\""
                  + query
                  + "\",\"description\":\""
                  + query
                  + "\"}");
      List<String> fields = List.of("name", "description");
      RenderedSearchTemplate template =
          new RenderedSearchTemplate(
              QueryBuilders.boolQuery()
                  .should(QueryBuilders.termQuery("name", query).caseInsensitive(true))
                  .should(QueryBuilders.matchQuery("description.stemmed", query)),
              null,
              null,
              null,
              fields,
              true,
              fields,
              query,
              Map.of(),
              1,
              List.of(),
              List.of(),
              identitySources(fields),
              null,
              List.of(),
              null);
      List<MatchedField> matched = matched(template, hit);
      assertEquals(
          matched.stream().map(MatchedField::getName).collect(Collectors.toList()),
          List.of("name"),
          query);
    }
  }

  @Test
  public void testDeferredSourceKeepsOnlyTheMatchTierPaths() {
    String descriptionPath = storedDescriptionPath();
    RenderedSearchTemplate template = tierTemplate("orders", descriptionPath);

    Set<String> whole = includes(template);
    assertTrue(
        whole.containsAll(Set.of("description", descriptionPath, "platform")), whole.toString());
    try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(true)) {
      assertEquals(includes(template), whole, "no carry, so nothing is read late");
    }

    HighlightCarry.begin();
    try {
      try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(true)) {
        Set<String> deferred = includes(template);
        assertTrue(deferred.contains("description"), deferred.toString());
        assertTrue(deferred.contains(descriptionPath), deferred.toString());
        assertFalse(deferred.contains("platform"), deferred.toString());
        assertTrue(deferred.contains("urn"), deferred.toString());
      }
      assertEquals(includes(template), whole);
    } finally {
      HighlightCarry.clear();
    }
  }

  @Test
  public void testDeferredSourceIsReadForThePageRow() throws Exception {
    String descriptionPath = storedDescriptionPath();
    RenderedSearchTemplate template = tierTemplate("orders", descriptionPath);
    String urn = "urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)";
    SearchHit hit =
        parseSearchResponse(
                hitsResponse(
                    "window_index", "{\"urn\":\"" + urn + "\",\"description\":\"orders\"}", "d1"))
            .getHits()
            .getHits()[0];
    HighlightCarry.begin();
    try {
      try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(true)) {
        assertTrue(
            datasetApplier().matchedFieldsOf(opContext, template).apply(hit).matched().isEmpty());
      }
      List<SearchEntity> page = List.of(new SearchEntity().setEntity(UrnUtils.getUrn(urn)));
      HighlightCarry.LateFetch lateFetch = HighlightCarry.lateFetch(page);
      HighlightCarry.DocumentKey document = new HighlightCarry.DocumentKey("window_index", "d1");
      assertEquals(lateFetch.documents(), List.of(document));
      assertTrue(lateFetch.paths().contains("platform"), lateFetch.paths().toString());

      Map<String, Object> lateSource = new HashMap<>();
      lateSource.put("platform", "orders platform");
      lateSource.put("qualifiedName", null);
      HighlightCarry.apply(page, false, Map.of(document, lateSource));
      assertEquals(
          page.get(0).getMatchedFields().stream()
              .map(MatchedField::getName)
              .collect(Collectors.toSet()),
          Set.of("description", "platform"));
      HighlightCarry.apply(page, false, Map.of());
      assertTrue(page.get(0).getMatchedFields().isEmpty(), page.get(0).toString());

      // A query with no words scans nothing, so it has nothing to read late
      try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(true)) {
        datasetApplier().matchedFieldsOf(opContext, tierTemplate("*", descriptionPath)).apply(hit);
      }
      assertTrue(HighlightCarry.lateFetch(page).isEmpty());
    } finally {
      HighlightCarry.clear();
    }
  }

  @Test
  public void testOnlyAWidenedFetchReadsMatchedSourceAfterRanking() throws Exception {
    SearchTemplateProperties template =
        body("Fulltext", "{ \"match\": { \"name.text\": { \"query\": \"{{query}}\" } } }", null);
    template.setCapabilities(new StringArray("component"));
    com.linkedin.search.template.SearchTemplateComponent component =
        new com.linkedin.search.template.SearchTemplateComponent();
    component.setName(WindowedPostProcess.NAME);
    component.setVersion(1);
    component.setMode(SearchTemplateComponentMode.POST_PROCESS);
    component.setConfig(new StringMap(Map.of("window", "50")));
    template.setComponent(component);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, template);

    ElasticSearchConfiguration deferred = v3Config();
    deferred.getSearch().getV3().setDeferMatchedFieldSource(true);

    TemplateSearch widened = templateSearch(deferred);
    assertEquals(widened.requests().size(), 2, widened.requests().toString());
    SearchRequest window = widened.requests().get(0);
    SearchRequest late = widened.requests().get(1);
    assertFalse(includes(window).contains("name"), window.toString());
    Map<String, Set<String>> lateIds = MatchedFieldSourceRequests.idsByIndex(late);
    assertNotNull(lateIds, late.toString());
    assertEquals(
        lateIds.values().stream().flatMap(Set::stream).collect(Collectors.toSet()),
        Set.of("d0", "d1"));
    assertEquals(late.source().size(), 2);
    assertTrue(includes(late).contains("name"), late.toString());
    assertEquals(widened.names(), List.of("late orders", "late orders"));

    ElasticSearchConfiguration flagOff = v3Config();
    flagOff.getSearch().getV3().setDeferMatchedFieldSource(false);
    TemplateSearch whole = templateSearch(flagOff);
    assertEquals(whole.requests().size(), 1, whole.requests().toString());
    assertTrue(includes(whole.requests().get(0)).contains("name"));
    assertEquals(whole.names(), List.of("window orders", "window orders"));

    component.setConfig(new StringMap(Map.of("window", "0")));
    store(SEARCH_TEMPLATE_FULLTEXT_URN, template);
    expire();
    TemplateSearch pageSized = templateSearch(deferred);
    assertEquals(pageSized.requests().size(), 1, pageSized.requests().toString());
    assertTrue(includes(pageSized.requests().get(0)).contains("name"));
    assertFalse(pageSized.names().isEmpty());
    assertTrue(
        pageSized.names().stream().allMatch("window orders"::equals), pageSized.names().toString());
  }

  /** The requests a search sent, and the matched name each returned row reports. */
  private record TemplateSearch(List<SearchRequest> requests, List<String> names) {}

  /**
   * A two-row template search on datasets. The window has three hits whose source names read
   * "window orders"; a late request returns "late orders" for the rows it asks for.
   */
  private TemplateSearch templateSearch(ElasticSearchConfiguration elastic) throws Exception {
    String index =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getEntityIndexNameV3(
                opContext, V3IndexKeys.resolve(registry.getEntitySpec(DATASET_ENTITY_NAME)));
    SearchClientShim<?> client = mock(SearchClientShim.class);
    SearchResponse window =
        parseSearchResponse(
            hitsResponse(
                index,
                "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders0,PROD)\",\"name\":\"window orders\"}",
                "d0",
                "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders1,PROD)\",\"name\":\"window orders\"}",
                "d1",
                "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders2,PROD)\",\"name\":\"window orders\"}",
                "d2"));
    SearchResponse late =
        parseSearchResponse(
            hitsResponse(
                index, "{\"name\":\"late orders\"}", "d0", "{\"name\":\"late orders\"}", "d1"));
    when(client.search(any(OperationContext.class), any(), eq(RequestOptions.DEFAULT)))
        .thenAnswer(
            invocation ->
                MatchedFieldSourceRequests.isMatchedFieldSourceFetch(
                        (SearchRequest) invocation.getArgument(1))
                    ? late
                    : window);
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            elastic,
            null,
            loader,
            ForkJoinPool.commonPool(),
            new SearchTemplateComponentRegistry(List.of(new WindowedPostProcess())),
            SearchTemplateGates.none());
    OperationContext searching =
        TestOperationContexts.withFixedSearchClient(opContext, client)
            .withSearchTemplateRuntime(coordinator)
            .withSearchFlags(
                flags ->
                    flags
                        .setFulltext(true)
                        .setSkipAggregates(true)
                        .setSearchTemplate(UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN)));
    SearchResult result =
        new ESSearchDAO(
                false, elastic, null, QueryFilterRewriteChain.EMPTY, TEST_SEARCH_SERVICE_CONFIG)
            .search(searching, List.of(DATASET_ENTITY_NAME), "orders", null, null, 0, 2, List.of());
    ArgumentCaptor<SearchRequest> sent = ArgumentCaptor.forClass(SearchRequest.class);
    verify(client, atLeastOnce())
        .search(any(OperationContext.class), sent.capture(), eq(RequestOptions.DEFAULT));
    return new TemplateSearch(
        sent.getAllValues(),
        result.getEntities().stream()
            .map(
                entity ->
                    entity.getMatchedFields().stream()
                        .filter(field -> "name".equals(field.getName()))
                        .map(MatchedField::getValue)
                        .findFirst()
                        .orElse(null))
            .toList());
  }

  private static Set<String> includes(SearchRequest request) {
    return Set.of(request.source().fetchSource().includes());
  }

  private Set<String> includes(RenderedSearchTemplate template) {
    SearchSourceBuilder source = new SearchSourceBuilder();
    datasetApplier()
        .apply(
            opContext, source, new SearchFlags(), null, List.of(), template, false, 10, "orders");
    return Set.of(source.fetchSource().includes());
  }

  /** A stored path the match-tier scan reads under the description label. */
  private String storedDescriptionPath() {
    return V3SearchFieldModel.of(List.of(registry.getEntitySpec(DATASET_ENTITY_NAME)))
        .storedParsedNameLabels()
        .entrySet()
        .stream()
        .filter(label -> "description".equals(label.getValue()))
        .map(Map.Entry::getKey)
        .findFirst()
        .orElseThrow();
  }

  /** Queries description and platform; the match-tier scan reads description. */
  private static RenderedSearchTemplate tierTemplate(String query, String descriptionPath) {
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("description", List.of("description", descriptionPath));
    sources.put("platform", List.of("platform"));
    return new RenderedSearchTemplate(
        QueryBuilders.matchAllQuery(),
        null,
        null,
        null,
        List.of(),
        true,
        List.of("description", "platform"),
        query,
        Map.of(),
        1,
        List.of(),
        List.of("description"),
        sources,
        null,
        List.of(),
        null);
  }

  /** A search response of {@code source, id} pairs in {@code index}. */
  private static String hitsResponse(String index, String... sourceAndId) {
    StringBuilder hits = new StringBuilder();
    for (int i = 0; i < sourceAndId.length; i += 2) {
      if (i > 0) {
        hits.append(',');
      }
      hits.append("{\"_index\":\"")
          .append(index)
          .append("\",\"_id\":\"")
          .append(sourceAndId[i + 1])
          .append("\",\"_score\":")
          .append(10 - i)
          .append(",\"_source\":")
          .append(sourceAndId[i])
          .append('}');
    }
    return "{\"took\":1,\"timed_out\":false,"
        + "\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0},"
        + "\"hits\":{\"total\":{\"value\":"
        + sourceAndId.length / 2
        + ",\"relation\":\"eq\"},\"max_score\":10.0,\"hits\":["
        + hits
        + "]}}";
  }

  /** A post-process stage that fetches its configured window and keeps keyword order. */
  private static final class WindowedPostProcess implements PostProcessComponent {
    static final String NAME = "windowed";
    private final EmptyPostProcessComponent keywordOrder = new EmptyPostProcessComponent();

    @Override
    public String name() {
      return NAME;
    }

    @Override
    public int version() {
      return 1;
    }

    @Override
    public void validate(SearchTemplateComponentMode mode, Map<String, String> config) {
      keywordOrder.validate(mode, config);
    }

    @Override
    public int plan(
        SearchTemplateComponentRequest request,
        Map<String, String> config,
        SearchTemplateRanking ranking) {
      return Integer.parseInt(config.get("window"));
    }

    @Override
    public List<SearchEntity> rescore(
        SearchTemplateComponentRequest request, List<SearchEntity> entities) {
      return entities;
    }

    @Override
    public List<SearchEntity> postProcess(
        SearchTemplateComponentRequest request, List<SearchEntity> mergedEntities) {
      return mergedEntities;
    }

    @Override
    public Set<String> sourceFields(MergedSearchTemplate template) {
      return Set.of();
    }

    @Override
    public List<String> matchTierSourceFields(Map<String, String> config) {
      return List.of();
    }

    @Override
    public boolean runsMatchTier(Map<String, String> config) {
      return false;
    }

    @Override
    public List<String> matchTierFieldSources(Map<String, String> config) {
      return List.of();
    }

    @Override
    public boolean includeExplain(SearchFlags flags) {
      return keywordOrder.includeExplain(flags);
    }

    @Override
    public boolean rescoreEnabled(SearchFlags flags) {
      return true;
    }

    @Override
    public int fetchSize(int from, Integer size, int window) {
      return keywordOrder.fetchSize(from, size, window);
    }

    @Override
    public String normalizeQuery(String query) {
      return query;
    }
  }

  @Test
  public void testQueriedStoredFieldsAreReportedWithoutHighlighting() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,user_basic_info,PROD)\","
                + "\"name\":\"user_basic_info\","
                + "\"qualifiedName\":\"demo_pipeline.public.user_basic_info\"}");
    List<MatchedField> matched =
        matched(queriedTemplate("user", List.of(), List.of("name", "qualifiedName")), hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()),
        List.of("name", "qualifiedName"));
    assertEquals(matched.get(0).getValue(), "user_basic_info");
    assertEquals(matched.get(1).getValue(), "demo_pipeline.public.user_basic_info");
  }

  @Test
  public void testAHitOnlyInOtherReturnsNoMatchedField() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"unrelated\",\"domains\":[\"orders\"]}");
    List<MatchedField> matched =
        matched(
            queriedTemplate(
                "orders", List.of("name", "description", "other"), List.of("name", "description")),
            hit);
    assertTrue(matched.isEmpty(), matched.toString());
  }

  @Test
  public void testAStoredFieldTheQueryDoesNotSearchIsNotReported() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"unrelated\",\"description\":\"orders\"}");
    List<MatchedField> matched =
        matched(queriedTemplate("orders", List.of(), List.of("name")), hit);
    assertTrue(matched.isEmpty(), matched.toString());
  }

  @Test
  public void testHighlightOptInSelectsDescription() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"unrelated\",\"description\":\"orders\"}");
    List<MatchedField> nameOnly =
        matched(queriedTemplate("orders", List.of("name"), List.of("name")), hit);
    assertTrue(nameOnly.isEmpty(), nameOnly.toString());
    List<MatchedField> description =
        matched(queriedTemplate("orders", List.of("description"), List.of("description")), hit);
    assertEquals(
        description.stream().map(MatchedField::getName).collect(Collectors.toList()),
        List.of("description"));
    assertEquals(description.get(0).getValue(), "orders");
  }

  @Test
  public void testQueriedLabelReadsTheStoredSourcePath() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"editedDescription\":\"orders\"}");
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("description", List.of("editedDescription"));
    List<MatchedField> matched =
        matched(
            new RenderedSearchTemplate(
                QueryBuilders.matchAllQuery(),
                null,
                null,
                null,
                List.of("description"),
                true,
                List.of("description"),
                "orders",
                Map.of(),
                1,
                List.of(),
                List.of(),
                sources,
                null,
                List.of(),
                null),
            hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()),
        List.of("description"));
    assertEquals(matched.get(0).getValue(), "orders");
  }

  @Test
  public void testCopyToOtherReportsTheLabelFromTheStoredSource() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"editedDescription\":\"orders\"}");
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("other", List.of("editedDescription"));
    List<MatchedField> matched =
        matched(
            new RenderedSearchTemplate(
                QueryBuilders.matchAllQuery(),
                null,
                null,
                null,
                List.of("other"),
                true,
                List.of("other"),
                "orders",
                Map.of(),
                1,
                List.of(),
                List.of(),
                sources,
                null,
                List.of(),
                null),
            hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()), List.of("other"));
    assertEquals(matched.get(0).getValue(), "orders");
  }

  @Test
  public void testALabelMatchStillReportsAnotherLabelsStoredSource() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"orders\",\"editedDescription\":\"orders\",\"alias\":\"orders\"}");
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("name", List.of("name", "alias"));
    sources.put("description", List.of("editedDescription"));
    List<MatchedField> matched =
        matched(
            new RenderedSearchTemplate(
                QueryBuilders.matchAllQuery(),
                null,
                null,
                null,
                List.of("name", "description"),
                true,
                List.of("name", "description"),
                "orders",
                Map.of(),
                1,
                List.of(),
                List.of(),
                sources,
                null,
                List.of(),
                null),
            hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()),
        List.of("name", "description"));
    assertEquals(matched.get(0).getValue(), "orders");
    assertEquals(matched.get(1).getValue(), "orders");
  }

  @Test
  public void testALabelKeyKeepsItsNameWhenAnotherLabelReadsIt() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"unrelated\",\"alias\":\"orders_term\"}");
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("name", List.of("name", "alias"));
    sources.put("alias", List.of("alias"));
    List<MatchedField> matched =
        matched(
            new RenderedSearchTemplate(
                QueryBuilders.matchAllQuery(),
                null,
                null,
                null,
                List.of("name", "alias"),
                true,
                List.of("name", "alias"),
                "orders",
                Map.of(),
                1,
                List.of(),
                List.of(),
                sources,
                null,
                List.of(),
                null),
            hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()),
        List.of("name", "alias"));
    assertEquals(matched.get(0).getValue(), "orders_term");
    assertEquals(matched.get(1).getValue(), "orders_term");
  }

  @Test
  public void testATypedStoredPathWinsOverASynonymOnTheLabelKey() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"stg_orders\",\"editedName\":\"Staging Orders\"}");
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("name", List.of("name", "editedName"));
    List<MatchedField> matched =
        matched(
            new RenderedSearchTemplate(
                QueryBuilders.matchAllQuery(),
                null,
                null,
                null,
                List.of("name"),
                true,
                List.of("name"),
                "staging",
                Map.of(),
                1,
                List.of(),
                List.of(),
                sources,
                null,
                List.of(),
                null),
            hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()), List.of("name"));
    assertEquals(matched.get(0).getValue(), "Staging Orders");
  }

  /**
   * A body that loops synonyms searched each word's own synonyms, which the synonym graph skips for
   * a word inside a longer phrase: for multi-factor authentication, those of authentication too,
   * such as authorization. The list the body rendered reaches the scan; a body that does not loop
   * it carries none.
   */
  @Test
  public void testTheSynonymsABodyLoopedOverReachTheScan() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"unrelated\",\"description\":\"authorization checks\"}");
    List<String> looped = List.of("mfa", "2fa", "auth", "authorize", "authorization");
    List<MatchedField> matched =
        matched(synonymTemplate("multi-factor authentication", looped), hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()),
        List.of("description"));
    assertEquals(matched.get(0).getValue(), "authorization checks");
    List<MatchedField> unlooped =
        matched(synonymTemplate("multi-factor authentication", List.of()), hit);
    assertTrue(unlooped.isEmpty(), unlooped.toString());

    // A ranking stage scans the same hit with the same list
    HighlightCarry.begin();
    try {
      datasetApplier()
          .matchedFieldsOf(opContext, synonymTemplate("multi-factor authentication", looped))
          .apply(hit);
      SearchEntity entity =
          new SearchEntity()
              .setEntity(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)"));
      StageMatchedFields.fill(List.of(entity), List.of("description"));
      assertEquals(entity.getMatchedFields().get(0).getValue(), "authorization checks");
    } finally {
      HighlightCarry.clear();
    }
  }

  @Test
  public void testAHighlightedPathCountsWithTheQueriedPathsOfALabel() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"unrelated\",\"description\":\"stg notes\","
                + "\"alias\":\"staging copy\"}");
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("name", List.of("name", "alias"));
    sources.put("description", List.of("description", "alias"));
    List<MatchedField> matched =
        matched(
            new RenderedSearchTemplate(
                QueryBuilders.matchAllQuery(),
                null,
                null,
                null,
                List.of("description"),
                true,
                List.of("name", "description"),
                "staging",
                Map.of(),
                1,
                List.of(),
                List.of(),
                sources,
                null,
                List.of(),
                null),
            hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()),
        List.of("name", "description"));
    // The queried label set gives alias to name only; the highlighted set gives it to description
    assertEquals(matched.get(1).getValue(), "staging copy");
  }

  @Test
  public void testCopyToOtherHasNoStoredMatchedField() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\",\"other\":\"orders\"}");
    Map<String, List<String>> sources = new LinkedHashMap<>();
    sources.put("other", List.of("editedDescription"));
    List<MatchedField> matched =
        matched(
            new RenderedSearchTemplate(
                QueryBuilders.matchAllQuery(),
                null,
                null,
                null,
                List.of("other"),
                true,
                List.of("other"),
                "orders",
                Map.of(),
                1,
                List.of(),
                List.of(),
                sources,
                null,
                List.of(),
                null),
            hit);
    assertTrue(matched.isEmpty(), matched.toString());
  }

  @Test
  public void testNamedQueryDoesNotDuplicateAScannedLabel() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"orders\"}");
    hit.matchedQueries(new String[] {SearchTemplateMatchReport.queryName("name")});
    List<MatchedField> matched = matched(queriedNameTemplate("orders"), hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()), List.of("name"));
    assertEquals(matched.get(0).getValue(), "orders");
  }

  @Test
  public void testNamedQueryStillReportsALabelTheScanMissed() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"unrelated\"}");
    hit.matchedQueries(new String[] {SearchTemplateMatchReport.queryName("name")});
    List<MatchedField> matched = matched(queriedNameTemplate("orders"), hit);
    assertEquals(matched.size(), 1, matched.toString());
    assertEquals(matched.get(0).getName(), "name");
    assertEquals(matched.get(0).getValue(), "");
  }

  @Test
  public void testReportDropsAPrefixedEmptyLabelWhenTheBareLabelIsPresent() {
    Map<String, Set<String>> matched = new LinkedHashMap<>();
    matched.put("name", Set.of("orders"));
    matched.put(SearchTemplateMatchReport.queryName("name"), Set.of(""));
    List<MatchedField> fields =
        SearchTemplateMatchReport.fields(matched, Map.of("name", "orders"), "orders", Map.of());
    assertEquals(fields.size(), 1);
    assertEquals(fields.get(0).getName(), "name");
    assertEquals(fields.get(0).getValue(), "orders");
  }

  @Test
  public void testReplacedFieldsDoNotReportTheRemovedLabel() {
    SearchHit hit =
        sourceHit(
            "{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)\","
                + "\"name\":\"orders\",\"description\":\"orders\"}");
    List<MatchedField> matched =
        matched(queriedTemplate("orders", List.of("name", "description"), List.of("name")), hit);
    assertEquals(
        matched.stream().map(MatchedField::getName).collect(Collectors.toList()), List.of("name"));
  }

  @Test
  public void testTemplateSearchTypeIgnoresTheRequestFlag() {
    SearchTemplateProperties queryThenFetch = body("List", "{ \"match_all\": {} }", null);
    queryThenFetch.setSearchType(SearchTemplateSearchType.QUERY_THEN_FETCH);
    store(SEARCH_TEMPLATE_LIST_URN, queryThenFetch);
    assertEquals(
        preparedSearch("orders", "DFS_QUERY_THEN_FETCH", SEARCH_TEMPLATE_LIST_URN).searchType(),
        SearchType.QUERY_THEN_FETCH);

    SearchTemplateProperties dfs = body("Fulltext", "{ \"match_all\": {} }", null);
    dfs.setSearchType(SearchTemplateSearchType.DFS_QUERY_THEN_FETCH);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, dfs);
    expire();
    assertEquals(
        preparedSearch("orders", null, SEARCH_TEMPLATE_FULLTEXT_URN).searchType(),
        SearchType.DFS_QUERY_THEN_FETCH);

    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", "{ \"match_all\": {} }", null));
    expire();
    assertEquals(
        preparedSearch("orders", null, SEARCH_TEMPLATE_FULLTEXT_URN).searchType(),
        SearchType.QUERY_THEN_FETCH);
    assertEquals(
        preparedSearch("orders", "DFS_QUERY_THEN_FETCH", SEARCH_TEMPLATE_FULLTEXT_URN).searchType(),
        SearchType.QUERY_THEN_FETCH);
  }

  /**
   * A star query on list and listUrn keeps the template body and compiles every criterion through
   * the shared filter path. Equality and IN are terms on the keyword path. Contain stays analyzed.
   */
  @Test
  public void testStarQueryCriteriaStayOnTheKeywordPath() {
    SearchTemplateConfiguration previous = templates;
    SearchTemplateConfiguration shipped = new SearchTemplateConfiguration();
    shipped.setEnabled(true);
    SearchTemplateFixtures.setShippedLimits(shipped);
    shipped.setDefaults(Map.of("fulltext", Map.of("default", SEARCH_TEMPLATE_SEARCH_URN)));
    templates = shipped;
    try {
      ElasticSearchConfiguration elastic = v3Config();
      SearchTemplateLoader classpath = new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH);
      useRuntime(
          new SearchTemplateCoordinator(
              elastic,
              null,
              classpath,
              ForkJoinPool.commonPool(),
              SearchTemplateComponentRegistry.empty(),
              SearchTemplateGates.none()));
      OperationContext flags =
          opContext.withSearchFlags(flag -> flag.setFulltext(true).setSkipAggregates(true));
      assertStarCriteria(flags, elastic, false);
      OperationContext ranked =
          flags.withSearchFlags(
              flag ->
                  flag.setFulltext(true)
                      .setSkipAggregates(true)
                      .setSearchTemplate(UrnUtils.getUrn(SEARCH_TEMPLATE_LIST_URN)));
      assertStarCriteria(ranked, elastic, true);
    } finally {
      templates = previous;
      useRuntime(null);
    }
  }

  private void assertStarCriteria(
      OperationContext context, ElasticSearchConfiguration elastic, boolean ranked) {
    SearchRequestHandler handler =
        SearchRequestHandler.getBuilder(
            context,
            registry.getEntitySpec(DATASET_ENTITY_NAME),
            elastic,
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG);
    String datasetUrn = "urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDataset,PROD)";
    String containerUrn = "urn:li:container:DATABASE";

    String urns =
        starQuery(
            handler,
            context,
            CriterionUtils.buildCriterion("urn", Condition.EQUAL, datasetUrn, containerUrn));
    assertListBody(urns, ranked);
    assertFalse(compact(urns).contains("\"must_not\":[{\"match_all\""), urns);
    assertTrue(compact(urns).contains("\"terms\":{\"urn\":["), urns);
    assertTrue(urns.contains(datasetUrn), urns);
    assertTrue(urns.contains(containerUrn), urns);
    assertFalse(urns.contains("urn.keyword"), urns);
    assertFalse(urns.contains("urn_name"), urns);
    assertTrue(urns.contains("\"_entityType\""), urns);
    assertTrue(urns.contains("case_insensitive"), urns);
    assertFalse(urns.contains("\"wildcard\""), urns);

    String platform =
        starQuery(
            handler,
            context,
            CriterionUtils.buildCriterion("platform", Condition.EQUAL, "urn:li:dataPlatform:hive"));
    assertTrue(platform.contains("\"platform_urn\""), platform);
    assertFalse(platform.contains("platform_urn.keyword"), platform);
    assertFalse(platform.contains("platform.keyword"), platform);
    assertFalse(compact(platform).contains("\"terms\":{\"urn\":["), platform);

    String membership =
        starQuery(
            handler,
            context,
            CriterionUtils.buildCriterion(
                "platform", Condition.IN, "urn:li:dataPlatform:hive", "urn:li:dataPlatform:kafka"));
    assertTrue(compact(membership).contains("\"terms\":{\"platform_urn\":["), membership);
    assertFalse(membership.contains("platform_urn.keyword"), membership);
    assertFalse(membership.contains("platform.keyword"), membership);

    String contain =
        starQuery(
            handler,
            context,
            CriterionUtils.buildCriterion("description", Condition.CONTAIN, "data warehouse"));
    assertTrue(contain.contains("\"description.text\""), contain);
    assertTrue(contain.contains("\"description.stemmed\""), contain);
    assertFalse(compact(contain).contains("\"terms\":{\"description\""), contain);

    String both =
        starQuery(
            handler,
            context,
            CriterionUtils.buildCriterion("urn", Condition.EQUAL, datasetUrn),
            CriterionUtils.buildCriterion("platform", Condition.EQUAL, "urn:li:dataPlatform:hive"));
    assertTrue(compact(both).contains("\"terms\":{\"urn\":["), both);
    assertTrue(both.contains("\"platform_urn\""), both);
  }

  private static void assertListBody(String query, boolean ranked) {
    assertTrue(query.contains("match_all"), query);
    if (ranked) {
      assertTrue(query.contains("function_score"), query);
    } else {
      assertFalse(query.contains("function_score"), query);
    }
  }

  private static String starQuery(
      SearchRequestHandler handler, OperationContext context, Criterion... criteria) {
    Filter filter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(CriterionUtils.buildConjunctiveCriterion(criteria)));
    return handler
        .getSearchRequest(context, "*", filter, null, 0, 10, List.of())
        .source()
        .query()
        .toString();
  }

  private static String compact(String query) {
    return query.replaceAll("\\s+", "");
  }

  private SearchRequest preparedSearch(String query, String flagSearchType, String templateUrn) {
    useRuntime(
        new SearchTemplateCoordinator(
            v3Config(),
            null,
            loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none()));
    OperationContext searching =
        opContext
            .withSearchFlags(
                flags -> {
                  flags.setFulltext(true).setSkipAggregates(true);
                  if (flagSearchType != null) {
                    flags.setSearchType(flagSearchType);
                  }
                  return flags;
                })
            .withResolvedSearchTemplate(
                new ResolvedSearchTemplate(templateUrn, 1L, "template", null));
    return SearchRequestHandler.getBuilder(
            searching,
            registry.getEntitySpec(DATASET_ENTITY_NAME),
            v3Config(),
            null,
            QueryFilterRewriteChain.EMPTY,
            TEST_SEARCH_SERVICE_CONFIG)
        .prepareSearchRequest(searching, query, null, null, 0, 10, List.of(), null, false)
        .request();
  }

  private SearchTemplateRequestApplier datasetApplier() {
    return new SearchTemplateRequestApplier(
        mock(AggregationQueryBuilder.class),
        25,
        List.of(opContext.getEntityRegistry().getEntitySpec(DATASET_ENTITY_NAME)),
        null,
        3,
        () -> Integer.MAX_VALUE,
        new V3SearchQueryBuilder(v3Config().getSearch(), null));
  }

  private List<MatchedField> matched(RenderedSearchTemplate template, SearchHit hit) {
    return datasetApplier().matchedFieldsOf(opContext, template).apply(hit).matched();
  }

  private static SearchHit sourceHit(String source) {
    SearchHit hit = new SearchHit(1);
    hit.sourceRef(new BytesArray(source));
    return hit;
  }

  private static RenderedSearchTemplate queriedTemplate(
      String query, List<String> highlights, List<String> queriedFields) {
    return new RenderedSearchTemplate(
        QueryBuilders.matchAllQuery(),
        null,
        null,
        null,
        highlights,
        true,
        queriedFields,
        query,
        Map.of(),
        1,
        List.of(),
        List.of(),
        identitySources(queriedFields),
        null,
        List.of(),
        null);
  }

  private static RenderedSearchTemplate queriedNameTemplate(String query) {
    return new RenderedSearchTemplate(
        QueryBuilders.matchAllQuery(),
        null,
        null,
        null,
        List.of("name"),
        true,
        List.of("name"),
        query,
        Map.of(),
        1,
        List.of(),
        List.of(),
        identitySources(List.of("name")),
        null,
        List.of(),
        null);
  }

  private static RenderedSearchTemplate synonymTemplate(String query, List<String> synonyms) {
    List<String> fields = List.of("name", "description");
    return new RenderedSearchTemplate(
        QueryBuilders.matchAllQuery(),
        null,
        null,
        null,
        fields,
        true,
        fields,
        query,
        Map.of(),
        1,
        List.of(),
        List.of(),
        identitySources(fields),
        null,
        synonyms,
        null);
  }

  private static Map<String, List<String>> identitySources(List<String> fields) {
    Map<String, List<String>> sources = new LinkedHashMap<>();
    for (String field : fields) {
      sources.put(field, List.of(field));
    }
    return sources;
  }

  private static int occurrences(String value, String needle) {
    return value.split(java.util.regex.Pattern.quote(needle), -1).length - 1;
  }
}

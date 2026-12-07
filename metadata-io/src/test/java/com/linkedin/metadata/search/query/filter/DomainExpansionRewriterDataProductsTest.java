package com.linkedin.metadata.search.query.filter;

import static com.linkedin.metadata.search.utils.QueryUtils.EMPTY_FILTER;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.config.resolver.ConfigKeyConstants;
import com.linkedin.metadata.config.search.DomainExpansionRewriterConfiguration;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.graph.cache.EntityGraphBinding;
import com.linkedin.metadata.graph.cache.EntityGraphCache;
import com.linkedin.metadata.graph.cache.GraphReadResult;
import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.KnownEntityGraph;
import com.linkedin.metadata.graph.cache.ReadMissReason;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.RelationshipFilter;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver.Intent;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFieldModel;
import com.linkedin.metadata.search.elasticsearch.query.filter.DomainExpansionRewriter;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriterContext;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriterSearchType;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.TermsQueryBuilder;
import org.slf4j.LoggerFactory;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DomainExpansionRewriterDataProductsTest {
  private static final String DOMAINS = "domains.keyword";
  private static final String DATA_PRODUCTS = "dataProduct.keyword";
  private static final String PARENT = "urn:li:domain:parent";
  private static final String CHILD = "urn:li:domain:child";
  private static final String DP1 = "urn:li:dataProduct:dp1";
  private static final String DP2 = "urn:li:dataProduct:dp2";
  private static final String DP3 = "urn:li:dataProduct:dp3";
  // DomainDataProductExpansion is package-private, so its logger is looked up by name.
  private static final String DATA_PRODUCT_EXPANSION_LOGGER =
      "com.linkedin.metadata.search.elasticsearch.query.filter.DomainDataProductExpansion";

  private OperationContext opContext;
  private OperationContext flagOnContext;
  private EntityRegistry entityRegistry;
  private CachingAspectRetriever aspectRetriever;
  private GraphRetriever graphRetriever;
  private List<String> dataProductsToReturn;

  @BeforeMethod
  public void init() {
    entityRegistry = new TestEntityRegistry();
    aspectRetriever = mock(CachingAspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
    graphRetriever = spy(GraphRetriever.class);
    opContext = context(EntityGraphCache.NO_OP);
    flagOnContext = withFlag(opContext, true);
    dataProductsToReturn = List.of(DP1, DP2);
    when(graphRetriever.scrollRelatedEntities(
            any(), any(), any(), any(), any(), any(), any(), any(), anyInt(), any(), any()))
        .thenAnswer(
            invocation -> {
              Set<String> relationshipTypes = invocation.getArgument(4);
              if (relationshipTypes.contains("IsPartOf")) {
                return new RelatedEntitiesScrollResult(
                    1,
                    1,
                    null,
                    List.of(
                        new RelatedEntities(
                            "IsPartOf", CHILD, PARENT, RelationshipDirection.INCOMING, null)));
              }
              List<RelatedEntities> entities = new ArrayList<>();
              // Only a correctly oriented lookup finds data products, so a swapped or INCOMING
              // call makes the positive tests fail.
              boolean correctLookup =
                  Set.of("dataProduct").equals(invocation.getArgument(0))
                      && EMPTY_FILTER.equals(invocation.getArgument(1))
                      && Set.of("domain").equals(invocation.getArgument(2))
                      && domainUrnsOf(invocation.getArgument(3)).equals(Set.of(PARENT, CHILD))
                      && RelationshipDirection.OUTGOING
                          == ((RelationshipFilter) invocation.getArgument(5)).getDirection();
              for (String dp : correctLookup ? dataProductsToReturn : List.<String>of()) {
                entities.add(
                    new RelatedEntities(
                        "AssociatedWith",
                        dp,
                        dp.equals(DP2) ? CHILD : PARENT,
                        RelationshipDirection.OUTGOING,
                        null));
              }
              return new RelatedEntitiesScrollResult(
                  entities.size(), entities.size(), null, entities);
            });
  }

  private OperationContext context(EntityGraphCache entityGraphCache) {
    return TestOperationContexts.systemContext(
        null,
        null,
        null,
        () -> entityRegistry,
        () ->
            io.datahubproject.metadata.context.RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(() -> entityRegistry))
                .graphRetriever(graphRetriever)
                .searchRetriever(SearchRetriever.EMPTY)
                .entityGraphCache(entityGraphCache)
                .build(),
        null,
        null,
        null);
  }

  /**
   * A context whose domainDataProduct graph answers an expand of one domain with its entry in
   * {@code resultsByDomain}, and with {@code ABSENT} for a domain that has no entry, like a
   * snapshot that does not hold it.
   */
  private OperationContext withDataProductGraph(Map<String, GraphReadResult> resultsByDomain) {
    EntityGraphCache cache = mock(EntityGraphCache.class);
    when(cache.bindingForKnownGraph(KnownEntityGraph.DOMAIN_DATA_PRODUCT))
        .thenReturn(
            Optional.of(
                EntityGraphBinding.builder()
                    .graphId("domainDataProduct")
                    .source(GraphSnapshotSource.SEARCH)
                    .build()));
    when(cache.expand(
            eq("domainDataProduct"),
            eq(GraphSnapshotSource.SEARCH),
            eq(TraversalDirection.REVERSE),
            any(),
            anyInt(),
            anyInt(),
            any()))
        .thenAnswer(
            invocation -> {
              Collection<String> roots = invocation.getArgument(3);
              assertEquals(roots.size(), 1, roots.toString());
              return resultsByDomain.getOrDefault(
                  roots.iterator().next(), GraphReadResult.miss(ReadMissReason.ABSENT));
            });
    return context(cache);
  }

  private static Set<String> domainUrnsOf(Filter filter) {
    Criterion criterion = filter.getOr().get(0).getAnd().get(0);
    assertEquals(criterion.getField(), "urn");
    assertEquals(criterion.getCondition(), Condition.EQUAL);
    return new HashSet<>(criterion.getValues());
  }

  private static OperationContext withFlag(OperationContext context, boolean enabled) {
    return TestOperationContexts.withConfigOverride(
        context,
        ConfigKeyConstants.SearchService.QueryFilterRewriter.DomainExpansion.INCLUDE_DATA_PRODUCTS,
        enabled);
  }

  private static DomainExpansionRewriter rewriter(boolean includeDataProducts, int limit) {
    return DomainExpansionRewriter.builder()
        .config(new DomainExpansionRewriterConfiguration(false, 100, limit, includeDataProducts))
        .build();
  }

  private static <T extends QueryBuilder> T rewrite(
      DomainExpansionRewriter rewriter, OperationContext context, Condition condition, T query) {
    return rewriter.rewrite(
        context,
        QueryFilterRewriterContext.builder()
            .condition(condition)
            .searchType(QueryFilterRewriterSearchType.FULLTEXT_SEARCH)
            .queryFilterRewriteChain(mock(QueryFilterRewriteChain.class))
            .build(false),
        query);
  }

  private static Set<String> values(QueryBuilder query) {
    return ((TermsQueryBuilder) query)
        .values().stream().map(Object::toString).collect(Collectors.toSet());
  }

  private void verifyNoDataProductLookup() {
    verify(graphRetriever, never())
        .scrollRelatedEntities(
            any(),
            any(),
            any(),
            any(),
            eq(Set.of("AssociatedWith")),
            any(),
            any(),
            any(),
            anyInt(),
            any(),
            any());
  }

  @Test
  public void testDataProductLookupArguments() {
    rewrite(
        rewriter(true, 100),
        opContext,
        Condition.DESCENDANTS_INCL,
        QueryBuilders.termsQuery(DOMAINS, PARENT));

    ArgumentCaptor<Set<String>> sourceTypes = ArgumentCaptor.forClass(Set.class);
    ArgumentCaptor<Filter> sourceFilter = ArgumentCaptor.forClass(Filter.class);
    ArgumentCaptor<Set<String>> destinationTypes = ArgumentCaptor.forClass(Set.class);
    ArgumentCaptor<Filter> destinationFilter = ArgumentCaptor.forClass(Filter.class);
    ArgumentCaptor<Set<String>> relationshipTypes = ArgumentCaptor.forClass(Set.class);
    ArgumentCaptor<RelationshipFilter> relationshipFilter =
        ArgumentCaptor.forClass(RelationshipFilter.class);
    verify(graphRetriever, atLeastOnce())
        .scrollRelatedEntities(
            sourceTypes.capture(),
            sourceFilter.capture(),
            destinationTypes.capture(),
            destinationFilter.capture(),
            relationshipTypes.capture(),
            relationshipFilter.capture(),
            any(),
            any(),
            anyInt(),
            any(),
            any());
    int i = relationshipTypes.getAllValues().indexOf(Set.of("AssociatedWith"));
    assertTrue(i >= 0, "Expected an AssociatedWith lookup");
    assertEquals(sourceTypes.getAllValues().get(i), Set.of("dataProduct"));
    assertEquals(sourceFilter.getAllValues().get(i), EMPTY_FILTER);
    assertEquals(destinationTypes.getAllValues().get(i), Set.of("domain"));
    assertEquals(domainUrnsOf(destinationFilter.getAllValues().get(i)), Set.of(PARENT, CHILD));
    assertEquals(
        relationshipFilter.getAllValues().get(i).getDirection(), RelationshipDirection.OUTGOING);
  }

  @Test
  public void testFlagOffUnchanged() {
    QueryBuilder result =
        rewrite(
            rewriter(false, 100),
            opContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.termsQuery(DOMAINS, PARENT));
    assertTrue(result instanceof TermsQueryBuilder);
    assertEquals(((TermsQueryBuilder) result).fieldName(), DOMAINS);
    assertEquals(values(result), Set.of(PARENT, CHILD));
    verifyNoDataProductLookup();
  }

  @Test
  public void testFlagOnAddsDataProducts() {
    TermsQueryBuilder input = QueryBuilders.termsQuery(DOMAINS, PARENT).queryName("q");
    QueryBuilder result =
        rewrite(rewriter(true, 100), opContext, Condition.DESCENDANTS_INCL, input);
    assertTrue(result instanceof BoolQueryBuilder, "Expected bool, got " + result);
    BoolQueryBuilder bool = (BoolQueryBuilder) result;
    assertEquals(bool.should().size(), 2);
    assertEquals(bool.minimumShouldMatch(), "1");
    assertEquals(bool.queryName(), "q");
    TermsQueryBuilder domains = (TermsQueryBuilder) bool.should().get(0);
    TermsQueryBuilder dataProducts = (TermsQueryBuilder) bool.should().get(1);
    assertEquals(domains.fieldName(), DOMAINS);
    assertEquals(values(domains), Set.of(PARENT, CHILD));
    assertEquals(dataProducts.fieldName(), DATA_PRODUCTS);
    assertEquals(values(dataProducts), Set.of(DP1, DP2));
  }

  /**
   * The scroll fallback follows the scroll id to the next page and keeps a data product that
   * appears on both pages once.
   */
  @Test
  public void testScrollFallbackFollowsPages() {
    doAnswer(
            invocation -> {
              Set<String> relationshipTypes = invocation.getArgument(4);
              if (relationshipTypes.contains("IsPartOf")) {
                return new RelatedEntitiesScrollResult(
                    1,
                    1,
                    null,
                    List.of(
                        new RelatedEntities(
                            "IsPartOf", CHILD, PARENT, RelationshipDirection.INCOMING, null)));
              }
              String scrollId = invocation.getArgument(7);
              if (scrollId == null) {
                return new RelatedEntitiesScrollResult(
                    2,
                    1,
                    "page-2",
                    List.of(
                        new RelatedEntities(
                            "AssociatedWith", DP1, PARENT, RelationshipDirection.OUTGOING, null)));
              }
              assertEquals(scrollId, "page-2");
              return new RelatedEntitiesScrollResult(
                  2,
                  2,
                  null,
                  List.of(
                      new RelatedEntities(
                          "AssociatedWith", DP1, CHILD, RelationshipDirection.OUTGOING, null),
                      new RelatedEntities(
                          "AssociatedWith", DP2, CHILD, RelationshipDirection.OUTGOING, null)));
            })
        .when(graphRetriever)
        .scrollRelatedEntities(
            any(), any(), any(), any(), any(), any(), any(), any(), anyInt(), any(), any());

    QueryBuilder result =
        rewrite(
            rewriter(true, 100),
            opContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.termsQuery(DOMAINS, PARENT));

    BoolQueryBuilder bool = (BoolQueryBuilder) result;
    TermsQueryBuilder dataProducts = (TermsQueryBuilder) bool.should().get(1);
    assertEquals(dataProducts.values().size(), 2);
    assertEquals(values(dataProducts), Set.of(DP1, DP2));
    ArgumentCaptor<String> scrollIds = ArgumentCaptor.forClass(String.class);
    verify(graphRetriever, times(2))
        .scrollRelatedEntities(
            any(),
            any(),
            any(),
            any(),
            eq(Set.of("AssociatedWith")),
            any(),
            any(),
            scrollIds.capture(),
            anyInt(),
            any(),
            any());
    assertEquals(scrollIds.getAllValues(), java.util.Arrays.asList(null, "page-2"));
  }

  @Test
  public void testFlagOnNoDataProducts() {
    dataProductsToReturn = List.of();
    QueryBuilder result =
        rewrite(
            rewriter(true, 100),
            opContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.termsQuery(DOMAINS, PARENT));
    assertTrue(result instanceof TermsQueryBuilder);
    assertEquals(values(result), Set.of(PARENT, CHILD));
  }

  @Test
  public void testUnsetConditionDoesNotAddDataProducts() {
    QueryBuilder result =
        rewrite(rewriter(true, 100), opContext, null, QueryBuilders.termsQuery(DOMAINS, PARENT));
    assertTrue(result instanceof TermsQueryBuilder);
    assertEquals(values(result), Set.of(PARENT, CHILD));
    verifyNoDataProductLookup();
  }

  @Test
  public void testOtherConditionsUnchanged() {
    for (Condition condition :
        List.of(Condition.EQUAL, Condition.ANCESTORS_INCL, Condition.RELATED_INCL)) {
      QueryBuilder result =
          rewrite(
              rewriter(true, 100), opContext, condition, QueryBuilders.termsQuery(DOMAINS, PARENT));
      assertFalse(result instanceof BoolQueryBuilder, "Condition " + condition);
    }
    verifyNoDataProductLookup();
  }

  @Test
  public void testBudget() {
    dataProductsToReturn = List.of(DP1, DP2, DP3);
    BoolQueryBuilder result =
        rewrite(
            rewriter(true, 3),
            opContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery(DOMAINS, PARENT)));
    BoolQueryBuilder inner = (BoolQueryBuilder) result.filter().get(0);
    assertEquals(values(inner.should().get(1)).size(), 1);
  }

  @Test
  public void testTruncationWarningOnlyWhenDataProductLeftOut() {
    // Two domains (PARENT, CHILD) plus two data products fill a limit of 4 exactly.
    List<ILoggingEvent> exact =
        captureWarnings(
            () -> {
              QueryBuilder result =
                  rewrite(
                      rewriter(true, 4),
                      opContext,
                      Condition.DESCENDANTS_INCL,
                      QueryBuilders.termsQuery(DOMAINS, PARENT));
              assertEquals(values(((BoolQueryBuilder) result).should().get(1)), Set.of(DP1, DP2));
            });
    assertTrue(exact.isEmpty(), exact.toString());

    List<ILoggingEvent> truncated =
        captureWarnings(
            () ->
                rewrite(
                    rewriter(true, 3),
                    opContext,
                    Condition.DESCENDANTS_INCL,
                    QueryBuilders.termsQuery(DOMAINS, PARENT)));
    assertEquals(truncated.size(), 1, truncated.toString());
  }

  private static List<ILoggingEvent> captureWarnings(Runnable action) {
    Logger logger = (Logger) LoggerFactory.getLogger(DATA_PRODUCT_EXPANSION_LOGGER);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.detachAppender(appender);
    }
    return appender.list.stream()
        .filter(event -> event.getLevel() == Level.WARN)
        .collect(Collectors.toList());
  }

  @Test
  public void testBudgetExhaustedByDomains() {
    QueryBuilder result =
        rewrite(
            rewriter(true, 2),
            opContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.termsQuery(DOMAINS, PARENT));
    assertTrue(result instanceof TermsQueryBuilder);
    verifyNoDataProductLookup();
  }

  @Test
  public void testV3FieldNames() {
    var resolver =
        V3SearchFieldModel.forSearchableEntities(opContext.getEntityRegistry()).resolver();
    String domainField = resolver.exactPath("domains", Intent.FILTER);
    QueryBuilder result =
        rewrite(
            rewriter(true, 100),
            opContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.termsQuery(domainField, PARENT));
    BoolQueryBuilder bool = (BoolQueryBuilder) result;
    assertEquals(
        ((TermsQueryBuilder) bool.should().get(1)).fieldName(),
        resolver.exactPath("dataProduct", Intent.FILTER));
  }

  @Test
  public void testNestedBoolRewritten() {
    BoolQueryBuilder result =
        rewrite(
            rewriter(true, 100),
            opContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery(DOMAINS, PARENT)));
    assertEquals(result.filter().size(), 1);
    BoolQueryBuilder inner = (BoolQueryBuilder) result.filter().get(0);
    assertEquals(inner.should().size(), 2);
  }

  @Test
  public void testOperationOverrideEnables() {
    QueryBuilder enabled =
        rewrite(
            rewriter(false, 100),
            flagOnContext,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.termsQuery(DOMAINS, PARENT));
    assertTrue(enabled instanceof BoolQueryBuilder);

    QueryBuilder disabled =
        rewrite(
            rewriter(true, 100),
            withFlag(opContext, false),
            Condition.DESCENDANTS_INCL,
            QueryBuilders.termsQuery(DOMAINS, PARENT));
    assertTrue(disabled instanceof TermsQueryBuilder);
  }

  @Test
  public void testDataProductsFromGraphCache() {
    OperationContext cached =
        withDataProductGraph(
            Map.of(
                PARENT, GraphReadResult.fromVertices(Set.of(PARENT, DP1)),
                CHILD, GraphReadResult.fromVertices(Set.of(CHILD, DP3))));
    BoolQueryBuilder result =
        rewrite(
            rewriter(true, 100),
            cached,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery(DOMAINS, PARENT)));
    BoolQueryBuilder inner = (BoolQueryBuilder) result.filter().get(0);
    assertEquals(values(inner.should().get(1)), Set.of(DP1, DP3));
    verifyNoDataProductLookup();
  }

  /** The graph does not hold a domain without data products; that domain adds none. */
  @Test
  public void testGraphCacheDomainWithoutDataProducts() {
    OperationContext cached =
        withDataProductGraph(Map.of(PARENT, GraphReadResult.fromVertices(Set.of(PARENT, DP1))));
    BoolQueryBuilder result =
        rewrite(
            rewriter(true, 100),
            cached,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery(DOMAINS, PARENT)));
    BoolQueryBuilder inner = (BoolQueryBuilder) result.filter().get(0);
    assertEquals(values(inner.should().get(1)), Set.of(DP1));
    verifyNoDataProductLookup();
  }

  /** No domain found in the graph may also mean there is no snapshot, so the scroll decides. */
  @Test
  public void testGraphCacheNoDomainFoundFallsBackToScroll() {
    BoolQueryBuilder result =
        rewrite(
            rewriter(true, 100),
            withDataProductGraph(Map.of()),
            Condition.DESCENDANTS_INCL,
            QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery(DOMAINS, PARENT)));
    BoolQueryBuilder inner = (BoolQueryBuilder) result.filter().get(0);
    assertEquals(values(inner.should().get(1)), Set.of(DP1, DP2));
  }

  @Test
  public void testGraphCacheMissFallsBackToScroll() {
    OperationContext missed =
        withDataProductGraph(
            Map.of(
                PARENT, GraphReadResult.fromVertices(Set.of(PARENT, DP1)),
                CHILD, GraphReadResult.miss(ReadMissReason.STALE_BLOCKED)));
    BoolQueryBuilder result =
        rewrite(
            rewriter(true, 100),
            missed,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery(DOMAINS, PARENT)));
    BoolQueryBuilder inner = (BoolQueryBuilder) result.filter().get(0);
    assertEquals(values(inner.should().get(1)), Set.of(DP1, DP2));
  }

  /** More cached data products than the budget: the scroll truncates and warns instead. */
  @Test
  public void testGraphCacheOverBudgetFallsBackToScroll() {
    OperationContext cached =
        withDataProductGraph(
            Map.of(PARENT, GraphReadResult.fromVertices(Set.of(PARENT, DP1, DP2, DP3))));
    BoolQueryBuilder result =
        rewrite(
            rewriter(true, 3),
            cached,
            Condition.DESCENDANTS_INCL,
            QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery(DOMAINS, PARENT)));
    BoolQueryBuilder inner = (BoolQueryBuilder) result.filter().get(0);
    assertEquals(values(inner.should().get(1)).size(), 1);
    verify(graphRetriever, atLeastOnce())
        .scrollRelatedEntities(
            any(),
            any(),
            any(),
            any(),
            eq(Set.of("AssociatedWith")),
            any(),
            any(),
            any(),
            anyInt(),
            any(),
            any());
  }
}

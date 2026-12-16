package com.linkedin.metadata.search.utils;

import static io.datahubproject.test.search.SearchTestUtils.TEST_OS_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.Sha256UrnEntityDocumentIdHasher;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFieldModel;
import com.linkedin.metadata.search.elasticsearch.query.ESSearchDAO;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchRequestHandler;
import com.linkedin.metadata.search.hybrid.HybridSearchResultReranker;
import com.linkedin.metadata.service.LifecycleStageTypeService;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Superseded versions in hidden stages stay visible only to callers that ask for hidden stages. */
public class ESUtilsNonLatestFilterTest {

  private static final String DRAFT = "urn:li:lifecycleStageType:DRAFT";
  private static final String ARCHIVED = "urn:li:lifecycleStageType:ARCHIVED";
  private static final String RETIRED = "urn:li:lifecycleStageType:RETIRED";

  private LifecycleStageTypeService previousService;

  @BeforeMethod
  public void wireStages() {
    previousService = ESUtils.getLifecycleStageTypeService();
    LifecycleStageTypeService service = mock(LifecycleStageTypeService.class);
    // Mirrors the service: every lookup includes the stages hidden for all entity types
    when(service.getHiddenStageUrns(Set.of("glossaryTerm")))
        .thenReturn(Set.of(DRAFT, ARCHIVED, RETIRED));
    when(service.getHiddenStageUrns(Set.of("dataset"))).thenReturn(Set.of(RETIRED));
    when(service.getHiddenStageUrns(Set.of())).thenReturn(Set.of(RETIRED));
    ESUtils.setLifecycleStageTypeService(service);
  }

  @AfterMethod(alwaysRun = true)
  public void unwireStages() {
    ESUtils.setLifecycleStageTypeService(previousService);
  }

  @Test
  public void testHiddenStageNonLatestAdmittedWhenAskingForHiddenStages() {
    BoolQueryBuilder nonLatest =
        nonLatestClause(flags -> flags.setIncludeHiddenLifecycleStages(true), null);

    assertEquals(nonLatest.should().size(), 3, nonLatest.toString());
    assertAdmitsNonLatestInStages(
        nonLatest.should().get(2), "lifecycleStage.keyword", DRAFT, ARCHIVED, RETIRED);
  }

  @Test
  public void testV3ReadsMatchTheStageOnTheKeywordRoot() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    SearchFieldResolver v3 =
        V3SearchFieldModel.forSearchableEntities(opContext.getEntityRegistry()).resolver();
    BoolQueryBuilder nonLatest =
        nonLatestClause(flags -> flags.setIncludeHiddenLifecycleStages(true), v3);

    String json = nonLatest.should().get(2).toString();
    assertTrue(json.contains("\"lifecycleStage\""), json);
    assertFalse(json.contains("lifecycleStage.keyword"), json);
  }

  @Test
  public void testFilterMapAdmitsStageHiddenOnlyForTheSearchedType() {
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization()
            .withSearchFlags(
                flags ->
                    flags.setFilterNonLatestVersions(true).setIncludeHiddenLifecycleStages(true));
    String forSearchedType =
        ESUtils.buildFilterMap(
                null,
                false,
                new HashMap<>(),
                opContext,
                QueryFilterRewriteChain.EMPTY,
                null,
                List.of("glossaryTerm"))
            .toString();
    String forOtherType =
        ESUtils.buildFilterMap(
                null,
                false,
                new HashMap<>(),
                opContext,
                QueryFilterRewriteChain.EMPTY,
                null,
                List.of("dataset"))
            .toString();

    assertTrue(forSearchedType.contains(DRAFT), forSearchedType);
    assertFalse(forOtherType.contains(DRAFT), forOtherType);
  }

  @Test
  public void testNoExtraClauseByDefault() {
    assertEquals(nonLatestClause(flags -> flags, null).should().size(), 2);
  }

  @Test
  public void testWithoutEntityNamesOnlyStagesHiddenForEveryTypeAreAdmitted() {
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization()
            .withSearchFlags(
                flags ->
                    flags.setFilterNonLatestVersions(true).setIncludeHiddenLifecycleStages(true));
    BoolQueryBuilder query =
        ESUtils.buildFilterQuery(
            null, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);

    BoolQueryBuilder nonLatest = (BoolQueryBuilder) query.must().get(0);
    assertEquals(nonLatest.should().size(), 3, query.toString());
    String admitted = nonLatest.should().get(2).toString();
    assertTrue(admitted.contains(RETIRED), admitted);
    assertFalse(admitted.contains(DRAFT), admitted);
  }

  @Test
  public void testDocCountOnV3MatchesTheStageOnTheKeywordRoot() {
    ElasticSearchConfiguration v3Config =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .entityIndex(
                EntityIndexConfiguration.builder()
                    .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
                    .build())
            .build();

    String count =
        docCountQuery(
            v3Config,
            flags -> flags.setFilterNonLatestVersions(true).setIncludeHiddenLifecycleStages(true));

    assertTrue(count.contains(DRAFT), count);
    assertTrue(count.contains("\"lifecycleStage\""), count);
    assertFalse(count.contains("lifecycleStage.keyword"), count);
  }

  @Test
  public void testDocCountOnV2MatchesTheStageOnKeyword() {
    ElasticSearchConfiguration v2Config =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .entityIndex(
                EntityIndexConfiguration.builder()
                    .v2(EntityIndexVersionConfiguration.builder().enabled(true).build())
                    .v3(EntityIndexVersionConfiguration.builder().enabled(false).build())
                    .build())
            .build();

    String count =
        docCountQuery(
            v2Config,
            flags -> flags.setFilterNonLatestVersions(true).setIncludeHiddenLifecycleStages(true));

    assertTrue(count.contains(DRAFT), count);
    assertTrue(count.contains("lifecycleStage.keyword"), count);
  }

  @Test
  public void testSoftDeletedSupersededDraftStaysHidden() {
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization()
            .withSearchFlags(
                flags ->
                    flags
                        .setFilterNonLatestVersions(true)
                        .setIncludeHiddenLifecycleStages(true)
                        .setIncludeSoftDeleted(false));
    BoolQueryBuilder query =
        SearchRequestHandler.getFilterQuery(
            opContext,
            List.of("glossaryTerm"),
            null,
            new HashMap<>(),
            QueryFilterRewriteChain.EMPTY);

    // The admitted hidden-stage branch sits inside the non-latest must; the soft-delete
    // exclusion sits beside it, so a removed draft is excluded however it matched the must.
    BoolQueryBuilder nonLatest = (BoolQueryBuilder) query.must().get(0);
    assertEquals(nonLatest.should().size(), 3, query.toString());
    assertEquals(query.mustNot().size(), 1, query.toString());
    String excluded = query.mustNot().get(0).toString();
    assertTrue(excluded.contains("\"removed\""), excluded);
    assertTrue(excluded.contains("\"value\" : true"), excluded);
  }

  @Test
  public void testExplicitLifecycleStageFilterDoesNotAdmitSupersededVersions() {
    // Without the hidden-stage flag, filtering on a stage shows current members in that stage
    // but never superseded ones: only the flag widens the non-latest clause.
    BoolQueryBuilder query =
        stageFilteredQuery(DRAFT, flags -> flags.setFilterNonLatestVersions(true));

    BoolQueryBuilder nonLatest = (BoolQueryBuilder) query.must().get(0);
    assertEquals(nonLatest.should().size(), 2, query.toString());
  }

  @Test
  public void testExplicitLifecycleStageFilterDoesNotNarrowAdmittedStages() {
    // With the flag, every superseded version in a hidden stage is admitted; the stage filter
    // narrows the results on its own and does not change which stages the clause admits.
    BoolQueryBuilder query =
        stageFilteredQuery(
            DRAFT,
            flags -> flags.setFilterNonLatestVersions(true).setIncludeHiddenLifecycleStages(true));

    BoolQueryBuilder nonLatest = (BoolQueryBuilder) query.must().get(0);
    assertEquals(nonLatest.should().size(), 3, query.toString());
    assertAdmitsNonLatestInStages(
        nonLatest.should().get(2), "lifecycleStage.keyword", DRAFT, ARCHIVED, RETIRED);
  }

  @Test
  public void testUnversionedMeansNoIsLatest() {
    String unversioned = nonLatestClause(flags -> flags, null).should().get(1).toString();

    assertTrue(unversioned.contains("isLatest"), unversioned);
    assertFalse(unversioned.contains("versionSet"), unversioned);
  }

  private static BoolQueryBuilder stageFilteredQuery(
      String stageUrn, UnaryOperator<SearchFlags> flagSetter) {
    Filter stageFilter = QueryUtils.newFilter("lifecycleStage", stageUrn);
    return SearchRequestHandler.getFilterQuery(
        TestOperationContexts.systemContextNoSearchAuthorization().withSearchFlags(flagSetter),
        List.of("glossaryTerm"),
        stageFilter,
        new HashMap<>(),
        QueryFilterRewriteChain.EMPTY);
  }

  private static String docCountQuery(
      ElasticSearchConfiguration config, UnaryOperator<SearchFlags> flagSetter) {
    OperationContext opContext =
        TestOperationContexts.withFixedSearchClient(
                TestOperationContexts.systemContextNoSearchAuthorization(),
                mock(SearchClientShim.class))
            .withSearchFlags(flagSetter);
    ESSearchDAO dao =
        new ESSearchDAO(
            false,
            config,
            null,
            QueryFilterRewriteChain.EMPTY,
            false,
            TEST_SEARCH_SERVICE_CONFIG,
            new Sha256UrnEntityDocumentIdHasher(),
            mock(HybridSearchResultReranker.class),
            null);
    return dao.buildDocCountRequest(opContext, "glossaryTerm", null).query().toString();
  }

  private static BoolQueryBuilder nonLatestClause(
      UnaryOperator<SearchFlags> flagSetter, @Nullable SearchFieldResolver v3FieldResolver) {
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization()
            .withSearchFlags(
                flags -> {
                  flags.setFilterNonLatestVersions(true);
                  return flagSetter.apply(flags);
                });
    BoolQueryBuilder query =
        ESUtils.buildFilterQuery(
            null,
            false,
            new HashMap<>(),
            opContext,
            QueryFilterRewriteChain.EMPTY,
            v3FieldResolver,
            List.of("glossaryTerm"));
    return (BoolQueryBuilder) query.must().get(0);
  }

  private static void assertAdmitsNonLatestInStages(
      QueryBuilder clause, String stageField, String... stages) {
    String json = clause.toString();
    assertTrue(json.contains("isLatest"), json);
    assertTrue(json.contains("\"value\" : false"), json);
    assertTrue(json.contains(stageField), json);
    for (String stage : stages) {
      assertTrue(json.contains(stage), json);
    }
  }
}

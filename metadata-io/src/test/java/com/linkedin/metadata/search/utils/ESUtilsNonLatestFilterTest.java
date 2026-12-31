package com.linkedin.metadata.search.utils;

import static io.datahubproject.test.search.SearchTestUtils.TEST_OS_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static org.mockito.Mockito.mock;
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
import com.linkedin.metadata.search.hybrid.HybridSearchResultReranker;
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
import org.testng.annotations.Test;

/** Superseded versions in hidden stages stay visible only to callers that ask for hidden stages. */
public class ESUtilsNonLatestFilterTest {

  private static final String DRAFT = "urn:li:lifecycleStageType:DRAFT";
  private static final String ARCHIVED = "urn:li:lifecycleStageType:ARCHIVED";
  private static final String RETIRED = "urn:li:lifecycleStageType:RETIRED";

  // The stages the lifecycle service reports hidden for glossaryTerm. Passed in explicitly so the
  // test never touches the static service, which classes running in parallel also read.
  private static final Set<String> GLOSSARY_TERM_HIDDEN = Set.of(DRAFT, ARCHIVED, RETIRED);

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
  public void testNoExtraClauseByDefault() {
    // Hidden stages are known, but the caller did not ask for them
    assertEquals(nonLatestClause(flags -> flags, null).should().size(), 2);
  }

  @Test
  public void testDocCountOnV3UsesV3FieldNames() {
    ElasticSearchConfiguration v3Config =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .entityIndex(
                EntityIndexConfiguration.builder()
                    .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
                    .build())
            .build();

    // The count goes through the cached handler, so the stage filter lands on the V3 keyword root,
    // the same field the hidden-stage clause uses on V3.
    String count = docCountQuery(v3Config, QueryUtils.newFilter("lifecycleStage", DRAFT));

    assertTrue(count.contains(DRAFT), count);
    assertTrue(count.contains("\"lifecycleStage\""), count);
    assertFalse(count.contains("lifecycleStage.keyword"), count);
  }

  @Test
  public void testDocCountOnV2UsesKeywordFields() {
    ElasticSearchConfiguration v2Config =
        TEST_OS_SEARCH_CONFIG.toBuilder()
            .entityIndex(
                EntityIndexConfiguration.builder()
                    .v2(EntityIndexVersionConfiguration.builder().enabled(true).build())
                    .v3(EntityIndexVersionConfiguration.builder().enabled(false).build())
                    .build())
            .build();

    String count = docCountQuery(v2Config, QueryUtils.newFilter("lifecycleStage", DRAFT));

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
    BoolQueryBuilder query = glossaryTermFilterQuery(opContext, null);

    // The admitted hidden-stage branch sits inside the non-latest must; the soft-delete
    // exclusion sits beside it, so a removed draft is excluded however it matched the must.
    BoolQueryBuilder nonLatest = nonLatestClauseOf(query);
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

    BoolQueryBuilder nonLatest = nonLatestClauseOf(query);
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

    BoolQueryBuilder nonLatest = nonLatestClauseOf(query);
    assertEquals(nonLatest.should().size(), 3, query.toString());
    assertAdmitsNonLatestInStages(
        nonLatest.should().get(2), "lifecycleStage.keyword", DRAFT, ARCHIVED, RETIRED);
  }

  @Test
  public void testSnapshotsStayHiddenWhenHiddenStagesAreRequested() {
    BoolQueryBuilder query =
        glossaryTermFilterQuery(
            TestOperationContexts.systemContextNoSearchAuthorization()
                .withSearchFlags(
                    flags ->
                        flags
                            .setFilterNonLatestVersions(true)
                            .setIncludeHiddenLifecycleStages(true)),
            null);

    List<QueryBuilder> excluded = latestVersionClauseOf(query).mustNot();
    assertEquals(excluded.size(), 1, query.toString());
    assertTrue(excluded.get(0).toString().contains("isSnapshot"), query.toString());
  }

  @Test
  public void testUnversionedMeansNoIsLatest() {
    String unversioned = nonLatestClause(flags -> flags, null).should().get(1).toString();

    assertTrue(unversioned.contains("isLatest"), unversioned);
    assertFalse(unversioned.contains("versionSet"), unversioned);
  }

  private static BoolQueryBuilder stageFilteredQuery(
      String stageUrn, UnaryOperator<SearchFlags> flagSetter) {
    return glossaryTermFilterQuery(
        TestOperationContexts.systemContextNoSearchAuthorization().withSearchFlags(flagSetter),
        QueryUtils.newFilter("lifecycleStage", stageUrn));
  }

  /** What SearchRequestHandler.getFilterQuery builds for glossaryTerm, with its hidden stages. */
  private static BoolQueryBuilder glossaryTermFilterQuery(
      OperationContext opContext, @Nullable Filter filter) {
    BoolQueryBuilder filterQuery =
        ESUtils.buildFilterQuery(
            filter,
            false,
            new HashMap<>(),
            opContext,
            QueryFilterRewriteChain.EMPTY,
            null,
            GLOSSARY_TERM_HIDDEN);
    return ESUtils.applyDefaultSearchFilters(
        opContext, List.of("glossaryTerm"), filter, filterQuery, GLOSSARY_TERM_HIDDEN);
  }

  private static String docCountQuery(ElasticSearchConfiguration config, Filter filter) {
    OperationContext opContext =
        TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            mock(SearchClientShim.class));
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
    return dao.buildDocCountRequest(opContext, "glossaryTerm", filter).query().toString();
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
            GLOSSARY_TERM_HIDDEN);
    return nonLatestClauseOf(query);
  }

  /** The non-latest clause, which sits beside the snapshot exclusion in the first must. */
  private static BoolQueryBuilder nonLatestClauseOf(BoolQueryBuilder query) {
    return (BoolQueryBuilder) latestVersionClauseOf(query).must().get(0);
  }

  private static BoolQueryBuilder latestVersionClauseOf(BoolQueryBuilder query) {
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

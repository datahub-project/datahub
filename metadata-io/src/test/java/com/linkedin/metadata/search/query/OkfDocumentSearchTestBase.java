package com.linkedin.metadata.search.query;

import static com.linkedin.metadata.Constants.DOCUMENT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;
import static io.datahubproject.test.search.SearchTestUtils.DEFAULT_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingMappingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingSettingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.syncAfterWrite;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.SearchWriteAccess;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.SettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.UpdateIndicesV3Strategy;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.query.ESBrowseDAO;
import com.linkedin.metadata.search.elasticsearch.query.ESSearchDAO;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFixtures;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateGates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSurfaces;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.service.UpdateIndicesStrategy;
import com.linkedin.metadata.service.UpdateIndicesV2Strategy;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.PegasusUtils;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.okf.OkfBundle;
import com.linkedin.okf.OkfProperties;
import com.linkedin.test.metadata.aspect.batch.TestMCL;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.client.RequestOptions;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Search over the {@code okfProperties} fields of OKF documents, run against each engine's test
 * container, on Search V2 or on Search V3 keyword reads (see {@link #isSearchV3()}). Documents are
 * written through that version's update-indices strategy only.
 *
 * <p>The filters use the fields and conditions {@code searchDocuments} builds for its OKF inputs.
 */
public abstract class OkfDocumentSearchTestBase extends AbstractTestNGSpringContextTests {

  private static final String ANALYTICS = "https://github.com/example-org/analytics";
  private static final String HANDBOOK = "https://github.com/example-org/handbook";

  // Producers write type and status in whatever case they like
  private static final Urn REVENUE_GUIDE = UrnUtils.getUrn("urn:li:document:okf-revenue-guide");
  private static final Urn CHURN_RUNBOOK = UrnUtils.getUrn("urn:li:document:okf-churn-runbook");
  private static final Urn LEGACY_POLICY = UrnUtils.getUrn("urn:li:document:okf-legacy-policy");
  // Same location as the handbook bundle at its root, under another root path
  private static final Urn ONBOARDING = UrnUtils.getUrn("urn:li:document:okf-onboarding");
  // Declares no status, which OKF reads as stable
  private static final Urn UNDECLARED = UrnUtils.getUrn("urn:li:document:okf-undeclared-status");
  private static final String WAREHOUSE = "https://github.com/example-org/warehouse";
  // Not an OKF concept
  private static final Urn PLAIN = UrnUtils.getUrn("urn:li:document:plain-note");

  private static final long DAY = 24L * 60 * 60 * 1000;
  private static final long NOW = 1_780_000_000_000L;

  private final List<String> createdIndices = new ArrayList<>();
  private OperationContext opContext;
  private ElasticSearchService searchService;

  @Nonnull
  protected abstract SearchClientShim<?> getSearchClient();

  @Nonnull
  protected abstract ESBulkProcessor getBulkProcessor();

  /** Search V3 keyword reads over V3 indices only, or Search V2 over V2 indices only. */
  protected abstract boolean isSearchV3();

  /** The same seeds {@code application.yaml} uses for Search V3 query templates. */
  private static SearchTemplateConfiguration shippedTemplateConfiguration() {
    SearchTemplateConfiguration templates = new SearchTemplateConfiguration();
    templates.setEnabled(true);
    SearchTemplateFixtures.setShippedLimits(templates);
    templates.setDefaults(
        Map.of(
            "fulltext", slot("urn:li:searchTemplate:search"),
            "structured", slot("urn:li:searchTemplate:structured")));
    templates.setSurfaces(
        Map.of(
            SearchTemplateSurfaces.SEARCH_ENTITIES,
            Map.of("fulltext", slot("urn:li:searchTemplate:searchLight")),
            SearchTemplateSurfaces.SCROLL_ENTITIES,
            Map.of("fulltext", slot("urn:li:searchTemplate:search")),
            SearchTemplateSurfaces.AGGREGATE_ENTITIES,
            Map.of("fulltext", slot("urn:li:searchTemplate:search"))));
    return templates;
  }

  private static Map<String, Object> slot(String urn) {
    Map<String, Object> slot = new HashMap<>();
    slot.put("default", urn);
    return slot;
  }

  @BeforeClass
  public void setUp() throws Exception {
    final boolean v3 = isSearchV3();
    final EntityIndexConfiguration entityIndex =
        v3
            ? V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION.toBuilder()
                .v2(EntityIndexVersionConfiguration.builder().enabled(false).build())
                .v3(
                    V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION.getV3().toBuilder()
                        .keywordReadEnabled(true)
                        .build())
                .build()
            : DEFAULT_ENTITY_INDEX_CONFIGURATION;
    ElasticSearchConfiguration config =
        TEST_ES_SEARCH_CONFIG.toBuilder().entityIndex(entityIndex).build();
    if (v3) {
      config =
          config.toBuilder()
              .search(
                  config.getSearch().toBuilder()
                      .v3(new SearchV3Configuration().setTemplates(shippedTemplateConfiguration()))
                      .build())
              .build();
    }
    final IndexConvention indexConvention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver(v3 ? "okfsearchv3" : "okfsearchv2"),
            entityIndex);
    final EntityRegistry entityRegistry = TestOperationContexts.defaultEntityRegistry();
    final MappingsBuilder mappingsBuilder =
        createDelegatingMappingsBuilder(entityIndex, getSearchClient());
    SearchContext.SearchContextBuilder searchContext =
        SearchContext.builder()
            .indexConvention(indexConvention)
            .searchClusterAccess(SearchClusterAccess.fixed(getSearchClient()))
            .searchableFieldTypes(
                ESUtils.buildSearchableFieldTypes(entityRegistry, mappingsBuilder))
            .searchableFieldPaths(ESUtils.buildSearchableFieldPaths(entityRegistry));
    if (v3) {
      searchContext.searchTemplateRuntime(
          new SearchTemplateCoordinator(
              config,
              null,
              new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH),
              ForkJoinPool.commonPool(),
              SearchTemplateComponentRegistry.empty(),
              SearchTemplateGates.none()));
    }
    opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
                entityRegistry, searchContext.build())
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES);

    final ESIndexBuilder indexBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            config,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            getSearchClient());
    final SettingsBuilder settingsBuilder =
        createDelegatingSettingsBuilder(entityIndex, config.getIndex(), indexConvention);
    searchService =
        new ElasticSearchService(
            indexBuilder,
            TEST_SEARCH_SERVICE_CONFIG,
            config,
            mappingsBuilder,
            settingsBuilder,
            new ESSearchDAO(
                false, config, null, QueryFilterRewriteChain.EMPTY, TEST_SEARCH_SERVICE_CONFIG),
            new ESBrowseDAO(
                config, null, QueryFilterRewriteChain.EMPTY, TEST_SEARCH_SERVICE_CONFIG),
            new ESWriteDAO(
                config,
                getSearchClient(),
                getBulkProcessor(),
                SearchWriteAccess.fixed(getBulkProcessor())));

    final String indexName =
        v3
            ? indexConvention.getEntityIndexNameV3(
                opContext, V3IndexKeys.resolve(entityRegistry.getEntitySpec(DOCUMENT_ENTITY_NAME)))
            : indexConvention.getEntityIndexName(opContext, DOCUMENT_ENTITY_NAME);
    final Map<String, Map<String, Object>> mappings =
        mappingsBuilder.getIndexMappings(opContext, List.of()).stream()
            .collect(
                Collectors.toMap(
                    MappingsBuilder.IndexMapping::getIndexName,
                    MappingsBuilder.IndexMapping::getMappings));
    indexBuilder.buildIndex(
        opContext,
        indexBuilder.buildReindexState(
            opContext,
            indexName,
            mappings.get(indexName),
            settingsBuilder.getSettings(config.getIndex(), indexName)));
    createdIndices.add(indexName);

    final SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    final UpdateIndicesStrategy writer =
        v3
            ? UpdateIndicesV3Strategy.builder()
                .v3Config(entityIndex.getV3())
                .elasticSearchService(searchService)
                .searchDocumentTransformer(transformer)
                .timeseriesAspectService(mock(TimeseriesAspectService.class))
                .build()
            : new UpdateIndicesV2Strategy(
                entityIndex.getV2(),
                searchService,
                transformer,
                mock(TimeseriesAspectService.class),
                "MD5",
                null,
                indexConvention,
                false,
                new V2MappingsBuilder(
                    entityIndex, getSearchClient().partialNgramConfig(), ESUtils.KEYWORD_MAXLENGTH),
                null);

    final Map<Urn, List<MCLItem>> seeded = new LinkedHashMap<>();
    seeded.put(
        REVENUE_GUIDE,
        events(
            REVENUE_GUIDE,
            okf(ANALYTICS, ".", "guides/revenue", "Guide", "stable", NOW + 30 * DAY)
                .setDeclaredId("revenue-guide")
                .setDescription("Reconciles the zephyrledger quarterly close report")));
    seeded.put(
        CHURN_RUNBOOK,
        events(
            CHURN_RUNBOOK,
            okf(ANALYTICS, ".", "runbooks/churn", "runbook", "Draft", NOW - 2 * DAY)
                .setDescription("Steps to rebuild the churn model")));
    seeded.put(
        LEGACY_POLICY,
        events(
            LEGACY_POLICY,
            okf(HANDBOOK, ".", "policies/legacy", "Policy", "deprecated", null)
                .setDeclaredId("guides/revenue")));
    seeded.put(
        ONBOARDING,
        events(
            ONBOARDING, okf(HANDBOOK, "docs", "onboarding", "GUIDE", "STABLE", NOW + 400 * DAY)));
    seeded.put(
        UNDECLARED, events(UNDECLARED, okf(WAREHOUSE, ".", "tables/orders", "Table", null, null)));
    seeded.put(PLAIN, events(PLAIN));
    writer.processBatch(opContext, seeded, false);
    syncAfterWrite(getBulkProcessor());
  }

  @AfterClass(alwaysRun = true)
  public void deleteIndices() throws IOException {
    for (String index : createdIndices) {
      getSearchClient()
          .deleteIndex(
              OperationFingerprint.EMPTY, new DeleteIndexRequest(index), RequestOptions.DEFAULT);
    }
  }

  @Test
  public void testTypeAndStatusFiltersIgnoreCase() {
    assertFound(and(criterion("okfType", Condition.IEQUAL, "guide")), REVENUE_GUIDE, ONBOARDING);
    assertFound(and(criterion("okfType", Condition.IEQUAL, "Runbook")), CHURN_RUNBOOK);
    assertFound(
        and(criterion("okfStatus", Condition.IEQUAL, "stable", "draft")),
        REVENUE_GUIDE,
        CHURN_RUNBOOK,
        ONBOARDING);
    assertFound(
        and(
            criterion("okfType", Condition.IEQUAL, "GUIDE"),
            criterion("okfStatus", Condition.IEQUAL, "Stable")),
        REVENUE_GUIDE,
        ONBOARDING);
  }

  /**
   * OKF reads a concept without a status as stable. {@code searchDocuments} matches "stable" with
   * the declared status or, on an OKF document, its absence; a document that is not OKF has
   * neither.
   */
  @Test
  public void testStableStatusMatchesAnUndeclaredStatus() {
    assertFound(
        or(
            List.of(criterion("okfStatus", Condition.IEQUAL, "stable")),
            List.of(
                CriterionUtils.buildIsNullCriterion("okfStatus"),
                CriterionUtils.buildExistsCriterion("okfBundleLocation"))),
        REVENUE_GUIDE,
        ONBOARDING,
        UNDECLARED);
    // The declared value alone misses it
    assertFound(and(criterion("okfStatus", Condition.IEQUAL, "stable")), REVENUE_GUIDE, ONBOARDING);
  }

  /**
   * EQUAL on these keyword fields is case-sensitive, which is why {@code searchDocuments} uses
   * IEQUAL for them.
   */
  @Test
  public void testTypeEqualIsCaseSensitive() {
    assertFound(and(criterion("okfType", Condition.EQUAL, "Guide")), REVENUE_GUIDE);
    assertFound(and(criterion("okfStatus", Condition.EQUAL, "draft")));
  }

  @Test
  public void testBundleFilter() {
    assertFound(
        and(criterion("okfBundleLocation", Condition.EQUAL, ANALYTICS)),
        REVENUE_GUIDE,
        CHURN_RUNBOOK);
    assertFound(
        and(criterion("okfBundleLocation", Condition.EQUAL, HANDBOOK)), LEGACY_POLICY, ONBOARDING);
    assertFound(
        and(
            criterion("okfBundleLocation", Condition.EQUAL, HANDBOOK),
            criterion("okfBundleRootPath", Condition.EQUAL, "docs")),
        ONBOARDING);
    // Any of several bundles
    assertFound(
        or(
            List.of(
                criterion("okfBundleLocation", Condition.EQUAL, HANDBOOK),
                criterion("okfBundleRootPath", Condition.EQUAL, ".")),
            List.of(criterion("okfBundleLocation", Condition.EQUAL, ANALYTICS))),
        REVENUE_GUIDE,
        CHURN_RUNBOOK,
        LEGACY_POLICY);
  }

  @Test
  public void testStaleAfterRange() {
    assertFound(
        and(criterion("okfStaleAfter", Condition.LESS_THAN, String.valueOf(NOW))), CHURN_RUNBOOK);
    assertFound(
        and(criterion("okfStaleAfter", Condition.GREATER_THAN_OR_EQUAL_TO, String.valueOf(NOW))),
        REVENUE_GUIDE,
        ONBOARDING);
    assertFound(
        and(
            criterion("okfStaleAfter", Condition.GREATER_THAN_OR_EQUAL_TO, String.valueOf(NOW)),
            criterion("okfStaleAfter", Condition.LESS_THAN, String.valueOf(NOW + 90 * DAY))),
        REVENUE_GUIDE);
  }

  /** An OKF id is either the concept id or the declared id, which may collide across bundles. */
  @Test
  public void testIdFilterMatchesConceptOrDeclaredId() {
    assertFound(
        or(
            List.of(criterion("okfConceptId", Condition.EQUAL, "guides/revenue")),
            List.of(criterion("okfDeclaredId", Condition.EQUAL, "guides/revenue"))),
        REVENUE_GUIDE,
        LEGACY_POLICY);
    assertFound(
        or(
            List.of(criterion("okfConceptId", Condition.EQUAL, "revenue-guide")),
            List.of(criterion("okfDeclaredId", Condition.EQUAL, "revenue-guide"))),
        REVENUE_GUIDE);
  }

  @Test
  public void testDescriptionIsFullTextSearchable() {
    assertEquals(fullText("zephyrledger"), List.of(REVENUE_GUIDE));
    assertEquals(fullText("churn model"), List.of(CHURN_RUNBOOK));
  }

  /**
   * On Search V3 the concept id and the declared id share the {@code id} label, which full text
   * queries by default and a structured query names.
   */
  @Test
  public void testIdLabelSearchV3() {
    if (!isSearchV3()) {
      throw new SkipException("Search V2 does not query OKF ids by default");
    }
    assertEquals(fullText("guides/revenue").get(0), REVENUE_GUIDE);
    assertEquals(fullText("revenue-guide").get(0), REVENUE_GUIDE);
    assertEquals(
        Set.copyOf(structured("id:\"guides/revenue\"")), Set.of(REVENUE_GUIDE, LEGACY_POLICY));
    assertEquals(structured("id:onboarding"), List.of(ONBOARDING));
  }

  // --- helpers ---

  @Nonnull
  private List<Urn> fullText(@Nonnull String query) {
    return urns(
        searchService.search(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            List.of(DOCUMENT_ENTITY_NAME),
            query,
            null,
            null,
            0,
            10));
  }

  @Nonnull
  private List<Urn> structured(@Nonnull String query) {
    return urns(
        searchService.search(
            opContext.withSearchFlags(flags -> flags.setFulltext(false)),
            List.of(DOCUMENT_ENTITY_NAME),
            query,
            null,
            null,
            0,
            10));
  }

  private void assertFound(@Nonnull Filter filter, Urn... expected) {
    final List<Urn> found =
        urns(
            searchService.search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DOCUMENT_ENTITY_NAME),
                "*",
                filter,
                null,
                0,
                20));
    assertEquals(Set.copyOf(found), Set.of(expected), found + " for " + filter);
  }

  private static List<Urn> urns(com.linkedin.metadata.search.SearchResult result) {
    return result.getEntities().stream().map(SearchEntity::getEntity).collect(Collectors.toList());
  }

  private static Criterion criterion(String field, Condition condition, String... values) {
    return CriterionUtils.buildCriterion(field, condition, List.of(values));
  }

  private static Filter and(Criterion... criteria) {
    return or(List.of(criteria));
  }

  @SafeVarargs
  private static Filter or(List<Criterion>... conjunctions) {
    return new Filter()
        .setOr(
            new ConjunctiveCriterionArray(
                Stream.of(conjunctions)
                    .map(c -> new ConjunctiveCriterion().setAnd(new CriterionArray(c)))
                    .collect(Collectors.toList())));
  }

  private static OkfProperties okf(
      String location,
      String rootPath,
      String conceptId,
      String type,
      @Nullable String status,
      @Nullable Long staleAfter) {
    OkfProperties properties =
        new OkfProperties()
            .setBundle(new OkfBundle().setLocation(location).setRootPath(rootPath))
            .setConceptId(conceptId)
            .setType(type)
            .setRaw("---\ntype: " + type + "\n---\n");
    if (status != null) {
      properties.setStatus(status);
    }
    if (staleAfter != null) {
      properties.setStaleAfter(staleAfter);
    }
    return properties;
  }

  private List<MCLItem> events(Urn urn, RecordTemplate... aspects) {
    final EntitySpec entitySpec = opContext.getEntityRegistry().getEntitySpec(urn.getEntityType());
    final AuditStamp auditStamp =
        new AuditStamp().setActor(UrnUtils.getUrn(SYSTEM_ACTOR)).setTime(NOW);
    return Stream.concat(
            Stream.of(EntityKeyUtils.convertUrnToEntityKey(urn, entitySpec.getKeyAspectSpec())),
            Stream.of(aspects))
        .map(
            aspect ->
                (MCLItem)
                    TestMCL.builder()
                        .urn(urn)
                        .changeType(ChangeType.UPSERT)
                        .metadataChangeLog(new MetadataChangeLog().setChangeType(ChangeType.UPSERT))
                        .entitySpec(entitySpec)
                        .aspectSpec(
                            entitySpec.getAspectSpec(
                                PegasusUtils.getAspectNameFromSchema(aspect.schema())))
                        .recordTemplate(aspect)
                        .auditStamp(auditStamp)
                        .build())
        .collect(Collectors.toList());
  }
}

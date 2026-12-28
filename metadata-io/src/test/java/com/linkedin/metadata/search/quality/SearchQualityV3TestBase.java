package com.linkedin.metadata.search.quality;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingMappingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingSettingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.syncAfterWrite;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.SessionActorIdentity;
import com.datahub.context.OperationFingerprint;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.AutoCompleteResult;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.SearchWriteAccess;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.SettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.UpdateIndicesV3Strategy;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.query.ESBrowseDAO;
import com.linkedin.metadata.search.elasticsearch.query.ESSearchDAO;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateBootstrap;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFixtures;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateGates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateRuntimes;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSurfaces;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.search.template.HighlightFieldOverrides;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.batch.TestMCL;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.search.QrelScorer;
import io.datahubproject.test.search.RankedSearchHit;
import io.datahubproject.test.search.RankedSearchResult;
import io.datahubproject.test.search.SearchQualityPack;
import io.datahubproject.test.search.SearchQualityReport;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ForkJoinPool;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.mockito.Mockito;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.client.RequestOptions;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Loads the complete search-quality datapack once and scores judgments against Search V3. The pack
 * is indexed through {@link UpdateIndicesV3Strategy}; judgments only choose which queries run.
 */
public abstract class SearchQualityV3TestBase extends AbstractTestNGSpringContextTests {
  private static final long PACK_TIME = 1700000000000L;
  private static final Urn ACTOR = UrnUtils.getUrn("urn:li:corpuser:datahub");
  private static final int PROBE_PAGE = 10;

  private final List<String> createdIndices = new ArrayList<>();
  private final List<String> indexedEntityTypes = new ArrayList<>();
  private final Map<String, Card> cards = new HashMap<>();
  private OperationContext opContext;
  private ElasticSearchService searchService;
  private int shardCount;
  private JsonNode judgmentsFile;

  @Nonnull
  protected abstract SearchClientShim<?> getSearchClient();

  @Nonnull
  protected abstract ESBulkProcessor getBulkProcessor();

  @Nonnull
  protected abstract String engineName();

  /** Empty uses the OSS pack. A name also reads index.{name}.json and judgments.{name}.json. */
  @Nonnull
  protected String profile() {
    return "";
  }

  @Nonnull
  protected SearchTemplateConfiguration templateConfiguration() {
    return shippedTemplateConfiguration();
  }

  @Nonnull
  protected String indexPrefix() {
    return "searchquality";
  }

  @Nonnull
  protected SearchTemplateComponentRegistry componentRegistry() {
    return SearchTemplateComponentRegistry.empty();
  }

  @BeforeClass
  public void loadPack() throws Exception {
    SearchQualityPack.Loaded loaded = SearchQualityPack.load(profile());
    judgmentsFile = loaded.judgments();
    List<JsonNode> shards = loaded.shards();
    shardCount = loaded.shardCount();
    EntityIndexConfiguration entityIndex =
        V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION.toBuilder()
            .v2(EntityIndexVersionConfiguration.builder().enabled(false).build())
            .v3(
                V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION.getV3().toBuilder()
                    .keywordReadEnabled(true)
                    .build())
            .build();
    var config =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .entityIndex(entityIndex)
            .search(
                TEST_ES_SEARCH_CONFIG.getSearch().toBuilder()
                    .v3(new SearchV3Configuration().setTemplates(templateConfiguration()))
                    .build())
            .build();
    IndexConvention indexConvention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver(indexPrefix()),
            entityIndex);
    EntityRegistry entityRegistry = TestOperationContexts.defaultEntityRegistry();
    MappingsBuilder mappingsBuilder =
        createDelegatingMappingsBuilder(entityIndex, getSearchClient());
    Map<Urn, List<RecordTemplate>> definitionAspects = new LinkedHashMap<>();
    for (String templateUrn : SearchTemplateBootstrap.urns()) {
      SearchTemplateProperties template = SearchTemplateBootstrap.get(templateUrn);
      if (template != null) {
        definitionAspects.put(UrnUtils.getUrn(templateUrn), List.of(template));
      }
    }
    List<Pair<Urn, StructuredPropertyDefinition>> structuredProperties = new ArrayList<>();
    Map<Urn, List<MCLItem>> events = new LinkedHashMap<>();
    Set<String> entityTypes = new HashSet<>();
    Map<String, SearchTemplateProperties> packTemplates = new LinkedHashMap<>();
    for (JsonNode shard : shards) {
      for (JsonNode proposal : shard) {
        Urn urn = UrnUtils.getUrn(proposal.path("entityUrn").asText());
        entityTypes.add(urn.getEntityType());
        RecordTemplate aspect = aspect(entityRegistry, urn, proposal);
        rememberCard(proposal, aspect);
        // The imported catalog keeps aspects this model does not define.
        if (aspect == null) {
          continue;
        }
        // A pack can carry a search template. It is configuration, not a search result, so it is
        // served as a stored template and not indexed.
        if (aspect instanceof SearchTemplateProperties template) {
          packTemplates.put(urn.toString(), template);
          definitionAspects.put(urn, List.of(template));
          continue;
        }
        events
            .computeIfAbsent(urn, ignored -> new ArrayList<>())
            .add(event(entityRegistry, urn, aspect));
        if (aspect instanceof StructuredPropertyDefinition definition) {
          definitionAspects.computeIfAbsent(urn, ignored -> new ArrayList<>()).add(definition);
          definitionAspects.get(urn).add(new Status().setRemoved(false));
          structuredProperties.add(Pair.of(urn, definition));
        }
      }
    }
    for (Urn urn : events.keySet()) {
      EntitySpec entitySpec = entityRegistry.getEntitySpec(urn.getEntityType());
      events
          .get(urn)
          .add(
              0,
              event(
                  entityRegistry,
                  urn,
                  EntityKeyUtils.convertUrnToEntityKey(urn, entitySpec.getKeyAspectSpec())));
    }
    // The mock retriever answers that a pack's template is stored, which is what lets its body
    // name structured properties, but it does not return the stored record. The loader reads the
    // record from its catalog, so a pack's templates join the shipped ones there. A pack without
    // templates keeps the shipped catalog.
    Map<String, SearchTemplateProperties> catalog = null;
    if (!packTemplates.isEmpty()) {
      catalog = new LinkedHashMap<>(packTemplates);
      for (String templateUrn : SearchTemplateBootstrap.urns()) {
        catalog.putIfAbsent(templateUrn, SearchTemplateBootstrap.get(templateUrn));
      }
    }
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            config,
            null,
            new SearchTemplateLoader(0, SearchTemplateSource.STORAGE, catalog),
            ForkJoinPool.commonPool(),
            componentRegistry(),
            SearchTemplateGates.none());
    MockAspectRetriever aspectRetriever = new MockAspectRetriever(definitionAspects);
    aspectRetriever.setEntityRegistry(entityRegistry);
    List<Urn> propertyUrns = structuredProperties.stream().map(Pair::getKey).toList();
    RetrieverContext retrieverContext =
        RetrieverContext.builder()
            .aspectRetriever(aspectRetriever)
            .cachingAspectRetriever(definitionsWithActiveUsers(aspectRetriever))
            .graphRetriever(GraphRetriever.EMPTY)
            .searchRetriever(structuredPropertySearchRetriever(propertyUrns))
            .build();
    opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
                () -> retrieverContext,
                SearchContext.builder()
                    .indexConvention(indexConvention)
                    .searchClusterAccess(SearchClusterAccess.fixed(getSearchClient()))
                    .searchTemplateRuntime(coordinator)
                    .searchableFieldTypes(
                        ESUtils.buildSearchableFieldTypes(entityRegistry, mappingsBuilder))
                    .searchableFieldPaths(ESUtils.buildSearchableFieldPaths(entityRegistry))
                    .build())
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES);
    ESIndexBuilder indexBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            config,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            getSearchClient());
    SettingsBuilder settingsBuilder =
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
    Map<String, Map<String, Object>> mappings =
        mappingsBuilder.getIndexMappings(opContext, structuredProperties).stream()
            .collect(
                Collectors.toMap(
                    MappingsBuilder.IndexMapping::getIndexName,
                    MappingsBuilder.IndexMapping::getMappings));
    for (String entityType : entityTypes) {
      String indexName =
          indexConvention.getEntityIndexNameV3(
              opContext, V3IndexKeys.resolve(entityRegistry.getEntitySpec(entityType)));
      indexBuilder.buildIndex(
          opContext,
          indexBuilder.buildReindexState(
              opContext,
              indexName,
              mappings.get(indexName),
              settingsBuilder.getSettings(config.getIndex(), indexName)));
      createdIndices.add(indexName);
    }
    indexedEntityTypes.addAll(new TreeSet<>(entityTypes));
    UpdateIndicesV3Strategy.builder()
        .v3Config(entityIndex.getV3())
        .elasticSearchService(searchService)
        .searchDocumentTransformer(
            new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH))
        .timeseriesAspectService(Mockito.mock(TimeseriesAspectService.class))
        .build()
        .processBatch(opContext, events, true);
    syncAfterWrite(getBulkProcessor());
  }

  @AfterClass(alwaysRun = true)
  public void deleteIndices() throws Exception {
    for (String index : createdIndices) {
      getSearchClient()
          .deleteIndex(
              OperationFingerprint.EMPTY, new DeleteIndexRequest(index), RequestOptions.DEFAULT);
    }
  }

  @Test
  public void testEveryShardWasIndexed() {
    assertTrue(cards.containsKey("urn:li:dataPlatform:cranfield"));
    assertTrue(
        cards.containsKey("urn:li:dataset:(urn:li:dataPlatform:cranfield,cranfield.1,PROD)"));
    assertTrue(
        cards.containsKey(
            "urn:li:dataset:(urn:li:dataPlatform:dbt,long_tail_companions.analytics.dogs_in_movies,PROD)"));
    assertTrue(
        cards.containsKey("urn:li:dataset:(urn:li:dataPlatform:catalogprobe,orders_daily,PROD)"));
    assertTrue(cards.containsKey("urn:li:document:semantic-access-request"));
  }

  @Test
  public void testRepresentativeEntityFromEachShardIsSearchable() throws Exception {
    assertFalse(search("dataPlatform", "cranfield", null).getHits().isEmpty(), "definitions");
    assertFalse(
        search(DATASET_ENTITY_NAME, "cranfield.1", null).getHits().isEmpty(), "cranfield name");
    assertTrue(
        search(DATASET_ENTITY_NAME, "spanwise distribution of the lift", null).getHits().stream()
            .anyMatch(
                hit ->
                    hit.getUrn()
                        .equals("urn:li:dataset:(urn:li:dataPlatform:cranfield,cranfield.1,PROD)")),
        "cranfield description");
    assertFalse(search(DATASET_ENTITY_NAME, "pet_profiles", null).getHits().isEmpty(), "long tail");
    assertFalse(
        search(
                DATASET_ENTITY_NAME,
                "*",
                new Filter()
                    .setOr(
                        new ConjunctiveCriterionArray(
                            new ConjunctiveCriterion()
                                .setAnd(
                                    new CriterionArray(
                                        buildCriterion("rowCount", Condition.EQUAL, "68"))))))
            .getHits()
            .isEmpty(),
        "timeseries");
    assertFalse(
        search(DATASET_ENTITY_NAME, "Catalogprobe Orders Daily", null).getHits().isEmpty(),
        "catalog probe");
    assertFalse(
        search("document", "Getting Started with DataHub", null).getHits().isEmpty(),
        "semantic probe");
  }

  @Test
  public void testSearchEntitiesAndLineageRoutes() {
    OperationContext keyword =
        opContext
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES)
            .withSearchFlags(flags -> flags.setFulltext(true));
    ResolvedSearchTemplate entities =
        SearchTemplateRuntimes.coordinator(keyword)
            .bind(keyword, "experimental investigation of the aerodynamics", false)
            .getSearchContext()
            .getResolvedSearchTemplate();
    assertNotNull(entities);
    assertEquals(entities.getRouteChain().get(0), "urn:li:searchTemplate:searchLight");
    OperationContext lineage =
        opContext
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES)
            .withSearchFlags(flags -> flags.setFulltext(true));
    ResolvedSearchTemplate lineageTemplate =
        SearchTemplateRuntimes.coordinator(lineage)
            .bind(lineage, "pet profiles", false)
            .getSearchContext()
            .getResolvedSearchTemplate();
    assertEquals(lineageTemplate.getRouteChain().get(0), "urn:li:searchTemplate:searchLight");
    assertEquals(lineageTemplate.getUrn(), "urn:li:searchTemplate:light");
  }

  @Test
  public void testBenchmarkNdcgAndProbes() throws Exception {
    JsonNode file = judgments();
    double floor = file.path("floors").path(engineName()).path("benchmarkNdcgAt10").asDouble(0.0);
    List<SearchQualityReport.QueryScore> scores = new ArrayList<>();
    List<String> probeFailures = new ArrayList<>();
    List<SearchQualityReport.ProbeScore> probes = new ArrayList<>();
    for (JsonNode judgment : file.path("judgments")) {
      String group = judgment.path("group").asText();
      if ("semantic-probe".equals(group)
          || "sort".equals(group)
          || "field-probe".equals(group)
          || "autocomplete".equals(group)
          || "entity-boost".equals(group)
          || "entity-search".equals(group)
          || "quickstart-search".equals(group)) {
        continue;
      }
      if ("benchmark".equals(group)) {
        scores.add(SearchQualityReport.query(judgment, run(judgment)));
      } else if (judgment.path("surfaces").toString().contains("keyword")
          || judgment.path("surfaces").toString().contains("lineage")) {
        SearchQualityReport.ProbeScore probe = SearchQualityReport.probe(judgment, run(judgment));
        if (!probe.passed()) {
          probeFailures.add(probe.message());
        }
        if ("keyword-probe".equals(group) || "structured-property".equals(group)) {
          probes.add(probe);
        }
      }
    }
    double mean =
        QrelScorer.mean(scores.stream().map(SearchQualityReport.QueryScore::ndcgAt10).toList());
    Path report = writeReport("benchmarkNdcgAt10", floor, scores, probes);
    assertEquals(scores.size(), 225);
    assertTrue(mean > 0.0, withReport("benchmark nDCG@" + engineName() + "=" + mean, report));
    assertTrue(mean + 1e-9 >= floor, withReport("nDCG " + mean + " fell below " + floor, report));
    assertTrue(
        probeFailures.isEmpty(),
        withReport(
            "nDCG@" + engineName() + "=" + mean + " " + String.join("\n", probeFailures), report));
  }

  /**
   * The same Cranfield queries scored by the Java Search V3 builder. Skipping template execution is
   * the fallback used when templates are off: the request never renders a template, and the
   * light-then-full cascade in {@code ESSearchDAO} decides the query.
   */
  @Test
  public void testJavaBuilderBenchmarkNdcg() throws Exception {
    OperationContext javaContext =
        opContext
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES)
            .withSkipTemplateExecution(true)
            .withSearchFlags(flags -> flags.setFulltext(true));
    assertFalse(SearchTemplateRuntimes.coordinator(javaContext).executes(javaContext));
    JsonNode file = judgments();
    double floor =
        file.path("floors").path(engineName()).path("javaBuilderBenchmarkNdcgAt10").asDouble(0.0);
    List<SearchQualityReport.QueryScore> scores = new ArrayList<>();
    for (JsonNode judgment : file.path("judgments")) {
      if (!"benchmark".equals(judgment.path("group").asText())) {
        continue;
      }
      scores.add(SearchQualityReport.query(judgment, run(judgment, true)));
    }
    double mean =
        QrelScorer.mean(scores.stream().map(SearchQualityReport.QueryScore::ndcgAt10).toList());
    Path report = writeReport("javaBuilderBenchmarkNdcgAt10", floor, scores, List.of());
    assertEquals(scores.size(), 225);
    assertTrue(mean > 0.0, withReport("java builder nDCG@" + engineName() + "=" + mean, report));
    assertTrue(
        mean + 1e-9 >= floor,
        withReport("java builder nDCG " + mean + " fell below " + floor, report));
  }

  /**
   * Mean nDCG@10 of the longtail-ecommerce catalog queries on the template path. Grades prefer the
   * asset whose name or description is the query, then the same asset on another platform.
   */
  @Test
  public void testLongtailNdcg() throws Exception {
    scoreGroup("longtail-ecommerce", false, "longtailEcommerceNdcgAt10");
  }

  /**
   * Isolated entity-type weights. The control set shares one name and description, so the wrapper
   * is the only score difference. These queries stay out of both nDCG means. The Java builder skips
   * templates and does not apply the weights.
   */
  @Test
  public void testEntityBoostProbes() throws Exception {
    assertProbeGroup("entity-boost", 3);
  }

  /** Imported users and groups are searchable. They have no shipped entity-type weight. */
  @Test
  public void testEntitySearchProbes() throws Exception {
    assertProbeGroup("entity-search", 2);
  }

  /**
   * Quickstart "sample" recall on the template path. These queries are not part of either nDCG
   * floor, and the Java builder is not gated here.
   */
  @Test
  public void testQuickstartSearchProbes() throws Exception {
    assertProbeGroup("quickstart-search", 2);
  }

  /** Caller sort on the closed sort-probe set. These queries are not part of either nDCG floor. */
  @Test
  public void testSortProbes() throws Exception {
    JsonNode file = judgments();
    List<String> failures = new ArrayList<>();
    int seen = 0;
    for (JsonNode judgment : file.path("judgments")) {
      if (!"sort".equals(judgment.path("group").asText())) {
        continue;
      }
      seen++;
      SearchQualityReport.ProbeScore probe = SearchQualityReport.probe(judgment, run(judgment));
      if (!probe.passed()) {
        failures.add(probe.message());
      }
    }
    assertEquals(seen, 5, "sort probes were not loaded");
    assertTrue(failures.isEmpty(), String.join("\n", failures));
  }

  /**
   * One token whose only copy is a single field. A miss stays out of both nDCG floors. The template
   * path and the Java builder are recorded separately.
   */
  @Test
  public void testFieldProbes() throws Exception {
    JsonNode file = judgments();
    List<String> failures = new ArrayList<>();
    List<SearchQualityReport.ProbeScore> probes = new ArrayList<>();
    int seen = 0;
    for (JsonNode judgment : file.path("judgments")) {
      if (!"field-probe".equals(judgment.path("group").asText())) {
        continue;
      }
      seen++;
      for (boolean javaBuilder : List.of(false, true)) {
        String path = javaBuilder ? "javaBuilder" : "template";
        RankedSearchResult result = run(judgment, javaBuilder);
        SearchQualityReport.ProbeScore probe = SearchQualityReport.probe(judgment, result);
        probes.add(probe);
        if (!probe.passed()) {
          failures.add(path + " " + probe.message());
        }
      }
    }
    Path report = writeReport("fieldProbes", 0.0, List.of(), probes);
    assertEquals(seen, 6, "field probes were not loaded");
    assertTrue(failures.isEmpty(), withReport(String.join("\n", failures), report));
  }

  /** Prefix suggestions. These queries are not part of either nDCG floor. */
  @Test
  public void testAutocompleteProbes() throws Exception {
    JsonNode file = judgments();
    List<String> failures = new ArrayList<>();
    int seen = 0;
    for (JsonNode judgment : file.path("judgments")) {
      if (!"autocomplete".equals(judgment.path("group").asText())) {
        continue;
      }
      seen++;
      String entityType = judgment.path("entityTypes").get(0).asText();
      AutoCompleteResult result =
          searchService.autoComplete(
              opContext, entityType, judgment.path("query").asText(), null, null, 10);
      if (result.getSuggestions().size() != result.getEntities().size()) {
        failures.add(judgment.path("id").asText() + " suggestions and entities differ");
      }
      List<String> urns = new ArrayList<>();
      result.getEntities().forEach(entity -> urns.add(entity.getUrn().toString()));
      List<String> expected = new ArrayList<>();
      judgment.path("expectedUrns").forEach(node -> expected.add(node.asText()));
      for (String urn : expected) {
        if (!urns.contains(urn)) {
          failures.add(judgment.path("id").asText() + " missing " + urn + " got " + urns);
        }
      }
      if (expected.isEmpty() && !result.getSuggestions().isEmpty()) {
        failures.add(
            judgment.path("id").asText()
                + " expected no suggestions, got "
                + result.getSuggestions());
      }
      if (judgment.hasNonNull("expectedSuggestion") && !expected.isEmpty()) {
        int index = urns.indexOf(expected.get(0));
        String suggestion = judgment.path("expectedSuggestion").asText();
        if (index < 0 || !suggestion.equals(result.getSuggestions().get(index))) {
          failures.add(
              judgment.path("id").asText()
                  + " suggestion "
                  + result.getSuggestions()
                  + " for "
                  + urns);
        }
      }
      List<String> absent = new ArrayList<>();
      judgment.path("absentUrns").forEach(node -> absent.add(node.asText()));
      for (String urn : absent) {
        if (urns.contains(urn)) {
          failures.add(
              judgment.path("id").asText() + " should not suggest " + urn + " got " + urns);
        }
      }
    }
    assertEquals(seen, 4, "autocomplete probes were not loaded");
    assertTrue(failures.isEmpty(), String.join("\n", failures));
  }

  /**
   * The same catalog queries scored by the Java Search V3 builder, with template execution skipped.
   */
  @Test
  public void testJavaBuilderLongtailNdcg() throws Exception {
    OperationContext javaContext =
        opContext
            .withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES)
            .withSkipTemplateExecution(true)
            .withSearchFlags(flags -> flags.setFulltext(true));
    assertFalse(SearchTemplateRuntimes.coordinator(javaContext).executes(javaContext));
    scoreGroup("longtail-ecommerce", true, "javaBuilderLongtailEcommerceNdcgAt10");
  }

  protected void assertProbeGroup(String group, int expected) throws Exception {
    assertProbeGroup(group, expected, PROBE_PAGE, (judgment, hits) -> List.of());
  }

  /**
   * Scores a group with one search of {@code size} results for each probe. A probe's own
   * expectations read the first ten results, as they do for every group. {@code rules} reads all of
   * them and returns what does not hold.
   */
  protected void assertProbeGroup(
      String group,
      int expected,
      int size,
      BiFunction<JsonNode, List<RankedSearchHit>, List<String>> rules)
      throws Exception {
    JsonNode file = judgments();
    List<String> failures = new ArrayList<>();
    List<SearchQualityReport.ProbeScore> probes = new ArrayList<>();
    int seen = 0;
    for (JsonNode judgment : file.path("judgments")) {
      if (!group.equals(judgment.path("group").asText())) {
        continue;
      }
      seen++;
      RankedSearchResult result = run(judgment, false, 0, size);
      List<RankedSearchHit> hits = result.getHits();
      RankedSearchResult firstPage =
          hits.size() <= PROBE_PAGE
              ? result
              : new RankedSearchResult(
                  result.getQueryId(),
                  result.getSurface(),
                  result.getQuery(),
                  hits.subList(0, PROBE_PAGE));
      SearchQualityReport.ProbeScore probe = SearchQualityReport.probe(judgment, firstPage);
      probes.add(probe);
      if (!probe.passed()) {
        failures.add(probe.message());
      }
      failures.addAll(rules.apply(judgment, hits));
    }
    Path report = writeReport(group, 0.0, List.of(), probes);
    assertEquals(seen, expected, group + " probes were not loaded");
    assertTrue(failures.isEmpty(), withReport(String.join("\n", failures), report));
  }

  private void scoreGroup(String group, boolean javaBuilder, String floorName) throws Exception {
    JsonNode file = judgments();
    double floor = file.path("floors").path(engineName()).path(floorName).asDouble(0.0);
    List<SearchQualityReport.QueryScore> scores = new ArrayList<>();
    for (JsonNode judgment : file.path("judgments")) {
      if (!group.equals(judgment.path("group").asText())) {
        continue;
      }
      scores.add(SearchQualityReport.query(judgment, run(judgment, javaBuilder)));
    }
    double mean =
        QrelScorer.mean(scores.stream().map(SearchQualityReport.QueryScore::ndcgAt10).toList());
    Path report = writeReport(floorName, floor, scores, List.of());
    assertFalse(scores.isEmpty(), group + " has no queries");
    assertTrue(
        mean + 1e-9 >= floor, withReport(group + " nDCG " + mean + " fell below " + floor, report));
  }

  private Path writeReport(
      String metric,
      double floor,
      List<SearchQualityReport.QueryScore> queries,
      List<SearchQualityReport.ProbeScore> probes)
      throws IOException {
    String engine =
        getSearchClient().getEngineType() == SearchClientShim.SearchEngineType.OPENSEARCH_3
            ? "opensearch3"
            : engineName();
    return SearchQualityReport.write(engine, profile(), metric, floor, queries, probes);
  }

  private static String withReport(String message, Path report) {
    if (report == null) {
      return message;
    }
    return message + " report=" + report;
  }

  @Nonnull
  protected List<JsonNode> judgments(@Nonnull String group) {
    List<JsonNode> matched = new ArrayList<>();
    for (JsonNode judgment : judgments().path("judgments")) {
      if (group.equals(judgment.path("group").asText())) {
        matched.add(judgment);
      }
    }
    return matched;
  }

  private RankedSearchResult run(JsonNode judgment) throws Exception {
    return run(judgment, false);
  }

  private RankedSearchResult run(JsonNode judgment, boolean javaBuilder) throws Exception {
    return run(judgment, javaBuilder, 0, PROBE_PAGE);
  }

  /** One page of a judgment's query on the template path. */
  @Nonnull
  protected RankedSearchResult page(@Nonnull JsonNode judgment, int from, int size)
      throws Exception {
    return run(judgment, false, from, size);
  }

  private RankedSearchResult run(JsonNode judgment, boolean javaBuilder, int from, int size)
      throws Exception {
    CriterionArray criteria = new CriterionArray();
    if (judgment.hasNonNull("filter")) {
      JsonNode criterion = judgment.get("filter");
      criteria.add(
          buildCriterion(
              criterion.path("field").asText(),
              Condition.valueOf(criterion.path("condition").asText()),
              criterion.path("value").asText()));
    }
    if (judgment.has("candidateUrns")) {
      List<String> urns = new ArrayList<>();
      judgment.get("candidateUrns").forEach(node -> urns.add(node.asText()));
      criteria.add(buildCriterion("urn", Condition.EQUAL, urns));
    }
    Filter filter = null;
    if (!criteria.isEmpty()) {
      filter =
          new Filter()
              .setOr(new ConjunctiveCriterionArray(new ConjunctiveCriterion().setAnd(criteria)));
    }
    List<String> entityTypes = new ArrayList<>();
    judgment.path("entityTypes").forEach(node -> entityTypes.add(node.asText()));
    // An empty list means every entity type. Passing it through searches every index in the
    // cluster, including OpenSearch's .plugins-ml-config, which fails the urn sort on OS3. Expand
    // it to the types this pack indexed, which is what the production searchable list covers.
    if (entityTypes.isEmpty()) {
      entityTypes.addAll(indexedEntityTypes);
    }
    String surface = SearchTemplateSurfaces.SEARCH_ENTITIES;
    OperationContext judgmentContext = viewerContext(judgment);
    return search(
        judgmentContext,
        entityTypes,
        judgment.path("query").asText(),
        filter,
        sortCriteria(judgment),
        surface,
        judgment.path("id").asText(),
        javaBuilder,
        "field-probe".equals(judgment.path("group").asText()),
        highlightFields(judgment),
        judgment.path("searchTemplate").asText(null),
        from,
        size);
  }

  /**
   * Matched fields are opt-in, so a probe that asserts one opts that field in for its own query.
   */
  @Nonnull
  private static List<String> highlightFields(JsonNode judgment) {
    JsonNode matched = judgment.path("matchedFieldContains");
    if (!matched.hasNonNull("value")) {
      return List.of();
    }
    return List.of(matched.get("value").asText());
  }

  @Nullable
  private static List<SortCriterion> sortCriteria(JsonNode judgment) {
    if (!judgment.hasNonNull("sort")) {
      return null;
    }
    JsonNode sort = judgment.get("sort");
    return List.of(
        new SortCriterion()
            .setField(sort.path("field").asText())
            .setOrder(SortOrder.valueOf(sort.path("order").asText())));
  }

  private OperationContext viewerContext(JsonNode judgment) {
    if (!judgment.hasNonNull("viewerUrn")) {
      return opContext;
    }
    Urn viewer = UrnUtils.getUrn(judgment.get("viewerUrn").asText());
    List<Urn> groups = new ArrayList<>();
    judgment.path("viewerGroups").forEach(node -> groups.add(UrnUtils.getUrn(node.asText())));
    Authorizer authorizer =
        new Authorizer() {
          @Override
          public Optional<SessionActorIdentity> resolveSessionActorIdentity(@Nonnull Urn actorUrn) {
            return Optional.of(new SessionActorIdentity(actorUrn, groups, Set.of()));
          }

          @Override
          public List<Urn> getActorGroups(@Nonnull Urn actorUrn) {
            return groups;
          }
        };
    return OperationContext.asSession(
        opContext,
        RequestContext.TEST,
        authorizer,
        new Authentication(new Actor(ActorType.USER, viewer.getId()), ""),
        false);
  }

  private RankedSearchResult search(String entityType, String query, Filter filter)
      throws Exception {
    return search(
        opContext,
        List.of(entityType),
        query,
        filter,
        null,
        SearchTemplateSurfaces.SEARCH_ENTITIES,
        entityType + ":" + query,
        false,
        false,
        List.of(),
        null,
        0,
        10);
  }

  private RankedSearchResult search(
      OperationContext baseContext,
      List<String> entityTypes,
      String query,
      Filter filter,
      @Nullable List<SortCriterion> sortCriteria,
      String surface,
      String queryId,
      boolean javaBuilder,
      boolean explain,
      List<String> highlightFields,
      @Nullable String searchTemplate,
      int from,
      int size)
      throws Exception {
    OperationContext context =
        baseContext
            .withSearchSurface(surface)
            .withSkipTemplateExecution(javaBuilder)
            .withSearchFlags(
                flags -> {
                  flags.setFulltext(true).setSkipHighlighting(false);
                  if (explain) {
                    flags.setIncludeExplain(true);
                  }
                  // A stored template named by the judgment.
                  if (searchTemplate != null) {
                    flags.setSearchTemplate(UrnUtils.getUrn(searchTemplate));
                  }
                  if (!highlightFields.isEmpty()) {
                    flags.setHighlightFields(
                        new HighlightFieldOverrides().setAdd(new StringArray(highlightFields)));
                  }
                  return flags;
                });
    SearchEntityArray entities =
        searchService
            .search(context, entityTypes, query, filter, sortCriteria, from, size)
            .getEntities();
    List<RankedSearchHit> hits = new ArrayList<>();
    for (SearchEntity entity : entities) {
      String urn = entity.getEntity().toString();
      Card card = cards.getOrDefault(urn, new Card("", ""));
      List<String> matched = new ArrayList<>();
      if (entity.getMatchedFields() != null) {
        entity
            .getMatchedFields()
            .forEach(
                field -> {
                  String rendered = field.getName() + " " + field.getValue();
                  matched.add(rendered);
                });
      }
      if (explain && entity.hasExplainMatches()) {
        entity
            .getExplainMatches()
            .forEach(match -> matched.add(match.getSubfield() + " " + match.getValue()));
      }
      if (explain && entity.hasExtraFields() && entity.getExtraFields().containsKey("_explain")) {
        matched.add(entity.getExtraFields().get("_explain"));
      }
      hits.add(
          new RankedSearchHit(
              urn,
              entity.getEntity().getEntityType(),
              card.name,
              card.description,
              entity.getScore() == null ? 0.0 : entity.getScore(),
              matched));
    }
    return new RankedSearchResult(queryId, surface, query, hits);
  }

  private void rememberCard(JsonNode proposal, RecordTemplate aspect) {
    String urn = proposal.path("entityUrn").asText();
    JsonNode json = proposal.path("aspect").path("json");
    String aspectName = proposal.path("aspectName").asText();
    Card card = cards.computeIfAbsent(urn, ignored -> new Card("", ""));
    if (json.hasNonNull("name")) {
      card.name = json.get("name").asText();
    }
    if (json.hasNonNull("title")) {
      card.name = json.get("title").asText();
    }
    if (json.hasNonNull("description")) {
      card.description = json.get("description").asText();
    }
    if (json.has("contents") && json.get("contents").hasNonNull("text")) {
      card.description = json.get("contents").get("text").asText();
    }
    if (aspect == null || aspectName.isEmpty()) {
      return;
    }
  }

  private static RecordTemplate aspect(EntityRegistry entityRegistry, Urn urn, JsonNode proposal) {
    String aspectName = proposal.path("aspectName").asText();
    AspectSpec aspectSpec =
        entityRegistry.getEntitySpec(urn.getEntityType()).getAspectSpec(aspectName);
    if (aspectSpec == null) {
      return null;
    }
    return GenericRecordUtils.deserializeAspect(
        ByteString.copyString(
            proposal.path("aspect").path("json").toString(), StandardCharsets.UTF_8),
        GenericRecordUtils.JSON,
        aspectSpec);
  }

  private static MCLItem event(EntityRegistry entityRegistry, Urn urn, RecordTemplate aspect) {
    EntitySpec entitySpec = entityRegistry.getEntitySpec(urn.getEntityType());
    AspectSpec aspectSpec =
        entitySpec.getAspectSpec(
            com.linkedin.metadata.utils.PegasusUtils.getAspectNameFromSchema(aspect.schema()));
    SystemMetadata systemMetadata =
        new SystemMetadata()
            .setLastObserved(PACK_TIME)
            .setRunId("search-quality")
            .setLastRunId("search-quality");
    return TestMCL.builder()
        .urn(urn)
        .changeType(ChangeType.UPSERT)
        .metadataChangeLog(new MetadataChangeLog().setSystemMetadata(systemMetadata))
        .entitySpec(entitySpec)
        .aspectSpec(aspectSpec)
        .recordTemplate(aspect)
        .auditStamp(new AuditStamp().setActor(ACTOR).setTime(PACK_TIME))
        .build();
  }

  private JsonNode judgments() {
    return judgmentsFile;
  }

  private static SearchTemplateConfiguration shippedTemplateConfiguration() {
    SearchTemplateConfiguration templates = new SearchTemplateConfiguration();
    templates.setEnabled(true);
    SearchTemplateFixtures.setShippedLimits(templates);
    templates.setDefaults(
        Map.of(
            "fulltext", slot("urn:li:searchTemplate:search"),
            "structured", slot("urn:li:searchTemplate:structured"),
            "autocomplete", slot("urn:li:searchTemplate:autocomplete")));
    templates.setSurfaces(
        Map.of(
            SearchTemplateSurfaces.SEARCH_ENTITIES,
            Map.of("fulltext", slot("urn:li:searchTemplate:searchLight"))));
    return templates;
  }

  private static Map<String, Object> slot(String urn) {
    Map<String, Object> slot = new HashMap<>();
    slot.put("default", urn);
    return slot;
  }

  private static CachingAspectRetriever definitionsWithActiveUsers(
      MockAspectRetriever definitions) {
    CachingAspectRetriever activeUsers =
        TestOperationContexts.emptyActiveUsersAspectRetriever(definitions::getEntityRegistry);
    return new CachingAspectRetriever() {
      @Nonnull
      @Override
      public Map<Urn, Map<String, Aspect>> getLatestAspectObjects(
          @Nonnull OperationFingerprint context, Set<Urn> urns, Set<String> aspectNames) {
        Map<Urn, Map<String, Aspect>> found =
            new HashMap<>(definitions.getLatestAspectObjects(context, urns, aspectNames));
        Set<Urn> missing = new HashSet<>();
        for (Urn urn : urns) {
          if (!found.containsKey(urn)) {
            missing.add(urn);
          }
        }
        if (!missing.isEmpty()) {
          found.putAll(activeUsers.getLatestAspectObjects(context, missing, aspectNames));
        }
        return found;
      }

      @Nonnull
      @Override
      public Map<Urn, Map<String, SystemAspect>> getLatestSystemAspects(
          @Nonnull OperationFingerprint context, Map<Urn, Set<String>> urnAspectNames) {
        return definitions.getLatestSystemAspects(context, urnAspectNames);
      }

      @Nonnull
      @Override
      public Map<Urn, Boolean> entityExists(@Nonnull OperationFingerprint context, Set<Urn> urns) {
        return definitions.entityExists(context, urns);
      }

      @Nonnull
      @Override
      public EntityRegistry getEntityRegistry() {
        return definitions.getEntityRegistry();
      }
    };
  }

  private static SearchRetriever structuredPropertySearchRetriever(List<Urn> propertyUrns) {
    return new SearchRetriever() {
      @Override
      public ScrollResult scroll(
          List<String> entities,
          Filter filters,
          String scrollId,
          Integer count,
          List<SortCriterion> sortCriteria,
          SearchFlags searchFlags) {
        SearchEntityArray results = new SearchEntityArray();
        if (scrollId == null) {
          propertyUrns.forEach(urn -> results.add(new SearchEntity().setEntity(urn)));
        }
        return new ScrollResult()
            .setEntities(results)
            .setNumEntities(results.size())
            .setPageSize(results.size());
      }
    };
  }

  private static final class Card {
    private String name;
    private String description;

    private Card(String name, String description) {
      this.name = name;
      this.description = description;
    }
  }
}

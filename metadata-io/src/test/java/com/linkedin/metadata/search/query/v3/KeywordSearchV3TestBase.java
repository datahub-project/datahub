package com.linkedin.metadata.search.query.v3;

import static com.linkedin.metadata.Constants.CHART_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DASHBOARD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_JOB_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_TYPE_URN_PREFIX;
import static com.linkedin.metadata.Constants.GLOSSARY_TERM_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;
import static com.linkedin.metadata.search.elasticsearch.query.request.SearchQueryBuilder.STRUCTURED_QUERY_PREFIX;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingMappingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingSettingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.syncAfterWrite;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertEqualsNoOrder;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.agentskill.AgentSkillInfo;
import com.linkedin.chart.ChartInfo;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.BrowsePathEntry;
import com.linkedin.common.BrowsePathEntryArray;
import com.linkedin.common.BrowsePaths;
import com.linkedin.common.BrowsePathsV2;
import com.linkedin.common.ChangeAuditStamps;
import com.linkedin.common.Documentation;
import com.linkedin.common.DocumentationAssociation;
import com.linkedin.common.DocumentationAssociationArray;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.SemanticText;
import com.linkedin.common.Status;
import com.linkedin.common.SubTypes;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.TimeStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dashboard.DashboardInfo;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.DataHubSearchConfig;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.EditableDatasetProperties;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.knowledge.DocumentContents;
import com.linkedin.knowledge.DocumentInfo;
import com.linkedin.knowledge.DocumentState;
import com.linkedin.knowledge.DocumentStatus;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.browse.BrowseResult;
import com.linkedin.metadata.browse.BrowseResultEntity;
import com.linkedin.metadata.browse.BrowseResultGroup;
import com.linkedin.metadata.browse.BrowseResultGroupV2;
import com.linkedin.metadata.browse.BrowseResultV2;
import com.linkedin.metadata.config.DataHubAppConfiguration;
import com.linkedin.metadata.config.MetadataChangeProposalConfig;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.AutoCompleteEntity;
import com.linkedin.metadata.query.AutoCompleteResult;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.AggregationMetadata;
import com.linkedin.metadata.search.FilterValue;
import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.SearchWriteAccess;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.SettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MultiEntityMappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.Sha256UrnEntityDocumentIdHasher;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.UpdateIndicesV3Strategy;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.query.ESBrowseDAO;
import com.linkedin.metadata.search.elasticsearch.query.ESSearchDAO;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.template.MergedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateBootstrap;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCapabilities;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFixtures;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateGates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateRuntimes;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSurfaces;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.search.features.UsageFeatures;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.PegasusUtils;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.schema.OtherSchema;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import com.linkedin.search.template.HighlightFieldOverrides;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateNormalization;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateWordList;
import com.linkedin.search.template.SearchTemplateWordListMap;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.batch.TestMCL;
import com.linkedin.test.metadata.aspect.batch.TestSystemAspect;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import java.util.function.BiFunction;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.explain.ExplainResponse;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Keyword (non-vector) reads with Search V3 keyword reads on, run against each engine's test
 * container. Entities are written through the V3 update-indices strategy only. With the V2 entity
 * indices disabled no V2 index exists under the test prefix, so a read that still resolved one
 * would fail with index_not_found, or come back empty through a V2 wildcard. With V2 enabled (see
 * {@link #isV2Enabled()}) the V2 indices exist but stay empty, so a read routed to V2 finds
 * nothing.
 */
public abstract class KeywordSearchV3TestBase extends AbstractTestNGSpringContextTests {

  private static final Urn HIVE = UrnUtils.getUrn("urn:li:dataPlatform:hive");
  private static final Urn POSTGRES = UrnUtils.getUrn("urn:li:dataPlatform:postgres");
  private static final Urn ORDERS =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
  private static final Urn CUSTOMERS =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:postgres,sales.customers,PROD)");
  private static final Urn ORDERS_CHART = UrnUtils.getUrn("urn:li:chart:(looker,orders_by_region)");
  private static final List<String> ENTITY_TYPES = List.of(DATASET_ENTITY_NAME, CHART_ENTITY_NAME);
  // Its indices get no documents
  private static final String EMPTY_ENTITY_TYPE = GLOSSARY_TERM_ENTITY_NAME;
  // A camelCase entity type, and an entity whose _entityName aliases its own name field because
  // no aspect labels a field entityName
  private static final Urn NIGHTLY_JOB =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,nightly,PROD),refresh)");
  private static final List<String> EXTRA_ENTITY_TYPES =
      List.of(DATA_JOB_ENTITY_NAME, "service", "agentSkill", "document");
  private static final String BROWSE_DELIMITER = "␟";
  private static final String SEARCH_TEMPLATE = "urn:li:searchTemplate:search";
  private static final String LIST_BY_URN_TEMPLATE = "urn:li:searchTemplate:listUrn";
  private static final String FULLTEXT_TEMPLATE = "urn:li:searchTemplate:fulltext";
  private static final Urn RETENTION_POLICY =
      UrnUtils.getUrn("urn:li:structuredProperty:retentionPolicy");
  private static final Urn STEWARD_NOTE = UrnUtils.getUrn("urn:li:structuredProperty:stewardNote");
  // No searchConfiguration, so V3 does not analyze it
  private static final Urn INTERNAL_CODE =
      UrnUtils.getUrn("urn:li:structuredProperty:internalCode");
  // Indexed for an explicit field, absent from default search
  private static final Urn HIDDEN_LABEL = UrnUtils.getUrn("urn:li:structuredProperty:hiddenLabel");
  // queryByDefault and the legacy exclusion together: V3 ignores the exclusion
  private static final Urn LEGACY_EXCLUDED =
      UrnUtils.getUrn("urn:li:structuredProperty:legacyExcluded");
  // The ORDERS name and key id
  private static final Set<String> ORDERS_VALUES = Set.of("orders", "sales.orders");
  private static final Urn CUSTOMERS_OWNER = UrnUtils.getUrn("urn:li:corpuser:zelda");
  // Longer than the 100 characters the removed search tier keywords indexed
  private static final String CUSTOMERS_DESCRIPTION =
      "Customer master data joined from the billing, support and marketing systems, refreshed"
          + " nightly and kept for seven years";
  // Dashboards holding the same words, one in its title (shared entityName field, weight 10) and
  // one in its description (shared description field, weight 1). The urn tie-break alone would put
  // the description match first
  private static final Urn TITLE_MATCH = UrnUtils.getUrn("urn:li:dashboard:(looker,revenue_title)");
  private static final Urn DESCRIPTION_MATCH =
      UrnUtils.getUrn("urn:li:dashboard:(looker,revenue_description)");
  // Titled with a synonym of "staging" in the default synonym file, next to a title holding the
  // word itself
  private static final Urn STG_DASHBOARD = UrnUtils.getUrn("urn:li:dashboard:(looker,stg)");
  private static final Urn STAGING_DASHBOARD =
      UrnUtils.getUrn("urn:li:dashboard:(looker,staging_notes)");
  // A one-word title that a query only matches as a substring
  private static final Urn LIFETIME_DASHBOARD = UrnUtils.getUrn("urn:li:dashboard:(looker,ltv)");
  // Letter and digit runs in titles, next to a title sharing their letters
  private static final Urn CARGO_REPORT = UrnUtils.getUrn("urn:li:dashboard:(looker,dash_one)");
  private static final Urn CARGO_OVERVIEW = UrnUtils.getUrn("urn:li:dashboard:(looker,dash_two)");
  private static final Urn MANIFEST = UrnUtils.getUrn("urn:li:dashboard:(looker,dash_three)");
  private static final Urn FREIGHT_BOARD = UrnUtils.getUrn("urn:li:dashboard:(looker,dash_four)");
  private static final Urn FLEET_OVERVIEW = UrnUtils.getUrn("urn:li:dashboard:(looker,dash_five)");
  private static final Urn FLEET_NOTES = UrnUtils.getUrn("urn:li:dashboard:(looker,dash_six)");
  // A camelCase word inside a description: the index adds its parts after it, one position each
  private static final Urn CAMEL_DESCRIPTION =
      UrnUtils.getUrn("urn:li:dashboard:(looker,dash_seven)");
  // Words of Indic and Thai scripts hold combining marks (vowel signs), which must not split them
  private static final Urn NON_LATIN = UrnUtils.getUrn("urn:li:dashboard:(looker,non_latin)");
  // A description holding snake_case identifiers, some with only short parts, and one holding a
  // part alone, whose urn comes first on a tie
  private static final Urn IDENTIFIERS =
      UrnUtils.getUrn("urn:li:dashboard:(looker,keyed_pipeline)");
  private static final Urn IDENTIFIER_PART =
      UrnUtils.getUrn("urn:li:dashboard:(looker,crawler_overview)");
  // A name only a stemmed match finds; its urn holds none of its words
  private static final Urn STEMMED_NAME = UrnUtils.getUrn("urn:li:dashboard:(looker,dash_4711)");
  private static final List<String> LONG_QUERY_WORDS =
      List.of(
          "zorbel", "quintax", "valdrin", "morphex", "brintel", "caldris", "fenwold", "glarvon",
          "hestrin", "jorvald", "kelstor", "lumbrix", "nervant", "orzelle", "pyxtral", "quorvex",
          "rendalt", "sylvorn", "tarquel", "umbrisk", "vintrel", "wexmore", "yarlund", "zephrin",
          "brockan", "cindral", "dravish", "elstorm", "fyndell");
  private static final Urn LONG_QUERY_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,vocabulary,PROD)");
  private static final Urn LONG_QUERY_DASHBOARD =
      UrnUtils.getUrn("urn:li:dashboard:(looker,vocabulary)");
  // Two invented words that no synonym file pairs, each a dataset name
  private static final String SYNONYM_WORD = "glimmerdusk";
  private static final String SYNONYM_PARTNER = "thornwhistle";
  private static final Urn SYNONYM_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + SYNONYM_WORD + ",PROD)");
  private static final Urn SYNONYM_PARTNER_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + SYNONYM_PARTNER + ",PROD)");
  // An invented word the continuous-signal datasets share
  private static final String CURVE_WORD = "quillmoth";
  private static final Urn BUSY_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + CURVE_WORD + "_busy,PROD)");
  private static final Urn QUIET_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + CURVE_WORD + "_quiet,PROD)");
  private static final Urn UNUSED_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + CURVE_WORD + "_unused,PROD)");
  // A number listed for datasets, so the dataset index maps it as a number
  private static final Urn DATASET_RANK = UrnUtils.getUrn("urn:li:structuredProperty:datasetRank");
  // An invented word the ranked-property datasets share
  private static final String RANK_WORD = "brambleloft";
  private static final Urn HIGH_RANK_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + RANK_WORD + "_high,PROD)");
  private static final Urn LOW_RANK_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + RANK_WORD + "_low,PROD)");

  private final List<String> createdIndices = new ArrayList<>();
  // Kept to create every registry index in testEngineAcceptsEveryRegistryIndex
  private MappingsBuilder mappingsBuilder;
  private MultiEntityMappingsBuilder engineV3MappingsBuilder;
  private ESIndexBuilder indexBuilder;
  private SettingsBuilder settingsBuilder;
  private IndexConfiguration indexConfiguration;
  private OperationContext opContext;
  private ElasticSearchConfiguration config;
  private ElasticSearchService searchService;

  @Nonnull
  protected abstract SearchClientShim<?> getSearchClient();

  @Nonnull
  protected abstract ESBulkProcessor getBulkProcessor();

  /** Keep the V2 entity indices enabled next to V3 keyword reads, as before V2 is turned off. */
  protected boolean isV2Enabled() {
    return false;
  }

  /** The same seeds {@code application.yaml} uses for Search V3 query templates. */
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
    EntityIndexConfiguration entityIndex =
        V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION.toBuilder()
            .v2(EntityIndexVersionConfiguration.builder().enabled(isV2Enabled()).build())
            .v3(
                V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION.getV3().toBuilder()
                    .keywordReadEnabled(true)
                    .build())
            .build();
    config =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .entityIndex(entityIndex)
            .search(
                TEST_ES_SEARCH_CONFIG.getSearch().toBuilder()
                    .v3(new SearchV3Configuration().setTemplates(shippedTemplateConfiguration()))
                    .build())
            .build();
    SearchTemplateCoordinator coordinator =
        new SearchTemplateCoordinator(
            config,
            null,
            new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH),
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    IndexConvention indexConvention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver(isV2Enabled() ? "keywordv3dual" : "keywordv3"),
            entityIndex);
    EntityRegistry entityRegistry = TestOperationContexts.defaultEntityRegistry();
    mappingsBuilder = createDelegatingMappingsBuilder(entityIndex, getSearchClient());
    // Built as MappingsBuilderFactory builds it, with the engine's own mapping details
    engineV3MappingsBuilder =
        new MultiEntityMappingsBuilder(
            entityIndex, getSearchClient(), ESUtils.KEYWORD_MAXLENGTH, List.of(), false);
    // Both the document transformer and the filter resolver look the definition up
    DataHubSearchConfig searched = new DataHubSearchConfig().setQueryByDefault(true);
    StructuredPropertyDefinition retentionPolicy =
        new StructuredPropertyDefinition()
            .setQualifiedName(RETENTION_POLICY.getId())
            .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "string"))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")))
            .setSearchConfiguration(searched);
    StructuredPropertyDefinition stewardNote =
        new StructuredPropertyDefinition()
            .setQualifiedName(STEWARD_NOTE.getId())
            .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "rich_text"))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")))
            .setSearchConfiguration(new DataHubSearchConfig().setQueryByDefault(true));
    StructuredPropertyDefinition internalCode =
        new StructuredPropertyDefinition()
            .setQualifiedName(INTERNAL_CODE.getId())
            .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "string"))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")));
    StructuredPropertyDefinition hiddenLabel =
        new StructuredPropertyDefinition()
            .setQualifiedName(HIDDEN_LABEL.getId())
            .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "string"))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")))
            .setSearchConfiguration(new DataHubSearchConfig().setQueryByDefault(false));
    StructuredPropertyDefinition legacyExcluded =
        new StructuredPropertyDefinition()
            .setQualifiedName(LEGACY_EXCLUDED.getId())
            .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "string"))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")))
            .setSearchConfiguration(
                new DataHubSearchConfig()
                    .setQueryByDefault(true)
                    .setExcludeFromFullTextSearch(true));
    StructuredPropertyDefinition datasetRank = datasetRankDefinition();
    MockAspectRetriever aspectRetriever =
        new MockAspectRetriever(
            Map.of(
                RETENTION_POLICY, List.of(retentionPolicy, new Status().setRemoved(false)),
                STEWARD_NOTE, List.of(stewardNote, new Status().setRemoved(false)),
                INTERNAL_CODE, List.of(internalCode, new Status().setRemoved(false)),
                HIDDEN_LABEL, List.of(hiddenLabel, new Status().setRemoved(false)),
                LEGACY_EXCLUDED, List.of(legacyExcluded, new Status().setRemoved(false)),
                DATASET_RANK, List.of(datasetRank, new Status().setRemoved(false))));
    aspectRetriever.setEntityRegistry(entityRegistry);
    RetrieverContext retrieverContext =
        RetrieverContext.builder()
            .aspectRetriever(aspectRetriever)
            .cachingAspectRetriever(definitionsWithActiveUsers(aspectRetriever))
            .graphRetriever(GraphRetriever.EMPTY)
            .searchRetriever(
                structuredPropertySearchRetriever(
                    List.of(
                        RETENTION_POLICY,
                        STEWARD_NOTE,
                        INTERNAL_CODE,
                        HIDDEN_LABEL,
                        LEGACY_EXCLUDED)))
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
                .build());
    opContext = opContext.withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES);

    indexBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            config,
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            getSearchClient());
    indexConfiguration = config.getIndex();
    settingsBuilder =
        createDelegatingSettingsBuilder(entityIndex, indexConfiguration, indexConvention);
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

    // Only the seeded entity types' indices plus the empty one; the registry would build one per
    // entity type
    Map<String, Map<String, Object>> mappings =
        mappingsBuilder
            .getIndexMappings(
                opContext,
                List.of(
                    Pair.of(RETENTION_POLICY, retentionPolicy),
                    Pair.of(STEWARD_NOTE, stewardNote),
                    Pair.of(INTERNAL_CODE, internalCode),
                    Pair.of(HIDDEN_LABEL, hiddenLabel),
                    Pair.of(LEGACY_EXCLUDED, legacyExcluded),
                    Pair.of(DATASET_RANK, datasetRank)))
            .stream()
            .collect(
                Collectors.toMap(
                    MappingsBuilder.IndexMapping::getIndexName,
                    MappingsBuilder.IndexMapping::getMappings));
    for (String entityType :
        Stream.of(
                ENTITY_TYPES,
                List.of(EMPTY_ENTITY_TYPE),
                EXTRA_ENTITY_TYPES,
                List.of(DASHBOARD_ENTITY_NAME))
            .flatMap(List::stream)
            .collect(Collectors.toList())) {
      List<String> indexNames = new ArrayList<>();
      indexNames.add(
          indexConvention.getEntityIndexNameV3(
              opContext, V3IndexKeys.resolve(entityRegistry.getEntitySpec(entityType))));
      if (isV2Enabled()) {
        indexNames.add(indexConvention.getEntityIndexName(opContext, entityType));
      }
      for (String indexName : indexNames) {
        indexBuilder.buildIndex(
            opContext,
            indexBuilder.buildReindexState(
                opContext,
                indexName,
                mappings.get(indexName),
                settingsBuilder.getSettings(config.getIndex(), indexName)));
        createdIndices.add(indexName);
      }
    }

    UpdateIndicesV3Strategy.builder()
        .v3Config(entityIndex.getV3())
        .elasticSearchService(searchService)
        .searchDocumentTransformer(
            new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH))
        .timeseriesAspectService(mock(TimeseriesAspectService.class))
        .build()
        .processBatch(
            opContext,
            seedEvents(
                ORDERS,
                events(
                    ORDERS,
                    new DatasetProperties().setName("orders"),
                    // Mixed case: keyword roots are normalized, so facets must read .keyword
                    new SubTypes().setTypeNames(new StringArray("Table")),
                    browsePaths("prod", "sales"),
                    legacyBrowsePaths("/prod/sales"),
                    new StructuredProperties()
                        .setProperties(
                            new StructuredPropertyValueAssignmentArray(
                                new StructuredPropertyValueAssignment()
                                    .setPropertyUrn(RETENTION_POLICY)
                                    .setValues(
                                        new PrimitivePropertyValueArray(
                                            PrimitivePropertyValue.create("90d"))),
                                new StructuredPropertyValueAssignment()
                                    .setPropertyUrn(LEGACY_EXCLUDED)
                                    .setValues(
                                        new PrimitivePropertyValueArray(
                                            PrimitivePropertyValue.create("nightjar")))))),
                CUSTOMERS,
                events(
                    CUSTOMERS,
                    new DatasetProperties()
                        .setName("customers")
                        .setDescription(CUSTOMERS_DESCRIPTION),
                    // editedName shares the name label, so full text and a name-only
                    // configuration both match it
                    new EditableDatasetProperties().setName("quarterly ledger"),
                    // owners is not queried by default
                    new Ownership()
                        .setOwners(
                            new OwnerArray(
                                new Owner()
                                    .setOwner(CUSTOMERS_OWNER)
                                    .setType(OwnershipType.DATAOWNER))),
                    browsePaths("prod", "marketing"),
                    legacyBrowsePaths("/prod/marketing", "/shared/crm"),
                    new StructuredProperties()
                        .setProperties(
                            new StructuredPropertyValueAssignmentArray(
                                new StructuredPropertyValueAssignment()
                                    .setPropertyUrn(STEWARD_NOTE)
                                    .setValues(
                                        new PrimitivePropertyValueArray(
                                            PrimitivePropertyValue.create(
                                                "Approved by the finance stewards"))),
                                new StructuredPropertyValueAssignment()
                                    .setPropertyUrn(INTERNAL_CODE)
                                    .setValues(
                                        new PrimitivePropertyValueArray(
                                            PrimitivePropertyValue.create("kestrel"))),
                                new StructuredPropertyValueAssignment()
                                    .setPropertyUrn(HIDDEN_LABEL)
                                    .setValues(
                                        new PrimitivePropertyValueArray(
                                            PrimitivePropertyValue.create("quail")))))),
                ORDERS_CHART,
                events(
                    ORDERS_CHART,
                    new ChartInfo()
                        .setTitle("Orders by region")
                        .setDescription("Monthly orders")
                        .setLastModified(new ChangeAuditStamps()),
                    // tags is a URN field queried by default
                    new GlobalTags()
                        .setTags(
                            new TagAssociationArray(
                                new TagAssociation().setTag(new TagUrn("Confidential")))),
                    browsePaths("prod", "sales")),
                NIGHTLY_JOB,
                events(NIGHTLY_JOB),
                TITLE_MATCH,
                events(
                    TITLE_MATCH,
                    new DashboardInfo()
                        .setTitle("Quarterly revenue archive")
                        .setDescription("Revenue totals")
                        .setLastModified(new ChangeAuditStamps())),
                DESCRIPTION_MATCH,
                events(
                    DESCRIPTION_MATCH,
                    new DashboardInfo()
                        .setTitle("Revenue totals")
                        .setDescription("Quarterly revenue archive")
                        .setLastModified(new ChangeAuditStamps())),
                STG_DASHBOARD,
                events(
                    STG_DASHBOARD,
                    new DashboardInfo()
                        .setTitle("stg")
                        .setDescription("Load checks for batch2017")
                        .setLastModified(new ChangeAuditStamps())),
                STAGING_DASHBOARD,
                events(
                    STAGING_DASHBOARD,
                    new DashboardInfo()
                        .setTitle("Staging notes")
                        .setDescription("Load checks")
                        .setLastModified(new ChangeAuditStamps())),
                LIFETIME_DASHBOARD,
                events(
                    LIFETIME_DASHBOARD,
                    new DashboardInfo()
                        .setTitle("customerlifetimevalue")
                        .setDescription("Load checks")
                        .setLastModified(new ChangeAuditStamps())),
                CARGO_REPORT,
                events(
                    CARGO_REPORT,
                    new DashboardInfo()
                        .setTitle("Cargo2017 Report")
                        .setDescription("Harbor figures")
                        .setLastModified(new ChangeAuditStamps())),
                CARGO_OVERVIEW,
                events(
                    CARGO_OVERVIEW,
                    new DashboardInfo()
                        .setTitle("Cargo Overview")
                        .setDescription("Harbor figures")
                        .setLastModified(new ChangeAuditStamps())),
                MANIFEST,
                events(
                    MANIFEST,
                    new DashboardInfo()
                        .setTitle("Manifest20240101")
                        .setDescription("Harbor figures")
                        .setLastModified(new ChangeAuditStamps())),
                FREIGHT_BOARD,
                events(
                    FREIGHT_BOARD,
                    new DashboardInfo()
                        .setTitle("Freight Board")
                        .setDescription("Berth plan for cargo2018 vessels")
                        .setLastModified(new ChangeAuditStamps())),
                FLEET_OVERVIEW,
                events(
                    FLEET_OVERVIEW,
                    new DashboardInfo()
                        .setTitle("Fleet Overview")
                        .setDescription("Harbor figures")
                        .setLastModified(new ChangeAuditStamps())),
                FLEET_NOTES,
                events(
                    FLEET_NOTES,
                    new DashboardInfo()
                        .setTitle("Engineering notes")
                        .setDescription("Built on fleet_v2")
                        .setLastModified(new ChangeAuditStamps())),
                CAMEL_DESCRIPTION,
                events(
                    CAMEL_DESCRIPTION,
                    new DashboardInfo()
                        .setTitle("Wharf rebuilds")
                        .setDescription("Rebuilds the tideMarker snapshots weekly")
                        .setLastModified(new ChangeAuditStamps())),
                NON_LATIN,
                events(
                    NON_LATIN,
                    new DashboardInfo()
                        .setTitle("ग्राहक तालिका")
                        .setDescription("ข้อมูล ลูกค้า")
                        .setLastModified(new ChangeAuditStamps())),
                IDENTIFIERS,
                events(
                    IDENTIFIERS,
                    new DashboardInfo()
                        .setTitle("Pipeline keys")
                        .setDescription("Keyed by glue_id, db_id, pk_fk, dt_ts and s3_id")
                        .setLastModified(new ChangeAuditStamps())),
                IDENTIFIER_PART,
                events(
                    IDENTIFIER_PART,
                    new DashboardInfo()
                        .setTitle("Crawler overview")
                        .setDescription("Glue crawlers by account")
                        .setLastModified(new ChangeAuditStamps())),
                STEMMED_NAME,
                events(
                    STEMMED_NAME,
                    new DashboardInfo()
                        .setTitle("Marketing Overview")
                        .setDescription("Campaign spend")
                        .setLastModified(new ChangeAuditStamps()))),
            false);
    syncAfterWrite(getBulkProcessor());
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

  @AfterClass(alwaysRun = true)
  public void deleteV3Indices() throws IOException {
    for (String index : createdIndices) {
      getSearchClient()
          .deleteIndex(
              OperationFingerprint.EMPTY, new DeleteIndexRequest(index), RequestOptions.DEFAULT);
    }
  }

  /**
   * The engine accepts the mapping and settings of every V3 entity index of the registry, not only
   * the ones the other tests seed, and stores them in a form that compares equal on the next
   * system-update, which would otherwise apply or reindex them again every time.
   */
  @Test
  public void testEngineAcceptsEveryRegistryIndex() throws IOException {
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    int created = 0;
    for (MappingsBuilder.IndexMapping mapping :
        engineV3MappingsBuilder.getIndexMappings(opContext)) {
      if (!indexConvention.isV3EntityIndexType(mapping.getIndexName())) {
        continue;
      }
      String index = "accepted_" + mapping.getIndexName();
      Map<String, Object> settings =
          settingsBuilder.getSettings(indexConfiguration, mapping.getIndexName());
      try {
        indexBuilder.buildIndex(
            opContext,
            indexBuilder.buildReindexState(opContext, index, mapping.getMappings(), settings));
        ReindexConfig secondPass =
            indexBuilder.buildReindexState(opContext, index, mapping.getMappings(), settings);
        assertFalse(
            secondPass.requiresApplyMappings(),
            index
                + " mapping changed in the engine: "
                + differingPaths(secondPass.currentMappings(), secondPass.targetMappings()));
        assertFalse(
            secondPass.requiresApplySettings(),
            index
                + " settings changed in the engine: "
                + differingSettings(secondPass.currentSettings(), secondPass.targetSettings()));
      } finally {
        getSearchClient()
            .deleteIndex(
                OperationFingerprint.EMPTY, new DeleteIndexRequest(index), RequestOptions.DEFAULT);
      }
      created++;
    }
    assertTrue(created > 20, "Only " + created + " V3 indices");
  }

  /** Field paths where two mappings differ, compared the way system-update compares them. */
  private static List<String> differingPaths(
      Map<String, Object> current, Map<String, Object> target) {
    List<String> paths = new ArrayList<>();
    collectDifferences(current.get("properties"), target.get("properties"), "", paths);
    return paths.size() > 8 ? paths.subList(0, 8) : paths;
  }

  /** Index settings the target sets that the engine reports differently. */
  private static List<String> differingSettings(
      org.opensearch.common.settings.Settings current, Map<String, Object> target) {
    List<String> paths = new ArrayList<>();
    collectSettingDifferences(current, target, "", paths);
    return paths.size() > 8 ? paths.subList(0, 8) : paths;
  }

  private static void collectSettingDifferences(
      org.opensearch.common.settings.Settings current,
      Object target,
      String key,
      List<String> paths) {
    if (target instanceof Map<?, ?> targetMap) {
      for (Map.Entry<?, ?> entry : targetMap.entrySet()) {
        collectSettingDifferences(
            current,
            entry.getValue(),
            key.isEmpty() ? "" + entry.getKey() : key + "." + entry.getKey(),
            paths);
      }
      return;
    }
    String settingKey = key.startsWith("index.") ? key : "index." + key;
    String actual =
        target instanceof List<?>
            ? String.valueOf(current.getAsList(settingKey))
            : current.get(settingKey);
    if (!java.util.Objects.equals(actual, String.valueOf(target))) {
      paths.add(settingKey + ": " + actual + " != " + target);
    }
  }

  private static void collectDifferences(
      Object current, Object target, String path, List<String> paths) {
    if (current instanceof Map<?, ?> currentMap && target instanceof Map<?, ?> targetMap) {
      java.util.Set<String> keys = new java.util.TreeSet<>();
      currentMap.keySet().forEach(key -> keys.add(String.valueOf(key)));
      targetMap.keySet().forEach(key -> keys.add(String.valueOf(key)));
      for (String key : keys) {
        Object currentValue = currentMap.get(key);
        Object targetValue = targetMap.get(key);
        // The engine reports type object on mapped objects that the generated mapping leaves
        // implicit
        if ("type".equals(key)
            && "object".equals(String.valueOf(currentValue == null ? targetValue : currentValue))
            && (currentValue == null || targetValue == null)) {
          continue;
        }
        collectDifferences(currentValue, targetValue, path + "/" + key, paths);
      }
      return;
    }
    if (!java.util.Objects.equals(String.valueOf(current), String.valueOf(target))) {
      paths.add(path + ": " + current + " != " + target);
    }
  }

  @Test
  public void testV2EntityIndexExistsOnlyWhenEnabled() throws IOException {
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    for (String entityType : ENTITY_TYPES) {
      String v2Index = indexConvention.getEntityIndexName(opContext, entityType);
      assertEquals(indexExists(v2Index), isV2Enabled(), v2Index);
    }
    for (String index : createdIndices) {
      assertTrue(indexExists(index), index);
    }
  }

  @Test
  public void testFilter() {
    assertUrns(
        searchService
            .filter(
                opContext,
                DATASET_ENTITY_NAME,
                QueryUtils.newFilter("platform", HIVE.toString()),
                null,
                0,
                10)
            .getEntities(),
        ORDERS);
    // Callers that name the V2 .keyword subfield read the same subfield
    assertUrns(
        searchService
            .filter(
                opContext,
                DATASET_ENTITY_NAME,
                QueryUtils.newFilter("platform.keyword", HIVE.toString()),
                null,
                0,
                10)
            .getEntities(),
        ORDERS);
    // The UI sends entity type enum names; V3 stores the registry entity name
    SearchResult byType =
        searchService.filter(
            opContext,
            DATASET_ENTITY_NAME,
            QueryUtils.newFilter("_entityType", "DATASET"),
            null,
            0,
            10);
    assertEquals(byType.getNumEntities(), 2);
    // Facet extraction gets the same value as the query, so the Type facet does not list the
    // filter value a second time next to its bucket
    assertEquals(
        byType.getMetadata().getAggregations().stream()
            .filter(agg -> agg.getName().equals("_entityType"))
            .flatMap(agg -> agg.getFilterValues().stream().map(FilterValue::getValue))
            .collect(Collectors.toList()),
        List.of(DATASET_ENTITY_NAME));
  }

  @Test
  public void testStructuredPropertyFilter() {
    String field = "structuredProperties." + RETENTION_POLICY.getId();
    assertUrns(
        searchService
            .filter(opContext, DATASET_ENTITY_NAME, QueryUtils.newFilter(field, "90d"), null, 0, 10)
            .getEntities(),
        ORDERS);
    assertEquals(
        searchService.aggregateByValue(
            aggregateOperation(), List.of(DATASET_ENTITY_NAME), field, null, 10),
        Map.of("90d", 1L));
  }

  /**
   * Full-text search matches structured properties whose configuration includes them in the default
   * query. A configured property with queryByDefault false stays filterable, a property with no
   * configuration is not analyzed, and excludeFromFullTextSearch does not keep a configured
   * property out of V3 search.
   */
  @Test
  public void testSearchMatchesStructuredPropertyValues() {
    OperationContext fulltext = opContext.withSearchFlags(flags -> flags.setFulltext(true));
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "90d", null, null, 0, 10)
            .getEntities(),
        ORDERS);
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "stewards", null, null, 0, 10)
            .getEntities(),
        CUSTOMERS);
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "nightjar", null, null, 0, 10)
            .getEntities(),
        ORDERS);
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "kestrel", null, null, 0, 10)
            .getEntities());
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "quail", null, null, 0, 10)
            .getEntities());
    assertUrns(
        searchService
            .filter(
                opContext,
                DATASET_ENTITY_NAME,
                QueryUtils.newFilter("structuredProperties." + INTERNAL_CODE.getId(), "kestrel"),
                null,
                0,
                10)
            .getEntities(),
        CUSTOMERS);
    assertUrns(
        searchService
            .filter(
                opContext,
                DATASET_ENTITY_NAME,
                QueryUtils.newFilter("structuredProperties." + HIDDEN_LABEL.getId(), "quail"),
                null,
                0,
                10)
            .getEntities(),
        CUSTOMERS);
  }

  @Test
  public void testLineageUrnFilter() {
    // The filter LineageSearchService sends for a batch of related entities
    DataHubAppConfiguration appConfig = new DataHubAppConfiguration();
    appConfig.setMetadataChangeProposal(new MetadataChangeProposalConfig());
    appConfig
        .getMetadataChangeProposal()
        .setSideEffects(new MetadataChangeProposalConfig.SideEffectsConfig());
    appConfig
        .getMetadataChangeProposal()
        .getSideEffects()
        .setSchemaField(new MetadataChangeProposalConfig.SchemaFieldSideEffectsConfig());
    OperationContext fulltext = opContext.withSearchFlags(flags -> flags.setFulltext(true));

    Filter lineageFilter =
        QueryUtils.buildFilterWithUrns(appConfig, Set.of(ORDERS, ORDERS_CHART), null);
    assertUrns(
        searchService.search(fulltext, ENTITY_TYPES, "*", lineageFilter, null, 0, 10).getEntities(),
        ORDERS,
        ORDERS_CHART);

    // A facet filter picked on the lineage tab is combined with the URN criterion
    Filter facetedLineageFilter =
        QueryUtils.buildFilterWithUrns(
            appConfig,
            Set.of(ORDERS, CUSTOMERS),
            QueryUtils.newFilter("platform", HIVE.toString()));
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "*", facetedLineageFilter, null, 0, 10)
            .getEntities(),
        ORDERS);
  }

  @Test
  public void testAggregateByValue() {
    assertEquals(
        searchService.aggregateByValue(
            aggregateOperation(), List.of(DATASET_ENTITY_NAME), "platform", null, 10),
        Map.of(HIVE.toString(), 1L, POSTGRES.toString(), 1L));
    // The raw value, not the lower-cased root keyword
    assertEquals(
        searchService.aggregateByValue(
            aggregateOperation(), List.of(DATASET_ENTITY_NAME), "typeNames", null, 10),
        Map.of("Table", 1L));
  }

  @Test
  public void testDocCount() {
    assertEquals(searchService.docCount(opContext, DATASET_ENTITY_NAME, null), 2L);
    assertEquals(searchService.docCount(opContext, CHART_ENTITY_NAME, null), 1L);
    // Callers pass registry keys, which are lower-cased (glossaryterm for glossaryTerm), so the
    // stored entity type must match ignoring case
    assertEquals(searchService.docCount(opContext, "DATASET", null), 2L);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testRawEntity() {
    Map<Urn, Map<String, Object>> raw = searchService.raw(opContext, Set.of(ORDERS, ORDERS_CHART));
    assertEquals(raw.keySet(), Set.of(ORDERS, ORDERS_CHART));
    // _entityType is only stored on V3 documents
    assertEquals(raw.get(ORDERS).get("_entityType"), DATASET_ENTITY_NAME);
    assertEquals(raw.get(ORDERS_CHART).get("_entityType"), CHART_ENTITY_NAME);
    // Each aspect's fields sit at the root, as on V2, and under _aspects.<aspect>
    assertEquals(raw.get(ORDERS).get("name"), "orders");
    Map<String, Object> aspects = (Map<String, Object>) raw.get(ORDERS).get("_aspects");
    assertEquals(((Map<String, Object>) aspects.get("datasetProperties")).get("name"), "orders");
    // corpUserInfo.title keeps the source name, so the chart title stays on the root. copy_to
    // still fills the indexed name.
    assertEquals(raw.get(ORDERS_CHART).get("title"), "Orders by region");
    Map<String, Object> chartAspects = (Map<String, Object>) raw.get(ORDERS_CHART).get("_aspects");
    assertEquals(
        ((Map<String, Object>) chartAspects.get("chartInfo")).get("title"), "Orders by region");
  }

  @Test
  public void testExplain() {
    // Callers pass the URN; V3 documents live under a hashed _id
    ExplainResponse explain =
        searchService.explain(
            opContext,
            "orders",
            ORDERS.toString(),
            DATASET_ENTITY_NAME,
            null,
            null,
            null,
            null,
            10,
            List.of());
    assertTrue(explain.isExists());
    assertTrue(explain.isMatch());
  }

  /**
   * Keyword-surface parity on the engine. With hybrid read off, the shipped fulltext template
   * returns exactly what the same template without its keywordRerank sections returns for the same
   * query, filter, and viewer: the ordered URNs, the scores, the total, and the facets.
   */
  @Test
  public void testShippedFulltextServesItsKeywordOnlyResult() {
    String keywordOnlyUrn = "urn:li:searchTemplate:fulltextKeywordOnly";
    Map<String, SearchTemplateProperties> catalog = new HashMap<>();
    for (String urn : SearchTemplateBootstrap.urns()) {
      catalog.put(urn, SearchTemplateBootstrap.get(urn));
    }
    SearchTemplateProperties keywordOnly = SearchTemplateBootstrap.get(FULLTEXT_TEMPLATE);
    assertTrue(keywordOnly.hasRetrieval());
    keywordOnly.removeRetrieval();
    keywordOnly.removeKnn();
    keywordOnly.setApiVersion(SearchTemplateCapabilities.API_VERSION);
    catalog.put(keywordOnlyUrn, keywordOnly);
    OperationContext searching =
        opContext.withSearchTemplateRuntime(
            new SearchTemplateCoordinator(
                config,
                null,
                new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH, catalog),
                ForkJoinPool.commonPool(),
                SearchTemplateComponentRegistry.empty(),
                SearchTemplateGates.none()));
    List<String> facets = List.of("platform", "_entityType", "typeNames");
    for (Filter filter : Arrays.asList(null, QueryUtils.newFilter("platform", HIVE.toString()))) {
      List<SearchResult> served = new ArrayList<>();
      for (String template : List.of(FULLTEXT_TEMPLATE, keywordOnlyUrn)) {
        served.add(
            searchService.search(
                searching.withSearchFlags(
                    flags -> flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(template))),
                ENTITY_TYPES,
                "orders",
                filter,
                null,
                0,
                10,
                facets));
      }
      SearchResult shipped = served.get(0);
      SearchResult expected = served.get(1);
      assertFalse(shipped.getEntities().isEmpty(), String.valueOf(filter));
      assertEquals(
          shipped.getEntities().stream().map(SearchEntity::getEntity).toList(),
          expected.getEntities().stream().map(SearchEntity::getEntity).toList());
      assertEquals(
          shipped.getEntities().stream().map(SearchEntity::getScore).toList(),
          expected.getEntities().stream().map(SearchEntity::getScore).toList());
      assertEquals(shipped.getNumEntities(), expected.getNumEntities());
      assertEquals(
          shipped.getMetadata().getAggregations(), expected.getMetadata().getAggregations());
    }
  }

  /**
   * The engine stage ({@code ranking.rescore}) runs as a native rescore on every engine and orders
   * the window by its signals: the same two hits come back in either order depending only on the
   * signal's weights. A raw template {@code rescore} also runs: the engines reject any sort beside
   * a rescore except {@code _score} alone.
   */
  @Test
  public void testEngineStageRescoreRunsAndOrdersTheWindow() {
    Map<String, SearchTemplateProperties> catalog = new HashMap<>();
    for (String urn : SearchTemplateBootstrap.urns()) {
      catalog.put(urn, SearchTemplateBootstrap.get(urn));
    }
    String nameFirstUrn = "urn:li:searchTemplate:engineStageNameFirst";
    String nameLastUrn = "urn:li:searchTemplate:engineStageNameLast";
    String rawRescoreUrn = "urn:li:searchTemplate:rawRescore";
    catalog.put(nameFirstUrn, engineStageFulltext(1000.0, 1.0));
    catalog.put(nameLastUrn, engineStageFulltext(1.0, 1000.0));
    SearchTemplateProperties raw = keywordOnlyFulltext();
    raw.setRescore(
        "{ \"window_size\": 10, \"query\": { \"rescore_query\": { \"match_all\": {} },"
            + " \"query_weight\": 1.0, \"rescore_query_weight\": 1.0 } }");
    catalog.put(rawRescoreUrn, raw);
    OperationContext searching =
        opContext.withSearchTemplateRuntime(
            new SearchTemplateCoordinator(
                config,
                null,
                new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH, catalog),
                ForkJoinPool.commonPool(),
                SearchTemplateComponentRegistry.empty(),
                SearchTemplateGates.none()));
    Map<String, List<Urn>> served = new HashMap<>();
    for (String template : List.of(nameFirstUrn, nameLastUrn, rawRescoreUrn)) {
      served.put(
          template,
          searchService
              .search(
                  searching.withSearchFlags(
                      flags ->
                          flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(template))),
                  ENTITY_TYPES,
                  "orders",
                  null,
                  null,
                  0,
                  10)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList());
    }
    // The dataset is named exactly "orders"; the chart's title only contains it.
    assertEquals(served.get(nameFirstUrn), List.of(ORDERS, ORDERS_CHART));
    assertEquals(served.get(nameLastUrn), List.of(ORDERS_CHART, ORDERS));
    assertEqualsNoOrder(served.get(rawRescoreUrn), List.of(ORDERS, ORDERS_CHART));
  }

  /** The shipped fulltext body without its vector rerank, so keyword order is all that ranks. */
  private static SearchTemplateProperties keywordOnlyFulltext() {
    SearchTemplateProperties keywordOnly = SearchTemplateBootstrap.get(FULLTEXT_TEMPLATE);
    keywordOnly.removeRetrieval();
    keywordOnly.removeKnn();
    keywordOnly.setApiVersion(SearchTemplateCapabilities.API_VERSION);
    return keywordOnly;
  }

  /** Keyword-only fulltext with one engine-stage NAME_MATCH signal and no SCORE signal. */
  private static SearchTemplateProperties engineStageFulltext(double trueValue, double falseValue) {
    return engineStage(
        new RankingSignal()
            .setName("nameMatch")
            .setKind(RankingSignalKind.NAME_MATCH)
            .setBoost(1.0)
            .setNormalization(
                new RankingNormalization()
                    .setType(RankingNormalizationType.BOOLEAN)
                    .setTrueValue(trueValue)
                    .setFalseValue(falseValue)));
  }

  /** Keyword-only fulltext whose engine stage is {@code signal} alone, over a window of 10. */
  private static SearchTemplateProperties engineStage(RankingSignal signal) {
    SearchTemplateProperties template = keywordOnlyFulltext();
    template.setCapabilities(new StringArray(List.of(SearchTemplateCapabilities.RANKING_RESCORE)));
    template.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setWindow(10)
                    .setSignals(new RankingSignalArray(List.of(signal)))));
    return template;
  }

  /**
   * An engine-stage formula runs as a sum of native function scores on every engine. The same two
   * signals order the same two hits one way as a product and the other way as a sum: the dataset
   * named "orders" earns {@code nameMatch} 4 (the chart 0.1), and the chart alone earns {@code
   * chartOnly} 20. As a product the dataset scores 4 and the chart 2; as a sum 5 and 20.1.
   */
  @Test
  public void testEngineStageFormulaSumOrdersDifferentlyFromTheProduct() {
    Map<String, SearchTemplateProperties> catalog = new HashMap<>();
    for (String urn : SearchTemplateBootstrap.urns()) {
      catalog.put(urn, SearchTemplateBootstrap.get(urn));
    }
    String productUrn = "urn:li:searchTemplate:engineStageProduct";
    String sumUrn = "urn:li:searchTemplate:engineStageSum";
    catalog.put(productUrn, engineStageNameAndChart(null));
    catalog.put(sumUrn, engineStageNameAndChart("nameMatch + chartOnly"));
    OperationContext searching =
        opContext.withSearchTemplateRuntime(
            new SearchTemplateCoordinator(
                config,
                null,
                new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH, catalog),
                ForkJoinPool.commonPool(),
                SearchTemplateComponentRegistry.empty(),
                SearchTemplateGates.none()));
    Map<String, List<Urn>> served = new HashMap<>();
    for (String template : List.of(productUrn, sumUrn)) {
      served.put(
          template,
          searchService
              .search(
                  searching.withSearchFlags(
                      flags ->
                          flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(template))),
                  ENTITY_TYPES,
                  "orders",
                  null,
                  null,
                  0,
                  10)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList());
    }
    assertEquals(served.get(productUrn), List.of(ORDERS, ORDERS_CHART));
    assertEquals(served.get(sumUrn), List.of(ORDERS_CHART, ORDERS));
  }

  /**
   * Keyword-only fulltext whose engine stage is a {@code nameMatch} flag (4 or 0.1) and a {@code
   * chartOnly} weight of 20 on charts, combined by {@code formula} (unset is the product).
   */
  private static SearchTemplateProperties engineStageNameAndChart(@Nullable String formula) {
    RankingSignal nameMatch =
        new RankingSignal()
            .setName("nameMatch")
            .setKind(RankingSignalKind.NAME_MATCH)
            .setBoost(1.0)
            .setNormalization(
                new RankingNormalization()
                    .setType(RankingNormalizationType.BOOLEAN)
                    .setTrueValue(4.0)
                    .setFalseValue(0.1));
    // Both weights are 20, so every chart earns it and other types stay neutral.
    RankingSignal chartOnly =
        new RankingSignal()
            .setName("chartOnly")
            .setKind(RankingSignalKind.BACKUP_NAME)
            .setEntityTypes(new StringArray(List.of(CHART_ENTITY_NAME)))
            .setBoost(1.0)
            .setNormalization(
                new RankingNormalization()
                    .setType(RankingNormalizationType.BOOLEAN)
                    .setTrueValue(20.0)
                    .setFalseValue(20.0));
    SearchTemplateProperties template = engineStage(nameMatch);
    SearchTemplateRankingRescore rescore = template.getRanking().getRescore();
    rescore.setSignals(new RankingSignalArray(List.of(nameMatch, chartOnly)));
    if (formula != null) {
      rescore.setFormula(formula);
    }
    return template;
  }

  /**
   * Continuous engine-stage signals run as range and decay functions on every engine. Three
   * datasets match the query: a busy one modified long ago, a quiet one modified recently, and one
   * with neither value. A rising usage curve, a falling one and a freshness curve each order them
   * differently, and a missing number reads as 0 while a missing date is neutral.
   */
  @Test
  public void testEngineStageContinuousSignalsOrderTheWindow() throws Exception {
    long day = 24L * 60 * 60 * 1000;
    long now = System.currentTimeMillis();
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    indexer.processBatch(
        opContext,
        Map.of(
            BUSY_DATASET,
            events(
                BUSY_DATASET,
                new DatasetProperties()
                    .setName(CURVE_WORD + "_busy")
                    .setLastModified(new TimeStamp().setTime(now - 150 * day)),
                new UsageFeatures().setQueryCountPercentileLast30Days(90)),
            QUIET_DATASET,
            events(
                QUIET_DATASET,
                new DatasetProperties()
                    .setName(CURVE_WORD + "_quiet")
                    .setLastModified(new TimeStamp().setTime(now - 5 * day)),
                new UsageFeatures().setQueryCountPercentileLast30Days(10)),
            UNUSED_DATASET,
            events(UNUSED_DATASET, new DatasetProperties().setName(CURVE_WORD + "_unused"))),
        false);
    syncAfterWrite(getBulkProcessor());
    try {
      Map<String, SearchTemplateProperties> catalog = new HashMap<>();
      for (String urn : SearchTemplateBootstrap.urns()) {
        catalog.put(urn, SearchTemplateBootstrap.get(urn));
      }
      String risingUrn = "urn:li:searchTemplate:engineStageUsageRising";
      String fallingUrn = "urn:li:searchTemplate:engineStageUsageFalling";
      String freshUrn = "urn:li:searchTemplate:engineStageFreshness";
      catalog.put(
          risingUrn,
          engineStage(
              curveSignal(
                  RankingSignalKind.FIELD_NUMBER,
                  "usagePercentile30d",
                  new RankingNormalization()
                      .setType(RankingNormalizationType.LINEAR)
                      .setInputMin(0.0)
                      .setInputMax(100.0)
                      .setOutputMin(1.0)
                      .setOutputMax(1000.0))));
      catalog.put(
          fallingUrn,
          engineStage(
              curveSignal(
                  RankingSignalKind.FIELD_NUMBER,
                  "usagePercentile30d",
                  new RankingNormalization()
                      .setType(RankingNormalizationType.LINEAR_DECAY)
                      .setScale(100.0)
                      .setOutputMin(1.0)
                      .setOutputMax(1000.0))));
      catalog.put(
          freshUrn,
          engineStage(
              curveSignal(
                  RankingSignalKind.FIELD_AGE_DAYS,
                  "sourceLastModifiedAt",
                  new RankingNormalization()
                      .setType(RankingNormalizationType.LINEAR_DECAY)
                      .setScale(180.0)
                      .setOutputMin(1.0)
                      .setOutputMax(1000.0))));
      OperationContext searching =
          opContext.withSearchTemplateRuntime(
              new SearchTemplateCoordinator(
                  config,
                  null,
                  new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH, catalog),
                  ForkJoinPool.commonPool(),
                  SearchTemplateComponentRegistry.empty(),
                  SearchTemplateGates.none()));
      Map<String, List<Urn>> served = new HashMap<>();
      for (String template : List.of(risingUrn, fallingUrn, freshUrn)) {
        served.put(
            template,
            searchService
                .search(
                    searching.withSearchFlags(
                        flags ->
                            flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(template))),
                    List.of(DATASET_ENTITY_NAME),
                    CURVE_WORD,
                    null,
                    null,
                    0,
                    10)
                .getEntities()
                .stream()
                .map(SearchEntity::getEntity)
                .toList());
      }
      // Rising: 900.1, 100.9, and c(0) = 1 for the dataset without usage.
      assertEquals(served.get(risingUrn), List.of(BUSY_DATASET, QUIET_DATASET, UNUSED_DATASET));
      // Falling from 0: c(0) = 1000 for the missing value, then 900.1 and 100.9.
      assertEquals(served.get(fallingUrn), List.of(UNUSED_DATASET, QUIET_DATASET, BUSY_DATASET));
      // Freshness: 5 days old 972.3, 150 days old 167.5, no date neutral.
      assertEquals(served.get(freshUrn), List.of(QUIET_DATASET, BUSY_DATASET, UNUSED_DATASET));
    } finally {
      // Other tests count the datasets.
      indexer.processBatch(
          opContext,
          Map.of(
              BUSY_DATASET,
              keyDeletion(BUSY_DATASET),
              QUIET_DATASET,
              keyDeletion(QUIET_DATASET),
              UNUSED_DATASET,
              keyDeletion(UNUSED_DATASET)),
          false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /** One continuous engine-stage signal with boost 1. */
  private static RankingSignal curveSignal(
      RankingSignalKind kind, String field, RankingNormalization normalization) {
    return new RankingSignal()
        .setName("curve")
        .setKind(kind)
        .setField(field)
        .setBoost(1.0)
        .setNormalization(normalization);
  }

  /**
   * A numeric structured-property signal is neutral where a searched index does not map the
   * property, instead of failing the search: V3 maps a property only on the entity types its
   * definition lists, and a decay on a field an index does not map fails every shard. The property
   * here is a number listed only for charts, and the search reads datasets, so the stored template
   * ranks as the same template without its engine stage does. Both are stored, since a classpath
   * template reads no definition.
   */
  @Test
  public void testEngineStagePropertySignalIsNeutralWhereTheIndexDoesNotMapIt() {
    Urn chartRank = UrnUtils.getUrn("urn:li:structuredProperty:chartRank");
    StructuredPropertyDefinition chartRankDefinition =
        new StructuredPropertyDefinition()
            .setQualifiedName(chartRank.getId())
            .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "number"))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.chart")));
    Urn rankedUrn = UrnUtils.getUrn("urn:li:searchTemplate:engineStageUnmappedProperty");
    Urn plainUrn = UrnUtils.getUrn("urn:li:searchTemplate:engineStageUnmappedPlain");
    SearchTemplateProperties ranked =
        engineStage(
            new RankingSignal()
                .setName("chartRank")
                .setKind(RankingSignalKind.STRUCTURED_PROPERTY)
                .setPropertyUrn(chartRank)
                .setBoost(1.0)
                .setNormalization(
                    new RankingNormalization()
                        .setType(RankingNormalizationType.LINEAR_DECAY)
                        .setScale(100.0)
                        .setOutputMin(1.0)
                        .setOutputMax(1000.0)));
    CachingAspectRetriever stored =
        withStored(
            opContext.getRetrieverContext().getCachingAspectRetriever(),
            Map.of(rankedUrn, ranked, plainUrn, keywordOnlyFulltext()),
            Map.of(chartRank, chartRankDefinition));
    RetrieverContext retrieverContext =
        RetrieverContext.builder()
            .aspectRetriever(stored)
            .cachingAspectRetriever(stored)
            .graphRetriever(GraphRetriever.EMPTY)
            .searchRetriever(opContext.getRetrieverContext().getSearchRetriever())
            .build();
    Map<String, SearchTemplateProperties> catalog = new HashMap<>();
    for (String urn : SearchTemplateBootstrap.urns()) {
      catalog.put(urn, SearchTemplateBootstrap.get(urn));
    }
    OperationContext searching =
        TestOperationContexts.systemContextNoSearchAuthorization(
                () -> retrieverContext, opContext.getSearchContext())
            .withSearchTemplateRuntime(
                new SearchTemplateCoordinator(
                    config,
                    null,
                    new SearchTemplateLoader(0, SearchTemplateSource.STORAGE, catalog),
                    ForkJoinPool.commonPool(),
                    SearchTemplateComponentRegistry.empty(),
                    SearchTemplateGates.none()));
    Map<Urn, List<Urn>> served = new HashMap<>();
    for (Urn template : List.of(rankedUrn, plainUrn)) {
      served.put(
          template,
          searchService
              .search(
                  searching.withSearchFlags(
                      flags -> flags.setFulltext(true).setSearchTemplate(template)),
                  List.of(DATASET_ENTITY_NAME),
                  "orders",
                  null,
                  null,
                  0,
                  10)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList());
    }
    assertTrue(served.get(rankedUrn).contains(ORDERS));
    assertEquals(served.get(rankedUrn), served.get(plainUrn));
  }

  /**
   * A numeric structured-property signal ranks where every searched index maps the property as a
   * number. Two datasets hold the property, one at 90 and one at 10: a rising curve puts the higher
   * value first (900.1 against 100.9) and a falling one the lower. The templates are stored, since
   * a classpath template reads no definition.
   */
  @Test
  public void testEngineStagePropertySignalOrdersWhereTheIndexMapsIt() throws Exception {
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    indexer.processBatch(
        opContext,
        Map.of(
            HIGH_RANK_DATASET,
            events(
                HIGH_RANK_DATASET,
                new DatasetProperties().setName(RANK_WORD + "_high"),
                datasetRank(90.0)),
            LOW_RANK_DATASET,
            events(
                LOW_RANK_DATASET,
                new DatasetProperties().setName(RANK_WORD + "_low"),
                datasetRank(10.0))),
        false);
    syncAfterWrite(getBulkProcessor());
    try {
      Urn risingUrn = UrnUtils.getUrn("urn:li:searchTemplate:engineStagePropertyRising");
      Urn fallingUrn = UrnUtils.getUrn("urn:li:searchTemplate:engineStagePropertyFalling");
      SearchTemplateProperties rising =
          engineStage(
              datasetRankSignal(
                  new RankingNormalization()
                      .setType(RankingNormalizationType.LINEAR)
                      .setInputMin(0.0)
                      .setInputMax(100.0)
                      .setOutputMin(1.0)
                      .setOutputMax(1000.0)));
      SearchTemplateProperties falling =
          engineStage(
              datasetRankSignal(
                  new RankingNormalization()
                      .setType(RankingNormalizationType.LINEAR_DECAY)
                      .setScale(100.0)
                      .setOutputMin(1.0)
                      .setOutputMax(1000.0)));
      CachingAspectRetriever stored =
          withStored(
              opContext.getRetrieverContext().getCachingAspectRetriever(),
              Map.of(risingUrn, rising, fallingUrn, falling),
              Map.of(DATASET_RANK, datasetRankDefinition()));
      RetrieverContext retrieverContext =
          RetrieverContext.builder()
              .aspectRetriever(stored)
              .cachingAspectRetriever(stored)
              .graphRetriever(GraphRetriever.EMPTY)
              .searchRetriever(opContext.getRetrieverContext().getSearchRetriever())
              .build();
      Map<String, SearchTemplateProperties> catalog = new HashMap<>();
      for (String urn : SearchTemplateBootstrap.urns()) {
        catalog.put(urn, SearchTemplateBootstrap.get(urn));
      }
      OperationContext searching =
          TestOperationContexts.systemContextNoSearchAuthorization(
                  () -> retrieverContext, opContext.getSearchContext())
              .withSearchTemplateRuntime(
                  new SearchTemplateCoordinator(
                      config,
                      null,
                      new SearchTemplateLoader(0, SearchTemplateSource.STORAGE, catalog),
                      ForkJoinPool.commonPool(),
                      SearchTemplateComponentRegistry.empty(),
                      SearchTemplateGates.none()));
      Map<Urn, List<Urn>> served = new HashMap<>();
      for (Urn template : List.of(risingUrn, fallingUrn)) {
        served.put(
            template,
            searchService
                .search(
                    searching.withSearchFlags(
                        flags -> flags.setFulltext(true).setSearchTemplate(template)),
                    List.of(DATASET_ENTITY_NAME),
                    RANK_WORD,
                    null,
                    null,
                    0,
                    10)
                .getEntities()
                .stream()
                .map(SearchEntity::getEntity)
                .toList());
      }
      assertEquals(served.get(risingUrn), List.of(HIGH_RANK_DATASET, LOW_RANK_DATASET));
      assertEquals(served.get(fallingUrn), List.of(LOW_RANK_DATASET, HIGH_RANK_DATASET));
    } finally {
      // Other tests count the datasets.
      indexer.processBatch(
          opContext,
          Map.of(
              HIGH_RANK_DATASET,
              keyDeletion(HIGH_RANK_DATASET),
              LOW_RANK_DATASET,
              keyDeletion(LOW_RANK_DATASET)),
          false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /** A number listed for datasets; {@code setUp} maps it on the dataset index. */
  private static StructuredPropertyDefinition datasetRankDefinition() {
    return new StructuredPropertyDefinition()
        .setQualifiedName(DATASET_RANK.getId())
        .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "number"))
        .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")));
  }

  private static StructuredProperties datasetRank(double value) {
    return new StructuredProperties()
        .setProperties(
            new StructuredPropertyValueAssignmentArray(
                new StructuredPropertyValueAssignment()
                    .setPropertyUrn(DATASET_RANK)
                    .setValues(
                        new PrimitivePropertyValueArray(PrimitivePropertyValue.create(value)))));
  }

  /** An engine-stage signal on {@link #DATASET_RANK} with boost 1. */
  private static RankingSignal datasetRankSignal(RankingNormalization normalization) {
    return new RankingSignal()
        .setName("rank")
        .setKind(RankingSignalKind.STRUCTURED_PROPERTY)
        .setPropertyUrn(DATASET_RANK)
        .setBoost(1.0)
        .setNormalization(normalization);
  }

  /**
   * {@code base} with {@code templates} and {@code definitions} stored, so a template loads from
   * storage, not the classpath, and its signals read their definitions.
   */
  private static CachingAspectRetriever withStored(
      CachingAspectRetriever base,
      Map<Urn, SearchTemplateProperties> templates,
      Map<Urn, StructuredPropertyDefinition> definitions) {
    return new CachingAspectRetriever() {
      @Nonnull
      @Override
      public Map<Urn, Map<String, Aspect>> getLatestAspectObjects(
          @Nonnull OperationFingerprint context, Set<Urn> urns, Set<String> aspectNames) {
        Map<Urn, Map<String, Aspect>> found = new HashMap<>();
        Set<Urn> rest = new HashSet<>();
        for (Urn urn : urns) {
          Map<String, Aspect> aspects = new HashMap<>();
          if (templates.containsKey(urn)
              && aspectNames.contains(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME)) {
            aspects.put(
                SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME,
                new Aspect(
                    GenericRecordUtils.copy(templates.get(urn), SearchTemplateProperties.class)
                        .data()));
          }
          if (definitions.containsKey(urn)
              && aspectNames.contains(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)) {
            aspects.put(
                STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                new Aspect(
                    GenericRecordUtils.copy(
                            definitions.get(urn), StructuredPropertyDefinition.class)
                        .data()));
          }
          if (aspects.isEmpty()) {
            rest.add(urn);
          } else {
            found.put(urn, aspects);
          }
        }
        if (!rest.isEmpty()) {
          found.putAll(base.getLatestAspectObjects(context, rest, aspectNames));
        }
        return found;
      }

      @Nonnull
      @Override
      public Map<Urn, Map<String, SystemAspect>> getLatestSystemAspects(
          @Nonnull OperationFingerprint context, Map<Urn, Set<String>> urnAspectNames) {
        Map<Urn, Map<String, SystemAspect>> found =
            new HashMap<>(base.getLatestSystemAspects(context, urnAspectNames));
        urnAspectNames.forEach(
            (urn, aspectNames) -> {
              if (templates.containsKey(urn)
                  && aspectNames.contains(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME)) {
                AuditStamp stamp =
                    new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn(SYSTEM_ACTOR));
                found.put(
                    urn,
                    Map.of(
                        SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME,
                        TestSystemAspect.builder()
                            .urn(urn)
                            .recordTemplate(templates.get(urn))
                            .systemMetadata(new SystemMetadata().setAspectModified(stamp))
                            .auditStamp(stamp)
                            .build()));
              }
            });
        return found;
      }

      @Nonnull
      @Override
      public Map<Urn, Boolean> entityExists(@Nonnull OperationFingerprint context, Set<Urn> urns) {
        return base.entityExists(context, urns);
      }

      @Nonnull
      @Override
      public EntityRegistry getEntityRegistry() {
        return base.getEntityRegistry();
      }
    };
  }

  /**
   * A child of the shipped fulltext that names a synonym list finds a dataset by a synonym the
   * synonym files and the analyzers do not know: the clauses the template writes search it.
   */
  @Test
  public void testATemplateSynonymListFindsTheOtherWord() throws Exception {
    Map<String, SearchTemplateProperties> catalog = new HashMap<>();
    for (String urn : SearchTemplateBootstrap.urns()) {
      catalog.put(urn, SearchTemplateBootstrap.get(urn));
    }
    String synonymsUrn = "urn:li:searchTemplate:fulltextSynonymList";
    catalog.put(
        synonymsUrn,
        new SearchTemplateProperties()
            .setName("Fulltext with a synonym list")
            .setDialect(SearchTemplateDialect.ELASTICSEARCH)
            .setParent(UrnUtils.getUrn(FULLTEXT_TEMPLATE))
            .setLists(
                new SearchTemplateWordListMap(
                    Map.of(
                        "invented",
                        new SearchTemplateWordList()
                            .setValues(
                                new StringArray(List.of(SYNONYM_WORD + ", " + SYNONYM_PARTNER))))))
            .setNormalization(
                new SearchTemplateNormalization()
                    .setSynonymLists(new StringArray(List.of("invented")))));
    OperationContext searching =
        opContext.withSearchTemplateRuntime(
            new SearchTemplateCoordinator(
                config,
                null,
                new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH, catalog),
                ForkJoinPool.commonPool(),
                SearchTemplateComponentRegistry.empty(),
                SearchTemplateGates.none()));
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(
          opContext,
          Map.of(
              SYNONYM_DATASET,
              events(SYNONYM_DATASET, new DatasetProperties().setName(SYNONYM_WORD)),
              SYNONYM_PARTNER_DATASET,
              events(SYNONYM_PARTNER_DATASET, new DatasetProperties().setName(SYNONYM_PARTNER))),
          false);
      syncAfterWrite(getBulkProcessor());
      Map<String, List<Urn>> served = new HashMap<>();
      for (String template : List.of(FULLTEXT_TEMPLATE, synonymsUrn)) {
        served.put(
            template,
            searchService
                .search(
                    searching.withSearchFlags(
                        flags ->
                            flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(template))),
                    List.of(DATASET_ENTITY_NAME),
                    SYNONYM_WORD,
                    null,
                    null,
                    0,
                    10)
                .getEntities()
                .stream()
                .map(SearchEntity::getEntity)
                .toList());
      }
      assertEquals(served.get(FULLTEXT_TEMPLATE), List.of(SYNONYM_DATASET));
      assertEqualsNoOrder(
          served.get(synonymsUrn), List.of(SYNONYM_DATASET, SYNONYM_PARTNER_DATASET));
    } finally {
      // Other tests count the datasets.
      indexer.processBatch(
          opContext,
          Map.of(
              SYNONYM_DATASET,
              keyDeletion(SYNONYM_DATASET),
              SYNONYM_PARTNER_DATASET,
              keyDeletion(SYNONYM_PARTNER_DATASET)),
          false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  @Test
  public void testSearch() {
    OperationContext fulltext = opContext.withSearchFlags(flags -> flags.setFulltext(true));
    assertShippedClasspathTemplate(
        fulltext, "orders", "urn:li:searchTemplate:searchLight", "urn:li:searchTemplate:light");
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "orders", null, null, 0, 10)
            .getEntities(),
        ORDERS);
    assertUrns(
        searchService
            .search(fulltext, List.of(DATASET_ENTITY_NAME), "ORDERS", null, null, 0, 10)
            .getEntities(),
        ORDERS);

    SearchResult acrossEntities =
        searchService.search(
            fulltext,
            ENTITY_TYPES,
            "orders",
            null,
            null,
            0,
            10,
            List.of("platform", "_entityType", "typeNames"));
    assertUrns(acrossEntities.getEntities(), ORDERS, ORDERS_CHART);
    Map<String, Map<String, Long>> facets =
        acrossEntities.getMetadata().getAggregations().stream()
            .collect(
                Collectors.toMap(
                    AggregationMetadata::getName, AggregationMetadata::getAggregations));
    assertEquals(facets.get("platform"), Map.of(HIVE.toString(), 1L));
    assertEquals(facets.get("typeNames"), Map.of("Table", 1L));
    assertEquals(facets.get("_entityType"), Map.of(DATASET_ENTITY_NAME, 1L, CHART_ENTITY_NAME, 1L));
    // Each returned Type value filters back to its entities
    for (Map.Entry<String, Urn> type :
        Map.of(DATASET_ENTITY_NAME, ORDERS, CHART_ENTITY_NAME, ORDERS_CHART).entrySet()) {
      assertUrns(
          searchService
              .search(
                  fulltext,
                  ENTITY_TYPES,
                  "orders",
                  QueryUtils.newFilter("_entityType", type.getKey()),
                  null,
                  0,
                  10)
              .getEntities(),
          type.getValue());
    }

    // A quoted query runs no simple query, so only the exact and prefix matches on the identity
    // fields (name, title, qualified name, id and urn) remain
    assertUrns(
        searchService
            .search(fulltext, ENTITY_TYPES, "\"orders by region\"", null, null, 0, 10)
            .getEntities(),
        ORDERS_CHART);

    // Keyword roots sort in raw UTF-8 order. "Orders by region" sorts before "orders" and
    // "sales.orders". Descending uses the dataset's "sales.orders", which sorts after the chart.
    for (Map.Entry<SortOrder, List<Urn>> sort :
        Map.of(
                SortOrder.ASCENDING, List.of(ORDERS_CHART, ORDERS),
                SortOrder.DESCENDING, List.of(ORDERS, ORDERS_CHART))
            .entrySet()) {
      assertEquals(
          searchService
              .search(
                  fulltext,
                  ENTITY_TYPES,
                  "orders",
                  null,
                  List.of(new SortCriterion().setField("_entityName").setOrder(sort.getKey())),
                  0,
                  10)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .collect(Collectors.toList()),
          sort.getValue(),
          sort.getKey().toString());
    }
  }

  /**
   * Highlighting is opt-in, but matched fields are not. The light query reads name and id, and the
   * stored values that contain the query are reported with highlighting off. The exact name term is
   * named {@code matchedField:name}, the same label the source scan already recorded, so it is not
   * reported again with an empty value.
   */
  @Test
  public void testSearchReportsNoMatchedFieldsWithoutOptIn() {
    SearchEntity hit = onlyHit("customers", flags -> flags);
    assertEquals(hit.getEntity(), CUSTOMERS);
    assertCustomersQueriedFields(hit);
  }

  /**
   * Opting a field in adds it only when the query read it. This light query reads name and id, so
   * description stays out. The dataset key {@code sales.customers} is reported as id because the
   * query searched id and that stored value contains the query.
   */
  @Test
  public void testSearchReportsOptedInMatchedFields() {
    assertCustomersQueriedFields(onlyHit("customers", optIn("name")));
    assertCustomersQueriedFields(onlyHit("customers", optIn("description")));
    assertCustomersQueriedFields(onlyHit("customers", optIn("name", "description")));
  }

  /**
   * A structured property is read where it is stored: {@code copy_to} fills the shared field the
   * query reads, which {@code _source} does not hold. The property is reported because the query
   * read it, including when the request opts in a different field.
   */
  @Test
  public void testSearchReportsOptedInStructuredPropertyMatchedFields() {
    String field = "structuredProperties." + LEGACY_EXCLUDED.getId();
    SearchEntity withProperty = onlyHit("nightjar", optIn(field));
    assertEquals(withProperty.getEntity(), ORDERS);
    assertEquals(matchedFieldNames(withProperty), List.of(field));
    assertEquals(matchedFieldValue(withProperty, field), "nightjar");

    SearchEntity byName = onlyHit("nightjar", optIn("name"));
    assertEquals(matchedFieldNames(byName), List.of(field), byName.getMatchedFields().toString());
    assertEquals(matchedFieldValue(byName, field), "nightjar");
  }

  /**
   * A field the query does not read is not added. Owners, an aspect path, a wildcard, and a
   * structured property whose value does not contain the query leave the queried-field report
   * unchanged.
   */
  @Test
  public void testSearchDropsMatchedFieldsTheQueryDoesNotRead() {
    for (String field :
        List.of(
            "owners",
            "_aspects.datasetProperties.name",
            "*",
            "structuredProperties." + HIDDEN_LABEL.getId())) {
      SearchEntity hit = onlyHit("customers", optIn(field));
      assertFalse(matchedFieldNames(hit).contains(field), hit.getMatchedFields().toString());
      assertCustomersQueriedFields(hit);
    }
  }

  /** {@code skipHighlighting} clears highlights. Fields the query read are still reported. */
  @Test
  public void testSkipHighlightingClearsOptedInMatchedFields() {
    assertCustomersQueriedFields(
        onlyHit("customers", flags -> optIn("name").apply(flags).setSkipHighlighting(true)));
  }

  /**
   * {@code customHighlightingFields} replaces the highlight set. It does not drop fields the query
   * read, and description is not among them for this light query.
   */
  @Test
  public void testCustomHighlightingFieldsReplaceMatchedFields() {
    assertCustomersQueriedFields(
        onlyHit(
            "customers",
            flags -> optIn("name").apply(flags).setCustomHighlightingFields(names("description"))));
  }

  private static void assertCustomersQueriedFields(@Nonnull SearchEntity hit) {
    assertEquals(matchedFieldNames(hit), List.of("name", "id"), hit.getMatchedFields().toString());
    assertEquals(matchedFieldValue(hit, "name"), "customers");
    assertEquals(matchedFieldValue(hit, "id"), "sales.customers");
  }

  @Nonnull
  private static UnaryOperator<SearchFlags> optIn(@Nonnull String... fields) {
    return flags -> flags.setHighlightFields(new HighlightFieldOverrides().setAdd(names(fields)));
  }

  /** The one hit of a full-text dataset search. */
  @Nonnull
  private SearchEntity onlyHit(
      @Nonnull String query, @Nonnull UnaryOperator<SearchFlags> searchFlags) {
    SearchEntityArray hits =
        searchService
            .search(
                opContext.withSearchFlags(flags -> searchFlags.apply(flags.setFulltext(true))),
                List.of(DATASET_ENTITY_NAME),
                query,
                null,
                null,
                0,
                10)
            .getEntities();
    assertEquals(hits.size(), 1, hits.toString());
    return hits.get(0);
  }

  @Nonnull
  private static StringArray names(@Nonnull String... fields) {
    return new StringArray(List.of(fields));
  }

  @Nonnull
  private static List<String> matchedFieldNames(@Nonnull SearchEntity hit) {
    return hit.getMatchedFields().stream().map(MatchedField::getName).collect(Collectors.toList());
  }

  @Nonnull
  private static String matchedFieldValue(@Nonnull SearchEntity hit, @Nonnull String field) {
    return hit.getMatchedFields().stream()
        .filter(matched -> field.equals(matched.getName()))
        .map(MatchedField::getValue)
        .findFirst()
        .orElseThrow(() -> new AssertionError(field + " not in " + hit.getMatchedFields()));
  }

  /**
   * Long queries over indices rich in similar words stay under OpenSearch's default limit of 1024
   * clauses: a query keeps the words whose clauses fit, and its fuzzy terms share what is left.
   */
  @Test
  public void testLongQueryStaysUnderClauseLimit() throws Exception {
    assertLongQueriesStayUnderClauseLimit(false);
  }

  @Test
  public void testLongScrollQueryStaysUnderClauseLimit() throws Exception {
    assertLongQueriesStayUnderClauseLimit(true);
  }

  private void assertLongQueriesStayUnderClauseLimit(boolean scroll) throws Exception {
    OperationContext fulltext =
        (scroll ? scrollOperation() : pagedSearch())
            .withSearchFlags(flags -> flags.setFulltext(true));
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexLongQueryVocabulary(indexer);
      // A failed shard only drops that index's results, so each scope checks its own entity
      for (Map.Entry<List<String>, Urn> scope :
          Map.of(
                  List.of(DATASET_ENTITY_NAME),
                  LONG_QUERY_DATASET,
                  List.of(DASHBOARD_ENTITY_NAME),
                  LONG_QUERY_DASHBOARD,
                  ENTITY_TYPES,
                  LONG_QUERY_DATASET)
              .entrySet()) {
        List<String> entityTypes = scope.getKey();
        for (String query : longQueries()) {
          // A clause overflow fails the search. Recall and precision for representative shapes
          // are asserted separately.
          try {
            SearchEntityArray entities;
            if (scroll) {
              entities =
                  searchService
                      .fullTextScroll(
                          fulltext, entityTypes, query, null, null, null, null, 10, List.of())
                      .getEntities();
            } else {
              entities =
                  searchService
                      .search(fulltext, entityTypes, query, null, null, 0, 10)
                      .getEntities();
            }
            assertNotNull(entities, (scroll ? "scroll " : "") + entityTypes + ": " + query);
          } catch (RuntimeException e) {
            throw new AssertionError(
                (scroll ? "scroll " : "") + entityTypes + " query=[" + query + "]", e);
          }
        }
      }
    } finally {
      deleteLongQueryVocabulary(indexer);
    }
  }

  /**
   * Representative shapes must find the vocabulary entity and nothing else. The clause-limit tests
   * only check that the wider matrix does not overflow.
   */
  @Test
  public void testRepresentativeLongQueryRecall() throws Exception {
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexLongQueryVocabulary(indexer);
      for (boolean scroll : List.of(false, true)) {
        OperationContext fulltext =
            (scroll ? scrollOperation() : pagedSearch())
                .withSearchFlags(flags -> flags.setFulltext(true));
        for (Map.Entry<String, String> query : representativeLongQueries().entrySet()) {
          assertLongQueryRecall(
              fulltext,
              List.of(DATASET_ENTITY_NAME),
              query.getValue(),
              LONG_QUERY_DATASET,
              scroll,
              query.getKey());
          assertLongQueryRecall(
              fulltext,
              List.of(DASHBOARD_ENTITY_NAME),
              query.getValue(),
              LONG_QUERY_DASHBOARD,
              scroll,
              query.getKey());
        }
      }
    } finally {
      deleteLongQueryVocabulary(indexer);
    }
  }

  private UpdateIndicesV3Strategy longQueryIndexer() {
    return UpdateIndicesV3Strategy.builder()
        .v3Config(config.getEntityIndex().getV3())
        .elasticSearchService(searchService)
        .searchDocumentTransformer(
            new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH))
        .timeseriesAspectService(mock(TimeseriesAspectService.class))
        .build();
  }

  private void indexLongQueryVocabulary(UpdateIndicesV3Strategy indexer)
      throws InterruptedException, IOException {
    String text = longQueryVocabulary();
    indexer.processBatch(
        opContext,
        Map.of(
            LONG_QUERY_DATASET,
            events(
                LONG_QUERY_DATASET,
                new DatasetProperties().setName(text).setDescription(text).setQualifiedName(text)),
            LONG_QUERY_DASHBOARD,
            events(
                LONG_QUERY_DASHBOARD,
                new DashboardInfo()
                    .setTitle(text)
                    .setDescription(text)
                    .setLastModified(new ChangeAuditStamps()))),
        false);
    syncAfterWrite(getBulkProcessor());
  }

  private void deleteLongQueryVocabulary(UpdateIndicesV3Strategy indexer)
      throws InterruptedException, IOException {
    // Other tests count the datasets and dashboards.
    indexer.processBatch(
        opContext,
        Map.of(
            LONG_QUERY_DATASET,
            keyDeletion(LONG_QUERY_DATASET),
            LONG_QUERY_DASHBOARD,
            keyDeletion(LONG_QUERY_DASHBOARD)),
        false);
    syncAfterWrite(getBulkProcessor());
  }

  private static String longQueryVocabulary() {
    // Close neighbours of every word give each fuzzy term its full expansions.
    StringBuilder vocabulary = new StringBuilder();
    for (String word : LONG_QUERY_WORDS) {
      vocabulary.append(word).append(' ');
      for (char last : "bcdfghjkmnp".toCharArray()) {
        vocabulary.append(word, 0, word.length() - 1).append(last).append(' ');
      }
    }
    return vocabulary.toString().trim();
  }

  private static List<String> longQueries() {
    String[] words = LONG_QUERY_WORDS.toArray(String[]::new);
    return List.of(
        String.join(" ", Arrays.copyOf(words, 3)),
        String.join(" ", Arrays.copyOf(words, 20)),
        Arrays.stream(words).limit(12).map(word -> word + "2017").collect(Collectors.joining(" ")),
        Arrays.stream(words)
            .limit(8)
            .map(word -> word + "-" + word + "-v2")
            .collect(Collectors.joining(" ")),
        words[0] + "'s " + String.join(" ", Arrays.copyOfRange(words, 1, words.length)),
        words[0] + "2017 " + String.join(" ", Arrays.copyOfRange(words, 1, 20)),
        Arrays.stream(words).limit(12).map(word -> "db." + word).collect(Collectors.joining(" ")),
        Arrays.stream(words)
            .limit(8)
            .map(word -> "prod." + word + "." + word)
            .collect(Collectors.joining(" ")),
        String.join(".", words),
        Arrays.stream(words).limit(15).map(word -> word + "2017").collect(Collectors.joining()));
  }

  private static Map<String, String> representativeLongQueries() {
    List<String> queries = longQueries();
    return Map.of(
        "short", queries.get(0),
        "long", queries.get(1),
        "alphanumeric", queries.get(2),
        "dotted", queries.get(6),
        "joined identifier", queries.get(8));
  }

  private void assertLongQueryRecall(
      OperationContext fulltext,
      List<String> entityTypes,
      String query,
      Urn expected,
      boolean scroll,
      String shape) {
    SearchEntityArray entities =
        scroll
            ? searchService
                .fullTextScroll(fulltext, entityTypes, query, null, null, null, null, 10, List.of())
                .getEntities()
            : searchService.search(fulltext, entityTypes, query, null, null, 0, 10).getEntities();
    // The vocabulary words occur on one entity. It must be the only hit, and the first hit.
    assertEquals(
        entities.stream().map(SearchEntity::getEntity).collect(Collectors.toList()),
        List.of(expected),
        (scroll ? "scroll " : "search ") + shape + " " + entityTypes + ": " + query);
  }

  /** Every field queried by default is searched. */
  @Test
  public void testEveryDefaultQueryFieldIsSearched() {
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DATASET_ENTITY_NAME),
                "ledger",
                null,
                null,
                0,
                10)
            .getEntities(),
        CUSTOMERS);
  }

  /**
   * A tag URN contributes its id to full text and stays filterable by the complete URN. URN
   * structure does not match.
   */
  @Test
  public void testExactUrnLabelDoesNotMatchComponent() {
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(CHART_ENTITY_NAME),
                "confidential",
                null,
                null,
                0,
                10)
            .getEntities(),
        ORDERS_CHART);
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(CHART_ENTITY_NAME),
                "dataPlatform",
                null,
                null,
                0,
                10)
            .getEntities());
    assertUrns(
        searchService
            .filter(
                opContext,
                CHART_ENTITY_NAME,
                QueryUtils.newFilter("tags", "urn:li:tag:Confidential"),
                null,
                0,
                10)
            .getEntities(),
        ORDERS_CHART);
  }

  /**
   * The ingest poll is a star query plus one equality on {@code urn}. Both a dataset URN, with
   * commas and parentheses, and a chart URN are returned, and each stored document has that same
   * urn.
   */
  @Test
  public void testStarQueryUrnEqualMatchesIndexedDocument() throws IOException {
    Filter filter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    CriterionUtils.buildConjunctiveCriterion(
                        CriterionUtils.buildCriterion(
                            "urn", Condition.EQUAL, ORDERS.toString(), ORDERS_CHART.toString()))));
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true).setSkipCache(true)),
                ENTITY_TYPES,
                "*",
                filter,
                null,
                0,
                10)
            .getEntities(),
        ORDERS,
        ORDERS_CHART);

    Sha256UrnEntityDocumentIdHasher hasher = new Sha256UrnEntityDocumentIdHasher();
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    for (Urn urn : List.of(ORDERS, ORDERS_CHART)) {
      String index =
          indexConvention.getEntityIndexNameV3(
              opContext,
              V3IndexKeys.resolve(
                  opContext.getEntityRegistry().getEntitySpec(urn.getEntityType())));
      GetResponse stored =
          getSearchClient()
              .getDocument(
                  opContext,
                  new GetRequest(index, hasher.documentId(opContext, urn)),
                  RequestOptions.DEFAULT);
      assertTrue(stored.isExists(), urn.toString());
      assertEquals(stored.getSourceAsMap().get("urn"), urn.toString());
      assertFalse(Boolean.TRUE.equals(stored.getSourceAsMap().get("removed")), urn.toString());
    }
  }

  /**
   * Dataset full text uses the dataset name, including the key name. {@code sales.orders} therefore
   * also matches {@code sales.customers} on the shared token. The platform name is copied into
   * {@code other}. The fabric token does not match. {@code dataPlatform} expands to the synonym
   * {@code data platform}, and every word is required, so {@code data} in the customers description
   * does not match.
   */
  @Test
  public void testDatasetNameMatchesWithoutPlatformOrFabric() {
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DATASET_ENTITY_NAME),
                "sales.orders",
                null,
                null,
                0,
                10)
            .getEntities(),
        ORDERS,
        CUSTOMERS);
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DATASET_ENTITY_NAME),
                "hive",
                null,
                null,
                0,
                10)
            .getEntities(),
        ORDERS);
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DATASET_ENTITY_NAME),
                "PROD",
                null,
                null,
                0,
                10)
            .getEntities());
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DATASET_ENTITY_NAME),
                "dataPlatform",
                null,
                null,
                0,
                10)
            .getEntities());
  }

  /**
   * The path of a dataset is its ID and not one of its names. Typing the path or the start of it
   * finds the dataset on every surface, below a dataset that has the typed text as its name.
   */
  @Test
  public void testDatasetPathIsAnIdNotAName() throws Exception {
    Urn renamed = hiveTable("otter_db.reef_area.ledger");
    Urn unnamed = hiveTable("otter_db.reef_area.stock");
    Urn namesake = hiveTable("misc_db.public.t1");
    Map<Urn, List<MCLItem>> datasets = new LinkedHashMap<>();
    datasets.put(renamed, events(renamed, new DatasetProperties().setName("Quarter Close")));
    datasets.put(unnamed, events(unnamed));
    datasets.put(namesake, events(namesake, new DatasetProperties().setName("otter_db")));
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());

      for (boolean scroll : List.of(false, true)) {
        for (String path : List.of("otter_db.reef_area.ledger", "OTTER_DB.reef_area.ledger")) {
          assertEquals(datasetsFor(path, scroll).get(0), renamed, path);
          assertEquals(datasetsFor("\"" + path + "\"", scroll), List.of(renamed), path);
        }
        assertTrue(
            datasetsFor("otter_db.reef_area", scroll).containsAll(List.of(renamed, unnamed)));
        for (String start :
            List.of(
                "\"otter_db.reef_area\"",
                STRUCTURED_QUERY_PREFIX + "\"otter_db.reef_area\"",
                STRUCTURED_QUERY_PREFIX + "otter_db.reef_ar")) {
          assertEquals(Set.copyOf(datasetsFor(start, scroll)), Set.of(renamed, unnamed), start);
        }
        assertEquals(datasetsFor("otter_db", scroll).get(0), namesake);
        // The start of one word of a path is enough, as in the filter box of the lineage graph
        assertTrue(datasetsFor("led", scroll).contains(renamed));
        assertTrue(datasetsFor("sto", scroll).contains(unnamed));
        assertEquals(
            datasetsFor(STRUCTURED_QUERY_PREFIX + "id:\"otter_db.reef_area.ledger\"", scroll),
            List.of(renamed));
        assertEquals(
            datasetsFor(STRUCTURED_QUERY_PREFIX + "name:\"otter_db.reef_area.ledger\"", scroll),
            List.of());
      }

      List<Urn> typed = suggestedDatasets("otter_");
      assertEquals(typed.get(0), namesake);
      assertEquals(Set.copyOf(typed), datasets.keySet());
      assertEquals(suggestedDatasets("otter_db.reef_area.le"), List.of(renamed));
      assertEquals(Set.copyOf(suggestedDatasets("otter_db reef_area")), Set.of(renamed, unnamed));
      // A plain word is not the start of an ID to most people, so it suggests by name when it can
      assertEquals(suggestedDatasets("otter"), List.of(namesake, unnamed));
    } finally {
      datasets.replaceAll((urn, events) -> keyDeletion(urn));
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /**
   * A typed path, or a part of one, finds its dataset ahead of names that have only some of its
   * words, though a match on a name weighs more than one on a path. So a name with all the words
   * comes before paths that have them in order.
   */
  @Test
  public void testTypedPathRanksAboveNamesWithSomeOfItsWords() throws Exception {
    Urn table = hiveTable("hr_core2.staffing.wages");
    Urn file = hiveTable("lake/landing/events/chunkah");
    Urn upperCase = hiveTable("LAKE/Raw/Gannet.parquet");
    Urn wordsInPath = hiveTable("otter_db.reef_area.stock");
    Urn wordsInName = hiveTable("misc.named");
    Map<Urn, List<MCLItem>> datasets = new LinkedHashMap<>();
    datasets.put(table, events(table));
    datasets.put(file, events(file));
    datasets.put(upperCase, events(upperCase));
    datasets.put(wordsInPath, events(wordsInPath));
    datasets.put(wordsInName, events(wordsInName, new DatasetProperties().setName("otter_reef")));
    // A phrase prefix scores higher the more words there are that start with its last one
    for (int i = 0; i < 20; i++) {
      Urn urn = hiveTable("misc.reef_" + i);
      datasets.put(urn, events(urn, new DatasetProperties().setName("coral")));
    }
    for (String name :
        List.of(
            "core2", "staffing", "wages", "staffing_wages", "lake", "events_chunkah", "parquet")) {
      Urn urn = hiveTable("misc." + datasets.size());
      datasets.put(urn, events(urn, new DatasetProperties().setName(name)));
    }
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());

      for (boolean scroll : List.of(false, true)) {
        for (String query :
            List.of(
                "hr_core2.staffing",
                "hr_core2.staff",
                "staffing.wages",
                "staffing.wag",
                "hr_core2.staffing.wages")) {
          assertEquals(datasetsFor(query, scroll).get(0), table, query);
        }
        for (String query :
            List.of("lake/landing", "landing/events/chunkah", "lake/landing/events/chunkah")) {
          assertEquals(datasetsFor(query, scroll).get(0), file, query);
        }
        for (String query : List.of("raw/gannet.parquet", "raw/gannet.parq")) {
          assertEquals(datasetsFor(query, scroll).get(0), upperCase, query);
        }
      }
      assertEquals(datasetsFor("otter.reef", false).get(0), wordsInName);
    } finally {
      datasets.replaceAll((urn, events) -> keyDeletion(urn));
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /**
   * A typed path that is the whole name of a dataset, or whole parts of its ID, ranks above longer
   * paths with the same words, though those match on a qualified name as well. A whole name comes
   * before a whole ID.
   */
  @Test
  public void testWholePathRanksAboveLongerOnes() throws Exception {
    Urn table = hiveTable("crab_db.tide_info.tables");
    Urn named = hiveTable("misc.upload");
    Urn inFolder = hiveTable("lake.gull.csv");
    Urn namedInWords = hiveTable("misc.notes");
    Urn twoPartPath = hiveTable("heron.count");
    Urn upperCase = hiveTable("SQUID.INK_LOG.T1");
    Urn longerPath = hiveTable("giant_squid.ink_log.t2");
    Map<Urn, List<MCLItem>> datasets = new LinkedHashMap<>();
    for (int i = 0; i < 12; i++) {
      String path = "king_crab_db.tide_info.tables_" + i;
      Urn urn = hiveTable(path);
      datasets.put(
          urn, events(urn, new DatasetProperties().setName("tables_" + i).setQualifiedName(path)));
    }
    datasets.put(
        longerPath,
        events(
            longerPath,
            new DatasetProperties().setName("ink").setQualifiedName("giant_squid.ink_log.t2")));
    datasets.put(upperCase, events(upperCase, new DatasetProperties().setName("import")));
    datasets.put(table, events(table, new DatasetProperties().setName("TABLES")));
    datasets.put(inFolder, events(inFolder, new DatasetProperties().setName("import")));
    datasets.put(named, events(named, new DatasetProperties().setName("gull.csv")));
    datasets.put(twoPartPath, events(twoPartPath, new DatasetProperties().setName("import")));
    datasets.put(
        namedInWords, events(namedInWords, new DatasetProperties().setName("Heron Count")));
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());

      for (boolean scroll : List.of(false, true)) {
        for (String path :
            List.of(
                "crab_db.tide_info.tables",
                "tide_info.tables",
                "crab_db tide_info tables",
                "crab_db-tide_info-tables")) {
          assertEquals(datasetsFor(path, scroll).get(0), table, path);
        }
        assertEquals(datasetsFor("squid.ink_log", scroll).get(0), upperCase);
        assertEquals(datasetsFor("gull.csv", scroll).subList(0, 2), List.of(named, inFolder));
        assertEquals(
            datasetsFor("heron count", scroll).subList(0, 2), List.of(namedInWords, twoPartPath));
      }
    } finally {
      datasets.replaceAll((urn, events) -> keyDeletion(urn));
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /** The asset whose whole name or ID is the typed text comes before those that start with it. */
  @Test
  public void testAutocompleteSuggestsAnExactNameOrIdFirst() throws Exception {
    Urn exactName = hiveTable("misc.t_9");
    // The typed text is compared without accents
    Urn exactId = hiveTable("squíd.96");
    Map<Urn, List<MCLItem>> datasets = new LinkedHashMap<>();
    for (String name : List.of("kelp_market", "kelp_forest", "kelp_price")) {
      Urn urn = hiveTable("misc." + name);
      datasets.put(urn, events(urn, new DatasetProperties().setName(name)));
    }
    datasets.put(exactName, events(exactName, new DatasetProperties().setName("KELP")));
    for (Urn urn : List.of(hiveTable("squid.961"), hiveTable("squid.962"), exactId)) {
      datasets.put(urn, events(urn, new DatasetProperties().setName("Ink")));
    }
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());

      assertEquals(suggestedDatasets("kelp").get(0), exactName);
      assertEquals(suggestedDatasets("squíd.96").get(0), exactId);
    } finally {
      datasets.replaceAll((urn, events) -> keyDeletion(urn));
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /**
   * A query can join a word of a dataset's path, such as its schema, with a word of its name. The
   * dataset ranks below a name that holds both words and above a name that is one of them.
   */
  @Test
  public void testWordsOfAPathAndANameCountTogether() throws Exception {
    Urn bothInName = hiveTable("misc.whole");
    Urn pathAndName = hiveTable("finmart.billing.t_081");
    Map<Urn, List<MCLItem>> datasets = new LinkedHashMap<>();
    datasets.put(bothInName, events(bothInName, new DatasetProperties().setName("billing_total")));
    datasets.put(pathAndName, events(pathAndName, new DatasetProperties().setName("daily_total")));
    // One part of kelp_market is enough for a match, but every part has to count
    Urn wholeWord = hiveTable("kelp_market.core.t_1");
    Urn partOfWord = hiveTable("market.t_2");
    for (Urn urn : List.of(wholeWord, partOfWord)) {
      datasets.put(urn, events(urn, new DatasetProperties().setName("stock")));
    }
    Urn letterAndDigit = hiveTable("otter_db.reef_area.t7");
    for (String name : List.of("reef_log", "reef_stock", "t7")) {
      Urn urn = hiveTable("otter_db.reef_area." + name);
      datasets.put(urn, events(urn, new DatasetProperties().setName(name)));
    }
    for (String name : List.of("billing", "total", "otter_ledger")) {
      Urn urn = hiveTable("misc." + name);
      datasets.put(urn, events(urn, new DatasetProperties().setName(name)));
    }
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());

      for (boolean scroll : List.of(false, true)) {
        for (String query : List.of("billing total", "total billing")) {
          assertEquals(
              datasetsFor(query, scroll).subList(0, 2), List.of(bothInName, pathAndName), query);
        }
        assertEquals(
            datasetsFor("kelp_market stock", scroll).subList(0, 2), List.of(wholeWord, partOfWord));
        // The query text is split between the letter and the digit, and the index drops both
        assertEquals(datasetsFor("reef_area t7", scroll).get(0), letterAndDigit);
      }
    } finally {
      datasets.replaceAll((urn, events) -> keyDeletion(urn));
      indexer.processBatch(opContext, datasets, false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  private List<Urn> suggestedDatasets(String typed) {
    return urns(searchService.autoComplete(opContext, DATASET_ENTITY_NAME, typed, null, null, 10));
  }

  private List<Urn> datasetsFor(String query, boolean scroll) {
    OperationContext context =
        (scroll ? scrollOperation() : pagedSearch())
            .withSearchFlags(flags -> flags.setFulltext(true));
    List<String> datasets = List.of(DATASET_ENTITY_NAME);
    SearchEntityArray found =
        scroll
            ? searchService
                .fullTextScroll(context, datasets, query, null, null, null, null, 10, List.of())
                .getEntities()
            : searchService.search(context, datasets, query, null, null, 0, 10).getEntities();
    return found.stream().map(SearchEntity::getEntity).toList();
  }

  private static Urn hiveTable(String path) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + path + ",PROD)");
  }

  /** A queryByDefault: false field is filterable but a plain full-text query skips it. */
  @Test
  public void testSearchSkipsFieldsNotQueriedByDefault() {
    assertEquals(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DATASET_ENTITY_NAME),
                CUSTOMERS_OWNER.getId(),
                null,
                null,
                0,
                10)
            .getNumEntities()
            .intValue(),
        0);
    assertUrns(
        searchService
            .filter(
                opContext,
                DATASET_ENTITY_NAME,
                QueryUtils.newFilter("owners", CUSTOMERS_OWNER.toString()),
                null,
                0,
                10)
            .getEntities(),
        CUSTOMERS);
  }

  @Test
  public void testSearchDropsStopWords() {
    // The title reads "Orders by region": English stop words are dropped at index and query time
    assertUrns(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(CHART_ENTITY_NAME),
                "orders of region",
                null,
                null,
                0,
                10)
            .getEntities(),
        ORDERS_CHART);
  }

  /** A structured query on a keyword root matches ignoring case. */
  @Test
  public void testStructuredQueryIgnoresCase() {
    OperationContext fulltext = opContext.withSearchFlags(flags -> flags.setFulltext(true));
    assertShippedClasspathTemplate(
        fulltext,
        STRUCTURED_QUERY_PREFIX + "name:ORDERS",
        "urn:li:searchTemplate:searchLight",
        "urn:li:searchTemplate:structured");
    assertUrns(
        searchService
            .search(
                fulltext,
                List.of(DATASET_ENTITY_NAME),
                STRUCTURED_QUERY_PREFIX + "name:ORDERS",
                null,
                null,
                0,
                10)
            .getEntities(),
        ORDERS);
  }

  /**
   * A quoted query uses the exact template, which matches a description holding the phrase. Quoting
   * this whole description matches the customers dataset.
   */
  @Test
  public void testQuotedDescriptionPhrase() {
    assertQuotedMatch(CUSTOMERS_DESCRIPTION, CUSTOMERS, DATASET_ENTITY_NAME, true);
  }

  /**
   * A letter and digit word in a quoted query matches a description as the index holds it, whole,
   * not split into its letters and digits.
   */
  @Test
  public void testQuotedLetterDigitWordMatchesDescription() {
    assertQuotedMatch(
        "Berth plan for cargo2018 vessels", FREIGHT_BOARD, DASHBOARD_ENTITY_NAME, true);
    assertQuotedMatch("cargo2018 vessels", FREIGHT_BOARD, DASHBOARD_ENTITY_NAME, true);
  }

  /** A quoted query of any length finds a description holding its words in order and adjacent. */
  @Test
  public void testQuotedShortPhraseMatchesDescription() {
    assertQuotedMatch("revenue archive", DESCRIPTION_MATCH, DASHBOARD_ENTITY_NAME, true);
    assertQuotedMatch("quarterly revenue archive", DESCRIPTION_MATCH, DASHBOARD_ENTITY_NAME, true);
    // A camelCase word inside the phrase, as written in the description. The index puts its parts
    // after it, so the phrase is analyzed as the index analyzes it.
    assertQuotedMatch(
        "tideMarker snapshots weekly", CAMEL_DESCRIPTION, DASHBOARD_ENTITY_NAME, true);
    assertQuotedMatch("the tideMarker snapshots", CAMEL_DESCRIPTION, DASHBOARD_ENTITY_NAME, true);
  }

  /** A quoted query whose words a description holds, but not in that order, does not match it. */
  @Test
  public void testQuotedPhraseRequiresWordOrder() {
    assertQuotedMatch("archive revenue", DESCRIPTION_MATCH, DASHBOARD_ENTITY_NAME, false);
    assertQuotedMatch("vessels cargo2018", FREIGHT_BOARD, DASHBOARD_ENTITY_NAME, false);
    // Four words, which used to match a description holding every word in any order
    assertQuotedMatch("nightly refreshed and kept", CUSTOMERS, DATASET_ENTITY_NAME, false);
    // The words are all there, but not adjacent
    assertQuotedMatch("revenue quarterly", DESCRIPTION_MATCH, DASHBOARD_ENTITY_NAME, false);
  }

  /** A short quoted phrase in a title ranks above the same phrase in a description. */
  @Test
  public void testQuotedPhraseInTitleOutranksDescription() {
    SearchEntityArray hits =
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DASHBOARD_ENTITY_NAME),
                "\"revenue archive\"",
                null,
                null,
                0,
                10)
            .getEntities();
    assertEquals(
        hits.stream().map(SearchEntity::getEntity).collect(Collectors.toList()),
        List.of(TITLE_MATCH, DESCRIPTION_MATCH),
        hits.toString());
  }

  private void assertQuotedMatch(String phrase, Urn urn, String entityType, boolean matches) {
    ExplainResponse explain =
        searchService.explain(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            "\"" + phrase + "\"",
            urn.toString(),
            entityType,
            null,
            null,
            null,
            null,
            10,
            List.of());
    assertEquals(explain.isMatch(), matches, phrase + " on " + urn);
  }

  /**
   * A match in the entity name ranks above the same words in the description. V3 does not apply
   * the @Searchable boostScore; the shared fields' weights rank the match instead.
   */
  @Test
  public void testSearchableBoostsRankResults() {
    // Multi-word, so the light query searches every field, not only the names
    assertEquals(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DASHBOARD_ENTITY_NAME),
                "quarterly archive",
                null,
                null,
                0,
                10)
            .getEntities()
            .stream()
            .map(SearchEntity::getEntity)
            .collect(Collectors.toList()),
        List.of(TITLE_MATCH, DESCRIPTION_MATCH));
  }

  /**
   * The Stage 1 query puts the intended entity first for each kind of query it adds recall or
   * ranking for. V2's all-terms query finds none of the typo, synonym or substring entities.
   */
  @Test
  public void testStage1TopHits() {
    // Exact name: the dataset named "orders" outranks the chart whose title starts with it
    assertTopHit(ENTITY_TYPES, "orders", ORDERS);
    // Fully qualified name, here the dataset key id
    assertTopHit(ENTITY_TYPES, "sales.orders", ORDERS);
    assertTopHit(ENTITY_TYPES, "SALES.ORDERS", ORDERS);
    assertTopHit(ENTITY_TYPES, ORDERS.toString(), ORDERS);
    // The identity template folds the URN, so a differently cased URN still finds the dataset.
    // A truncated URN does not.
    assertTopHit(ENTITY_TYPES, ORDERS.toString().replace("sales.orders", "SALES.ORDERS"), ORDERS);
    assertTrue(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                ENTITY_TYPES,
                "urn:li:dataset:(urn:li:dataPlatform:hive,sales",
                null,
                null,
                0,
                10)
            .getEntities()
            .isEmpty());
    // Search operators are plain text: "-archive" does not exclude the title holding it
    assertTrue(
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                List.of(DASHBOARD_ENTITY_NAME),
                "revenue -archive",
                null,
                null,
                0,
                10)
            .getEntities()
            .stream()
            .anyMatch(entity -> entity.getEntity().equals(TITLE_MATCH)));
    // A letter and digit run held only in a description, indexed as one token
    assertTopHit(List.of(DASHBOARD_ENTITY_NAME), "batch2017", STG_DASHBOARD);
    // A long description pasted as the query
    assertTopHit(List.of(DATASET_ENTITY_NAME), CUSTOMERS_DESCRIPTION, CUSTOMERS);
    // One edit away from "customers"
    assertTopHit(List.of(DATASET_ENTITY_NAME), "custmers", CUSTOMERS);
    // "staging" expands to its synonym "stg", an exact title, ahead of the title holding "staging"
    assertTopHit(List.of(DASHBOARD_ENTITY_NAME), "staging", STG_DASHBOARD);
    assertTopHit(List.of(DASHBOARD_ENTITY_NAME), "lifetime", LIFETIME_DASHBOARD);
  }

  private void assertTopHit(List<String> entityTypes, String query, Urn expected) {
    SearchEntityArray hits =
        searchService
            .search(
                opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                entityTypes,
                query,
                null,
                null,
                0,
                10)
            .getEntities();
    assertFalse(hits.isEmpty(), query);
    assertEquals(hits.get(0).getEntity(), expected, query + ": " + hits);
  }

  /**
   * The light query runs first and the full query only when it matches nothing. A single word
   * searches the names first, so a word that a dashboard title holds hides the dashboard holding it
   * only in its description, in the hits, the total and explain alike.
   */
  @Test
  public void testLightFirstRelaxation() {
    OperationContext fulltext = opContext.withSearchFlags(flags -> flags.setFulltext(true));
    BiFunction<String, String, SearchResult> search =
        (entityType, query) ->
            searchService.search(fulltext, List.of(entityType), query, null, null, 0, 10);

    SearchResult nameMatch = search.apply(DASHBOARD_ENTITY_NAME, "archive");
    assertUrns(nameMatch.getEntities(), TITLE_MATCH);
    assertEquals(nameMatch.getNumEntities().intValue(), 1);
    assertTrue(explain("archive", TITLE_MATCH).isMatch());
    assertFalse(explain("archive", DESCRIPTION_MATCH).isMatch());
    // The explain API's default sort by score is relevance too
    assertFalse(
        searchService
            .explain(
                fulltext,
                "archive",
                DESCRIPTION_MATCH.toString(),
                DASHBOARD_ENTITY_NAME,
                null,
                List.of(new SortCriterion().setField("_score").setOrder(SortOrder.DESCENDING)),
                null,
                null,
                10,
                List.of())
            .isMatch());
    // A search that reaches the DAO without hits runs the full query, as in DataHub Cloud, and so
    // does its explain
    assertTrue(
        searchService
            .explain(
                fulltext,
                "archive",
                DESCRIPTION_MATCH.toString(),
                DASHBOARD_ENTITY_NAME,
                null,
                null,
                null,
                null,
                0,
                List.of())
            .isMatch());
    assertEquals(
        searchService
            .search(fulltext, List.of(DASHBOARD_ENTITY_NAME), "archive", null, null, 0, 0)
            .getNumEntities()
            .intValue(),
        2);
    // A filter that leaves the light query nothing falls through to the full query
    assertUrns(
        searchService
            .search(
                fulltext,
                List.of(DASHBOARD_ENTITY_NAME),
                "archive",
                QueryUtils.newFilter("urn", DESCRIPTION_MATCH.toString()),
                null,
                0,
                10)
            .getEntities(),
        DESCRIPTION_MATCH);
    // The total decides, so a later page of a light result stays on the light query
    SearchResult secondPage =
        searchService.search(
            fulltext, List.of(DASHBOARD_ENTITY_NAME), "archive", null, null, 1, 10);
    assertEquals(secondPage.getNumEntities().intValue(), 1);
    assertTrue(secondPage.getEntities().isEmpty());
    // A non-relevance sort skips light and runs fulltext.
    assertUrns(
        searchService
            .search(
                fulltext,
                List.of(DASHBOARD_ENTITY_NAME),
                "archive",
                null,
                List.of(new SortCriterion().setField("_score").setOrder(SortOrder.ASCENDING)),
                0,
                10)
            .getEntities(),
        TITLE_MATCH,
        DESCRIPTION_MATCH);
    assertUrns(
        searchService
            .search(
                fulltext,
                List.of(DASHBOARD_ENTITY_NAME),
                "archive",
                null,
                List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
                0,
                10)
            .getEntities(),
        TITLE_MATCH,
        DESCRIPTION_MATCH);

    // A typo matches nothing on the light query, so the full fuzzy query runs. Fuzzy matching
    // reaches the stemmed token ("archiv"); 7 characters allow two edits
    assertUrns(
        search.apply(DASHBOARD_ENTITY_NAME, "archiev").getEntities(),
        TITLE_MATCH,
        DESCRIPTION_MATCH);
    assertTrue(explain("archiev", DESCRIPTION_MATCH).isMatch());

    // A typo joined to a short suffix uses the shared Java/template fuzzy derivation, which splits
    // identifiers before applying edit distance. A long digit run still does not match.
    assertEquals(
        search.apply(DATASET_ENTITY_NAME, "orderz_20240101").getNumEntities().intValue(), 0);
    assertEquals(
        search.apply(DATASET_ENTITY_NAME, "orderz_aa_bb_cc").getNumEntities().intValue(), 0);
    assertFalse(explain("orderz_20240101", ORDERS).isMatch());
    assertUrns(search.apply(DATASET_ENTITY_NAME, "orderz_aa").getEntities(), ORDERS);
    assertTrue(explain("orderz_aa", ORDERS).isMatch());

    // A letter and digit run matches whole or by all its parts on the light query. "Cargo
    // Overview" holds only "cargo", so it neither hides "Cargo2017 Report" nor keeps the full query
    // from finding "cargo2018" in a description. A 6-digit run held in a title is found, not
    // stopped
    assertUrns(search.apply(DASHBOARD_ENTITY_NAME, "cargo2017").getEntities(), CARGO_REPORT);
    SearchEntityArray splitRun = search.apply(DASHBOARD_ENTITY_NAME, "cargo2018").getEntities();
    assertTrue(
        splitRun.stream().anyMatch(entity -> entity.getEntity().equals(FREIGHT_BOARD)),
        splitRun.toString());
    assertUrns(search.apply(DASHBOARD_ENTITY_NAME, "manifest20240101").getEntities(), MANIFEST);
    // A word that also holds "_" matches a name holding one of its parts, as in DataHub Cloud: the
    // analyzers emit those parts at one position, so "Fleet Overview" hides the description holder
    assertUrns(search.apply(DASHBOARD_ENTITY_NAME, "fleet_v2").getEntities(), FLEET_OVERVIEW);
    // A search with includeExplain explains the light query that served it
    SearchEntityArray explained =
        searchService
            .search(
                fulltext.withSearchFlags(flags -> flags.setIncludeExplain(true)),
                List.of(DASHBOARD_ENTITY_NAME),
                "archive",
                null,
                null,
                0,
                10)
            .getEntities();
    assertUrns(explained, TITLE_MATCH);
    assertTrue(explained.get(0).getExtraFields().containsKey("_explain"));
  }

  /**
   * Scroll starts on the complete search router. An ordinary word uses fulltext, so a description
   * match is returned and keepAlive explain describes that query.
   */
  @Test
  public void testScrollUsesCompleteFulltext() {
    OperationContext fulltext = scrollOperation().withSearchFlags(flags -> flags.setFulltext(true));
    assertShippedClasspathTemplate(fulltext, "archive", true, SEARCH_TEMPLATE, FULLTEXT_TEMPLATE);
    assertUrns(
        searchService
            .fullTextScroll(
                fulltext,
                List.of(DASHBOARD_ENTITY_NAME),
                "archive",
                null,
                null,
                null,
                null,
                10,
                List.of())
            .getEntities(),
        TITLE_MATCH,
        DESCRIPTION_MATCH);
    assertTrue(
        searchService
            .explain(
                fulltext,
                "archive",
                DESCRIPTION_MATCH.toString(),
                DASHBOARD_ENTITY_NAME,
                null,
                null,
                null,
                "5m",
                10,
                List.of())
            .isMatch());
  }

  private ExplainResponse explain(String query, Urn urn) {
    return searchService.explain(
        opContext.withSearchFlags(flags -> flags.setFulltext(true)),
        query,
        urn.toString(),
        urn.getEntityType(),
        null,
        null,
        null,
        null,
        10,
        List.of());
  }

  /** One word of an Indic or Thai name or description finds it: combining marks stay in words. */
  @Test
  public void testWordsWithCombiningMarksAreSearchable() {
    for (String query : List.of("तालिका", "ग्राहक", "ลูกค้า")) {
      assertEquals(
          searchService
              .search(
                  opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                  List.of(DASHBOARD_ENTITY_NAME),
                  query,
                  null,
                  null,
                  0,
                  10)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .collect(Collectors.toList()),
          List.of(NON_LATIN),
          query);
    }
  }

  /**
   * A snake_case identifier is indexed whole as well as by its parts. The light query misses a word
   * held only in a description and continues to fulltext. The shared fuzzy derivation splits the
   * identifier, so a description holding one sufficiently long part can also match.
   */
  @Test
  public void testSnakeCaseIdentifiersAreSearchableWhole() {
    assertEqualsNoOrder(
        searchDashboards("glue_id").toArray(), new Object[] {IDENTIFIERS, IDENTIFIER_PART});
    for (String query : List.of("db_id", "pk_fk", "dt_ts", "s3_id")) {
      assertEquals(searchDashboards(query), List.of(IDENTIFIERS), query);
    }
  }

  /** Another form of a word in an entity's name finds it, as V2's stemmed name subfield does. */
  @Test
  public void testEntityNamesAreStemmed() {
    assertEquals(searchDashboards("markets"), List.of(STEMMED_NAME));
  }

  /**
   * A SKILL.md body over the 32,766-byte keyword limit is indexed whole: words past the old cutoff
   * and the required tool ID both find the skill through the shared other field.
   */
  @Test
  public void testSkillBodyOverTheKeywordLimitIsSearchable() throws Exception {
    Urn skill = UrnUtils.getUrn("urn:li:agentSkill:oversized_body_skill");
    Urn tool = UrnUtils.getUrn("urn:li:api:lookuptool");
    // Two-byte characters put the body over the byte limit, so the last words sit past the cutoff.
    String body = "é".repeat(20_000) + " zzfarwordzz zzlastwordzz";
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(
          opContext,
          Map.of(
              skill,
              events(
                  skill,
                  new AgentSkillInfo()
                      .setName("oversized body skill")
                      .setInstructions(body)
                      .setRequiredTools(new UrnArray(List.of(tool))))),
          false);
      syncAfterWrite(getBulkProcessor());

      assertEquals(searchSkills("zzfarwordzz zzlastwordzz"), List.of(skill));
      assertEquals(searchSkills("lookuptool"), List.of(skill));
    } finally {
      indexer.processBatch(opContext, Map.of(skill, keyDeletion(skill)), false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /**
   * Text keeps two-character words, so {@code Q4} finds a document, and a phrase tells apart names
   * that differ only in a short part, a synonym or one side of an underscore. The curated text
   * shares the label. Stop words such as {@code IT} and single characters are dropped.
   */
  @Test
  public void testDocumentBodiesKeepShortWords() throws Exception {
    Urn sales = UrnUtils.getUrn("urn:li:document:short_words_sales");
    Urn otherPrefix = UrnUtils.getUrn("urn:li:document:short_words_prefix");
    Urn synonym = UrnUtils.getUrn("urn:li:document:short_words_synonym");
    Urn hourly = UrnUtils.getUrn("urn:li:document:short_words_hourly");
    Urn curated = UrnUtils.getUrn("urn:li:document:short_words_curated");
    Map<Urn, List<MCLItem>> documents =
        Map.of(
            sales,
            events(sales, body("plan", "The Q4 IT plan reads db.sales.orders_daily each night")),
            otherPrefix,
            events(
                otherPrefix, body("Z9", "Reads xx.sales.orders_daily and standalone q each night")),
            synonym,
            events(synonym, body("synonym", "Reads database.sales.orders_daily each night")),
            hourly,
            events(hourly, body("hourly", "Reads db.sales.orders_hourly and db.salesData.raw_x")),
            curated,
            events(
                curated, body("curated", "nothing here"), new SemanticText().setText("about K7")));
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(opContext, documents, false);
      syncAfterWrite(getBulkProcessor());

      assertEquals(searchDocuments("Q4"), List.of(sales));
      assertEquals(searchDocuments("IT"), List.of());
      assertEquals(searchDocuments("q"), List.of());
      assertEquals(searchDocuments("K7"), List.of(curated));

      assertEquals(
          searchDocuments(STRUCTURED_QUERY_PREFIX + "\"db.sales.orders_daily\""), List.of(sales));
      assertEquals(
          searchDocuments(STRUCTURED_QUERY_PREFIX + "plan \"db.sales.orders_daily\""),
          List.of(sales));
      assertEquals(
          searchDocuments(STRUCTURED_QUERY_PREFIX + "\"database.sales.orders_daily\""),
          List.of(synonym));
      assertEquals(
          searchDocuments(STRUCTURED_QUERY_PREFIX + "\"db.sales.orders_hourly\""), List.of(hourly));

      for (String field : List.of("text.text", "text.stemmed")) {
        assertEquals(phraseMatches(field, "db.sales.orders_daily"), Set.of(sales), field);
        assertEquals(phraseMatches(field, "xx.sales.orders_daily"), Set.of(otherPrefix), field);
        assertEquals(phraseMatches(field, "database.sales.orders_daily"), Set.of(synonym), field);
        assertEquals(phraseMatches(field, "db.sales.orders_hourly"), Set.of(hourly), field);
        assertEquals(phraseMatches(field, "db.salesData.raw_x"), Set.of(hourly), field);
      }
      assertEquals(phraseMatches("name.text", "Z9"), Set.of(otherPrefix));
    } finally {
      indexer.processBatch(
          opContext,
          documents.keySet().stream().collect(Collectors.toMap(urn -> urn, this::keyDeletion)),
          false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /**
   * Every field drops the same words, so a {@code /q} query that requires or excludes a short word
   * reads names and bodies alike, also when each word matches in a different field.
   */
  @Test
  public void testStructuredShortWordsMatchNamesAndExcludeBodies() throws Exception {
    Urn revenue = shortWordTable("zzrevenue_q4");
    Urn customer = shortWordTable("zzcustomer_id_map");
    Urn cost = shortWordTable("zzcost_of_zzincome");
    Urn split = shortWordTable("zzsplit_q4");
    Urn withShortWord = UrnUtils.getUrn("urn:li:document:short_words_excluded");
    Urn withoutShortWord = UrnUtils.getUrn("urn:li:document:short_words_kept");
    Map<Urn, List<MCLItem>> entities =
        Map.of(
            split,
            events(
                split,
                new DatasetProperties().setName("zzsplit_q4"),
                documentation("The zzmargin report")),
            revenue,
            events(revenue, new DatasetProperties().setName("zzrevenue_q4")),
            customer,
            events(customer, new DatasetProperties().setName("zzcustomer_id_map")),
            cost,
            events(cost, new DatasetProperties().setName("zzcost_of_zzincome")),
            withShortWord,
            events(withShortWord, body("first", "The zzforecast Q4 numbers")),
            withoutShortWord,
            events(withoutShortWord, body("second", "The zzforecast yearly numbers")));
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(opContext, entities, false);
      syncAfterWrite(getBulkProcessor());

      assertEquals(searchStructured("(zzsales OR zzrevenue)+q4"), Set.of(revenue));
      assertEquals(searchStructured("(zzsales OR zzrevenue)+q4 AND NOT zzdraft"), Set.of(revenue));
      assertEquals(searchStructured("(zzcustomer OR zzaccount)+id"), Set.of(customer));
      assertEquals(searchStructured("zzcost AND of AND zzincome"), Set.of(cost));
      assertEquals(searchStructured("zzmargin AND q4"), Set.of(split));
      assertEquals(searchStructured("zzmargins AND q4"), Set.of(split));
      assertEquals(searchStructured("zzmarg* AND q4"), Set.of(split));
      assertEquals(searchStructured("zzmargin AND \"zzsplit_q4\""), Set.of(split));
      assertEquals(searchStructured("zzsplit AND q9"), Set.of());
      assertEquals(searchStructured("\"zzrevenue_q4\""), Set.of(revenue));
      assertEquals(searchStructured("zzmargin AND q4 AND NOT zzdraft"), Set.of(split));
      assertEquals(searchStructured("zzmargin AND NOT q4"), Set.of());
      assertEquals(searchStructured("q4 AND NOT zzdraft"), Set.of(withShortWord, revenue, split));

      assertEquals(searchStructured("zzforecast"), Set.of(withShortWord, withoutShortWord));
      for (String query :
          List.of(
              "zzforecast AND NOT q4",
              "zzforecast AND NOT\"q4\"",
              "(zzforecast OR zzsales) AND NOT q4")) {
        assertEquals(searchStructured(query), Set.of(withoutShortWord), query);
      }
    } finally {
      indexer.processBatch(
          opContext,
          entities.keySet().stream().collect(Collectors.toMap(urn -> urn, this::keyDeletion)),
          false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  private static Documentation documentation(String text) {
    return new Documentation()
        .setDocumentations(
            new DocumentationAssociationArray(
                new DocumentationAssociation().setDocumentation(text)));
  }

  private static Urn shortWordTable(String name) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
  }

  private Set<Urn> searchStructured(String query) {
    return searchService
        .search(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            List.of(DATASET_ENTITY_NAME, "document"),
            STRUCTURED_QUERY_PREFIX + query,
            null,
            null,
            0,
            10)
        .getEntities()
        .stream()
        .map(SearchEntity::getEntity)
        .collect(Collectors.toSet());
  }

  private static DocumentInfo body(String title, String text) {
    AuditStamp stamp = new AuditStamp().setActor(UrnUtils.getUrn(SYSTEM_ACTOR)).setTime(1L);
    return new DocumentInfo()
        .setTitle(title)
        .setStatus(new DocumentStatus().setState(DocumentState.PUBLISHED))
        .setContents(new DocumentContents().setText(text))
        .setCreated(stamp)
        .setLastModified(stamp);
  }

  private List<Urn> searchDocuments(String query) {
    return searchService
        .search(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            List.of("document"),
            query,
            null,
            null,
            0,
            10)
        .getEntities()
        .stream()
        .map(SearchEntity::getEntity)
        .collect(Collectors.toList());
  }

  private Set<Urn> phraseMatches(String field, String phrase) throws IOException {
    String index =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getEntityIndexNameV3(
                opContext,
                V3IndexKeys.resolve(opContext.getEntityRegistry().getEntitySpec("document")));
    SearchRequest request =
        new SearchRequest(index)
            .source(new SearchSourceBuilder().query(QueryBuilders.matchPhraseQuery(field, phrase)));
    return Arrays.stream(
            getSearchClient()
                .search(opContext, request, RequestOptions.DEFAULT)
                .getHits()
                .getHits())
        .map(hit -> UrnUtils.getUrn(String.valueOf(hit.getSourceAsMap().get("urn"))))
        .collect(Collectors.toSet());
  }

  private List<Urn> searchSkills(String query) {
    return searchService
        .search(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            List.of("agentSkill"),
            query,
            null,
            null,
            0,
            10)
        .getEntities()
        .stream()
        .map(SearchEntity::getEntity)
        .collect(Collectors.toList());
  }

  private List<Urn> searchDashboards(String query) {
    return searchService
        .search(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            List.of(DASHBOARD_ENTITY_NAME),
            query,
            null,
            null,
            0,
            10)
        .getEntities()
        .stream()
        .map(SearchEntity::getEntity)
        .collect(Collectors.toList());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testSearchWithEmptyIndex() throws IOException {
    // An index without documents answers every query with no hits, and maps no search tier
    Map<String, Object> emptyProperties = getMappedProperties(EMPTY_ENTITY_TYPE);
    assertFalse(emptyProperties.containsKey("_search"));
    assertTrue(
        emptyProperties.keySet().stream().noneMatch(field -> field.startsWith("tier_")),
        emptyProperties.keySet().toString());

    OperationContext fulltext = opContext.withSearchFlags(flags -> flags.setFulltext(true));
    for (String query : List.of("orders", "\"orders\"")) {
      assertUrns(
          searchService
              .search(
                  fulltext,
                  List.of(EMPTY_ENTITY_TYPE, DATASET_ENTITY_NAME),
                  query,
                  null,
                  null,
                  0,
                  10)
              .getEntities(),
          ORDERS);
      assertEquals(
          searchService
              .search(fulltext, List.of(EMPTY_ENTITY_TYPE), query, null, null, 0, 10)
              .getNumEntities()
              .intValue(),
          0,
          query);
    }
    assertEquals(
        urns(searchService.autoComplete(opContext, EMPTY_ENTITY_TYPE, "ord", null, null, 10)),
        List.of());
  }

  /**
   * Root fields that are not shared labels are raw keywords for filters, facets and sorts, without
   * V2's analyzed subfields. Full text lives on the root field its label names: {@code text} and
   * {@code stemmed} on each one. The keyword root keeps the stored casing. System metadata is the
   * root {@code _system} object. Search V3 does not map an autocomplete field.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testOnlySharedSearchFieldsAreAnalyzed() throws IOException {
    Map<String, Object> properties = getMappedProperties(DATASET_ENTITY_NAME);
    Map<String, Object> name = (Map<String, Object>) properties.get("name");
    assertEquals(name.get("type"), "keyword");
    Map<String, Object> nameFields = (Map<String, Object>) name.get("fields");
    assertEquals(nameFields.keySet(), Set.of("text", "stemmed", "lowercase"));
    assertEquals(((Map<String, Object>) nameFields.get("text")).get("analyzer"), "v3_text");
    assertEquals(
        ((Map<String, Object>) nameFields.get("lowercase")).get("normalizer"),
        "keyword_normalizer");
    // The name root keeps the stored casing for case-sensitive exact match
    assertFalse(name.containsKey("normalizer"), name.toString());

    Map<String, Object> description = (Map<String, Object>) properties.get("description");
    assertEquals(description.get("type"), "keyword");
    assertEquals(description.get("index"), false);
    assertEquals(description.get("doc_values"), false);
    Map<String, Object> descriptionFields = (Map<String, Object>) description.get("fields");
    assertEquals(descriptionFields.keySet(), Set.of("text", "stemmed"));
    assertEquals(((Map<String, Object>) descriptionFields.get("text")).get("analyzer"), "v3_text");

    Map<String, Object> aspects = (Map<String, Object>) properties.get("_aspects");
    Map<String, Object> aspectProperties = (Map<String, Object>) aspects.get("properties");
    Map<String, Object> datasetProperties =
        (Map<String, Object>) aspectProperties.get("datasetProperties");
    Map<String, Object> datasetAspectFields =
        (Map<String, Object>) datasetProperties.get("properties");
    Map<String, Object> aspectDescription =
        (Map<String, Object>) datasetAspectFields.get("description");
    assertEquals(aspectDescription.get("index"), false);
    assertEquals(aspectDescription.get("doc_values"), false);
    assertFalse(aspectDescription.containsKey("fields"));

    assertNull(properties.get("autocomplete"));

    properties.forEach(
        (root, mapping) -> {
          Object fields = ((Map<String, Object>) mapping).get("fields");
          if (fields instanceof Map<?, ?> subfields) {
            assertTrue(
                subfields.keySet().stream()
                    .map(String::valueOf)
                    .noneMatch(
                        subfield ->
                            subfield.equals("delimited")
                                || subfield.startsWith("wordGrams")
                                || subfield.equals("ngram")),
                root + " " + subfields.keySet());
          }
        });

    assertNull(properties.get("_search"));
    assertNotNull(properties.get("name"));
    assertNotNull(properties.get("description"));
  }

  @Test
  public void testCamelCaseEntityType() {
    OperationContext fulltext = opContext.withSearchFlags(flags -> flags.setFulltext(true));
    List<String> entityTypes = List.of(DATA_JOB_ENTITY_NAME, DATASET_ENTITY_NAME);
    SearchResult result =
        searchService.search(fulltext, entityTypes, "*", null, null, 0, 10, List.of("_entityType"));
    assertEquals(
        result.getMetadata().getAggregations().stream()
            .filter(agg -> agg.getName().equals("_entityType"))
            .findFirst()
            .get()
            .getAggregations(),
        Map.of(DATA_JOB_ENTITY_NAME, 1L, DATASET_ENTITY_NAME, 2L));
    // The UI sends the entity type enum name
    assertUrns(
        searchService
            .search(
                fulltext,
                entityTypes,
                "*",
                QueryUtils.newFilter("_entityType", "DATA_JOB"),
                null,
                0,
                10)
            .getEntities(),
        NIGHTLY_JOB);
  }

  @Test
  public void testScroll() {
    OperationContext scrolling =
        scrollOperation().withSearchFlags(flags -> flags.setFulltext(true));
    assertShippedClasspathTemplate(scrolling, "*", true, SEARCH_TEMPLATE, LIST_BY_URN_TEMPLATE);
    assertShippedClasspathTemplate(scrolling, "orders", true, SEARCH_TEMPLATE, FULLTEXT_TEMPLATE);
    assertUrns(
        searchService
            .fullTextScroll(scrolling, ENTITY_TYPES, "*", null, null, null, null, 10, List.of())
            .getEntities(),
        ORDERS,
        CUSTOMERS,
        ORDERS_CHART);
    assertUrns(
        searchService
            .fullTextScroll(
                scrolling, ENTITY_TYPES, "orders", null, null, null, null, 10, List.of())
            .getEntities(),
        ORDERS,
        ORDERS_CHART);
  }

  @Test
  public void testIncludeExplainAndSearchType() throws IOException {
    OperationContext explained =
        pagedSearch()
            .withSearchFlags(
                flags ->
                    flags
                        .setFulltext(true)
                        .setIncludeExplain(true)
                        .setSearchType("DFS_QUERY_THEN_FETCH"));
    SearchEntityArray searched =
        searchService
            .search(explained, List.of(DATASET_ENTITY_NAME), "orders", null, null, 0, 10)
            .getEntities();
    assertUrns(searched, ORDERS);
    assertExplained(searched.get(0));
  }

  @Test
  public void testScrollIncludeExplainAndSearchType() throws IOException {
    OperationContext explained =
        scrollOperation()
            .withSearchFlags(
                flags ->
                    flags
                        .setFulltext(true)
                        .setIncludeExplain(true)
                        .setSearchType("DFS_QUERY_THEN_FETCH"));
    SearchEntityArray scrolled =
        searchService
            .fullTextScroll(
                explained, ENTITY_TYPES, "orders", null, null, null, null, 10, List.of())
            .getEntities();
    assertUrns(scrolled, ORDERS, ORDERS_CHART);
    for (SearchEntity entity : scrolled) {
      assertExplained(entity);
    }
  }

  @Test
  public void testAggregateUsesCompleteMembership() {
    OperationContext aggregate =
        aggregateOperation().withSearchFlags(flags -> flags.setFulltext(true));
    OperationContext paged = pagedSearch().withSearchFlags(flags -> flags.setFulltext(true));
    List<String> dashboards = List.of(DASHBOARD_ENTITY_NAME);
    assertShippedClasspathTemplate(aggregate, "*", false, SEARCH_TEMPLATE, LIST_BY_URN_TEMPLATE);
    assertShippedClasspathTemplate(aggregate, "archive", false, SEARCH_TEMPLATE, FULLTEXT_TEMPLATE);

    SearchResult light =
        searchService.search(
            paged, dashboards, "archive", null, null, 0, 10, List.of("_entityType"));
    SearchResult complete =
        searchService.search(
            aggregate, dashboards, "archive", null, null, 0, 0, List.of("_entityType"));
    assertEquals(light.getNumEntities().intValue(), 1);
    assertEquals(complete.getNumEntities().intValue(), 2);
    assertEquals(facetTotal(light, "_entityType"), 1L);
    assertEquals(facetTotal(complete, "_entityType"), 2L);

    SearchResult listed =
        searchService.search(aggregate, dashboards, "*", null, null, 0, 0, List.of("_entityType"));
    assertTrue(listed.getNumEntities() > complete.getNumEntities());
    assertEquals(facetTotal(listed, "_entityType"), listed.getNumEntities().longValue());
  }

  private static void assertExplained(SearchEntity entity) throws IOException {
    JsonNode explanation = new ObjectMapper().readTree(entity.getExtraFields().get("_explain"));
    assertTrue(explanation.get("value").floatValue() > 0);
    assertFalse(explanation.get("description").asText().isEmpty());
  }

  @Test
  public void testAutoComplete() {
    // The prefix template keeps tokens the default text analyzer drops.
    AutoCompleteResult orders =
        searchService.autoComplete(opContext, DATASET_ENTITY_NAME, "ord", null, null, 10);
    assertEquals(urns(orders), List.of(ORDERS));
    assertEquals(orders.getSuggestions(), List.of("orders"));

    // title is copied into the indexed name and kept on the root. The suggestion reads the stored
    // name, which this chart does not have, so it falls back to the first URN key part.
    AutoCompleteResult region =
        searchService.autoComplete(opContext, CHART_ENTITY_NAME, "reg", "title", null, 10);
    assertEquals(urns(region), List.of(ORDERS_CHART));
    assertEquals(region.getSuggestions(), List.of("looker"));
  }

  @Test
  public void testBrowseV2() {
    OperationContext browsing = browseOperation().withSearchFlags(flags -> flags.setFulltext(true));
    assertShippedClasspathTemplate(browsing, "*", false, SEARCH_TEMPLATE, LIST_BY_URN_TEMPLATE);
    assertShippedClasspathTemplate(browsing, "orders", false, SEARCH_TEMPLATE, FULLTEXT_TEMPLATE);
    BrowseResultV2 datasets =
        searchService.browseV2(opContext, DATASET_ENTITY_NAME, "", null, "*", 0, 10);
    assertEquals(datasets.getMetadata().getTotalNumEntities().longValue(), 2L);
    assertEquals(groups(datasets), Map.of("prod", 2L));

    BrowseResultV2 acrossEntities =
        searchService.browseV2(
            opContext, ENTITY_TYPES, BROWSE_DELIMITER + "prod", null, "*", 0, 10);
    assertEquals(acrossEntities.getMetadata().getTotalNumEntities().longValue(), 3L);
    assertEquals(groups(acrossEntities), Map.of("sales", 2L, "marketing", 1L));
  }

  /** Browse path v1 is not indexed on Search V3, so legacy browse returns nothing. */
  @Test
  public void testBrowse() {
    BrowseResult root = searchService.browse(opContext, DATASET_ENTITY_NAME, "", null, 0, 10);
    assertEquals(root.getMetadata().getTotalNumEntities().longValue(), 0L);
    assertEquals(groups(root), Map.of());
    assertEquals(root.getNumEntities().intValue(), 0);

    assertEquals(
        groups(searchService.browse(opContext, DATASET_ENTITY_NAME, "/prod", null, 0, 10)),
        Map.of());

    BrowseResult sales =
        searchService.browse(opContext, DATASET_ENTITY_NAME, "/prod/sales", null, 0, 10);
    assertEquals(groups(sales), Map.of());
    assertEquals(
        sales.getEntities().stream().map(BrowseResultEntity::getUrn).collect(Collectors.toList()),
        List.of());
  }

  @Test
  public void testGetBrowsePaths() {
    assertEquals(searchService.getBrowsePaths(opContext, DATASET_ENTITY_NAME, ORDERS), List.of());
    assertEquals(
        searchService.getBrowsePaths(opContext, DATASET_ENTITY_NAME, CUSTOMERS), List.of());
    assertEquals(
        searchService.getBrowsePaths(opContext, DATA_JOB_ENTITY_NAME, NIGHTLY_JOB), List.of());
  }

  /**
   * A complete qualified-name path outranks an exact terminal name whose identity contains the
   * earlier segments as one run. A namesake that shares only one of those segments, a namesake
   * without them, and a longer final segment stay off those tiers.
   */
  protected void assertSpacelessDottedPathOutranksPartialOverlap() throws Exception {
    Urn path =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,long_tail_companions.analytics.pet_details,PROD)");
    Urn contextual =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:dbt,long_tail_companions.analytics.pet_details,PROD)");
    Urn history =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,long_tail_companions.analytics.pet_status_history,PROD)");
    Urn orderDetails =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.order_details,PROD)");
    Urn namesake =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,other_db.mart.pet_details,PROD)");
    Urn oneSegment =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:hive,other.analytics.pet_details,PROD)");
    Urn archive =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.pet_details_archive,PROD)");
    List<Urn> seeded =
        List.of(path, contextual, history, orderDetails, namesake, oneSegment, archive);
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(
          opContext,
          seedEvents(
              path,
              events(
                  path,
                  new DatasetProperties()
                      .setName("pet_details")
                      .setQualifiedName("long_tail_companions.analytics.pet_details")),
              contextual,
              events(contextual, new DatasetProperties().setName("pet_details")),
              history,
              events(
                  history,
                  new DatasetProperties()
                      .setName("pet_status_history")
                      .setQualifiedName("long_tail_companions.analytics.pet_status_history")),
              orderDetails,
              events(
                  orderDetails,
                  new DatasetProperties()
                      .setName("order_details")
                      .setQualifiedName("sales.order_details")),
              namesake,
              events(namesake, new DatasetProperties().setName("pet_details")),
              oneSegment,
              events(oneSegment, new DatasetProperties().setName("pet_details")),
              archive,
              events(
                  archive,
                  new DatasetProperties()
                      .setName("pet_details_archive")
                      .setQualifiedName("analytics.pet_details_archive"))),
          false);
      syncAfterWrite(getBulkProcessor());
      OperationContext light =
          pagedSearch().withSearchFlags(flags -> flags.setFulltext(true).setIncludeExplain(true));
      assertShippedClasspathTemplate(
          light,
          "analytics.pet_details",
          "urn:li:searchTemplate:searchLight",
          "urn:li:searchTemplate:light");
      SearchEntityArray hits =
          searchService
              .search(
                  light, List.of(DATASET_ENTITY_NAME), "analytics.pet_details", null, null, 0, 20)
              .getEntities();
      List<Urn> ranked = hits.stream().map(SearchEntity::getEntity).collect(Collectors.toList());
      assertTrue(ranked.containsAll(seeded), hits.toString());
      assertTrue(ranked.indexOf(path) < ranked.indexOf(contextual), hits.toString());
      assertTrue(ranked.indexOf(contextual) < ranked.indexOf(history), hits.toString());
      assertTrue(ranked.indexOf(contextual) < ranked.indexOf(orderDetails), hits.toString());
      Map<Urn, SearchEntity> byUrn =
          hits.stream().collect(Collectors.toMap(SearchEntity::getEntity, hit -> hit));
      assertRelativeTextScore(byUrn.get(path), "qualifiedName.text");
      assertRelativeTextScore(byUrn.get(contextual), "name.text");
      assertNoConstantScore(byUrn.get(namesake));
      assertNoConstantScore(byUrn.get(archive));
      assertTrue(byUrn.get(path).getScore() > byUrn.get(archive).getScore(), hits.toString());
      assertTrue(
          byUrn.get(contextual).getScore() > byUrn.get(namesake).getScore(), hits.toString());
      SearchEntityArray deep =
          searchService
              .search(
                  light,
                  List.of(DATASET_ENTITY_NAME),
                  "long_tail_companions.analytics.pet_details",
                  null,
                  null,
                  0,
                  20)
              .getEntities();
      Map<Urn, SearchEntity> deepHits =
          deep.stream().collect(Collectors.toMap(SearchEntity::getEntity, hit -> hit));
      assertRelativeTextScore(deepHits.get(contextual), "name.text");
      SearchEntity sharedSegment = deepHits.get(oneSegment);
      if (sharedSegment != null) {
        assertNoConstantScore(sharedSegment);
      }
    } finally {
      Map<Urn, List<MCLItem>> deletions = new java.util.LinkedHashMap<>();
      for (Urn urn : seeded) {
        deletions.put(urn, keyDeletion(urn));
      }
      indexer.processBatch(opContext, deletions, false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  private static void assertRelativeTextScore(SearchEntity hit, String field) throws Exception {
    String explain = explainOf(hit);
    assertFalse(explain.contains("ConstantScore"), explain);
    assertTrue(explain.contains(field), explain);
  }

  private static void assertNoConstantScore(SearchEntity hit) throws Exception {
    assertFalse(explainOf(hit).contains("ConstantScore"), explainOf(hit));
  }

  private static String explainOf(SearchEntity hit) throws Exception {
    return String.join("\n", explainLines(hit));
  }

  private static List<String> explainLines(SearchEntity hit) throws Exception {
    JsonNode explanation = new ObjectMapper().readTree(hit.getExtraFields().get("_explain"));
    List<String> lines = new ArrayList<>();
    collectExplain(explanation, lines);
    return lines;
  }

  private static void collectExplain(JsonNode node, List<String> lines) {
    if (node == null) {
      return;
    }
    if (node.isObject() && node.has("description") && node.has("value")) {
      lines.add(node.get("description").asText() + " " + node.get("value").asDouble());
    }
    JsonNode details = node.get("details");
    if (details != null && details.isArray()) {
      details.forEach(child -> collectExplain(child, lines));
    }
  }

  /** Map.of takes at most 10 entries; the fixture seeds more. */
  @SuppressWarnings("unchecked")
  private static Map<Urn, List<MCLItem>> seedEvents(Object... urnsAndEvents) {
    Map<Urn, List<MCLItem>> seeded = new java.util.LinkedHashMap<>();
    for (int i = 0; i < urnsAndEvents.length; i += 2) {
      seeded.put((Urn) urnsAndEvents[i], (List<MCLItem>) urnsAndEvents[i + 1]);
    }
    return seeded;
  }

  private List<MCLItem> keyDeletion(Urn urn) {
    return List.of(
        ((TestMCL) events(urn).get(0)).toBuilder().changeType(ChangeType.DELETE).build());
  }

  private List<MCLItem> events(Urn urn, RecordTemplate... aspects) {
    EntitySpec entitySpec = opContext.getEntityRegistry().getEntitySpec(urn.getEntityType());
    AuditStamp auditStamp =
        new AuditStamp()
            .setActor(UrnUtils.getUrn(SYSTEM_ACTOR))
            .setTime(System.currentTimeMillis());
    return Stream.concat(
            Stream.of(EntityKeyUtils.convertUrnToEntityKey(urn, entitySpec.getKeyAspectSpec())),
            Arrays.stream(aspects))
        .map(
            aspect ->
                (MCLItem)
                    TestMCL.builder()
                        .urn(urn)
                        .changeType(ChangeType.UPSERT)
                        .metadataChangeLog(new MetadataChangeLog())
                        .entitySpec(entitySpec)
                        .aspectSpec(
                            entitySpec.getAspectSpec(
                                PegasusUtils.getAspectNameFromSchema(aspect.schema())))
                        .recordTemplate(aspect)
                        .auditStamp(auditStamp)
                        .build())
        .collect(Collectors.toList());
  }

  private static BrowsePathsV2 browsePaths(String... ids) {
    return new BrowsePathsV2()
        .setPath(
            new BrowsePathEntryArray(
                Arrays.stream(ids)
                    .map(id -> new BrowsePathEntry().setId(id))
                    .collect(Collectors.toList())));
  }

  private static BrowsePaths legacyBrowsePaths(String... paths) {
    return new BrowsePaths().setPaths(new StringArray(Arrays.asList(paths)));
  }

  private static List<Urn> urns(AutoCompleteResult result) {
    return result.getEntities().stream()
        .map(AutoCompleteEntity::getUrn)
        .collect(Collectors.toList());
  }

  private static Map<String, Long> groups(BrowseResultV2 result) {
    return result.getGroups().stream()
        .collect(Collectors.toMap(BrowseResultGroupV2::getName, BrowseResultGroupV2::getCount));
  }

  private static Map<String, Long> groups(BrowseResult result) {
    return result.getGroups().stream()
        .collect(Collectors.toMap(BrowseResultGroup::getName, BrowseResultGroup::getCount));
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> getMappedProperties(String entityType) throws IOException {
    String index =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getEntityIndexNameV3(
                opContext,
                V3IndexKeys.resolve(opContext.getEntityRegistry().getEntitySpec(entityType)));
    return (Map<String, Object>)
        getSearchClient()
            .getIndexMapping(
                OperationFingerprint.EMPTY,
                new GetMappingsRequest().indices(index),
                RequestOptions.DEFAULT)
            .mappings()
            .get(index)
            .sourceAsMap()
            .get("properties");
  }

  private boolean indexExists(String index) throws IOException {
    return getSearchClient()
        .indexExists(opContext, new GetIndexRequest(index), RequestOptions.DEFAULT);
  }

  private static void assertUrns(SearchEntityArray entities, Urn... expected) {
    assertEqualsNoOrder(entities.stream().map(SearchEntity::getEntity).toArray(), expected);
  }

  private OperationContext pagedSearch() {
    return opContext.withSearchSurface(SearchTemplateSurfaces.SEARCH_ENTITIES);
  }

  private OperationContext scrollOperation() {
    return opContext.withSearchSurface(SearchTemplateSurfaces.SCROLL_ENTITIES);
  }

  private OperationContext aggregateOperation() {
    return opContext.withSearchSurface(SearchTemplateSurfaces.AGGREGATE_ENTITIES);
  }

  private OperationContext browseOperation() {
    return opContext.withSearchSurface(null);
  }

  private static long facetTotal(SearchResult result, String name) {
    return result.getMetadata().getAggregations().stream()
        .filter(aggregation -> name.equals(aggregation.getName()))
        .flatMap(aggregation -> aggregation.getAggregations().values().stream())
        .mapToLong(Long::longValue)
        .sum();
  }

  /**
   * The route walk starts on a shipped classpath template. {@code expectedChain} is the seed and
   * each route it follows. Light's ladder continues to fulltext-plain, and then to fulltext, only
   * when that first query does not stop, which the walk decides per request. Scroll binding uses
   * the scroll request path.
   */
  private static void assertShippedClasspathTemplate(
      OperationContext context, String query, String... expectedChain) {
    assertShippedClasspathTemplate(context, query, false, expectedChain);
  }

  private static void assertShippedClasspathTemplate(
      OperationContext context, String query, boolean scroll, String... expectedChain) {
    SearchTemplateCoordinator coordinator = SearchTemplateRuntimes.coordinator(context);
    assertNotNull(coordinator);
    OperationContext bound = coordinator.bind(context, query, scroll);
    ResolvedSearchTemplate resolved = bound.getSearchContext().getResolvedSearchTemplate();
    assertNotNull(resolved, query);
    assertEquals(resolved.getRouteChain(), List.of(expectedChain), query);
    MergedSearchTemplate template = coordinator.loader().load(context, resolved.getUrn());
    assertTrue(template.isClasspathBridge(), template.getUrn());
    if ("urn:li:searchTemplate:light".equals(resolved.getUrn())) {
      assertNotNull(template.getLadder());
      assertEquals(
          template.getLadder().getNext().toString(), "urn:li:searchTemplate:fulltext-plain");
    }
  }

  /**
   * Opt-in column search ({@code urn:li:searchTemplate:searchColumns}) finds plain, nested, v2 and
   * {@code [key=True]} columns quoted and unquoted, keeps exact table names above exact columns,
   * does not match v2 path markers, requires all words for multi-word column queries, preserves
   * merged {@code exact} table-name clauses, and leaves default {@code searchLight} unchanged.
   */
  @Test
  public void testColumnSearchWithSearchColumnsTemplate() throws Exception {
    Urn plain = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_plain,PROD)");
    Urn nested = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_nested,PROD)");
    Urn v2 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_annotated,PROD)");
    Urn keyAnnotated =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_pk,PROD)");
    Urn hyphen = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_hyphen,PROD)");
    Urn ordersOld =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_archive_a,PROD)");
    Urn ordersExact =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_archive_b,PROD)");
    Urn partialWords =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_partial,PROD)");
    Urn allWords = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_all,PROD)");
    Urn tableNamedLoanId =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsearch_exact_name,PROD)");

    List<Urn> seeded =
        List.of(
            plain,
            nested,
            v2,
            keyAnnotated,
            hyphen,
            ordersOld,
            ordersExact,
            partialWords,
            allWords,
            tableNamedLoanId);

    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      Map<Urn, List<MCLItem>> batch = new java.util.LinkedHashMap<>();
      batch.put(
          plain,
          events(
              plain,
              new DatasetProperties().setName("colsearch_plain"),
              schemaWithFields(
                  schemaField("loan_id", "Primary loan identifier"),
                  schemaField("email", "Contact email"))));
      batch.put(
          nested,
          events(
              nested,
              new DatasetProperties().setName("colsearch_nested"),
              schemaWithFields(schemaField("customer.loan_id", "Nested loan identifier"))));
      batch.put(
          v2,
          events(
              v2,
              new DatasetProperties().setName("colsearch_annotated"),
              schemaWithFields(
                  schemaField("[version=2.0].[type=string].v2_account_token", "Account token"),
                  schemaField("[version=2.0].[type=com.acme.Addr].billing_zip", "Postal code"))));
      batch.put(
          keyAnnotated,
          events(
              keyAnnotated,
              new DatasetProperties().setName("colsearch_pk"),
              schemaWithFields(
                  schemaField(
                      "[version=2.0].[key=True].[type=int].ledger_ref_id", "Ledger identifier"))));
      batch.put(
          hyphen,
          events(
              hyphen,
              new DatasetProperties().setName("colsearch_hyphen"),
              schemaWithFields(schemaField("loan-id", "Hyphenated loan identifier"))));
      batch.put(
          ordersOld,
          events(
              ordersOld,
              new DatasetProperties().setName("colsearch_archive_a"),
              schemaWithFields(schemaField("orders2017_old", "Legacy archive column"))));
      batch.put(
          ordersExact,
          events(
              ordersExact,
              new DatasetProperties().setName("colsearch_archive_b"),
              schemaWithFields(schemaField("orders2017", "Current archive column"))));
      batch.put(
          partialWords,
          events(
              partialWords,
              new DatasetProperties().setName("colsearch_partial"),
              schemaWithFields(schemaField("customer_email", "customer email only"))));
      batch.put(
          allWords,
          events(
              allWords,
              new DatasetProperties().setName("colsearch_all"),
              schemaWithFields(
                  schemaField("customer_email", "primary address for customer email"))));
      batch.put(
          tableNamedLoanId,
          events(
              tableNamedLoanId,
              new DatasetProperties().setName("loan_id"),
              schemaWithFields(schemaField("unrelated_col", "Unrelated field"))));

      indexer.processBatch(opContext, batch, false);
      syncAfterWrite(getBulkProcessor());

      OperationContext columnsCtx =
          pagedSearch()
              .withSearchFlags(
                  flags ->
                      flags
                          .setFulltext(true)
                          .setSearchTemplate(
                              UrnUtils.getUrn("urn:li:searchTemplate:searchColumns")));
      OperationContext defaultLightCtx =
          pagedSearch().withSearchFlags(flags -> flags.setFulltext(true));

      // Plain, nested (clean full path and leaf), v2, [key=True], and hyphenated columns found
      // quoted and unquoted
      for (String query : List.of("loan_id", "\"loan_id\"")) {
        List<Urn> hits = datasetSearchUrns(columnsCtx, query);
        assertTrue(hits.contains(plain), query + " -> " + hits);
        assertTrue(hits.contains(nested), query + " -> " + hits);
      }
      for (String query : List.of("customer.loan_id", "\"customer.loan_id\"")) {
        assertTrue(datasetSearchUrns(columnsCtx, query).contains(nested), query);
      }
      for (String query : List.of("v2_account_token", "\"v2_account_token\"")) {
        assertTrue(datasetSearchUrns(columnsCtx, query).contains(v2), query);
      }
      for (String query : List.of("ledger_ref_id", "\"ledger_ref_id\"")) {
        assertTrue(datasetSearchUrns(columnsCtx, query).contains(keyAnnotated), query);
      }
      for (String query : List.of("loan-id", "\"loan-id\"")) {
        assertTrue(datasetSearchUrns(columnsCtx, query).contains(hyphen), query);
      }
      for (String query : List.of("email", "\"email\"")) {
        assertTrue(datasetSearchUrns(columnsCtx, query).contains(plain), query);
      }

      // Exact table name ranks above exact column
      List<Urn> loanIdRanked = datasetSearchUrns(columnsCtx, "loan_id");
      assertTrue(loanIdRanked.contains(tableNamedLoanId), loanIdRanked.toString());
      assertTrue(loanIdRanked.contains(plain), loanIdRanked.toString());
      assertTrue(
          loanIdRanked.indexOf(tableNamedLoanId) < loanIdRanked.indexOf(plain),
          "Expected exact table name above exact column: " + loanIdRanked);
      assertTrue(
          loanIdRanked.indexOf(tableNamedLoanId) < loanIdRanked.indexOf(nested),
          "Expected exact table name above nested exact column: " + loanIdRanked);

      // orders2017 does not match orders2017_old as an exact column
      List<Urn> quotedOrders = datasetSearchUrns(columnsCtx, "\"orders2017\"");
      assertTrue(quotedOrders.contains(ordersExact), quotedOrders.toString());
      assertFalse(quotedOrders.contains(ordersOld), quotedOrders.toString());

      ExplainResponse exactExplain =
          searchService.explain(
              columnsCtx,
              "orders2017",
              ordersExact.toString(),
              DATASET_ENTITY_NAME,
              null,
              null,
              null,
              null,
              10,
              List.of());
      assertTrue(exactExplain.isMatch(), "Expected ordersExact to match orders2017");
      String exactExplainText = exactExplain.getExplanation().toString();
      assertTrue(
          exactExplainText.contains("CaseInsensitiveTermQuery{:orders2017}^50.0")
              || (exactExplainText.contains("name_1:AutomatonQuery")
                  && exactExplainText.contains("^50.0")),
          exactExplainText);

      ExplainResponse oldExplain =
          searchService.explain(
              columnsCtx,
              "orders2017",
              ordersOld.toString(),
              DATASET_ENTITY_NAME,
              null,
              null,
              null,
              null,
              10,
              List.of());
      String oldExplainText =
          oldExplain.getExplanation() != null ? oldExplain.getExplanation().toString() : "";
      assertFalse(
          oldExplainText.contains("CaseInsensitiveTermQuery{:orders2017}")
              || oldExplainText.contains("name_1:AutomatonQuery")
              || oldExplainText.contains("^50.0"),
          oldExplainText);

      // v2 path markers do not match
      assertFalse(datasetSearchUrns(columnsCtx, "string").contains(v2));
      assertFalse(datasetSearchUrns(columnsCtx, "type").contains(v2));

      // Multi-word column query requires every word
      List<Urn> multiWord = datasetSearchUrns(columnsCtx, "customer email address");
      assertTrue(multiWord.contains(allWords), multiWord.toString());
      assertFalse(multiWord.contains(partialWords), multiWord.toString());

      // Default searchLight does not return column-only matches
      assertFalse(datasetSearchUrns(defaultLightCtx, "v2_account_token").contains(v2));
      assertFalse(datasetSearchUrns(defaultLightCtx, "ledger_ref_id").contains(keyAnnotated));
      assertFalse(datasetSearchUrns(defaultLightCtx, "loan-id").contains(hyphen));

      // exact-columns still finds a table by its own name (proves merged exact clauses)
      assertTrue(datasetSearchUrns(columnsCtx, "\"colsearch_archive_a\"").contains(ordersOld));

      // Structured /q under searchColumns routes to structured-columns / structuredExact-columns
      String q = STRUCTURED_QUERY_PREFIX;
      for (String query : List.of(q + "loan_id", q + "\"loan_id\"")) {
        List<Urn> hits = datasetSearchUrns(columnsCtx, query);
        assertTrue(hits.contains(plain), query + " -> " + hits);
        assertTrue(hits.contains(nested), query + " -> " + hits);
      }
      for (String query : List.of(q + "customer.loan_id", q + "\"customer.loan_id\"")) {
        assertTrue(datasetSearchUrns(columnsCtx, query).contains(nested), query);
      }

      // Exact table name still ranks above exact column under /q
      List<Urn> qLoanIdRanked = datasetSearchUrns(columnsCtx, q + "loan_id");
      assertTrue(qLoanIdRanked.contains(tableNamedLoanId), qLoanIdRanked.toString());
      assertTrue(
          qLoanIdRanked.indexOf(tableNamedLoanId) < qLoanIdRanked.indexOf(plain),
          "Expected exact table name above exact column under /q: " + qLoanIdRanked);
      assertTrue(
          qLoanIdRanked.indexOf(tableNamedLoanId) < qLoanIdRanked.indexOf(nested),
          "Expected exact table name above nested exact column under /q: " + qLoanIdRanked);

      // Multi-word /q requires every word in one field
      List<Urn> qMultiWord = datasetSearchUrns(columnsCtx, q + "customer email address");
      assertTrue(qMultiWord.contains(allWords), qMultiWord.toString());
      assertFalse(qMultiWord.contains(partialWords), qMultiWord.toString());

      // Negation under /q excludes tables with a matching column
      List<Urn> qNegated = datasetSearchUrns(columnsCtx, q + "loan_id AND NOT email");
      assertTrue(qNegated.contains(nested), qNegated.toString());
      assertFalse(qNegated.contains(plain), qNegated.toString());

      // Default searchLight /q still does not match column-only terms
      assertFalse(datasetSearchUrns(defaultLightCtx, q + "v2_account_token").contains(v2));
    } finally {
      Map<Urn, List<MCLItem>> deletions = new java.util.LinkedHashMap<>();
      for (Urn urn : seeded) {
        deletions.put(urn, keyDeletion(urn));
      }
      indexer.processBatch(opContext, deletions, false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  /**
   * Verifies the V3 column split ({@code qualifiedName_1} vs {@code name_1}) end-to-end against the
   * search engine: filtering and faceting on {@code fieldPaths} see only clean full paths (plus raw
   * v2 filter expansion), leaf matching uses {@code name_1}, column search finds both leaf and full
   * paths via the single {@code exactColumn} {@code dis_max}, and removing a column clears its
   * stale leaf value.
   */
  @Test
  public void testColumnQualifiedNameAndLeafSplitFilterFacetSearchAndRemoval() throws Exception {
    Urn splitUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,colsplit_orders,PROD)");
    String rawV2City = "[version=2.0].[type=string].address.city";
    UpdateIndicesV3Strategy indexer = longQueryIndexer();
    try {
      indexer.processBatch(
          opContext,
          Map.of(
              splitUrn,
              events(
                  splitUrn,
                  new DatasetProperties().setName("colsplit_orders"),
                  schemaWithFields(
                      schemaField(rawV2City, "Shipping city"),
                      schemaField("loan_id", "Top-level loan id"),
                      schemaField("billing.zip", "Billing postal code")))),
          false);
      syncAfterWrite(getBulkProcessor());

      // fieldPaths filter resolves to qualifiedName_1: leaf "city" must NOT match address.city,
      // while clean "address.city" and raw v2 form DO match.
      assertFalse(
          searchService
              .filter(
                  opContext,
                  DATASET_ENTITY_NAME,
                  QueryUtils.newFilter("fieldPaths", "city"),
                  null,
                  0,
                  50)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList()
              .contains(splitUrn),
          "fieldPaths=city must not match nested address.city");
      assertTrue(
          searchService
              .filter(
                  opContext,
                  DATASET_ENTITY_NAME,
                  QueryUtils.newFilter("fieldPaths", "address.city"),
                  null,
                  0,
                  50)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList()
              .contains(splitUrn),
          "fieldPaths=address.city must match");
      assertTrue(
          searchService
              .filter(
                  opContext,
                  DATASET_ENTITY_NAME,
                  QueryUtils.newFilter("fieldPaths", rawV2City),
                  null,
                  0,
                  50)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList()
              .contains(splitUrn),
          "fieldPaths=<raw v2> must match");
      assertTrue(
          searchService
              .filter(
                  opContext,
                  DATASET_ENTITY_NAME,
                  QueryUtils.newFilter("name_1", "city"),
                  null,
                  0,
                  50)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList()
              .contains(splitUrn),
          "name_1=city must match leaf");

      // Faceting on fieldPaths returns full clean paths only (not leaves); name_1 returns leaves.
      Filter thisUrn = QueryUtils.newFilter("urn", splitUrn.toString());
      Map<String, Long> fieldPathsFacet =
          searchService.aggregateByValue(
              aggregateOperation(), List.of(DATASET_ENTITY_NAME), "fieldPaths", thisUrn, 50);
      assertEquals(
          fieldPathsFacet.keySet(),
          Set.of("address.city", "loan_id", "billing.zip"),
          "fieldPaths facet must contain clean full paths only: " + fieldPathsFacet);

      Map<String, Long> name1Facet =
          searchService.aggregateByValue(
              aggregateOperation(), List.of(DATASET_ENTITY_NAME), "name_1", thisUrn, 50);
      assertEquals(
          name1Facet.keySet(),
          Set.of("city", "loan_id", "zip"),
          "name_1 facet must contain leaves only: " + name1Facet);

      // Search matches both leaf and full path (unquoted and quoted) with searchColumns template.
      OperationContext columnsCtx =
          pagedSearch()
              .withSearchFlags(
                  flags ->
                      flags
                          .setFulltext(true)
                          .setSearchTemplate(
                              UrnUtils.getUrn("urn:li:searchTemplate:searchColumns")));
      for (String q : List.of("city", "\"city\"", "address.city", "\"address.city\"")) {
        assertTrue(datasetSearchUrns(columnsCtx, q).contains(splitUrn), q);
      }

      // Removing address.city clears the stale leaf from name_1 as well as qualifiedName_1.
      indexer.processBatch(
          opContext,
          Map.of(
              splitUrn,
              events(
                  splitUrn,
                  new DatasetProperties().setName("colsplit_orders"),
                  schemaWithFields(schemaField("loan_id", "Top-level loan id")))),
          false);
      syncAfterWrite(getBulkProcessor());

      assertFalse(
          searchService
              .filter(
                  opContext,
                  DATASET_ENTITY_NAME,
                  QueryUtils.newFilter("name_1", "city"),
                  null,
                  0,
                  50)
              .getEntities()
              .stream()
              .map(SearchEntity::getEntity)
              .toList()
              .contains(splitUrn),
          "Removed column leaf must be cleared from name_1");
      assertFalse(datasetSearchUrns(columnsCtx, "\"city\"").contains(splitUrn));
      assertFalse(datasetSearchUrns(columnsCtx, "\"address.city\"").contains(splitUrn));
      assertTrue(datasetSearchUrns(columnsCtx, "\"loan_id\"").contains(splitUrn));
    } finally {
      indexer.processBatch(opContext, Map.of(splitUrn, keyDeletion(splitUrn)), false);
      syncAfterWrite(getBulkProcessor());
    }
  }

  private List<Urn> datasetSearchUrns(OperationContext context, String query) {
    return searchService
        .search(context, List.of(DATASET_ENTITY_NAME), query, null, null, 0, 50)
        .getEntities()
        .stream()
        .map(SearchEntity::getEntity)
        .toList();
  }

  private static SchemaMetadata schemaWithFields(SchemaField... fields) {
    return new SchemaMetadata()
        .setSchemaName("colsearch_schema")
        .setPlatform(new DataPlatformUrn("hive"))
        .setVersion(0L)
        .setHash("")
        .setPlatformSchema(SchemaMetadata.PlatformSchema.create(new OtherSchema().setRawSchema("")))
        .setFields(new SchemaFieldArray(Arrays.asList(fields)));
  }

  private static SchemaField schemaField(String fieldPath, String description) {
    return new SchemaField()
        .setFieldPath(fieldPath)
        .setDescription(description)
        .setType(
            new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new StringType())))
        .setNativeDataType("string");
  }
}

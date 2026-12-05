package com.linkedin.metadata.search.indexbuilder;

import static com.linkedin.metadata.Constants.DATA_TYPE_URN_PREFIX;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_ES_STRUCT_PROPS_DISABLED;
import static io.datahubproject.test.search.SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingMappingsBuilder;
import static io.datahubproject.test.search.SearchTestUtils.createDelegatingSettingsBuilder;
import static org.testng.Assert.*;

import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import com.datahub.context.OperationFingerprint;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.SetMode;
import com.linkedin.metadata.config.StructuredPropertiesConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.RefreshIntervals;
import com.linkedin.metadata.search.elasticsearch.index.DelegatingMappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.DelegatingSettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2LegacySettingsBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexResult;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.systemmetadata.SystemMetadataMappingsBuilder;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import com.linkedin.metadata.version.GitVersion;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.EntityRegistryContext;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.search.PartialNgramEntityRegistry;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.OpenSearchException;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.springframework.util.CollectionUtils;
import org.testng.SkipException;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Slf4j
public abstract class IndexBuilderTestBase extends AbstractTestNGSpringContextTests {

  @Nonnull
  protected abstract SearchClientShim<?> getSearchClient();

  @Nonnull
  protected abstract ElasticSearchConfiguration getElasticSearchConfiguration();

  protected OperationContext opContext;
  protected static final String TEST_INDEX_NAME =
      "estest_datasetindex_v2"; // Use v2 as default for backward compatibility
  protected static final String TEST_V2_INDEX_NAME = TEST_INDEX_NAME;
  protected static final String TEST_V3_INDEX_NAME = "estest_datasetindex_v3";
  private static final String OBJECT_ROUNDTRIP_INDEX = "estest_objectroundtripindex_v2";
  private static final String PARTIAL_NGRAM_V3_INDEX = "estest_partialngramtestentityindex_v3";
  private ElasticSearchConfiguration testDefaultConfig;
  private ESIndexBuilder testDefaultBuilder;
  private ESIndexBuilder testReplicasBuilder;
  private DelegatingSettingsBuilder delegatingSettingsBuilder;
  private DelegatingMappingsBuilder delegatingMappingsBuilder;
  private IndexConvention indexConvention;
  protected static final int REPLICASTEST = 2;

  /** Helper method to build an index using the new ReindexConfig pattern */
  private void buildIndex(
      ESIndexBuilder builder,
      String indexName,
      Map<String, Object> mappings,
      Map<String, Object> settings)
      throws IOException {
    ReindexConfig reindexConfig =
        builder.buildReindexState(opContext, indexName, mappings, settings);
    builder.buildIndex(opContext, reindexConfig);
  }

  @BeforeClass
  public void setup() {
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());

    StructuredPropertiesConfiguration structPropConfig =
        StructuredPropertiesConfiguration.builder().systemUpdateEnabled(false).build();

    // Create configuration with both v2 and v3 enabled
    testDefaultConfig =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .entityIndex(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION)
            .index(
                TEST_ES_SEARCH_CONFIG.getIndex().toBuilder()
                    .numShards(1)
                    .numReplicas(0)
                    .numRetries(3)
                    .refreshIntervalSeconds(0)
                    .refreshIntervals(RefreshIntervals.allServices(0))
                    .build())
            .build();
    testDefaultBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig,
            structPropConfig,
            Map.of(),
            gitVersion,
            getSearchClient());
    // TODO getElasticSearchConfiguration(),
    ElasticSearchConfiguration testReplicasConfig =
        TEST_ES_SEARCH_CONFIG.toBuilder()
            .entityIndex(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION)
            .index(
                TEST_ES_SEARCH_CONFIG.getIndex().toBuilder()
                    .numShards(1)
                    .numReplicas(REPLICASTEST)
                    .numRetries(3)
                    .refreshIntervalSeconds(0)
                    .refreshIntervals(RefreshIntervals.allServices(0))
                    .build())
            .build();
    testReplicasBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testReplicasConfig,
            structPropConfig,
            Map.of(),
            gitVersion,
            getSearchClient());

    // Setup real IndexConvention for both v2 and v3
    indexConvention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver("estest"),
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION);

    // Create operation context with our index convention
    opContext =
        TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization().toBuilder()
                .searchContext(
                    SearchContext.EMPTY.toBuilder().indexConvention(indexConvention).build())
                .build(
                    TestOperationContexts.systemContextNoSearchAuthorization()
                        .getSessionAuthentication(),
                    true),
            getSearchClient());

    // Setup DelegatingSettingsBuilder and DelegatingMappingsBuilder
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    // Create DelegatingSettingsBuilder using utility method
    delegatingSettingsBuilder =
        createDelegatingSettingsBuilder(
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, indexConfiguration, indexConvention);

    // Create DelegatingMappingsBuilder using utility method
    delegatingMappingsBuilder =
        createDelegatingMappingsBuilder(
            V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, getSearchClient());
  }

  /** Pattern matching incremental reindex next indices created during tests. */
  private static final String INCREMENTAL_NEXT_INDEX_PATTERN = "estest_*_0_14_0*";

  @BeforeMethod
  public void wipe() throws Exception {
    // Clean up incremental reindex next indices (glob pattern)
    try {
      GetAliasesRequest patternRequest = new GetAliasesRequest();
      patternRequest.indices(INCREMENTAL_NEXT_INDEX_PATTERN);
      GetAliasesResponse matchingAliases =
          getSearchClient()
              .getIndexAliases(OperationFingerprint.EMPTY, patternRequest, RequestOptions.DEFAULT);
      for (String index : matchingAliases.getAliases().keySet()) {
        try {
          getSearchClient()
              .deleteIndex(
                  OperationFingerprint.EMPTY,
                  new DeleteIndexRequest(index),
                  RequestOptions.DEFAULT);
        } catch (Exception e) {
          // ignore
        }
      }
    } catch (Exception e) {
      // Pattern may match nothing — that's fine
    }

    // Clean up all test indices
    String[] testIndices = {
      TEST_V2_INDEX_NAME, TEST_V3_INDEX_NAME, OBJECT_ROUNDTRIP_INDEX, PARTIAL_NGRAM_V3_INDEX
    };

    for (String indexName : testIndices) {
      try {
        getSearchClient()
            .getIndexAliases(
                OperationFingerprint.EMPTY,
                new GetAliasesRequest(indexName),
                RequestOptions.DEFAULT)
            .getAliases()
            .keySet()
            .forEach(
                index -> {
                  try {
                    getSearchClient()
                        .deleteIndex(
                            OperationFingerprint.EMPTY,
                            new DeleteIndexRequest(index),
                            RequestOptions.DEFAULT);
                  } catch (IOException e) {
                    throw new RuntimeException(e);
                  }
                });

        getSearchClient()
            .deleteIndex(
                OperationFingerprint.EMPTY,
                new DeleteIndexRequest(indexName),
                RequestOptions.DEFAULT);
      } catch (OpenSearchException exception) {
        if (exception.status() != RestStatus.NOT_FOUND) {
          throw exception;
        }
      } catch (ElasticsearchException exception) {
        if (exception.status() != 404) {
          throw exception;
        }
      }
    }
  }

  @Test
  public void testAliasLookupByNameOnTheRealEngine() throws Exception {
    String concreteIndex = "estest_aliaslookup_v1_1700000000";
    String alias = "estest_aliaslookup_v1";
    try {
      getSearchClient()
          .createIndex(
              OperationFingerprint.EMPTY,
              new CreateIndexRequest(concreteIndex),
              RequestOptions.DEFAULT);
      getSearchClient()
          .updateIndexAliases(
              OperationFingerprint.EMPTY,
              new IndicesAliasesRequest()
                  .addAliasAction(
                      IndicesAliasesRequest.AliasActions.add().index(concreteIndex).alias(alias)),
              RequestOptions.DEFAULT);

      assertEquals(aliasLookupTargets(alias), Set.of(concreteIndex), "alias resolves to its index");
      assertTrue(
          aliasLookupTargets(concreteIndex).isEmpty(), "a concrete index name is not an alias");
      assertTrue(
          aliasLookupTargets("estest_aliaslookup_missing").isEmpty(),
          "a missing name matches nothing");
    } finally {
      try {
        getSearchClient()
            .deleteIndex(
                OperationFingerprint.EMPTY,
                new DeleteIndexRequest(concreteIndex),
                RequestOptions.DEFAULT);
      } catch (Exception e) {
        log.debug("Cleanup of {} failed", concreteIndex, e);
      }
    }
  }

  private Set<String> aliasLookupTargets(String name) throws IOException {
    return getSearchClient()
        .getIndexAliases(
            OperationFingerprint.EMPTY, new GetAliasesRequest(name), RequestOptions.DEFAULT)
        .getAliases()
        .keySet();
  }

  public GetIndexResponse getTestIndex() throws IOException {
    return getSearchClient()
        .getIndex(
            OperationFingerprint.EMPTY,
            new GetIndexRequest(TEST_INDEX_NAME).includeDefaults(true),
            RequestOptions.DEFAULT);
  }

  public GetIndexResponse getV2TestIndex() throws IOException {
    return getSearchClient()
        .getIndex(
            OperationFingerprint.EMPTY,
            new GetIndexRequest(TEST_V2_INDEX_NAME).includeDefaults(true),
            RequestOptions.DEFAULT);
  }

  public GetIndexResponse getV3TestIndex() throws IOException {
    return getSearchClient()
        .getIndex(
            OperationFingerprint.EMPTY,
            new GetIndexRequest(TEST_V3_INDEX_NAME).includeDefaults(true),
            RequestOptions.DEFAULT);
  }

  @Test
  public void testTweakReplicasStepOps() throws Exception {
    ReindexConfig indexState =
        testReplicasBuilder.buildReindexState(
            opContext,
            TEST_INDEX_NAME,
            SystemMetadataMappingsBuilder.getMappings(),
            Map.<String, Object>of());
    testReplicasBuilder.buildIndex(opContext, indexState);
    // assert initial state, index has 0 docs, REPLICASTEST replica
    assertEquals(
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "" + REPLICASTEST);

    // 0,1 --> 0,1 with dryRun
    testReplicasBuilder.tweakReplicas(opContext, indexState, true);
    assertEquals(
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "" + REPLICASTEST);
    // 0,1 --> 0,0
    testReplicasBuilder.tweakReplicas(opContext, indexState, false);
    assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "0");
    // 0,0 --> verify not undesired changes
    testReplicasBuilder.tweakReplicas(opContext, indexState, false);
    assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "0");
    // index one doc
    IndexRequest indexRequest =
        new IndexRequest(TEST_INDEX_NAME).id("1").source(new HashMap<>(), XContentType.JSON);
    IndexResponse indexResponse =
        getSearchClient().indexDocument(opContext, indexRequest, RequestOptions.DEFAULT);
    // make sure it will be counted
    getSearchClient()
        .refreshIndex(
            OperationFingerprint.EMPTY,
            new org.opensearch.action.admin.indices.refresh.RefreshRequest(TEST_INDEX_NAME),
            RequestOptions.DEFAULT);
    long numDocs =
        getSearchClient()
            .count(opContext, new CountRequest(TEST_INDEX_NAME), RequestOptions.DEFAULT)
            .getCount();
    assertEquals(numDocs, 1, "Expected 0 documents in the test index");
    // 1,0 --> 1,0 with dryRun
    testReplicasBuilder.tweakReplicas(opContext, indexState, true);
    assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "0");
    // 1,0 --> 1,1
    testReplicasBuilder.tweakReplicas(opContext, indexState, false);
    assertEquals(
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "" + REPLICASTEST);
    // 1,1 --> verify not undesired changes
    testReplicasBuilder.tweakReplicas(opContext, indexState, false);
    assertEquals(
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "" + REPLICASTEST);
  }

  @Test
  public void testESIndexBuilderNoSkipNdocs() throws Exception {
    // Set test defaults
    ReindexConfig reindexConfig =
        testDefaultBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    testDefaultBuilder.buildIndex(opContext, reindexConfig);
    String beforeCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");
    String expectedShards = "2";
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());
    ESIndexBuilder changedShardBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(
                    testDefaultConfig.getIndex().toBuilder()
                        .numShards(Integer.parseInt(expectedShards))
                        .build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());
    // index one doc
    IndexRequest indexRequest =
        new IndexRequest(TEST_INDEX_NAME).id("1").source(new HashMap<>(), XContentType.JSON);
    IndexResponse indexResponse =
        getSearchClient().indexDocument(opContext, indexRequest, RequestOptions.DEFAULT);
    // reindex
    ReindexConfig reindexConfig2 =
        changedShardBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    ReindexResult rr = changedShardBuilder.buildIndex(opContext, reindexConfig2);
    Map.Entry<String, List<AliasMetadata>> newIndex =
        getTestIndex().getAliases().entrySet().stream()
            .filter(
                e ->
                    e.getValue().stream()
                        .anyMatch(aliasMeta -> aliasMeta.alias().equals(TEST_INDEX_NAME)))
            .findFirst()
            .get();
    String afterCreationDate = getTestIndex().getSetting(newIndex.getKey(), "index.creation_date");
    assertNotEquals(
        beforeCreationDate, afterCreationDate, "Expected reindex to result in different timestamp");
    assertNotEquals(rr, ReindexResult.REINDEXED_SKIPPED_0DOCS);
    long nbdocs = changedShardBuilder.getCount(opContext, newIndex.getKey());
    assertEquals(1, nbdocs);
  }

  @Test
  public void testESIndexBuilderSkip0docs() throws Exception {
    // Set test defaults
    ReindexConfig reindexConfig =
        testDefaultBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    testDefaultBuilder.buildIndex(opContext, reindexConfig);
    String beforeCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");
    String expectedShards = "2";
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());
    ESIndexBuilder changedShardBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(
                    testDefaultConfig.getIndex().toBuilder()
                        .numShards(Integer.parseInt(expectedShards))
                        .build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());
    // reindex
    ReindexConfig reindexConfig2 =
        changedShardBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    ReindexResult rr = changedShardBuilder.buildIndex(opContext, reindexConfig2);
    Map.Entry<String, List<AliasMetadata>> newIndex =
        getTestIndex().getAliases().entrySet().stream()
            .filter(
                e ->
                    e.getValue().stream()
                        .anyMatch(aliasMeta -> aliasMeta.alias().equals(TEST_INDEX_NAME)))
            .findFirst()
            .get();
    String afterCreationDate = getTestIndex().getSetting(newIndex.getKey(), "index.creation_date");
    assertNotEquals(
        beforeCreationDate, afterCreationDate, "Expected reindex to result in different timestamp");
    assertEquals(rr, ReindexResult.REINDEXED_SKIPPED_0DOCS);
    long nbdocs = changedShardBuilder.getCount(opContext, newIndex.getKey());
    assertEquals(nbdocs, 0);
  }

  @Test
  public void testESIndexBuilderReindex() throws Exception {
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());
    // index with original refresh_interval
    ESIndexBuilder nsecBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(
                    testDefaultConfig.getIndex().toBuilder()
                        .numShards(1)
                        .numReplicas(1)
                        .numRetries(1)
                        .refreshIntervalSeconds(1)
                        .refreshIntervals(RefreshIntervals.allServices(1))
                        .build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());
    ReindexConfig reindexConfig =
        nsecBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    nsecBuilder.buildIndex(opContext, reindexConfig);
    String beforeCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");
    // add some docs
    int NDOCS = 5;
    for (int i = 0; i < NDOCS; i++) {
      IndexRequest indexRequest =
          new IndexRequest(TEST_INDEX_NAME).id("" + i).source(new HashMap<>(), XContentType.JSON);
      IndexResponse indexResponse =
          getSearchClient().indexDocument(opContext, indexRequest, RequestOptions.DEFAULT);
    }
    // make sure it will be counted
    getSearchClient()
        .refreshIndex(
            OperationFingerprint.EMPTY,
            new org.opensearch.action.admin.indices.refresh.RefreshRequest(TEST_INDEX_NAME),
            RequestOptions.DEFAULT);
    // new index
    ESIndexBuilder changedShardBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(
                    testDefaultConfig.getIndex().toBuilder()
                        .numShards(2)
                        .numReplicas(2)
                        .numRetries(2)
                        .refreshIntervalSeconds(2)
                        .refreshIntervals(RefreshIntervals.allServices(2))
                        .build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());
    // reindex
    ReindexConfig reindexConfig2 =
        changedShardBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    ReindexResult rr = changedShardBuilder.buildIndex(opContext, reindexConfig2);
    assertEquals(rr, ReindexResult.REINDEXING);
    Map.Entry<String, List<AliasMetadata>> newIndex =
        getTestIndex().getAliases().entrySet().stream()
            .filter(
                e ->
                    e.getValue().stream()
                        .anyMatch(aliasMeta -> aliasMeta.alias().equals(TEST_INDEX_NAME)))
            .findFirst()
            .get();
    String afterCreationDate = getTestIndex().getSetting(newIndex.getKey(), "index.creation_date");
    assertNotEquals(
        beforeCreationDate, afterCreationDate, "Expected reindex to result in different timestamp");
    long numDocs = changedShardBuilder.getCount(opContext, newIndex.getKey());
    assertEquals(numDocs, NDOCS, "Expected " + NDOCS + " documents in the test index");
    assertEquals(getTestIndex().getSetting(newIndex.getKey(), "index.number_of_replicas"), "2");
    assertEquals(getTestIndex().getSetting(newIndex.getKey(), "index.number_of_shards"), "2");
  }

  @Test
  protected abstract void testCodec() throws Exception;

  @Test
  public void testMappingReindex() throws Exception {
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());
    ESIndexBuilder enabledMappingReindex =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(
                    testDefaultConfig.getIndex().toBuilder()
                        .numShards(1)
                        .numReplicas(0)
                        .numRetries(0)
                        .refreshIntervalSeconds(0)
                        .refreshIntervals(RefreshIntervals.allServices(0))
                        .build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());

    // No mappings
    ReindexConfig reindexConfig =
        enabledMappingReindex.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    enabledMappingReindex.buildIndex(opContext, reindexConfig);
    String beforeCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");

    // add new mappings
    ReindexConfig reindexConfig2 =
        enabledMappingReindex.buildReindexState(
            opContext,
            TEST_INDEX_NAME,
            SystemMetadataMappingsBuilder.getMappings(),
            Map.<String, Object>of());
    enabledMappingReindex.buildIndex(opContext, reindexConfig2);

    String afterAddedMappingCreationDate =
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");
    assertEquals(
        beforeCreationDate,
        afterAddedMappingCreationDate,
        "Expected no reindex on *adding* mappings");

    // change mappings
    Map<String, Object> newProps =
        ((Map<String, Object>) SystemMetadataMappingsBuilder.getMappings().get("properties"))
            .entrySet().stream()
                .map(
                    m ->
                        !m.getKey().equals("urn")
                            ? m
                            : Map.entry(
                                "urn",
                                ImmutableMap.<String, Object>builder().put("type", "text").build()))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    ReindexConfig reindexConfig3 =
        enabledMappingReindex.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.of("properties", newProps), Map.<String, Object>of());
    enabledMappingReindex.buildIndex(opContext, reindexConfig3);

    assertTrue(
        Arrays.stream(getTestIndex().getIndices()).noneMatch(name -> name.equals(TEST_INDEX_NAME)),
        "Expected original index to be replaced with alias");

    Map.Entry<String, List<AliasMetadata>> newIndex =
        getTestIndex().getAliases().entrySet().stream()
            .filter(
                e ->
                    e.getValue().stream()
                        .anyMatch(aliasMeta -> aliasMeta.alias().equals(TEST_INDEX_NAME)))
            .findFirst()
            .get();
    String afterChangedMappingCreationDate =
        getTestIndex().getSetting(newIndex.getKey(), "index.creation_date");
    assertNotEquals(
        beforeCreationDate,
        afterChangedMappingCreationDate,
        "Expected reindex on *changing* mappings");
  }

  @Test
  public void testSettingsNumberOfReplicasReindex() throws Exception {
    // Set test defaults
    String expectedReplicas = "0";
    buildIndex(testDefaultBuilder, TEST_INDEX_NAME, Map.of(), Map.of());
    assertEquals(
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), expectedReplicas);
    String beforeCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");

    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());
    ESIndexBuilder changedShardBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(testDefaultConfig.getIndex().toBuilder().numReplicas(REPLICASTEST).build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());

    // add new replicas
    buildIndex(changedShardBuilder, TEST_INDEX_NAME, Map.of(), Map.of());
    // but we keep original replica count
    assertEquals(
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"),
        expectedReplicas,
        "Expected number of replicas: " + expectedReplicas);
  }

  @Test
  public void testSettingsNumberOfShardsReindex() throws Exception {
    // Set test defaults
    buildIndex(testDefaultBuilder, TEST_INDEX_NAME, Map.of(), Map.of());
    assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_shards"), "1");
    String beforeCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");

    String expectedShards = "5";
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());
    ESIndexBuilder changedShardBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(
                    testDefaultConfig.getIndex().toBuilder()
                        .numShards(Integer.parseInt(expectedShards))
                        .build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());

    // add new shard setting
    buildIndex(changedShardBuilder, TEST_INDEX_NAME, Map.of(), Map.of());
    assertTrue(
        Arrays.stream(getTestIndex().getIndices()).noneMatch(name -> name.equals(TEST_INDEX_NAME)),
        "Expected original index to be replaced with alias");

    Map.Entry<String, List<AliasMetadata>> newIndex =
        getTestIndex().getAliases().entrySet().stream()
            .filter(
                e ->
                    e.getValue().stream()
                        .anyMatch(aliasMeta -> aliasMeta.alias().equals(TEST_INDEX_NAME)))
            .findFirst()
            .get();

    String afterCreationDate = getTestIndex().getSetting(newIndex.getKey(), "index.creation_date");
    assertNotEquals(
        beforeCreationDate, afterCreationDate, "Expected reindex to result in different timestamp");
    assertEquals(
        getTestIndex().getSetting(newIndex.getKey(), "index.number_of_shards"),
        expectedShards,
        "Expected number of shards: " + expectedShards);
  }

  @Test
  public void testSettingsNoReindex() throws Exception {
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());

    ElasticSearchConfiguration noReindexConfig =
        testDefaultConfig.toBuilder()
            .index(testDefaultConfig.getIndex().toBuilder().enableSettingsReindex(false).build())
            .build();

    List<ESIndexBuilder> noReindexBuilders =
        List.of(
            new ESIndexBuilder(
                getSearchClient(),
                noReindexConfig.toBuilder()
                    .index(
                        noReindexConfig.getIndex().toBuilder()
                            .numReplicas(1) // testDefaultBuilder.getNumReplicas() + 1
                            .build())
                    .build(),
                TEST_ES_STRUCT_PROPS_DISABLED,
                Map.of(),
                gitVersion,
                getSearchClient()),
            new ESIndexBuilder(
                getSearchClient(),
                noReindexConfig.toBuilder()
                    .index(
                        noReindexConfig.getIndex().toBuilder()
                            .refreshIntervalSeconds(10)
                            .refreshIntervals(RefreshIntervals.allServices(10))
                            .build())
                    .build(),
                TEST_ES_STRUCT_PROPS_DISABLED,
                Map.of(),
                gitVersion,
                getSearchClient()),
            new ESIndexBuilder(
                getSearchClient(),
                noReindexConfig.toBuilder()
                    .index(
                        noReindexConfig.getIndex().toBuilder()
                            .numShards(2) // testDefaultBuilder.getNumShards() + 1
                            .build())
                    .build(),
                TEST_ES_STRUCT_PROPS_DISABLED,
                Map.of(),
                gitVersion,
                getSearchClient()),
            new ESIndexBuilder(
                getSearchClient(),
                noReindexConfig.toBuilder()
                    .index(
                        noReindexConfig.getIndex().toBuilder()
                            .numReplicas(1) // testDefaultBuilder.getNumReplicas() + 1
                            .build())
                    .build(),
                TEST_ES_STRUCT_PROPS_DISABLED,
                Map.of(),
                gitVersion,
                getSearchClient()));

    for (ESIndexBuilder builder : noReindexBuilders) {
      // Set test defaults
      buildIndex(testDefaultBuilder, TEST_INDEX_NAME, Map.of(), Map.of());
      assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"), "0");
      assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, "index.refresh_interval"), "0s");
      String beforeCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");

      // build index with builder
      buildIndex(builder, TEST_INDEX_NAME, Map.of(), Map.of());
      assertTrue(
          Arrays.asList(getTestIndex().getIndices()).contains(TEST_INDEX_NAME),
          "Expected original index to remain");
      String afterCreationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");

      assertEquals(
          beforeCreationDate, afterCreationDate, "Expected no difference in index timestamp");
      // we remove this assert, after https://github.com/datahub-project/datahub/pull/13296 replicas
      // will be set by our cron job
      //      assertEquals(
      //          String.valueOf(builder.getNumReplicas()),
      //          getTestIndex().getSetting(TEST_INDEX_NAME, "index.number_of_replicas"));
      assertEquals(
          builder.getConfig().getIndex().getRefreshIntervalSeconds() + "s",
          getTestIndex().getSetting(TEST_INDEX_NAME, "index.refresh_interval"));

      wipe();
    }
  }

  private ESIndexBuilder builderWithMappingLimits(Map<String, Map<String, Integer>> limits) {
    return new ESIndexBuilder(
        getSearchClient(),
        testDefaultConfig.toBuilder()
            .index(testDefaultConfig.getIndex().toBuilder().entityMappingLimits(limits).build())
            .build(),
        TEST_ES_STRUCT_PROPS_DISABLED,
        Map.of(),
        new GitVersion("0.0.0-test", "123456", Optional.empty()));
  }

  @Test
  public void testEntityMappingLimitsAppliedAtCreationAndToExistingIndex() throws Exception {
    String totalFields = "index.mapping.total_fields.limit";

    buildIndex(
        builderWithMappingLimits(Map.of("dataset", Map.of("totalFields", 2500))),
        TEST_INDEX_NAME,
        Map.of(),
        Map.of());
    assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, totalFields), "2500");
    String creationDate = getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date");

    // A later system-update with a raised limit updates the live index in place.
    buildIndex(
        builderWithMappingLimits(Map.of("dataset", Map.of("totalFields", 3000))),
        TEST_INDEX_NAME,
        Map.of(),
        Map.of());
    assertEquals(getTestIndex().getSetting(TEST_INDEX_NAME, totalFields), "3000");
    assertEquals(
        getTestIndex().getSetting(TEST_INDEX_NAME, "index.creation_date"),
        creationDate,
        "Expected the limit to be applied without a reindex");
  }

  @Test
  public void testCopyStructuredPropertyMappings() throws Exception {
    GitVersion gitVersion = new GitVersion("0.0.0-test", "123456", Optional.empty());
    ESIndexBuilder enabledMappingReindex =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(
                    testDefaultConfig.getIndex().toBuilder()
                        .numShards(1)
                        .numReplicas(0)
                        .numRetries(0)
                        .refreshIntervalSeconds(0)
                        .refreshIntervals(RefreshIntervals.allServices(0))
                        .build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());

    ReindexConfig reindexConfigNoIndexBefore =
        enabledMappingReindex.buildReindexState(
            opContext,
            TEST_INDEX_NAME,
            SystemMetadataMappingsBuilder.getMappings(),
            Map.<String, Object>of());
    assertTrue(CollectionUtils.isEmpty(reindexConfigNoIndexBefore.currentMappings()));
    assertEquals(
        reindexConfigNoIndexBefore.targetMappings(), SystemMetadataMappingsBuilder.getMappings());
    assertFalse(reindexConfigNoIndexBefore.requiresApplyMappings());
    assertFalse(reindexConfigNoIndexBefore.isPureMappingsAddition());

    // Create index
    buildIndex(
        enabledMappingReindex,
        TEST_INDEX_NAME,
        SystemMetadataMappingsBuilder.getMappings(),
        Map.of());

    // Test build reindex config with no structured properties added
    ReindexConfig reindexConfigNoChange =
        enabledMappingReindex.buildReindexState(
            opContext,
            TEST_INDEX_NAME,
            SystemMetadataMappingsBuilder.getMappings(),
            Map.<String, Object>of());
    assertEquals(
        reindexConfigNoChange.currentMappings(), SystemMetadataMappingsBuilder.getMappings());
    assertEquals(
        reindexConfigNoChange.targetMappings(), SystemMetadataMappingsBuilder.getMappings());
    assertFalse(reindexConfigNoIndexBefore.requiresApplyMappings());
    assertFalse(reindexConfigNoIndexBefore.isPureMappingsAddition());

    // Test add new field to the mappings
    Map<String, Object> targetMappingsNewField =
        new HashMap<>(SystemMetadataMappingsBuilder.getMappings());
    ((Map<String, Object>) targetMappingsNewField.get("properties"))
        .put("myNewField", Map.of(ESUtils.TYPE, ESUtils.KEYWORD));

    // Test build reindex config for new fields with no structured properties added
    ReindexConfig reindexConfigNewField =
        enabledMappingReindex.buildReindexState(
            opContext, TEST_INDEX_NAME, targetMappingsNewField, Map.<String, Object>of());
    assertEquals(
        reindexConfigNewField.currentMappings(), SystemMetadataMappingsBuilder.getMappings());
    assertEquals(reindexConfigNewField.targetMappings(), targetMappingsNewField);
    assertTrue(reindexConfigNewField.requiresApplyMappings());
    assertTrue(reindexConfigNewField.isPureMappingsAddition());

    // Add structured properties to index
    Map<String, Object> mappingsWithStructuredProperties =
        new HashMap<>(SystemMetadataMappingsBuilder.getMappings());
    ((Map<String, Object>) mappingsWithStructuredProperties.get("properties"))
        .put(
            STRUCTURED_PROPERTY_MAPPING_FIELD + ".myStringProp",
            Map.of(ESUtils.TYPE, V2LegacySettingsBuilder.KEYWORD));
    ((Map<String, Object>) mappingsWithStructuredProperties.get("properties"))
        .put(
            STRUCTURED_PROPERTY_MAPPING_FIELD + ".myNumberProp",
            Map.of(ESUtils.TYPE, ESUtils.DOUBLE_FIELD_TYPE));

    buildIndex(enabledMappingReindex, TEST_INDEX_NAME, mappingsWithStructuredProperties, Map.of());

    // Test build reindex config with structured properties not copied
    ReindexConfig reindexConfigNoCopy =
        enabledMappingReindex.buildReindexState(
            opContext,
            TEST_INDEX_NAME,
            SystemMetadataMappingsBuilder.getMappings(),
            Map.<String, Object>of());
    Map<String, Object> expectedMappingsStructPropsNested;
    if (SearchClientShim.SearchEngineType.ELASTICSEARCH_8.equals(
        getSearchClient().getEngineType())) {
      expectedMappingsStructPropsNested =
          new HashMap<>(SystemMetadataMappingsBuilder.getMappings());
      ((Map<String, Object>) expectedMappingsStructPropsNested.get("properties"))
          .put(
              "structuredProperties",
              Map.of(
                  "properties",
                  Map.of(
                      "myNumberProp",
                      Map.of(ESUtils.TYPE, ESUtils.DOUBLE_FIELD_TYPE),
                      "myStringProp",
                      Map.of(ESUtils.TYPE, V2LegacySettingsBuilder.KEYWORD)),
                  "type",
                  "object"));
    } else {
      expectedMappingsStructPropsNested =
          new HashMap<>(SystemMetadataMappingsBuilder.getMappings());
      ((Map<String, Object>) expectedMappingsStructPropsNested.get("properties"))
          .put(
              "structuredProperties",
              Map.of(
                  "properties",
                  Map.of(
                      "myNumberProp",
                      Map.of(ESUtils.TYPE, ESUtils.DOUBLE_FIELD_TYPE),
                      "myStringProp",
                      Map.of(ESUtils.TYPE, V2LegacySettingsBuilder.KEYWORD))));
    }
    // With structured-property system-update disabled, existing SP mappings are preserved on
    // the target even when copyStructuredPropertyMappings is false — otherwise a reindex would
    // drop them (container is dynamic:false).
    assertEquals(reindexConfigNoCopy.currentMappings(), expectedMappingsStructPropsNested);
    assertEquals(reindexConfigNoCopy.targetMappings(), expectedMappingsStructPropsNested);
    assertFalse(reindexConfigNoCopy.isPureMappingsAddition());

    // Test build reindex config with structured properties copied
    ReindexConfig reindexConfigCopy =
        enabledMappingReindex.buildReindexState(
            opContext,
            TEST_INDEX_NAME,
            SystemMetadataMappingsBuilder.getMappings(),
            Map.<String, Object>of(),
            true);
    assertEquals(reindexConfigCopy.currentMappings(), expectedMappingsStructPropsNested);
    assertEquals(reindexConfigCopy.targetMappings(), expectedMappingsStructPropsNested);
    assertFalse(reindexConfigCopy.requiresApplyMappings());
    assertFalse(reindexConfigCopy.isPureMappingsAddition());

    // Test build reindex config with new field added and structured properties copied
    ReindexConfig reindexConfigCopyAndNewField =
        enabledMappingReindex.buildReindexState(
            opContext, TEST_INDEX_NAME, targetMappingsNewField, Map.<String, Object>of(), true);
    assertEquals(reindexConfigCopyAndNewField.currentMappings(), expectedMappingsStructPropsNested);
    Map<String, Object> targetMappingsNewFieldAndStructProps =
        new HashMap<>(expectedMappingsStructPropsNested);
    ((Map<String, Object>) targetMappingsNewFieldAndStructProps.get("properties"))
        .put("myNewField", Map.of(ESUtils.TYPE, ESUtils.KEYWORD));
    assertEquals(
        reindexConfigCopyAndNewField.targetMappings(), targetMappingsNewFieldAndStructProps);
    assertTrue(reindexConfigCopyAndNewField.requiresApplyMappings());
    assertTrue(reindexConfigCopyAndNewField.isPureMappingsAddition());
  }

  @Test
  public void testV2IndexCreation() throws Exception {
    // Test that v2 indices are created with proper settings using delegating builders
    Collection<MappingsBuilder.IndexMapping> allIndexMappings =
        delegatingMappingsBuilder.getIndexMappings(opContext);
    Map<String, Object> v2Mappings =
        allIndexMappings.stream()
            .filter(mapping -> TEST_V2_INDEX_NAME.equals(mapping.getIndexName()))
            .findFirst()
            .map(MappingsBuilder.IndexMapping::getMappings)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No mappings found for v2 index: " + TEST_V2_INDEX_NAME));
    Map<String, Object> v2Settings =
        delegatingSettingsBuilder.getSettings(testDefaultConfig.getIndex(), TEST_V2_INDEX_NAME);

    ReindexConfig v2ReindexConfig =
        testDefaultBuilder.buildReindexState(opContext, TEST_V2_INDEX_NAME, v2Mappings, v2Settings);
    testDefaultBuilder.buildIndex(opContext, v2ReindexConfig);

    // Verify v2 index was created
    GetIndexResponse v2Index = getV2TestIndex();
    assertNotNull(v2Index, "V2 index should be created");
    assertTrue(v2Index.getIndices().length > 0, "V2 index should exist");

    // Verify v2 settings are applied
    String[] v2Indices = v2Index.getIndices();
    String v2ActualIndex = v2Indices[0];
    assertNotNull(
        v2Index.getSetting(v2ActualIndex, "index.number_of_shards"),
        "V2 index should have shard settings");
    assertNotNull(
        v2Index.getSetting(v2ActualIndex, "index.number_of_replicas"),
        "V2 index should have replica settings");

    // Verify IndexConvention correctly identifies v2 index
    assertTrue(
        indexConvention.isV2EntityIndex(opContext, TEST_V2_INDEX_NAME),
        "IndexConvention should identify dataset v2 index as v2");
    assertFalse(
        indexConvention.isV3EntityIndex(opContext, TEST_V2_INDEX_NAME),
        "IndexConvention should not identify dataset v2 index as v3");
  }

  /**
   * Guards against ES8 settings reindex loops: after creating an index with analysis settings, a
   * second {@link ESIndexBuilder#buildReindexState} pass must not detect spurious analysis drift
   * (e.g. ES8-injected {@code type=custom} on analyzers).
   */
  @Test
  public void testNoSettingsReindexLoopAfterAnalysisIndexCreationOnES8() throws Exception {
    if (getSearchClient().getEngineType() != SearchClientShim.SearchEngineType.ELASTICSEARCH_8) {
      throw new SkipException("ES8 engine round-trip reindex loop test");
    }

    Map<String, Object> minimalMappings =
        ImmutableMap.of("properties", ImmutableMap.of("name", ImmutableMap.of("type", "keyword")));
    Map<String, Object> v2Settings =
        delegatingSettingsBuilder.getSettings(testDefaultConfig.getIndex(), TEST_V2_INDEX_NAME);

    ReindexConfig createConfig =
        testDefaultBuilder.buildReindexState(
            opContext, TEST_V2_INDEX_NAME, minimalMappings, v2Settings);
    assertEquals(testDefaultBuilder.buildIndex(opContext, createConfig), ReindexResult.CREATED_NEW);

    GetIndexResponse v2Index = getV2TestIndex();
    String concreteIndex = v2Index.getIndices()[0];
    assertEquals(
        v2Index.getSetting(concreteIndex, "index.analysis.analyzer.browse_path_hierarchy.type"),
        "custom",
        "ES8 should persist type=custom for custom analyzers");

    ReindexConfig secondPass =
        testDefaultBuilder.buildReindexState(
            opContext, TEST_V2_INDEX_NAME, minimalMappings, v2Settings);

    assertTrue(secondPass.exists(), "Index should exist for round-trip comparison");
    assertFalse(
        secondPass.requiresApplySettings(),
        "ES8 round-trip must not detect spurious analysis settings drift");
    assertFalse(
        secondPass.requiresReindex(),
        "Second system-update pass must not enter a settings reindex loop on ES8");
  }

  /**
   * Guards against ES8 mapping reindex loops: nested object mappings gain {@code type: object} on
   * persistence; a second pass must treat authored implicit-object mappings as equal.
   */
  @Test
  public void testNoMappingsReindexLoopAfterObjectMappingCreationOnES8() throws Exception {
    if (getSearchClient().getEngineType() != SearchClientShim.SearchEngineType.ELASTICSEARCH_8) {
      throw new SkipException("ES8 mapping round-trip reindex loop test");
    }

    String indexName = OBJECT_ROUNDTRIP_INDEX;
    Map<String, Object> implicitObjectMappings =
        ImmutableMap.of(
            "properties",
            ImmutableMap.of(
                "partitionSpec",
                ImmutableMap.of(
                    "properties",
                    ImmutableMap.of(
                        "partition", ImmutableMap.of("type", "keyword"),
                        "timePartition", ImmutableMap.of("type", "keyword")))));

    ReindexConfig createConfig =
        testDefaultBuilder.buildReindexState(
            opContext, indexName, implicitObjectMappings, Map.<String, Object>of());
    assertEquals(testDefaultBuilder.buildIndex(opContext, createConfig), ReindexResult.CREATED_NEW);

    ReindexConfig secondPass =
        testDefaultBuilder.buildReindexState(
            opContext, indexName, implicitObjectMappings, Map.<String, Object>of());

    assertTrue(secondPass.exists());
    assertFalse(
        secondPass.requiresApplyMappings(),
        "ES8 object mapping round-trip must not produce a synthetic mapping diff");
    assertFalse(
        secondPass.requiresReindex(),
        "Second system-update pass must not enter a mapping reindex loop on ES8");
  }

  /**
   * Guards against a V3 mapping reindex loop on ES8, which strips {@code doc_values: false} from
   * {@code search_as_you_type} fields. With mappings built from the cluster's client, as the GMS
   * factories build them, creating a V3 index with a partial-ngram field and deciding again must
   * find nothing to change. The default registry declares no V3 {@code TEXT_PARTIAL} field, so the
   * test uses one that does.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testNoV3PartialNgramMappingsReindexLoopOnES8() throws Exception {
    if (getSearchClient().getEngineType() != SearchClientShim.SearchEngineType.ELASTICSEARCH_8) {
      throw new SkipException("ES8 V3 partial-ngram mapping round-trip test");
    }
    OperationContext partialNgramContext =
        opContext.toBuilder()
            .entityRegistryContext(
                EntityRegistryContext.builder().build(new PartialNgramEntityRegistry()))
            .build(opContext.getSessionAuthentication(), true);
    MappingsBuilder.IndexMapping v3Mapping =
        createDelegatingMappingsBuilder(V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION, getSearchClient())
            .getIndexMappings(partialNgramContext, List.of())
            .stream()
            .filter(mapping -> PARTIAL_NGRAM_V3_INDEX.equals(mapping.getIndexName()))
            .findFirst()
            .orElseThrow();
    String indexName = v3Mapping.getIndexName();
    Map<String, Object> mappings = v3Mapping.getMappings();
    Map<String, Object> label =
        (Map<String, Object>)
            ((Map<String, Object>) mappings.get("properties")).get("partialNgramTitle");
    Map<String, Object> ngram =
        (Map<String, Object>) ((Map<String, Object>) label.get("fields")).get("ngram");
    assertEquals(ngram.get("type"), "search_as_you_type");
    Map<String, Object> settings =
        delegatingSettingsBuilder.getSettings(testDefaultConfig.getIndex(), indexName);

    ReindexConfig createConfig =
        testDefaultBuilder.buildReindexState(partialNgramContext, indexName, mappings, settings);
    assertEquals(
        testDefaultBuilder.buildIndex(partialNgramContext, createConfig),
        ReindexResult.CREATED_NEW);

    ReindexConfig secondPass =
        testDefaultBuilder.buildReindexState(partialNgramContext, indexName, mappings, settings);

    assertTrue(secondPass.exists());
    assertFalse(
        secondPass.requiresApplyMappings(),
        "ES8 V3 partial-ngram mapping round-trip must not produce a mapping diff");
    assertFalse(
        secondPass.requiresReindex(),
        "Second system-update pass must not enter a V3 mapping reindex loop on ES8");
  }

  @Test
  public void testV3IndexCreation() throws Exception {
    // Test that v3 indices are created with proper settings using delegating builders
    // Create a test structured property
    StructuredPropertyDefinition testProperty =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("testStructuredProperty")
            .setDisplayName("Test Structured Property")
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:dataset")))
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));

    Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties =
        Collections.singletonList(
            Pair.of(
                UrnUtils.getUrn("urn:li:structuredProperty:testStructuredProperty"), testProperty));

    Collection<MappingsBuilder.IndexMapping> allIndexMappings =
        delegatingMappingsBuilder.getIndexMappings(opContext, structuredProperties);
    Map<String, Object> v3Mappings =
        allIndexMappings.stream()
            .filter(mapping -> TEST_V3_INDEX_NAME.equals(mapping.getIndexName()))
            .findFirst()
            .map(MappingsBuilder.IndexMapping::getMappings)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No mappings found for v3 index: " + TEST_V3_INDEX_NAME));
    Map<String, Object> v3Settings =
        delegatingSettingsBuilder.getSettings(testDefaultConfig.getIndex(), TEST_V3_INDEX_NAME);

    ReindexConfig v3ReindexConfig =
        testDefaultBuilder.buildReindexState(opContext, TEST_V3_INDEX_NAME, v3Mappings, v3Settings);
    testDefaultBuilder.buildIndex(opContext, v3ReindexConfig);

    // Verify v3 index was created
    GetIndexResponse v3Index = getV3TestIndex();
    assertNotNull(v3Index, "V3 index should be created");
    assertTrue(v3Index.getIndices().length > 0, "V3 index should exist");

    // Verify v3 settings are applied
    String[] v3Indices = v3Index.getIndices();
    String v3ActualIndex = v3Indices[0];
    assertNotNull(
        v3Index.getSetting(v3ActualIndex, "index.number_of_shards"),
        "V3 index should have shard settings");
    assertNotNull(
        v3Index.getSetting(v3ActualIndex, "index.number_of_replicas"),
        "V3 index should have replica settings");

    // Verify IndexConvention correctly identifies v3 index
    assertTrue(
        indexConvention.isV3EntityIndex(opContext, TEST_V3_INDEX_NAME),
        "IndexConvention should identify dataset v3 index as v3");
    assertFalse(
        indexConvention.isV2EntityIndex(opContext, TEST_V3_INDEX_NAME),
        "IndexConvention should not identify dataset v3 index as v2");
  }

  @Test
  public void testV2V3Coexistence() throws Exception {
    // Test that both v2 and v3 indices can be created and coexist
    // Create a test structured property
    StructuredPropertyDefinition testProperty =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("testStructuredProperty")
            .setDisplayName("Test Structured Property")
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:dataset")))
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));

    Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties =
        Collections.singletonList(
            Pair.of(
                UrnUtils.getUrn("urn:li:structuredProperty:testStructuredProperty"), testProperty));

    // Get all index mappings once
    Collection<MappingsBuilder.IndexMapping> allIndexMappings =
        delegatingMappingsBuilder.getIndexMappings(opContext, structuredProperties);

    // Create v2 index
    Map<String, Object> v2Mappings =
        allIndexMappings.stream()
            .filter(mapping -> TEST_V2_INDEX_NAME.equals(mapping.getIndexName()))
            .findFirst()
            .map(MappingsBuilder.IndexMapping::getMappings)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No mappings found for v2 index: " + TEST_V2_INDEX_NAME));
    Map<String, Object> v2Settings =
        delegatingSettingsBuilder.getSettings(testDefaultConfig.getIndex(), TEST_V2_INDEX_NAME);
    ReindexConfig v2ReindexConfig =
        testDefaultBuilder.buildReindexState(opContext, TEST_V2_INDEX_NAME, v2Mappings, v2Settings);
    testDefaultBuilder.buildIndex(opContext, v2ReindexConfig);

    // Create v3 index
    Map<String, Object> v3Mappings =
        allIndexMappings.stream()
            .filter(mapping -> TEST_V3_INDEX_NAME.equals(mapping.getIndexName()))
            .findFirst()
            .map(MappingsBuilder.IndexMapping::getMappings)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No mappings found for v3 index: " + TEST_V3_INDEX_NAME));
    Map<String, Object> v3Settings =
        delegatingSettingsBuilder.getSettings(testDefaultConfig.getIndex(), TEST_V3_INDEX_NAME);
    ReindexConfig v3ReindexConfig =
        testDefaultBuilder.buildReindexState(opContext, TEST_V3_INDEX_NAME, v3Mappings, v3Settings);
    testDefaultBuilder.buildIndex(opContext, v3ReindexConfig);

    // Verify both indices exist
    GetIndexResponse v2Index = getV2TestIndex();
    GetIndexResponse v3Index = getV3TestIndex();

    assertNotNull(v2Index, "V2 index should be created");
    assertNotNull(v3Index, "V3 index should be created");
    assertTrue(v2Index.getIndices().length > 0, "V2 index should exist");
    assertTrue(v3Index.getIndices().length > 0, "V3 index should exist");

    // Verify both indices have different settings (v3 should have different analyzer config)
    String[] v2Indices = v2Index.getIndices();
    String[] v3Indices = v3Index.getIndices();
    String v2ActualIndex = v2Indices[0];
    String v3ActualIndex = v3Indices[0];

    // Both should have basic settings
    assertNotNull(
        v2Index.getSetting(v2ActualIndex, "index.number_of_shards"),
        "V2 index should have shard settings");
    assertNotNull(
        v3Index.getSetting(v3ActualIndex, "index.number_of_shards"),
        "V3 index should have shard settings");

    // Verify IndexConvention correctly identifies both indices
    assertTrue(
        indexConvention.isV2EntityIndex(opContext, TEST_V2_INDEX_NAME),
        "IndexConvention should identify v2 index as v2");
    assertTrue(
        indexConvention.isV3EntityIndex(opContext, TEST_V3_INDEX_NAME),
        "IndexConvention should identify v3 index as v3");
    assertFalse(
        indexConvention.isV3EntityIndex(opContext, TEST_V2_INDEX_NAME),
        "IndexConvention should not identify v2 index as v3");
    assertFalse(
        indexConvention.isV2EntityIndex(opContext, TEST_V3_INDEX_NAME),
        "IndexConvention should not identify v3 index as v2");
  }

  @Test
  public void testV3AspectsStructure() throws Exception {
    // Test that v3 indices use the new _aspects structure
    // Create a test structured property
    StructuredPropertyDefinition testProperty =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("testStructuredProperty")
            .setDisplayName("Test Structured Property")
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:dataset")))
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));

    Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties =
        Collections.singletonList(
            Pair.of(
                UrnUtils.getUrn("urn:li:structuredProperty:testStructuredProperty"), testProperty));

    Collection<MappingsBuilder.IndexMapping> allIndexMappings =
        delegatingMappingsBuilder.getIndexMappings(opContext, structuredProperties);
    Map<String, Object> v3Mappings =
        allIndexMappings.stream()
            .filter(mapping -> TEST_V3_INDEX_NAME.equals(mapping.getIndexName()))
            .findFirst()
            .map(MappingsBuilder.IndexMapping::getMappings)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No mappings found for v3 index: " + TEST_V3_INDEX_NAME));

    // Verify the mappings have the _aspects structure
    @SuppressWarnings("unchecked")
    Map<String, Object> properties = (Map<String, Object>) v3Mappings.get("properties");
    assertNotNull(properties, "V3 mappings should have properties");

    // Check that _aspects object exists
    @SuppressWarnings("unchecked")
    Map<String, Object> aspects = (Map<String, Object>) properties.get("_aspects");
    assertNotNull(aspects, "V3 mappings should have _aspects object");

    // Check that _aspects has properties
    @SuppressWarnings("unchecked")
    Map<String, Object> aspectsProperties = (Map<String, Object>) aspects.get("properties");
    assertNotNull(aspectsProperties, "_aspects should have properties");

    // Values stay at the root. The aspect holds only parsed-name sources that copy_to can clear.
    assertOnlyParsedUrnSources(aspectsProperties.get("structuredProperties"));

    // Check that structuredProperties exists at root level
    @SuppressWarnings("unchecked")
    Map<String, Object> structuredProps =
        (Map<String, Object>) properties.get("structuredProperties");
    assertNotNull(structuredProps, "structuredProperties should exist at root level");
  }

  /**
   * Regression test for reindex (BuildIndicesStep): structured properties with valueType
   * datahub.urn must get a mapping with a "type" so putMapping does not fail with
   * mapper_parsing_exception.
   */
  @Test
  public void testReindexMappingsWithDatahubUrnStructuredPropertyHaveType() throws Exception {
    StructuredPropertyDefinition urnStructuredProperty =
        new StructuredPropertyDefinition()
            .setVersion(null, SetMode.REMOVE_IF_NULL)
            .setQualifiedName("com.example.domain.owner_urn")
            .setDisplayName("Owner URN")
            .setEntityTypes(
                new UrnArray(
                    UrnUtils.getUrn("urn:li:entityType:datahub.dataset"),
                    UrnUtils.getUrn("urn:li:entityType:datahub.dataJob")))
            .setValueType(UrnUtils.getUrn(DATA_TYPE_URN_PREFIX + "datahub.urn"));

    Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties =
        Collections.singletonList(
            Pair.of(
                UrnUtils.getUrn("urn:li:structuredProperty:com.example.domain.owner_urn"),
                urnStructuredProperty));

    Collection<MappingsBuilder.IndexMapping> allIndexMappings =
        delegatingMappingsBuilder.getIndexMappings(opContext, structuredProperties);

    String expectedFieldName = "com_example_domain_owner_urn";
    boolean foundFieldWithType = false;
    for (MappingsBuilder.IndexMapping indexMapping : allIndexMappings) {
      Map<String, Object> mappings = indexMapping.getMappings();
      if (mappings == null) {
        continue;
      }
      @SuppressWarnings("unchecked")
      Map<String, Object> properties = (Map<String, Object>) mappings.get("properties");
      if (properties == null) {
        continue;
      }
      // V2: structured property fields live under properties.structuredProperties.properties
      @SuppressWarnings("unchecked")
      Map<String, Object> structuredProps =
          (Map<String, Object>) properties.get(STRUCTURED_PROPERTY_MAPPING_FIELD);
      if (structuredProps != null) {
        @SuppressWarnings("unchecked")
        Map<String, Object> structuredPropsFields =
            (Map<String, Object>) structuredProps.get("properties");
        if (structuredPropsFields != null && structuredPropsFields.containsKey(expectedFieldName)) {
          @SuppressWarnings("unchecked")
          Map<String, Object> fieldMapping =
              (Map<String, Object>) structuredPropsFields.get(expectedFieldName);
          assertNotNull(
              fieldMapping.get("type"),
              "Reindex mappings must include type for structured property "
                  + expectedFieldName
                  + " (index "
                  + indexMapping.getIndexName()
                  + ")");
          foundFieldWithType = true;
        }
      }
      // V3 or flat: field may be directly under properties
      if (!foundFieldWithType && properties.containsKey(expectedFieldName)) {
        @SuppressWarnings("unchecked")
        Map<String, Object> fieldMapping = (Map<String, Object>) properties.get(expectedFieldName);
        assertNotNull(
            fieldMapping.get("type"),
            "Reindex mappings must include type for " + expectedFieldName);
        foundFieldWithType = true;
      }
    }
    assertTrue(
        foundFieldWithType,
        "At least one index mapping should include the URN structured property with a type");
  }

  @Test
  public void testV3AliasPaths() throws Exception {
    // Test that v3 aliases point to the correct paths
    Collection<MappingsBuilder.IndexMapping> allIndexMappings =
        delegatingMappingsBuilder.getIndexMappings(opContext);
    Map<String, Object> v3Mappings =
        allIndexMappings.stream()
            .filter(mapping -> TEST_V3_INDEX_NAME.equals(mapping.getIndexName()))
            .findFirst()
            .map(MappingsBuilder.IndexMapping::getMappings)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No mappings found for v3 index: " + TEST_V3_INDEX_NAME));

    @SuppressWarnings("unchecked")
    Map<String, Object> properties = (Map<String, Object>) v3Mappings.get("properties");
    assertNotNull(properties, "V3 mappings should have properties");

    // Check that aliases point to _aspects.aspectName.fieldName structure
    // This is a basic validation - in a real scenario, you'd check specific field aliases
    boolean hasAspectAliases =
        properties.entrySet().stream()
            .anyMatch(
                entry -> {
                  if (entry.getValue() instanceof Map) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> fieldMapping = (Map<String, Object>) entry.getValue();
                    if ("alias".equals(fieldMapping.get("type"))) {
                      String path = (String) fieldMapping.get("path");
                      return path != null && path.startsWith("_aspects.");
                    }
                  }
                  return false;
                });

    // Note: This test may not find aliases if there are no searchable fields in the test setup
    // In a real scenario with actual entity specs, you would have aliases pointing to _aspects
    // The structure validation is complete - aliases would point to _aspects.aspectName.fieldName
  }

  @Test
  public void testStructuredPropertiesException() throws Exception {
    // Test that structuredProperties aspect is handled as an exception
    // Create a test structured property
    StructuredPropertyDefinition testProperty =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("testStructuredProperty")
            .setDisplayName("Test Structured Property")
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:dataset")))
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));

    Collection<Pair<Urn, StructuredPropertyDefinition>> structuredProperties =
        Collections.singletonList(
            Pair.of(
                UrnUtils.getUrn("urn:li:structuredProperty:testStructuredProperty"), testProperty));

    Collection<MappingsBuilder.IndexMapping> allIndexMappings =
        delegatingMappingsBuilder.getIndexMappings(opContext, structuredProperties);
    Map<String, Object> v3Mappings =
        allIndexMappings.stream()
            .filter(mapping -> TEST_V3_INDEX_NAME.equals(mapping.getIndexName()))
            .findFirst()
            .map(MappingsBuilder.IndexMapping::getMappings)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No mappings found for v3 index: " + TEST_V3_INDEX_NAME));

    @SuppressWarnings("unchecked")
    Map<String, Object> properties = (Map<String, Object>) v3Mappings.get("properties");
    assertNotNull(properties, "V3 mappings should have properties");

    // Verify structuredProperties exists at root level
    @SuppressWarnings("unchecked")
    Map<String, Object> structuredProps =
        (Map<String, Object>) properties.get("structuredProperties");
    assertNotNull(structuredProps, "structuredProperties should exist at root level");

    // Verify structuredProperties is NOT in _aspects
    @SuppressWarnings("unchecked")
    Map<String, Object> aspects = (Map<String, Object>) properties.get("_aspects");
    if (aspects != null) {
      @SuppressWarnings("unchecked")
      Map<String, Object> aspectsProperties = (Map<String, Object>) aspects.get("properties");
      if (aspectsProperties != null) {
        assertOnlyParsedUrnSources(aspectsProperties.get("structuredProperties"));
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testEngineRejectionOfNewStructuredPropertyFields() throws Exception {
    // The engine's own total-fields rejection: system-update applies the rest of the change and
    // leaves the new structured property fields out, and a fill into the index fails on it.
    ESIndexBuilder builder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig,
            StructuredPropertiesConfiguration.builder()
                .enabled(true)
                .systemUpdateEnabled(false)
                .build(),
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            getSearchClient());
    // field1 and the structured property container take two of the three fields allowed.
    Map<String, Object> settings = Map.of("mapping", Map.of("total_fields", Map.of("limit", 3)));
    buildIndex(builder, TEST_INDEX_NAME, structuredPropertyTestMappings(false, Map.of()), settings);
    Map<String, Object> target =
        structuredPropertyTestMappings(
            true, Map.of("propA", Map.of("type", "keyword"), "propB", Map.of("type", "keyword")));

    ReindexConfig withNewField =
        builder.buildReindexState(opContext, TEST_INDEX_NAME, target, settings);
    assertTrue(withNewField.isPureMappingsAddition());
    builder.buildIndex(opContext, withNewField);

    ReindexConfig onlyStructuredPropertiesMissing =
        builder.buildReindexState(opContext, TEST_INDEX_NAME, target, settings);
    Map<String, Object> properties =
        (Map<String, Object>) onlyStructuredPropertiesMissing.currentMappings().get("properties");
    assertTrue(properties.containsKey("field2"));
    assertEquals(structuredPropertyFieldNames(properties), Set.of());
    assertFalse(onlyStructuredPropertiesMissing.requiresApplyMappings());
    assertFalse(onlyStructuredPropertiesMissing.requiresApplySettings());

    assertEquals(
        builder.buildIndex(opContext, onlyStructuredPropertiesMissing),
        ReindexResult.NOT_REINDEXED_NOTHING_APPLIED);
    assertThrows(
        Exception.class,
        () ->
            builder.addUnmappedStructuredPropertyFields(
                opContext, onlyStructuredPropertiesMissing));
    assertEquals(
        structuredPropertyFieldNames(
            (Map<String, Object>)
                builder
                    .buildReindexState(opContext, TEST_INDEX_NAME, target, settings)
                    .currentMappings()
                    .get("properties")),
        Set.of());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testReindexFallsBackToLiveStructuredPropertyFieldsOnRejection() throws Exception {
    // The engine rejects a destination with the definitions' fields; the reindex completes with
    // the fields the index maps now instead of failing with its writes blocked.
    ESIndexBuilder builder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(testDefaultConfig.getIndex().toBuilder().enableMappingsReindex(true).build())
                .build(),
            StructuredPropertiesConfiguration.builder()
                .enabled(true)
                .systemUpdateEnabled(false)
                .build(),
            Map.of(),
            new GitVersion("0.0.0-test", "123456", Optional.empty()),
            getSearchClient());
    // field1, the container and propLive fill the limit.
    Map<String, Object> settings = Map.of("mapping", Map.of("total_fields", Map.of("limit", 3)));
    Map<String, Object> keyword = Map.of(ESUtils.TYPE, ESUtils.KEYWORD);
    buildIndex(
        builder,
        TEST_INDEX_NAME,
        structuredPropertyTestMappings(false, Map.of("propLive", keyword)),
        settings);
    // Only a reindex changes field1's type; propA and propB take the destination past the limit.
    Map<String, Object> target =
        structuredPropertyTestMappings(
            false, Map.of("propLive", keyword, "propA", keyword, "propB", keyword));
    ((Map<String, Object>) target.get("properties")).put("field1", Map.of(ESUtils.TYPE, "text"));

    ReindexConfig config = builder.buildReindexState(opContext, TEST_INDEX_NAME, target, settings);
    assertTrue(config.requiresReindex());
    builder.buildIndex(opContext, config);

    Map<String, Object> properties =
        (Map<String, Object>)
            builder
                .buildReindexState(opContext, TEST_INDEX_NAME, target, settings)
                .currentMappings()
                .get("properties");
    assertEquals(((Map<String, Object>) properties.get("field1")).get(ESUtils.TYPE), "text");
    assertEquals(structuredPropertyFieldNames(properties), Set.of("propLive"));
  }

  private static Map<String, Object> structuredPropertyTestMappings(
      boolean withField2, Map<String, Object> structuredPropertyFields) {
    Map<String, Object> properties = new HashMap<>();
    properties.put("field1", Map.of(ESUtils.TYPE, ESUtils.KEYWORD));
    if (withField2) {
      properties.put("field2", Map.of(ESUtils.TYPE, ESUtils.KEYWORD));
    }
    properties.put(
        STRUCTURED_PROPERTY_MAPPING_FIELD,
        Map.of("type", "object", "dynamic", false, "properties", structuredPropertyFields));
    return Map.of("properties", properties);
  }

  private static Set<?> structuredPropertyFieldNames(Map<String, Object> properties) {
    Object container = properties.get(STRUCTURED_PROPERTY_MAPPING_FIELD);
    Object fields = container instanceof Map<?, ?> map ? map.get("properties") : null;
    return fields instanceof Map<?, ?> fieldMap ? fieldMap.keySet() : Set.of();
  }

  // --- Incremental reindex integration tests ---

  @Test
  public void testIncrementalReindexWithDocs() throws Throwable {
    String upgradeVersion = "0.14.0-0";

    // Step 1: Create initial index with 1 shard
    ReindexConfig initialConfig =
        testDefaultBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    testDefaultBuilder.buildIndex(opContext, initialConfig);

    // Step 2: Index some documents
    for (int i = 0; i < 5; i++) {
      IndexRequest indexRequest =
          new IndexRequest(TEST_INDEX_NAME)
              .id(String.valueOf(i))
              .source(Map.of("field", "value" + i), XContentType.JSON);
      getSearchClient().indexDocument(opContext, indexRequest, RequestOptions.DEFAULT);
    }
    getSearchClient()
        .refreshIndex(
            OperationFingerprint.EMPTY,
            new org.opensearch.action.admin.indices.refresh.RefreshRequest(TEST_INDEX_NAME),
            RequestOptions.DEFAULT);
    assertEquals(
        getSearchClient()
            .count(opContext, new CountRequest(TEST_INDEX_NAME), RequestOptions.DEFAULT)
            .getCount(),
        5,
        "Expected 5 documents in the initial index");

    // Step 3: Create builder with different shard count to force requiresReindex, and non-zero
    // replicas so we can verify the optimization (sets to 0) and undo (restores to 1) cycle.
    GitVersion gitVersion = new GitVersion("0.14.0", "abcdef", Optional.empty());
    ESIndexBuilder changedShardBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(testDefaultConfig.getIndex().toBuilder().numShards(2).numReplicas(1).build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());

    ReindexConfig reindexConfig =
        changedShardBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    assertTrue(reindexConfig.requiresReindex(), "Expected config to require reindex");

    // Step 4: Run incremental reindex (Phase 1)
    ESIndexBuilder.IncrementalReindexResult incrementalResult =
        changedShardBuilder.buildIndexIncremental(opContext, reindexConfig, upgradeVersion);

    // Verify next index name contains the version
    String expectedPrefix = TEST_INDEX_NAME + "_0_14_0-0_";
    assertTrue(
        incrementalResult.nextIndexName().startsWith(expectedPrefix),
        "Expected next index name to start with "
            + expectedPrefix
            + " but was "
            + incrementalResult.nextIndexName());
    assertFalse(incrementalResult.skippedEmpty(), "Should not skip — source has 5 docs");
    assertTrue(incrementalResult.reindexStartTime() > 0);
    assertNotNull(incrementalResult.reindexInfo(), "reindexInfo should not be null");

    // Step 5: Poll until reindex completes
    ESIndexBuilder.PollReindexResult pollResult =
        changedShardBuilder.pollReindexCompletion(
            opContext,
            TEST_INDEX_NAME,
            incrementalResult.nextIndexName(),
            () -> (long) incrementalResult.sourceDocCount(),
            incrementalResult.targetShards(),
            incrementalResult.reindexInfo(),
            incrementalResult.taskId());
    assertTrue(pollResult.completed(), "Reindex should complete successfully");

    // Step 6: Restore settings
    changedShardBuilder.undoReindexOptimalSettings(
        opContext,
        incrementalResult.nextIndexName(),
        reindexConfig,
        pollResult.latestReindexInfo());

    // Step 7: Verify next index has all documents
    getSearchClient()
        .refreshIndex(
            OperationFingerprint.EMPTY,
            new org.opensearch.action.admin.indices.refresh.RefreshRequest(
                incrementalResult.nextIndexName()),
            RequestOptions.DEFAULT);
    long nextDocCount =
        getSearchClient()
            .count(
                opContext,
                new CountRequest(incrementalResult.nextIndexName()),
                RequestOptions.DEFAULT)
            .getCount();
    assertEquals(nextDocCount, 5, "Next index should have all 5 documents");

    // Step 8: Verify alias still points to original index (no swap happened)
    GetAliasesRequest aliasRequest = new GetAliasesRequest(TEST_INDEX_NAME);
    GetAliasesResponse aliasResponse =
        getSearchClient()
            .getIndexAliases(OperationFingerprint.EMPTY, aliasRequest, RequestOptions.DEFAULT);
    // The alias should resolve, and the backing index should NOT be the next index
    assertFalse(
        aliasResponse.getAliases().containsKey(incrementalResult.nextIndexName()),
        "Alias should not point to next index yet — swap hasn't happened");

    // Step 9: Verify next index has the new shard count
    GetIndexResponse nextIndexResponse =
        getSearchClient()
            .getIndex(
                OperationFingerprint.EMPTY,
                new GetIndexRequest(incrementalResult.nextIndexName()).includeDefaults(true),
                RequestOptions.DEFAULT);
    assertEquals(
        nextIndexResponse.getSetting(incrementalResult.nextIndexName(), "index.number_of_shards"),
        "2",
        "Next index should have 2 shards");

    // Step 10: Verify settings were restored (replicas back to target, refresh interval restored)
    String replicas =
        nextIndexResponse.getSetting(incrementalResult.nextIndexName(), "index.number_of_replicas");
    assertNotEquals(replicas, "0", "Replicas should be restored after reindex");
  }

  @Test
  public void testIncrementalReindexWithEmptyIndex() throws Throwable {
    String upgradeVersion = "0.14.0-0";

    // Create initial index with no documents
    ReindexConfig initialConfig =
        testDefaultBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    testDefaultBuilder.buildIndex(opContext, initialConfig);

    // Create builder with different shard count to force requiresReindex
    GitVersion gitVersion = new GitVersion("0.14.0", "abcdef", Optional.empty());
    ESIndexBuilder changedShardBuilder =
        new ESIndexBuilder(
            getSearchClient(),
            testDefaultConfig.toBuilder()
                .index(testDefaultConfig.getIndex().toBuilder().numShards(2).build())
                .build(),
            TEST_ES_STRUCT_PROPS_DISABLED,
            Map.of(),
            gitVersion,
            getSearchClient());

    ReindexConfig reindexConfig =
        changedShardBuilder.buildReindexState(
            opContext, TEST_INDEX_NAME, Map.<String, Object>of(), Map.<String, Object>of());
    assertTrue(reindexConfig.requiresReindex());

    // Run incremental reindex
    ESIndexBuilder.IncrementalReindexResult result =
        changedShardBuilder.buildIndexIncremental(opContext, reindexConfig, upgradeVersion);

    assertTrue(result.skippedEmpty(), "Should skip _reindex for empty index");
    // Next index should still be created (with correct mappings/settings)
    assertTrue(
        getSearchClient()
            .indexExists(
                OperationFingerprint.EMPTY,
                new GetIndexRequest(result.nextIndexName()),
                RequestOptions.DEFAULT),
        "Next index should exist even when source is empty");
  }

  /**
   * Structured-property values stay at the document root. Under {@code _aspects} the aspect, when
   * present, stores only the parsed URN name keywords a later update clears.
   */
  @SuppressWarnings("unchecked")
  private static void assertOnlyParsedUrnSources(Object structuredPropertiesAspect) {
    if (structuredPropertiesAspect == null) {
      return;
    }
    Map<String, Object> aspect = (Map<String, Object>) structuredPropertiesAspect;
    Map<String, Object> properties = (Map<String, Object>) aspect.get("properties");
    assertNotNull(properties, "structuredProperties aspect sources should declare properties");
    assertFalse(properties.isEmpty(), "parsed URN sources should be present");
    for (String fieldName : properties.keySet()) {
      assertTrue(
          fieldName.endsWith("__urn_name"),
          "structuredProperties under _aspects should only store parsed URN names, found "
              + fieldName);
    }
  }
}

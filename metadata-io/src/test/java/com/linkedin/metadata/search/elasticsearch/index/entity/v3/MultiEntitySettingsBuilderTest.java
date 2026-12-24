package com.linkedin.metadata.search.elasticsearch.index.entity.v3;

import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.ModelEmbeddingConfig;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim.SearchEngineType;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Tests for MultiEntitySettingsBuilder with EntityIndexConfiguration. */
public class MultiEntitySettingsBuilderTest {

  private EntityIndexConfiguration entityIndexConfiguration;
  private EntityIndexVersionConfiguration v3Config;

  @BeforeMethod
  public void setUp() {
    // Create mock EntityIndexConfiguration
    entityIndexConfiguration = mock(EntityIndexConfiguration.class);
    v3Config = mock(EntityIndexVersionConfiguration.class);
    when(entityIndexConfiguration.getV3()).thenReturn(v3Config);
    when(v3Config.getMaxFieldsLimit()).thenReturn(null);
  }

  @Test
  public void testConstructorWithEmptyAnalyzerConfig() throws IOException {
    // Test constructor with empty analyzer configuration
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    IndexConvention indexConvention = mock(IndexConvention.class);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);

    assertNotNull(builder, "MultiEntitySettingsBuilder should be created successfully");
    assertNotNull(builder.settings, "Settings should be initialized");
    assertTrue(builder.settings.isEmpty(), "Settings should be empty when no analyzer config");
  }

  @Test(expectedExceptions = NullPointerException.class)
  public void testConstructorWithNullAnalyzerConfig() throws IOException {
    // Test constructor with null analyzer configuration - should throw NullPointerException
    when(v3Config.getAnalyzerConfig()).thenReturn(null);

    IndexConvention indexConvention = mock(IndexConvention.class);
    new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
  }

  @Test
  public void testConstructorWithWhitespaceAnalyzerConfig() throws IOException {
    // Test constructor with whitespace-only analyzer configuration
    when(v3Config.getAnalyzerConfig()).thenReturn("   ");

    IndexConvention indexConvention = mock(IndexConvention.class);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);

    assertNotNull(builder, "MultiEntitySettingsBuilder should be created successfully");
    assertNotNull(builder.settings, "Settings should be initialized");
    assertTrue(
        builder.settings.isEmpty(), "Settings should be empty when analyzer config is whitespace");
  }

  @Test
  public void testConstructorWithDefaultAnalyzerConfig() throws IOException {
    // Test constructor with default analyzer configuration
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");

    IndexConvention indexConvention = mock(IndexConvention.class);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);

    assertNotNull(builder, "MultiEntitySettingsBuilder should be created successfully");
    assertNotNull(builder.settings, "Settings should be initialized");
    assertTrue(builder.settings.containsKey("analysis"), "Should contain analysis configuration");
  }

  @Test(expectedExceptions = IOException.class)
  public void testConstructorWithInvalidAnalyzerConfig() throws IOException {
    // Test constructor with invalid analyzer configuration path
    when(v3Config.getAnalyzerConfig()).thenReturn("non_existent_file.yaml");

    IndexConvention indexConvention = mock(IndexConvention.class);
    new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
  }

  @Test
  public void testConstructorWithNullEntityIndexConfiguration() {
    // Test constructor with null EntityIndexConfiguration
    try {
      IndexConvention indexConvention = mock(IndexConvention.class);
      new MultiEntitySettingsBuilder(null, indexConvention);
      fail("Constructor should not accept null EntityIndexConfiguration");
    } catch (Exception e) {
      // Expected behavior - should throw exception for null configuration
      assertTrue(
          e instanceof NullPointerException || e instanceof IllegalArgumentException,
          "Should throw appropriate exception for null configuration");
    }
  }

  @Test
  public void testGetSettingsWithValidConfiguration() throws IOException {
    // Test getSettings with valid configuration
    when(v3Config.getAnalyzerConfig()).thenReturn("");

    IndexConvention indexConvention = mock(IndexConvention.class);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "test_index");

    assertNotNull(settings, "Settings should not be null");
    assertTrue(settings.isEmpty(), "Settings should be empty when no analyzer config");
  }

  @Test
  public void testGetSettingsWithDefaultAnalyzerConfiguration() throws IOException {
    // Test getSettings with default analyzer configuration
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");

    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("test_index")).thenReturn(true);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "test_index");

    assertNotNull(settings, "Settings should not be null");
    assertTrue(settings.containsKey("analysis"), "Should contain analysis configuration");

    @SuppressWarnings("unchecked")
    Map<String, Object> analysis = (Map<String, Object>) settings.get("analysis");

    assertNotNull(analysis.get("analyzer"), "Should contain analyzer section");
    assertNotNull(analysis.get("normalizer"), "Should contain normalizer section");
    assertNotNull(analysis.get("filter"), "Should contain filter section");
    assertNotNull(analysis.get("tokenizer"), "Should contain tokenizer section");
  }

  /**
   * A configured main tokenizer replaces the word tokenizer of the shared search fields' analyzers,
   * as it replaces V2's.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testMainTokenizerReplacesTheSharedFieldTokenizer() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("test_index")).thenReturn(true);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);

    for (Map.Entry<String, String> expected :
        Map.of("", "v3_word_tokenizer", "ik_smart", "ik_smart").entrySet()) {
      IndexConfiguration indexConfiguration =
          IndexConfiguration.builder()
              .minSearchFilterLength(3)
              .mainTokenizer(expected.getKey())
              .build();
      Map<String, Object> analyzers =
          (Map<String, Object>)
              ((Map<String, Object>)
                      builder.getSettings(indexConfiguration, "test_index").get("analysis"))
                  .get("analyzer");
      for (String analyzer :
          List.of("v3_text", "v3_text_search", "v3_stemmed", "v3_stemmed_search")) {
        Map<String, Object> definition = (Map<String, Object>) analyzers.get(analyzer);
        assertEquals(definition.get("tokenizer"), expected.getValue(), analyzer);
        List<?> filters = (List<?>) definition.get("filter");
        assertEquals(filters.get(0), "v3_max_token_length", analyzer);
        assertEquals(filters.get(1), "asciifolding", analyzer);
        if (analyzer.endsWith("_search")) {
          assertEquals(filters.get(2), "lowercase", analyzer);
          assertFalse(filters.contains("v3_camel_parts"), analyzer);
          assertFalse(filters.contains("flatten_graph"), analyzer);
        } else {
          assertEquals(filters.get(2), "v3_camel_parts", analyzer);
          assertEquals(filters.get(3), "flatten_graph", analyzer);
          assertEquals(filters.get(4), "lowercase", analyzer);
        }
      }
      if (expected.getKey().isEmpty()) {
        Map<String, Object> filters =
            (Map<String, Object>)
                ((Map<String, Object>)
                        builder.getSettings(indexConfiguration, "test_index").get("analysis"))
                    .get("filter");
        assertEquals(filters.get("v3_max_token_length"), Map.of("type", "length", "max", 10922));
      }
    }
  }

  /**
   * The matched-field scan reads the longest word the analyzers keep from the file this builder
   * loads, so it reads the max of the filter the built settings hold. With no file the analyzers
   * keep every word.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testMaxTokenLengthIsTheBuiltFilterMax() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("test_index")).thenReturn(true);
    Map<String, Object> filters =
        (Map<String, Object>)
            ((Map<String, Object>)
                    new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention)
                        .getSettings(
                            IndexConfiguration.builder().minSearchFilterLength(3).build(),
                            "test_index")
                        .get("analysis"))
                .get("filter");
    assertEquals(
        MultiEntitySettingsBuilder.maxTokenLength("search_entity_analyzer_config.yaml"),
        ((Map<String, Object>) filters.get("v3_max_token_length")).get("max"));
    assertEquals(MultiEntitySettingsBuilder.maxTokenLength(" "), Integer.MAX_VALUE);
    assertEquals(MultiEntitySettingsBuilder.maxTokenLength(null), Integer.MAX_VALUE);
  }

  @Test
  public void testGetSettingsConsistency() throws IOException {
    // Test that getSettings returns consistent results
    when(v3Config.getAnalyzerConfig()).thenReturn("");

    IndexConvention indexConvention = mock(IndexConvention.class);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings1 = builder.getSettings(indexConfiguration, "test_index");
    Map<String, Object> settings2 = builder.getSettings(indexConfiguration, "test_index");

    assertEquals(settings1, settings2, "Settings should be consistent across multiple calls");
  }

  @Test
  public void testGetSettingsWithDifferentIndexNames() throws IOException {
    // Test that getSettings returns the same settings regardless of index name
    when(v3Config.getAnalyzerConfig()).thenReturn("");

    IndexConvention indexConvention = mock(IndexConvention.class);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings1 = builder.getSettings(indexConfiguration, "index1");
    Map<String, Object> settings2 = builder.getSettings(indexConfiguration, "index2");

    assertEquals(settings1, settings2, "Settings should be the same for different index names");
  }

  @Test
  public void testGetSettingsWithNullIndexConfiguration() throws IOException {
    // Test getSettings with null IndexConfiguration - method ignores the parameter
    when(v3Config.getAnalyzerConfig()).thenReturn("");

    IndexConvention indexConvention = mock(IndexConvention.class);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);

    // The method doesn't validate the IndexConfiguration parameter, it just ignores it
    Map<String, Object> settings = builder.getSettings(null, "test_index");
    assertNotNull(settings, "Settings should be returned even with null IndexConfiguration");
  }

  @Test
  public void testGetSettingsWithNullIndexName() throws IOException {
    // Test getSettings with null index name - method ignores the parameter
    when(v3Config.getAnalyzerConfig()).thenReturn("");

    IndexConvention indexConvention = mock(IndexConvention.class);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    // The method doesn't validate the index name parameter, it just ignores it
    Map<String, Object> settings = builder.getSettings(indexConfiguration, null);
    assertNotNull(settings, "Settings should be returned even with null index name");
  }

  @Test
  public void testDefaultAnalyzerConfigurationStructure() throws IOException {
    // Test that default analyzer configuration has the expected structure
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");

    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("test_index")).thenReturn(true);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "test_index");

    @SuppressWarnings("unchecked")
    Map<String, Object> analysis = (Map<String, Object>) settings.get("analysis");

    // Check analyzers
    @SuppressWarnings("unchecked")
    Map<String, Object> analyzers = (Map<String, Object>) analysis.get("analyzer");

    // Search tier analyzers are gone; the merged V2 analysis serves legacy browse and the filters
    // the shared search field analyzers reuse
    assertNull(analyzers.get("full"), "tier analyzer full should be gone");
    assertNotNull(analyzers.get("word_delimited"), "word_delimited analyzer should be present");
    assertNotNull(
        analyzers.get("rich_text_delimited"), "rich text analyzers belong on the V3 index");
    assertNotNull(
        analyzers.get("browse_path_v2_hierarchy"),
        "browse_path_v2_hierarchy analyzer should be present");

    // Check normalizers
    @SuppressWarnings("unchecked")
    Map<String, Object> normalizers = (Map<String, Object>) analysis.get("normalizer");

    assertNotNull(normalizers.get("keyword_normalizer"), "keyword_normalizer should be present");

    // Check filters
    @SuppressWarnings("unchecked")
    Map<String, Object> filters = (Map<String, Object>) analysis.get("filter");

    assertNotNull(filters.get("stem_override"), "stem_override filter should be present");

    // Check tokenizers
    @SuppressWarnings("unchecked")
    Map<String, Object> tokenizers = (Map<String, Object>) analysis.get("tokenizer");

    assertNotNull(
        tokenizers.get("unit_separator_path_tokenizer"),
        "unit_separator_path_tokenizer should be present");
  }

  @Test
  public void testWithRealDefaultConfiguration() throws IOException {
    // Test with actual default configuration (not mocked)
    EntityIndexVersionConfiguration realV3Config = new EntityIndexVersionConfiguration();
    realV3Config.setEnabled(true);
    realV3Config.setAnalyzerConfig("search_entity_analyzer_config.yaml");
    realV3Config.setMappingConfig("search_entity_mapping_config.yaml");

    EntityIndexConfiguration realEntityIndexConfiguration = new EntityIndexConfiguration();
    realEntityIndexConfiguration.setV3(realV3Config);

    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("test_index")).thenReturn(true);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(realEntityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "test_index");

    assertNotNull(settings, "Settings should not be null");
    assertTrue(
        settings.containsKey("analysis"),
        "Should contain analysis configuration from default config");

    @SuppressWarnings("unchecked")
    Map<String, Object> analysis = (Map<String, Object>) settings.get("analysis");

    // Verify the default configuration structure
    assertNotNull(analysis.get("analyzer"), "Should contain analyzer section");
    assertNotNull(analysis.get("normalizer"), "Should contain normalizer section");
    assertNotNull(analysis.get("filter"), "Should contain filter section");
    assertNotNull(analysis.get("tokenizer"), "Should contain tokenizer section");

    // Check specific analyzers from default config
    @SuppressWarnings("unchecked")
    Map<String, Object> analyzers = (Map<String, Object>) analysis.get("analyzer");
    assertNotNull(
        analyzers.get("browse_path_v2_hierarchy"),
        "Default config should contain 'browse_path_v2_hierarchy' analyzer");
  }

  @Test
  public void testSettingsBuilderInterface() throws IOException {
    // Test that MultiEntitySettingsBuilder properly implements SettingsBuilder interface
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    IndexConvention indexConvention = mock(IndexConvention.class);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    // Test that it implements the interface correctly
    assertTrue(
        builder instanceof com.linkedin.metadata.search.elasticsearch.index.SettingsBuilder,
        "MultiEntitySettingsBuilder should implement SettingsBuilder interface");

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "test_index");
    assertNotNull(settings, "getSettings should return non-null settings");
  }

  @Test
  public void testIndexNameValidation() throws IOException {
    // Test that the MultiEntitySettingsBuilder validates index names
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    IndexConvention indexConvention = mock(IndexConvention.class);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    // Test v3 entity index - should return settings
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);
    Map<String, Object> v3Settings = builder.getSettings(indexConfiguration, "datasetindex_v3");
    assertTrue(
        v3Settings.containsKey("analysis"),
        "V3 entity index should include legacy query analyzers even with no extra analyzer config");

    // Test v2 entity index - should return empty settings
    when(indexConvention.isV3EntityIndexType("datasetindex_v2")).thenReturn(false);
    Map<String, Object> v2Settings = builder.getSettings(indexConfiguration, "datasetindex_v2");
    assertTrue(v2Settings.isEmpty(), "Should return empty settings for v2 entity index");

    // Test non-entity index - should return empty settings
    when(indexConvention.isV3EntityIndexType("timeseriesindex_v1")).thenReturn(false);
    Map<String, Object> timeseriesSettings =
        builder.getSettings(indexConfiguration, "timeseriesindex_v1");
    assertTrue(timeseriesSettings.isEmpty(), "Should return empty settings for non-entity index");

    // Verify that isV3EntityIndexType was called for each index
    verify(indexConvention).isV3EntityIndexType("datasetindex_v3");
    verify(indexConvention).isV3EntityIndexType("datasetindex_v2");
    verify(indexConvention).isV3EntityIndexType("timeseriesindex_v1");
  }

  @Test
  public void testIndexNameValidationWithAnalyzerConfig() throws IOException {
    // Test index name validation with analyzer configuration
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");
    IndexConvention indexConvention = mock(IndexConvention.class);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    // Test v3 entity index - should return settings with analysis
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);
    Map<String, Object> v3Settings = builder.getSettings(indexConfiguration, "datasetindex_v3");
    assertTrue(
        v3Settings.containsKey("analysis"),
        "Should return settings with analysis for v3 entity index");

    // Test v2 entity index - should return empty settings
    when(indexConvention.isV3EntityIndexType("datasetindex_v2")).thenReturn(false);
    Map<String, Object> v2Settings = builder.getSettings(indexConfiguration, "datasetindex_v2");
    assertTrue(v2Settings.isEmpty(), "Should return empty settings for v2 entity index");

    // Verify that isV3EntityIndexType was called for each index
    verify(indexConvention).isV3EntityIndexType("datasetindex_v3");
    verify(indexConvention).isV3EntityIndexType("datasetindex_v2");
  }

  @Test
  public void testV3SettingsIncludeLegacyQueryAnalyzersWithoutAnalyzerConfig() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "datasetindex_v3");

    assertEquals(settings.get("max_ngram_diff"), 17);
    @SuppressWarnings("unchecked")
    Map<String, Object> analysis = (Map<String, Object>) settings.get("analysis");
    @SuppressWarnings("unchecked")
    Map<String, Object> analyzers = (Map<String, Object>) analysis.get("analyzer");
    @SuppressWarnings("unchecked")
    Map<String, Object> filters = (Map<String, Object>) analysis.get("filter");
    @SuppressWarnings("unchecked")
    Map<String, Object> tokenizers = (Map<String, Object>) analysis.get("tokenizer");

    assertNotNull(analyzers.get("word_delimited"));
    assertNotNull(analyzers.get("query_word_delimited"));
    assertNotNull(analyzers.get("urn_component"));
    assertNotNull(analyzers.get("query_urn_component"));
    assertNotNull(analyzers.get("word_gram_2"));
    assertNotNull(analyzers.get("word_gram_3"));
    assertNotNull(analyzers.get("word_gram_4"));
    assertNotNull(filters.get("stem_override"));
    assertNotNull(filters.get("default_syn_graph"));
    assertNotNull(tokenizers.get("main_tokenizer"));
    assertNotNull(tokenizers.get("word_gram_tokenizer"));
  }

  @Test
  public void testV3AnalyzerConfigMergesWithLegacyQueryAnalyzers() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "datasetindex_v3");

    @SuppressWarnings("unchecked")
    Map<String, Object> analysis = (Map<String, Object>) settings.get("analysis");
    @SuppressWarnings("unchecked")
    Map<String, Object> analyzers = (Map<String, Object>) analysis.get("analyzer");

    assertNotNull(analyzers.get("browse_path_v2_hierarchy"));
    assertNotNull(analyzers.get("word_delimited"));
    assertNotNull(analyzers.get("query_word_delimited"));
    assertNotNull(analyzers.get("urn_component"));
    assertNotNull(analyzers.get("query_urn_component"));
  }

  /**
   * The analyzers of the shared _search fields reuse V2 filters (stop words, synonyms, stem
   * overrides) that only the merged V2 analysis defines; each tokenizer and filter they name must
   * be defined in the index settings or built into the engine.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testSharedSearchFieldAnalyzersUseDefinedTokenizersAndFilters() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);
    Set<String> builtInFilters =
        Set.of("asciifolding", "lowercase", "stop", "snowball", "flatten_graph");

    Map<String, Object> analysis =
        (Map<String, Object>)
            new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention)
                .getSettings(
                    IndexConfiguration.builder().minSearchFilterLength(3).build(),
                    "datasetindex_v3")
                .get("analysis");
    Map<String, Object> analyzers = (Map<String, Object>) analysis.get("analyzer");
    Map<String, Object> filters = (Map<String, Object>) analysis.get("filter");
    Map<String, Object> tokenizers = (Map<String, Object>) analysis.get("tokenizer");

    for (String name :
        List.of(
            V3SearchFields.TEXT_ANALYZER,
            V3SearchFields.TEXT_SEARCH_ANALYZER,
            V3SearchFields.STEMMED_ANALYZER,
            V3SearchFields.STEMMED_SEARCH_ANALYZER)) {
      Map<String, Object> analyzer = (Map<String, Object>) analyzers.get(name);
      assertNotNull(analyzer, name);
      assertTrue(tokenizers.containsKey((String) analyzer.get("tokenizer")), name);
      for (Object filter : (List<Object>) analyzer.get("filter")) {
        assertTrue(
            builtInFilters.contains(filter) || filters.containsKey((String) filter),
            name + " uses undefined filter " + filter);
      }
    }
  }

  @Test
  public void testMaxFieldLimitAppliedWithoutAnalyzerConfig() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    when(v3Config.getMaxFieldsLimit()).thenReturn(5000);
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention);
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> settings = builder.getSettings(indexConfiguration, "datasetindex_v3");

    assertEquals(settings.get("mapping.total_fields.limit"), 5000);
    assertEquals(builder.settings.get("mapping.total_fields.limit"), 5000);
  }

  @Test
  public void testOpenSearchAddsKnnWhenSemanticIndexingEnabledWithoutEntityOptIn()
      throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    SemanticSearchConfiguration semanticSearch = new SemanticSearchConfiguration();
    semanticSearch.setEnabled(true);
    semanticSearch.setModels(Map.of("cohere_embed_v3", new ModelEmbeddingConfig()));
    when(entityIndexConfiguration.getSemanticSearch()).thenReturn(semanticSearch);
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);
    when(indexConvention.getEntityIndexNameV3(any(), eq("primary"))).thenReturn("primaryindex_v3");

    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    SearchClientShim<?> osShim = mock(SearchClientShim.class);
    when(osShim.getEngineType()).thenReturn(SearchEngineType.OPENSEARCH_2);
    Map<String, Object> openSearchSettings =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention, osShim)
            .getSettings(indexConfiguration, "datasetindex_v3");
    assertEquals(openSearchSettings.get("knn"), true);

    SearchClientShim<?> esShim = mock(SearchClientShim.class);
    when(esShim.getEngineType()).thenReturn(SearchEngineType.ELASTICSEARCH_8);
    Map<String, Object> elasticSettings =
        new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention, esShim)
            .getSettings(indexConfiguration, "datasetindex_v3");
    assertFalse(elasticSettings.containsKey("knn"));
  }

  @Test
  public void testOpenSearchAddsKnnOnEveryV3IndexWhenSemanticEnabled() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("documentindex_v3")).thenReturn(true);
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);

    SearchClientShim<?> osShim = mock(SearchClientShim.class);
    when(osShim.getEngineType()).thenReturn(SearchEngineType.OPENSEARCH_2);

    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(
            entityIndexConfiguration, indexConvention, osShim, documentSemanticConfig());
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();

    Map<String, Object> documentSettings =
        builder.getSettings(indexConfiguration, "documentindex_v3");
    assertEquals(documentSettings.get("knn"), true);

    // The shared mapping carries the document vector onto every index.
    Map<String, Object> datasetSettings =
        builder.getSettings(indexConfiguration, "datasetindex_v3");
    assertEquals(datasetSettings.get("knn"), true);
  }

  @Test
  public void testElasticsearchOmitsIndexKnnOnDocumentV3() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("documentindex_v3")).thenReturn(true);

    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);
    for (SearchEngineType engine :
        new SearchEngineType[] {
          SearchEngineType.ELASTICSEARCH_8, SearchEngineType.ELASTICSEARCH_9
        }) {
      SearchClientShim<?> esShim = mock(SearchClientShim.class);
      when(esShim.getEngineType()).thenReturn(engine);
      MultiEntitySettingsBuilder builder =
          new MultiEntitySettingsBuilder(
              entityIndexConfiguration, indexConvention, esShim, documentSemanticConfig());
      IndexConfiguration indexConfiguration =
          IndexConfiguration.builder().minSearchFilterLength(3).build();
      for (String indexName : List.of("documentindex_v3", "datasetindex_v3")) {
        Map<String, Object> settings = builder.getSettings(indexConfiguration, indexName);
        assertFalse(settings.containsKey("knn"), "ES must not set index.knn: " + engine);
      }
    }
  }

  @Test
  public void testOpenSearch3AddsKnnOnEveryV3Index() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("documentindex_v3")).thenReturn(true);
    when(indexConvention.isV3EntityIndexType("datasetindex_v3")).thenReturn(true);
    SearchClientShim<?> os3 = mock(SearchClientShim.class);
    when(os3.getEngineType()).thenReturn(SearchEngineType.OPENSEARCH_3);
    MultiEntitySettingsBuilder builder =
        new MultiEntitySettingsBuilder(
            entityIndexConfiguration, indexConvention, os3, documentSemanticConfig());
    IndexConfiguration indexConfiguration =
        IndexConfiguration.builder().minSearchFilterLength(3).build();
    assertEquals(builder.getSettings(indexConfiguration, "documentindex_v3").get("knn"), true);
    assertEquals(builder.getSettings(indexConfiguration, "datasetindex_v3").get("knn"), true);
  }

  private static SemanticSearchConfiguration documentSemanticConfig() {
    SemanticSearchConfiguration config = new SemanticSearchConfiguration();
    config.setEnabled(true);
    config.setEnabledEntities(Set.of("document"));
    ModelEmbeddingConfig model = new ModelEmbeddingConfig();
    model.setVectorDimension(1024);
    config.setModels(Map.of("cohere_embed_v3", model));
    return config;
  }

  /** Rich-text analyzers drop stop words and use a 2-character minimum instead of min_length. */
  @Test
  @SuppressWarnings("unchecked")
  public void testRichTextAnalyzersDropStopWordsAndSingleCharTokens() throws IOException {
    when(v3Config.getAnalyzerConfig()).thenReturn("search_entity_analyzer_config.yaml");
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.isV3EntityIndexType("test_index")).thenReturn(true);
    Map<String, Object> analysis =
        (Map<String, Object>)
            new MultiEntitySettingsBuilder(entityIndexConfiguration, indexConvention)
                .getSettings(
                    IndexConfiguration.builder().minSearchFilterLength(3).build(), "test_index")
                .get("analysis");
    Map<String, Object> analyzers = (Map<String, Object>) analysis.get("analyzer");
    Map<String, Object> definedFilters = (Map<String, Object>) analysis.get("filter");
    assertEquals(definedFilters.get("v3_rich_text_min_length"), Map.of("type", "length", "min", 2));
    Map.of(
            "v3_text", "v3_rich_text",
            "v3_text_search", "v3_rich_text_search",
            "v3_stemmed", "v3_rich_text_stemmed",
            "v3_stemmed_search", "v3_rich_text_stemmed_search")
        .forEach(
            (base, richText) -> {
              List<Object> expected = new ArrayList<>(filters(analyzers, base));
              assertTrue(expected.remove("datahub_stop_words"), base);
              assertTrue(expected.remove("stop"), base);
              assertTrue(expected.remove("min_length"), base);
              expected.add("v3_rich_text_min_length");
              assertEquals(filters(analyzers, richText), expected, richText);
            });
    for (String phrase : List.of("v3_rich_text_phrase", "v3_rich_text_stemmed_phrase")) {
      List<Object> filters = filters(analyzers, phrase);
      assertTrue(filters.contains("v3_rich_text_min_length"), phrase);
      for (String absent :
          List.of(
              "min_length",
              "datahub_stop_words",
              "stop",
              "default_syn_graph",
              "v3_underscore_parts",
              "v3_camel_parts")) {
        assertFalse(filters.contains(absent), phrase + " " + absent);
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static List<Object> filters(Map<String, Object> analyzers, String name) {
    return (List<Object>) ((Map<String, Object>) analyzers.get(name)).get("filter");
  }
}

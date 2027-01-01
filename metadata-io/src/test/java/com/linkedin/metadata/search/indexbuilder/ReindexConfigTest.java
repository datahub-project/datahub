package com.linkedin.metadata.search.indexbuilder;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.ImmutableMap;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.Es8SearchClientShim;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import java.util.*;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.opensearch.common.settings.Settings;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ReindexConfigTest {

  private static final String TEST_INDEX_NAME = "test_index";
  private static final String PROPERTIES_KEY = "properties";
  private static final String TYPE_KEY = "type";
  private static final String IGNORE_ABOVE_KEY = "ignore_above";

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  private static SearchClientShim<?> es8SettingsComparisonShim() {
    SearchClientShim<?> shim = mock(SearchClientShim.class);
    when(shim.indexSettingNamesForComparison(any(), any()))
        .thenAnswer(
            invocation ->
                Es8SearchClientShim.IndexSettingsComparison.storedNamesForComparison(
                    invocation.getArgument(0), invocation.getArgument(1)));
    when(shim.indexSettingValuesEqual(any(), any()))
        .thenAnswer(
            invocation ->
                Es8SearchClientShim.IndexSettingsComparison.valuesEqual(
                    invocation.getArgument(0), invocation.getArgument(1)));
    return shim;
  }

  @BeforeMethod
  void setUp() {
    // Reset any static state if needed
  }

  @AfterMethod
  void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  void testConstants() {
    // Verify constants are properly defined
    Assert.assertNotNull(ReindexConfig.OBJECT_MAPPER);
    Assert.assertEquals(ReindexConfig.SETTINGS_DYNAMIC, Arrays.asList("refresh_interval"));
    Assert.assertEquals(ReindexConfig.SETTINGS_STATIC, Arrays.asList("number_of_shards", "knn"));
    Assert.assertEquals(ReindexConfig.SETTINGS.size(), 3);
    Assert.assertTrue(ReindexConfig.SETTINGS.contains("refresh_interval"));
    Assert.assertTrue(ReindexConfig.SETTINGS.contains("number_of_shards"));
    Assert.assertTrue(ReindexConfig.SETTINGS.contains("knn"));
  }

  @Test
  void testBasicBuilder() {
    // Arrange & Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableIndexSettingsReindex(true)
            .enableStructuredPropertiesReindex(true)
            .version("1.0")
            .build();

    // Assert
    Assert.assertEquals(config.name(), TEST_INDEX_NAME);
    Assert.assertTrue(config.exists());
    Assert.assertNotNull(config.currentSettings());
    Assert.assertNotNull(config.targetSettings());
    Assert.assertNotNull(config.currentMappings());
    Assert.assertNotNull(config.targetMappings());
    Assert.assertTrue(config.enableIndexMappingsReindex());
    Assert.assertTrue(config.enableIndexSettingsReindex());
    Assert.assertTrue(config.enableStructuredPropertiesReindex());
    Assert.assertEquals(config.version(), "1.0");
  }

  @Test
  void testIndexPatterns() {
    // Arrange
    ReindexConfig config = ReindexConfig.builder().name("my_index").exists(false).build();

    // Act & Assert
    Assert.assertEquals(config.indexPattern(), "my_index*");
    Assert.assertEquals(config.indexCleanPattern(), "my_index_*");
  }

  @Test
  void testArrayValuedOptionComparesEqualToTheListTheEngineReports() {
    // A builder emits copy_to as an array; the engine stores and reports a list. Same mapping.
    Map<String, Object> target = new HashMap<>();
    target.put(
        "properties",
        ImmutableMap.of(
            "runId",
            ImmutableMap.of("type", "keyword", "copy_to", new String[] {"_search._system_runId"})));
    Map<String, Object> current = new HashMap<>();
    current.put(
        "properties",
        ImmutableMap.of(
            "runId",
            ImmutableMap.of("type", "keyword", "copy_to", List.of("_search._system_runId"))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .currentMappings(current)
            .targetMappings(target)
            .enableIndexMappingsReindex(true)
            .enableIndexSettingsReindex(true)
            .build();

    Assert.assertFalse(config.requiresApplyMappings());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testNonExistentIndex() {
    // Arrange & Act
    ReindexConfig config = ReindexConfig.builder().name(TEST_INDEX_NAME).exists(false).build();

    // Assert
    Assert.assertFalse(config.exists());
    Assert.assertFalse(config.requiresReindex());
    Assert.assertFalse(config.requiresApplySettings());
    Assert.assertFalse(config.requiresApplyMappings());
  }

  @Test
  void testMappingsSorting() {
    // Arrange
    Map<String, Object> unsortedMappings = new LinkedHashMap<>();
    unsortedMappings.put("z_field", ImmutableMap.of("type", "text"));
    unsortedMappings.put("a_field", ImmutableMap.of("type", "keyword"));
    unsortedMappings.put("m_field", ImmutableMap.of("type", "long"));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(unsortedMappings)
            .targetMappings(unsortedMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .build();

    // Assert - mappings should be sorted (TreeMap)
    Assert.assertNotNull(config.currentMappings());
    Assert.assertNotNull(config.targetMappings());
    Assert.assertTrue(config.currentMappings() instanceof TreeMap);
    Assert.assertTrue(config.targetMappings() instanceof TreeMap);
  }

  @Test
  void testNestedMappingsSorting() {
    // Arrange
    Map<String, Object> nestedMapping = new LinkedHashMap<>();
    nestedMapping.put(
        "properties",
        new LinkedHashMap<String, Object>() {
          {
            put("z_nested", ImmutableMap.of("type", "text"));
            put("a_nested", ImmutableMap.of("type", "keyword"));
          }
        });

    Map<String, Object> rootMapping = new LinkedHashMap<>();
    rootMapping.put("z_field", nestedMapping);
    rootMapping.put("a_field", ImmutableMap.of("type", "text"));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(rootMapping)
            .targetMappings(rootMapping)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .build();

    // Assert
    Assert.assertTrue(config.currentMappings() instanceof TreeMap);
    Object zField = config.currentMappings().get("z_field");
    Assert.assertTrue(zField instanceof TreeMap);
  }

  @Test
  void testNewEmbeddingProfileKeyIsAppliedInPlace() {
    Map<String, Object> modelA = embeddingModelMapping("knn_vector");
    Map<String, Object> current = embeddingMappings(Map.of("model_a", modelA));
    Map<String, Object> target =
        embeddingMappings(
            Map.of("model_a", modelA, "model_b", embeddingModelMapping("knn_vector")));

    ReindexConfig config = embeddingReindexConfig(TEST_INDEX_NAME, current, target, true);

    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertTrue(config.isPureMappingsAddition());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testClosingModelEntriesOfAnExistingSidecarIsAppliedInPlace() {
    // A V2 sidecar built before its model entries were closed carries no dynamic parameter on
    // them. Closing them is applied in place; it must not reindex every existing sidecar.
    Map<String, Object> fields = Map.of("sourceTextSha256", Map.of(TYPE_KEY, "keyword"));
    Map<String, Object> current = sidecarMappings(Map.of(PROPERTIES_KEY, fields));
    Map<String, Object> target = sidecarMappings(Map.of("dynamic", false, PROPERTIES_KEY, fields));

    ReindexConfig config = embeddingReindexConfig(TEST_INDEX_NAME, current, target, true);

    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertTrue(config.isPureMappingsAddition());
    Assert.assertFalse(config.requiresReindex());
  }

  private static Map<String, Object> sidecarMappings(Map<String, Object> modelEntry) {
    return Map.of(
        PROPERTIES_KEY,
        Map.of("embeddings", Map.of(PROPERTIES_KEY, Map.of("model_a", modelEntry))));
  }

  @Test
  void testNewEmbeddingProfileKeyOnV3RequiresReindexAndBackfill() {
    Map<String, Object> modelA = embeddingModelMapping("knn_vector");
    Map<String, Object> current = embeddingMappings(Map.of("model_a", modelA));
    Map<String, Object> target =
        embeddingMappings(
            Map.of("model_a", modelA, "model_b", embeddingModelMapping("knn_vector")));

    ReindexConfig rebuilt = embeddingReindexConfig("datasetindex_v3", current, target, true);
    Assert.assertTrue(rebuilt.requiresApplyMappings());
    Assert.assertFalse(rebuilt.isPureMappingsAddition());
    Assert.assertTrue(rebuilt.requiresReindex());
    Assert.assertTrue(rebuilt.requiresDataBackfill());

    ReindexConfig held = embeddingReindexConfig("datasetindex_v3", current, target, false);
    Assert.assertFalse(held.isPureMappingsAddition());
    Assert.assertFalse(held.requiresReindex());
    Assert.assertTrue(held.requiresDataBackfill());
  }

  @Test
  void testV2BaseIndexHoldingSemanticOnlyFieldsRequiresReindex() {
    ReindexConfig rebuilt =
        embeddingReindexConfig("datasetindex_v2", leakedBaseMappings(), baseMappings(), true);

    Assert.assertTrue(rebuilt.hasLeakedSemanticFields());
    Assert.assertTrue(rebuilt.requiresReindex());
    Assert.assertTrue(rebuilt.requiresApplyMappings());
    // The target is unchanged, so only the marker lets a completed row see this as new work.
    ReindexConfig clean =
        embeddingReindexConfig("datasetindex_v2", baseMappings(), baseMappings(), true);
    Assert.assertNotEquals(rebuilt.targetStateHash(), clean.targetStateHash());
  }

  @Test
  void testV2BaseIndexHoldingSemanticOnlyFieldsWaitsForTheReindexFlag() {
    ReindexConfig held =
        embeddingReindexConfig("datasetindex_v2", leakedBaseMappings(), baseMappings(), false);

    Assert.assertTrue(held.hasLeakedSemanticFields());
    Assert.assertFalse(held.requiresReindex());
  }

  @Test
  void testSemanticSidecarAndCleanOrDeclaringIndicesDoNotReindexForSemanticFields() {
    ReindexConfig sidecar =
        embeddingReindexConfig(
            "datasetindex_v2_semantic", leakedBaseMappings(), baseMappings(), true);
    Assert.assertFalse(sidecar.hasLeakedSemanticFields());
    Assert.assertFalse(sidecar.requiresReindex());

    ReindexConfig clean =
        embeddingReindexConfig("datasetindex_v2", baseMappings(), baseMappings(), true);
    Assert.assertFalse(clean.hasLeakedSemanticFields());
    Assert.assertFalse(clean.requiresReindex());

    ReindexConfig declared =
        embeddingReindexConfig("datasetindex_v2", leakedBaseMappings(), leakedBaseMappings(), true);
    Assert.assertFalse(declared.hasLeakedSemanticFields());
    Assert.assertFalse(declared.requiresReindex());
  }

  private static Map<String, Object> baseMappings() {
    Map<String, Object> properties = new HashMap<>();
    properties.put("name", Map.of(TYPE_KEY, "keyword"));
    return new HashMap<>(Map.of(PROPERTIES_KEY, properties));
  }

  /** A V2 base index as Elasticsearch 8 maps leaked vectors dynamically. */
  private static Map<String, Object> leakedBaseMappings() {
    Map<String, Object> mappings = baseMappings();
    @SuppressWarnings("unchecked")
    Map<String, Object> properties = (Map<String, Object>) mappings.get(PROPERTIES_KEY);
    properties.put(
        "embeddings",
        Map.of(
            PROPERTIES_KEY,
            Map.of(
                "model_a",
                Map.of(
                    PROPERTIES_KEY,
                    Map.of(
                        "chunks",
                        Map.of(
                            PROPERTIES_KEY,
                            Map.of("vector", Map.of(TYPE_KEY, "dense_vector"))))))));
    properties.put("skipReason", Map.of(TYPE_KEY, "keyword"));
    return mappings;
  }

  @Test
  void testNewProfileKeyWithAGeneratedAtTypeChangeReindexes() {
    // An index built when generatedAt was dynamically mapped as long reindexes to the declared
    // date. The new profile key rides on that reindex, but is never what forces it.
    Map<String, Object> modelA =
        Map.of(
            "dynamic",
            false,
            PROPERTIES_KEY,
            Map.of(
                "vector",
                Map.of(TYPE_KEY, "knn_vector", "dimension", 8),
                "generatedAt",
                Map.of(TYPE_KEY, "long")));
    Map<String, Object> targetModelA =
        Map.of(
            "dynamic",
            false,
            PROPERTIES_KEY,
            Map.of(
                "vector",
                Map.of(TYPE_KEY, "knn_vector", "dimension", 8),
                "generatedAt",
                Map.of(TYPE_KEY, "date")));

    ReindexConfig keyOnly =
        embeddingReindexConfig(
            TEST_INDEX_NAME,
            embeddingMappings(Map.of("model_a", modelA)),
            embeddingMappings(
                Map.of("model_a", modelA, "model_b", embeddingModelMapping("knn_vector"))),
            true);
    ReindexConfig withTypeChange =
        embeddingReindexConfig(
            TEST_INDEX_NAME,
            embeddingMappings(Map.of("model_a", modelA)),
            embeddingMappings(
                Map.of("model_a", targetModelA, "model_b", embeddingModelMapping("knn_vector"))),
            true);

    Assert.assertFalse(keyOnly.requiresReindex());
    Assert.assertTrue(withTypeChange.requiresReindex());
  }

  @Test
  void testChangedEmbeddingVectorTypeReindexes() {
    Map<String, Object> current =
        embeddingMappings(Map.of("model_a", embeddingModelMapping("knn_vector")));
    Map<String, Object> target =
        embeddingMappings(Map.of("model_a", embeddingModelMapping("keyword")));

    ReindexConfig config = embeddingReindexConfig(TEST_INDEX_NAME, current, target, true);

    Assert.assertFalse(config.isPureMappingsAddition());
    Assert.assertTrue(config.requiresReindex());
  }

  // Mirrors V3EmbeddingMappings.explicit: dynamic false on the embeddings object, each model, and
  // chunks. Production indices always carry this shape, so the in-place cases must use it too.
  private static Map<String, Object> embeddingModelMapping(String vectorType) {
    return Map.of(
        "dynamic",
        false,
        PROPERTIES_KEY,
        Map.of(
            "vector",
            Map.of(TYPE_KEY, vectorType, "dimension", 8),
            "sourceTextSha256",
            Map.of(TYPE_KEY, "keyword"),
            "chunks",
            Map.of(
                TYPE_KEY,
                "nested",
                "dynamic",
                false,
                PROPERTIES_KEY,
                Map.of("vector", Map.of(TYPE_KEY, vectorType, "dimension", 8)))));
  }

  private static Map<String, Object> embeddingMappings(Map<String, Object> models) {
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(
        PROPERTIES_KEY,
        Map.of(
            "resolvedTextSha256",
            Map.of(TYPE_KEY, "keyword"),
            "embeddings",
            Map.of("dynamic", false, PROPERTIES_KEY, models)));
    return mappings;
  }

  private static ReindexConfig embeddingReindexConfig(
      String indexName,
      Map<String, Object> currentMappings,
      Map<String, Object> targetMappings,
      boolean enableIndexMappingsReindex) {
    return ReindexConfig.builder()
        .name(indexName)
        .exists(true)
        .currentMappings(currentMappings)
        .targetMappings(targetMappings)
        .currentSettings(Settings.EMPTY)
        .targetSettings(new HashMap<>())
        .enableIndexMappingsReindex(enableIndexMappingsReindex)
        .build();
  }

  @Test
  void testPureMappingsAddition() {
    // Arrange
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();
    targetMappings.put(
        PROPERTIES_KEY,
        new HashMap<String, Object>() {
          {
            putAll((Map<String, Object>) currentMappings.get(PROPERTIES_KEY));
            put("new_field", ImmutableMap.of("type", "text"));
          }
        });

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertTrue(config.isPureMappingsAddition());
    Assert.assertFalse(config.requiresReindex()); // Pure addition should not require reindex
  }

  @Test
  void testNestedFieldsOnlyInCurrentMappingDoNotRequireReindex() {
    // After a rollback the live index was built by a newer version whose mapping is a superset,
    // e.g. extra aspects under a nested object such as _aspects. They need no reindex here.
    Map<String, Object> target =
        Map.of(
            PROPERTIES_KEY,
            Map.of(
                "_aspects",
                Map.of(
                    "type",
                    "object",
                    PROPERTIES_KEY,
                    Map.of("status", Map.of("type", "keyword")))));
    Map<String, Object> current =
        Map.of(
            PROPERTIES_KEY,
            Map.of(
                "_aspects",
                Map.of(
                    "type",
                    "object",
                    PROPERTIES_KEY,
                    Map.of(
                        "status", Map.of("type", "keyword"),
                        "aspectFromNewerBuild", Map.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(current)
            .targetMappings(target)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(config.requiresApplyMappings());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStrictHandlingComparesNestedFieldsOnlyInCurrentMapping() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    Map<String, Object> target =
        Map.of(
            PROPERTIES_KEY,
            Map.of(
                "_aspects",
                Map.of(
                    "type",
                    "object",
                    PROPERTIES_KEY,
                    Map.of("status", Map.of("type", "keyword")))));
    Map<String, Object> current =
        Map.of(
            PROPERTIES_KEY,
            Map.of(
                "_aspects",
                Map.of(
                    "type",
                    "object",
                    PROPERTIES_KEY,
                    Map.of(
                        "status", Map.of("type", "keyword"),
                        "aspectFromNewerBuild", Map.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(current)
            .targetMappings(target)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(config.requiresApplyMappings());
  }

  @Test
  void testObjectChangedToKeywordStillRequiresReindex() {
    // Pruning only drops field definitions the target lacks; a field the target now types
    // differently (an object turned keyword) is still a change that needs a reindex.
    Map<String, Object> target =
        Map.of(PROPERTIES_KEY, Map.of("changed_field", Map.of("type", "keyword")));
    Map<String, Object> current =
        Map.of(
            PROPERTIES_KEY,
            Map.of(
                "changed_field",
                Map.of(
                    "type", "object", PROPERTIES_KEY, Map.of("child", Map.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(current)
            .targetMappings(target)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testRemovedFieldParameterStillRequiresReindex() {
    // Only whole field definitions missing from the target are ignored; a parameter removed from
    // a field both have is still a change.
    Map<String, Object> target =
        Map.of(PROPERTIES_KEY, Map.of("existing_field", Map.of("type", "keyword")));
    Map<String, Object> current =
        Map.of(
            PROPERTIES_KEY,
            Map.of("existing_field", Map.of("type", "keyword", IGNORE_ABOVE_KEY, 256)));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(current)
            .targetMappings(target)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testMappingsModification() {
    // Arrange
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();

    // Modify existing field type
    Map<String, Object> targetProperties = (Map<String, Object>) targetMappings.get(PROPERTIES_KEY);
    targetProperties.put("existing_field", ImmutableMap.of("type", "keyword")); // Changed from text

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertFalse(config.isPureMappingsAddition());
    Assert.assertTrue(config.requiresReindex()); // Modification requires reindex
  }

  @Test
  void testMappingsModificationReindexDisabled() {
    // Arrange
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();

    // Modify existing field type
    Map<String, Object> targetProperties = (Map<String, Object>) targetMappings.get(PROPERTIES_KEY);
    targetProperties.put("existing_field", ImmutableMap.of("type", "keyword"));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(false) // Disabled
            .build();

    // Assert
    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertFalse(config.requiresReindex()); // Should not reindex when disabled
  }

  @Test
  void testImplicitObjectTypeNormalizedAcrossSides() {
    // ES8 echoes "type":"object" back for any field that has "properties"; OpenSearch
    // omit it. Mapping builders that don't emit the explicit type must not cause a perpetual
    // mapping diff (and therefore a perpetual reindex loop) when running against ES8.
    Map<String, Object> currentMappings = new HashMap<>();
    Map<String, Object> currentProperties = new HashMap<>();
    Map<String, Object> currentObjectField = new HashMap<>();
    currentObjectField.put(TYPE_KEY, "object");
    currentObjectField.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partition", ImmutableMap.of("type", "keyword"),
            "timePartition", ImmutableMap.of("type", "keyword")));
    currentProperties.put("partitionSpec", currentObjectField);
    currentMappings.put(PROPERTIES_KEY, currentProperties);

    Map<String, Object> targetMappings = new HashMap<>();
    Map<String, Object> targetProperties = new HashMap<>();
    targetProperties.put(
        "partitionSpec",
        ImmutableMap.of(
            PROPERTIES_KEY,
            ImmutableMap.of(
                "partition", ImmutableMap.of("type", "keyword"),
                "timePartition", ImmutableMap.of("type", "keyword"))));
    targetMappings.put(PROPERTIES_KEY, targetProperties);

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "Implicit vs explicit type:object on a properties-bearing sub-mapping must not be"
            + " treated as a diff");
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testImplicitObjectTypeNormalized_TargetExplicit_CurrentImplicit() {
    // Symmetric to testImplicitObjectTypeNormalizedAcrossSides: confirm normalization works
    // when current is implicit and target is explicit.
    Map<String, Object> currentMappings = new HashMap<>();
    currentMappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partitionSpec",
            ImmutableMap.of(
                PROPERTIES_KEY, ImmutableMap.of("partition", ImmutableMap.of("type", "keyword")))));

    Map<String, Object> targetMappings = new HashMap<>();
    targetMappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partitionSpec",
            ImmutableMap.of(
                TYPE_KEY,
                "object",
                PROPERTIES_KEY,
                ImmutableMap.of("partition", ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "Normalization must be symmetric: current implicit + target explicit should match");
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testBothSidesImplicitObjectMatch() {
    // Defensive: when both sides emit implicit object (properties only, no type),
    // they should still compare equal after normalization.
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partitionSpec",
            ImmutableMap.of(
                PROPERTIES_KEY, ImmutableMap.of("partition", ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(mappings)
            .targetMappings(mappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(config.requiresApplyMappings(), "Both sides implicit object — should match");
  }

  @Test
  void testNestedTypeNotNormalizedToObject() {
    // type:nested has properties but explicit type — normalization must skip it
    // (TYPE is already present, condition is false).
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "tags",
            ImmutableMap.of(
                TYPE_KEY,
                "nested",
                PROPERTIES_KEY,
                ImmutableMap.of("name", ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(mappings)
            .targetMappings(mappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "Identical nested mappings should match without object normalization interfering");
  }

  @Test
  void testObjectToNestedTransitionDetected() {
    // Real change: implicit object → explicit nested. The fix must NOT hide this diff
    // by normalizing both sides to type:object.
    Map<String, Object> currentMappings = new HashMap<>();
    currentMappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "tags",
            ImmutableMap.of(
                PROPERTIES_KEY, ImmutableMap.of("name", ImmutableMap.of("type", "keyword")))));

    Map<String, Object> targetMappings = new HashMap<>();
    targetMappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "tags",
            ImmutableMap.of(
                TYPE_KEY,
                "nested",
                PROPERTIES_KEY,
                ImmutableMap.of("name", ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(
        config.requiresApplyMappings(),
        "object→nested transition is a real schema change — normalization must not hide it");
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testMultiFieldsNotAffected() {
    // Multi-fields use the 'fields' key (not 'properties'), so the normalization
    // condition is false. Comparison should work normally.
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "name",
            ImmutableMap.of(
                TYPE_KEY,
                "text",
                "fields",
                ImmutableMap.of("keyword", ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(mappings)
            .targetMappings(mappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "Multi-fields ('fields' key, not 'properties') should be unaffected by object normalization");
  }

  @Test
  void testFieldAliasNotAffected() {
    // Field aliases have type:alias and path, but no properties. Normalization
    // should leave them alone.
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "_entityName",
            ImmutableMap.of(TYPE_KEY, "alias", "path", "name"),
            "name",
            ImmutableMap.of(TYPE_KEY, "keyword")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(mappings)
            .targetMappings(mappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "Field aliases have a type but no properties — normalization must not affect them");
  }

  @Test
  void testCombinedTypeAndPropertyChangeStillDetected() {
    // Combined change: current is implicit object, target is explicit nested with a new field.
    // Both the type change AND the property addition must be detected — the object-type
    // injection must not mask either signal.
    Map<String, Object> currentMappings = new HashMap<>();
    currentMappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "tags",
            ImmutableMap.of(
                PROPERTIES_KEY, ImmutableMap.of("name", ImmutableMap.of("type", "keyword")))));

    Map<String, Object> targetMappings = new HashMap<>();
    targetMappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "tags",
            ImmutableMap.of(
                TYPE_KEY,
                "nested",
                PROPERTIES_KEY,
                ImmutableMap.of(
                    "name", ImmutableMap.of("type", "keyword"),
                    "color", ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(
        config.requiresApplyMappings(),
        "Combined type+property change must be detected even when current is implicit object");
    Assert.assertTrue(config.requiresReindex());
    Assert.assertFalse(
        config.isPureMappingsAddition(),
        "Type change makes this non-additive; should require reindex");
  }

  // ---------------------------------------------------------------------------------------------
  // Engine-type round-trip simulations
  //
  // ReindexConfig.normalizeMapForComparison applies its type:object injection universally — it
  // does not depend on engineType. These tests document the mapping shape each search engine
  // typically returns during a round-trip and verify the universal normalization handles all
  // three engines correctly. The "code" side is always assumed to emit implicit-object form
  // (no explicit type when properties is present) — matching V2MappingsBuilder's output.
  // ---------------------------------------------------------------------------------------------

  /**
   * Builds a code-emitted (target) mapping that uses the implicit-object form (no `type` key on
   * properties-bearing nodes). This mirrors what V2MappingsBuilder produces.
   */
  private static Map<String, Object> implicitObjectMapping() {
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partitionSpec",
            ImmutableMap.of(
                PROPERTIES_KEY,
                ImmutableMap.of(
                    "partition", ImmutableMap.of("type", "keyword"),
                    "timePartition", ImmutableMap.of("type", "keyword")))));
    return mappings;
  }

  /**
   * Builds a stored mapping in the explicit-object shape (ES8-style) — every properties-bearing
   * node has an explicit `"type": "object"` added by ES8's round-trip behaviour.
   */
  private static Map<String, Object> explicitObjectMapping() {
    Map<String, Object> mappings = new HashMap<>();
    Map<String, Object> partitionSpec = new HashMap<>();
    partitionSpec.put(TYPE_KEY, "object");
    partitionSpec.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partition", ImmutableMap.of("type", "keyword"),
            "timePartition", ImmutableMap.of("type", "keyword")));
    mappings.put(PROPERTIES_KEY, ImmutableMap.of("partitionSpec", partitionSpec));
    return mappings;
  }

  @Test
  void testEngineRoundTrip_OpenSearch_PreservesImplicitObject() {
    // OpenSearch preserves implicit-object form on object round-trips.
    // The universal normalization should be a no-op (both sides already match).
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(implicitObjectMapping())
            .targetMappings(implicitObjectMapping())
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "OpenSearch preserves implicit-object form on round-trip — both sides should match");
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testEngineRoundTrip_ES8_AddsExplicitTypeObject_ResolvedByNormalization() {
    // ES8 round-trip: stored mapping gains "type":"object" automatically.
    // Code still emits implicit-object form. Without the universal fix this would be a
    // perpetual diff (the PFP-3594 loop). With the fix, normalization adds type:object to
    // the implicit (target) side, making them equivalent.
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(explicitObjectMapping()) // ES8-style stored shape
            .targetMappings(implicitObjectMapping()) // code-emitted shape
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "PFP-3594 fix: ES8 round-trip drift must NOT produce a synthetic mapping diff");
    Assert.assertFalse(
        config.requiresReindex(), "No real schema change — must not trigger reindex on ES8");
  }

  @Test
  void testEngineRoundTrip_ES8_RealMappingChangeStillDetected() {
    // Even with the ES8 round-trip drift in play, a real schema change underneath must still
    // be detected. Here current (ES8 stored) has explicit type:object + one inner field, but
    // target (code) has implicit + an additional inner field. The added field must surface.
    Map<String, Object> currentEs8 = new HashMap<>();
    Map<String, Object> currentPartitionSpec = new HashMap<>();
    currentPartitionSpec.put(TYPE_KEY, "object");
    currentPartitionSpec.put(
        PROPERTIES_KEY, ImmutableMap.of("partition", ImmutableMap.of("type", "keyword")));
    currentEs8.put(PROPERTIES_KEY, ImmutableMap.of("partitionSpec", currentPartitionSpec));

    Map<String, Object> targetCode = new HashMap<>();
    targetCode.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partitionSpec",
            ImmutableMap.of(
                PROPERTIES_KEY,
                ImmutableMap.of(
                    "partition", ImmutableMap.of("type", "keyword"),
                    "timePartition", ImmutableMap.of("type", "keyword") // new field
                    ))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentEs8)
            .targetMappings(targetCode)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(
        config.requiresApplyMappings(),
        "Real schema change (new inner field) must still be detected on ES8 even when "
            + "the type:object round-trip drift would otherwise mask it");
  }

  @Test
  void testEngineRoundTrip_ImplicitObject_RealMappingChangeStillDetected() {
    // Sanity check that the universal normalization does not inadvertently mask real changes
    // on OpenSearch either.
    Map<String, Object> currentOpenSearch = implicitObjectMapping();

    Map<String, Object> targetCode = new HashMap<>();
    targetCode.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "partitionSpec",
            ImmutableMap.of(
                PROPERTIES_KEY,
                ImmutableMap.of(
                    "partition", ImmutableMap.of("type", "keyword"),
                    "timePartition", ImmutableMap.of("type", "keyword"),
                    "extra", ImmutableMap.of("type", "long") // new field
                    ))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentOpenSearch)
            .targetMappings(targetCode)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(
        config.requiresApplyMappings(),
        "Real schema change must still be detected on OpenSearch — universal "
            + "normalization is mathematically incapable of masking a content diff");
  }

  @Test
  void testEngineRoundTrip_ES8_NestedTypeNotMisIdentified() {
    // ES8 returns "type":"nested" for nested fields just as it was sent. The universal
    // normalization must not misclassify a nested field as object even when both sides have
    // properties.
    Map<String, Object> nestedMapping = new HashMap<>();
    nestedMapping.put(
        PROPERTIES_KEY,
        ImmutableMap.of(
            "tags",
            ImmutableMap.of(
                TYPE_KEY,
                "nested",
                PROPERTIES_KEY,
                ImmutableMap.of("name", ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(nestedMapping)
            .targetMappings(nestedMapping)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertFalse(
        config.requiresApplyMappings(),
        "type:nested fields must remain nested through normalization — must not be auto-promoted to object");
  }

  @Test
  void testSettingsComparison() {
    // Arrange
    Settings currentSettings =
        Settings.builder()
            .put("index.refresh_interval", "1s")
            .put("index.number_of_shards", "1")
            .build();

    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put(
        "index",
        ImmutableMap.of(
            "refresh_interval", "5s", // Different
            "number_of_shards", "1" // Same
            ));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.requiresApplySettings());
    Assert.assertFalse(config.requiresReindex()); // refresh_interval is dynamic, no reindex needed
  }

  @Test
  void testStaticSettingsChange() {
    // Arrange
    Settings currentSettings = Settings.builder().put("index.number_of_shards", "1").build();

    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put("index", ImmutableMap.of("number_of_shards", "2")); // Static setting change

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.requiresApplySettings());
    Assert.assertTrue(config.isSettingsReindex());
    Assert.assertTrue(config.requiresReindex()); // Static setting change requires reindex
  }

  @Test
  void testKnnMismatchRequiresSettingsReindexWhenEnabled() {
    Settings currentSettings =
        Settings.builder().put("index.number_of_shards", "1").put("index.knn", "false").build();
    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put("index", ImmutableMap.of("number_of_shards", "1", "knn", true));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    Assert.assertTrue(config.requiresApplySettings());
    Assert.assertTrue(config.isSettingsReindex());
    Assert.assertTrue(config.requiresReindex());
    Assert.assertFalse(config.cannotApplyKnnVectorMappingInPlace());
  }

  @Test
  void testKnnMismatchDoesNotReindexWhenSettingsReindexDisabled() {
    Settings currentSettings = Settings.builder().put("index.number_of_shards", "1").build();
    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put("index", ImmutableMap.of("number_of_shards", "1", "knn", true));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(false)
            .build();

    Assert.assertTrue(config.requiresApplySettings());
    Assert.assertTrue(config.isSettingsReindex());
    Assert.assertFalse(config.requiresReindex());
    Assert.assertTrue(config.cannotApplyKnnVectorMappingInPlace());
  }

  @Test
  void testOmittedTargetKnnDoesNotReindexWhenCurrentKnnFalse() {
    Settings currentSettings =
        Settings.builder().put("index.number_of_shards", "1").put("index.knn", "false").build();
    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put("index", ImmutableMap.of("number_of_shards", "1"));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    Assert.assertFalse(config.requiresApplySettings());
    Assert.assertFalse(config.isSettingsReindex());
    Assert.assertFalse(config.requiresReindex());
    Assert.assertFalse(config.cannotApplyKnnVectorMappingInPlace());
  }

  @Test
  void testMappingsWithoutKnnVectorFieldsDropsVectorLeavesAndKeepsProvenance() {
    Map<String, Object> original =
        ImmutableMap.of(
            PROPERTIES_KEY,
            ImmutableMap.of(
                "urn",
                ImmutableMap.of(TYPE_KEY, "keyword"),
                "resolvedTextSha256",
                ImmutableMap.of(TYPE_KEY, "keyword"),
                "embeddings",
                ImmutableMap.of(
                    PROPERTIES_KEY,
                    ImmutableMap.of(
                        "model_a",
                        ImmutableMap.of(
                            PROPERTIES_KEY,
                            ImmutableMap.of(
                                "vector",
                                ImmutableMap.of(
                                    TYPE_KEY,
                                    ReindexConfig.KNN_VECTOR_TYPE,
                                    "dimension",
                                    8,
                                    "method",
                                    ImmutableMap.of("name", "hnsw")),
                                "sourceTextSha256",
                                ImmutableMap.of(TYPE_KEY, "keyword")))))));

    Map<String, Object> stripped = ReindexConfig.mappingsWithoutKnnVectorFields(original);

    Assert.assertTrue(original.toString().contains(ReindexConfig.KNN_VECTOR_TYPE));
    Assert.assertFalse(stripped.toString().contains(ReindexConfig.KNN_VECTOR_TYPE));
    @SuppressWarnings("unchecked")
    Map<String, Object> properties = (Map<String, Object>) stripped.get(PROPERTIES_KEY);
    Assert.assertTrue(properties.containsKey("urn"));
    Assert.assertTrue(properties.containsKey("resolvedTextSha256"));
    Assert.assertTrue(properties.containsKey("embeddings"));
    Assert.assertTrue(ReindexConfig.mappingHasProperties(stripped));
  }

  @Test
  void testAnalysisSettingsChange() {
    // Arrange
    Settings currentSettings =
        Settings.builder()
            .put("index.analysis.analyzer.custom.type", "custom")
            .put("index.analysis.analyzer.custom.tokenizer", "standard")
            .build();

    Map<String, Object> targetSettings = new HashMap<>();
    Map<String, Object> analysisSettings = new HashMap<>();
    analysisSettings.put(
        "analyzer",
        ImmutableMap.of(
            "custom",
            ImmutableMap.of(
                "type", "custom",
                "tokenizer", "keyword" // Different tokenizer
                )));
    targetSettings.put("index", ImmutableMap.of("analysis", analysisSettings));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.requiresApplySettings());
    Assert.assertTrue(config.isSettingsReindex());
    Assert.assertTrue(config.requiresReindex()); // Analysis changes require reindex
  }

  @Test
  void testStructuredPropertyAddition() {
    // Arrange
    Map<String, Object> currentMappings =
        createMappingsWithStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "text")));
    Map<String, Object> targetMappings =
        createMappingsWithStructuredProperties(
            ImmutableMap.of(
                "prop1", ImmutableMap.of("type", "text"),
                "prop2", ImmutableMap.of("type", "keyword") // New property
                ));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableStructuredPropertiesReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.hasNewStructuredProperty());
    Assert.assertTrue(config.isPureStructuredPropertyAddition());
    Assert.assertFalse(config.hasRemovedStructuredProperty());
  }

  @Test
  void testStructuredPropertyAdditionWithDynamicTrue() {
    // Verify new SP detection works when structuredProperties has dynamic=true,
    // matching real V2MappingsBuilder output. This was a bug where calculateMapDifference
    // stripped structuredProperties from the diff because it was dynamic.
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "text")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "prop1", ImmutableMap.of("type", "text"),
                "prop2", ImmutableMap.of("type", "keyword")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableStructuredPropertiesReindex(true)
            .build();

    Assert.assertTrue(config.hasNewStructuredProperty());
    Assert.assertTrue(config.isPureStructuredPropertyAddition());
    Assert.assertFalse(config.hasRemovedStructuredProperty());
  }

  @Test
  void testStructuredPropertyRemovalWithDynamicTrue() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "prop1", ImmutableMap.of("type", "text"),
                "prop2", ImmutableMap.of("type", "keyword")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "text")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableStructuredPropertiesReindex(true)
            .build();

    Assert.assertFalse(config.hasNewStructuredProperty());
    Assert.assertTrue(config.hasRemovedStructuredProperty());
  }

  @Test
  void testStructuredPropertyRemoval() {
    // Arrange
    Map<String, Object> currentMappings =
        createMappingsWithStructuredProperties(
            ImmutableMap.of(
                "prop1", ImmutableMap.of("type", "text"),
                "prop2", ImmutableMap.of("type", "keyword")));
    Map<String, Object> targetMappings =
        createMappingsWithStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "text")) // Removed prop2
            );

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertiesReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.hasRemovedStructuredProperty());
    Assert.assertFalse(config.hasNewStructuredProperty());
    Assert.assertTrue(config.requiresReindex()); // Removal requires reindex
  }

  @Test
  void testTargetWithoutStructuredPropertiesContainerRemovesNoProperty() {
    // LoadIndices builds configs from empty targets only to manage index settings.
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(
                createMappingsWithStructuredProperties(
                    ImmutableMap.of("prop1", ImmutableMap.of("type", "text"))))
            .targetMappings(new HashMap<>())
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertiesReindex(true)
            .build();

    Assert.assertFalse(config.hasRemovedStructuredProperty());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyNumberTypeMismatchFloatVsDoubleRequiresReindex() {
    // Dynamic mapping can lock NUMBER fields as float; definition-driven target is double.
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("io_acryl_privacy_replicationSLA", ImmutableMap.of("type", "float")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("io_acryl_privacy_replicationSLA", ImmutableMap.of("type", "double")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyTypeMismatchReindex(true)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyTypeMismatch());
    Assert.assertFalse(config.hasNewStructuredProperty());
    Assert.assertFalse(config.hasRemovedStructuredProperty());
    Assert.assertFalse(config.isPureStructuredPropertyAddition());
    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyNumberTypeMismatchLongVsDoubleRequiresReindex() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("retentionTime", ImmutableMap.of("type", "long")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("retentionTime", ImmutableMap.of("type", "double")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyTypeMismatchReindex(true)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyTypeMismatch());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyTypeMismatchDoesNotReindexWhenTypeMismatchFlagDisabled() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "float")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "double")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertiesReindex(true)
            .enableStructuredPropertyTypeMismatchReindex(false)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyTypeMismatch());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyMatchingNumberTypesDoNotRequireReindex() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "double")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("prop1", ImmutableMap.of("type", "double")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyTypeMismatchReindex(true)
            .build();

    Assert.assertFalse(config.hasStructuredPropertyTypeMismatch());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyMissingCopyToRequiresReindex() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("myStringProp", ImmutableMap.of("type", "keyword")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type", "keyword", "copy_to", List.of("customFullTextSearchFields"))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyCopyToMismatchReindex(true)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertFalse(config.hasStructuredPropertyTypeMismatch());
    Assert.assertFalse(config.isPureStructuredPropertyAddition());
    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyCopyToMismatchDoesNotReindexWhenFlagDisabled() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("myStringProp", ImmutableMap.of("type", "keyword")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type", "keyword", "copy_to", List.of("customFullTextSearchFields"))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyCopyToMismatchReindex(false)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyMatchingCopyToDoesNotRequireReindex() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of("type", "keyword", "copy_to", "customFullTextSearchFields")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type", "keyword", "copy_to", List.of("customFullTextSearchFields"))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyCopyToMismatchReindex(true)
            .build();

    Assert.assertFalse(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyOptionDiffWithoutCopyToDoesNotRequireReindex() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type", "keyword", "normalizer", "keyword_normalizer", "ignore_above", 256)));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type", "keyword", "normalizer", "other_normalizer", "ignore_above", 512)));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyCopyToMismatchReindex(true)
            .build();

    Assert.assertFalse(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyRemovedCopyToRequiresReindex() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type", "keyword", "copy_to", List.of("customFullTextSearchFields"))));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("myStringProp", ImmutableMap.of("type", "keyword")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyCopyToMismatchReindex(true)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyAnalyzedSubfieldMismatchRequiresReindex() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("myStringProp", ImmutableMap.of("type", "keyword")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type",
                    "keyword",
                    "fields",
                    ImmutableMap.of(
                        "text",
                        ImmutableMap.of("type", "text"),
                        "stemmed",
                        ImmutableMap.of("type", "text"),
                        "keyword",
                        ImmutableMap.of("type", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyCopyToMismatchReindex(true)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testStructuredPropertyCopyToMismatchIsNotPureAddition() {
    Map<String, Object> currentMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of("myStringProp", ImmutableMap.of("type", "keyword")));
    Map<String, Object> targetMappings =
        createMappingsWithDynamicStructuredProperties(
            ImmutableMap.of(
                "myStringProp",
                ImmutableMap.of(
                    "type", "keyword", "copy_to", List.of("customFullTextSearchFields")),
                "newProp",
                ImmutableMap.of("type", "keyword")));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertiesReindex(true)
            .enableStructuredPropertyCopyToMismatchReindex(true)
            .build();

    Assert.assertTrue(config.hasNewStructuredProperty());
    Assert.assertTrue(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertFalse(config.isPureStructuredPropertyAddition());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testVersionedStructuredPropertyTypeMismatchRequiresReindex() {
    Map<String, Object> currentVersioned =
        ImmutableMap.of(
            "io_acryl_privacy_replicationSLA",
            ImmutableMap.of("000", ImmutableMap.of("number", ImmutableMap.of("type", "float"))));
    Map<String, Object> targetVersioned =
        ImmutableMap.of(
            "io_acryl_privacy_replicationSLA",
            ImmutableMap.of("000", ImmutableMap.of("number", ImmutableMap.of("type", "double"))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(createMappingsWithVersionedStructuredProperties(currentVersioned))
            .targetMappings(createMappingsWithVersionedStructuredProperties(targetVersioned))
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .enableStructuredPropertyTypeMismatchReindex(true)
            .build();

    Assert.assertTrue(config.hasStructuredPropertyTypeMismatch());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testVersionedStructuredProperties() {
    // Arrange
    Map<String, Object> versionedProps = new HashMap<>();
    versionedProps.put("urn.version1", ImmutableMap.of("type", "text"));
    versionedProps.put("urn.version2", ImmutableMap.of("type", "keyword"));

    Map<String, Object> currentMappings =
        createMappingsWithVersionedStructuredProperties(versionedProps);

    Map<String, Object> newVersionedProps = new HashMap<>(versionedProps);
    newVersionedProps.put("urn.version3", ImmutableMap.of("type", "long")); // New version
    Map<String, Object> targetMappings =
        createMappingsWithVersionedStructuredProperties(newVersionedProps);

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableStructuredPropertiesReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.hasNewStructuredProperty());
  }

  @Test(expectedExceptions = RuntimeException.class)
  void testForceReindexClassNotFound() throws IllegalAccessException {
    try (MockedStatic<Thread> threadMock = Mockito.mockStatic(Thread.class)) {
      // Arrange
      Thread mockThread = mock(Thread.class);
      threadMock.when(Thread::currentThread).thenReturn(mockThread);

      StackTraceElement[] stackTrace = {
        new StackTraceElement(
            "com.nonexistent.NonExistentClass", "someMethod", "NonExistentClass.java", 100)
      };
      when(mockThread.getStackTrace()).thenReturn(stackTrace);

      ReindexConfig config = ReindexConfig.builder().name(TEST_INDEX_NAME).exists(true).build();

      // Act & Assert
      config.forceReindex();
    }
  }

  @DataProvider(name = "reindexFlagsData")
  public Object[][] provideReindexFlagsData() {
    return new Object[][] {{true}, {false}};
  }

  @Test(dataProvider = "reindexFlagsData")
  void testReindexFlagsWithDifferentSettings(boolean reindexEnabled) {
    // Arrange
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();

    // Modify existing field
    Map<String, Object> targetProperties = (Map<String, Object>) targetMappings.get(PROPERTIES_KEY);
    targetProperties.put("existing_field", ImmutableMap.of("type", "keyword"));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(reindexEnabled)
            .enableIndexSettingsReindex(reindexEnabled)
            .enableStructuredPropertiesReindex(reindexEnabled)
            .build();

    // Assert
    Assert.assertEquals(config.requiresReindex(), reindexEnabled);
    Assert.assertEquals(config.enableIndexMappingsReindex(), reindexEnabled);
    Assert.assertEquals(config.enableIndexSettingsReindex(), reindexEnabled);
    Assert.assertEquals(config.enableStructuredPropertiesReindex(), reindexEnabled);
  }

  @Test
  void testEmptyMappingsAndSettings() {
    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .build();

    // Assert
    Assert.assertFalse(config.requiresReindex());
    Assert.assertFalse(config.requiresApplySettings());
    Assert.assertFalse(config.requiresApplyMappings());
    Assert.assertFalse(config.isPureMappingsAddition());
    Assert.assertFalse(config.isSettingsReindex());
    Assert.assertFalse(config.hasNewStructuredProperty());
    Assert.assertFalse(config.hasRemovedStructuredProperty());
  }

  @Test
  void testNullMappingsHandling() {
    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(null)
            .targetMappings(null)
            .currentSettings(Settings.EMPTY)
            .targetSettings(null)
            .build();

    // Assert
    Assert.assertNotNull(config.currentMappings());
    Assert.assertNotNull(config.targetMappings());
    Assert.assertTrue(config.currentMappings().isEmpty());
    Assert.assertTrue(config.targetMappings().isEmpty());
  }

  @Test
  void testObjectFieldFiltering() {
    // Arrange
    Map<String, Object> currentMappings = new HashMap<>();
    currentMappings.put(
        PROPERTIES_KEY,
        new HashMap<String, Object>() {
          {
            put("regular_field", ImmutableMap.of("type", "text"));
            put("object_field", ImmutableMap.of("type", "object", PROPERTIES_KEY, new HashMap<>()));
          }
        });

    Map<String, Object> targetMappings = new HashMap<>();
    targetMappings.put(
        PROPERTIES_KEY,
        new HashMap<String, Object>() {
          {
            put("regular_field", ImmutableMap.of("type", "keyword")); // Changed
            put(
                "object_field",
                ImmutableMap.of(
                    "type",
                    "object",
                    PROPERTIES_KEY,
                    new HashMap<String, Object>() {
                      {
                        put("nested_field", ImmutableMap.of("type", "text")); // Added nested
                      }
                    }));
          }
        });

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.requiresApplyMappings());
    // Object fields should be filtered from comparison
  }

  @Test
  void testUrn_StopFilterIgnored() {
    // Arrange
    Settings currentSettings =
        Settings.builder()
            .put("index.analysis.filter.urn_stop_filter.type", "stop")
            .put("index.analysis.filter.urn_stop_filter.stopwords", "old_words")
            .build();

    Map<String, Object> targetSettings = new HashMap<>();
    Map<String, Object> analysisSettings = new HashMap<>();
    analysisSettings.put(
        "filter",
        ImmutableMap.of(
            "urn_stop_filter",
            ImmutableMap.of(
                "type", "stop",
                "stopwords", "new_words" // Different but should be ignored
                )));
    targetSettings.put("index", ImmutableMap.of("analysis", analysisSettings));

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    // Assert
    Assert.assertFalse(config.requiresApplySettings()); // Should ignore urn_stop_filter changes
    Assert.assertFalse(config.requiresReindex());
  }

  @DataProvider(name = "indexPatternData")
  public Object[][] provideIndexPatternData() {
    return new Object[][] {
      {"test_index", "test_index*", "test_index_*"},
      {"my-index", "my-index*", "my-index_*"},
      {"a", "a*", "a_*"},
      {"complex_index_name_123", "complex_index_name_123*", "complex_index_name_123_*"}
    };
  }

  @Test(dataProvider = "indexPatternData")
  void testIndexPatternGeneration(
      String indexName, String expectedPattern, String expectedCleanPattern) {
    // Arrange
    ReindexConfig config = ReindexConfig.builder().name(indexName).exists(false).build();

    // Act & Assert
    Assert.assertEquals(config.indexPattern(), expectedPattern);
    Assert.assertEquals(config.indexCleanPattern(), expectedCleanPattern);
  }

  @Test
  void testComplexNestedStructuredProperties() {
    // Arrange
    Map<String, Object> complexVersionedProps = new HashMap<>();
    complexVersionedProps.put(
        "level1",
        ImmutableMap.of(
            PROPERTIES_KEY,
            ImmutableMap.of(
                "level2",
                ImmutableMap.of(
                    PROPERTIES_KEY, ImmutableMap.of("level3", ImmutableMap.of("type", "text"))))));

    Map<String, Object> currentMappings =
        createMappingsWithVersionedStructuredProperties(complexVersionedProps);

    Map<String, Object> newComplexVersionedProps = new HashMap<>(complexVersionedProps);
    newComplexVersionedProps.put(
        "level1_new",
        ImmutableMap.of(
            PROPERTIES_KEY, ImmutableMap.of("level2_new", ImmutableMap.of("type", "keyword"))));
    Map<String, Object> targetMappings =
        createMappingsWithVersionedStructuredProperties(newComplexVersionedProps);

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableStructuredPropertiesReindex(true)
            .build();

    // Assert
    Assert.assertTrue(config.hasNewStructuredProperty());
  }

  @Test
  void testJsonProcessingExceptionHandling() throws JsonProcessingException {
    // This test verifies that JsonProcessingException is properly wrapped
    // We can't easily mock the static OBJECT_MAPPER, so this test ensures the exception handling
    // path exists

    // Arrange
    Settings currentSettings = Settings.builder().put("index.number_of_shards", "1").build();

    Map<String, Object> targetSettings = new HashMap<>();
    targetSettings.put("index", ImmutableMap.of("number_of_shards", "2"));

    // Act & Assert - Should not throw exception even with complex settings
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    Assert.assertNotNull(config);
  }

  // Helper methods

  private Map<String, Object> createBasicMappings() {
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(
        PROPERTIES_KEY,
        new HashMap<String, Object>() {
          {
            put("existing_field", ImmutableMap.of("type", "text"));
            put("another_field", ImmutableMap.of("type", "keyword"));
          }
        });
    return mappings;
  }

  private Map<String, Object> createMappingsWithStructuredProperties(
      Map<String, Object> structuredProps) {
    Map<String, Object> mappings = new HashMap<>();
    Map<String, Object> properties = new HashMap<>();

    Map<String, Object> structuredPropertyMapping = new HashMap<>();
    structuredPropertyMapping.put(PROPERTIES_KEY, structuredProps);

    properties.put(STRUCTURED_PROPERTY_MAPPING_FIELD, structuredPropertyMapping);
    mappings.put(PROPERTIES_KEY, properties);

    return mappings;
  }

  private Map<String, Object> createMappingsWithDynamicStructuredProperties(
      Map<String, Object> structuredProps) {
    Map<String, Object> mappings = new HashMap<>();
    Map<String, Object> properties = new HashMap<>();

    Map<String, Object> structuredPropertyMapping = new HashMap<>();
    structuredPropertyMapping.put("type", "object");
    structuredPropertyMapping.put("dynamic", true);
    structuredPropertyMapping.put(PROPERTIES_KEY, structuredProps);

    properties.put(STRUCTURED_PROPERTY_MAPPING_FIELD, structuredPropertyMapping);
    mappings.put(PROPERTIES_KEY, properties);

    return mappings;
  }

  private Map<String, Object> createMappingsWithVersionedStructuredProperties(
      Map<String, Object> versionedProps) {
    Map<String, Object> mappings = new HashMap<>();
    Map<String, Object> properties = new HashMap<>();

    Map<String, Object> structuredPropertyMapping = new HashMap<>();
    Map<String, Object> structuredProperties = new HashMap<>();

    Map<String, Object> versionedMapping = new HashMap<>();
    versionedMapping.put(PROPERTIES_KEY, versionedProps);

    structuredProperties.put(STRUCTURED_PROPERTY_MAPPING_VERSIONED_FIELD, versionedMapping);
    structuredPropertyMapping.put(PROPERTIES_KEY, structuredProperties);

    properties.put(STRUCTURED_PROPERTY_MAPPING_FIELD, structuredPropertyMapping);
    mappings.put(PROPERTIES_KEY, properties);

    return mappings;
  }

  @Test
  void testBuilderHiddenMethods() {
    // Test that calculated fields cannot be set directly
    ReindexConfig.ReindexConfigBuilder builder = ReindexConfig.builder();

    // These methods should exist but be private/hidden
    // We can't test them directly, but we verify the builder works correctly
    ReindexConfig config = builder.name(TEST_INDEX_NAME).exists(false).build();

    Assert.assertNotNull(config);
  }

  @Test
  void testEqualsGroupWithNestedSettings() {
    // This tests the equalsGroup method indirectly through analysis comparison
    Settings currentSettings =
        Settings.builder()
            .put("index.analysis.analyzer.custom.type", "custom")
            .put("index.analysis.analyzer.custom.tokenizer", "standard")
            .put("index.analysis.analyzer.custom.filter.0", "lowercase")
            .build();

    Map<String, Object> targetSettings = new HashMap<>();
    Map<String, Object> analysisSettings = new HashMap<>();
    analysisSettings.put(
        "analyzer",
        ImmutableMap.of(
            "custom",
            ImmutableMap.of(
                "type", "custom",
                "tokenizer", "standard",
                "filter", Arrays.asList("lowercase"))));
    targetSettings.put("index", ImmutableMap.of("analysis", analysisSettings));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .build();

    // Should detect that settings are equal
    Assert.assertFalse(config.requiresApplySettings());
  }

  @Test
  void testEngineRoundTrip_ES8_AnalyzerTypeCustom_IgnoredWhenTargetOmitsType() {
    // V2LegacySettingsBuilder emits analyzers without "type"; ES8 persists type=custom.
    Settings currentSettings =
        Settings.builder()
            .put("index.analysis.analyzer.browse_path_hierarchy.type", "custom")
            .put("index.analysis.analyzer.browse_path_hierarchy.tokenizer", "path_hierarchy")
            .put("index.analysis.analyzer.partial.type", "custom")
            .put("index.analysis.analyzer.partial.tokenizer", "main_tokenizer")
            .put("index.analysis.analyzer.partial.filter.0", "asciifolding")
            .put("index.analysis.analyzer.partial.filter.1", "autocomplete_custom_delimiter")
            .put("index.analysis.analyzer.partial.filter.2", "lowercase")
            .put("index.analysis.filter.autocomplete_custom_delimiter.type", "word_delimiter")
            .put("index.analysis.filter.autocomplete_custom_delimiter.preserve_original", "true")
            .put("index.analysis.filter.autocomplete_custom_delimiter.split_on_numerics", "false")
            .put(
                "index.analysis.filter.autocomplete_custom_delimiter.split_on_case_change", "false")
            .build();

    Map<String, Object> targetSettings =
        ImmutableMap.of(
            "index",
            ImmutableMap.of(
                "analysis",
                ImmutableMap.of(
                    "analyzer",
                    ImmutableMap.of(
                        "browse_path_hierarchy",
                        ImmutableMap.of("tokenizer", "path_hierarchy"),
                        "partial",
                        ImmutableMap.of(
                            "tokenizer",
                            "main_tokenizer",
                            "filter",
                            Arrays.asList(
                                "asciifolding", "autocomplete_custom_delimiter", "lowercase"))),
                    "filter",
                    ImmutableMap.of(
                        "autocomplete_custom_delimiter",
                        ImmutableMap.of(
                            "type",
                            "word_delimiter",
                            "preserve_original",
                            true,
                            "split_on_numerics",
                            false,
                            "split_on_case_change",
                            false)))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .settingsComparisonShim(es8SettingsComparisonShim())
            .build();

    Assert.assertFalse(
        config.requiresApplySettings(),
        "ES8-injected analyzer type=custom must not force analysis settings reindex");
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testEngineRoundTrip_ES8_AnalyzerTypeCustom_TriggersReindexWithoutShim() {
    Settings currentSettings =
        Settings.builder()
            .put("index.analysis.analyzer.browse_path_hierarchy.type", "custom")
            .put("index.analysis.analyzer.browse_path_hierarchy.tokenizer", "path_hierarchy")
            .build();

    Map<String, Object> targetSettings =
        ImmutableMap.of(
            "index",
            ImmutableMap.of(
                "analysis",
                ImmutableMap.of(
                    "analyzer",
                    ImmutableMap.of(
                        "browse_path_hierarchy", ImmutableMap.of("tokenizer", "path_hierarchy")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .build();

    Assert.assertTrue(
        config.requiresApplySettings(),
        "Without ES8 shim, injected type=custom must be treated as a settings drift");
  }

  @Test
  void testEngineRoundTrip_ES8_AnalyzerRealChangeStillDetected() {
    Settings currentSettings =
        Settings.builder()
            .put("index.analysis.analyzer.partial.type", "custom")
            .put("index.analysis.analyzer.partial.tokenizer", "main_tokenizer")
            .build();

    Map<String, Object> targetSettings =
        ImmutableMap.of(
            "index",
            ImmutableMap.of(
                "analysis",
                ImmutableMap.of(
                    "analyzer",
                    ImmutableMap.of("partial", ImmutableMap.of("tokenizer", "keyword")))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .settingsComparisonShim(es8SettingsComparisonShim())
            .build();

    Assert.assertTrue(
        config.requiresApplySettings(), "Real analyzer tokenizer change must still be detected");
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testEngineRoundTrip_ES8_CaseInsensitiveBooleanValuesEqual() {
    Settings currentSettings =
        Settings.builder()
            .put("index.analysis.filter.autocomplete_custom_delimiter.preserve_original", "True")
            .build();

    Map<String, Object> targetSettings =
        ImmutableMap.of(
            "index",
            ImmutableMap.of(
                "analysis",
                ImmutableMap.of(
                    "filter",
                    ImmutableMap.of(
                        "autocomplete_custom_delimiter",
                        ImmutableMap.of("preserve_original", true)))));

    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(new HashMap<>())
            .currentSettings(currentSettings)
            .targetSettings(targetSettings)
            .enableIndexSettingsReindex(true)
            .settingsComparisonShim(es8SettingsComparisonShim())
            .build();

    Assert.assertFalse(
        config.requiresApplySettings(),
        "ES8 shim should treat True/true as equal for boolean settings");
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testFlattenStructuredPropertyPathDepthLimit() {
    // Create deeply nested structure that should hit the depth limit
    Map<String, Object> deeplyNested = new HashMap<>();
    Map<String, Object> current = deeplyNested;

    // Create 6 levels deep (should be limited to 5)
    for (int i = 0; i < 6; i++) {
      Map<String, Object> next = new HashMap<>();
      current.put("level" + i, next);
      current = next;
    }
    current.put("final", ImmutableMap.of("type", "text"));

    Map<String, Object> versionedProps = new HashMap<>();
    versionedProps.put("deep", deeplyNested);

    Map<String, Object> mappings = createMappingsWithVersionedStructuredProperties(versionedProps);

    // Should not throw exception due to depth limiting
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(new HashMap<>())
            .targetMappings(mappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .build();

    Assert.assertNotNull(config);
  }

  @Test
  void testDynamicFieldsIgnoredInMappingComparison() {
    // Arrange - Create mappings with dynamic fields that differ
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();

    // Add dynamic field to current mappings
    Map<String, Object> currentProperties =
        (Map<String, Object>) currentMappings.get(PROPERTIES_KEY);
    Map<String, Object> currentDynamicField = new HashMap<>();
    currentDynamicField.put("type", "object");
    currentDynamicField.put("dynamic", true);
    currentDynamicField.put("properties", new HashMap<>());
    currentProperties.put("ownerTypes", currentDynamicField);

    // Add dynamic field to target mappings with different properties
    Map<String, Object> targetProperties = (Map<String, Object>) targetMappings.get(PROPERTIES_KEY);
    Map<String, Object> targetDynamicField = new HashMap<>();
    targetDynamicField.put("type", "object");
    targetDynamicField.put("dynamic", true);
    Map<String, Object> targetDynamicProperties = new HashMap<>();
    targetDynamicProperties.put(
        "urn:li:ownershipType:__system__none", ImmutableMap.of("type", "keyword"));
    targetDynamicField.put("properties", targetDynamicProperties);
    targetProperties.put("ownerTypes", targetDynamicField);

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    // Assert - Dynamic field differences should be ignored
    Assert.assertFalse(config.requiresApplyMappings());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testOwnerTypesFieldWithoutDynamicPropertyIgnored() {
    // Arrange - Simulate the real scenario where current mapping has properties but no dynamic=true
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();

    // Current mapping: ownerTypes has properties but no dynamic=true (like in the real scenario)
    Map<String, Object> currentProperties =
        (Map<String, Object>) currentMappings.get(PROPERTIES_KEY);
    Map<String, Object> currentOwnerTypes = new HashMap<>();
    currentOwnerTypes.put("type", "object");
    // Note: NO dynamic=true in current mapping
    Map<String, Object> currentOwnerTypesProperties = new HashMap<>();
    currentOwnerTypesProperties.put(
        "urn:li:ownershipType:__system__none",
        ImmutableMap.of(
            "fields",
            ImmutableMap.of("keyword", ImmutableMap.of("ignore_above", 256, "type", "keyword")),
            "type",
            "text"));
    currentOwnerTypesProperties.put(
        "urn:li:ownershipType:__system__technical_owner",
        ImmutableMap.of(
            "fields",
            ImmutableMap.of("keyword", ImmutableMap.of("ignore_above", 256, "type", "keyword")),
            "type",
            "text"));
    currentOwnerTypes.put("properties", currentOwnerTypesProperties);
    currentProperties.put("ownerTypes", currentOwnerTypes);

    // Target mapping: ownerTypes should be dynamic (from configuration)
    Map<String, Object> targetProperties = (Map<String, Object>) targetMappings.get(PROPERTIES_KEY);
    Map<String, Object> targetOwnerTypes = new HashMap<>();
    targetOwnerTypes.put("type", "object");
    targetOwnerTypes.put("dynamic", true); // This is what the configuration should generate
    targetProperties.put("ownerTypes", targetOwnerTypes);

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    // Assert - ownerTypes differences should be ignored because it's dynamic in target
    Assert.assertFalse(config.requiresApplyMappings());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testNestedAspectsOwnerTypesIgnored() {
    // Arrange - Simulate the real scenario from the log where _aspects contains ownerTypes
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();

    // Current mapping: _aspects.businessAttributeRef.ownerTypes has properties but no dynamic=true
    Map<String, Object> currentProperties =
        (Map<String, Object>) currentMappings.get(PROPERTIES_KEY);
    Map<String, Object> currentAspects = new HashMap<>();
    currentAspects.put("type", "object");
    Map<String, Object> currentAspectsProperties = new HashMap<>();

    Map<String, Object> currentBusinessAttributeRef = new HashMap<>();
    currentBusinessAttributeRef.put("type", "object");
    Map<String, Object> currentBusinessAttributeRefProperties = new HashMap<>();

    Map<String, Object> currentOwnerTypes = new HashMap<>();
    currentOwnerTypes.put("type", "object");
    // Note: NO dynamic=true in current mapping, but has properties
    Map<String, Object> currentOwnerTypesProperties = new HashMap<>();
    currentOwnerTypesProperties.put(
        "urn:li:ownershipType:__system__none",
        ImmutableMap.of(
            "fields",
            ImmutableMap.of("keyword", ImmutableMap.of("ignore_above", 256, "type", "keyword")),
            "type",
            "text"));
    currentOwnerTypes.put("properties", currentOwnerTypesProperties);
    currentBusinessAttributeRefProperties.put("ownerTypes", currentOwnerTypes);
    currentBusinessAttributeRef.put("properties", currentBusinessAttributeRefProperties);
    currentAspectsProperties.put("businessAttributeRef", currentBusinessAttributeRef);
    currentAspects.put("properties", currentAspectsProperties);
    currentProperties.put("_aspects", currentAspects);

    // Target mapping: _aspects.businessAttributeRef.ownerTypes should be dynamic
    Map<String, Object> targetProperties = (Map<String, Object>) targetMappings.get(PROPERTIES_KEY);
    Map<String, Object> targetAspects = new HashMap<>();
    targetAspects.put("type", "object");
    Map<String, Object> targetAspectsProperties = new HashMap<>();

    Map<String, Object> targetBusinessAttributeRef = new HashMap<>();
    targetBusinessAttributeRef.put("type", "object");
    Map<String, Object> targetBusinessAttributeRefProperties = new HashMap<>();

    Map<String, Object> targetOwnerTypes = new HashMap<>();
    targetOwnerTypes.put("type", "object");
    targetOwnerTypes.put("dynamic", true); // This is what the configuration should generate
    targetBusinessAttributeRefProperties.put("ownerTypes", targetOwnerTypes);
    targetBusinessAttributeRef.put("properties", targetBusinessAttributeRefProperties);
    targetAspectsProperties.put("businessAttributeRef", targetBusinessAttributeRef);
    targetAspects.put("properties", targetAspectsProperties);
    targetProperties.put("_aspects", targetAspects);

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    // Assert - _aspects.businessAttributeRef.ownerTypes differences should be ignored because it's
    // dynamic in target
    Assert.assertFalse(config.requiresApplyMappings());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testStructuredPropertiesIgnoredInMappingComparison() {
    // Arrange - Create mappings with structured properties that differ
    Map<String, Object> currentMappings = createBasicMappings();
    Map<String, Object> targetMappings = createBasicMappings();

    // Add structured properties to current mappings
    Map<String, Object> currentProperties =
        (Map<String, Object>) currentMappings.get(PROPERTIES_KEY);
    Map<String, Object> currentStructuredProps = new HashMap<>();
    currentStructuredProps.put("type", "object");
    currentStructuredProps.put("dynamic", true);
    currentStructuredProps.put("properties", new HashMap<>());
    currentProperties.put(STRUCTURED_PROPERTY_MAPPING_FIELD, currentStructuredProps);

    // Add structured properties to target mappings with different properties
    Map<String, Object> targetProperties = (Map<String, Object>) targetMappings.get(PROPERTIES_KEY);
    Map<String, Object> targetStructuredProps = new HashMap<>();
    targetStructuredProps.put("type", "object");
    targetStructuredProps.put("dynamic", true);
    Map<String, Object> targetStructuredProperties = new HashMap<>();
    targetStructuredProperties.put("newProp", ImmutableMap.of("type", "keyword"));
    targetStructuredProps.put("properties", targetStructuredProperties);
    targetProperties.put(STRUCTURED_PROPERTY_MAPPING_FIELD, targetStructuredProps);

    // Act
    ReindexConfig config =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(currentMappings)
            .targetMappings(targetMappings)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    // Assert - Structured properties differences should be ignored (since they're dynamic)
    Assert.assertFalse(config.requiresApplyMappings());
  }

  /**
   * TEXT-shaped field mapping: a keyword parent with a `.keyword` sub-field, both carrying the same
   * {@code ignore_above} guard. {@code ignoreAbove} of null omits the guard entirely.
   */
  private static Map<String, Object> textFieldMapping(Integer ignoreAbove) {
    Map<String, Object> keywordSubField = new HashMap<>();
    keywordSubField.put(TYPE_KEY, "keyword");
    Map<String, Object> mapping = new HashMap<>();
    mapping.put(TYPE_KEY, "keyword");
    mapping.put("normalizer", "keyword_normalizer");
    if (ignoreAbove != null) {
      mapping.put(IGNORE_ABOVE_KEY, ignoreAbove);
      keywordSubField.put(IGNORE_ABOVE_KEY, ignoreAbove);
    }
    mapping.put("fields", ImmutableMap.of("keyword", keywordSubField));
    return mapping;
  }

  private static Map<String, Object> mappingsWithFields(Map<String, Object> fields) {
    Map<String, Object> mappings = new HashMap<>();
    mappings.put(PROPERTIES_KEY, new HashMap<>(fields));
    return mappings;
  }

  private static ReindexConfig buildMappingDiffConfig(
      Map<String, Object> currentMappings, Map<String, Object> targetMappings) {
    return ReindexConfig.builder()
        .name(TEST_INDEX_NAME)
        .exists(true)
        .currentMappings(currentMappings)
        .targetMappings(targetMappings)
        .currentSettings(Settings.EMPTY)
        .targetSettings(new HashMap<>())
        .enableIndexMappingsReindex(true)
        .build();
  }

  @DataProvider(name = "inPlaceIgnoreAboveChanges")
  public Object[][] inPlaceIgnoreAboveChanges() {
    return new Object[][] {
      {"raise", 8191, 32766},
      {"lower", 32766, 8191},
      {"add where absent", null, 8191},
    };
  }

  @Test(dataProvider = "inPlaceIgnoreAboveChanges")
  void testIgnoreAboveChangeAppliedInPlace(String label, Integer current, Integer target) {
    ReindexConfig config =
        buildMappingDiffConfig(
            mappingsWithFields(ImmutableMap.of("description", textFieldMapping(current))),
            mappingsWithFields(ImmutableMap.of("description", textFieldMapping(target))));

    Assert.assertTrue(config.requiresApplyMappings(), label);
    Assert.assertTrue(config.isInPlaceMappingParameterUpdate(), label);
    Assert.assertTrue(config.requiresMappingReconciliation(), label);
    Assert.assertFalse(config.requiresReindex(), label);
    Assert.assertFalse(config.requiresDataBackfill(), label);
  }

  @Test
  void testIgnoreAboveRemovalStillRequiresReindex() {
    // Removing the guard makes writes stricter — oversized values would be rejected outright.
    ReindexConfig config =
        buildMappingDiffConfig(
            mappingsWithFields(ImmutableMap.of("description", textFieldMapping(8191))),
            mappingsWithFields(ImmutableMap.of("description", textFieldMapping(null))));

    Assert.assertTrue(config.requiresApplyMappings());
    Assert.assertFalse(config.isInPlaceMappingParameterUpdate());
    Assert.assertFalse(config.requiresMappingReconciliation());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testIgnoreAboveChangeOnSubFieldOnlyAppliedInPlace() {
    Map<String, Object> current = textFieldMapping(8191);
    Map<String, Object> target = textFieldMapping(8191);
    target.put("fields", ImmutableMap.of("keyword", ImmutableMap.of(TYPE_KEY, "keyword")));

    // Removal on the sub-field is still a removal.
    ReindexConfig removal =
        buildMappingDiffConfig(
            mappingsWithFields(ImmutableMap.of("description", current)),
            mappingsWithFields(ImmutableMap.of("description", target)));
    Assert.assertFalse(removal.isInPlaceMappingParameterUpdate());
    Assert.assertTrue(removal.requiresReindex());

    // A value change confined to the sub-field is applyable.
    Map<String, Object> subFieldChanged = textFieldMapping(8191);
    subFieldChanged.put(
        "fields",
        ImmutableMap.of("keyword", ImmutableMap.of(TYPE_KEY, "keyword", IGNORE_ABOVE_KEY, 32766)));
    ReindexConfig config =
        buildMappingDiffConfig(
            mappingsWithFields(ImmutableMap.of("description", textFieldMapping(8191))),
            mappingsWithFields(ImmutableMap.of("description", subFieldChanged)));
    Assert.assertTrue(config.isInPlaceMappingParameterUpdate());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testIgnoreAboveChangeAlongsideNewFieldNeedsBackfillButNoReindex() {
    ReindexConfig config =
        buildMappingDiffConfig(
            mappingsWithFields(ImmutableMap.of("description", textFieldMapping(8191))),
            mappingsWithFields(
                ImmutableMap.of(
                    "description",
                    textFieldMapping(32766),
                    "newField",
                    ImmutableMap.of(TYPE_KEY, "keyword"))));

    Assert.assertTrue(config.isInPlaceMappingParameterUpdate());
    Assert.assertFalse(config.requiresReindex());
    // The added field still needs a backfill — _reindex/put-mapping can't populate it.
    Assert.assertTrue(config.requiresDataBackfill());
  }

  @Test
  void testIgnoreAboveChangeWithOtherModificationRequiresReindex() {
    ReindexConfig config =
        buildMappingDiffConfig(
            mappingsWithFields(
                ImmutableMap.of(
                    "description",
                    textFieldMapping(8191),
                    "otherField",
                    ImmutableMap.of(TYPE_KEY, "text"))),
            mappingsWithFields(
                ImmutableMap.of(
                    "description",
                    textFieldMapping(32766),
                    "otherField",
                    ImmutableMap.of(TYPE_KEY, "keyword"))));

    Assert.assertFalse(config.isInPlaceMappingParameterUpdate());
    Assert.assertTrue(config.requiresReindex());
    Assert.assertTrue(config.requiresDataBackfill());
  }

  @Test
  void testPureAdditionIsNotClassifiedAsInPlaceParameterUpdate() {
    ReindexConfig config =
        buildMappingDiffConfig(
            mappingsWithFields(ImmutableMap.of("description", textFieldMapping(8191))),
            mappingsWithFields(
                ImmutableMap.of(
                    "description",
                    textFieldMapping(8191),
                    "newField",
                    ImmutableMap.of(TYPE_KEY, "keyword"))));

    Assert.assertTrue(config.isPureMappingsAddition());
    Assert.assertFalse(config.isInPlaceMappingParameterUpdate());
    Assert.assertFalse(config.requiresMappingReconciliation());
    Assert.assertFalse(config.requiresReindex());
  }

  // Versioned structured properties as each side really sees them: the mappings builder emits the
  // field under one dotted key, Elasticsearch returns it as nested objects under "properties".
  private static final String VERSIONED_NAME = "logicalDatasetBusinessName";
  private static final String VERSION = "10000000000000";
  private static final Map<String, Object> KEYWORD_FIELD =
      ImmutableMap.of(
          "type", "keyword",
          "normalizer", "keyword_normalizer",
          "fields", ImmutableMap.of("keyword", ImmutableMap.of("type", "keyword")));

  private static Map<String, Object> builderVersionedMappings(
      String name, Map<String, Object> field) {
    return structuredPropertyContainer(
        ImmutableMap.of(String.join(".", "_versioned", name, VERSION, "string"), field));
  }

  private static Map<String, Object> elasticsearchVersionedMappings(
      String name, Map<String, Object> field) {
    return structuredPropertyContainer(
        ImmutableMap.of(
            "_versioned",
            ImmutableMap.of(
                "properties",
                ImmutableMap.of(
                    name,
                    ImmutableMap.of(
                        "properties",
                        ImmutableMap.of(
                            VERSION,
                            ImmutableMap.of("properties", ImmutableMap.of("string", field))))))));
  }

  private static Map<String, Object> structuredPropertyContainer(Map<String, Object> properties) {
    return ImmutableMap.of(
        "properties",
        ImmutableMap.of(
            STRUCTURED_PROPERTY_MAPPING_FIELD,
            ImmutableMap.of("type", "object", "dynamic", false, "properties", properties)));
  }

  private static ReindexConfig versionedConfig(
      Map<String, Object> currentMappings, Map<String, Object> targetMappings) {
    return ReindexConfig.builder()
        .name(TEST_INDEX_NAME)
        .exists(true)
        .currentMappings(currentMappings)
        .targetMappings(targetMappings)
        .currentSettings(Settings.EMPTY)
        .targetSettings(new HashMap<>())
        .enableIndexMappingsReindex(true)
        .enableStructuredPropertiesReindex(true)
        .enableStructuredPropertyTypeMismatchReindex(true)
        .enableStructuredPropertyCopyToMismatchReindex(true)
        .build();
  }

  @Test
  void testUnchangedVersionedStructuredPropertyDoesNotRequireReindex() {
    ReindexConfig config =
        versionedConfig(
            elasticsearchVersionedMappings(VERSIONED_NAME, KEYWORD_FIELD),
            builderVersionedMappings(VERSIONED_NAME, KEYWORD_FIELD));

    Assert.assertFalse(config.hasRemovedStructuredProperty());
    Assert.assertFalse(config.hasNewStructuredProperty());
    Assert.assertFalse(config.hasStructuredPropertyTypeMismatch());
    Assert.assertFalse(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertFalse(config.requiresReindex());
  }

  @Test
  void testTextMappedVersionedStructuredPropertyRequiresReindex() {
    Map<String, Object> dynamicText =
        ImmutableMap.of(
            "type",
            "text",
            "fields",
            ImmutableMap.of("keyword", ImmutableMap.of("type", "keyword", "ignore_above", 256)));

    ReindexConfig config =
        versionedConfig(
            elasticsearchVersionedMappings(VERSIONED_NAME, dynamicText),
            builderVersionedMappings(VERSIONED_NAME, KEYWORD_FIELD));

    Assert.assertTrue(config.hasStructuredPropertyTypeMismatch());
    Assert.assertFalse(config.hasRemovedStructuredProperty());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testVersionedStructuredPropertyCopyToMismatchRequiresReindex() {
    Map<String, Object> withCopyTo = new HashMap<>(KEYWORD_FIELD);
    withCopyTo.put("copy_to", List.of("customFullTextSearchFields"));

    ReindexConfig config =
        versionedConfig(
            elasticsearchVersionedMappings(VERSIONED_NAME, KEYWORD_FIELD),
            builderVersionedMappings(VERSIONED_NAME, withCopyTo));

    Assert.assertTrue(config.hasStructuredPropertyCopyToMismatch());
    Assert.assertFalse(config.hasRemovedStructuredProperty());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testRemovedVersionedStructuredPropertyRequiresReindex() {
    ReindexConfig config =
        versionedConfig(
            elasticsearchVersionedMappings(VERSIONED_NAME, KEYWORD_FIELD),
            structuredPropertyContainer(ImmutableMap.of()));

    Assert.assertTrue(config.hasRemovedStructuredProperty());
    Assert.assertTrue(config.requiresReindex());
  }

  @Test
  void testNewVersionedStructuredPropertyIsAppliedInPlace() {
    ReindexConfig config =
        versionedConfig(
            elasticsearchVersionedMappings(VERSIONED_NAME, KEYWORD_FIELD),
            structuredPropertyContainer(
                ImmutableMap.of(
                    String.join(".", "_versioned", VERSIONED_NAME, VERSION, "string"),
                    KEYWORD_FIELD,
                    String.join(".", "_versioned", "otherProperty", VERSION, "string"),
                    KEYWORD_FIELD)));

    Assert.assertTrue(config.hasNewStructuredProperty());
    Assert.assertFalse(config.hasRemovedStructuredProperty());
    Assert.assertTrue(config.isPureStructuredPropertyAddition());
    Assert.assertFalse(config.requiresReindex());
  }

  private static final Map<String, Object> HASHED_MAPPINGS =
      Map.of(
          PROPERTIES_KEY,
          Map.of(
              "urn", Map.of(TYPE_KEY, "keyword"),
              "name", Map.of(TYPE_KEY, "text", "analyzer", "word_delimited")));

  private static final Map<String, Object> HASHED_INDEX_SETTINGS =
      Map.of(
          "number_of_shards",
          1,
          "analysis",
          Map.of(
              "analyzer",
              Map.of(
                  "word_delimited",
                  Map.of("type", "custom", "filter", List.of("lowercase", "asciifolding")))));

  private static Settings hashedCurrentSettings() {
    return Settings.builder()
        .put("index.number_of_shards", "1")
        .put("index.analysis.analyzer.word_delimited.type", "custom")
        .putList("index.analysis.analyzer.word_delimited.filter", "lowercase", "asciifolding")
        .build();
  }

  private static ReindexConfig hashedConfig(
      Map<String, Object> mappings,
      Map<String, Object> indexSettings,
      Settings currentSettings,
      boolean mappingsReindex) {
    return ReindexConfig.builder()
        .name(TEST_INDEX_NAME)
        .exists(true)
        .currentMappings(mappings)
        .targetMappings(mappings)
        .targetSettings(Map.<String, Object>of("index", indexSettings))
        .currentSettings(currentSettings)
        .enableIndexMappingsReindex(mappingsReindex)
        .build();
  }

  private static ReindexConfig hashedConfig() {
    return hashedConfig(HASHED_MAPPINGS, HASHED_INDEX_SETTINGS, hashedCurrentSettings(), true);
  }

  private static Map<String, Object> with(Map<String, Object> map, String key, Object value) {
    Map<String, Object> copy = new LinkedHashMap<>(map);
    copy.put(key, value);
    return copy;
  }

  @Test
  void testStateHashesDoNotDependOnMapOrder() {
    Map<String, Object> reordered = new LinkedHashMap<>();
    Map<String, Object> properties = new LinkedHashMap<>();
    properties.put("name", Map.of("analyzer", "word_delimited", TYPE_KEY, "text"));
    properties.put("urn", Map.of(TYPE_KEY, "keyword"));
    reordered.put(PROPERTIES_KEY, properties);

    ReindexConfig config =
        hashedConfig(reordered, HASHED_INDEX_SETTINGS, hashedCurrentSettings(), true);

    Assert.assertEquals(config.targetStateHash(), hashedConfig().targetStateHash());
    Assert.assertEquals(config.currentStateHash(), hashedConfig().currentStateHash());
  }

  @Test
  void testStateHashesIgnoreWhatNeverRequiresAReindex() {
    // A fill completes with _meta.migration incomplete and catch-up flips it to complete; replicas,
    // refresh interval, uuid and creation date never require a reindex either.
    Map<String, Object> stamped =
        with(HASHED_MAPPINGS, "_meta", Map.of("migration", "complete", "idScheme", "sha256"));
    Map<String, Object> dynamicSettings =
        with(with(HASHED_INDEX_SETTINGS, "number_of_replicas", 2), "refresh_interval", "30s");
    Settings volatileSettings =
        Settings.builder()
            .put(hashedCurrentSettings())
            .put("index.number_of_replicas", "2")
            .put("index.refresh_interval", "30s")
            .put("index.uuid", "abc123")
            .put("index.creation_date", "1679000000000")
            .build();

    ReindexConfig config = hashedConfig(stamped, dynamicSettings, volatileSettings, true);

    Assert.assertEquals(config.targetStateHash(), hashedConfig().targetStateHash());
    Assert.assertEquals(config.currentStateHash(), hashedConfig().currentStateHash());
  }

  @Test
  void testStateHashesFollowMappingProperties() {
    Map<String, Object> changed =
        Map.of(PROPERTIES_KEY, Map.of("urn", Map.of(TYPE_KEY, "keyword")));

    ReindexConfig config =
        hashedConfig(changed, HASHED_INDEX_SETTINGS, hashedCurrentSettings(), true);

    Assert.assertNotEquals(config.targetStateHash(), hashedConfig().targetStateHash());
    Assert.assertNotEquals(config.currentStateHash(), hashedConfig().currentStateHash());
  }

  @Test
  void testStateHashesFollowStaticSettings() {
    ReindexConfig config =
        hashedConfig(
            HASHED_MAPPINGS,
            with(HASHED_INDEX_SETTINGS, "number_of_shards", 3),
            Settings.builder()
                .put(hashedCurrentSettings())
                .put("index.number_of_shards", "3")
                .build(),
            true);

    Assert.assertNotEquals(config.targetStateHash(), hashedConfig().targetStateHash());
    Assert.assertNotEquals(config.currentStateHash(), hashedConfig().currentStateHash());
  }

  @Test
  void testStateHashesFollowAnalysis() {
    ReindexConfig config =
        hashedConfig(
            HASHED_MAPPINGS,
            with(
                HASHED_INDEX_SETTINGS,
                "analysis",
                Map.of(
                    "analyzer",
                    Map.of("word_delimited", Map.of("type", "custom", "filter", List.of())))),
            Settings.builder()
                .put("index.number_of_shards", "1")
                .put("index.analysis.analyzer.word_delimited.type", "custom")
                .putList("index.analysis.analyzer.word_delimited.filter", "lowercase")
                .build(),
            true);

    Assert.assertNotEquals(config.targetStateHash(), hashedConfig().targetStateHash());
    Assert.assertNotEquals(config.currentStateHash(), hashedConfig().currentStateHash());
  }

  @Test
  void testTargetStateHashFollowsTheReindexSwitches() {
    ReindexConfig disabled =
        hashedConfig(HASHED_MAPPINGS, HASHED_INDEX_SETTINGS, hashedCurrentSettings(), false);

    Assert.assertNotEquals(disabled.targetStateHash(), hashedConfig().targetStateHash());
    Assert.assertEquals(disabled.currentStateHash(), hashedConfig().currentStateHash());
  }

  @Test
  void testStateHashesIgnoreStructuredPropertiesAndUrnStopFilter() {
    // requiresReindex ignores both, so a structured property added live or a new entity's stop
    // filter must not rebuild an index whose rebuild already completed.
    Map<String, Object> withStructuredProperty =
        Map.of(
            PROPERTIES_KEY,
            Map.of(
                "urn", Map.of(TYPE_KEY, "keyword"),
                "name", Map.of(TYPE_KEY, "text", "analyzer", "word_delimited"),
                "structuredProperties",
                    Map.of(
                        TYPE_KEY,
                        "object",
                        PROPERTIES_KEY,
                        Map.of("io_acme_owner", Map.of(TYPE_KEY, "keyword")))));
    Settings withStopFilter =
        Settings.builder()
            .put(hashedCurrentSettings())
            .put("index.analysis.filter.urn_stop_filter.type", "stop")
            .put("index.analysis.filter.urn_stop_filter.stopwords", "new_entity")
            .build();

    ReindexConfig live =
        ReindexConfig.builder()
            .name(TEST_INDEX_NAME)
            .exists(true)
            .currentMappings(withStructuredProperty)
            .targetMappings(HASHED_MAPPINGS)
            .targetSettings(Map.<String, Object>of("index", HASHED_INDEX_SETTINGS))
            .currentSettings(withStopFilter)
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertEquals(live.currentStateHash(), hashedConfig().currentStateHash());
    Assert.assertEquals(live.targetStateHash(), hashedConfig().targetStateHash());
  }

  @Test
  void testTargetStateHashIgnoresUrnStopFilterInTargetSettings() {
    Map<String, Object> targetSettings =
        with(
            HASHED_INDEX_SETTINGS,
            "analysis",
            Map.of(
                "analyzer",
                Map.of(
                    "word_delimited",
                    Map.of("type", "custom", "filter", List.of("lowercase", "asciifolding"))),
                "filter",
                Map.of("urn_stop_filter", Map.of("type", "stop", "stopwords", "new_entity"))));

    ReindexConfig config =
        hashedConfig(HASHED_MAPPINGS, targetSettings, hashedCurrentSettings(), true);

    Assert.assertEquals(config.targetStateHash(), hashedConfig().targetStateHash());
  }

  @Test
  void testTargetStateHashFollowsTheSettingsComparisonRulesNotTheClientClass() {
    SearchClientShim<?> sameRules = mock(SearchClientShim.class);
    when(sameRules.comparisonId()).thenReturn("strict");
    SearchClientShim<?> otherRules = mock(SearchClientShim.class);
    when(otherRules.comparisonId()).thenReturn("other-rules");

    String strict = hashedConfig().targetStateHash();

    Assert.assertEquals(hashedConfigComparedBy(sameRules).targetStateHash(), strict);
    Assert.assertNotEquals(hashedConfigComparedBy(otherRules).targetStateHash(), strict);
  }

  @Test
  void testMovingCopyToFromRootToAspectRequiresReindexNotPutMapping() {
    Map<String, Object> before =
        Map.of(
            "properties",
            Map.of(
                "type",
                Map.of("type", "keyword", "ignore_above", 8191, "copy_to", List.of("other")),
                "_aspects",
                Map.of(
                    "properties",
                    Map.of(
                        "mlModelProperties",
                        Map.of(
                            "properties",
                            Map.of(
                                "type",
                                Map.of(
                                    "type", "keyword", "index", false, "doc_values", false)))))));
    Map<String, Object> after =
        Map.of(
            "properties",
            Map.of(
                "type",
                Map.of("type", "keyword", "ignore_above", 8191),
                "_aspects",
                Map.of(
                    "properties",
                    Map.of(
                        "mlModelProperties",
                        Map.of(
                            "properties",
                            Map.of(
                                "type",
                                Map.of(
                                    "type",
                                    "keyword",
                                    "index",
                                    false,
                                    "doc_values",
                                    false,
                                    "copy_to",
                                    List.of("other"))))))));

    ReindexConfig moved =
        ReindexConfig.builder()
            .name("entityindex_v3")
            .exists(true)
            .currentMappings(before)
            .targetMappings(after)
            .currentSettings(Settings.EMPTY)
            .targetSettings(new HashMap<>())
            .enableIndexMappingsReindex(true)
            .build();

    Assert.assertTrue(moved.requiresApplyMappings());
    Assert.assertFalse(moved.isPureMappingsAddition());
    Assert.assertFalse(moved.isInPlaceMappingParameterUpdate());
    Assert.assertTrue(moved.requiresReindex());
  }

  private static ReindexConfig hashedConfigComparedBy(SearchClientShim<?> comparison) {
    return ReindexConfig.builder()
        .name(TEST_INDEX_NAME)
        .exists(true)
        .currentMappings(HASHED_MAPPINGS)
        .targetMappings(HASHED_MAPPINGS)
        .targetSettings(Map.<String, Object>of("index", HASHED_INDEX_SETTINGS))
        .currentSettings(hashedCurrentSettings())
        .enableIndexMappingsReindex(true)
        .settingsComparisonShim(comparison)
        .build();
  }

  @Test
  void testTargetStateHashFollowsUnknownDataHandling() {
    String tolerant = hashedConfig().targetStateHash();
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    Assert.assertNotEquals(hashedConfig().targetStateHash(), tolerant);
  }
}

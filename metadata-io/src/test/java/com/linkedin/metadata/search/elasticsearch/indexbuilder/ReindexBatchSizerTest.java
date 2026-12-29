package com.linkedin.metadata.search.elasticsearch.indexbuilder;

import static org.testng.Assert.assertEquals;

import com.linkedin.metadata.config.search.ModelEmbeddingConfig;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.testng.annotations.Test;

public class ReindexBatchSizerTest {

  private static final long TARGET_BYTES = 64L * 1024 * 1024;

  private static SemanticSearchConfiguration semantic(Map<String, Integer> modelDimensions) {
    SemanticSearchConfiguration semantic = new SemanticSearchConfiguration();
    Map<String, ModelEmbeddingConfig> models = new LinkedHashMap<>();
    modelDimensions.forEach(
        (key, dimension) -> {
          ModelEmbeddingConfig model = new ModelEmbeddingConfig();
          model.setVectorDimension(dimension);
          models.put(key, model);
        });
    semantic.setModels(models);
    return semantic;
  }

  private static Map<String, Object> mappingWith(String... modelKeys) {
    Map<String, Object> models = new LinkedHashMap<>();
    for (String key : modelKeys) {
      models.put(key, Map.of("type", "object"));
    }
    return Map.of("properties", Map.of("embeddings", Map.of("properties", models)));
  }

  private static long documentBytes(long vectorValuesPerChunk) {
    return documentBytes(ReindexBatchSizer.WORST_CASE_CHUNKS, vectorValuesPerChunk);
  }

  private static long documentBytes(int chunks, long vectorValuesPerChunk) {
    return ReindexBatchSizer.BASE_DOCUMENT_BYTES
        + chunks * vectorValuesPerChunk * ReindexBatchSizer.BYTES_PER_VECTOR_VALUE;
  }

  @Test
  public void aDestinationWithoutEmbeddingsHasNoEstimate() {
    assertEquals(
        ReindexBatchSizer.estimatedDocumentBytes(
            semantic(Map.of("cohere_embed_v3", 1024)),
            Map.of("properties", Map.of("urn", Map.of())),
            0),
        0L);
  }

  @Test
  public void theLargestMappedModelBoundsTheEstimate() {
    SemanticSearchConfiguration semantic =
        semantic(Map.of("cohere_embed_v3", 1024, "text_embedding_3_large", 3072));

    assertEquals(
        ReindexBatchSizer.estimatedDocumentBytes(
            semantic, mappingWith("cohere_embed_v3", "text_embedding_3_large"), 0),
        documentBytes(3072));
    assertEquals(
        ReindexBatchSizer.estimatedDocumentBytes(semantic, mappingWith("cohere_embed_v3"), 0),
        documentBytes(1024));
  }

  @Test
  public void aMappedModelMissingFromTheConfigurationAddsNothing() {
    assertEquals(
        ReindexBatchSizer.estimatedDocumentBytes(
            semantic(Map.of()), mappingWith("cohere_embed_v3"), 0),
        0L);
  }

  @Test
  public void theAssumedChunkCountReplacesTheWorstCase() {
    assertEquals(
        ReindexBatchSizer.estimatedDocumentBytes(
            semantic(Map.of("cohere_embed_v3", 1024)), mappingWith("cohere_embed_v3"), 100),
        documentBytes(100, 1024));
  }

  @Test
  public void noAssumedChunkCountAssumesTheWorstCase() {
    assertEquals(
        ReindexBatchSizer.estimatedDocumentBytes(
            semantic(Map.of("cohere_embed_v3", 1024)), mappingWith("cohere_embed_v3"), 0),
        documentBytes(ReindexBatchSizer.WORST_CASE_CHUNKS, 1024));
  }

  @Test
  public void theBatchShrinksToFitTheByteTargetAcrossSlices() {
    long document = documentBytes(1024);
    long target = 16 * TARGET_BYTES;

    int oneSlice = ReindexBatchSizer.batchSize(5000, target, 10, 1, document);
    int fourSlices = ReindexBatchSizer.batchSize(5000, target, 10, 4, document);

    assertEquals(oneSlice, (int) (target / document));
    assertEquals(fourSlices, (int) (target / 4 / document));
  }

  @Test
  public void theBatchNeverGrowsPastTheConfiguredSize() {
    assertEquals(ReindexBatchSizer.batchSize(50, TARGET_BYTES, 10, 1, 1024), 50);
  }

  @Test
  public void theBatchNeverShrinksBelowTheFloor() {
    assertEquals(ReindexBatchSizer.batchSize(5000, TARGET_BYTES, 10, 8, 50L * 1024 * 1024), 10);
  }

  @Test
  public void theFloorNeverExceedsTheConfiguredSize() {
    assertEquals(ReindexBatchSizer.batchSize(5, TARGET_BYTES, 10, 8, 50L * 1024 * 1024), 5);
  }

  @Test
  public void noTargetOrNoEstimateLeavesTheConfiguredSize() {
    assertEquals(ReindexBatchSizer.batchSize(5000, 0, 10, 1, 1_000_000), 5000);
    assertEquals(ReindexBatchSizer.batchSize(5000, TARGET_BYTES, 10, 1, 0), 5000);
  }

  @Test
  public void aRetryHalvesTheBatchDownToTheFloor() {
    assertEquals(ReindexBatchSizer.reduced(100, 10, 5000), 50);
    assertEquals(ReindexBatchSizer.reduced(15, 10, 5000), 10);
    assertEquals(ReindexBatchSizer.reduced(10, 10, 5000), 10);
  }

  @Test
  public void aRetryNeverGrowsPastTheConfiguredSize() {
    assertEquals(ReindexBatchSizer.reduced(5, 10, 5), 5);
    assertEquals(ReindexBatchSizer.reduced(8, 10, 8), 8);
  }

  @Test
  public void aRetryAfterLostBulksHalvesTheAttemptNotTheConfiguredSize() {
    // The attempt ran at 40; halving the configured 5000 would enlarge the retry.
    assertEquals(ReindexBatchSizer.retryBatchSize(40, true, 10, 5000), 20);
  }

  @Test
  public void aRetryAfterAStallKeepsTheAttemptSize() {
    assertEquals(ReindexBatchSizer.retryBatchSize(40, false, 10, 5000), 40);
  }

  @Test
  public void aRetryNeverRaisesAnIndexOverrideBelowTheFloor() {
    assertEquals(ReindexBatchSizer.retryBatchSize(5, true, 10, 5), 5);
  }

  @Test
  public void anExplicitOverrideActsAsACeilingForByteSizing() {
    // Byte sizing wants 200 docs, but an index override of 50 caps it; if byte sizing wants 20,
    // byte sizing wins.
    assertEquals(ReindexBatchSizer.batchSize(50, 100L * 1024 * 1024, 10, 1, 512L * 1024), 50);
    assertEquals(ReindexBatchSizer.batchSize(50, 10L * 1024 * 1024, 10, 1, 512L * 1024), 20);
  }

  @Test
  public void aRetryKeepsAtLeastOneDocument() {
    assertEquals(ReindexBatchSizer.reduced(1, 0, 5000), 1);
    assertEquals(ReindexBatchSizer.reduced(1, 10, 0), 1);
  }
}

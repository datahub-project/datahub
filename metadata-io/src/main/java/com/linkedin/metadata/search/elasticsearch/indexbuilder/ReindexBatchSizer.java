package com.linkedin.metadata.search.elasticsearch.indexbuilder;

import com.linkedin.metadata.config.search.ModelEmbeddingConfig;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.search.elasticsearch.index.entity.SemanticEmbeddingMappings;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nonnull;

/**
 * Sizes the scroll batch of a reindex so one bulk fits the cluster's indexing-pressure limit.
 *
 * <p>A reindex batch is a document count, but what a node rejects is bytes. Documents that carry
 * embedding vectors are large and vary widely, so the size is bounded from the configuration: the
 * largest model the destination maps, an assumed chunk count, and about {@link
 * #BYTES_PER_VECTOR_VALUE} bytes of JSON per vector value. The stored documents are not measured.
 * The bound is a worst case, so a batch that still fails is shrunk by the retry back-off.
 */
final class ReindexBatchSizer {

  /** JSON text of one float, as the bulk body carries it. */
  static final long BYTES_PER_VECTOR_VALUE = 12;

  /** Everything in a document that is not a vector. */
  static final long BASE_DOCUMENT_BYTES = 32L * 1024;

  /** Chunks, each with its own vector, a document is assumed to carry. */
  static final int ASSUMED_CHUNKS = 200;

  private ReindexBatchSizer() {}

  /**
   * Worst-case bytes of one document in the destination, or 0 when it cannot hold vectors. A
   * destination holds one model's vectors per document, so the largest mapped model bounds it.
   */
  static long estimatedDocumentBytes(
      @Nonnull SemanticSearchConfiguration semanticSearch,
      @Nonnull Map<String, Object> destinationMappings) {
    Map<String, ModelEmbeddingConfig> models = semanticSearch.getModels();
    if (models == null) {
      return 0;
    }
    long largestDimension = 0;
    for (String model : mappedModels(destinationMappings)) {
      ModelEmbeddingConfig modelConfig = models.get(model);
      if (modelConfig != null) {
        largestDimension = Math.max(largestDimension, modelConfig.getVectorDimension());
      }
    }
    if (largestDimension == 0) {
      return 0;
    }
    return BASE_DOCUMENT_BYTES + ASSUMED_CHUNKS * largestDimension * BYTES_PER_VECTOR_VALUE;
  }

  /**
   * The batch that keeps one bulk per slice within the byte target, never above the configured
   * batch and never below the floor.
   */
  static int batchSize(
      int configuredBatchSize,
      long targetBytes,
      int minBatchSize,
      int slices,
      long estimatedDocumentBytes) {
    if (targetBytes <= 0 || estimatedDocumentBytes <= 0) {
      return configuredBatchSize;
    }
    long bytesPerSlice = targetBytes / Math.max(1, slices);
    long fitting = bytesPerSlice / estimatedDocumentBytes;
    long floor = Math.min(Math.max(1, minBatchSize), configuredBatchSize);
    return (int) Math.max(floor, Math.min(configuredBatchSize, fitting));
  }

  /** Half the batch, for a retry after a bulk that did not fit. */
  static int reduced(int batchSize, int minBatchSize) {
    return Math.max(Math.max(1, minBatchSize), batchSize / 2);
  }

  @Nonnull
  private static Set<String> mappedModels(@Nonnull Map<String, Object> mappings) {
    if (!(mappings.get("properties") instanceof Map<?, ?> fields)
        || !(fields.get(SemanticEmbeddingMappings.EMBEDDINGS_FIELD) instanceof Map<?, ?> embeddings)
        || !(embeddings.get("properties") instanceof Map<?, ?> models)) {
      return Set.of();
    }
    Set<String> keys = new TreeSet<>();
    models.keySet().forEach(key -> keys.add(String.valueOf(key)));
    return keys;
  }
}

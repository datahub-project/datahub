package com.linkedin.metadata.config.search;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder(toBuilder = true)
public class IndexConfiguration {
  private static final ObjectMapper BATCH_SIZE_MAPPER = new ObjectMapper();
  private static final TypeReference<Map<String, Object>> RAW_MAP = new TypeReference<>() {};

  /** The trailing {@code _<epoch millis>} that a rebuilt index name carries. */
  private static final String REBUILD_TIMESTAMP_SUFFIX = "_\\d+$";

  /**
   * The sanitized upgrade version appended by incremental rebuilds. A dotted version (e.g. {@code
   * 0_13_1-0} or {@code v2_5_0-1}) or an untagged git hash (e.g. {@code abcdef1-0}) or a bare
   * number (e.g. {@code 1-0}). Requiring that shape avoids matching sibling indices like {@code
   * datasetindex_v2_semantic}.
   */
  private static final Pattern REBUILD_VERSION_SUFFIX =
      Pattern.compile("^(?:v?\\d+_\\d+[0-9a-z_-]*|(?:\\d+|[0-9a-f]{7,40})-\\d+)$");

  /**
   * IndexConvention naming prefix (e.g. {@code prod} -> {@code prod_datasetindex_v2}). Unrelated to
   * the RestClient path prefix, which is part of each cluster's URI.
   */
  private String prefix;

  private int minSearchFilterLength;

  // Reindex configuration flags
  private boolean enableSettingsReindex;
  private boolean enableMappingsReindex;

  /**
   * Effective shard/replica counts for one cluster. Not bound from {@code elasticsearch.index} —
   * sizing is per cluster, so these are populated by {@link
   * SearchClusterSettings#effectiveIndex(IndexConfiguration)}.
   */
  private int numShards;

  private int numReplicas;
  private int numRetries;
  private int refreshIntervalSeconds;

  /**
   * Per-service refresh intervals. Not a Java default: {@code application.yaml} binds the seconds.
   * {@link #refreshIntervalSeconds} is no longer read when writing {@code index.refresh_interval}.
   */
  private RefreshIntervals refreshIntervals;

  private int maxReindexHours;
  private String mainTokenizer;

  // Index limits
  private int maxArrayLength;
  private int maxObjectKeys;
  private int maxValueLength;

  /**
   * On a structuredProperties RESTATE with no previous value, null mapped fields the aspect does
   * not set. Off leaves those fields in the index until a write that has the previous aspect.
   */
  @Builder.Default private boolean structuredPropertyRestateEnabled = true;

  /**
   * How long a search index's structured-property field names stay cached. Used only while {@link
   * #structuredPropertyRestateEnabled} is on.
   */
  @Builder.Default private int structuredPropertyMappingCacheTtlSeconds = 300;

  /**
   * Batch sizes that apply to one index regardless of the configured batch size, keyed by logical
   * index name (the name without the tenant prefix). A built-in entry caps the batch size: it never
   * raises the configured value.
   */
  public static final Map<String, Integer> DEFAULT_BATCH_SIZE_OVERRIDES =
      Map.of("datajob_datahubingestioncheckpointaspect_v1", 10);

  /**
   * JSON object of logical index name to batch size, e.g. {@code {"datajob_foo_v1": 50}}. An entry
   * replaces the configured batch size for that index. Null when unset.
   */
  private String batchSizeOverrides;

  public String getFinalPrefix() {
    if (prefix == null || prefix.isEmpty()) {
      return "";
    } else {
      return prefix + "_";
    }
  }

  /**
   * The batch size for one index. A user override replaces {@code configuredBatchSize}. A built-in
   * entry caps it at the built-in value. Any other index gets {@code configuredBatchSize}.
   *
   * @param indexName a physical or logical index name; the tenant prefix and a rebuild's trailing
   *     timestamp are ignored
   */
  public int batchSizeFor(@Nullable String indexName, int configuredBatchSize) {
    final int configured = Math.max(1, configuredBatchSize);
    if (indexName == null) {
      return configured;
    }
    final String logicalName = logicalName(indexName);
    final Integer userOverride =
        findOverride(parseBatchSizeOverrides(batchSizeOverrides), logicalName);
    if (userOverride != null) {
      return userOverride;
    }
    final Integer builtIn = findOverride(DEFAULT_BATCH_SIZE_OVERRIDES, logicalName);
    return builtIn == null ? configured : Math.min(configured, builtIn);
  }

  /** Parses {@link #batchSizeOverrides}. Null, blank, or {@code #{null}} means none. */
  public static Map<String, Integer> parseBatchSizeOverrides(@Nullable String json) {
    if (json == null || json.isBlank() || isUnsetOverride(json)) {
      return Map.of();
    }
    final Map<String, Object> raw;
    try {
      raw = BATCH_SIZE_MAPPER.readValue(json, RAW_MAP);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("batchSizeOverrides is not a JSON object: " + json, e);
    }
    if (raw == null) {
      return Map.of();
    }
    final Map<String, Integer> parsed = new LinkedHashMap<>();
    for (Map.Entry<String, Object> entry : raw.entrySet()) {
      final String key = entry.getKey().trim().toLowerCase(Locale.ROOT);
      if (key.isEmpty()) {
        throw new IllegalArgumentException("batchSizeOverrides has a blank index name");
      }
      if (parsed.put(key, requirePositiveBatchSize(entry.getKey(), entry.getValue())) != null) {
        throw new IllegalArgumentException(
            "batchSizeOverrides names index '" + key + "' more than once");
      }
    }
    return Map.copyOf(parsed);
  }

  private String logicalName(String indexName) {
    String name = indexName.toLowerCase(Locale.ROOT);
    final String tenantPrefix = getFinalPrefix().toLowerCase(Locale.ROOT);
    if (!tenantPrefix.isEmpty() && name.startsWith(tenantPrefix)) {
      name = name.substring(tenantPrefix.length());
    }
    return name;
  }

  @Nullable
  private static Integer findOverride(Map<String, Integer> overrides, String logicalName) {
    final Integer exact = overrides.get(logicalName);
    if (exact != null) {
      return exact;
    }
    final String withoutTimestamp = logicalName.replaceFirst(REBUILD_TIMESTAMP_SUFFIX, "");
    if (withoutTimestamp.equals(logicalName)) {
      return null;
    }
    final Integer rebuilt = overrides.get(withoutTimestamp);
    if (rebuilt != null) {
      return rebuilt;
    }
    // Incremental rebuilds append _<sanitizedVersion>_<timestamp> (e.g. _0_13_1-0_1765000000000).
    Integer best = null;
    int bestLength = -1;
    for (Map.Entry<String, Integer> entry : overrides.entrySet()) {
      final String key = entry.getKey();
      if (withoutTimestamp.startsWith(key + "_")
          && key.length() > bestLength
          && REBUILD_VERSION_SUFFIX
              .matcher(withoutTimestamp.substring(key.length() + 1))
              .matches()) {
        best = entry.getValue();
        bestLength = key.length();
      }
    }
    return best;
  }

  private static boolean isUnsetOverride(String json) {
    final String trimmed = json.trim();
    // Configuration-property binding does not evaluate the SpEL default #{null}.
    return "null".equals(trimmed) || "#{null}".equals(trimmed);
  }

  private static int requirePositiveBatchSize(String key, Object value) {
    if (!(value instanceof Number number)
        || number.doubleValue() != number.longValue()
        || number.longValue() < 1
        || number.longValue() > Integer.MAX_VALUE) {
      throw new IllegalArgumentException(
          "batchSizeOverrides for '" + key + "' must be a positive whole number");
    }
    return number.intValue();
  }
}

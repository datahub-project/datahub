package com.linkedin.metadata.search.elasticsearch.indexbuilder;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.search.utils.ESUtils.COPY_TO;
import static com.linkedin.metadata.search.utils.ESUtils.FIELDS;
import static com.linkedin.metadata.search.utils.ESUtils.IGNORE_ABOVE;
import static com.linkedin.metadata.search.utils.ESUtils.PROPERTIES;
import static com.linkedin.metadata.search.utils.ESUtils.TYPE;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;
import com.linkedin.metadata.search.elasticsearch.index.entity.SemanticEmbeddingMappings;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.utils.elasticsearch.EntityIndexVersion;
import com.linkedin.metadata.utils.elasticsearch.IndexSettingsComparison;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.util.Pair;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Getter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.common.settings.Settings;

@Slf4j
@Builder
@Getter
@Accessors(fluent = true)
public class ReindexConfig {

  public static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  static {
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    OBJECT_MAPPER
        .getFactory()
        .setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxSize).build());
  }

  /*
    Most index settings are default values and populated by Elastic. This list is an include list to determine which
    settings we care about when a difference is present.
  */
  public static final List<String> SETTINGS_DYNAMIC = ImmutableList.of("refresh_interval");
  // These setting require reindex
  public static final List<String> SETTINGS_STATIC = ImmutableList.of("number_of_shards", "knn");
  private static final String URN_STOP_FILTER = "urn_stop_filter";

  /** Flattened settings key prefix of the urn stop filter, as stored on the live index. */
  private static final String URN_STOP_FILTER_PATH = "filter." + URN_STOP_FILTER + ".";

  public static final List<String> SETTINGS =
      Stream.concat(SETTINGS_DYNAMIC.stream(), SETTINGS_STATIC.stream())
          .collect(Collectors.toList());

  /**
   * Settings that are omitted from most indices. OpenSearch reports {@code index.knn: false} on
   * ordinary indices, so treating a missing target value as a diff would reindex the fleet.
   */
  public static final Set<String> SETTINGS_OPTIONAL_WHEN_ABSENT_FROM_TARGET = Set.of("knn");

  public static final String KNN_VECTOR_TYPE = "knn_vector";

  /**
   * Mapping parameters that Elasticsearch/OpenSearch accept on an <i>existing</i> field via {@code
   * PUT /<index>/_mapping}. A modified field whose changed leaf keys are all in this set can be
   * applied live instead of forcing a reindex.
   *
   * <p>{@code ignore_above} sits on the keyword surface of TEXT / TEXT_PARTIAL / WORD_GRAM, which
   * exist on nearly every index — so classifying a change to it as reindex-requiring makes {@code
   * system-update} attempt to rebuild the whole fleet at once.
   */
  public static final Set<String> IN_PLACE_UPDATABLE_MAPPING_PARAMETERS = Set.of(IGNORE_ABOVE);

  private final String name;
  private final boolean exists;
  private final Settings currentSettings;
  private final Map<String, Object> targetSettings;
  private final Map<String, Object> currentMappings;
  private final Map<String, Object> targetMappings;
  private final boolean enableIndexMappingsReindex;
  private final boolean enableIndexSettingsReindex;
  private final boolean enableStructuredPropertiesReindex;
  private final boolean enableStructuredPropertyTypeMismatchReindex;
  private final boolean enableStructuredPropertyCopyToMismatchReindex;
  private final String version;

  /* Calculated */
  /** The settings comparison the decision used, as one input of {@link #targetStateHash()}. */
  private final String settingsComparisonMode;

  private boolean requiresReindex;
  private boolean requiresApplySettings;
  private boolean requiresApplyMappings;
  private final boolean isPureMappingsAddition;

  /**
   * True when the mapping diff modifies existing fields but every modification is confined to an
   * in-place updatable mapping parameter (see {@link #IN_PLACE_UPDATABLE_MAPPING_PARAMETERS}). Such
   * a diff is applied with a single {@code PutMappingRequest} — no reindex and no backfill. New
   * fields may be present alongside, since adding fields is already an in-place operation.
   *
   * <p>Removals are excluded: dropping {@code ignore_above} makes writes <i>stricter</i> and would
   * reintroduce immense-term rejections on indices that currently carry the guard.
   */
  private final boolean isInPlaceMappingParameterUpdate;

  /**
   * True when existing documents should eventually be rebuilt under an in-place mapping parameter
   * update. Applying the mapping live only changes how subsequent writes are indexed, so a
   * controlled incremental rebuild is required for consistent historical search behavior.
   */
  private final boolean requiresMappingReconciliation;

  private final boolean isSettingsReindex;
  private final boolean hasNewStructuredProperty;
  private final boolean isPureStructuredPropertyAddition;
  private final boolean hasRemovedStructuredProperty;

  /**
   * True when a structured property field exists in both current and target mappings but with a
   * different Elasticsearch {@code type} (e.g. dynamic {@code float}/{@code long} vs intended
   * {@code double} for NUMBER properties). Type changes require reindex; put-mapping cannot change
   * an existing field type.
   */
  private final boolean hasStructuredPropertyTypeMismatch;

  /**
   * True when a structured property field exists in both current and target mappings but the {@code
   * copy_to} targets differ. Absent {@code copy_to} is an empty set. A put-mapping does not
   * backfill already-copied values, so the difference requires a full reindex.
   */
  private final boolean hasStructuredPropertyCopyToMismatch;

  /**
   * True when this is a V2 base entity index whose live mapping declares a semantic-only root field
   * ({@code embeddings}, {@code skipReason}, {@code skippedAt}) that the target does not. The
   * semantic sidecar holds those, and a base index that maps them dynamically rejects multi-chunk
   * vectors on Elasticsearch 8. A field only the live index has never shows up as a mapping diff,
   * so without this flag the index would keep it and its stored vectors until some other change
   * rebuilt it.
   */
  private final boolean hasLeakedSemanticFields;

  /**
   * True when the mapping diff contains new or modified fields that are NOT structured properties.
   * New fields come from new {@code @Searchable} annotations and require backfill because the ES
   * {@code _reindex} API only copies existing doc fields.
   */
  private final boolean requiresDataBackfill;

  private void restrictedMethod() throws IllegalAccessException {
    String allowed = "ReindexDebugStep";
    if (!isCalledFromReindexDebugStep(allowed)) {
      throw new IllegalAccessException("This method can only be called from " + allowed);
    }
  }

  private boolean isCalledFromReindexDebugStep(String step) {
    StackTraceElement[] stackTrace = Thread.currentThread().getStackTrace();
    return Arrays.stream(stackTrace)
        .anyMatch(
            element -> {
              try {
                return Class.forName(element.getClassName()).getSimpleName().equals(step);
              } catch (ClassNotFoundException e) {
                throw new RuntimeException(e);
              }
            });
  }

  public void forceReindex() throws IllegalAccessException {
    restrictedMethod();
    requiresReindex = true;
    requiresApplyMappings = true;
    requiresApplySettings = true;
  }

  /**
   * True when target settings want {@code index.knn: true}, the live index does not have it, and a
   * reindex will not run. OpenSearch rejects in-place {@code knn_vector} mapping updates in that
   * state.
   */
  public boolean cannotApplyKnnVectorMappingInPlace() {
    return !requiresReindex
        && targetRequestsIndexKnn(targetSettings)
        && !isCurrentIndexKnnEnabled(currentSettings);
  }

  public static boolean targetRequestsIndexKnn(@Nullable Map<String, Object> targetSettings) {
    if (targetSettings == null) {
      return false;
    }
    Object index = targetSettings.get("index");
    if (!(index instanceof Map)) {
      return false;
    }
    Object knn = ((Map<?, ?>) index).get("knn");
    return knn != null && Boolean.parseBoolean(knn.toString());
  }

  public static boolean isCurrentIndexKnnEnabled(@Nullable Settings currentSettings) {
    if (currentSettings == null) {
      return false;
    }
    String value = currentSettings.get("index.knn");
    return value != null && Boolean.parseBoolean(value);
  }

  /**
   * Deep-copy {@code mappings} and drop any field whose mapping type is {@code knn_vector}, plus
   * object parents left empty. Does not mutate the input (reindex/createIndex still need the
   * original target mappings).
   */
  @SuppressWarnings("unchecked")
  @Nonnull
  public static Map<String, Object> mappingsWithoutKnnVectorFields(
      @Nullable Map<String, Object> mappings) {
    if (mappings == null || mappings.isEmpty()) {
      return new HashMap<>();
    }
    Map<String, Object> copy = OBJECT_MAPPER.convertValue(mappings, Map.class);
    removeKnnVectorFields(copy);
    return copy;
  }

  /**
   * Copy of {@code targetMappings} for a put-mapping onto an index whose live mappings are {@code
   * currentMappings}, without the structured-property fields the index already maps. Put-mapping
   * cannot change a mapped field's type or analyzer, and an index can hold a field dynamically
   * mapped as text, float or long where its definition maps keyword or double, so sending the
   * definition mapping would fail the request. A left-out field keeps its live mapping until a
   * reindex rebuilds the index from the target, so only new structured-property fields are added in
   * place; a parameter change to a mapped field, such as {@code ignore_above} or a new subfield,
   * waits for that reindex too. Fields match by id: a versioned field the target names with one
   * dotted key matches the nested objects the index reports for it.
   */
  @SuppressWarnings("unchecked")
  static Map<String, Object> mappingsWithoutMappedStructuredPropertyFields(
      @Nonnull Map<String, Object> targetMappings, @Nullable Map<String, Object> currentMappings) {
    Set<String> mapped = structuredPropertyFieldIds(currentMappings);
    if (mapped.isEmpty()
        || !(targetMappings.get(PROPERTIES) instanceof Map<?, ?> properties)
        || !(properties.get(STRUCTURED_PROPERTY_MAPPING_FIELD) instanceof Map<?, ?> container)) {
      return targetMappings;
    }
    Map<String, Object> newFields = new HashMap<>();
    CalculatedBuilder.structuredPropertyFieldMappings(targetMappings)
        .forEach(
            (field, mapping) -> {
              if (!mapped.contains(field)) {
                newFields.put(field, mapping);
              }
            });
    Map<String, Object> structuredProperties = new HashMap<>((Map<String, Object>) container);
    structuredProperties.put(PROPERTIES, newFields);
    Map<String, Object> putProperties = new HashMap<>((Map<String, Object>) properties);
    putProperties.put(STRUCTURED_PROPERTY_MAPPING_FIELD, structuredProperties);
    Map<String, Object> putMappings = new HashMap<>(targetMappings);
    putMappings.put(PROPERTIES, putProperties);
    return putMappings;
  }

  /**
   * Put-mapping body holding only the target's structured-property container, with its {@code type}
   * and {@code dynamic} parameters and the fields {@code targetMappings} declares and {@code
   * currentMappings} does not map, or an empty map when there are none. Put-mapping merges, so
   * every field the body leaves out keeps its live mapping.
   */
  @SuppressWarnings("unchecked")
  static Map<String, Object> unmappedStructuredPropertyFieldsOnly(
      @Nonnull Map<String, Object> targetMappings, @Nullable Map<String, Object> currentMappings) {
    Map<String, Object> putMappings =
        mappingsWithoutMappedStructuredPropertyFields(targetMappings, currentMappings);
    if (structuredPropertyFieldIds(putMappings).isEmpty()) {
      return Map.of();
    }
    Object container =
        ((Map<String, Object>) putMappings.get(PROPERTIES)).get(STRUCTURED_PROPERTY_MAPPING_FIELD);
    return Map.of(PROPERTIES, Map.of(STRUCTURED_PROPERTY_MAPPING_FIELD, container));
  }

  /**
   * Ids of the structured-property fields {@code mappings} declares, as the mapping diff names
   * them.
   */
  static Set<String> structuredPropertyFieldIds(@Nullable Map<String, Object> mappings) {
    return CalculatedBuilder.structuredPropertyFieldMappings(mappings).keySet();
  }

  /**
   * Fields present in both current and target structured-property mappings with the same {@code
   * type} whose {@code ignore_above} differs, or whose subfields other than {@code text} and {@code
   * stemmed} differ in name, {@code type} or {@code ignore_above}: for example after the keyword
   * length limit changes. Other parameters are not compared, so how an engine reports a mapping
   * cannot make every run log a difference.
   */
  static Set<String> structuredPropertyParameterDifferences(
      Map<String, Object> current, Map<String, Object> target) {
    Map<String, Object> targetFields = CalculatedBuilder.structuredPropertyFieldMappings(target);
    Set<String> differences = new TreeSet<>();
    CalculatedBuilder.structuredPropertyFieldMappings(current)
        .forEach(
            (field, currentMapping) -> {
              Object targetMapping = targetFields.get(field);
              if (targetMapping == null
                  || !Objects.equals(
                      CalculatedBuilder.extractMappingType(currentMapping),
                      CalculatedBuilder.extractMappingType(targetMapping))) {
                return;
              }
              Object currentIgnoreAbove = ignoreAbove(currentMapping);
              Object targetIgnoreAbove = ignoreAbove(targetMapping);
              Map<String, String> currentSubfields = otherSubfields(currentMapping);
              Map<String, String> targetSubfields = otherSubfields(targetMapping);
              if (!Objects.equals(currentIgnoreAbove, targetIgnoreAbove)
                  || !currentSubfields.equals(targetSubfields)) {
                differences.add(
                    String.format(
                        "%s (current ignore_above=%s subfields=%s, target ignore_above=%s"
                            + " subfields=%s)",
                        field,
                        currentIgnoreAbove,
                        currentSubfields,
                        targetIgnoreAbove,
                        targetSubfields));
              }
            });
    return differences;
  }

  /** A field's {@code ignore_above} as a string, since engines may report it as one. */
  @Nullable
  private static String ignoreAbove(Object mapping) {
    return mapping instanceof Map<?, ?> fieldMapping && fieldMapping.get(IGNORE_ABOVE) != null
        ? String.valueOf(fieldMapping.get(IGNORE_ABOVE))
        : null;
  }

  /**
   * The subfields under a field's {@code fields} map other than {@code text} and {@code stemmed},
   * each with its {@code type} and {@code ignore_above}.
   */
  private static Map<String, String> otherSubfields(Object mapping) {
    if (!(mapping instanceof Map<?, ?> fieldMapping)
        || !(fieldMapping.get("fields") instanceof Map<?, ?> fieldsMap)) {
      return Map.of();
    }
    Map<String, String> subfields = new TreeMap<>();
    fieldsMap.forEach(
        (name, subfieldMapping) -> {
          if (!"text".equals(name) && !"stemmed".equals(name)) {
            String ignoreAbove = ignoreAbove(subfieldMapping);
            subfields.put(
                String.valueOf(name),
                CalculatedBuilder.extractMappingType(subfieldMapping)
                    + (ignoreAbove == null ? "" : " ignore_above=" + ignoreAbove));
          }
        });
    return subfields;
  }

  public static boolean mappingHasProperties(@Nullable Map<String, Object> mappings) {
    if (mappings == null) {
      return false;
    }
    Object properties = mappings.get(PROPERTIES);
    return properties instanceof Map && !((Map<?, ?>) properties).isEmpty();
  }

  @SuppressWarnings("unchecked")
  private static boolean removeKnnVectorFields(Map<String, Object> node) {
    Object type = node.get(TYPE);
    if (type != null && KNN_VECTOR_TYPE.equals(String.valueOf(type))) {
      return true;
    }
    Object propsObj = node.get(PROPERTIES);
    if (propsObj instanceof Map) {
      Map<String, Object> properties = (Map<String, Object>) propsObj;
      Iterator<Map.Entry<String, Object>> iterator = properties.entrySet().iterator();
      while (iterator.hasNext()) {
        Map.Entry<String, Object> entry = iterator.next();
        if (entry.getValue() instanceof Map) {
          Map<String, Object> child = (Map<String, Object>) entry.getValue();
          if (removeKnnVectorFields(child) || isEmptyObjectMapping(child)) {
            iterator.remove();
          }
        }
      }
    }
    return false;
  }

  private static boolean isEmptyObjectMapping(Map<String, Object> node) {
    Object props = node.get(PROPERTIES);
    if (!(props instanceof Map) || !((Map<?, ?>) props).isEmpty()) {
      return false;
    }
    Object type = node.get(TYPE);
    return type == null || "object".equals(String.valueOf(type));
  }

  static boolean settingValuesEqual(
      @Nonnull String settingKey, @Nullable Object targetValue, @Nullable String currentValue) {
    if (targetValue == null) {
      if (SETTINGS_OPTIONAL_WHEN_ABSENT_FROM_TARGET.contains(settingKey)) {
        return true;
      }
      return currentValue == null;
    }
    if (currentValue == null) {
      return false;
    }
    if (ESIndexBuilder.REFRESH_INTERVAL.equals(settingKey)
        && RefreshIntervalResolver.sameDuration(targetValue.toString(), currentValue)) {
      return true;
    }
    return Objects.equals(targetValue.toString(), currentValue);
  }

  public static ReindexConfigBuilder builder() {
    return new CalculatedBuilder();
  }

  public static class ReindexConfigBuilder {

    // hide calculated fields
    private ReindexConfigBuilder settingsComparisonMode(String ignored) {
      return this;
    }

    private ReindexConfigBuilder requiresReindex(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder requiresApplySettings(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder requiresApplyMappings(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder isPureMappingsAddition(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder isInPlaceMappingParameterUpdate(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder requiresMappingReconciliation(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder isSettingsReindexRequired(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder hasNewStructuredProperty(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder isPureStructuredPropertyAddition(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder hasRemovedStructuredProperty(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder hasStructuredPropertyTypeMismatch(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder hasStructuredPropertyCopyToMismatch(boolean ignored) {
      return this;
    }

    private ReindexConfigBuilder hasLeakedSemanticFields(boolean ignored) {
      return this;
    }

    @Nonnull
    private IndexSettingsComparison settingsComparison = IndexSettingsComparison.Strict.INSTANCE;

    @Nonnull private RetiredAspectMappings retiredAspectMappings = RetiredAspectMappings.NONE;

    /**
     * The aspects whose V3 mapping the live index may keep after the entity registry retired them
     * (see {@link RetiredAspectMappings}). None by default.
     */
    public ReindexConfigBuilder retiredAspectMappings(
        @Nonnull final RetiredAspectMappings retiredAspectMappings) {
      this.retiredAspectMappings = retiredAspectMappings;
      return this;
    }

    public ReindexConfigBuilder settingsComparisonShim(
        @Nonnull SearchClientShim<?> settingsComparisonShim) {
      this.settingsComparison = settingsComparisonShim;
      return this;
    }

    // ensure sorted
    public ReindexConfigBuilder currentMappings(Map<String, Object> currentMappings) {
      this.currentMappings = sortMap(currentMappings);
      return this;
    }

    public ReindexConfigBuilder targetMappings(Map<String, Object> targetMappings) {
      this.targetMappings = sortMap(targetMappings);
      return this;
    }

    private static TreeMap<String, Object> sortMap(Map<String, Object> input) {
      if (input == null) {
        return new TreeMap<>();
      }
      return input.entrySet().stream()
          .collect(
              Collectors.toMap(
                  Map.Entry::getKey,
                  e -> sortObject(e.getValue()),
                  (oldValue, newValue) -> newValue,
                  TreeMap::new));
    }

    private static List<Object> sortList(List<?> input) {
      if (input == null) {
        return new ArrayList<>();
      }
      return input.stream().map(ReindexConfigBuilder::sortObject).collect(Collectors.toList());
    }

    private static Object sortObject(Object item) {
      if (item instanceof Map) {
        return sortMap((Map<String, Object>) item);
      } else if (item instanceof List) {
        return sortList((List<?>) item);
      } else {
        return item;
      }
    }

    /**
     * Normalize a map for comparison by recursively converting all primitive values to strings.
     * This ensures consistent comparison between mappings from different sources (code vs
     * Elasticsearch).
     */
    static TreeMap<String, Object> normalizeMapForComparison(Map<String, Object> input) {
      if (input == null) {
        return new TreeMap<>();
      }
      TreeMap<String, Object> result =
          input.entrySet().stream()
              .collect(
                  Collectors.toMap(
                      Map.Entry::getKey,
                      e -> normalizeObjectForComparison(e.getValue()),
                      (oldValue, newValue) -> newValue,
                      TreeMap::new));
      if (result.containsKey(PROPERTIES) && !result.containsKey(TYPE)) {
        result.put(TYPE, "object");
      }
      return result;
    }

    private static List<Object> normalizeListForComparison(List<?> input) {
      if (input == null) {
        return new ArrayList<>();
      }
      return input.stream()
          .map(ReindexConfigBuilder::normalizeObjectForComparison)
          .collect(Collectors.toList());
    }

    private static Object normalizeObjectForComparison(Object item) {
      if (item instanceof Map) {
        return normalizeMapForComparison((Map<String, Object>) item);
      } else if (item instanceof List) {
        return normalizeListForComparison((List<?>) item);
      } else if (item instanceof Object[]) {
        // A builder may emit a multi-valued option (copy_to, for one) as an array; the engine
        // reports it back as a list. Stringifying the array would compare its identity, not its
        // elements, and flag an unchanged mapping as different on every run.
        return normalizeListForComparison(Arrays.asList((Object[]) item));
      } else {
        return String.valueOf(item);
      }
    }
  }

  /**
   * Fingerprint of the target side of {@link #requiresReindex}: the compared mapping properties,
   * the settings that require a reindex, and the switches that turn a difference into one. {@code
   * _meta}, dynamic settings and the {@code urn_stop_filter} are left out because they never
   * require a reindex.
   */
  @SuppressWarnings("unchecked")
  @Nonnull
  public String targetStateHash() {
    Map<String, Object> indexSettings =
        targetSettings != null && targetSettings.get("index") instanceof Map<?, ?> index
            ? (Map<String, Object>) index
            : Map.of();
    Map<String, Object> staticSettings = new TreeMap<>();
    for (String key : SETTINGS_STATIC) {
      Object value = indexSettings.get(key);
      staticSettings.put(key, value == null ? null : value.toString());
    }
    Map<String, Object> switches = new TreeMap<>();
    switches.put("enableIndexMappingsReindex", enableIndexMappingsReindex);
    switches.put("enableIndexSettingsReindex", enableIndexSettingsReindex);
    switches.put("enableStructuredPropertiesReindex", enableStructuredPropertiesReindex);
    switches.put(
        "enableStructuredPropertyTypeMismatchReindex", enableStructuredPropertyTypeMismatchReindex);
    switches.put(
        "enableStructuredPropertyCopyToMismatchReindex",
        enableStructuredPropertyCopyToMismatchReindex);
    switches.put("toleratesUnknownEntityAspect", handling().toleratesUnknownEntityAspect());
    switches.put("settingsComparison", settingsComparisonMode);
    if (hasLeakedSemanticFields) {
      // The target mapping is unchanged by this cleanup. Without the marker, a row that completed
      // a rebuild against the same target and live state would read the rebuild as repeating and
      // never run it.
      switches.put("dropsLeakedSemanticFields", true);
    }
    Object analysis = indexSettings.get("analysis");
    Map<String, Object> normalizedAnalysis =
        ReindexConfigBuilder.normalizeMapForComparison(
            analysis instanceof Map<?, ?> ? (Map<String, Object>) analysis : null);
    if (normalizedAnalysis.get("filter") instanceof Map<?, ?> filters) {
      Map<String, Object> remaining = (Map<String, Object>) filters;
      remaining.remove(URN_STOP_FILTER);
      if (remaining.isEmpty()) {
        normalizedAnalysis.remove("filter");
      }
    }
    return stateHash(
        hashableProperties(targetMappings), staticSettings, normalizedAnalysis, switches);
  }

  /**
   * Fingerprint of the live side of {@link #requiresReindex}: the compared mapping properties and
   * the stored values of the settings that require a reindex. Volatile settings such as the uuid
   * and creation date, and the {@code urn_stop_filter}, are left out.
   */
  @Nonnull
  public String currentStateHash() {
    Map<String, Object> staticSettings = new TreeMap<>();
    Map<String, Object> analysis = new TreeMap<>();
    if (currentSettings != null) {
      for (String key : SETTINGS_STATIC) {
        staticSettings.put(key, currentSettings.get("index." + key));
      }
      Settings stored = currentSettings.getByPrefix("index.analysis.");
      for (String key : stored.keySet()) {
        if (!key.startsWith(URN_STOP_FILTER_PATH)) {
          analysis.put(key, stored.get(key));
        }
      }
    }
    return stateHash(hashableProperties(currentMappings), staticSettings, analysis, Map.of());
  }

  /**
   * The mapping properties {@link #requiresReindex} compares, on either side. Dynamic fields and
   * the structuredProperties subtree are left out, as the mapping diff leaves them out: a
   * structured property added live changes the live mappings but never requires a reindex, so
   * hashing it would rebuild the index on every new property.
   */
  private Map<String, Object> hashableProperties(Map<String, Object> mappings) {
    TreeMap<String, Object> target = comparableProperties(targetMappings);
    Set<String> dynamicFields = CalculatedBuilder.findDynamicFields(target, "");
    dynamicFields.add(STRUCTURED_PROPERTY_MAPPING_FIELD);
    return CalculatedBuilder.removeDynamicFields(comparableProperties(mappings), dynamicFields);
  }

  private static String stateHash(
      Map<String, Object> properties,
      Map<String, Object> staticSettings,
      Map<String, Object> analysis,
      Map<String, Object> switches) {
    Map<String, Object> state = new TreeMap<>();
    state.put(PROPERTIES, properties);
    state.put("settings", staticSettings);
    state.put("analysis", analysis);
    state.put("switches", switches);
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(OBJECT_MAPPER.writeValueAsBytes(state)));
    } catch (JsonProcessingException | NoSuchAlgorithmException e) {
      throw new IllegalStateException("Cannot fingerprint index state", e);
    }
  }

  /** Implement calculated fields */
  public String indexPattern() {
    return name + "*";
  }

  public String indexCleanPattern() {
    return name + "_*";
  }

  /**
   * Leaf changes between two already-normalized property maps. Added and removed fields are named;
   * a changed field is reported as {@code path: before -> after} down to the value that differs, so
   * a shared V3 mapping does not have to be printed twice.
   */
  static List<String> compactMappingDiff(MapDifference<String, Object> diff) {
    List<String> lines = new ArrayList<>();
    appendMappingDiff("", diff, lines);
    return lines;
  }

  static List<String> compactMappingDiff(
      Map<String, Object> currentProperties, Map<String, Object> targetProperties) {
    return compactMappingDiff(
        CalculatedBuilder.calculateMapDifference(
            ReindexConfigBuilder.normalizeMapForComparison(currentProperties),
            ReindexConfigBuilder.normalizeMapForComparison(targetProperties)));
  }

  @SuppressWarnings("unchecked")
  private static void appendMappingDiff(
      String prefix, MapDifference<String, Object> diff, List<String> lines) {
    diff.entriesOnlyOnLeft().keySet().stream()
        .sorted()
        .forEach(key -> lines.add("- " + qualify(prefix, key)));
    diff.entriesOnlyOnRight().entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .forEach(
            entry -> lines.add("+ " + qualify(prefix, entry.getKey()) + ": " + entry.getValue()));
    diff.entriesDiffering().entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .forEach(
            entry -> {
              Object left = entry.getValue().leftValue();
              Object right = entry.getValue().rightValue();
              String path = qualify(prefix, entry.getKey());
              if (left instanceof Map && right instanceof Map) {
                appendMappingDiff(
                    path,
                    Maps.difference((Map<String, Object>) left, (Map<String, Object>) right),
                    lines);
              } else {
                lines.add(path + ": " + left + " -> " + right);
              }
            });
  }

  private static String qualify(String prefix, String key) {
    return prefix.isEmpty() ? key : prefix + "." + key;
  }

  /**
   * Whether {@code currentMappings} still carry {@code targetMappings}' declared field types. Used
   * to validate a reindex destination created by an earlier run before adopting it: the question is
   * whether the destination is DataHub's index or one the engine recreated by dynamic mapping, and
   * the two are told apart by field type. A dynamically mapped index infers {@code text} for the
   * string fields DataHub declares as {@code keyword}, and is missing declared fields entirely.
   *
   * <p>Only types are compared, not the full option maps, because a read-back is not the authored
   * mapping: an engine normalizes what it stores and omits options it treats as defaults, and it
   * does so on its own terms rather than identically across engines and versions. Field type is
   * what actually separates DataHub's index from a dynamically mapped one, so comparing types is
   * both sufficient for the question being asked and strictly more permissive than option-level
   * equality — it cannot produce a false mismatch, and a false mismatch here destroys a healthy
   * destination and restarts its reindex from zero.
   *
   * <p>Dynamic subtrees and the structuredProperties subtree are stripped unconditionally here.
   * Children the destination has and the target does not are already tolerated without the strip,
   * since the match below iterates target entries only. What the strip covers is the other
   * direction: {@code targetMappings} can itself carry {@code structuredProperties} children copied
   * from the live index by {@code ESIndexBuilder.mergeStructuredPropertyMappings}, and a
   * destination created before those properties existed does not have them. Without the strip, a
   * target-only dynamic child reads as a missing field and a healthy in-flight destination is
   * classified mismatched, restarting a working reindex on every attempt.
   */
  public static boolean mappingsMatchIgnoringDynamic(
      Map<String, Object> currentMappings, Map<String, Object> targetMappings) {
    final TreeMap<String, Object> target = comparableProperties(targetMappings);
    final Set<String> dynamicFields = CalculatedBuilder.findDynamicFields(target, "");
    // structuredProperties is stripped by name, not via its dynamic attribute: the target now maps
    // it dynamic:false, so findDynamicFields no longer flags it, but target-only SP children copied
    // from the live index by mergeStructuredPropertyMappings would still misclassify a healthy
    // in-flight destination as mismatched (see javadoc above).
    dynamicFields.add(STRUCTURED_PROPERTY_MAPPING_FIELD);

    final Map<String, String> targetTypes =
        fieldTypesByPath(CalculatedBuilder.removeDynamicFields(target, dynamicFields), "");
    final Map<String, String> currentTypes =
        fieldTypesByPath(
            CalculatedBuilder.removeDynamicFields(
                comparableProperties(currentMappings), dynamicFields),
            "");

    // An empty target would otherwise match anything, including the mapping-less index this exists
    // to reject.
    return !targetTypes.isEmpty()
        && targetTypes.entrySet().stream()
            .allMatch(entry -> entry.getValue().equals(currentTypes.get(entry.getKey())));
  }

  /**
   * Flattens a mappings {@code properties} subtree to field path -> declared type, descending
   * through nested {@code properties} and multi-{@code fields}.
   */
  private static Map<String, String> fieldTypesByPath(
      Map<String, Object> properties, String prefix) {
    final Map<String, String> types = new HashMap<>();
    for (Map.Entry<String, Object> entry : properties.entrySet()) {
      if (!(entry.getValue() instanceof Map)) {
        continue;
      }
      final Map<String, Object> field = (Map<String, Object>) entry.getValue();
      final String path = prefix.isEmpty() ? entry.getKey() : prefix + "." + entry.getKey();
      if (field.get(TYPE) instanceof String) {
        types.put(path, (String) field.get(TYPE));
      }
      if (field.get(PROPERTIES) instanceof Map) {
        types.putAll(fieldTypesByPath((Map<String, Object>) field.get(PROPERTIES), path));
      }
      if (field.get(FIELDS) instanceof Map) {
        types.putAll(
            fieldTypesByPath((Map<String, Object>) field.get(FIELDS), path + "." + FIELDS));
      }
    }
    return types;
  }

  /**
   * Drops the V3 aspect mappings ({@code _aspects.<aspect>}) the live mapping has and the target
   * doesn't, for aspects the entity registry retired, whatever the unknown-data tolerance says. The
   * live index keeps them until it is rebuilt for another reason, so they are not a change. Returns
   * {@code currentProperties} itself when there is nothing to drop.
   */
  @SuppressWarnings("unchecked")
  @VisibleForTesting
  static Map<String, Object> withoutRetiredAspects(
      @Nullable String indexName,
      @Nonnull Map<String, Object> currentProperties,
      @Nonnull Map<String, Object> targetProperties,
      @Nonnull RetiredAspectMappings retiredAspectMappings) {
    if (retiredAspectMappings.isEmpty()
        || !(currentProperties.get(MappingConstants.ASPECTS_FIELD_NAME)
            instanceof Map<?, ?> currentAspects)
        || !(currentAspects.get(PROPERTIES) instanceof Map<?, ?> currentAspectFields)) {
      return currentProperties;
    }
    final Map<String, Object> targetAspectFields =
        targetProperties.get(MappingConstants.ASPECTS_FIELD_NAME) instanceof Map<?, ?> aspects
                && aspects.get(PROPERTIES) instanceof Map<?, ?> fields
            ? (Map<String, Object>) fields
            : Map.of();
    final Map<String, Object> keptAspectFields = new TreeMap<>();
    final Set<String> retiredAspects = new TreeSet<>();
    for (Map.Entry<String, Object> aspect :
        ((Map<String, Object>) currentAspectFields).entrySet()) {
      if (!targetAspectFields.containsKey(aspect.getKey())
          && retiredAspectMappings.mayKeep(aspect.getKey())) {
        retiredAspects.add(aspect.getKey());
      } else {
        keptAspectFields.put(aspect.getKey(), aspect.getValue());
      }
    }
    if (retiredAspects.isEmpty()) {
      return currentProperties;
    }
    log.info(
        "Index: {} - Still maps retired aspect(s) {}. The mapping stays until the index is rebuilt"
            + " for another reason; it is not a mapping change.",
        indexName,
        retiredAspects);
    final Map<String, Object> aspectsWithoutRetired =
        new TreeMap<>((Map<String, Object>) currentAspects);
    aspectsWithoutRetired.put(PROPERTIES, keptAspectFields);
    final Map<String, Object> result = new TreeMap<>(currentProperties);
    result.put(MappingConstants.ASPECTS_FIELD_NAME, aspectsWithoutRetired);
    return result;
  }

  private static TreeMap<String, Object> comparableProperties(Map<String, Object> mappings) {
    return ReindexConfigBuilder.normalizeMapForComparison(
        CalculatedBuilder.getOrDefault(
            ReindexConfigBuilder.sortMap(mappings), List.of(PROPERTIES)));
  }

  private static class CalculatedBuilder extends ReindexConfigBuilder {

    @Override
    public ReindexConfig build() {
      super.settingsComparisonMode = super.settingsComparison.comparisonId();
      if (super.exists) {
        /* Consider mapping changes */
        final Map<String, Object> currentProperties =
            normalizeMapForComparison(getOrDefault(super.currentMappings, List.of(PROPERTIES)));
        final Map<String, Object> targetProperties =
            normalizeMapForComparison(getOrDefault(super.targetMappings, List.of(PROPERTIES)));
        final Map<String, Object> comparedProperties =
            withoutRetiredAspects(
                super.name, currentProperties, targetProperties, super.retiredAspectMappings);
        MapDifference<String, Object> mappingsDiff =
            calculateMapDifference(
                handling().toleratesUnknownEntityAspect()
                    ? withoutFieldsMissingFromTarget(comparedProperties, targetProperties)
                    : comparedProperties,
                targetProperties);

        super.requiresApplyMappings =
            !mappingsDiff.entriesDiffering().isEmpty()
                || !mappingsDiff.entriesOnlyOnRight().isEmpty();
        // A new property under an object differs as the parent object. On a non-V3 index,
        // Elasticsearch accepts a new embeddings profile key in place. A Search V3 index does not:
        // the key is a mapping change that requires a rebuild, so the documents are backfilled from
        // primary storage. A changed type or parameter on a field that already exists still
        // reindexes on every index.
        final Set<String> nestedPropertyAdditions =
            nestedPropertyAdditionFields(super.name, mappingsDiff.entriesDiffering());
        final boolean onlyNestedAdditions =
            !mappingsDiff.entriesDiffering().isEmpty()
                && nestedPropertyAdditions.size() == mappingsDiff.entriesDiffering().size();
        super.isPureMappingsAddition =
            super.requiresApplyMappings
                && ((mappingsDiff.entriesDiffering().isEmpty()
                        && !mappingsDiff.entriesOnlyOnRight().isEmpty())
                    || onlyNestedAdditions);
        Set<String> inPlaceApplyableFields =
            inPlaceApplyableDifferingFields(mappingsDiff.entriesDiffering());
        super.isInPlaceMappingParameterUpdate =
            super.requiresApplyMappings
                && !inPlaceApplyableFields.isEmpty()
                && inPlaceApplyableFields.equals(mappingsDiff.entriesDiffering().keySet());
        super.requiresMappingReconciliation = super.isInPlaceMappingParameterUpdate;
        // Compute SP diffs independently of mappingsDiff because calculateMapDifference
        // strips dynamic fields (including structuredProperties) from the comparison.
        Pair<Long, Long> spDiffCount =
            structuredPropertiesDiffCount(super.currentMappings, super.targetMappings);
        super.hasNewStructuredProperty = spDiffCount.getSecond() > 0;
        // A target without the structuredProperties container does not manage structured
        // properties (LoadIndices builds its configs from empty targets), so the live fields are
        // not removals there.
        super.hasRemovedStructuredProperty =
            spDiffCount.getFirst() > 0
                && getOrDefault(super.targetMappings, List.of(PROPERTIES))
                    .containsKey(STRUCTURED_PROPERTY_MAPPING_FIELD);
        // calculateMapDifference strips the structuredProperties subtree from mappingsDiff (by
        // name via isKnownDynamicField). Detect type conflicts (e.g. float vs double) separately
        // so system-update can reindex indices that locked the wrong type via dynamic mapping on
        // an older, dynamic:true container.
        Set<String> mismatchedStructuredPropertyFields =
            structuredPropertyTypeMismatches(super.currentMappings, super.targetMappings);
        super.hasStructuredPropertyTypeMismatch = !mismatchedStructuredPropertyFields.isEmpty();
        if (super.hasStructuredPropertyTypeMismatch) {
          log.info(
              "Index: {} - Structured property Elasticsearch type mismatch(es): {}",
              super.name,
              mismatchedStructuredPropertyFields);
        }
        Set<String> mismatchedStructuredPropertyCopyTo =
            structuredPropertyCopyToMismatches(super.currentMappings, super.targetMappings);
        super.hasStructuredPropertyCopyToMismatch = !mismatchedStructuredPropertyCopyTo.isEmpty();
        if (super.hasStructuredPropertyCopyToMismatch) {
          log.info(
              "Index: {} - Structured property copy_to mismatch(es): {}",
              super.name,
              mismatchedStructuredPropertyCopyTo);
        }
        Set<String> leakedSemanticFields =
            EntityIndexVersion.V2.matches(super.name) && super.currentMappings != null
                ? new TreeSet<>(
                    RetiredEmbeddingProfiles.declaredV2BaseExcludedFields(super.currentMappings))
                : new TreeSet<>();
        leakedSemanticFields.removeIf(targetProperties::containsKey);
        super.hasLeakedSemanticFields = !leakedSemanticFields.isEmpty();
        if (super.hasLeakedSemanticFields) {
          log.info(
              "Index: {} - V2 base index maps semantic-only field(s) {} that only the semantic"
                  + " sidecar should hold",
              super.name,
              leakedSemanticFields);
        }
        // Put-mapping leaves mapped structured property fields alone, and these differences start
        // no reindex, so only a reindex for another reason applies them.
        Set<String> structuredPropertyParameterDifferences =
            structuredPropertyParameterDifferences(super.currentMappings, super.targetMappings);
        if (!structuredPropertyParameterDifferences.isEmpty()) {
          log.info(
              "Index: {} - Structured property field parameter difference(s), applied only by a"
                  + " reindex: {}",
              super.name,
              structuredPropertyParameterDifferences);
        }
        // True when the only mapping change is adding structured properties.
        // Covers both cases: SP visible in mappingsDiff (no dynamic flag) and
        // SP stripped from mappingsDiff (dynamic=true, the common production case).
        boolean onlySPInDiff =
            (mappingsDiff.entriesDiffering().isEmpty()
                    || mappingsDiff
                        .entriesDiffering()
                        .keySet()
                        .equals(Set.of(STRUCTURED_PROPERTY_MAPPING_FIELD)))
                && (mappingsDiff.entriesOnlyOnRight().isEmpty()
                    || mappingsDiff
                        .entriesOnlyOnRight()
                        .keySet()
                        .equals(Set.of(STRUCTURED_PROPERTY_MAPPING_FIELD)))
                && (mappingsDiff.entriesDiffering().containsKey(STRUCTURED_PROPERTY_MAPPING_FIELD)
                    || mappingsDiff
                        .entriesOnlyOnRight()
                        .containsKey(STRUCTURED_PROPERTY_MAPPING_FIELD));
        super.isPureStructuredPropertyAddition =
            (onlySPInDiff || !super.requiresApplyMappings)
                && super.hasNewStructuredProperty
                && !super.hasRemovedStructuredProperty
                && !super.hasStructuredPropertyTypeMismatch
                && !super.hasStructuredPropertyCopyToMismatch;

        // Detect new or modified non-structured-property fields that require DB backfill.
        // New fields: _reindex won't populate them (they didn't exist in the source index).
        // Modified fields: _reindex with conflicts:proceed may skip docs with incompatible values,
        // and partial doc upserts from MCLs won't fix them unless the owning aspect is
        // re-processed.
        Set<String> newNonStructuredPropertyFields =
            mappingsDiff.entriesOnlyOnRight().keySet().stream()
                .filter(key -> !STRUCTURED_PROPERTY_MAPPING_FIELD.equals(key))
                .collect(Collectors.toSet());
        // In-place parameter updates are excluded: they change how subsequent writes are indexed,
        // not what any document stores, so there is nothing to backfill.
        Set<String> modifiedNonStructuredPropertyFields =
            mappingsDiff.entriesDiffering().keySet().stream()
                .filter(key -> !STRUCTURED_PROPERTY_MAPPING_FIELD.equals(key))
                .filter(key -> !inPlaceApplyableFields.contains(key))
                .filter(key -> !onlyNestedAdditions || !nestedPropertyAdditions.contains(key))
                .collect(Collectors.toSet());
        super.requiresDataBackfill =
            !newNonStructuredPropertyFields.isEmpty()
                || !modifiedNonStructuredPropertyFields.isEmpty();

        if (super.requiresApplyMappings && EntityIndexVersion.V3.matches(super.name)) {
          // Every V3 index carries the same mapping, so the change is the leaf diff rather than
          // both full documents.
          String diff = String.join("\n", compactMappingDiff(mappingsDiff));
          if (!diff.isEmpty() && super.isPureMappingsAddition) {
            log.info(
                "Index: {} - New fields have been added to index. Adding:\n{}", super.name, diff);
          } else if (!diff.isEmpty() && super.isInPlaceMappingParameterUpdate) {
            log.info(
                "Index: {} - Mapping parameter change applyable in place, no reindex required.\n{}",
                super.name,
                diff);
          } else if (!diff.isEmpty()) {
            log.info("Index: {} - Mapping diff:\n{}", super.name, diff);
          }
        } else if (super.requiresApplyMappings && super.isPureMappingsAddition) {
          log.info(
              "Index: {} - New fields have been added to index. Adding: {}",
              super.name,
              mappingsDiff.entriesOnlyOnRight());
        } else if (super.requiresApplyMappings && super.isInPlaceMappingParameterUpdate) {
          log.info(
              "Index: {} - Mapping parameter change applyable in place, no reindex required."
                  + " Fields: {} Adding: {}",
              super.name,
              inPlaceApplyableFields,
              mappingsDiff.entriesOnlyOnRight().keySet());
        } else if (super.requiresApplyMappings) {
          log.info(
              "Index: {} - There's diff between old mappings (left) and new mappings (right): {}",
              super.name,
              mappingsDiff.entriesDiffering());
        }

        /* Consider analysis and settings changes */
        super.requiresApplySettings = !isSettingsEqual() || !isAnalysisEqual();
        super.isSettingsReindex = isSettingsReindexRequired();

        /* Determine reindexing required - some settings and mappings do not require reindex, analysis always does */
        if (super.requiresApplyMappings
            && !super.isPureMappingsAddition
            && !super.isInPlaceMappingParameterUpdate) {
          if (super.enableIndexMappingsReindex) {
            super.requiresReindex = true;
          } else {
            log.warn(
                "Index: {} - There's diff between new mappings, however reindexing is DISABLED.",
                super.name);
          }
        } else if (super.hasRemovedStructuredProperty
            || super.hasStructuredPropertyTypeMismatch
            || super.hasStructuredPropertyCopyToMismatch) {
          boolean reindexForRemoval =
              super.hasRemovedStructuredProperty && super.enableStructuredPropertiesReindex;
          boolean reindexForTypeMismatch =
              super.hasStructuredPropertyTypeMismatch
                  && super.enableStructuredPropertyTypeMismatchReindex;
          boolean reindexForCopyToMismatch =
              super.hasStructuredPropertyCopyToMismatch
                  && super.enableStructuredPropertyCopyToMismatchReindex;
          if (super.enableIndexMappingsReindex
              && (reindexForRemoval || reindexForTypeMismatch || reindexForCopyToMismatch)) {
            super.requiresApplyMappings = true;
            super.requiresReindex = true;
          } else {
            if (!super.enableIndexMappingsReindex
                && (reindexForRemoval || reindexForTypeMismatch || reindexForCopyToMismatch)) {
              log.warn(
                  "Index: {} - There's diff between new mappings, however reindexing is DISABLED.",
                  super.name);
            }
            if (super.hasRemovedStructuredProperty && !super.enableStructuredPropertiesReindex) {
              // Deleting a property leaves its field mapped, which is harmless, so this repeats on
              // every run at INFO and leaves WARN for differences an operator has to act on.
              log.info(
                  "Index: {} - There's a removed Structured Property, however Structured Property"
                      + " reindexing is DISABLED. It needs"
                      + " ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE=true and"
                      + " ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true.",
                  super.name);
            }
            if (super.hasStructuredPropertyTypeMismatch
                && !super.enableStructuredPropertyTypeMismatchReindex) {
              log.warn(
                  "Index: {} - Structured Property field type mismatch(es) detected ({}), however"
                      + " Structured Property type-mismatch reindexing is DISABLED. It needs"
                      + " ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE,"
                      + " ENABLE_STRUCTURED_PROPERTIES_TYPE_MISMATCH_REINDEX and"
                      + " ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX set to true.",
                  super.name,
                  mismatchedStructuredPropertyFields);
            }
            if (super.hasStructuredPropertyCopyToMismatch
                && !super.enableStructuredPropertyCopyToMismatchReindex) {
              log.warn(
                  "Index: {} - Structured Property copy_to mismatch(es) detected ({}), however"
                      + " Structured Property copy_to reindexing is DISABLED. It needs"
                      + " ENABLE_STRUCTURED_PROPERTIES_SYSTEM_UPDATE,"
                      + " ENABLE_STRUCTURED_PROPERTIES_COPY_TO_MISMATCH_REINDEX and"
                      + " ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX set to true.",
                  super.name,
                  mismatchedStructuredPropertyCopyTo);
            }
          }
        }

        // The live-only fields are not a mapping diff, so the branches above never see them. The
        // rebuild drops them: the destination is built from a target that does not declare them
        // and the reindex script removes them from the copied documents.
        if (super.hasLeakedSemanticFields && !super.requiresReindex) {
          if (super.enableIndexMappingsReindex) {
            super.requiresApplyMappings = true;
            super.requiresReindex = true;
          } else {
            // The fields are harmless once nothing writes them, so this repeats on every run at
            // INFO and leaves WARN for differences an operator has to act on.
            log.info(
                "Index: {} - V2 base index still holds semantic-only fields, however reindexing is"
                    + " DISABLED. It needs ELASTICSEARCH_INDEX_BUILDER_MAPPINGS_REINDEX=true.",
                super.name);
          }
        }

        if (super.isSettingsReindex) {
          try {
            if (!isAnalysisEqual()) {
              log.info(
                  "Index: {} - There's an update to `analysis` settings that requires reindexing. Target: {} Current: {}",
                  super.name,
                  OBJECT_MAPPER.writeValueAsString(super.targetSettings),
                  super.currentSettings);
            }
            if (!isSettingsEqual()) {
              log.info(
                  "Index: {} - There's an update to settings that requires reindexing. Target: {} Current: {}",
                  super.name,
                  OBJECT_MAPPER.writeValueAsString(super.targetSettings),
                  super.currentSettings);
            }
          } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
          }
          if (super.enableIndexSettingsReindex) {
            super.requiresReindex = true;
          } else {
            log.warn(
                "Index: {} - There's an update to settings that requires reindexing, however reindexing is DISABLED",
                super.name);
          }
        }
      }
      return super.build();
    }

    private static TreeMap<String, Object> getOrDefault(
        Map<String, Object> map, List<String> path) {
      if (map == null) {
        return new TreeMap<>();
      }

      TreeMap<String, Object> item =
          (TreeMap<String, Object>) map.getOrDefault(path.get(0), new TreeMap());
      if (path.size() == 1) {
        return item;
      } else {
        return getOrDefault(item, path.subList(1, path.size()));
      }
    }

    /**
     * Subset of the modified top-level fields whose changes Elasticsearch/OpenSearch can apply to
     * the live index via {@code PUT /<index>/_mapping}.
     *
     * @param entriesDiffering modified fields, keyed by top-level field name under {@code
     *     properties}
     * @return names of the fields that need no reindex
     */
    private static Set<String> inPlaceApplyableDifferingFields(
        Map<String, MapDifference.ValueDifference<Object>> entriesDiffering) {
      return entriesDiffering.entrySet().stream()
          .filter(
              entry ->
                  isInPlaceApplyableMappingDiff(
                      entry.getValue().leftValue(), entry.getValue().rightValue()))
          .map(Map.Entry::getKey)
          .collect(Collectors.toSet());
    }

    /**
     * Whether every leaf difference between a field's current and target mapping is the addition or
     * modification of an in-place updatable parameter.
     *
     * <p>Deliberately conservative — anything else keeps the existing reindex behaviour:
     *
     * <ul>
     *   <li>a key present only in {@code current} is a <b>removal</b>. Removing {@code
     *       ignore_above} makes writes stricter, so it must not be applied silently in place.
     *   <li>an added key that is not an in-place updatable parameter is a structural change (a new
     *       sub-field, a {@code copy_to}, an analyzer), which put-mapping cannot retrofit onto
     *       already-indexed documents.
     *   <li>a modified scalar that is not an in-place updatable parameter (notably {@code type})
     *       cannot be changed on an existing field at all.
     * </ul>
     */
    @SuppressWarnings("unchecked")
    private static boolean isInPlaceApplyableMappingDiff(
        @Nullable Object current, @Nullable Object target) {
      if (!(current instanceof Map) || !(target instanceof Map)) {
        return false;
      }

      MapDifference<String, Object> diff =
          Maps.difference((Map<String, Object>) current, (Map<String, Object>) target);

      if (!diff.entriesOnlyOnLeft().isEmpty()) {
        return false;
      }
      if (!IN_PLACE_UPDATABLE_MAPPING_PARAMETERS.containsAll(diff.entriesOnlyOnRight().keySet())) {
        return false;
      }

      return diff.entriesDiffering().entrySet().stream()
          .allMatch(
              entry -> {
                Object leftValue = entry.getValue().leftValue();
                Object rightValue = entry.getValue().rightValue();
                if (leftValue instanceof Map && rightValue instanceof Map) {
                  return isInPlaceApplyableMappingDiff(leftValue, rightValue);
                }
                return IN_PLACE_UPDATABLE_MAPPING_PARAMETERS.contains(entry.getKey());
              });
    }

    /**
     * Return counts for removed and added structured properties based on the difference between the
     * existing mapping configuration and the target configuration
     *
     * @return count of structured properties to be removed and added to the index mapping
     */
    private static Pair<Long, Long> structuredPropertiesDiffCount(
        Map<String, Object> current, Map<String, Object> target) {
      Set<String> currentStructuredProperties = structuredPropertyFieldMappings(current).keySet();
      Set<String> targetStructuredProperties = structuredPropertyFieldMappings(target).keySet();

      return Pair.of(
          currentStructuredProperties.stream()
              .filter(p -> !targetStructuredProperties.contains(p))
              .count(),
          targetStructuredProperties.stream()
              .filter(p -> !currentStructuredProperties.contains(p))
              .count());
    }

    /**
     * Fields present in both current and target structured-property mappings whose Elasticsearch
     * {@code type} differs. Common production case: NUMBER properties dynamically mapped as {@code
     * float} or {@code long} while the definition-driven target is {@code double}.
     */
    private static Set<String> structuredPropertyTypeMismatches(
        Map<String, Object> current, Map<String, Object> target) {
      Map<String, String> currentTypes = structuredPropertyFieldTypes(current);
      Map<String, String> targetTypes = structuredPropertyFieldTypes(target);

      Set<String> mismatches = new TreeSet<>();
      for (Map.Entry<String, String> currentEntry : currentTypes.entrySet()) {
        String field = currentEntry.getKey();
        String targetType = targetTypes.get(field);
        if (targetType != null && !Objects.equals(currentEntry.getValue(), targetType)) {
          mismatches.add(
              String.format(
                  "%s (current=%s, target=%s)", field, currentEntry.getValue(), targetType));
        }
      }
      return mismatches;
    }

    /**
     * Fields present in both current and target structured-property mappings whose {@code copy_to}
     * targets differ, or whose {@code text} and {@code stemmed} subfields differ in presence.
     * Absent {@code copy_to} is an empty set. A string and a one-element list of the same field
     * name match. Only those two subfield names are compared, so a {@code .keyword} subfield does
     * not by itself force a reindex.
     */
    private static Set<String> structuredPropertyCopyToMismatches(
        Map<String, Object> current, Map<String, Object> target) {
      Map<String, Object> currentFields = structuredPropertyFieldMappings(current);
      Map<String, Object> targetFields = structuredPropertyFieldMappings(target);

      Set<String> mismatches = new TreeSet<>();
      for (Map.Entry<String, Object> currentEntry : currentFields.entrySet()) {
        String field = currentEntry.getKey();
        if (!targetFields.containsKey(field)) {
          continue;
        }
        Object targetField = targetFields.get(field);
        Set<String> currentCopyTo = extractCopyTo(currentEntry.getValue());
        Set<String> targetCopyTo = extractCopyTo(targetField);
        Set<String> currentAnalyzed = analyzedSubfields(currentEntry.getValue());
        Set<String> targetAnalyzed = analyzedSubfields(targetField);
        if (!currentCopyTo.equals(targetCopyTo) || !currentAnalyzed.equals(targetAnalyzed)) {
          mismatches.add(
              String.format(
                  "%s (current copy_to=%s analyzed=%s, target copy_to=%s analyzed=%s)",
                  field, currentCopyTo, currentAnalyzed, targetCopyTo, targetAnalyzed));
        }
      }
      return mismatches;
    }

    /** {@code text} and {@code stemmed} keys present under a field's {@code fields} map. */
    private static Set<String> analyzedSubfields(Object mapping) {
      if (!(mapping instanceof Map<?, ?> fieldMapping)) {
        return Set.of();
      }
      Object fields = fieldMapping.get("fields");
      if (!(fields instanceof Map<?, ?> fieldsMap)) {
        return Set.of();
      }
      Set<String> present = new TreeSet<>();
      if (fieldsMap.containsKey("text")) {
        present.add("text");
      }
      if (fieldsMap.containsKey("stemmed")) {
        present.add("stemmed");
      }
      return present;
    }

    /**
     * Map of structured-property field ids (unversioned qualified-name keys and flattened versioned
     * paths) to their Elasticsearch {@code type}.
     */
    private static Map<String, String> structuredPropertyFieldTypes(Map<String, Object> mappings) {
      Map<String, String> fieldTypes = new HashMap<>();
      structuredPropertyFieldMappings(mappings)
          .forEach(
              (field, mapping) -> {
                String type = extractMappingType(mapping);
                if (type != null) {
                  fieldTypes.put(field, type);
                }
              });
      return fieldTypes;
    }

    /**
     * Structured-property field ids to their mapping objects, keyed the way the mappings builder
     * names them: the sanitized qualified name, or {@code _versioned.<name>.<version>.<type>} for a
     * versioned property. The builder emits a versioned field under that single dotted key, while
     * Elasticsearch returns the same field as nested objects, so both shapes must resolve to the
     * same id. Otherwise every versioned property looks removed on every system update and the
     * index is rebuilt each time, and type and copy_to mismatches are never detected for it.
     */
    private static Map<String, Object> structuredPropertyFieldMappings(
        @Nullable Map<String, Object> mappings) {
      Map<String, Object> fields = new LinkedHashMap<>();
      if (mappings != null
          && mappings.get(PROPERTIES) instanceof Map<?, ?> properties
          && properties.get(STRUCTURED_PROPERTY_MAPPING_FIELD) instanceof Map<?, ?> container
          && container.get(PROPERTIES) instanceof Map<?, ?> structuredProperties) {
        structuredProperties.forEach(
            (key, value) -> collectStructuredPropertyFields(String.valueOf(key), value, fields));
      }
      return fields;
    }

    /**
     * Adds the field mapping at {@code path}, descending from {@code _versioned} through the name
     * and version objects to the type-named field. Elasticsearch nests those objects under {@code
     * properties}; an object with neither {@code properties} nor a {@code type} is descended
     * directly. A field mapping (one with a {@code type}) is where the walk stops.
     */
    @SuppressWarnings("unchecked")
    private static void collectStructuredPropertyFields(
        String path, Object mapping, Map<String, Object> fields) {
      if (!(mapping instanceof Map<?, ?> fieldMapping)) {
        return;
      }
      Map<String, Object> children;
      if (fieldMapping.get(PROPERTIES) instanceof Map<?, ?> nested) {
        children = (Map<String, Object>) nested;
      } else if (fieldMapping.get(TYPE) == null) {
        children = (Map<String, Object>) fieldMapping;
      } else {
        fields.put(path, mapping);
        return;
      }
      children.forEach(
          (key, value) -> collectStructuredPropertyFields(path + "." + key, value, fields));
    }

    private static Set<String> extractCopyTo(@Nullable Object mapping) {
      if (!(mapping instanceof Map)) {
        return Set.of();
      }
      Object copyTo = ((Map<?, ?>) mapping).get(COPY_TO);
      if (copyTo == null) {
        return Set.of();
      }
      if (copyTo instanceof String stringCopyTo) {
        return stringCopyTo.isBlank() ? Set.of() : Set.of(stringCopyTo);
      }
      if (copyTo instanceof Collection<?> copyToValues) {
        Set<String> values = new TreeSet<>();
        for (Object value : copyToValues) {
          if (value != null && !value.toString().isBlank()) {
            values.add(value.toString());
          }
        }
        return values;
      }
      return Set.of();
    }

    @Nullable
    private static String extractMappingType(@Nullable Object mapping) {
      if (!(mapping instanceof Map)) {
        return null;
      }
      Object type = ((Map<?, ?>) mapping).get(TYPE);
      return type != null && !(type instanceof Map) ? type.toString() : null;
    }

    private boolean isAnalysisEqual() {
      // If currentSettings is null, assume no current settings (new index or test scenario)
      if (super.currentSettings == null) {
        return true;
      }
      if (super.targetSettings == null || !super.targetSettings.containsKey("index")) {
        return true;
      }
      Map<String, Object> indexSettings = (Map<String, Object>) super.targetSettings.get("index");
      if (!indexSettings.containsKey("analysis")) {
        return true;
      }
      // Compare analysis section
      Map<String, Object> newAnalysis = (Map<String, Object>) indexSettings.get("analysis");
      Settings oldAnalysis = super.currentSettings.getByPrefix("index.analysis.");
      return equalsGroup(newAnalysis, oldAnalysis, super.settingsComparison);
    }

    private boolean isSettingsEqual() {
      // If currentSettings is null, assume no current settings (new index or test scenario)
      if (super.currentSettings == null) {
        return true;
      }
      if (super.targetSettings == null || !super.targetSettings.containsKey("index")) {
        return true;
      }
      Map<String, Object> indexSettings = (Map<String, Object>) super.targetSettings.get("index");
      return SETTINGS.stream()
          .allMatch(
              settingKey ->
                  settingValuesEqual(
                      settingKey,
                      indexSettings.get(settingKey),
                      super.currentSettings.get("index." + settingKey)));
    }

    private boolean isSettingsReindexRequired() {
      // If currentSettings is null, assume no current settings (new index or test scenario)
      if (super.currentSettings == null) {
        return false;
      }
      if (super.targetSettings == null || !super.targetSettings.containsKey("index")) {
        return false;
      }
      Map<String, Object> indexSettings = (Map<String, Object>) super.targetSettings.get("index");

      if (SETTINGS_STATIC.stream()
          .anyMatch(
              settingKey ->
                  !settingValuesEqual(
                      settingKey,
                      indexSettings.get(settingKey),
                      super.currentSettings.get("index." + settingKey)))) {
        return true;
      }

      return (indexSettings.containsKey("analysis")
          && !equalsGroup(
              (Map<String, Object>) indexSettings.get("analysis"),
              super.currentSettings.getByPrefix("index.analysis."),
              super.settingsComparison));
    }

    /**
     * Drops field definitions (keys of a {@code properties} map, at any depth) that the live
     * mapping has and the target doesn't. After a rollback the live index was built by a newer
     * version whose mapping is a superset of this version's: fields of aspects only it knows, or
     * fields it added to aspects this version knows. Applied only while unknown data is tolerated.
     * Those fields don't need this version's reindex; top-level ones were already ignored, and this
     * applies the same rule to nested objects such as {@code _aspects}. Field parameters are not
     * dropped, so removing one (e.g. {@code ignore_above}) still counts as a change.
     */
    @SuppressWarnings("unchecked")
    @VisibleForTesting
    static Map<String, Object> withoutFieldsMissingFromTarget(
        @Nonnull Map<String, Object> currentProperties,
        @Nonnull Map<String, Object> targetProperties) {
      final Map<String, Object> result = new TreeMap<>();
      for (Map.Entry<String, Object> field : currentProperties.entrySet()) {
        final Object targetField = targetProperties.get(field.getKey());
        if (targetField == null) {
          continue;
        }
        Object currentField = field.getValue();
        if (currentField instanceof Map
            && targetField instanceof Map
            && ((Map<String, Object>) currentField).get(PROPERTIES) instanceof Map
            && ((Map<String, Object>) targetField).get(PROPERTIES) instanceof Map) {
          final Map<String, Object> pruned = new TreeMap<>((Map<String, Object>) currentField);
          pruned.put(
              PROPERTIES,
              withoutFieldsMissingFromTarget(
                  (Map<String, Object>) ((Map<String, Object>) currentField).get(PROPERTIES),
                  (Map<String, Object>) ((Map<String, Object>) targetField).get(PROPERTIES)));
          currentField = pruned;
        }
        result.put(field.getKey(), currentField);
      }
      return result;
    }

    /**
     * Fields whose only difference is a property the target adds under {@code properties}. The
     * parent object is what {@link Maps#difference} reports, because it does not walk into the
     * nested map.
     *
     * <p>A Search V3 index is excluded. A new embeddings profile there is rebuilt and backfilled,
     * not applied in place: the copied documents would not contain the profile.
     */
    private static Set<String> nestedPropertyAdditionFields(
        @Nullable String indexName, Map<String, MapDifference.ValueDifference<Object>> differing) {
      if (EntityIndexVersion.V3.matches(indexName)) {
        return Set.of();
      }
      Set<String> additions = new HashSet<>();
      for (Map.Entry<String, MapDifference.ValueDifference<Object>> entry : differing.entrySet()) {
        // Other objects keep today's comparison. A new embedding profile is the addition this
        // recognizes: the parent embeddings object is the diff, and the new key is only a property.
        if (!SemanticEmbeddingMappings.EMBEDDINGS_FIELD.equals(entry.getKey())) {
          continue;
        }
        if (equalsAllowingAddedProperties(
            entry.getValue().leftValue(), entry.getValue().rightValue())) {
          additions.add(entry.getKey());
        }
      }
      return additions;
    }

    /**
     * True when {@code target} has every field {@code current} has, those fields match, and any
     * extra target keys are new names under a {@code properties} map, or a {@code dynamic: false}
     * that stops an object from inferring new fields. A new {@code type} or any other changed
     * parameter is not an addition.
     */
    @SuppressWarnings("unchecked")
    private static boolean equalsAllowingAddedProperties(Object current, Object target) {
      if (!(current instanceof Map) || !(target instanceof Map)) {
        return Objects.equals(current, target);
      }
      Map<String, Object> currentMap = (Map<String, Object>) current;
      Map<String, Object> targetMap = (Map<String, Object>) target;
      Set<String> keys = new HashSet<>();
      keys.addAll(currentMap.keySet());
      keys.addAll(targetMap.keySet());
      for (String key : keys) {
        boolean inCurrent = currentMap.containsKey(key);
        boolean inTarget = targetMap.containsKey(key);
        if (inCurrent && !inTarget) {
          return false;
        }
        if (!inCurrent && inTarget) {
          // Closing an object is applied in place and leaves the fields it already inferred as
          // they are, so an index built before the model entries were closed needs no reindex.
          if (!PROPERTIES.equals(key) && !closesDynamicMapping(key, targetMap.get(key))) {
            return false;
          }
          continue;
        }
        if (PROPERTIES.equals(key)) {
          if (!propertiesEqualAllowingAdditions(currentMap.get(key), targetMap.get(key))) {
            return false;
          }
        } else if (!equalsAllowingAddedProperties(currentMap.get(key), targetMap.get(key))) {
          return false;
        }
      }
      return true;
    }

    private static boolean closesDynamicMapping(String key, Object value) {
      return "dynamic".equals(key) && (Boolean.FALSE.equals(value) || "false".equals(value));
    }

    @SuppressWarnings("unchecked")
    private static boolean propertiesEqualAllowingAdditions(Object current, Object target) {
      if (!(current instanceof Map) || !(target instanceof Map)) {
        return Objects.equals(current, target);
      }
      Map<String, Object> currentProperties = (Map<String, Object>) current;
      Map<String, Object> targetProperties = (Map<String, Object>) target;
      for (Map.Entry<String, Object> entry : currentProperties.entrySet()) {
        if (!targetProperties.containsKey(entry.getKey())) {
          return false;
        }
        if (!equalsAllowingAddedProperties(
            entry.getValue(), targetProperties.get(entry.getKey()))) {
          return false;
        }
      }
      return true;
    }

    /**
     * Dynamic fields should not be considered as part of the difference, except for structured
     * properties. This prevents unnecessary reindexing when dynamic fields have minor differences
     * in their properties.
     *
     * @param currentMappings current mappings
     * @param targetMappings target mappings
     * @return difference map
     */
    private static MapDifference<String, Object> calculateMapDifference(
        Map<String, Object> currentMappings, Map<String, Object> targetMappings) {
      // Identify dynamic fields in target (fields with dynamic=true) - recursively search all
      // levels
      Set<String> targetDynamicFields = findDynamicFields(targetMappings, "");

      if (!targetDynamicFields.isEmpty()) {
        log.debug("Dynamic fields filtered from comparison: {}", targetDynamicFields);
        Map<String, Object> filteredCurrentMappings =
            removeDynamicFields(currentMappings, targetDynamicFields);
        Map<String, Object> filteredTargetMappings =
            removeDynamicFields(targetMappings, targetDynamicFields);

        MapDifference<String, Object> diff =
            Maps.difference(filteredCurrentMappings, filteredTargetMappings);
        logMappingDifference(diff);
        return diff;
      }

      MapDifference<String, Object> diff = Maps.difference(currentMappings, targetMappings);
      logMappingDifference(diff);
      return diff;
    }

    /** An empty difference is the steady state for every index and is not worth a log line. */
    private static void logMappingDifference(MapDifference<String, Object> diff) {
      if (diff.entriesOnlyOnLeft().isEmpty()
          && diff.entriesOnlyOnRight().isEmpty()
          && diff.entriesDiffering().isEmpty()) {
        return;
      }
      log.debug(
          "Map difference - entriesOnlyOnLeft: {}, entriesOnlyOnRight: {}, entriesDiffering: {}",
          diff.entriesOnlyOnLeft().keySet(),
          diff.entriesOnlyOnRight().keySet(),
          diff.entriesDiffering().keySet());
    }

    /**
     * Recursively find all dynamic fields in the mappings
     *
     * @param mappings the mappings to search
     * @param prefix the current path prefix
     * @return set of field paths that are dynamic
     */
    private static Set<String> findDynamicFields(Map<String, Object> mappings, String prefix) {
      Set<String> dynamicFields = new HashSet<>();

      for (Map.Entry<String, Object> entry : mappings.entrySet()) {
        String fieldPath = prefix.isEmpty() ? entry.getKey() : prefix + "." + entry.getKey();

        if (entry.getValue() instanceof Map) {
          Map<String, Object> fieldMapping = (Map<String, Object>) entry.getValue();

          // Check if this field is explicitly marked as dynamic
          if (fieldMapping.containsKey("dynamic")
              && (Boolean.TRUE.equals(fieldMapping.get("dynamic"))
                  || "true".equals(fieldMapping.get("dynamic")))) {
            dynamicFields.add(fieldPath);
          }

          // Check if this field is known to be dynamic based on field name patterns
          // This handles cases where ES drops dynamic=true from the mapping but the field should be
          // dynamic
          if (isKnownDynamicField(entry.getKey(), fieldMapping)) {
            dynamicFields.add(fieldPath);
          }

          // Recursively search in properties if they exist
          if (fieldMapping.containsKey("properties")
              && fieldMapping.get("properties") instanceof Map) {
            Map<String, Object> properties = (Map<String, Object>) fieldMapping.get("properties");
            String propertiesPath = fieldPath.isEmpty() ? "properties" : fieldPath + ".properties";
            dynamicFields.addAll(findDynamicFields(properties, propertiesPath));
          }
        }
      }

      return dynamicFields;
    }

    /**
     * Check if a field is known to be dynamic based on its name and mapping structure. This handles
     * cases where Elasticsearch drops dynamic=true from the mapping but the field should be
     * dynamic.
     *
     * @param fieldName the field name
     * @param fieldMapping the field mapping
     * @return true if the field is known to be dynamic
     */
    private static boolean isKnownDynamicField(String fieldName, Map<String, Object> fieldMapping) {
      // ownerTypes is dynamically built based on ownership types present in data
      if ("ownerTypes".equals(fieldName) && "object".equals(fieldMapping.get("type"))) {
        return true;
      }

      // structuredProperties fields are managed by dedicated definition-driven mapping updates
      // (and the dedicated new/removed/type-mismatch detection paths), not the general mapping
      // diff. Existing indexes may still carry dynamic:true on the container while new ones are
      // created dynamic:false; excluding the subtree here keeps that difference from triggering
      // reindexes.
      if ("structuredProperties".equals(fieldName) && "object".equals(fieldMapping.get("type"))) {
        return true;
      }

      return false;
    }

    /**
     * Remove dynamic fields from mappings based on field paths
     *
     * @param mappings the mappings to filter
     * @param dynamicFieldPaths the paths of dynamic fields to remove
     * @return filtered mappings
     */
    private static Map<String, Object> removeDynamicFields(
        Map<String, Object> mappings, Set<String> dynamicFieldPaths) {
      Map<String, Object> filtered = new HashMap<>(mappings);

      for (String fieldPath : dynamicFieldPaths) {
        removeDynamicField(filtered, fieldPath);
      }

      return filtered;
    }

    /**
     * Remove a single dynamic field from mappings based on its path
     *
     * @param mappings the mappings to modify
     * @param fieldPath the path of the field to remove (e.g., "_aspects.ownership.ownerTypes")
     */
    private static void removeDynamicField(Map<String, Object> mappings, String fieldPath) {
      String[] pathParts = fieldPath.split("\\.");

      if (pathParts.length == 1) {
        // Top-level field
        mappings.remove(pathParts[0]);
      } else {
        // Nested field - navigate to the parent and remove the field
        Map<String, Object> current = mappings;
        for (int i = 0; i < pathParts.length - 1; i++) {
          Object next = current.get(pathParts[i]);
          if (next instanceof Map) {
            current = (Map<String, Object>) next;
          } else {
            return; // Path doesn't exist
          }
        }
        current.remove(pathParts[pathParts.length - 1]);
      }
    }
  }

  private static Map<String, Object> removeKeys(
      Map<String, Object> mapObject, Set<String> keysToRemove) {
    return mapObject.entrySet().stream()
        .filter(entry -> !keysToRemove.contains(entry.getKey()))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private static boolean equalsGroup(
      Map<String, Object> newSettings,
      Settings oldSettings,
      IndexSettingsComparison settingsComparison) {
    Set<String> oldNames =
        settingsComparison.indexSettingNamesForComparison(newSettings, oldSettings);
    if (!newSettings.keySet().equals(oldNames)) {
      return false;
    }

    for (String key : newSettings.keySet()) {
      // Skip urn stop filter, as adding new entities will cause this filter to change
      // No need to reindex every time a new entity is added
      if (key.equals("urn_stop_filter")) {
        continue;
      }
      if (newSettings.get(key) instanceof Map) {
        if (!equalsGroup(
            (Map<String, Object>) newSettings.get(key),
            oldSettings.getByPrefix(key + "."),
            settingsComparison)) {
          return false;
        }
      } else if (newSettings.get(key) instanceof List) {
        if (!newSettings.get(key).equals(oldSettings.getAsList(key))) {
          return false;
        }
      } else {
        String oldValue = oldSettings.get(key);
        Object newValue = newSettings.get(key);
        if (!settingsComparison.indexSettingValuesEqual(newValue, oldValue)) {
          return false;
        }
      }
    }
    return true;
  }
}
